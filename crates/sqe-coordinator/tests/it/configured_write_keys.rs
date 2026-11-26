//! Writes to a named `[catalogs.<name>]` entry that reads with engine
//! credentials (#934) load their target with the person's delegated keys.
//!
//! The write path builds that catalog through
//! [`CatalogDiscovery::configured_session_catalog`]. UPDATE, DELETE and MERGE
//! load the target with a plain `load_table` and then run
//! `check_write_access`, which refuses an engine-keyed table. A catalog that
//! came back in engine mode therefore refused every such write, also for a
//! person allowed to write. The legacy `[catalog]` block never took this path.
//!
//! No stack needed: wiremock stands in for the catalog. The engine identity
//! binds to the process-wide policy store, so the test holds
//! [`crate::common::ENGINE_WIRING_LOCK`].

use std::sync::Arc;

use iceberg::{NamespaceIdent, TableIdent};
use sqe_catalog::engine_identity::is_engine_keyed;
use sqe_coordinator::session_context::PolarisCatalogDiscovery;
use sqe_coordinator::write_handler::CatalogDiscovery;
use sqe_core::config::CatalogAuthConfig;
use sqe_core::{Session, SqeConfig};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const PERSON: &str = "person-tok";
const ENGINE: &str = "engine-tok";
const LOAD_TABLE_RESPONSE: &str = include_str!(
    "../../../../vendor/iceberg-rust/crates/catalog/rest/testdata/load_table_response.json"
);

/// `[catalogs.lake]` with engine credentials for `client_id`, beside an
/// unused legacy `[catalog]` block.
fn config(server: &MockServer, client_id: &str) -> SqeConfig {
    let toml_text = format!(
        r#"
[coordinator]
flight_sql_port = 0
trino_http_port = 0

[auth]
token_endpoint = "http://127.0.0.1:9/unused"
client_id = "test_client"

[catalog]
catalog_url = "http://127.0.0.1:9/unused"
warehouse = "home"

[catalogs.lake]
catalog_url = "{uri}"
warehouse = "lake_wh"
require_vended_credentials = true

[storage]
s3_endpoint = "http://127.0.0.1:9"
s3_access_key = ""
s3_secret_key = ""
s3_region = "us-east-1"
s3_path_style = true
"#,
        uri = server.uri()
    );
    let mut config = toml::from_str::<SqeConfig>(&toml_text).expect("test config parses");
    config
        .catalogs
        .get_mut("lake")
        .expect("lake configured")
        .credentials = Some(CatalogAuthConfig::ClientCredentials {
        token_endpoint: format!("{}/token", server.uri()),
        client_id: client_id.into(),
        client_secret: "s".into(),
        scope: None,
        client_secret_file: None,
    });
    config
}

fn person() -> Session {
    Session::new(
        "alice".to_string(),
        sqe_core::SecretString::new(PERSON.to_string()),
        None,
        chrono::Utc::now() + chrono::Duration::hours(1),
        vec![],
    )
}

/// The in-memory policy store with no policy grants every `select`, so a
/// read load on the engine identity would succeed with engine keys.
fn install_open_policy_store() {
    let store: Arc<dyn sqe_policy::PolicyStore> =
        Arc::new(sqe_policy::policy_store::InMemoryPolicyStore::new());
    sqe_coordinator::engine_identity_wiring::install(
        Some(store),
        sqe_core::config::MaskPrecedence::default(),
        None,
    );
}

/// `/v1/config`, the engine token, and `sales.orders` under prefix `lake`:
/// the person's keys on `loadTable`, the engine's on `/credentials`.
async fn catalog(server: &MockServer) {
    Mock::given(method("GET"))
        .and(path("/v1/config"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            serde_json::json!({ "defaults": {}, "overrides": { "prefix": "lake" } }),
        ))
        .mount(server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "access_token": ENGINE,
            "token_type": "bearer",
            "expires_in": 3600
        })))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/lake/namespaces"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({ "namespaces": [["sales"]] })),
        )
        .mount(server)
        .await;
    let mut body: serde_json::Value = serde_json::from_str(LOAD_TABLE_RESPONSE).expect("fixture");
    body["config"] = serde_json::json!({
        "s3.access-key-id": "PERSON", "s3.secret-access-key": "person-secret"
    });
    Mock::given(method("GET"))
        .and(path("/v1/lake/namespaces/sales/tables/orders"))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/v1/lake/namespaces/sales/tables/orders/credentials"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "storage-credentials": [{
                "prefix": "s3://warehouse/database",
                "config": {
                    "s3.access-key-id": "ENGINE",
                    "s3.secret-access-key": "engine-secret",
                    "s3.session-token": "engine-session"
                }
            }]
        })))
        .mount(server)
        .await;
}

#[tokio::test]
async fn a_configured_engine_catalog_loads_write_targets_with_the_persons_keys() {
    let _wiring = crate::common::ENGINE_WIRING_LOCK.lock().await;
    install_open_policy_store();
    let server = MockServer::start().await;
    catalog(&server).await;
    let config = config(&server, "engine-configured-write");

    let catalog = PolarisCatalogDiscovery
        .configured_session_catalog("lake", &config, &person(), None)
        .await
        .expect("lake builds for the session");
    let orders = TableIdent::new(NamespaceIdent::new("sales".into()), "orders".into());
    let table = catalog
        .load_table(&orders)
        .await
        .unwrap_or_else(|e| panic!("load: {e}"));

    assert!(
        !is_engine_keyed(&table),
        "a write target must not carry the engine's read keys"
    );
    assert_eq!(
        table
            .file_io()
            .config()
            .props()
            .get("s3.access-key-id")
            .map(String::as_str),
        Some("PERSON")
    );
    let all = server.received_requests().await.expect("recording on");
    assert!(
        all.iter().all(|r| !r.url.path().ends_with("/credentials")),
        "no engine key fetch for a write target"
    );
}

/// The commit endpoint of `sales.orders` refuses: the write probe's 403.
/// A write that gets this far was checked with the person's own keys.
async fn commit_refused(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path("/v1/lake/namespaces/sales/tables/orders"))
        .respond_with(ResponseTemplate::new(403).set_body_json(serde_json::json!({
            "error": {
                "message": "principal may not write sales.orders",
                "type": "ForbiddenException",
                "code": 403
            }
        })))
        .mount(server)
        .await;
}

fn parse(sql: &str) -> sqlparser::ast::Statement {
    sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::DuckDbDialect {}, sql)
        .unwrap_or_else(|e| panic!("parse {sql}: {e}"))
        .remove(0)
}

/// The error of a write that reached the person's write check.
fn assert_reached_write_check(what: &str, result: sqe_core::Result<Vec<arrow_array::RecordBatch>>) {
    let err = match result {
        Ok(_) => panic!("{what}: the refused write probe must stop it"),
        Err(e) => e.to_string(),
    };
    assert!(
        !err.contains("engine's read keys"),
        "{what} loaded its target with the engine's read keys: {err}"
    );
    assert!(
        err.contains("no write access to table"),
        "{what} should stop at the person's write check: {err}"
    );
}

/// A dbt incremental model with `incremental_strategy='merge'` on a
/// configured engine-credential catalog: its second build runs the MERGE
/// below (dbt-trino's shape), and UPDATE and DELETE take the same route.
/// Each loads the target on the person's keys and asks the catalog's write
/// probe as the person; none is refused for the engine's read keys.
#[tokio::test]
async fn dbt_merge_update_and_delete_on_a_configured_engine_catalog_use_the_persons_keys() {
    let _wiring = crate::common::ENGINE_WIRING_LOCK.lock().await;
    install_open_policy_store();
    let server = MockServer::start().await;
    catalog(&server).await;
    commit_refused(&server).await;
    let config = config(&server, "engine-configured-dml");
    let session = person();
    let handler = sqe_coordinator::write_handler::WriteHandler::new(config.clone())
        .with_catalog_discovery(Arc::new(PolarisCatalogDiscovery));
    let fallback = PolarisCatalogDiscovery
        .configured_session_catalog("lake", &config, &session, None)
        .await
        .expect("lake builds for the session");
    let ctx = datafusion::prelude::SessionContext::new();

    let merge = parse(
        r#"merge into "lake"."sales"."orders" as DBT_INTERNAL_DEST
           using "lake"."sales"."orders__dbt_tmp" as DBT_INTERNAL_SOURCE
           on (DBT_INTERNAL_SOURCE.id = DBT_INTERNAL_DEST.id)
           when matched then update set
             "id" = DBT_INTERNAL_SOURCE."id", "data" = DBT_INTERNAL_SOURCE."data"
           when not matched then insert ("id", "data")
             values (DBT_INTERNAL_SOURCE."id", DBT_INTERNAL_SOURCE."data")"#,
    );
    let source_schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int64, true),
        arrow_schema::Field::new("data", arrow_schema::DataType::Utf8, true),
    ]));
    let merged = handler
        .handle_merge_dispatch(
            &session,
            &merge,
            Vec::new(),
            Some(source_schema),
            fallback.clone(),
            &ctx,
            None,
            &mut None,
            &mut None,
        )
        .await;
    assert_reached_write_check("MERGE", merged);

    let update = parse(r#"update "lake"."sales"."orders" set "data" = 'x' where id = 1"#);
    let updated = handler
        .handle_update_dispatch(
            &session,
            &update,
            fallback.clone(),
            &ctx,
            &mut None,
            &mut None,
        )
        .await;
    assert_reached_write_check("UPDATE", updated);

    let delete = parse(r#"delete from "lake"."sales"."orders" where id = 1"#);
    let deleted = handler
        .handle_delete_dispatch(&session, &delete, fallback, &ctx, &mut None, &mut None)
        .await;
    assert_reached_write_check("DELETE", deleted);

    let all = server.received_requests().await.expect("recording on");
    assert!(
        all.iter().all(|r| !r.url.path().ends_with("/credentials")),
        "no engine key fetch for a write target"
    );
    let probes: Vec<_> = all
        .iter()
        .filter(|r| r.method == wiremock::http::Method::POST && r.url.path().ends_with("/orders"))
        .collect();
    assert!(!probes.is_empty(), "the write probe asked the catalog");
    for probe in probes {
        assert_eq!(
            probe
                .headers
                .get("authorization")
                .and_then(|v| v.to_str().ok()),
            Some(format!("Bearer {PERSON}").as_str()),
            "the write probe goes as the person"
        );
    }
}
