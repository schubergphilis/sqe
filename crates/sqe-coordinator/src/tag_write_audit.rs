//! Tag writes as audit events (#958).
//!
//! `CatalogOps` reports every committed tag change through its
//! [`TagWriteSink`]; this sink writes one `TagChange` event per changed
//! object, with the actor, the object and its tags before and after. The
//! statement's own audit record still carries the SQL; the tag events carry
//! no statement text and correlate with it through `trace_id` and
//! `session_id`.

use std::collections::BTreeMap;
use std::sync::Arc;

use sqe_core::column_tags::ColumnTag;
use sqe_core::{Session, SqeConfig, SqeError};
use sqe_metrics::audit::{
    AuditEvent, AuditKind, AuditLogger, Integrity, ObjectType, Resource, TagChangeAudit,
};
use sqe_write::catalog_ops::tag_audit::{TagScope, TagWrite, TagWriteSink};

use crate::audit_emitter::{actor_for, outcome_of, session_scope};
use crate::session_manager::session_log_id;

/// Writes tag changes to the audit log.
pub(crate) struct AuditTagWriteSink {
    audit: Arc<AuditLogger>,
    config: SqeConfig,
}

impl AuditTagWriteSink {
    pub(crate) fn new(audit: Arc<AuditLogger>, config: SqeConfig) -> Self {
        Self { audit, config }
    }
}

impl TagWriteSink for AuditTagWriteSink {
    fn record(&self, session: &Session, writes: &[TagWrite], failure: Option<&SqeError>) {
        for write in writes {
            self.audit
                .log_event(tag_change_event(&self.config, session, write, failure));
        }
    }
}

fn tags(list: &[ColumnTag]) -> BTreeMap<String, Option<String>> {
    list.iter()
        .map(|t| (t.key.clone(), t.value.clone()))
        .collect()
}

/// The audit event for one changed object.
pub(crate) fn tag_change_event(
    config: &SqeConfig,
    session: &Session,
    write: &TagWrite,
    failure: Option<&SqeError>,
) -> AuditEvent {
    let resources = match (write.scope, &write.table) {
        (TagScope::Column | TagScope::Table, Some(table)) => vec![Resource {
            catalog: Some(write.catalog.clone()),
            namespace: write.namespace.clone(),
            name: table.clone(),
            object_type: ObjectType::Table,
        }],
        _ => Vec::new(),
    };
    AuditEvent {
        time: chrono::Utc::now(),
        kind: AuditKind::TagChange,
        actor: actor_for(session),
        outcome: outcome_of(failure),
        resources,
        policy: None,
        timing: None,
        stats: None,
        query: None,
        session_id: Some(session_log_id(&session.id)),
        client_ip: None,
        trace_id: sqe_metrics::propagation::current_trace_id(),
        query_id: None,
        transaction: None,
        session: Some(session_scope(config, session)),
        tag_change: Some(TagChangeAudit {
            scope: write.scope.as_str().to_string(),
            source: write.source.as_str().to_string(),
            action: if write.only_removes() { "untag" } else { "tag" }.to_string(),
            catalog: write.catalog.clone(),
            namespace: write.namespace.clone(),
            table: write.table.clone(),
            column: write.column.clone(),
            before: tags(&write.before),
            after: tags(&write.after),
        }),
        integrity: Integrity::default(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqe_write::catalog_ops::tag_audit::TagSource;

    fn session() -> Session {
        Session::new(
            "alice".to_string(),
            sqe_core::SecretString::new("access_tok".to_string()),
            None,
            chrono::Utc::now() + chrono::Duration::hours(1),
            vec![],
        )
    }

    fn config() -> SqeConfig {
        toml::from_str(
            r#"
[coordinator]
flight_sql_port = 0
trino_http_port = 0

[auth]
token_endpoint = "http://127.0.0.1:9/unused"
client_id = "test_client"

[catalog]
catalog_url = "https://polaris.example.com"
warehouse = "wh"

[storage]
s3_endpoint = "http://127.0.0.1:9"
s3_access_key = "_"
s3_secret_key = "_"
s3_region = "us-east-1"
"#,
        )
        .expect("test config parses")
    }

    fn column_write(before: Vec<ColumnTag>, after: Vec<ColumnTag>) -> TagWrite {
        TagWrite {
            scope: TagScope::Column,
            source: TagSource::Statement,
            catalog: "iceberg".to_string(),
            namespace: vec!["sales".to_string()],
            table: Some("orders".to_string()),
            column: Some("email".to_string()),
            before,
            after,
        }
    }

    fn read_events(path: &std::path::Path) -> Vec<serde_json::Value> {
        std::fs::read_to_string(path)
            .expect("audit file")
            .lines()
            .filter_map(|l| serde_json::from_str(l).ok())
            .collect()
    }

    /// One event per write, carrying the actor, the object and both tag
    /// lists, and no statement text.
    #[test]
    fn each_write_becomes_one_tag_change_event() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("audit.jsonl");
        let audit = Arc::new(AuditLogger::new(path.to_str().unwrap()).expect("audit logger"));
        let sink = AuditTagWriteSink::new(Arc::clone(&audit), config());
        let pii = ColumnTag {
            key: "pii".to_string(),
            value: Some("email".to_string()),
        };
        let mut schema = column_write(Vec::new(), vec![pii.clone()]);
        schema.scope = TagScope::Schema;
        schema.table = None;
        schema.column = None;
        sink.record(
            &session(),
            &[column_write(Vec::new(), vec![pii.clone()]), schema],
            None,
        );
        audit.flush();

        let events = read_events(&path);
        assert_eq!(events.len(), 2, "{events:?}");
        let column = &events[0];
        assert_eq!(column["kind"], "tag_change");
        assert_eq!(column["actor"]["username"], "alice");
        assert!(column.get("query").is_none(), "no statement text: {column}");
        assert!(column["session_id"].is_string());
        let change = &column["tag_change"];
        assert_eq!(change["scope"], "column");
        assert_eq!(change["source"], "statement");
        assert_eq!(change["action"], "tag");
        assert_eq!(change["table"], "orders");
        assert_eq!(change["column"], "email");
        assert_eq!(change["before"], serde_json::json!({}));
        assert_eq!(change["after"], serde_json::json!({"pii": "email"}));
        assert_eq!(column["resources"][0]["name"], "orders");

        let schema = &events[1];
        assert_eq!(schema["tag_change"]["scope"], "schema");
        assert!(schema["tag_change"].get("table").is_none());
        assert!(schema
            .get("resources")
            .is_none_or(|r| r == &serde_json::json!([])));
    }

    /// A removal is an untag; a committed write whose statement failed is
    /// recorded as a failure.
    #[test]
    fn removal_is_untag_and_failure_is_recorded() {
        let pii = ColumnTag {
            key: "pii".to_string(),
            value: None,
        };
        let removal = column_write(vec![pii], Vec::new());
        let config = config();
        let ok = tag_change_event(&config, &session(), &removal, None);
        assert_eq!(ok.tag_change.as_ref().unwrap().action, "untag");
        assert!(matches!(ok.outcome, sqe_metrics::audit::Outcome::Success));

        let err = SqeError::Catalog("projection and rollback failed".to_string());
        let failed = tag_change_event(&config, &session(), &removal, Some(&err));
        assert!(matches!(
            failed.outcome,
            sqe_metrics::audit::Outcome::Failure { .. }
        ));
    }

    /// OCSF maps a tag change to API activity and keeps the change in
    /// `unmapped`.
    #[test]
    fn ocsf_carries_the_tag_change() {
        let write = column_write(
            Vec::new(),
            vec![ColumnTag {
                key: "pii".to_string(),
                value: None,
            }],
        );
        let event = tag_change_event(&config(), &session(), &write, None);
        let ocsf = sqe_metrics::audit::to_ocsf(&event);
        assert_eq!(ocsf["class_uid"], 3004);
        assert_eq!(ocsf["unmapped"]["tag_change"]["column"], "email");
    }
}
