//! #958: every committed tag write reaches the `TagWriteSink` once per
//! changed object; a refused write and a write that changes nothing report
//! nothing.

use super::*;
use crate::catalog_ops::tag_audit::{TagScope, TagSource, TagWrite, TagWriteSink};
use crate::catalog_ops::CatalogOps;
use crate::tag_source_impl::{TagWriteAuth, PROP_KEY};
use sqe_core::object_tags::TABLE_PROP_KEY;
use sqe_sql::object_tags::{ObjectTagsStatement, TagObject};
use sqe_sql::tags::TagAction;
use std::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Default)]
struct Recorder {
    writes: Mutex<Vec<(TagWrite, bool)>>,
}

impl Recorder {
    /// The writes recorded since the last call, with whether they failed.
    fn take(&self) -> Vec<(TagWrite, bool)> {
        std::mem::take(&mut *self.writes.lock().unwrap())
    }
}

impl TagWriteSink for Recorder {
    fn record(&self, _session: &Session, writes: &[TagWrite], failure: Option<&SqeError>) {
        let mut held = self.writes.lock().unwrap();
        held.extend(writes.iter().map(|w| (w.clone(), failure.is_some())));
    }
}

fn ops(rig: &SqliteRig, recorder: &Arc<Recorder>) -> CatalogOps {
    CatalogOps::new(rig.config.clone()).with_tag_write_sink(recorder.clone())
}

async fn set_tags(ops: &CatalogOps, rig: &SqliteRig, sql: &str) -> sqe_core::Result<()> {
    let stmt = sqe_sql::tags::try_parse_set_tags(sql)
        .expect("parse")
        .expect("a tag statement");
    ops.set_column_tags(&rig.session(), &stmt, None).await
}

async fn alter(
    ops: &CatalogOps,
    rig: &SqliteRig,
    sql: &str,
    auth: Option<&TagWriteAuth>,
) -> sqe_core::Result<()> {
    let dialect = sqlparser::dialect::GenericDialect {};
    let stmt = sqlparser::parser::Parser::parse_sql(&dialect, sql)
        .expect("parse")
        .remove(0);
    ops.set_table_properties_guarded(&rig.session(), &stmt, auth, None)
        .await
}

fn keys(tags: &[sqe_core::column_tags::ColumnTag]) -> Vec<&str> {
    tags.iter().map(|t| t.key.as_str()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn set_tags_records_each_changed_column_and_skips_no_ops() {
    let rig = SqliteRig::new().await;
    let h = WriteHandler::new(rig.config.clone());
    run_ctas(&h, &rig, "CREATE TABLE t AS SELECT 1 AS ssn, 2 AS phone").await;
    let recorder = Arc::new(Recorder::default());
    let ops = ops(&rig, &recorder);

    set_tags(
        &ops,
        &rig,
        "ALTER TABLE t SET TAGS (ssn = ('PII'), phone = ('PII'))",
    )
    .await
    .expect("set");
    let writes = recorder.take();
    assert_eq!(writes.len(), 2, "{writes:?}");
    let (ssn, failed) = &writes
        .iter()
        .find(|(w, _)| w.column.as_deref() == Some("ssn"))
        .unwrap();
    assert!(!failed);
    assert_eq!(ssn.scope, TagScope::Column);
    assert_eq!(ssn.source, TagSource::Statement);
    assert_eq!(ssn.table.as_deref(), Some("t"));
    assert!(ssn.before.is_empty());
    assert_eq!(keys(&ssn.after), vec!["PII"]);
    assert!(!ssn.only_removes());

    // The same tags again change nothing and record nothing.
    set_tags(&ops, &rig, "ALTER TABLE t SET TAGS (ssn = ('PII'))")
        .await
        .expect("no-op");
    assert!(recorder.take().is_empty());

    // An unset is recorded as a removal on that column only.
    set_tags(
        &ops,
        &rig,
        "ALTER TABLE t ALTER COLUMN ssn UNSET TAGS ('PII')",
    )
    .await
    .expect("unset");
    let writes = recorder.take();
    assert_eq!(writes.len(), 1, "{writes:?}");
    assert_eq!(writes[0].0.column.as_deref(), Some("ssn"));
    assert!(writes[0].0.only_removes());
    assert!(writes[0].0.after.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn property_writes_are_recorded_and_refused_ones_are_not() {
    let rig = SqliteRig::new().await;
    let h = WriteHandler::new(rig.config.clone());
    run_ctas(&h, &rig, "CREATE TABLE t AS SELECT 1 AS ssn, 2 AS phone").await;
    let recorder = Arc::new(Recorder::default());
    let ops = ops(&rig, &recorder);
    let set = |json: &str| format!("ALTER TABLE t SET TBLPROPERTIES ('{PROP_KEY}' = '{json}')");

    alter(&ops, &rig, &set(r#"{"ssn":["PII"]}"#), None)
        .await
        .expect("unguarded");
    let writes = recorder.take();
    assert_eq!(writes.len(), 1, "{writes:?}");
    assert_eq!(writes[0].0.source, TagSource::Property);
    assert_eq!(writes[0].0.column.as_deref(), Some("ssn"));

    // Authorised for `phone` only, the write would also clear `ssn`: refused,
    // nothing recorded.
    let auth = TagWriteAuth {
        changed: ["phone".to_string()].into(),
        ..Default::default()
    };
    alter(&ops, &rig, &set(r#"{"phone":["PII"]}"#), Some(&auth))
        .await
        .expect_err("ssn not authorised");
    assert!(recorder.take().is_empty());

    // A table tag key alone: one table write, the column tags unchanged.
    let table = format!(r#"ALTER TABLE t SET TBLPROPERTIES ('{TABLE_PROP_KEY}' = '["gold"]')"#);
    alter(&ops, &rig, &table, None).await.expect("table tags");
    let writes = recorder.take();
    assert_eq!(writes.len(), 1, "{writes:?}");
    assert_eq!(writes[0].0.scope, TagScope::Table);
    assert_eq!(keys(&writes[0].0.after), vec!["gold"]);

    // A property that is not a tag key records nothing.
    alter(
        &ops,
        &rig,
        "ALTER TABLE t SET TBLPROPERTIES ('b' = 'y')",
        None,
    )
    .await
    .expect("plain property");
    assert!(recorder.take().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_and_table_tag_statements_are_recorded() {
    let rig = SqliteRig::new().await;
    let h = WriteHandler::new(rig.config.clone());
    run_ctas(&h, &rig, "CREATE TABLE t AS SELECT 1 AS ssn").await;
    let recorder = Arc::new(Recorder::default());
    let ops = ops(&rig, &recorder);
    let stmt = |object: TagObject, action: TagAction| ObjectTagsStatement {
        object,
        action,
        tags: vec!["pii".to_string()],
        values: BTreeMap::new(),
    };
    let session = rig.session();

    ops.set_object_tags(
        &session,
        &stmt(TagObject::Schema("default".into()), TagAction::Set),
    )
    .await
    .expect("schema");
    let writes = recorder.take();
    assert_eq!(writes.len(), 1, "{writes:?}");
    assert_eq!(writes[0].0.scope, TagScope::Schema);
    assert_eq!(writes[0].0.namespace, vec!["default".to_string()]);
    assert!(writes[0].0.table.is_none());

    ops.set_object_tags(
        &session,
        &stmt(TagObject::Table("t".into()), TagAction::Set),
    )
    .await
    .expect("table");
    ops.set_object_tags(
        &session,
        &stmt(TagObject::Table("t".into()), TagAction::Unset),
    )
    .await
    .expect("table unset");
    let writes = recorder.take();
    assert_eq!(writes.len(), 2, "{writes:?}");
    assert_eq!(writes[0].0.scope, TagScope::Table);
    assert!(!writes[0].0.only_removes());
    assert!(writes[1].0.only_removes());
}
