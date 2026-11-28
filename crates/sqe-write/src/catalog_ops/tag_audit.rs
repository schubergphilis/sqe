//! What a tag write changed, handed to the audit log.
//!
//! Every `CatalogOps` method that commits tags (column, table, schema,
//! catalog, and a raw `sqe.column-tags` / `sqe.table-tags` property) calls the
//! [`TagWriteSink`] once its outcome is known, with one [`TagWrite`] per
//! object whose tags changed. The coordinator turns each into an audit event;
//! this crate only describes the change, so it needs no audit types.
//!
//! The sink is called after the commit, not on the way: a refused write, one
//! that failed before its commit and one rolled back report nothing. A write
//! that committed and then failed (the Ranger projection and its rollback
//! both failed) reports with the error.

use std::sync::Arc;

use iceberg::TableIdent;
use sqe_core::column_tags::{ColumnTag, ColumnTagMap};
use sqe_core::{object_tags, Session, SqeError};

use super::CatalogOps;

/// The kind of object a tag write changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TagScope {
    Column,
    Table,
    Schema,
    Catalog,
}

impl TagScope {
    pub fn as_str(self) -> &'static str {
        match self {
            TagScope::Column => "column",
            TagScope::Table => "table",
            TagScope::Schema => "schema",
            TagScope::Catalog => "catalog",
        }
    }
}

/// How the tags were written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TagSource {
    /// `SET/UNSET TAGS` or `SET/UNSET MASKING POLICY`.
    Statement,
    /// `SET TBLPROPERTIES` on a tag property.
    Property,
}

impl TagSource {
    pub fn as_str(self) -> &'static str {
        match self {
            TagSource::Statement => "statement",
            TagSource::Property => "property",
        }
    }
}

/// One object whose tags changed, with its tags before and after.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TagWrite {
    pub scope: TagScope,
    pub source: TagSource,
    pub catalog: String,
    pub namespace: Vec<String>,
    /// Set for column and table scope.
    pub table: Option<String>,
    /// Set for column scope.
    pub column: Option<String>,
    pub before: Vec<ColumnTag>,
    pub after: Vec<ColumnTag>,
}

impl TagWrite {
    /// `true` when the write only removed tags.
    pub fn only_removes(&self) -> bool {
        self.after.iter().all(|t| self.before.contains(t))
    }
}

/// Where tag writes are reported. Implemented by the coordinator's audit log.
pub trait TagWriteSink: Send + Sync {
    /// `writes` is never empty. `failure` is set when the tags were committed
    /// but the statement fails.
    fn record(&self, session: &Session, writes: &[TagWrite], failure: Option<&SqeError>);
}

/// The same tags, in any order.
fn same_tags(a: &[ColumnTag], b: &[ColumnTag]) -> bool {
    let (mut a, mut b) = (a.to_vec(), b.to_vec());
    a.sort();
    b.sort();
    a.dedup();
    b.dedup();
    a == b
}

/// Where a table's tag writes land: its catalog, namespace and name.
#[derive(Debug, Clone)]
pub(crate) struct TagTarget {
    pub catalog: String,
    pub namespace: Vec<String>,
    pub table: Option<String>,
}

impl TagTarget {
    pub fn table(catalog: String, ident: &TableIdent) -> Self {
        Self {
            catalog,
            namespace: ident.namespace().clone().inner(),
            table: Some(ident.name().to_string()),
        }
    }

    pub fn object(catalog: String, namespace: Vec<String>) -> Self {
        Self {
            catalog,
            namespace,
            table: None,
        }
    }

    /// One write per column whose tags differ between `before` and `after`,
    /// sorted by column name.
    pub fn column_writes(
        &self,
        source: TagSource,
        before: &ColumnTagMap,
        after: &ColumnTagMap,
    ) -> Vec<TagWrite> {
        let mut columns: Vec<&String> = before.keys().chain(after.keys()).collect();
        columns.sort();
        columns.dedup();
        columns
            .into_iter()
            .filter_map(|column| {
                let b = before.get(column).cloned().unwrap_or_default();
                let a = after.get(column).cloned().unwrap_or_default();
                (!same_tags(&b, &a)).then(|| TagWrite {
                    scope: TagScope::Column,
                    source,
                    catalog: self.catalog.clone(),
                    namespace: self.namespace.clone(),
                    table: self.table.clone(),
                    column: Some(column.clone()),
                    before: b,
                    after: a,
                })
            })
            .collect()
    }

    /// The write of an object's tag list, from its raw property values;
    /// `None` when the tags are the same. A value that is not a tag list
    /// counts as no tags, as reads treat it.
    pub fn object_write(
        &self,
        scope: TagScope,
        source: TagSource,
        before: Option<&str>,
        after: Option<&str>,
    ) -> Option<TagWrite> {
        let parse = |raw| object_tags::parse(raw).unwrap_or_default();
        let (b, a) = (parse(before), parse(after));
        (!same_tags(&b, &a)).then(|| TagWrite {
            scope,
            source,
            catalog: self.catalog.clone(),
            namespace: self.namespace.clone(),
            table: self.table.clone(),
            column: None,
            before: b,
            after: a,
        })
    }

    /// The writes of a `SET TBLPROPERTIES` on tag keys: each column whose
    /// applied tags changed (`wanted` is `None` when the new
    /// `sqe.column-tags` is not a tag map, which applies no tags), then the
    /// table's own tags when `table_tags` (`(before, written)`) is set.
    pub fn property_writes(
        &self,
        live: &ColumnTagMap,
        wanted: Option<&ColumnTagMap>,
        table_tags: Option<(Option<&str>, &str)>,
    ) -> Vec<TagWrite> {
        let none = ColumnTagMap::new();
        let mut writes = self.column_writes(TagSource::Property, live, wanted.unwrap_or(&none));
        if let Some((before, after)) = table_tags {
            let table =
                self.object_write(TagScope::Table, TagSource::Property, before, Some(after));
            writes.extend(table);
        }
        writes
    }
}

impl CatalogOps {
    /// Report every committed tag write to `sink`.
    #[must_use = "with_tag_write_sink consumes self; bind the returned ops"]
    pub fn with_tag_write_sink(mut self, sink: Arc<dyn TagWriteSink>) -> Self {
        self.tag_write_sink = Some(sink);
        self
    }

    /// Hand `writes` to the sink, if there is one and anything changed.
    pub(crate) fn record_tag_writes(
        &self,
        session: &Session,
        writes: &[TagWrite],
        failure: Option<&SqeError>,
    ) {
        if let (Some(sink), false) = (&self.tag_write_sink, writes.is_empty()) {
            sink.record(session, writes, failure);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target() -> TagTarget {
        TagTarget::object("lake".into(), vec!["sales".into()])
    }

    fn map(entries: &[(&str, Vec<ColumnTag>)]) -> ColumnTagMap {
        entries
            .iter()
            .map(|(c, t)| (c.to_string(), t.clone()))
            .collect()
    }

    #[test]
    fn reordered_tags_are_no_change() {
        let before = map(&[(
            "a",
            vec![ColumnTag::key("x"), ColumnTag::with_value("y", "1")],
        )]);
        let after = map(&[(
            "a",
            vec![ColumnTag::with_value("y", "1"), ColumnTag::key("x")],
        )]);
        assert!(target()
            .column_writes(TagSource::Statement, &before, &after)
            .is_empty());
    }

    #[test]
    fn one_write_per_changed_column() {
        let before = map(&[
            ("a", vec![ColumnTag::key("pii")]),
            ("b", vec![ColumnTag::with_value("class", "internal")]),
            ("c", vec![ColumnTag::key("keep")]),
        ]);
        let after = map(&[
            ("b", vec![ColumnTag::with_value("class", "secret")]),
            ("c", vec![ColumnTag::key("keep")]),
            ("d", vec![ColumnTag::key("new")]),
        ]);
        let writes = target().column_writes(TagSource::Property, &before, &after);
        let columns: Vec<_> = writes
            .iter()
            .map(|w| w.column.as_deref().unwrap())
            .collect();
        assert_eq!(columns, ["a", "b", "d"]);
        assert!(writes[0].only_removes(), "a lost its only tag");
        assert!(writes[0].after.is_empty());
        assert!(!writes[1].only_removes(), "a re-value is a tag");
        assert!(!writes[2].only_removes());
        assert!(writes.iter().all(|w| w.source == TagSource::Property));
    }

    #[test]
    fn object_write_compares_parsed_lists() {
        let t = target();
        let same = t.object_write(
            TagScope::Schema,
            TagSource::Statement,
            Some(r#"["a",{"b":"1"}]"#),
            Some(r#"[{"b":"1"},"a"]"#),
        );
        assert!(same.is_none());
        let removed = t
            .object_write(
                TagScope::Schema,
                TagSource::Statement,
                Some(r#"["a"]"#),
                Some("[]"),
            )
            .unwrap();
        assert!(removed.only_removes());
        assert_eq!(removed.scope, TagScope::Schema);
        assert!(removed.table.is_none() && removed.column.is_none());
    }

    #[test]
    fn property_writes_cover_columns_and_table() {
        let t = TagTarget::table(
            "lake".into(),
            &TableIdent::from_strs(["sales", "orders"]).unwrap(),
        );
        let live = map(&[("a", vec![ColumnTag::key("pii")])]);
        // Only the table key written: the column map is unchanged.
        let writes = t.property_writes(&live, Some(&live), Some((None, r#"["gold"]"#)));
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].scope, TagScope::Table);
        assert_eq!(writes[0].table.as_deref(), Some("orders"));
        // A column value that is not a tag map applies no tags.
        let writes = t.property_writes(&live, None, None);
        assert_eq!(writes.len(), 1);
        assert!(writes[0].only_removes());
        assert_eq!(writes[0].column.as_deref(), Some("a"));
    }

    #[test]
    fn malformed_value_counts_as_no_tags() {
        let w = target()
            .object_write(
                TagScope::Table,
                TagSource::Property,
                Some("not json"),
                Some(r#"["a"]"#),
            )
            .unwrap();
        assert!(w.before.is_empty());
        assert_eq!(w.after, vec![ColumnTag::key("a")]);
    }
}
