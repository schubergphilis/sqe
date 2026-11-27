// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! RowDeltaAction. Cherry-picked from apache/iceberg-rust PR #2203 and adapted
//! to the RisingWave fork's `SnapshotProducer` signature. The upstream patch
//! tracks `org.apache.iceberg.RowDelta` from the Java implementation.
//!
//! RowDelta commits a mixed set of file changes in one snapshot:
//!
//! - Added data files (inserts or rewritten files in CoW mode)
//! - Added delete files (position-delete and equality-delete files in MoR mode)
//! - Removed data files (marked deleted in CoW mode)
//!
//! Operation classification follows Java `BaseRowDelta`:
//!
//! - Only adds data files -> `Append`
//! - Has removed data files OR added delete files -> `Overwrite`

use std::collections::HashMap;
use std::future::Future;

use async_trait::async_trait;
use uuid::Uuid;

use crate::error::Result;
use crate::spec::{DataFile, MAIN_BRANCH, ManifestEntry, ManifestFile, Operation};
use crate::table::Table;
use crate::transaction::legacy_snapshot::{
    DefaultManifestProcess, SnapshotProduceOperation, SnapshotProducer,
};
use crate::transaction::{ActionCommit, StatelessAction};

/// RowDeltaAction commits data file additions, deletions, and delete-file
/// additions in a single atomic snapshot.
///
/// # Copy-on-Write
///
/// Rewrite the target files: call [`Self::add_data_files`] with the new
/// files and [`Self::remove_data_files`] with the originals.
///
/// # Merge-on-Read
///
/// Emit delete files instead of rewriting: call [`Self::add_delete_files`]
/// with position-delete or equality-delete files. Optionally add new data
/// files for MERGE INTO inserts.
#[derive(Clone)]
pub struct RowDeltaAction {
    /// New data files to add.
    added_data_files: Vec<DataFile>,
    /// Data files to mark as deleted.
    removed_data_files: Vec<DataFile>,
    /// Delete files to add (position or equality deletes).
    added_delete_files: Vec<DataFile>,
    /// Delete files to retire, e.g. a V3 deletion vector superseded by a new
    /// one for the same data file.
    removed_delete_files: Vec<DataFile>,
    /// Optional commit UUID for manifest file naming.
    commit_uuid: Option<Uuid>,
    /// Additional properties merged into the snapshot summary.
    snapshot_properties: HashMap<String, String>,
    /// Starting snapshot ID for optimistic concurrency control.
    starting_snapshot_id: Option<i64>,
    /// Branch to commit to; `None` means `main`.
    target_branch: Option<String>,
}

impl RowDeltaAction {
    pub(crate) fn new() -> Self {
        Self {
            added_data_files: vec![],
            removed_data_files: vec![],
            added_delete_files: vec![],
            removed_delete_files: vec![],
            commit_uuid: None,
            snapshot_properties: HashMap::default(),
            starting_snapshot_id: None,
            target_branch: None,
        }
    }

    /// Add new data files to the snapshot.
    pub fn add_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.added_data_files.extend(data_files);
        self
    }

    /// Mark data files as deleted in the snapshot (CoW path).
    pub fn remove_data_files(mut self, data_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.removed_data_files.extend(data_files);
        self
    }

    /// Add delete files (position or equality deletes) to the snapshot.
    pub fn add_delete_files(mut self, delete_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.added_delete_files.extend(delete_files);
        self
    }

    /// Retire delete files in the same snapshot.
    ///
    /// SQE PATCH (V3 deletion vectors): a snapshot may hold at most one
    /// deletion vector per data file, so a writer that deletes more rows from
    /// a file merges the old vector into a new one and removes the old one
    /// here, like iceberg-java's `RowDelta.removeDeletes`.
    pub fn remove_delete_files(mut self, delete_files: impl IntoIterator<Item = DataFile>) -> Self {
        self.removed_delete_files.extend(delete_files);
        self
    }

    /// Set commit UUID for deterministic manifest naming.
    pub fn set_commit_uuid(mut self, commit_uuid: Uuid) -> Self {
        self.commit_uuid = Some(commit_uuid);
        self
    }

    /// Replace snapshot summary properties.
    pub fn set_snapshot_properties(mut self, snapshot_properties: HashMap<String, String>) -> Self {
        self.snapshot_properties = snapshot_properties;
        self
    }

    /// Require the commit to apply on top of this snapshot ID. A concurrent
    /// writer advancing the current snapshot produces a retryable DataInvalid
    /// error, matching Java's `RowDelta.validateFromSnapshot`.
    pub fn validate_from_snapshot(mut self, snapshot_id: i64) -> Self {
        self.starting_snapshot_id = Some(snapshot_id);
        self
    }

    /// Set the branch this row delta commits to.
    ///
    /// SQE PATCH (#821): `FastAppendAction` and `RewriteFilesAction` take a
    /// target branch; this brings `RowDeltaAction` in line so a transaction
    /// can stage every kind of write on its own branch.
    /// [`Self::validate_from_snapshot`] then checks the branch head, not `main`.
    pub fn set_target_branch(mut self, target_branch: String) -> Self {
        self.target_branch = Some(target_branch);
        self
    }
}

#[async_trait]
impl StatelessAction for RowDeltaAction {
    async fn commit(&self, table: &Table) -> Result<ActionCommit> {
        // Reject empty row deltas early: matches Java behaviour.
        if self.added_data_files.is_empty()
            && self.removed_data_files.is_empty()
            && self.added_delete_files.is_empty()
            && self.removed_delete_files.is_empty()
        {
            return Err(crate::Error::new(
                crate::ErrorKind::DataInvalid,
                "RowDeltaAction is empty: add at least one data or delete file",
            ));
        }

        // Conflict detection: the target branch must still be at the
        // expected snapshot.
        let branch = self.target_branch.as_deref().unwrap_or(MAIN_BRANCH);
        let branch_head = table
            .metadata()
            .snapshot_for_ref(branch)
            .map(|s| s.snapshot_id());
        if let Some(expected_snapshot_id) = self.starting_snapshot_id
            && branch_head != Some(expected_snapshot_id)
        {
            return Err(crate::Error::new(
                crate::ErrorKind::DataInvalid,
                format!(
                    "RowDelta conflict: expected snapshot {expected_snapshot_id}, current {branch_head:?}"
                ),
            ));
        }

        // The fork's SnapshotProducer already handles removed_data_files and
        // added_delete_files directly. We only need to provide the operation
        // classification and let DefaultManifestProcess carry the manifests.
        let mut snapshot_producer = SnapshotProducer::new(
            table,
            self.commit_uuid.unwrap_or_else(Uuid::now_v7),
            None, // snapshot_id - auto-generate
            self.snapshot_properties.clone(),
            self.added_data_files.clone(),
            self.added_delete_files.clone(),
            self.removed_data_files.clone(),
            self.removed_delete_files.clone(),
        );

        if let Some(target_branch) = &self.target_branch {
            snapshot_producer.set_target_branch(target_branch.clone());
        }

        snapshot_producer.validate_added_files(&self.added_data_files)?;
        snapshot_producer.validate_added_files(&self.added_delete_files)?;
        if !self.removed_delete_files.is_empty() {
            // Rewrites the delete manifests without the retired files.
            // Same manifest-load fan-out ReplaceFilesAction defaults to.
            snapshot_producer.enable_delete_filter_manager(16)?;
        }

        let operation = RowDeltaOperation {
            has_removed_data: !self.removed_data_files.is_empty(),
            has_added_deletes: !self.added_delete_files.is_empty(),
        };

        snapshot_producer
            .commit(operation, DefaultManifestProcess)
            .await
    }
}

/// Classifies a RowDelta commit as `Append` or `Overwrite` and produces the
/// manifest entries the snapshot needs.
struct RowDeltaOperation {
    has_removed_data: bool,
    has_added_deletes: bool,
}

impl SnapshotProduceOperation for RowDeltaOperation {
    /// Classification logic from Java `BaseRowDelta.operation()`:
    ///
    /// - Has removed data files OR delete files -> `Overwrite`
    /// - Otherwise (adds only) -> `Append`
    fn operation(&self) -> Operation {
        if self.has_removed_data || self.has_added_deletes {
            Operation::Overwrite
        } else {
            Operation::Append
        }
    }

    /// No custom manifest entries beyond what `SnapshotProducer` already
    /// generates via `removed_data_file_paths` filtering.
    fn delete_entries(
        &self,
        _snapshot_produce: &SnapshotProducer,
    ) -> impl Future<Output = Result<Vec<ManifestEntry>>> + Send {
        async { Ok(vec![]) }
    }

    /// Preserve all existing manifests. Any entries that match a removed
    /// data file path are filtered out by `SnapshotProducer::manifest_file`
    /// through the `removed_data_file_paths` set.
    fn existing_manifest(
        &self,
        snapshot_produce: &mut SnapshotProducer<'_>,
    ) -> impl Future<Output = Result<Vec<ManifestFile>>> + Send {
        let table = snapshot_produce.table;
        async move {
            let Some(snapshot) = table.metadata().current_snapshot() else {
                return Ok(vec![]);
            };
            let manifest_list = table.manifest_list_reader(snapshot).load().await?;
            Ok(manifest_list.entries().to_vec())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use crate::TableUpdate;
    use crate::spec::{DataContentType, DataFileBuilder, DataFileFormat, Literal, Struct};
    use crate::transaction::tests::make_v2_minimal_table;
    use crate::transaction::action::test_commit::CommitOnce;
    use crate::transaction::Transaction;

    fn data_file(path: &str) -> crate::spec::DataFile {
        let table = make_v2_minimal_table();
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(10)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(100))]))
            .build()
            .unwrap()
    }

    fn equality_delete_file(path: &str) -> crate::spec::DataFile {
        let table = make_v2_minimal_table();
        DataFileBuilder::default()
            .content(DataContentType::EqualityDeletes)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(50)
            .record_count(3)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(100))]))
            .equality_ids(Some(vec![1]))
            .build()
            .unwrap()
    }

    fn position_delete_file(path: &str) -> crate::spec::DataFile {
        let table = make_v2_minimal_table();
        DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(50)
            .record_count(5)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(100))]))
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn test_row_delta_add_only() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let action = tx.row_delta().add_data_files(vec![data_file("test/1.parquet")]);
        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();

        assert!(matches!(&updates[0], TableUpdate::AddSnapshot { .. }));
        if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            assert_eq!(snapshot.summary().operation, crate::spec::Operation::Append);
        }
    }

    #[tokio::test]
    async fn test_row_delta_remove_only() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);
        let action = tx
            .row_delta()
            .remove_data_files(vec![data_file("test/old.parquet")]);

        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();

        if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            assert_eq!(
                snapshot.summary().operation,
                crate::spec::Operation::Overwrite
            );
        }
    }

    #[tokio::test]
    async fn test_row_delta_add_and_remove() {
        // CoW-shape update: remove old, add new.
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let action = tx
            .row_delta()
            .remove_data_files(vec![data_file("test/old.parquet")])
            .add_data_files(vec![data_file("test/new.parquet")]);

        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();

        if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            assert_eq!(
                snapshot.summary().operation,
                crate::spec::Operation::Overwrite
            );
        }
    }

    #[tokio::test]
    async fn test_row_delta_with_snapshot_properties() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let mut props = HashMap::new();
        props.insert("key".to_string(), "value".to_string());

        let action = tx
            .row_delta()
            .set_snapshot_properties(props)
            .add_data_files(vec![data_file("test/1.parquet")]);

        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();

        if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            assert_eq!(
                snapshot.summary().additional_properties.get("key").unwrap(),
                "value"
            );
        }
    }

    #[tokio::test]
    async fn test_row_delta_validate_from_snapshot_stale() {
        // Table has no snapshot, so any expected snapshot id is stale.
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let action = tx
            .row_delta()
            .validate_from_snapshot(99999)
            .add_data_files(vec![data_file("test/1.parquet")]);

        let result = Arc::new(action).commit(&table).await;
        match result {
            Ok(_) => panic!("expected DataInvalid error for stale snapshot"),
            Err(e) => assert_eq!(e.kind(), crate::ErrorKind::DataInvalid),
        }
    }

    /// Applies `action` to `table` the way `Transaction::do_commit` does and
    /// returns the updated table.
    async fn apply_row_delta(
        table: crate::table::Table,
        action: super::RowDeltaAction,
    ) -> crate::table::Table {
        let commit = Arc::new(action).commit(&table).await.unwrap();
        Transaction::apply(table, commit, &mut vec![], &mut vec![]).unwrap()
    }

    #[tokio::test]
    async fn test_row_delta_target_branch_chains_on_the_branch() {
        let table = make_v2_minimal_table();
        let branch = "sqe-txn-1".to_string();

        // First write creates the branch; main stays without a snapshot.
        let first = Transaction::new(&table)
            .row_delta()
            .set_target_branch(branch.clone())
            .add_data_files(vec![data_file("test/1.parquet")]);
        let table = apply_row_delta(table, first).await;
        let first_id = table.metadata().snapshot_for_ref(&branch).unwrap().snapshot_id();
        assert_eq!(table.metadata().current_snapshot_id(), None);

        // Second write validates against and chains on the branch head.
        let second = Transaction::new(&table)
            .row_delta()
            .set_target_branch(branch.clone())
            .validate_from_snapshot(first_id)
            .add_delete_files(vec![equality_delete_file("test/del.parquet")]);
        let table = apply_row_delta(table, second).await;
        let head = table.metadata().snapshot_for_ref(&branch).unwrap();
        assert_ne!(head.snapshot_id(), first_id);
        assert_eq!(head.parent_snapshot_id(), Some(first_id));
        assert_eq!(table.metadata().current_snapshot_id(), None);
    }

    #[tokio::test]
    async fn test_row_delta_target_branch_stale_branch_is_a_conflict() {
        let table = make_v2_minimal_table();
        let first = Transaction::new(&table)
            .row_delta()
            .set_target_branch("b".to_string())
            .add_data_files(vec![data_file("test/1.parquet")]);
        let table = apply_row_delta(table, first).await;

        let stale = Transaction::new(&table)
            .row_delta()
            .set_target_branch("b".to_string())
            .validate_from_snapshot(99999)
            .add_data_files(vec![data_file("test/2.parquet")]);
        let err = Arc::new(stale).commit(&table).await.err().unwrap();
        assert_eq!(err.kind(), crate::ErrorKind::DataInvalid);
    }

    #[tokio::test]
    async fn test_row_delta_empty_action() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);
        let action = tx.row_delta();
        assert!(Arc::new(action).commit(&table).await.is_err());
    }

    #[tokio::test]
    async fn test_row_delta_incompatible_partition_value() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let bad_file = DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("test/bad.parquet".to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(100)
            .record_count(10)
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::string("wrong"))]))
            .build()
            .unwrap();

        let action = tx.row_delta().add_data_files(vec![bad_file]);
        assert!(Arc::new(action).commit(&table).await.is_err());
    }

    /// Phase E acceptance test: 3 data files + 2 position-delete files + 1
    /// equality-delete file commit as one `Overwrite` snapshot.
    #[tokio::test]
    async fn test_row_delta_mixed_data_and_deletes() {
        let table = make_v2_minimal_table();
        let tx = Transaction::new(&table);

        let data_files = vec![
            data_file("s3://bucket/data-1.parquet"),
            data_file("s3://bucket/data-2.parquet"),
            data_file("s3://bucket/data-3.parquet"),
        ];
        let position_deletes = vec![
            position_delete_file("s3://bucket/pos-del-1.parquet"),
            position_delete_file("s3://bucket/pos-del-2.parquet"),
        ];
        let equality_deletes = vec![equality_delete_file("s3://bucket/eq-del-1.parquet")];

        let mut all_deletes = position_deletes;
        all_deletes.extend(equality_deletes);

        let action = tx
            .row_delta()
            .add_data_files(data_files)
            .add_delete_files(all_deletes);

        let mut action_commit = Arc::new(action).commit(&table).await.unwrap();
        let updates = action_commit.take_updates();

        if let TableUpdate::AddSnapshot { snapshot } = &updates[0] {
            assert_eq!(
                snapshot.summary().operation,
                crate::spec::Operation::Overwrite,
                "RowDelta with delete files should be Overwrite"
            );
            let summary = &snapshot.summary().additional_properties;
            // added-data-files = 3
            assert_eq!(
                summary.get("added-data-files").map(String::as_str),
                Some("3"),
                "should report 3 added data files; summary={summary:?}"
            );
            // added-delete-files = 3 (2 position + 1 equality)
            assert_eq!(
                summary.get("added-delete-files").map(String::as_str),
                Some("3"),
                "should report 3 added delete files; summary={summary:?}"
            );
        } else {
            panic!("expected AddSnapshot update; got {:?}", updates[0]);
        }
    }

    /// A V3 deletion vector for `data_path`: a Puffin blob naming its file.
    fn deletion_vector(path: &str, data_path: &str) -> crate::spec::DataFile {
        let table = crate::transaction::tests::make_v3_minimal_table();
        DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Puffin)
            .file_size_in_bytes(50)
            .record_count(2)
            .referenced_data_file(Some(data_path.to_string()))
            .content_offset(Some(4))
            .content_size_in_bytes(Some(40))
            .partition_spec_id(table.metadata().default_partition_spec_id())
            .partition(Struct::from_iter([Some(Literal::long(100))]))
            .build()
            .unwrap()
    }

    /// Spec: "Position delete files must not be added to v3 tables".
    #[tokio::test]
    async fn test_v3_rejects_position_delete_files() {
        let table = crate::transaction::tests::make_v3_minimal_table();

        let row_delta = Transaction::new(&table)
            .row_delta()
            .add_delete_files(vec![position_delete_file("test/pos-del.parquet")]);
        let err = Arc::new(row_delta).commit(&table).await.err().expect("must reject");
        assert!(err.to_string().contains("must not be added to v3"), "{err}");

        // Fast append takes data files only, so it refuses before the v3 check.
        let append = Transaction::new(&table)
            .fast_append()
            .add_data_files(vec![position_delete_file("test/pos-del.parquet")]);
        let err = Arc::new(append).commit(&table).await.err().expect("must reject");
        assert!(err.to_string().contains("Only data content type is allowed"), "{err}");
    }

    #[tokio::test]
    async fn test_v3_accepts_deletion_vector() {
        let table = crate::transaction::tests::make_v3_minimal_table();
        let action = Transaction::new(&table)
            .row_delta()
            .add_delete_files(vec![deletion_vector("test/dv.puffin", "test/data.parquet")]);
        Arc::new(action).commit(&table).await.unwrap();
    }
}
