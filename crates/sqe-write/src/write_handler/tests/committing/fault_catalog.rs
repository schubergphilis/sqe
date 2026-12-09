//! A catalog that fails chosen calls, for the commit failure paths.
//!
//! [`FaultCatalog`] delegates everything to an inner catalog. A [`Fault`]
//! armed on an [`Op`] makes the next calls of that kind fail with the error a
//! real REST catalog produces; with [`Fault::applied`] the call is first sent
//! to the inner catalog, so the commit LANDS and the caller still sees an
//! error (an unknown commit state: the 5xx that arrives after the catalog
//! persisted the change).
//!
//! A transaction publishes through the catalog its last branch commit was
//! bound to, so [`bind_faults`] swaps that catalog for a wrapper over the
//! real session catalog after the writes ran.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use iceberg::table::Table as IcebergTable;
use iceberg::{
    Catalog, Error, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent,
    TableUpdate,
};

use crate::test_support::sqlite_rig::SqliteRig;

/// The catalog calls a fault can be armed on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Op {
    UpdateTable,
    CommitTransaction,
    LoadTable,
    DropTable,
}

/// One armed failure.
#[derive(Debug, Clone)]
pub(super) struct Fault {
    kind: ErrorKind,
    message: &'static str,
    retryable: bool,
    apply_first: bool,
    publish_only: bool,
    remaining: usize,
}

impl Fault {
    fn new(kind: ErrorKind, message: &'static str, retryable: bool) -> Self {
        Self {
            kind,
            message,
            retryable,
            apply_first: false,
            publish_only: false,
            remaining: 1,
        }
    }

    /// HTTP 409 as the REST catalog reports it: `CatalogCommitConflicts`,
    /// retryable.
    pub(super) fn conflict() -> Self {
        Self::new(
            ErrorKind::CatalogCommitConflicts,
            "CatalogCommitConflicts, one or more requirements failed. The client may retry.",
            true,
        )
    }

    /// The same 409 without the `retryable` flag, so the commit's own inner
    /// retry does not swallow it and the caller's retry loop sees it.
    pub(super) fn conflict_not_retried_inside_commit() -> Self {
        Self::new(
            ErrorKind::CatalogCommitConflicts,
            "CatalogCommitConflicts, one or more requirements failed.",
            false,
        )
    }

    /// HTTP 5xx on a commit: `Unexpected`, not retryable, outcome unknown.
    pub(super) fn server_error() -> Self {
        Self::new(
            ErrorKind::Unexpected,
            "An unknown server-side problem occurred; the commit state is unknown.",
            false,
        )
    }

    /// A catalog that cannot commit several tables at once.
    pub(super) fn unsupported() -> Self {
        Self::new(
            ErrorKind::FeatureUnsupported,
            "the REST catalog cannot commit several tables atomically",
            false,
        )
    }

    /// Fail this many calls (default one).
    pub(super) fn times(mut self, n: usize) -> Self {
        self.remaining = n;
        self
    }

    /// Fail every call until cleared.
    pub(super) fn always(self) -> Self {
        self.times(usize::MAX)
    }

    /// Send the call to the inner catalog first, then fail: the change lands
    /// and the caller is told it may not have.
    pub(super) fn applied(mut self) -> Self {
        self.apply_first = true;
        self
    }

    /// Fail only commits that move `main`, i.e. the COMMIT publish; commits
    /// that drop or create a branch go through.
    pub(super) fn publish_only(mut self) -> Self {
        self.publish_only = true;
        self
    }

    fn error(&self) -> Error {
        Error::new(self.kind, self.message).with_retryable(self.retryable)
    }
}

fn moves_main(updates: &[TableUpdate]) -> bool {
    updates
        .iter()
        .any(|u| matches!(u, TableUpdate::SetSnapshotRef { ref_name, .. } if ref_name == "main"))
}

#[derive(Debug)]
pub(super) struct FaultCatalog {
    inner: Arc<dyn Catalog>,
    faults: Mutex<HashMap<Op, Fault>>,
    calls: Mutex<HashMap<Op, usize>>,
}

impl FaultCatalog {
    pub(super) fn new(inner: Arc<dyn Catalog>) -> Self {
        Self {
            inner,
            faults: Mutex::new(HashMap::new()),
            calls: Mutex::new(HashMap::new()),
        }
    }

    /// Arm `fault` on `op`, replacing any earlier one.
    pub(super) fn arm(&self, op: Op, fault: Fault) {
        self.faults.lock().expect("faults").insert(op, fault);
    }

    /// Disarm `op`: later calls go through.
    pub(super) fn clear(&self, op: Op) {
        self.faults.lock().expect("faults").remove(&op);
    }

    /// How many times `op` was called, failed or not.
    pub(super) fn calls(&self, op: Op) -> usize {
        self.calls
            .lock()
            .expect("calls")
            .get(&op)
            .copied()
            .unwrap_or(0)
    }

    /// Count the call and take one use of the armed fault, if it applies.
    fn take(&self, op: Op, moves_main_now: bool) -> Option<Fault> {
        *self.calls.lock().expect("calls").entry(op).or_default() += 1;
        let mut faults = self.faults.lock().expect("faults");
        let fault = faults.get_mut(&op)?;
        if fault.remaining == 0 || (fault.publish_only && !moves_main_now) {
            return None;
        }
        if fault.remaining != usize::MAX {
            fault.remaining -= 1;
        }
        Some(fault.clone())
    }
}

/// Make `txn` publish through a [`FaultCatalog`] over the rig's session
/// catalog. Call after the transaction's writes: the writes bind the real
/// catalog, and this replaces it under the same key.
pub(super) async fn bind_faults(
    rig: &SqliteRig,
    txn: &Arc<sqe_catalog::txn::TxnScope>,
) -> Arc<FaultCatalog> {
    let faults = Arc::new(FaultCatalog::new(rig.session_catalog().await.as_catalog()));
    let key = txn
        .catalog_key()
        .expect("the transaction wrote, so a catalog is bound");
    txn.bind_catalog(key, faults.clone());
    faults
}

#[async_trait::async_trait]
impl Catalog for FaultCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<IcebergTable> {
        self.inner.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<IcebergTable> {
        if let Some(fault) = self.take(Op::LoadTable, false) {
            return Err(fault.error());
        }
        self.inner.load_table(table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        if let Some(fault) = self.take(Op::DropTable, false) {
            if fault.apply_first {
                self.inner.drop_table(table).await?;
            }
            return Err(fault.error());
        }
        self.inner.drop_table(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<IcebergTable> {
        self.inner.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<IcebergTable> {
        if let Some(fault) = self.take(Op::UpdateTable, moves_main(commit.updates())) {
            if fault.apply_first {
                self.inner.update_table(commit).await?;
            }
            return Err(fault.error());
        }
        self.inner.update_table(commit).await
    }

    fn supports_commit_transaction(&self) -> bool {
        self.inner.supports_commit_transaction()
    }

    async fn commit_transaction(&self, commits: Vec<TableCommit>) -> iceberg::Result<()> {
        let publishes = commits.iter().any(|c| moves_main(c.updates()));
        if let Some(fault) = self.take(Op::CommitTransaction, publishes) {
            if fault.apply_first {
                self.inner.commit_transaction(commits).await?;
            }
            return Err(fault.error());
        }
        self.inner.commit_transaction(commits).await
    }
}
