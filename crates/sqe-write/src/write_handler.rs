use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use arrow::compute::filter_record_batch;
use arrow_array::RecordBatch;
use arrow_schema::Schema as ArrowSchema;
use datafusion::common::TableReference;
use datafusion::datasource::{provider_as_source, MemTable};
use datafusion::logical_expr::{dml::InsertOp, LogicalPlan, LogicalPlanBuilder};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::SessionContext as DFSessionContext;
use futures::{StreamExt, TryStreamExt};
use iceberg::arrow::arrow_schema_to_schema_auto_assign_ids;
use iceberg::spec::{
    DataContentType, DataFile, FormatVersion, ManifestStatus, NestedField, Schema as IcebergSchema,
    MAIN_BRANCH,
};
use iceberg::table::Table as IcebergTable;
use iceberg::transaction::{ApplyTransactionAction, ReplaceTableShapeAction, Transaction};
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use sqlparser::ast::{ObjectName, Statement};
use tracing::{info, warn};
use uuid::Uuid;

use sqe_catalog::puffin_stats::{puffin_stats_enabled, ColumnSketches, ThetaSketchAccumulator};
use sqe_catalog::{SessionCatalog, TableMetadataCache};
use sqe_core::table_properties::{
    resolve_delete_mode, resolve_merge_mode, resolve_update_mode, WriteMode,
};
use sqe_core::{Session, SqeConfig, SqeError, SqeErrorCode};
use tracing::instrument;

use crate::commit::{commit_with_retry, is_conflict_message};
use crate::ident::{catalog_qualifier, fold_unquoted_ident, resolve_table_ident};
use crate::writer::{
    new_upload_tracker, project_to_identifier_columns, resolve_write_compression,
    write_data_files_streaming_with_metrics, write_data_files_with_metrics,
    write_equality_delete_key_files, FanoutLimits, PositionDeleteWriter, WriteCleanupGuard,
};
use sqe_compaction::write_memory::{TrackedBatchBuffer, WriteReservation};

mod ctas_replace;
mod ctas_rollback;
mod ingest;
mod snapshot_props;
mod table_props;
pub(crate) mod trino_props;
pub use ingest::{IngestMode, IngestOutcome, OnExisting, OnMissing};
use table_props::{commit_properties, sql_expr_to_property_string, with_properties};
pub(crate) use table_props::{
    create_table_options_as_slice, create_table_properties, declared_json_columns,
    record_json_columns, replace_in_place_properties, replace_shape_properties, PropertyChanges,
};

/// Target table, explicit column list and OVERWRITE flag of an INSERT.
fn insert_target(stmt: &Statement) -> sqe_core::Result<(&ObjectName, &[ObjectName], bool)> {
    match stmt {
        Statement::Insert(ins) => {
            if ins.partitioned.is_some() {
                return Err(SqeError::NotImplemented(
                    "INSERT OVERWRITE with a static PARTITION (col=val) clause is not supported; \
                     omit the PARTITION clause for dynamic partition overwrite"
                        .into(),
                ));
            }
            match &ins.table {
                sqlparser::ast::TableObject::TableName(name) => {
                    Ok((name, &ins.columns, ins.overwrite))
                }
                other => Err(SqeError::with_code(
                    SqeErrorCode::NotSupported,
                    format!("INSERT INTO table functions not supported: {other}"),
                )),
            }
        }
        other => Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("Expected Insert statement, got: {other}"),
        )),
    }
}

/// Check an INSERT's projected columns against the target table's schema
/// before execution starts (architecture review 505).
///
/// Arity is an error. Without this the mismatch surfaces deep inside the write
/// task: a wider SELECT used to index past the end of the stamped schema and
/// panic (the client saw a generic internal error and the log a panic), and a
/// narrower one failed at `RecordBatch::try_new` after the full SELECT had run
/// and the first parquet part had been opened.
///
/// Names are NOT an error: INSERT matches columns positionally per the SQL
/// standard, so `INSERT INTO t SELECT b, a FROM s` legitimately swaps them.
/// A positional name difference is logged at info so an operator can spot an
/// accidental swap.
fn check_insert_arity(
    source_columns: &[String],
    target_schema: &IcebergSchema,
    table_ident: &TableIdent,
) -> sqe_core::Result<()> {
    let target_fields = target_schema.as_struct().fields();
    if source_columns.len() != target_fields.len() {
        return Err(SqeError::with_code(
            SqeErrorCode::SemanticError,
            format!(
                "INSERT has {} columns but target has {}",
                source_columns.len(),
                target_fields.len()
            ),
        ));
    }
    let swapped: Vec<String> = source_columns
        .iter()
        .zip(target_fields.iter())
        .filter(|(src, tgt)| !src.eq_ignore_ascii_case(&tgt.name))
        .map(|(src, tgt)| format!("{src} -> {}", tgt.name))
        .collect();
    if !swapped.is_empty() {
        info!(
            table = %table_ident,
            positions = %swapped.join(", "),
            "INSERT column names differ from the target's in the same position; \
             columns are written positionally"
        );
    }
    Ok(())
}

/// Rewrap the source SELECT of an `INSERT INTO t (c1, c2, ...) SELECT ...` so
/// the resulting projection matches the target table's column order.
///
/// The user-supplied column list maps SELECT-output position `i` to target
/// column `columns[i]`. Without this rewrite the writer stamps Iceberg field
/// IDs positionally over the source's Arrow schema, silently swapping
/// matching-type columns. We wrap the SELECT in a subquery, alias each
/// projected column by the explicit target name, then re-project in the
/// target schema's declared order. Columns absent from `columns` are written
/// as their `write_default`, or NULL when they have none (#828).
fn reorder_insert_select(
    select_sql: &str,
    // sqlparser 0.62: INSERT column list is Vec<ObjectName> (was Vec<Ident>).
    // Each entry is a bare column name; use its last identifier part.
    columns: &[sqlparser::ast::ObjectName],
    target_schema: &IcebergSchema,
) -> sqe_core::Result<String> {
    use std::collections::HashSet;

    let column_value = |c: &sqlparser::ast::ObjectName| -> String {
        c.0.last()
            .and_then(|p| p.as_ident())
            .map(|id| id.value.clone())
            .unwrap_or_default()
    };

    let target_fields = target_schema.as_struct().fields();
    let target_names: Vec<&str> = target_fields.iter().map(|f| f.name.as_str()).collect();

    if columns.len() > target_names.len() {
        return Err(SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            format!(
                "INSERT column list has {} entries but target table has {} columns",
                columns.len(),
                target_names.len(),
            ),
        ));
    }

    let mut seen: HashSet<String> = HashSet::new();
    let provided_lower: Vec<String> = columns
        .iter()
        .map(|c| column_value(c).to_ascii_lowercase())
        .collect();
    for name in &provided_lower {
        if !seen.insert(name.clone()) {
            return Err(SqeError::with_code(
                SqeErrorCode::DuplicateColumn,
                format!("INSERT column list contains duplicate column '{name}'"),
            ));
        }
        if !target_names.iter().any(|t| t.eq_ignore_ascii_case(name)) {
            return Err(SqeError::with_code(
                SqeErrorCode::ColumnNotFound,
                format!("INSERT column '{name}' does not exist in target table"),
            ));
        }
    }

    // The source SELECT yields N columns. Position i in that result is
    // the value destined for `columns[i]`. Alias each output by that target
    // name in a CTE, then project the full target schema with NULLs for
    // unprovided columns.
    let alias_list: Vec<String> = columns
        .iter()
        .map(|c| quote_ident(&column_value(c)))
        .collect();
    let alias_csv = alias_list.join(", ");

    let projection: Vec<String> = target_fields
        .iter()
        .map(|field| {
            let target = field.name.as_str();
            let lower = target.to_ascii_lowercase();
            if provided_lower.iter().any(|p| p == &lower) {
                Ok(quote_ident(target))
            } else {
                Ok(format!("{} AS {}", omitted_column_sql(field)?, quote_ident(target)))
            }
        })
        .collect::<sqe_core::Result<_>>()?;

    Ok(format!(
        "SELECT {} FROM ({}) AS __sqe_insert_src({})",
        projection.join(", "),
        select_sql,
        alias_csv,
    ))
}

/// The SQL an INSERT writes into `field` when the statement omits it: the
/// column's `write_default`, cast to the column type, or NULL when it has
/// none (#828).
///
/// The default goes through its Iceberg JSON form (decimals, dates and
/// timestamps are strings there) and `arrow_cast` from text, so every type
/// a text cast can parse is covered. Binary, fixed and UUID defaults are
/// bytes, so they are written as a hex literal (`X'..'`) instead.
pub(crate) fn omitted_column_sql(field: &iceberg::spec::NestedField) -> sqe_core::Result<String> {
    use iceberg::spec::{PrimitiveType, Type};

    let Some(default) = &field.write_default else {
        return Ok("NULL".to_string());
    };
    let unsupported = || {
        SqeError::NotImplemented(format!(
            "the DEFAULT of column '{}' ({}) cannot be applied on INSERT; \
             list the column and give its value",
            field.name, field.field_type
        ))
    };
    let text = match default.clone().try_into_json(&field.field_type) {
        Ok(serde_json::Value::Bool(b)) => b.to_string(),
        Ok(serde_json::Value::Number(n)) => n.to_string(),
        Ok(serde_json::Value::String(s)) => s,
        _ => return Err(unsupported()),
    };
    let arrow_type =
        iceberg::arrow::type_to_arrow_type(&field.field_type).map_err(|_| unsupported())?;
    match field.field_type.as_ref() {
        // The JSON form of binary and fixed is already hex; a UUID's is
        // its hyphenated text, which is hex once the hyphens go.
        Type::Primitive(PrimitiveType::Binary | PrimitiveType::Fixed(_) | PrimitiveType::Uuid) => {
            Ok(format!(
                "arrow_cast(X'{}', '{arrow_type}')",
                text.replace('-', "")
            ))
        }
        _ => Ok(format!(
            "arrow_cast('{}', '{arrow_type}')",
            text.replace('\'', "''")
        )),
    }
}

/// [`omitted_column_sql`] for every top-level column that has a
/// `write_default`, keyed by column name; MERGE INSERT looks them up.
pub(crate) fn write_default_sqls(
    schema: &IcebergSchema,
) -> sqe_core::Result<std::collections::HashMap<String, String>> {
    schema
        .as_struct()
        .fields()
        .iter()
        .filter(|f| f.write_default.is_some())
        .map(|f| Ok((f.name.clone(), omitted_column_sql(f)?)))
        .collect()
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Shared handle to the streaming-path sketch accumulator.
type SharedSketchAccumulator = Arc<std::sync::Mutex<ThetaSketchAccumulator>>;

/// Wrap a write stream so every batch also feeds the Puffin NDV sketches,
/// when `table` opted in via `write.puffin.stats`. Returns the stream
/// unchanged and `None` otherwise, so opted-out tables pay nothing.
fn tap_stream_for_puffin_sketches(
    table: &IcebergTable,
    stream: datafusion::execution::SendableRecordBatchStream,
) -> (
    datafusion::execution::SendableRecordBatchStream,
    Option<SharedSketchAccumulator>,
) {
    if !puffin_stats_enabled(table.metadata().properties()) {
        return (stream, None);
    }
    let acc: SharedSketchAccumulator = Arc::new(std::sync::Mutex::new(
        ThetaSketchAccumulator::new(table.metadata().current_schema()),
    ));
    let tap = Arc::clone(&acc);
    let schema = stream.schema();
    let tapped = stream.inspect(move |item| {
        if let Ok(batch) = item {
            // A poisoned lock means an earlier panic in this task; skipping
            // the sketch update loses statistics, never data.
            if let Ok(mut guard) = tap.lock() {
                guard.update(batch);
            }
        }
    });
    let stream: datafusion::execution::SendableRecordBatchStream =
        Box::pin(RecordBatchStreamAdapter::new(schema, Box::pin(tapped)));
    (stream, Some(acc))
}

/// Take the accumulated sketches once the writer has drained the stream.
/// `None` when the table did not opt in or no batch was ever seen.
fn finish_puffin_sketches(acc: Option<SharedSketchAccumulator>) -> Option<ColumnSketches> {
    let acc = acc?;
    let acc = Arc::try_unwrap(acc).ok()?.into_inner().ok()?;
    if acc.is_empty() {
        return None;
    }
    Some(acc.finish())
}

/// How many rows a MoR position DELETE newly hides in one data file (514).
///
/// `raw_matches` is the number of WHERE matches found by the raw,
/// position-preserving scan — the scan that produces the physical positions,
/// and the one that must stay raw because position deletes address physical
/// offsets. `live_matches` is `Some(n)` when the file carries live delete
/// files and the same predicate was re-evaluated over a delete-aware read of
/// it, and `None` when the file has no delete files (every raw match is then
/// live by construction).
///
/// A row an earlier DELETE already hid is re-marked by the raw scan but is not
/// deleted again, so it must not be counted: otherwise the second run of an
/// idempotent `DELETE ... WHERE x = 1` reports the same non-zero count as the
/// first. `min` clamps the pathological case where the delete-aware read
/// somehow returns more matches than the raw one (a snapshot skew between the
/// two reads) so the count can never exceed the positions actually marked.
pub(crate) fn newly_deleted_row_count(raw_matches: usize, live_matches: Option<usize>) -> usize {
    match live_matches {
        Some(live) => live.min(raw_matches),
        None => raw_matches,
    }
}

/// V3 merge-on-read DELETE for one data file.
///
/// Unions the file's existing deletes (its deletion vector and any position
/// delete files, from `task`) with `new_positions`, writes one deletion vector
/// holding the result, and returns it with the delete files it supersedes: the
/// old vector and position-delete files scoped to this data file. Position
/// deletes that span several data files stay; the new vector already carries
/// their positions for this file and supersedes them for it.
async fn merge_into_deletion_vector(
    table: &IcebergTable,
    data_file: &DataFile,
    task: Option<&iceberg::scan::FileScanTask>,
    new_positions: Vec<i64>,
) -> sqe_core::Result<(Vec<DataFile>, Vec<DataFile>)> {
    let failed = |what: String| SqeError::with_code(SqeErrorCode::ExecutionFailed, what);
    let mut positions = match task {
        Some(task) => iceberg::arrow::load_position_deletes(table.file_io().clone(), task)
            .await
            .map_err(|e| {
                failed(format!(
                    "Failed to load existing deletes of {}: {e}",
                    data_file.file_path()
                ))
            })?,
        None => iceberg::delete_vector::DeleteVector::default(),
    };
    for pos in new_positions {
        let pos = u64::try_from(pos).map_err(|_| failed(format!("negative row position {pos}")))?;
        positions.insert(pos);
    }
    let vectors = crate::writer::write_deletion_vectors(
        table,
        vec![(data_file.clone(), positions.iter().collect())],
    )
    .await?;

    // Scan-task DV offsets are unsigned copies of the manifest's i64 fields.
    let signed = |v: Option<u64>| v.and_then(|v| i64::try_from(v).ok());
    let mut retired = Vec::new();
    for old in task.map(|t| t.deletes()).unwrap_or_default() {
        if old.file_type() != DataContentType::PositionDeletes
            || old.referenced_data_file() != Some(data_file.file_path())
        {
            continue;
        }
        // Removal matches on (path, content offset, content size); the rest
        // feeds the snapshot summary's removed-delete counts.
        retired.push(
            iceberg::spec::DataFileBuilder::default()
                .content(DataContentType::PositionDeletes)
                .file_path(old.file_path().to_string())
                .file_format(old.file_format())
                // Planned from a manifest, so the size is set; it only feeds the summary.
                .file_size_in_bytes(old.file_size_in_bytes().unwrap_or(0))
                .record_count(old.record_count().unwrap_or(0))
                .referenced_data_file(old.referenced_data_file().map(str::to_string))
                .content_offset(signed(old.content_offset()))
                .content_size_in_bytes(signed(old.content_size_in_bytes()))
                .partition_spec_id(old.partition_spec_id())
                .partition(data_file.partition().clone())
                .build()
                .map_err(|e| failed(format!("Failed to describe retired delete file: {e}")))?,
        );
    }
    Ok((vectors, retired))
}

/// Sum of the manifest `record_count` over a set of data files.
///
/// The truncate paths drop whole files, so the number of rows they removed is
/// known from metadata alone; reporting it beats handing the driver an empty
/// result it renders as "unknown" (514).
///
/// Caveat: on a table that still carries live position or equality deletes,
/// some of those rows were already hidden, so this over-reports by the number
/// of live delete records. Counting exactly would mean a full delete-aware
/// scan of a table that is about to be emptied anyway.
pub(crate) fn data_file_record_count(files: &[DataFile]) -> usize {
    files.iter().map(|f| f.record_count() as usize).sum()
}

/// Build a single-row RecordBatch reporting affected row count.
/// Matches Trino's DML response which returns the update count.
///
/// Every DML handler (INSERT / DELETE / UPDATE / MERGE, including every early
/// return on a no-op) must return through this helper. A bare `Ok(vec![])` is
/// an empty *result set*, which ADBC, Trino JDBC and dbt each render
/// differently ("unknown", 0, or nothing at all) — so the same statement
/// reported different numbers depending on which early return it hit (514).
/// The `Result` return is already `#[must_use]`, so a dropped call stands out
/// in review; only DDL (CREATE TABLE / CTAS) legitimately returns no rows at all.
pub fn affected_rows_batch(count: u64) -> sqe_core::Result<Vec<RecordBatch>> {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field};
    let n = i64::try_from(count).map_err(|_| {
        SqeError::with_code(
            SqeErrorCode::InternalError,
            format!("rows_affected {count} does not fit in i64"),
        )
    })?;
    let schema = Arc::new(ArrowSchema::new(vec![Field::new("rows_affected", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![n]))]).map_err(
        |e| {
            SqeError::with_code(
                SqeErrorCode::InternalError,
                format!("failed to build rows_affected batch: {e}"),
            )
        },
    )?;
    Ok(vec![batch])
}

/// Run a planned one-row, one-column `COUNT(*)` query and return the value.
/// `label` names the caller in the error message. Shared by the MERGE
/// cardinality check and the empty-source affected-row count (501).
async fn scalar_count(df: datafusion::dataframe::DataFrame, label: &str) -> sqe_core::Result<i64> {
    let batches = df
        .collect()
        .await
        .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("{label} failed: {e}")))?;
    Ok(batches
        .first()
        .and_then(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
        })
        .map(|a| a.value(0))
        .unwrap_or(0))
}


/// Wrap a source SELECT `LogicalPlan` in a synthetic `LogicalPlan::Dml::Insert`
/// targeting the given (catalog, namespace, table) tuple, so the OpenLineage
/// extractor can produce both inputs (via the source's TableScans) and outputs
/// (via the wrapper's table_name) plus column lineage.
///
/// The write path does not normally plan the full INSERT statement through
/// DataFusion: it parses the SELECT, plans that, then streams batches to a
/// Parquet writer and commits via Iceberg. The lineage extractor needs a
/// write-shaped plan (`LogicalPlan::Dml`) to recognise an output dataset and
/// fan out column lineage. We synthesise that wrapper here purely for lineage
/// capture; the wrapper plan is never executed.
///
/// The target stub's schema is `target` when the write goes into an existing
/// table (INSERT: the table's own columns, which the extractor names the
/// output fields after, by position), else `source.schema()` (CTAS, and the
/// self-rewrites whose source IS the table).
fn build_lineage_insert_plan(
    source: LogicalPlan,
    target: Option<ArrowSchema>,
    catalog: &str,
    namespace: &str,
    table: &str,
) -> sqe_core::Result<LogicalPlan> {
    let arrow_schema: ArrowSchema = target.unwrap_or_else(|| source.schema().as_arrow().clone());
    let target_mem = MemTable::try_new(Arc::new(arrow_schema), vec![vec![]])
        .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to build lineage target stub: {e}")))?;
    let target_provider: Arc<dyn datafusion::catalog::TableProvider> = Arc::new(target_mem);
    let target_ref = TableReference::full(
        catalog.to_string(),
        namespace.to_string(),
        table.to_string(),
    );
    LogicalPlanBuilder::insert_into(
        source,
        target_ref,
        provider_as_source(target_provider),
        InsertOp::Append,
    )
    .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to build lineage INSERT wrapper: {e}")))?
    .build()
    .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to build lineage plan: {e}")))
}

/// Record the Iceberg snapshot a write committed on the lineage wrapper it
/// captured, so the emitter reports it as the OL `version` facet. The wrapper
/// is rebuilt with the id in its target stub's schema metadata
/// (`sqe_lineage::extract::SNAPSHOT_ID_METADATA_KEY`); anything other than a
/// captured `Dml` wrapper, or no snapshot, leaves `plan_out` as it is.
fn record_lineage_snapshot(
    plan_out: &mut Option<sqe_lineage::PlanOrHint>,
    snapshot_id: Option<i64>,
) {
    let Some(snapshot_id) = snapshot_id else {
        return;
    };
    let Some(sqe_lineage::PlanOrHint::Plan(plan)) = plan_out.as_mut() else {
        return;
    };
    let LogicalPlan::Dml(dml) = plan.as_ref() else {
        return;
    };
    let target = dml.target.schema();
    let mut metadata = target.metadata().clone();
    metadata.insert(
        sqe_lineage::extract::SNAPSHOT_ID_METADATA_KEY.to_string(),
        snapshot_id.to_string(),
    );
    let schema = target.as_ref().clone().with_metadata(metadata);
    let rebuilt = MemTable::try_new(Arc::new(schema), vec![vec![]]).and_then(|stub| {
        LogicalPlanBuilder::insert_into(
            dml.input.as_ref().clone(),
            dml.table_name.clone(),
            provider_as_source(Arc::new(stub)),
            InsertOp::Append,
        )?
        .build()
    });
    match rebuilt {
        Ok(wrapper) => **plan = wrapper,
        Err(e) => tracing::debug!(error = %e, "lineage: could not record the committed snapshot"),
    }
}

/// Extract the target table `ObjectName` from a `Statement::Delete`. Centralises
/// the FromTable + TableFactor matching so a future sqlparser variant change only
/// needs to be patched once.
pub fn delete_target_object_name(stmt: &Statement) -> sqe_core::Result<&ObjectName> {
    let delete = match stmt {
        Statement::Delete(d) => d,
        other => {
            return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                "Expected DELETE statement, got: {other}"
            )));
        }
    };
    let tables = match &delete.from {
        sqlparser::ast::FromTable::WithFromKeyword(tables) => tables,
        sqlparser::ast::FromTable::WithoutKeyword(tables) => tables,
    };
    let first = tables
        .first()
        .ok_or_else(|| SqeError::with_code(SqeErrorCode::ExecutionFailed, "DELETE statement has no target table".to_string()))?;
    match &first.relation {
        sqlparser::ast::TableFactor::Table { name, .. } => Ok(name),
        other => Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
            "Expected table name in DELETE, got: {other}"
        ))),
    }
}

/// Resolve the target `TableIdent` for a `Statement::Delete`. Combines the
/// `ObjectName` extraction with `parse_table_ref`; five DELETE handlers used
/// to inline this prologue.
fn resolve_delete_target_ident(
    stmt: &Statement,
    session: &Session,
) -> sqe_core::Result<TableIdent> {
    resolve_table_ident(delete_target_object_name(stmt)?, session)
}

/// Best-effort variant for the dispatcher: returns `None` instead of an error
/// so the dispatcher can fall through to a slower path that surfaces the same
/// error in context.
fn try_resolve_delete_target_ident(stmt: &Statement, session: &Session) -> Option<TableIdent> {
    delete_target_object_name(stmt)
        .ok()
        .and_then(|name| resolve_table_ident(name, session).ok())
}

/// Extract the target table `ObjectName` from a `Statement::Update`.
pub fn update_target_object_name(stmt: &Statement) -> sqe_core::Result<&ObjectName> {
    let table_factor = match stmt {
        Statement::Update(update) => &update.table,
        other => {
            return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                "Expected UPDATE statement, got: {other}"
            )));
        }
    };
    match &table_factor.relation {
        sqlparser::ast::TableFactor::Table { name, .. } => Ok(name),
        other => Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
            "Expected table name in UPDATE, got: {other}"
        ))),
    }
}

/// Resolve the target `TableIdent` for a `Statement::Update`. Mirrors
/// `resolve_delete_target_ident` so callers stay symmetric.
fn resolve_update_target_ident(
    stmt: &Statement,
    session: &Session,
) -> sqe_core::Result<TableIdent> {
    resolve_table_ident(update_target_object_name(stmt)?, session)
}

/// Best-effort variant for the dispatcher.
fn try_resolve_update_target_ident(stmt: &Statement, session: &Session) -> Option<TableIdent> {
    update_target_object_name(stmt)
        .ok()
        .and_then(|name| resolve_table_ident(name, session).ok())
}

/// Resolve the (catalog, namespace, table) tuple used to label a write target
/// in OL events. The catalog is the one the write resolves against
/// ([`resolve_target_catalog`]: the statement's qualifier, else the session
/// catalog), falling back to `resolve_default_catalog()` for an unqualified
/// statement in a session that names none. It used to be the configured
/// default always, so a write into a workspace catalog was labelled with the
/// default one. The OL `catalog_lookup` maps the name to its Iceberg catalog.
fn lineage_target_parts(
    config: &SqeConfig,
    session: &Session,
    name: &ObjectName,
    table_ident: &TableIdent,
) -> (String, String, String) {
    let catalog = resolve_target_catalog(catalog_qualifier(name), session)
        .filter(|c| !c.is_empty())
        .unwrap_or_else(|| config.resolve_default_catalog());
    // `NamespaceIdent::Display` joins parts with a literal dot, which matches
    // how the OL extractor parses `<catalog>.<schema>.<table>` (it splits on
    // dots in `parse_table_ref`). `to_url_string` uses the unit separator
    // and would be misread as a single-segment name.
    let namespace = table_ident.namespace().to_string();
    let table = table_ident.name().to_string();
    (catalog, namespace, table)
}

/// Build an Arrow schema from the Iceberg table's current schema. Used
/// to drive the policy probe that resolves row filters and column masks
/// for the DELETE / UPDATE WHERE evaluator.
/// Refuse an UPDATE whose `SET` names a column the table does not have (see
/// [`crate::merge_sql::check_set_columns`]), before any file is read.
fn check_update_set_columns(
    table: &IcebergTable,
    assignments: &[sqlparser::ast::Assignment],
) -> sqe_core::Result<()> {
    let columns: Vec<String> = table
        .metadata()
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|f| f.name.clone())
        .collect();
    crate::merge_sql::check_set_columns("UPDATE", assignments, &columns)
}

fn build_arrow_schema_for_table(table: &IcebergTable) -> sqe_core::Result<Arc<ArrowSchema>> {
    let iceberg_schema = table.metadata().current_schema();
    let arrow_schema = iceberg::arrow::schema_to_arrow_schema(iceberg_schema).map_err(|e| {
        SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("Iceberg -> Arrow schema: {e}"),
        )
    })?;
    Ok(Arc::new(arrow_schema))
}

/// Alias used inside the policy subquery to expose the stored value of a
/// column the caller reads through a mask or the row-filter guard. UPDATE's
/// CASE-ELSE branch must reference this so unchanged rows persist their
/// stored values instead of the masked (or guarded NULL) value. `nonce` is
/// fresh per statement evaluation so user SQL spliced into the same SELECT
/// cannot name the alias and read the raw value.
fn policy_raw_alias(col: &str, nonce: &str) -> String {
    format!("__pol_raw_{nonce}_{col}")
}

/// Alias of the row-filter verdict inside the policy subquery: TRUE exactly
/// when the caller's row filter admits the row, computed on stored values.
fn policy_admit_alias(nonce: &str) -> String {
    format!("__pol_admit_{nonce}")
}

/// Row-position column of the per-batch evaluators. The lifted `IN
/// (subquery)` LEFT JOINs (and UPDATE's decorrelated joins) return rows in
/// any order, while the callers line the result up with the batch by
/// position, so every evaluator orders by this column. Without it a hash
/// join's probe order deleted or updated the wrong rows.
fn policy_pos_alias(nonce: &str) -> String {
    format!("__pol_pos_{nonce}")
}

/// `batch` with a trailing `UInt64` row-position column named `pos`.
fn with_row_position(batch: &RecordBatch, pos: &str) -> sqe_core::Result<RecordBatch> {
    let mut fields: Vec<_> = batch.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(arrow_schema::Field::new(
        pos,
        arrow_schema::DataType::UInt64,
        false,
    )));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(arrow_array::UInt64Array::from_iter_values(
        0..batch.num_rows() as u64,
    )));
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).map_err(|e| {
        SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("Failed to add row positions: {e}"),
        )
    })
}

/// One batch from an evaluator's output, which must hold exactly one row per
/// input row: a join that dropped or repeated a row would misalign the
/// result with the batch, so that fails the statement instead.
fn concat_aligned(
    batches: Vec<RecordBatch>,
    expected: usize,
    what: &str,
) -> sqe_core::Result<Option<RecordBatch>> {
    let Some(first) = batches.first() else {
        return if expected == 0 {
            Ok(None)
        } else {
            Err(SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("{what} returned no rows for {expected} input rows"),
            ))
        };
    };
    let out = arrow::compute::concat_batches(&first.schema(), &batches).map_err(|e| {
        SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("Failed to combine {what} batches: {e}"),
        )
    })?;
    if out.num_rows() != expected {
        return Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!(
                "{what} returned {} rows for {expected} input rows",
                out.num_rows()
            ),
        ));
    }
    Ok(Some(out))
}

/// The match mask for a batch of `rows` rows from the row positions a WHERE
/// evaluation returned. A position out of range or returned twice means a
/// join repeated a row, which would misattribute the match, so that fails the
/// statement instead.
fn mask_from_positions(
    batches: &[RecordBatch],
    rows: usize,
) -> sqe_core::Result<arrow_array::BooleanArray> {
    let mut mask = vec![false; rows];
    for b in batches {
        let positions = b
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .ok_or_else(|| {
                SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    "WHERE evaluation did not return row positions",
                )
            })?;
        for p in positions.iter().flatten() {
            match mask.get_mut(p as usize) {
                Some(slot) if !*slot => *slot = true,
                _ => {
                    return Err(SqeError::with_code(
                        SqeErrorCode::ExecutionFailed,
                        format!("WHERE evaluation returned row {p} twice or out of {rows} rows"),
                    ))
                }
            }
        }
    }
    Ok(arrow_array::BooleanArray::from(mask))
}

/// `batch` with a trailing non-null boolean column `name` holding `mask`.
fn with_match_column(
    batch: &RecordBatch,
    name: &str,
    mask: &arrow_array::BooleanArray,
) -> sqe_core::Result<RecordBatch> {
    let mut fields: Vec<_> = batch.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(arrow_schema::Field::new(
        name,
        arrow_schema::DataType::Boolean,
        false,
    )));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(mask.clone()));
    RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), columns).map_err(|e| {
        SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("Failed to add the WHERE match column: {e}"),
        )
    })
}

/// Internal alias for the per-row WHERE verdict UPDATE reads instead of
/// re-evaluating the WHERE inside its CASE expressions.
fn policy_match_alias(nonce: &str) -> String {
    format!("__pol_match_{nonce}")
}

/// Refuse user SQL that names the internal `__pol_` aliases. The per-call
/// nonce already makes them unguessable.
fn refuse_internal_policy_aliases<'a>(
    stmt: &str,
    sqls: impl IntoIterator<Item = &'a str>,
) -> sqe_core::Result<()> {
    if sqls
        .into_iter()
        .any(|s| s.to_ascii_lowercase().contains("__pol_"))
    {
        return Err(SqeError::with_code(
            SqeErrorCode::AccessDenied,
            format!("{stmt} may not reference internal `__pol_` identifiers"),
        ));
    }
    Ok(())
}

/// Synthetic flag column marking the rows an UPDATE evaluation changed;
/// stripped before the batch leaves `apply_update`.
const UPDATE_CHANGED_COLUMN: &str = "__sqe_update_changed";

/// Combine the user's WHERE clause with the policy row filter's verdict, so
/// DELETE and UPDATE only act on rows the policy admits, matching PostgreSQL
/// RLS semantics on the SELECT path. The verdict is the admit column of the
/// policy relation ([`policy_projection_sql`]); the user's WHERE reads
/// columns through the row-filter guard there, so it never sees a hidden
/// row's values and cannot fail on them.
fn augment_where_with_row_filter(
    where_sql: &str,
    predicates: &sqe_policy::write_predicates::WritePolicyPredicates,
    orig_alias: &str,
    nonce: &str,
) -> String {
    match &predicates.row_filter_sql {
        Some(_) => format!(
            "({where_sql}) AND \"{orig_alias}\".\"{}\"",
            policy_admit_alias(nonce)
        ),
        None => where_sql.to_string(),
    }
}

/// FROM clause for the per-batch evaluator, plus the guard that deregisters
/// the masked view behind it (if any) on drop.
struct PolicyFrom {
    sql: String,
    _view: Option<MergeScratchCleanup>,
}

/// Build the FROM clause for the per-batch evaluator. With no policy this
/// is the scratch table aliased to the target name. Otherwise it is the
/// policy relation of [`policy_projection_sql`] over the scratch table. With
/// column masks that relation is a view planned in the separate mask context
/// ([`crate::policy_view`]) because a HASH mask calls the internal keyed
/// function, which the session planning the user's WHERE / SET cannot
/// resolve. A row filter alone stays inline.
async fn build_policy_from_clause(
    ctx: &DFSessionContext,
    scratch_table: &str,
    orig_alias: &str,
    schema: &ArrowSchema,
    predicates: &sqe_policy::write_predicates::WritePolicyPredicates,
    nonce: &str,
    raw_aliases: bool,
) -> sqe_core::Result<PolicyFrom> {
    let Some(select_sql) =
        policy_projection_sql(scratch_table, orig_alias, schema, predicates, nonce, raw_aliases)
    else {
        return Ok(PolicyFrom {
            sql: format!("{scratch_table} AS \"{orig_alias}\""),
            _view: None,
        });
    };
    if predicates.column_mask_sqls.is_empty() {
        return Ok(PolicyFrom {
            sql: format!("({select_sql}) AS \"{orig_alias}\""),
            _view: None,
        });
    }
    let view = format!(
        "datafusion.public.{DML_SCRATCH_PREFIX}pol_{}",
        Uuid::now_v7().simple()
    );
    // Guard first so a failed registration leaves nothing behind.
    let cleanup = MergeScratchCleanup::new(ctx, vec![view.clone()]);
    crate::policy_view::register_policy_view(ctx, &view, &select_sql, predicates).await?;
    Ok(PolicyFrom {
        sql: format!("{view} AS \"{orig_alias}\""),
        _view: Some(cleanup),
    })
}

/// The policy SELECT over the scratch table, or `None` without a policy.
/// Only column names, the scratch name and policy text go in.
///
/// Each column is projected as the caller sees it: through its mask, and
/// with a row filter through the guard `CASE WHEN <row filter> THEN <col>
/// END`, so a hidden row is all NULL to the user's WHERE and SET (they are
/// spliced into the same SELECT and may be evaluated on every row; a
/// fallible one, say `1 / (id - 2)`, would otherwise fail on a hidden row and
/// reveal its values). The row filter's verdict on the stored values is
/// projected as [`policy_admit_alias`], TRUE-only so a NULL verdict hides the
/// row. With `raw_aliases` (UPDATE's write-back), every column read through a
/// mask or the guard also gets a [`policy_raw_alias`] carrying its stored
/// value. Unlike the read path, which guards only queries holding a fallible
/// expression, this always guards: the scratch table has no scan pruning to
/// lose.
fn policy_projection_sql(
    scratch_table: &str,
    orig_alias: &str,
    schema: &ArrowSchema,
    predicates: &sqe_policy::write_predicates::WritePolicyPredicates,
    nonce: &str,
    raw_aliases: bool,
) -> Option<String> {
    let row_filter = predicates.row_filter_sql.as_deref();
    if predicates.column_mask_sqls.is_empty() && row_filter.is_none() {
        return None;
    }

    let mut projections: Vec<String> = Vec::with_capacity(2 * schema.fields().len() + 1);
    let pos = policy_pos_alias(nonce);
    let matched = policy_match_alias(nonce);
    for f in schema.fields() {
        let name = f.name();
        if *name == pos || *name == matched {
            // A row position or the WHERE verdict (already policy-checked),
            // not data: never guarded, so hidden rows keep their place.
            projections.push(format!("\"{name}\""));
            continue;
        }
        let mask = predicates.column_mask_sqls.get(name);
        let seen = match mask {
            Some(mask_sql) => format!("({mask_sql})"),
            None => format!("\"{name}\""),
        };
        match row_filter {
            Some(rf) => projections.push(format!("CASE WHEN ({rf}) THEN {seen} END AS \"{name}\"")),
            None if mask.is_some() => projections.push(format!("{seen} AS \"{name}\"")),
            None => projections.push(seen),
        }
        if raw_aliases && (mask.is_some() || row_filter.is_some()) {
            let raw = policy_raw_alias(name, nonce);
            projections.push(format!("\"{name}\" AS \"{raw}\""));
        }
    }
    if let Some(rf) = row_filter {
        projections.push(format!("(({rf}) IS TRUE) AS \"{}\"", policy_admit_alias(nonce)));
    }
    let projection_sql = projections.join(", ");
    // Aliased to the target name: the policy SQL may qualify its columns.
    Some(format!(
        "SELECT {projection_sql} FROM {scratch_table} AS \"{orig_alias}\""
    ))
}

/// Max attempts for a CoW UPDATE/DELETE that loses an optimistic-concurrency race.
const COW_MAX_ATTEMPTS: u32 = 4;

/// One attempt of a copy-on-write rewrite, produced by the closure
/// [`WriteHandler::commit_rewrite_with_retry`] runs against a freshly loaded
/// snapshot.
///
/// `add` / `remove` become the `RewriteFilesAction`'s file sets. `cleanup` is
/// the attempt's [`WriteCleanupGuard`]: the helper marks it committed when the
/// commit lands and drops it (which deletes the attempt's orphan parquet files)
/// when the attempt loses its commit race. `value` is whatever the caller wants
/// back from the winning attempt — a row count, `()`, ...
pub(crate) struct RewriteAttempt<T> {
    pub add: Vec<DataFile>,
    pub remove: Vec<DataFile>,
    pub cleanup: Option<WriteCleanupGuard>,
    pub value: T,
}

impl WriteHandler {
    /// Bounded retry around a copy-on-write `rewrite_files` commit, with the
    /// whole rewrite re-run against a reloaded snapshot on an
    /// optimistic-concurrency conflict (architecture review 506).
    ///
    /// [`commit_with_retry`] cannot be reused for these: it re-commits the
    /// *same* data files on every attempt, which is correct for an append but
    /// wrong for a rewrite, whose removed-file set and rewritten contents are
    /// snapshot-specific. Before this helper, four commit sites carried a
    /// hand-rolled copy of the loop (truncate, CoW DELETE, CoW UPDATE, INSERT
    /// OVERWRITE) and three had no retry at all (CoW MERGE and the two MoR
    /// truncate fast paths), so the same statement survived or failed a
    /// concurrent writer depending on `write.delete.mode`.
    ///
    /// `build_attempt` receives the reloaded table and must do the whole read →
    /// rewrite → collect-files pass against it. Returning `Ok(None)` means
    /// "nothing to do on this snapshot" (empty table, no partition matched the
    /// WHERE): no commit is attempted and the helper returns `Ok(None)`.
    ///
    /// `op` is the low-cardinality metric/log label
    /// (`sqe_write_commit_retries_total{op}`); `stmt_label` is what the user
    /// sees in `Failed to commit {stmt_label}`.
    async fn commit_rewrite_with_retry<T, F, Fut>(
        &self,
        catalog: &dyn Catalog,
        table_ident: &TableIdent,
        op: &'static str,
        stmt_label: &str,
        build_attempt: F,
    ) -> sqe_core::Result<Option<T>>
    where
        F: FnMut(IcebergTable) -> Fut,
        Fut: std::future::Future<Output = sqe_core::Result<Option<RewriteAttempt<T>>>>,
    {
        self.commit_rewrite_and_properties_with_retry(
            catalog,
            table_ident,
            op,
            stmt_label,
            &PropertyChanges::default(),
            None,
            build_attempt,
        )
        .await
    }

    /// [`Self::commit_rewrite_with_retry`] that also applies `properties` to
    /// the table in the same commit, so the rewrite and the properties land
    /// together or not at all (#894, in-place `CREATE OR REPLACE`).
    ///
    /// `shape`: the schema and partition change of a `CREATE OR REPLACE`
    /// whose columns or partitioning differ (#892), committed ahead of the
    /// rewrite in the same commit. Each attempt pins `main` to the head it
    /// collected the remove set from, so a concurrent append makes the
    /// attempt rerun instead of being rebased into the commit; a concurrent
    /// schema change fails it. An attempt with no files to add or remove
    /// then commits the shape and the properties only.
    #[allow(clippy::too_many_arguments)]
    async fn commit_rewrite_and_properties_with_retry<T, F, Fut>(
        &self,
        catalog: &dyn Catalog,
        table_ident: &TableIdent,
        op: &'static str,
        stmt_label: &str,
        properties: &PropertyChanges,
        shape: Option<&ReplaceTableShapeAction>,
        mut build_attempt: F,
    ) -> sqe_core::Result<Option<T>>
    where
        F: FnMut(IcebergTable) -> Fut,
        Fut: std::future::Future<Output = sqe_core::Result<Option<RewriteAttempt<T>>>>,
    {
        let target_branch = crate::commit::txn_target_branch(catalog, table_ident).await?;
        let snapshot_props = snapshot_props::current();
        let failed = |e: &dyn std::fmt::Display| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("Failed to commit {stmt_label}: {e}"),
            )
        };
        let mut attempt = 1u32;
        // An attempt whose commit outcome is unknown: the metadata location
        // it was built on, its error, and its cleanup guard, held until a
        // reload shows whether the commit landed (see
        // `crate::commit::is_unknown_outcome`). Unmoved table: it did not, the
        // guard drops and deletes that attempt's files. Moved table: it may
        // have, the files stay and the write stops with that error.
        let mut unknown: Option<(Option<String>, iceberg::Error, Option<WriteCleanupGuard>)> = None;
        loop {
            let loaded = catalog.load_table(table_ident).await;
            if let Some((base, error, held)) = unknown.take() {
                let unmoved = matches!(&loaded, Ok(t) if base.is_some() && t.metadata_location() == base.as_deref());
                if !unmoved {
                    if let Some(guard) = &held {
                        guard.mark_committed();
                    }
                    warn!(
                        table = %table_ident,
                        op,
                        "the table moved after a rewrite commit with an unknown outcome; not retrying"
                    );
                    return Err(failed(&error));
                }
                info!(
                    table = %table_ident,
                    op,
                    "the table did not move after a rewrite commit with an unknown outcome; retrying it"
                );
                drop(held);
                // Stays set: a later conflict must not rebuild on a moved
                // table either. Its files are gone, so no guard.
                unknown = Some((base, error, None));
            }
            let table = loaded.map_err(|e| {
                SqeError::Catalog(format!("Failed to load table {table_ident}: {e}"))
            })?;
            let base = table.metadata_location().map(str::to_string);
            if let Some(shape) = shape {
                shape
                    .pins()
                    .check(table.metadata())
                    .map_err(|e| failed(&e))?;
            }
            let Some(RewriteAttempt {
                add,
                remove,
                cleanup,
                value,
            }) = build_attempt(table.clone()).await?
            else {
                return Ok(None);
            };

            let mut tx = Transaction::new(&table);
            if let Some(shape) = shape {
                let main = table.metadata().snapshot_for_ref(MAIN_BRANCH);
                let shape = shape
                    .clone()
                    .with_expected_main(main.map(|s| s.snapshot_id()));
                tx = shape.apply(tx).map_err(|e| failed(&e))?;
            }
            // Every caller changes table data, so the snapshot is an
            // `overwrite`. A `replace` tells incremental readers (Spark
            // streaming, Databricks) the data did not change, and they skip it.
            let rewritten = if add.is_empty() && remove.is_empty() {
                Ok(tx)
            } else {
                let mut action = tx.overwrite_files();
                snapshot_props::stamp_overwrite(&mut action, &snapshot_props);
                if let Some(branch) = &target_branch {
                    action = action.set_target_branch(branch.clone());
                }
                if !add.is_empty() {
                    action = action.add_data_files(add);
                }
                if !remove.is_empty() {
                    action = action.delete_files(remove);
                }
                action.apply(tx)
            };
            let commit_result = match rewritten.and_then(|tx| with_properties(tx, properties)) {
                Ok(tx) => {
                    self.before_commit_seam().await;
                    tx.commit(catalog).await
                }
                Err(e) => Err(e),
            };

            match commit_result {
                Ok(_) => {
                    if let Some(guard) = &cleanup {
                        guard.mark_committed();
                    }
                    if attempt > 1 {
                        info!(
                            table = %table_ident,
                            op,
                            attempts = attempt,
                            "rewrite commit succeeded after retry"
                        );
                    }
                    return Ok(Some(value));
                }
                Err(e) if crate::commit::is_unknown_outcome(&e) && attempt < COW_MAX_ATTEMPTS => {
                    warn!(
                        table = %table_ident,
                        op,
                        attempt,
                        error = %e,
                        "rewrite commit outcome unknown; reloading the table to see whether it applied"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(
                        crate::commit::UNKNOWN_OUTCOME_SETTLE_MS,
                    ))
                    .await;
                    // A second unknown outcome keeps the first one's base and
                    // error: the retry was built on the same location.
                    unknown = Some(match unknown {
                        Some((first_base, first_error, _)) => (first_base, first_error, cleanup),
                        None => (base, e, cleanup),
                    });
                    attempt += 1;
                }
                Err(e)
                    if (e.retryable() || is_conflict_message(&e.to_string()))
                        && attempt < COW_MAX_ATTEMPTS =>
                {
                    // Drop the guard so this attempt's orphan parquet files are
                    // deleted before the rewrite re-runs against the reloaded
                    // snapshot and writes a fresh set.
                    drop(cleanup);
                    if let Some(metrics) = &self.metrics {
                        metrics
                            .write_commit_retries_total
                            .with_label_values(&[op])
                            .inc();
                    }
                    let sleep_ms = crate::commit::commit_backoff_ms(attempt, &e);
                    warn!(
                        table = %table_ident,
                        op,
                        attempt,
                        backoff_ms = sleep_ms,
                        error = %e,
                        "commit conflict; reloading table and retrying"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(sleep_ms)).await;
                    attempt += 1;
                }
                Err(e) => {
                    if crate::commit::is_unknown_outcome(&e) {
                        // The commit may have landed: its files stay.
                        if let Some(guard) = &cleanup {
                            guard.mark_committed();
                        }
                    }
                    // An earlier unknown outcome is the error to report.
                    let error = unknown.map_or(e, |(_, first, _)| first);
                    return Err(failed(&error));
                }
            }
        }
    }

    /// Truncate fast path shared by the CoW, MoR-position-delete and
    /// MoR-equality-delete DELETE handlers: one retryable rewrite that removes
    /// every live data file plus the position deletes those files supersede.
    ///
    /// Returns the number of rows the removed manifests accounted for (514),
    /// or 0 when the table had no data files. Before 506 the CoW handler
    /// retried this commit and the two MoR handlers did not, so a
    /// `DELETE FROM t` racing another writer succeeded or failed depending on
    /// `write.delete.mode`.
    async fn truncate_via_rewrite(
        &self,
        session: &Session,
        catalog: &Arc<SessionCatalog>,
        table_ident: &TableIdent,
        log_label: &str,
    ) -> sqe_core::Result<usize> {
        let truncated = self
            .commit_rewrite_with_retry(
                catalog.as_catalog().as_ref(),
                table_ident,
                "truncate",
                "truncate",
                move |fresh_table| async move {
                    let old_data_files = self.collect_data_files(&fresh_table).await?;
                    if old_data_files.is_empty() {
                        info!(
                            table = %table_ident,
                            "{log_label}: table has no data files, nothing to delete"
                        );
                        return Ok(None);
                    }
                    // The manifest record counts are in hand, so report them
                    // (514) rather than an empty result the driver renders as
                    // "unknown".
                    let truncated_rows = data_file_record_count(&old_data_files);
                    info!(
                        table = %table_ident,
                        file_count = old_data_files.len(),
                        spec_ids = ?distinct_spec_ids(&old_data_files),
                        "{log_label}: truncating table (no WHERE clause)"
                    );
                    let files_to_remove = self
                        .extend_with_superseded_deletes(&fresh_table, old_data_files)
                        .await?;
                    Ok(Some(RewriteAttempt {
                        add: vec![],
                        remove: files_to_remove,
                        cleanup: None,
                        value: truncated_rows,
                    }))
                },
            )
            .await?;

        match truncated {
            Some(truncated_rows) => {
                info!(table = %table_ident, truncated_rows, "{log_label}: table truncated successfully");
                self.after_commit(session, catalog.as_ref(), table_ident)
                    .await;
                Ok(truncated_rows)
            }
            None => {
                self.commit_empty_snapshot(session, catalog, table_ident)
                    .await?;
                Ok(0)
            }
        }
    }

    /// Post-commit cache invalidation, at the commit site rather than at the
    /// caller (architecture review 507).
    ///
    /// Two caches hold pre-commit state after a successful Iceberg commit:
    ///
    /// 1. the writer's own cached DataFusion `SessionContext`, whose registered
    ///    table providers and TVF MemTables were built from the old snapshot;
    /// 2. the shared table-metadata cache, for *every* token — table metadata
    ///    is a property of the table, not of the principal that wrote it.
    ///
    /// Before this hook the invariant lived at ~20 call sites in
    /// `query_handler`, and the one caller outside it (Flight `DoPut` ingest)
    /// had no call at all: an ADBC client that bulk-loaded and then counted
    /// rows on the same connection read the pre-ingest snapshot until the TTL
    /// expired. Every `WriteHandler` path that reaches a commit calls this.
    ///
    /// Inside a transaction the commit only moved the private branch, so
    /// other principals' copies still describe `main` correctly; only the
    /// writer's copy is evicted (openspec 2.4).
    async fn after_commit(
        &self,
        session: &Session,
        catalog: &dyn TableCacheInvalidator,
        table_ident: &TableIdent,
    ) {
        if let Some(discovery) = &self.catalog_discovery {
            discovery
                .invalidate_session_cache(&session.user.username)
                .await;
        }
        if sqe_catalog::txn::current().is_some() {
            catalog.invalidate_table(table_ident).await;
        } else {
            catalog.invalidate_table_all_tokens(table_ident).await;
        }
    }
}

/// What the write handler needs from the coordinator's session layer, as a
/// trait so the write path does not depend on `session_context` (the moka
/// session cache and per-catalog bearer resolution are coordinator state).
/// The coordinator implements it as `session_context::PolarisCatalogDiscovery`.
#[async_trait::async_trait]
pub trait CatalogDiscovery: Send + Sync {
    /// Resolve a non-default `warehouse` for `session` via Polaris discovery,
    /// or `None` when it is not resolvable (nonexistent or not authorized).
    async fn discover_session_catalog(
        &self,
        warehouse: &str,
        config: &SqeConfig,
        session: &Session,
        table_cache: Option<&TableMetadataCache>,
    ) -> Option<Arc<SessionCatalog>>;

    /// Build the session catalog of the `[catalogs.<name>]` entry, from that
    /// entry's own endpoint, warehouse, auth and storage, as SELECT does, on
    /// the person's delegated keys even when the entry reads with engine
    /// credentials. `None` when it does not build for this session.
    async fn configured_session_catalog(
        &self,
        name: &str,
        config: &SqeConfig,
        session: &Session,
        table_cache: Option<&TableMetadataCache>,
    ) -> Option<Arc<SessionCatalog>> {
        let _ = (name, config, session, table_cache);
        None
    }

    /// Drop every cached session context of `username` after a commit so the
    /// next query sees the new schema state.
    async fn invalidate_session_cache(&self, username: &str);
}

/// The `[catalogs.<name>]` entry a write target resolves to, when that entry is
/// not the legacy `[catalog]` block. `target` is the statement's catalog
/// qualifier (or the session default, see [`resolve_target_catalog`]); `None`
/// in a config made only of `[catalogs.*]` blocks means the default catalog,
/// because the legacy block is then a dropped placeholder. `None` back means
/// "the legacy block or Polaris discovery", the behaviour before named
/// catalogs took writes.
pub(crate) fn configured_write_target(config: &SqeConfig, target: Option<&str>) -> Option<String> {
    let flattened = config.flattened_catalogs();
    let is_legacy = |c: &sqe_core::config::CatalogConfig| std::ptr::eq(c, &config.catalog);
    let name = match target {
        Some(t) => t.to_string(),
        None if flattened.iter().any(|(_, c)| is_legacy(c)) => return None,
        None => config.resolve_default_catalog(),
    };
    flattened
        .iter()
        .find(|(n, c)| *n == name && !is_legacy(c))
        .map(|(n, _)| n.clone())
}

/// The SQL name of the catalog a write falls back to when no configured or
/// discovered catalog matched: the qualifier the statement named, else the
/// configured default. A catalog scope (#908) is checked against this name.
pub(crate) fn default_write_catalog(config: &SqeConfig, target: Option<&str>) -> String {
    target
        .map(str::to_string)
        .unwrap_or_else(|| config.resolve_default_catalog())
}

/// The one thing `after_commit` needs from a catalog, extracted as a trait so
/// the hook is unit-testable (architecture review 507).
///
/// `SessionCatalog` is only constructible against a live REST catalog (it warms
/// itself with a `list_namespaces` round-trip), so a test cannot hand
/// `after_commit` a real one and assert the invalidation happened. Everything
/// on the write path that commits holds either an `Arc<SessionCatalog>` or the
/// `Arc<dyn Catalog>` bridge built from one, and both deref to something that
/// implements this trait.
#[async_trait::async_trait]
pub(crate) trait TableCacheInvalidator: Send + Sync {
    /// Evict every cached copy of the table, regardless of the bearer token
    /// that populated it: a commit is visible to every principal, so evicting
    /// only the writer's key leaves others planning against pre-commit
    /// metadata until the soft TTL (architecture review 302).
    async fn invalidate_table_all_tokens(&self, table_ident: &TableIdent);

    /// Evict only the writer's cached copy: a transaction branch write, which
    /// no other principal reads.
    async fn invalidate_table(&self, table_ident: &TableIdent);
}

#[async_trait::async_trait]
impl TableCacheInvalidator for SessionCatalog {
    async fn invalidate_table_all_tokens(&self, table_ident: &TableIdent) {
        SessionCatalog::invalidate_table_all_tokens(self, table_ident).await;
    }

    async fn invalidate_table(&self, table_ident: &TableIdent) {
        SessionCatalog::invalidate_table(self, table_ident).await;
    }
}

/// Can `CREATE OR REPLACE TABLE ... AS SELECT` swap this table's contents
/// under its current schema and spec, or does the commit have to change them
/// too (#892)?
///
/// In place requires that what the streaming writer would produce fits the live
/// table exactly, because the writer stamps every batch onto the live table's
/// schema and partitions it with the live default spec:
///
/// - same column names, Arrow types and nullability, in the same order. A
///   positional type difference would be silently cast to the OLD type, which
///   is not what `CREATE OR REPLACE` asked for, and a different column set
///   cannot be written into the live schema at all.
/// - an explicit `PARTITIONED BY` must name the same source columns with the
///   same transforms as the live default spec (source columns are compared by
///   name: field ids differ between a freshly assigned schema and an evolved
///   one). No `PARTITIONED BY` means unpartitioned, as in Iceberg's replace
///   transaction, so it fits only an unpartitioned live table.
fn ctas_replace_is_in_place(
    live: &IcebergTable,
    new_arrow_schema: &ArrowSchema,
    new_partition_spec: Option<&iceberg::spec::UnboundPartitionSpec>,
    new_iceberg_schema: &IcebergSchema,
) -> bool {
    let live_schema = live.metadata().current_schema();
    let Ok(live_arrow) = iceberg::arrow::schema_to_arrow_schema(live_schema) else {
        return false;
    };
    if live_arrow.fields().len() != new_arrow_schema.fields().len() {
        return false;
    }
    for (a, b) in live_arrow
        .fields()
        .iter()
        .zip(new_arrow_schema.fields().iter())
    {
        if a.name() != b.name()
            || a.data_type() != b.data_type()
            || a.is_nullable() != b.is_nullable()
        {
            return false;
        }
    }
    // An in-place replace keeps the live properties, so a SELECT that
    // changes which columns hold JSON text takes the shape path (#848).
    if sqe_core::json_columns::json_columns(live.metadata().properties())
        != sqe_core::json_columns::marked_columns(new_arrow_schema)
    {
        return false;
    }

    let live_spec = live.metadata().default_partition_spec();
    let Some(unbound) = new_partition_spec else {
        return live_spec.is_unpartitioned();
    };
    if unbound.fields().len() != live_spec.fields().len() {
        return false;
    }
    unbound
        .fields()
        .iter()
        .zip(live_spec.fields().iter())
        .all(|(new_field, live_field)| {
            if new_field.transform() != live_field.transform || new_field.name() != live_field.name
            {
                return false;
            }
            let new_source = new_field
                .source_id()
                .ok()
                .and_then(|id| new_iceberg_schema.field_by_id(id))
                .map(|f| f.name.as_str());
            let live_source = live_schema
                .field_by_id(live_field.source_id)
                .map(|f| f.name.as_str());
            new_source.is_some() && new_source == live_source
        })
}

/// Distinct partition-spec ids across a file set, for the CoW/overwrite file
/// summary logs. A set with more than one entry means the table has been
/// through `ALTER TABLE ... ADD/DROP PARTITION FIELD` and the rewrite is
/// spanning spec generations (architecture review 502).
fn distinct_spec_ids(files: &[DataFile]) -> Vec<i32> {
    let mut ids: Vec<i32> = files.iter().map(|f| f.partition_spec_id()).collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// Build a unique table location under the namespace base by appending a UUID
/// suffix to the table name.
///
/// Why: Polaris (and the Iceberg REST spec generally) refuse to create a table
/// at a location that already belongs to another registered table or namespace.
/// Without a UUID, every CTAS of `foo__dbt_tmp` lands at the deterministic
/// `<warehouse>/<ns>/foo__dbt_tmp/`. dbt-trino's swap pattern then renames
/// `foo__dbt_tmp` to `foo` — Iceberg renames are metadata-only, so the data
/// stays at the `__dbt_tmp/` prefix and the slot is permanently claimed. The
/// next `dbt run` hits 403. With a UUID, each CTAS gets its own slot
/// (`foo__dbt_tmp-<uuid>/`) and the collision can't happen.
///
/// Returns `None` (so the catalog falls back to its default location) when:
///   - the namespace lookup fails, or
///   - the namespace has no `location` property set (e.g. in-memory catalogs
///     used by unit tests). The collision-on-rename problem only bites against
///     Polaris and other REST catalogs that enforce location-uniqueness; the
///     in-memory paths don't care.
async fn unique_table_location(
    catalog: &dyn Catalog,
    namespace: &NamespaceIdent,
    table_name: &str,
) -> Option<String> {
    let ns = catalog.get_namespace(namespace).await.ok()?;
    let base = ns.properties().get("location")?.trim_end_matches('/');
    Some(format!("{base}/{table_name}-{}", Uuid::new_v4()))
}

/// Create a table at the location [`unique_table_location`] chose, or at the
/// catalog's own location when the catalog refuses explicit ones.
///
/// Snowflake Horizon answers a create that carries a `location` with HTTP 400
/// "Creating a table with an explicit location is not allowed": it places
/// every table itself. The refused request created nothing, so the same
/// creation is sent again without the location.
async fn create_table_at_location(
    catalog: &dyn Catalog,
    namespace: &NamespaceIdent,
    creation: TableCreation,
) -> iceberg::Result<iceberg::table::Table> {
    if creation.location.is_none() {
        return catalog.create_table(namespace, creation).await;
    }
    let without_location = TableCreation {
        name: creation.name.clone(),
        location: None,
        schema: creation.schema.clone(),
        partition_spec: creation.partition_spec.clone(),
        sort_order: creation.sort_order.clone(),
        properties: creation.properties.clone(),
        format_version: creation.format_version,
    };
    match catalog.create_table(namespace, creation).await {
        Err(e) if refuses_explicit_location(&e) => {
            info!(
                namespace = %namespace,
                table = %without_location.name,
                "catalog places tables itself; creating without a location"
            );
            catalog.create_table(namespace, without_location).await
        }
        other => other,
    }
}

/// True for a catalog's refusal of a client-chosen table location.
fn refuses_explicit_location(e: &iceberg::Error) -> bool {
    let msg = e.to_string().to_ascii_lowercase();
    msg.contains("explicit location") && msg.contains("not allowed")
}

/// Handles write operations: CTAS (CREATE TABLE AS SELECT) and INSERT INTO SELECT.
///
/// Write handlers receive already-executed RecordBatches from the query pipeline
/// and persist them as Iceberg data files via Parquet, then commit the changes
/// through the Iceberg REST catalog.
/// Snapshot-pinned scan plan for delete-aware DML rewrite reads (#371).
/// Built by [`WriteHandler::plan_delete_aware_read`]; consumed per file by
/// [`WriteHandler::read_data_file_applying_deletes`].
struct DeleteAwareReadPlan {
    scan: iceberg::scan::TableScan,
    tasks_by_path: std::collections::HashMap<String, Vec<iceberg::scan::FileScanTask>>,
}

impl DeleteAwareReadPlan {
    /// True when any planned data file carries delete files. The streaming
    /// MERGE target path reads raw parquet and must downgrade to the
    /// buffered (delete-applying) path when deletes exist.
    fn has_deletes(&self) -> bool {
        self.tasks_by_path
            .values()
            .flatten()
            .any(|t| !t.deletes().is_empty())
    }
}

/// TEST-ONLY seam: a future the handler awaits right before each Iceberg
/// commit it makes (architecture review 513). Lets an in-process test land a
/// concurrent commit deterministically inside the window between "read the
/// snapshot and compute the rewrite" and "commit it", which is the only place
/// an optimistic-concurrency conflict can arise and which wall-clock timing
/// cannot hit reliably. Compiled only for this crate's tests and under the
/// `test-sqlite` feature; production builds have no field, no builder and an
/// empty `before_commit_seam`.
#[cfg(any(test, feature = "test-sqlite"))]
pub type CommitRaceHook = Arc<dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

pub struct WriteHandler {
    config: SqeConfig,
    metrics: Option<Arc<sqe_metrics::MetricsRegistry>>,
    /// Shared global table metadata cache. Used so write-path SessionCatalog
    /// instances hit the warm cache and invalidate the right entry on commit.
    table_cache: Option<TableMetadataCache>,
    /// Policy enforcer applied to every source SELECT of an INSERT, CTAS,
    /// DELETE, or UPDATE. Without this the SELECT path would enforce row
    /// filters and column masks but the write path would let masked or
    /// filtered-out rows be copied verbatim into a sink table.
    policy_enforcer: Option<Arc<dyn sqe_policy::PolicyEnforcer>>,
    /// The coordinator's session-cache and catalog-discovery hooks; see
    /// [`CatalogDiscovery`]. `None` in unit tests and in any embedding that
    /// has no per-user session cache to invalidate.
    catalog_discovery: Option<Arc<dyn CatalogDiscovery>>,
    /// See [`CommitRaceHook`].
    #[cfg(any(test, feature = "test-sqlite"))]
    commit_race_hook: Option<CommitRaceHook>,
}

impl WriteHandler {
    pub fn new(config: SqeConfig) -> Self {
        Self {
            config,
            metrics: None,
            table_cache: None,
            policy_enforcer: None,
            catalog_discovery: None,
            #[cfg(any(test, feature = "test-sqlite"))]
            commit_race_hook: None,
        }
    }

    /// Install the coordinator's [`CatalogDiscovery`] hooks. Without them a
    /// 3-part target naming a non-default catalog is an "unknown catalog"
    /// error and commits do not invalidate any session cache.
    #[must_use = "with_catalog_discovery consumes self; bind the returned handler"]
    pub fn with_catalog_discovery(mut self, discovery: Arc<dyn CatalogDiscovery>) -> Self {
        self.catalog_discovery = Some(discovery);
        self
    }

    /// TEST-ONLY: install a [`CommitRaceHook`]. See its doc comment.
    #[cfg(any(test, feature = "test-sqlite"))]
    #[must_use = "with_test_commit_race_hook consumes self; bind the returned handler"]
    pub fn with_test_commit_race_hook(mut self, hook: CommitRaceHook) -> Self {
        self.commit_race_hook = Some(hook);
        self
    }

    /// Await the test-only [`CommitRaceHook`], if one is installed. Called
    /// immediately before `tx.commit(..)` on the retrying commit paths. A
    /// no-op in production builds.
    async fn before_commit_seam(&self) {
        #[cfg(any(test, feature = "test-sqlite"))]
        if let Some(hook) = &self.commit_race_hook {
            hook().await;
        }
    }

    #[must_use = "with_metrics consumes self; bind the returned handler"]
    pub fn with_metrics(mut self, metrics: Arc<sqe_metrics::MetricsRegistry>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Attach a global table metadata cache shared across all sessions.
    #[must_use = "with_table_cache consumes self; bind the returned handler"]
    pub fn with_table_cache(mut self, cache: TableMetadataCache) -> Self {
        self.table_cache = Some(cache);
        self
    }

    /// Attach the policy enforcer used for write-path source SELECTs.
    #[must_use = "with_policy_enforcer consumes self; bind the returned handler"]
    pub fn with_policy_enforcer(mut self, enforcer: Arc<dyn sqe_policy::PolicyEnforcer>) -> Self {
        self.policy_enforcer = Some(enforcer);
        self
    }

    /// Run the source plan through the configured policy enforcer, if any.
    /// Used by INSERT / CTAS source SELECTs so row filters, column masks,
    /// and column restrictions apply on writes too.
    async fn enforce_source_plan(
        &self,
        session: &Session,
        scope: &sqe_policy::TableScope,
        plan: LogicalPlan,
    ) -> sqe_core::Result<(LogicalPlan, sqe_policy::PolicySummary)> {
        match &self.policy_enforcer {
            Some(enf) => enf.evaluate(&session.user, scope, plan).await,
            None => Ok((plan, sqe_policy::PolicySummary::default())),
        }
    }

    /// Govern every table a per-batch DML evaluation reads besides its own
    /// scratch tables: subqueries in WHERE / SET and the joins the
    /// scalar-subquery decorrelator emits. Each such scan is replaced by the
    /// enforcer's rewrite of that scan alone, so the scratch tables (the
    /// target's rows, governed by `WritePolicyPredicates`, and the
    /// already-enforced IN-subquery keysets) are never re-filtered, which
    /// would misalign the positional match mask.
    async fn enforce_dml_eval(
        &self,
        ctx: &DFSessionContext,
        session: &Session,
        df: datafusion::dataframe::DataFrame,
    ) -> sqe_core::Result<datafusion::dataframe::DataFrame> {
        use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
        let Some(enf) = self.policy_enforcer.as_deref() else {
            return Ok(df);
        };
        let mut scans: Vec<LogicalPlan> = Vec::new();
        df.logical_plan()
            .apply_with_subqueries(|node| {
                if let LogicalPlan::TableScan(scan) = node {
                    let scratch = scan.table_name.catalog() == Some("datafusion")
                        && scan.table_name.table().starts_with("__sqe_");
                    if !scratch && !scans.contains(node) {
                        scans.push(node.clone());
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("DML plan traversal failed: {e}")))?;
        if scans.is_empty() {
            return Ok(df);
        }
        let scope = sqe_policy::TableScope::of(ctx);
        let mut enforced: Vec<(LogicalPlan, LogicalPlan)> = Vec::with_capacity(scans.len());
        for scan in scans {
            let (plan, _summary) = enf.evaluate(&session.user, &scope, scan.clone()).await?;
            enforced.push((scan, plan));
        }
        let plan = df
            .logical_plan()
            .clone()
            .transform_down_with_subqueries(|node| {
                Ok(match enforced.iter().find(|(scan, _)| *scan == node) {
                    // Jump: the replacement contains the original scan.
                    Some((_, plan)) => Transformed::new(plan.clone(), true, TreeNodeRecursion::Jump),
                    None => Transformed::no(node),
                })
            })
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("DML policy rewrite failed: {e}")))?
            .data;
        ctx.execute_logical_plan(plan).await.map_err(|e| {
            SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("DML policy plan failed: {e}"))
        })
    }

    /// Plan one engine-built MERGE query over the `__sqe_merge_*` scratch
    /// relations and govern every other table it reads (#804). The ON, WHEN
    /// and SET text is the caller's, so its subqueries name catalog tables
    /// directly; the source was enforced before it became a scratch table and
    /// the target is read through its policy relation.
    async fn plan_merge_sql(
        &self,
        ctx: &DFSessionContext,
        session: &Session,
        sql: &str,
        label: &str,
    ) -> sqe_core::Result<datafusion::dataframe::DataFrame> {
        let df = sqe_catalog::file_tvf_prepare::plan_sql(ctx, sql)
            .await
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("{label} failed to plan: {e}")))?;
        self.enforce_dml_eval(ctx, session, df).await
    }

    /// Run the MERGE cardinality check against the registered target/source
    /// scratch tables. Errors when a single target row is matched by more than
    /// one source row (Spark / Trino / Athena all reject this rather than
    /// silently duplicating the target row). Shared by the copy-on-write and
    /// merge-on-read merge paths; the caller gates on `merge_cardinality_check`
    /// and on the statement actually having a matched clause (source-only /
    /// by-source rows cannot violate cardinality).
    async fn check_merge_cardinality(
        &self,
        ctx: &DFSessionContext,
        session: &Session,
        pair_count_sql: &str,
        matched_count_sql: &str,
    ) -> sqe_core::Result<()> {
        const LABEL: &str = "MERGE cardinality check";
        let pair_count = scalar_count(
            self.plan_merge_sql(ctx, session, pair_count_sql, LABEL)
                .await?,
            LABEL,
        )
        .await?;
        let matched_count = scalar_count(
            self.plan_merge_sql(ctx, session, matched_count_sql, LABEL)
                .await?,
            LABEL,
        )
        .await?;
        if pair_count > matched_count {
            return Err(SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                "One MERGE target table row matched more than one source row \
                 (cardinality violation). Deduplicate the source rows or narrow the \
                 ON condition; set query.merge_cardinality_check = false to disable \
                 this check."
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// Resolve write-path policy predicates for the target of a DELETE / UPDATE.
    /// Returns row-filter SQL and per-column mask SQL fragments derived from
    /// the configured PolicyEnforcer. With no enforcer the result is empty
    /// and the DML path is unchanged.
    async fn compute_write_predicates(
        &self,
        session: &Session,
        qualifier: Option<String>,
        table_ident: &TableIdent,
        schema: Arc<ArrowSchema>,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<sqe_policy::write_predicates::WritePolicyPredicates> {
        let Some(enf) = &self.policy_enforcer else {
            return Ok(sqe_policy::write_predicates::WritePolicyPredicates::default());
        };
        // One key rule for reads and writes (architecture review 201): the
        // rewriter keys policy by the FULL dotted namespace it sees in the
        // planner's TableReference, so hand the probe the same string. The
        // old last-component flattening made a Ranger filter on `a.b` apply
        // to SELECT but not to DELETE/UPDATE.
        let namespace_key = if table_ident.namespace().as_ref().is_empty() {
            "default".to_string()
        } else {
            table_ident.namespace().to_string()
        };
        // The catalog the target lives in: the statement's qualifier, else the
        // session's, else the configured default. The read path governs the
        // same table as `catalog.ns.t` (`TableScope::qualify`), and a
        // catalog-scoped policy store keys on that catalog.
        let catalog_name = self.policy_catalog_name(qualifier.clone(), session);
        // Inherited schema and catalog tags live on the provider, not the
        // cache (#924).
        let probe: Arc<dyn datafusion::datasource::TableProvider> =
            if self.config.policy.inherit_schema_tags || self.config.policy.inherit_catalog_tags {
                let target = resolve_target_catalog(qualifier, session);
                let session_catalog = self
                    .resolve_session_catalog(session, target.as_deref())
                    .await?;
                let table = session_catalog.load_table(table_ident).await?;
                let schema_tags = session_catalog
                    .schema_tag_state(table_ident.namespace())
                    .await;
                let catalog_tags = session_catalog.catalog_tag_state().await;
                Arc::new(
                    sqe_catalog::table_provider::SqeTableProvider::try_new(
                        table,
                        schema_tags,
                        catalog_tags,
                    )
                    .await?,
                )
            } else {
                Arc::new(MemTable::try_new(schema, vec![vec![]]).map_err(|e| {
                    SqeError::with_code(
                        SqeErrorCode::ExecutionFailed,
                        format!("policy probe MemTable: {e}"),
                    )
                })?)
            };
        let (predicates, summary) = sqe_policy::write_predicates::extract_write_predicates_over(
            enf.as_ref(),
            &session.user,
            Some(&catalog_name),
            &namespace_key,
            table_ident.name(),
            probe,
        )
        .await?;
        *policy_summary_out = Some(summary);
        Ok(predicates)
    }

    /// Name of the catalog a write target lives in, for policy keys: the
    /// statement's explicit qualifier, else the session's default catalog,
    /// else the configured default. Same rule as `resolve_target_catalog`
    /// plus the configured fallback, which a policy key cannot do without.
    fn policy_catalog_name(&self, qualifier: Option<String>, session: &Session) -> String {
        resolve_target_catalog(qualifier, session)
            .unwrap_or_else(|| self.config.resolve_default_catalog())
    }

    /// Return the Parquet compression codec for this write.
    ///
    /// A per-session `iceberg.compression_codec` (Trino session property, #353)
    /// takes precedence; otherwise the static `catalog.parquet_compression`
    /// config default is used. Unknown values fall back to ZSTD (with a warning)
    /// via `parse_parquet_compression`, matching the config path's leniency.
    fn compression(&self, session: &Session) -> parquet::basic::Compression {
        resolve_write_compression(
            session.compression_codec.as_deref(),
            &self.config.catalog.parquet_compression,
        )
    }

    /// Resolve fanout limits for a partitioned streaming write from config.
    ///
    /// Bounded fanout is the default (spec open decision #4, closed by
    /// security/scale review 905): a knob left at 0 is auto-derived from the
    /// coordinator memory pool ([`auto_fanout_caps`]) so an unsorted write over
    /// many partitions never holds an unbounded set of open Parquet writers.
    /// `pool`, when supplied, charges the buffered fanout estimate to the
    /// shared pool so it competes with operator memory instead of growing
    /// Plan and start a write source the way `DataFrame::execute_stream`
    /// does, with one step in between: the same `SortMemoryRule` the read
    /// path runs in post-planning (#412).
    ///
    /// DataFusion's external sort merges through `ExternalSorterMerge`,
    /// which cannot spill. A sort-on-write source (CTAS or INSERT with ORDER
    /// BY, a MERGE rewrite that sorts) whose merge fan-in does not fit the
    /// sort grant used to run anyway and take the coordinator down with an
    /// OOM mid-write, leaving half-uploaded files for the cleanup guard.
    /// Sorted SELECTs were already refused at plan time by the rule in
    /// `post_planning`; the write path now gets the same answer, typed
    /// `RESOURCE_EXHAUSTED` with the knobs named, before a byte is written.
    /// A plan without an unbounded `SortExec` passes untouched.
    async fn execute_source_stream(
        &self,
        df: datafusion::dataframe::DataFrame,
        what: &str,
    ) -> sqe_core::Result<datafusion::execution::SendableRecordBatchStream> {
        use datafusion::physical_optimizer::PhysicalOptimizerRule;

        let (state, plan) = df.into_parts();
        let physical = state.create_physical_plan(&plan).await.map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("{what}: physical planning failed: {e}"),
            )
        })?;
        // The rule budgets one merge buffer per input partition, read from
        // the session's `target_partitions` in `optimize`.
        let gate = sqe_planner::SortMemoryRule::new(sqe_planner::sort_grant_bytes(
            &self.config.query.max_query_memory,
        ));
        // The refusal is `DataFusionError::ResourcesExhausted` against the
        // statement's own cap, so it is `ExceededQueryMemoryLimit` (#933). Name the
        // statement shape and the write-side remedy: the planner's text only
        // knows about sorts, the user typed a CTAS/INSERT with ORDER BY.
        let physical = gate
            .optimize(physical, state.config_options())
            .map_err(|e| match e {
                datafusion::error::DataFusionError::ResourcesExhausted(msg) => SqeError::with_code(
                    SqeErrorCode::ExceededQueryMemoryLimit,
                    format!(
                        "{what} with sort-on-write (ORDER BY) cannot be admitted: {msg} \
                             Write without the sort hint or raise query.max_query_memory."
                    ),
                ),
                other => SqeError::from(other),
            })?;
        datafusion::physical_plan::execute_stream(physical, state.task_ctx()).map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("{what}: failed to start execution stream: {e}"),
            )
        })
    }

    /// beside it. `write_buffer_tracking = false` is the escape hatch back to
    /// the vendored unbounded `TaskWriter` path. A malformed
    /// `fanout_buffer_budget` string warns and falls back to the auto budget.
    fn fanout_limits(
        &self,
        pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    ) -> FanoutLimits {
        if !self.config.query.write_buffer_tracking {
            return FanoutLimits::unbounded();
        }
        let cfg_max = self.config.query.fanout_max_open_writers;
        let cfg_budget =
            match sqe_core::config::parse_memory_limit(&self.config.query.fanout_buffer_budget) {
                Ok(b) => b,
                Err(e) => {
                    warn!(
                        error = %e,
                        value = %self.config.query.fanout_buffer_budget,
                        "invalid fanout_buffer_budget; using the auto-derived budget"
                    );
                    0
                }
            };

        // Auto-derive whichever knob is 0 from the coordinator pool size so
        // the operator never has to set either for a bounded write.
        let pool_bytes =
            sqe_core::config::parse_memory_limit(&self.config.coordinator.memory_limit)
                .unwrap_or(8 * 1024 * 1024 * 1024);
        let (auto_max, auto_budget) = crate::writer::auto_fanout_caps(pool_bytes);
        FanoutLimits {
            max_open: if cfg_max > 0 { cfg_max } else { auto_max },
            byte_budget: if cfg_budget > 0 {
                cfg_budget
            } else {
                auto_budget
            },
            pool,
        }
    }

    /// Best-effort capture of a self-referential write plan (DELETE / UPDATE
    /// against a single target). Plans `SELECT * FROM <target>`, wraps it in a
    /// synthetic INSERT to the same target, and stores the wrapper in
    /// `plan_out`. The wrapper is not executed; it exists purely so the OL
    /// extractor can recognise inputs (the target's TableScan), the output
    /// dataset, and identity column lineage between them.
    ///
    /// On any planning error this becomes a no-op: lineage capture must not
    /// fail the write.
    async fn capture_self_lineage(
        &self,
        session: &Session,
        ctx: &DFSessionContext,
        table_ident: &TableIdent,
        table_factor_name: &sqlparser::ast::ObjectName,
        plan_out: &mut Option<sqe_lineage::PlanOrHint>,
    ) {
        let select_sql = format!("SELECT * FROM {table_factor_name}");
        let df = match sqe_catalog::file_tvf_prepare::plan_sql(ctx, &select_sql).await {
            Ok(df) => df,
            Err(e) => {
                tracing::debug!(
                    table = %table_ident,
                    error = %e,
                    "lineage capture: failed to plan self-scan; skipping"
                );
                return;
            }
        };
        let source_plan = df.logical_plan().clone();
        let (lin_catalog, lin_namespace, lin_table) =
            lineage_target_parts(&self.config, session, table_factor_name, table_ident);
        match build_lineage_insert_plan(source_plan, None, &lin_catalog, &lin_namespace, &lin_table)
        {
            Ok(wrapper) => {
                *plan_out = Some(sqe_lineage::PlanOrHint::Plan(Box::new(wrapper)));
            }
            Err(e) => {
                tracing::debug!(
                    table = %table_ident,
                    error = %e,
                    "lineage capture: failed to build INSERT wrapper; skipping"
                );
            }
        }
    }

    /// Register Puffin NDV statistics for the snapshot a commit just
    /// produced, if the table opted in via `write.puffin.stats`.
    ///
    /// Append-shaped commits pass the sketches accumulated on the write
    /// stream (`CarryOp::Insert` / `InsertOverwrite`); row deltas pass `None`
    /// with `CarryOp::RowDelta` so the previous snapshot's statistics are
    /// carried as an upper bound instead of vanishing (architecture review
    /// 512). The statistics commit goes through `commit_with_retry`; every
    /// failure is logged, counted in `sqe_puffin_sidecar_total`, and leaves
    /// no staged sidecar behind. The data commit already succeeded, so
    /// nothing here can fail the statement.
    ///
    /// The table is reloaded here because the rewrite helpers return the
    /// attempt's value, not the committed table; a foreign commit landing in
    /// that window makes the carry a no-op for our snapshot, never a wrong
    /// annotation (the foreign snapshot's parent is ours and has none).
    async fn carry_puffin_statistics(
        &self,
        catalog: &dyn Catalog,
        table_ident: &TableIdent,
        op: crate::puffin_carry::CarryOp,
        sketches: Option<&ColumnSketches>,
    ) {
        let committed = match catalog.load_table(table_ident).await {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!(error = %e, table = %table_ident, "puffin: could not reload table for statistics");
                return;
            }
        };
        crate::puffin_carry::carry_forward_statistics(
            catalog,
            table_ident,
            &committed,
            committed.file_io(),
            op,
            sketches,
            self.metrics.as_deref(),
        )
        .await;
    }

    /// Handle CREATE TABLE [OR REPLACE] ns.table AS SELECT ... — streaming variant.
    ///
    /// Instead of buffering the full SELECT result in memory, this method:
    /// 1. Plans the SELECT via DataFusion and derives the Iceberg schema from the
    ///    DataFrame schema (before execution — no data buffered yet).
    /// 2. Creates the table in the catalog.
    /// 3. Streams batches directly to the Parquet writer via
    ///    `execute_source_stream` (`df.execute_stream()` plus the sort
    ///    admission gate, #412).
    /// 4. Commits the data files via a fast-append transaction.
    ///
    /// Peak memory is O(batch_size) instead of O(total_rows). Critical for large
    /// CTAS loads (SF1 lineorder, store_sales, etc.) that OOM with `df.collect()`.
    #[instrument(skip(self, session, stmt, ctx, select_sql, plan_out), fields(username = %session.user.username))]
    pub async fn handle_ctas_streaming(
        &self,
        session: &Session,
        stmt: &Statement,
        ctx: &DFSessionContext,
        select_sql: &str,
        plan_out: &mut Option<sqe_lineage::PlanOrHint>,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let target_catalog = match stmt {
            Statement::CreateTable(ct) => {
                resolve_target_catalog(catalog_qualifier(&ct.name), session)
            }
            _ => None,
        };
        // Keep the `SessionCatalog`: `after_commit` (507) and the OR REPLACE
        // path (500) both need more than the erased `Catalog` trait object.
        let session_catalog = self
            .resolve_session_catalog(session, target_catalog.as_deref())
            .await?;
        let rest_catalog = matches!(
            self.config.catalog.backend,
            sqe_core::config::CatalogBackend::Rest
        );
        self.handle_ctas_streaming_on(
            session,
            stmt,
            session_catalog,
            rest_catalog,
            ctx,
            select_sql,
            plan_out,
            policy_summary_out,
        )
        .await
    }

    /// [`Self::handle_ctas_streaming`] against a catalog the caller already
    /// resolved. The embedded CLI holds its catalogs itself and has no
    /// coordinator session layer to resolve them through. `rest_catalog`:
    /// the format version may be sent as the reserved `format-version`
    /// property, which a local (SQLite) catalog refuses.
    #[allow(clippy::too_many_arguments)]
    pub async fn handle_ctas_streaming_on(
        &self,
        session: &Session,
        stmt: &Statement,
        session_catalog: Arc<SessionCatalog>,
        rest_catalog: bool,
        ctx: &DFSessionContext,
        select_sql: &str,
        plan_out: &mut Option<sqe_lineage::PlanOrHint>,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let (table_name, or_replace, if_not_exists, partition_by, trino) = match stmt {
            Statement::CreateTable(ct) => {
                if ct.query.is_none() {
                    return Err(SqeError::with_code(
                        SqeErrorCode::ExecutionFailed,
                        "CTAS statement has no SELECT query",
                    ));
                }
                (
                    &ct.name,
                    ct.or_replace,
                    ct.if_not_exists,
                    ct.partition_by.as_deref(),
                    // Trino table properties, refused before anything runs (#897).
                    trino_props::TrinoTableOptions::parse(
                        &ct.table_options,
                        ct.partition_by.is_some(),
                    )?,
                )
            }
            other => {
                return Err(SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Expected CreateTable statement, got: {other}"),
                ));
            }
        };

        let user_options = trino.options();
        let table_ident = resolve_table_ident(table_name, session)?;
        let namespace = table_ident.namespace().clone();
        let name = table_ident.name().to_string();

        // `CREATE TABLE IF NOT EXISTS ... AS SELECT` on an existing table is a
        // no-op that reports 0 rows, as in Trino, which does not analyze the
        // query either. dbt-trino's `on_table_exists = 'skip'` sends exactly
        // this on every run after the first (#897).
        if if_not_exists && session_catalog.table_exists(&table_ident).await? {
            info!(table = %table_ident, "Table already exists, skipping CTAS (IF NOT EXISTS)");
            let parts = lineage_target_parts(&self.config, session, table_name, &table_ident);
            *plan_out = Some(sqe_lineage::PlanOrHint::skipped_write(parts));
            return affected_rows_batch(0);
        }

        // Plan the SELECT without executing it; gives us the output schema
        // cheaply. Planning and the policy rewrite are recursive and run on
        // the dedicated planning stack (#640); this is the CTAS + rewriter
        // path that overflowed a request thread. `carried`: the planning
        // thread does not see the task's transaction scope.
        let (df, output_schema, policy_summary) = sqe_core::runtime::on_planning_stack(sqe_catalog::txn::carried(async {
            let df = sqe_catalog::file_tvf_prepare::plan_sql(ctx, select_sql)
                .await
                .map_err(SqeError::planning)?;

            // Enforce policy on the source SELECT so masks and restrictions
            // shape the target table. Without this, CTAS over a masked table
            // creates a sink with plaintext columns.
            let (enforced_source, policy_summary) = self
                .enforce_source_plan(
                    session,
                    &sqe_policy::TableScope::of(ctx),
                    df.logical_plan().clone(),
                )
                .await?;
            let df = ctx
                .execute_logical_plan(enforced_source)
                .await
                .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Plan execution failed: {e}")))?;
            // The table takes the schema execution produces, not the
            // pre-analysis one (#839).
            let output_schema = sqe_catalog::file_tvf_prepare::analyzed_schema(ctx, df.logical_plan())
                .map_err(SqeError::planning)?;
            Ok::<_, SqeError>((df, output_schema, policy_summary))
        }))
        .await?;
        *policy_summary_out = Some(policy_summary);

        // Iceberg v2 has no timestamp_ns (v3 only); DataFusion's
        // `current_timestamp`/`now()` yield ns. Derive the target schema at
        // the precision the format version can hold; the streaming sink casts
        // every batch onto the table schema (`apply_stamped_schema`), so the
        // ns values are narrowed to µs on write (#773).
        // A variant column exists only from v3 (#849), so it upgrades the
        // table; otherwise the statement's format_version option, then the
        // server default (#897).
        let needs_v3 = arrow_schema_has_variant(output_schema.as_arrow()).then_some("variant");
        let create_format_version =
            new_table_format_version(user_options, needs_v3, self.format_version())?;
        let arrow_schema = Arc::new(write_schema_for_format_version(
            output_schema.as_arrow(),
            create_format_version,
        ));
        let iceberg_schema = arrow_schema_to_iceberg(&arrow_schema)?;
        // Honor PARTITIONED BY / `partitioning` on CTAS. Without it, `CREATE
        // TABLE ... PARTITIONED BY (month(d)) AS SELECT ...` silently produced
        // an unpartitioned table. Built before the namespace is touched, so a
        // bad column leaves nothing behind.
        let partition_spec = trino.partition_spec(partition_by, &iceberg_schema)?;
        let sort_order = trino.sort_order(&iceberg_schema)?;

        info!(
            username = %session.user.username,
            namespace = %namespace,
            table = %name,
            "Executing CTAS (streaming)"
        );

        let target_catalog = resolve_target_catalog(catalog_qualifier(table_name), session);
        let catalog: Arc<dyn Catalog> = session_catalog.as_catalog();

        // Defense-in-depth: ensure the target namespace exists in this catalog
        // (dbt's CREATE SCHEMA may not have landed here); idempotent.
        ensure_namespace(catalog.as_ref(), &namespace).await?;

        // Capture the SELECT plan as a synthetic INSERT-into-target wrapper for
        // OpenLineage extraction. The wrapper is never executed; it lets the
        // extractor walk the source plan for inputs + column lineage and the
        // wrapper for the output dataset. Captured before either CREATE OR
        // REPLACE path executes the stream.
        let source_plan = df.logical_plan().clone();
        let (lin_catalog, lin_namespace, lin_table) =
            lineage_target_parts(&self.config, session, table_name, &table_ident);
        if let Ok(wrapper) =
            build_lineage_insert_plan(source_plan, None, &lin_catalog, &lin_namespace, &lin_table)
        {
            *plan_out = Some(sqe_lineage::PlanOrHint::Plan(Box::new(wrapper)));
        }

        // CREATE OR REPLACE TABLE ... AS SELECT on an EXISTING table (500).
        // This used to be an unconditional `drop_table` in `query_handler`,
        // resolved against the default warehouse, issued BEFORE the SELECT ran:
        // `CREATE OR REPLACE TABLE t AS SELECT ... FROM t` dropped `t` and then
        // failed to plan, any later failure left the user with no table at all,
        // and a 3-part name dropped the same-named table in the wrong catalog.
        // Both replacement shapes are one commit on the live table, which
        // keeps its UUID, snapshot history and grants:
        //
        //  - the SELECT's schema, partitioning and sort order match the live
        //    table: swap the contents in.
        //  - they differ: the new schema, spec and sort order become current
        //    in the same commit as the data (#892, #897).
        let existing = if or_replace {
            if session_catalog.table_exists(&table_ident).await? {
                Some(catalog.load_table(&table_ident).await.map_err(|e| {
                    SqeError::Catalog(format!(
                        "CREATE OR REPLACE: failed to load the existing table '{table_ident}': {e}"
                    ))
                })?)
            } else {
                None
            }
        } else {
            None
        };
        if let Some(live) = &existing {
            // A caller who may not write is refused here, before any file
            // (#880). The probe asserts on the live table, not the evolved
            // replacement.
            session_catalog
                .check_write_access(&table_ident, live)
                .await?;
            self.refuse_replace_under_policy(
                session,
                target_catalog.clone(),
                &table_ident,
                live,
                "CREATE OR REPLACE",
            )
            .await?;
        }

        if let Some(live) = &existing {
            // A replace keeps the live table's format version unless the
            // statement or the SELECT needs a higher one (#892).
            let live_version = live.metadata().format_version();
            let version = ctas_replace::replace_format_version(
                &table_ident,
                live_version,
                requested_format_version(user_options)?,
                arrow_schema_has_variant(output_schema.as_arrow()),
            )?;
            let (arrow_schema, iceberg_schema, partition_spec) = if version == create_format_version
            {
                (arrow_schema, iceberg_schema, partition_spec)
            } else {
                let arrow = Arc::new(write_schema_for_format_version(
                    output_schema.as_arrow(),
                    version,
                ));
                let iceberg = arrow_schema_to_iceberg(&arrow)?;
                let spec = trino.partition_spec(partition_by, &iceberg)?;
                (arrow, iceberg, spec)
            };
            // The replace keeps the live table, so a Trino `location` must
            // be its own (#897).
            trino.check_replace_location(live)?;
            let in_place = version == live_version
                && ctas_replace_is_in_place(
                    live,
                    &arrow_schema,
                    partition_spec.as_ref(),
                    &iceberg_schema,
                )
                && trino.keeps_sort_order(live, &iceberg_schema);
            let (write_table, shape, properties) = if in_place {
                let properties = PropertyChanges {
                    set: replace_in_place_properties(user_options),
                    remove: Vec::new(),
                };
                (live.clone(), None, properties)
            } else {
                // Other columns, partitioning, format version or Trino
                // `sorted_by`: the new shape becomes current in the same
                // commit as the data (#892, #897).
                ctas_replace::refuse_shape_change_off_main(&table_ident)?;
                let columns: Vec<&str> = arrow_schema
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect();
                let properties = replace_shape_properties(
                    user_options,
                    live.metadata().properties(),
                    live.metadata().current_schema(),
                    &columns,
                    sqe_core::json_columns::marked_columns(&arrow_schema),
                );
                let sort_order = trino.replace_sort_order(&iceberg_schema)?;
                let (shape, evolved) = ctas_replace::plan_replace_shape(
                    live,
                    iceberg_schema,
                    partition_spec,
                    sort_order,
                    version,
                )?;
                (evolved, Some(shape), properties)
            };
            let total_rows = self
                .ctas_replace_in_place(
                    session,
                    ctx,
                    df,
                    &session_catalog,
                    write_table,
                    &table_ident,
                    &properties,
                    shape.as_ref(),
                )
                .await?;
            let replaced = catalog.load_table(&table_ident).await.ok();
            record_lineage_snapshot(
                plan_out,
                replaced.and_then(|t| t.metadata().current_snapshot_id()),
            );
            return affected_rows_batch(total_rows as u64);
        }

        let create_ident = table_ident.clone();
        let create_name = name.clone();
        // `engine_write`: a CTAS creates and then commits data as the person,
        // and the catalog authorizes that commit as `update`. Ask `create`
        // and `update` before `createTable`, so a create-only person is
        // refused with nothing registered rather than left with an empty
        // table they may not drop.
        session_catalog
            .check_create_with_data_allowed(&create_ident)
            .await?;
        let location = match trino.location() {
            Some(location) => Some(location),
            None => unique_table_location(catalog.as_ref(), &namespace, &create_name).await,
        };
        // Merge user TBLPROPERTIES / WITH options (see handle_ctas for why):
        // a CTAS must keep properties like write.parquet.bloom-filter-* that
        // drive the data write, matching the plain CREATE TABLE path.
        let mut props = create_table_properties(rest_catalog, create_format_version, user_options);
        // A string column the SELECT marks as JSON text stays JSON (#848).
        record_json_columns(
            &mut props,
            sqe_core::json_columns::marked_columns(&arrow_schema),
        );
        let table_creation = TableCreation::builder()
            .name(create_name.clone())
            .schema(iceberg_schema)
            .location_opt(location)
            .format_version(create_format_version)
            .partition_spec_opt(partition_spec)
            .sort_order_opt(sort_order)
            .properties(props)
            .build();

        let _created_table = trino
            .create_table(catalog.as_ref(), &namespace, table_creation)
            .await
            .map_err(|e| {
                let msg = format!("Failed to create table: {e}");
                sqe_core::catalog_scope::keep_scope_reason(&e, SqeError::Catalog(msg))
            })?;

        let table = catalog
            .load_table(&create_ident)
            .await
            .map_err(|e| SqeError::Catalog(format!("Failed to load created table: {e}")))?;

        // Stream + commit wrapped so any failure after `catalog.create_table`
        // rolls back the partially-created table. Same rationale as the
        // non-streaming `handle_ctas` path: a failed write or commit leaves
        // the catalog entry plus S3 prefix in place, which Polaris's
        // location-uniqueness check rejects on every retry.
        let tracker = new_upload_tracker();
        let cleanup_guard =
            WriteCleanupGuard::new(table.file_io().clone(), tracker.clone(), "ctas-streaming")
                .with_metrics(self.metrics.clone());
        let post_create: sqe_core::Result<(usize, Option<i64>)> = async {
            // Creating a table is not the right to write data into it: a
            // caller with create but no write is refused before any file,
            // and the refusal rolls the create back (#880).
            session_catalog
                .check_write_access(&create_ident, &table)
                .await?;
            let stream = self.execute_source_stream(df, "CTAS").await?;
            // Puffin NDV sketches ride along on the stream when the table
            // opted in; the buffered path clones batches instead, which the
            // streaming path exists to avoid.
            let (stream, sketch_acc) = tap_stream_for_puffin_sketches(&table, stream);

            let (data_files, total_rows) = write_data_files_streaming_with_metrics(
                &table,
                stream,
                "ctas",
                self.metrics.as_ref(),
                self.compression(session),
                tracker,
                self.fanout_limits(Some(ctx.runtime_env().memory_pool.clone())),
            )
            .await?;

            let snapshot_id;
            if !data_files.is_empty() {
                let files_for_retry = data_files.clone();
                let catalog_for_commit = catalog.clone();
                let props = snapshot_props::current();
                let committed = commit_with_retry(
                    catalog.as_ref(),
                    &create_ident,
                    "ctas-streaming",
                    move |fresh_table| {
                        let files = files_for_retry.clone();
                        let cat = catalog_for_commit.clone();
                        let props = props.clone();
                        async move {
                            let tx = Transaction::new(&fresh_table);
                            let action = tx.fast_append().add_data_files(files);
                            let action = snapshot_props::stamp_append(action, &props);
                            let tx = action.apply(tx)?;
                            tx.commit(cat.as_ref()).await
                        }
                    },
                )
                .await
                .inspect_err(|e| cleanup_guard.keep_if_outcome_unknown(e))
                .map_err(|e| {
                    SqeError::with_code(
                        SqeErrorCode::ExecutionFailed,
                        format!("Failed to commit CTAS transaction: {e}"),
                    )
                })?;
                snapshot_id = committed.metadata().current_snapshot_id();
                cleanup_guard.mark_committed();
                info!(
                    table = %create_ident,
                    total_rows,
                    "CTAS committed successfully (streaming)"
                );
                if let Some(sketches) = finish_puffin_sketches(sketch_acc) {
                    self.carry_puffin_statistics(
                        catalog.as_ref(),
                        &create_ident,
                        crate::puffin_carry::CarryOp::Insert,
                        Some(&sketches),
                    )
                    .await;
                }
            } else {
                // The empty table is created; with snapshot properties it
                // also gets the marker snapshot.
                snapshot_id = self
                    .commit_empty_snapshot(session, &session_catalog, &create_ident)
                    .await?;
                cleanup_guard.mark_committed();
                info!(
                    table = %create_ident,
                    "CTAS created empty table (no data to write)"
                );
            }
            Ok((total_rows, snapshot_id))
        }
        .await;

        let (total_rows, snapshot_id) = match post_create {
            Ok(done) => done,
            Err(err) => {
                return Err(ctas_rollback::roll_back(&catalog, &table, &create_ident, err).await)
            }
        };
        record_lineage_snapshot(plan_out, snapshot_id);

        // The table exists and holds its data now: drop the caller's cached
        // session context and every token's metadata entry for it (507).
        self.after_commit(session, session_catalog.as_ref(), &table_ident)
            .await;

        // Report the written-row count as a 1-row `rows_affected` batch,
        // consistent with the buffered INSERT path and the DELETE/UPDATE/MERGE
        // handlers. The coordinator recovers it (O2) into query history + audit.
        affected_rows_batch(total_rows as u64)
    }

    /// `CREATE OR REPLACE TABLE ... AS SELECT` against an existing Iceberg
    /// table the SELECT already fits (architecture review 500).
    ///
    /// Writes the new data files into the live table first, then swaps them in
    /// with ONE `rewrite_files` commit that removes every live data file plus
    /// the position deletes those files supersede. Consequences, all of which
    /// the previous drop-then-create got wrong:
    ///
    /// - the table keeps its UUID and its snapshot history, so time travel and
    ///   `rollback_to_snapshot` still cross the replace;
    /// - `CREATE OR REPLACE TABLE t AS SELECT ... FROM t` works: the stream is
    ///   fully consumed (against the pre-swap snapshot) before the commit;
    /// - a failing SELECT, a failing write or four lost commit races leave the
    ///   original table and its data exactly as they were — the cleanup guard
    ///   removes the parquet files this attempt wrote;
    /// - grants survive, because nothing is dropped.
    ///
    /// `properties` (the statement's `WITH` / `TBLPROPERTIES`, see
    /// [`replace_in_place_properties`]) are set in the same commit as the
    /// swap; the live table's other properties stay (#894).
    ///
    /// `shape`: the new columns, partitioning or format version when they
    /// differ from the live table's (#892). `table` is then the live table as
    /// it reads after that change, so the data files are written in the new
    /// shape, and the change commits together with the data swap.
    #[allow(clippy::too_many_arguments)]
    async fn ctas_replace_in_place(
        &self,
        session: &Session,
        ctx: &DFSessionContext,
        df: datafusion::dataframe::DataFrame,
        catalog: &Arc<SessionCatalog>,
        table: IcebergTable,
        table_ident: &TableIdent,
        properties: &PropertyChanges,
        shape: Option<&ReplaceTableShapeAction>,
    ) -> sqe_core::Result<usize> {
        info!(
            table = %table_ident,
            shape_change = shape.is_some(),
            "CREATE OR REPLACE TABLE: replacing contents in place"
        );

        let tracker = new_upload_tracker();
        let cleanup_guard =
            WriteCleanupGuard::new(table.file_io().clone(), tracker.clone(), "ctas-replace")
                .with_metrics(self.metrics.clone());

        let stream = self
            .execute_source_stream(df, "CREATE OR REPLACE TABLE")
            .await?;
        let (stream, sketch_acc) = tap_stream_for_puffin_sketches(&table, stream);
        let (data_files, total_rows) = write_data_files_streaming_with_metrics(
            &table,
            stream,
            "ctas",
            self.metrics.as_ref(),
            self.compression(session),
            tracker,
            self.fanout_limits(Some(ctx.runtime_env().memory_pool.clone())),
        )
        .await?;

        let borrowed = (&data_files, table_ident);
        let committed = self
            .commit_rewrite_and_properties_with_retry(
                catalog.as_catalog().as_ref(),
                table_ident,
                "ctas-replace",
                "CREATE OR REPLACE TABLE",
                properties,
                shape,
                move |fresh_table| {
                    let (data_files, table_ident) = borrowed;
                    let has_shape = shape.is_some();
                    async move {
                        let live = self.collect_data_files(&fresh_table).await?;
                        if live.is_empty() && data_files.is_empty() && !has_shape {
                            info!(
                                table = %table_ident,
                                "CREATE OR REPLACE: empty table replaced by an empty \
                                 SELECT; nothing to commit"
                            );
                            return Ok(None);
                        }
                        let live_was_empty = live.is_empty();
                        let removed_files = live.len();
                        let files_to_remove = self
                            .extend_with_superseded_deletes(&fresh_table, live)
                            .await?;
                        info!(
                            table = %table_ident,
                            removed_files,
                            new_files = data_files.len(),
                            "CREATE OR REPLACE: committing atomic content swap"
                        );
                        Ok(Some(RewriteAttempt {
                            add: data_files.clone(),
                            remove: files_to_remove,
                            cleanup: None,
                            value: !(live_was_empty && data_files.is_empty()),
                        }))
                    }
                },
            )
            .await;

        // On failure the guard's Drop deletes the parquet files this statement
        // wrote; the table keeps the contents it had. Unless the outcome is
        // unknown: the swap may have landed, so the files stay.
        let committed = committed.inspect_err(|e| cleanup_guard.keep_if_outcome_unknown(e))?;
        cleanup_guard.mark_committed();
        // No data moved (an empty table replaced by an empty SELECT): record
        // the statement as an empty snapshot, as a plain CTAS does. The
        // properties are already in a shape commit; otherwise they go now.
        match committed {
            Some(true) => {}
            Some(false) => {
                self.commit_empty_snapshot(session, catalog, table_ident)
                    .await?;
            }
            None => {
                self.commit_empty_snapshot(session, catalog, table_ident)
                    .await?;
                let bridge = catalog.as_catalog();
                commit_properties(bridge.as_ref(), table_ident, properties).await?;
            }
        }

        if let Some(sketches) = finish_puffin_sketches(sketch_acc) {
            // The replaced contents are gone, so the previous snapshot's
            // statistics do not apply: only the new sketches are registered
            // (previous stats are still unioned as an upper bound if present).
            self.carry_puffin_statistics(
                catalog.as_catalog().as_ref(),
                table_ident,
                crate::puffin_carry::CarryOp::InsertOverwrite,
                Some(&sketches),
            )
            .await;
        }

        self.after_commit(session, catalog.as_ref(), table_ident)
            .await;
        info!(
            table = %table_ident,
            total_rows,
            "CREATE OR REPLACE TABLE committed successfully (in-place swap)"
        );
        Ok(total_rows)
    }

    /// Handle INSERT INTO ns.table SELECT ... — streaming variant.
    ///
    /// Streams batches from the SELECT directly to the Parquet writer without
    /// buffering the full result set. Peak memory is O(batch_size).
    #[instrument(skip(self, session, stmt, ctx, select_sql, plan_out), fields(username = %session.user.username))]
    pub async fn handle_insert_streaming(
        &self,
        session: &Session,
        stmt: &Statement,
        ctx: &DFSessionContext,
        select_sql: &str,
        plan_out: &mut Option<sqe_lineage::PlanOrHint>,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let (table_name, _, _) = insert_target(stmt)?;
        let target_catalog = resolve_target_catalog(catalog_qualifier(table_name), session);
        // Keep the resolved `SessionCatalog`, not only the erased bridge:
        // `commit_written_files` needs it for the post-commit cache
        // invalidation (507).
        let session_catalog = self
            .resolve_session_catalog(session, target_catalog.as_deref())
            .await?;
        self.handle_insert_streaming_on(
            session,
            stmt,
            session_catalog,
            ctx,
            select_sql,
            plan_out,
            policy_summary_out,
        )
        .await
    }

    /// [`Self::handle_insert_streaming`] against a catalog the caller already
    /// resolved. The embedded CLI holds its catalogs itself and has no
    /// coordinator session layer to resolve them through.
    #[allow(clippy::too_many_arguments)]
    pub async fn handle_insert_streaming_on(
        &self,
        session: &Session,
        stmt: &Statement,
        session_catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        select_sql: &str,
        plan_out: &mut Option<sqe_lineage::PlanOrHint>,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let (table_name, explicit_columns, overwrite) = insert_target(stmt)?;

        let table_ident = resolve_table_ident(table_name, session)?;

        info!(
            username = %session.user.username,
            table = %table_ident,
            overwrite,
            "Executing INSERT INTO SELECT (streaming)"
        );

        let target_catalog = resolve_target_catalog(catalog_qualifier(table_name), session);
        session_catalog.admit_txn_write(&table_ident).await?;
        let catalog: Arc<dyn Catalog> = session_catalog.as_catalog();
        let table = catalog
            .load_table(&table_ident)
            .await
            .map_err(|e| SqeError::Catalog(format!("Failed to load table: {e}")))?;
        // A caller who may not write is refused here, before any file (#880).
        session_catalog
            .check_write_access(&table_ident, &table)
            .await?;
        if overwrite {
            self.refuse_replace_under_policy(
                session,
                target_catalog.clone(),
                &table_ident,
                &table,
                "INSERT OVERWRITE",
            )
            .await?;
        }

        let effective_sql = if explicit_columns.is_empty() {
            select_sql.to_string()
        } else {
            reorder_insert_select(
                select_sql,
                explicit_columns,
                table.metadata().current_schema().as_ref(),
            )?
        };

        // The source is planned on its own, so a bound placeholder written
        // straight into a column (`VALUES (?, ?)`) has no type until it
        // meets the table; give it the column's, so a wrong value is refused
        // at binding instead of failing in the write's cast, whose error
        // quotes it. `effective_sql` yields the table's columns in order.
        let target_types: Vec<_> = build_arrow_schema_for_table(&table)?
            .fields()
            .iter()
            .map(|f| f.data_type().clone())
            .collect();
        let df = sqe_catalog::txn::with_insert_target(
            target_types,
            sqe_catalog::file_tvf_prepare::plan_sql(ctx, &effective_sql),
        )
        .await
        .map_err(SqeError::planning)?;

        // 505: fail a mis-shaped INSERT here, at planning time, before the
        // stream starts and before the writer opens its first parquet part.
        let source_columns: Vec<String> = df
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        check_insert_arity(
            &source_columns,
            table.metadata().current_schema().as_ref(),
            &table_ident,
        )?;

        // Enforce row filters, column masks, and restricted columns on the
        // source SELECT. Without this, INSERT INTO sink SELECT FROM masked
        // would copy plaintext into sink, bypassing every policy. The rewrite
        // and the physical planning in `execute_stream` are recursive and run
        // on the dedicated planning stack (#640); the stream itself is polled
        // on the runtime threads, in the transaction scope `carried` brings.
        let source_plan = df.logical_plan().clone();
        let (stream, policy_summary, lineage_plan) =
            sqe_core::runtime::on_planning_stack(sqe_catalog::txn::carried(async {
                let (enforced_plan, policy_summary) =
                    self.enforce_source_plan(session, &sqe_policy::TableScope::of(ctx), source_plan)
                        .await?;

                // The stub carries the target table's columns, so lineage
                // names output column i after the table's column i (the
                // source is in table order, reordered above for an explicit
                // column list), not after the SELECT expression feeding it.
                let (lin_catalog, lin_namespace, lin_table) =
                    lineage_target_parts(&self.config, session, table_name, &table_ident);
                let lineage_plan = build_lineage_insert_plan(
                    enforced_plan.clone(),
                    build_arrow_schema_for_table(&table)
                        .ok()
                        .map(|s| s.as_ref().clone()),
                    &lin_catalog,
                    &lin_namespace,
                    &lin_table,
                )
                .ok();

                let df = ctx
                    .execute_logical_plan(enforced_plan)
                    .await
                    .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Plan execution failed: {e}")))?;

                let stream = self.execute_source_stream(df, "INSERT source").await?;
                Ok::<_, SqeError>((stream, policy_summary, lineage_plan))
            }))
            .await?;
        *policy_summary_out = Some(policy_summary);
        if let Some(wrapper) = lineage_plan {
            *plan_out = Some(sqe_lineage::PlanOrHint::Plan(Box::new(wrapper)));
        }

        let stream = self
            .with_check_guard(
                session,
                ctx,
                catalog_qualifier(table_name),
                &table_ident,
                &table,
                stream,
            )
            .await?;
        let (stream, sketch_acc) = tap_stream_for_puffin_sketches(&table, stream);

        let tracker = new_upload_tracker();
        let cleanup_guard =
            WriteCleanupGuard::new(table.file_io().clone(), tracker.clone(), "insert-streaming")
                .with_metrics(self.metrics.clone());
        let (data_files, total_rows) = write_data_files_streaming_with_metrics(
            &table,
            stream,
            "insert",
            self.metrics.as_ref(),
            self.compression(session),
            tracker,
            self.fanout_limits(Some(ctx.runtime_env().memory_pool.clone())),
        )
        .await?;

        if total_rows == 0 && !overwrite {
            info!(table = %table_ident, "INSERT SELECT returned no rows — nothing to write");
            cleanup_guard.mark_committed();
            // With snapshot properties the empty INSERT still commits a marker.
            let marker = self
                .commit_empty_snapshot(session, &session_catalog, &table_ident)
                .await?;
            record_lineage_snapshot(plan_out, marker);
            return affected_rows_batch(0);
        }

        let snapshot_id = self
            .commit_written_files(
                session,
                &session_catalog,
                &table_ident,
                data_files,
                overwrite,
            )
            .await
            .inspect_err(|e| cleanup_guard.keep_if_outcome_unknown(e))?;
        cleanup_guard.mark_committed();
        record_lineage_snapshot(plan_out, snapshot_id);

        if let Some(sketches) = finish_puffin_sketches(sketch_acc) {
            let op = if overwrite {
                crate::puffin_carry::CarryOp::InsertOverwrite
            } else {
                crate::puffin_carry::CarryOp::Insert
            };
            self.carry_puffin_statistics(catalog.as_ref(), &table_ident, op, Some(&sketches))
                .await;
            // The sidecar is a SECOND metadata commit on this table, after the
            // data commit's own `after_commit` already refreshed the caches.
            self.after_commit(session, session_catalog.as_ref(), &table_ident)
                .await;
        }

        info!(
            table = %table_ident,
            total_rows,
            overwrite,
            "INSERT committed successfully (streaming)"
        );

        // Report the written-row count as a 1-row `rows_affected` batch,
        // consistent with the buffered INSERT path and the DELETE/UPDATE/MERGE
        // handlers. The coordinator recovers it (O2) into query history + audit.
        affected_rows_batch(total_rows as u64)
    }

    /// Handle CREATE TABLE [IF NOT EXISTS] ns.table (column definitions)
    ///
    /// Creates an empty Iceberg table from explicit column definitions.
    /// Honours V3 features (nanosecond timestamps, column defaults) by
    /// auto-bumping the format version.
    #[instrument(skip(self, session, stmt), fields(username = %session.user.username))]
    pub async fn handle_create_table(
        &self,
        session: &Session,
        stmt: &Statement,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let ct = match stmt {
            Statement::CreateTable(ct) => ct,
            other => {
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Expected CreateTable statement, got: {other}"
                )));
            }
        };

        // Trino's `CREATE TABLE new (LIKE src)` copies the source table's
        // schema. The classifier rewrites the parenthesized form to the plain
        // `LIKE src` sqlparser records in `CreateTable.like`; copy the source
        // schema here (#343).
        if let Some(like_kind) = &ct.like {
            return self.handle_create_table_like(session, ct, like_kind).await;
        }

        // Resolve the target catalog: an explicit 3-part qualifier wins, else the
        // session's connection catalog (Trino `catalog=...` header / Flight
        // default), else the configured default warehouse. Without the session
        // fallback a dbt/Trino client connected with catalog=ws_team_a issuing an
        // unqualified statement resolves against the default warehouse.
        let target_catalog = resolve_target_catalog(catalog_qualifier(&ct.name), session);
        let session_catalog = self
            .resolve_session_catalog(session, target_catalog.as_deref())
            .await?;
        let rest_catalog = matches!(
            self.config.catalog.backend,
            sqe_core::config::CatalogBackend::Rest
        );
        self.handle_create_table_on(session, stmt, session_catalog, rest_catalog)
            .await
    }

    /// [`Self::handle_create_table`] against a catalog the caller already
    /// resolved, as the embedded CLI does. `rest_catalog` says whether the
    /// catalog speaks the Iceberg REST protocol: a REST create carries the
    /// format version only as the reserved `format-version` property, which
    /// a local catalog (SQLite) refuses. `CREATE TABLE ... (LIKE src)` is not
    /// handled here.
    pub async fn handle_create_table_on(
        &self,
        session: &Session,
        stmt: &Statement,
        session_catalog: Arc<SessionCatalog>,
        rest_catalog: bool,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let ct = match stmt {
            Statement::CreateTable(ct) => ct,
            other => {
                return Err(SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Expected CreateTable statement, got: {other}"),
                ));
            }
        };
        if ct.like.is_some() {
            return Err(SqeError::with_code(
                SqeErrorCode::NotSupported,
                "CREATE TABLE ... LIKE runs on a coordinator only",
            ));
        }

        // Trino table properties, refused before anything runs (#897).
        let trino =
            trino_props::TrinoTableOptions::parse(&ct.table_options, ct.partition_by.is_some())?;
        let table_ident = resolve_table_ident(&ct.name, session)?;
        let namespace = table_ident.namespace().clone();
        let name = table_ident.name().to_string();

        if ct.columns.is_empty() {
            return Err(SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                "CREATE TABLE requires at least one column definition",
            ));
        }

        // Convert SQL column definitions to Arrow and Iceberg schemas (folds
        // unquoted names, #337) and decide the format version: V3 features
        // upgrade the table, else a `format-version` option, else the
        // configured default (V3 unless set to 2). JSON is a variant on V3 (#849).
        let (arrow_schema, iceberg_schema, format_version) =
            plan_create_table_schema(&ct.columns, trino.options(), self.format_version())?;
        // PARTITIONED BY / `partitioning` as an Iceberg partition spec
        // (identity for bare columns, else year/month/day/hour/bucket/
        // truncate/void), and `sorted_by`: built before the namespace is
        // touched, so a bad column leaves nothing behind.
        let partition_spec = trino.partition_spec(ct.partition_by.as_deref(), &iceberg_schema)?;
        let sort_order = trino.sort_order(&iceberg_schema)?;

        info!(
            username = %session.user.username,
            namespace = %namespace,
            table = %name,
            columns = arrow_schema.fields().len(),
            format_version = ?format_version,
            "Creating empty table"
        );

        let catalog: Arc<dyn Catalog> = session_catalog.as_catalog();

        // Defense-in-depth: make sure the namespace exists in THIS catalog before
        // creating the table. dbt issues CREATE SCHEMA IF NOT EXISTS first; if that
        // did not land in this catalog the create would fail opaquely with
        // "namespace does not exist". Idempotent.
        ensure_namespace(catalog.as_ref(), &namespace).await?;

        if ct.if_not_exists && catalog.load_table(&table_ident).await.is_ok() {
            info!(table = %table_ident, "Table already exists, skipping (IF NOT EXISTS)");
            return Ok(vec![]);
        }

        // Merge in user-specified TBLPROPERTIES / WITH options so Polaris
        // stores them alongside the format-version directive. Without this
        // step CREATE TABLE silently drops every property the user typed.
        // sqlparser 0.62 folds the old `table_properties` (TBLPROPERTIES) and
        // `with_options` (WITH (...)) fields into a single `table_options`
        // enum. Extract the user options regardless of which syntax produced
        // them so CREATE TABLE keeps every property the user typed.
        let mut props = create_table_properties(rest_catalog, format_version, trino.options());
        // Below v3 a JSON column is a string; the property keeps it JSON (#848).
        if format_version != FormatVersion::V3 {
            record_json_columns(&mut props, declared_json_columns(&ct.columns));
        }

        let location = match trino.location() {
            Some(location) => Some(location),
            None => unique_table_location(catalog.as_ref(), &namespace, &name).await,
        };
        let table_creation = TableCreation::builder()
            .name(name.clone())
            .schema(iceberg_schema)
            .location_opt(location)
            .format_version(format_version)
            .properties(props)
            .partition_spec_opt(partition_spec)
            .sort_order_opt(sort_order)
            .build();

        trino
            .create_table(catalog.as_ref(), &namespace, table_creation)
            .await
            .map_err(|e| {
                let msg = format!("Failed to create table: {e}");
                sqe_core::catalog_scope::keep_scope_reason(&e, SqeError::Catalog(msg))
            })?;

        info!(
            namespace = %namespace,
            table = %name,
            "Table created successfully"
        );

        // A new table changes what the caller's cached session context can
        // resolve, so the same hook every write path uses runs here too (507).
        self.after_commit(session, session_catalog.as_ref(), &table_ident)
            .await;

        Ok(vec![])
    }

    /// Handle `CREATE TABLE new (LIKE src)` by copying the source table's
    /// current schema (#343).
    ///
    /// The new table is created empty (no data), with a freshly assigned set of
    /// Iceberg field IDs derived from the source's Arrow schema. Table
    /// properties, partitioning, and sort order are NOT copied: Trino gates
    /// those behind explicit `INCLUDING PROPERTIES` clauses that SQE does not
    /// yet parse, so the safe default is a plain schema copy. The source is
    /// resolved against its own catalog qualifier, so `CREATE TABLE a.b.new
    /// (LIKE c.d.src)` copies across catalogs.
    async fn handle_create_table_like(
        &self,
        session: &Session,
        ct: &sqlparser::ast::CreateTable,
        like_kind: &sqlparser::ast::CreateTableLikeKind,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        use sqlparser::ast::CreateTableLikeKind;

        let src_name = match like_kind {
            CreateTableLikeKind::Plain(l) | CreateTableLikeKind::Parenthesized(l) => &l.name,
        };
        // Resolve unqualified names against the session schema (X-Trino-Schema),
        // matching Trino and the read path. `parse_table_ref` alone defaults a
        // 1-part name to the `default` namespace, which would miss a source
        // table that lives in the session schema.
        let src_ident = resolve_table_ident(src_name, session)?;
        let table_ident = resolve_table_ident(&ct.name, session)?;
        let namespace = table_ident.namespace().clone();
        let name = table_ident.name().to_string();

        // Load the source table's current schema (resolved against the source's
        // own catalog qualifier) and re-derive a clean Iceberg schema from it.
        let src_catalog = self
            .create_catalog_bridge(session, catalog_qualifier(src_name).as_deref())
            .await?;
        let src_table = src_catalog.load_table(&src_ident).await.map_err(|e| {
            SqeError::Catalog(format!(
                "CREATE TABLE LIKE: source table '{src_ident}' not found: {e}"
            ))
        })?;
        let src_arrow = iceberg::arrow::schema_to_arrow_schema(
            src_table.metadata().current_schema(),
        )
        .map_err(|e| {
            SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("CREATE TABLE LIKE: source schema conversion: {e}"))
        })?;
        let iceberg_schema = arrow_schema_to_iceberg(&src_arrow)?;

        info!(
            username = %session.user.username,
            namespace = %namespace,
            table = %name,
            source = %src_ident,
            columns = src_arrow.fields().len(),
            "Creating table from LIKE source"
        );

        let target_catalog = resolve_target_catalog(catalog_qualifier(&ct.name), session);
        let session_catalog = self
            .resolve_session_catalog(session, target_catalog.as_deref())
            .await?;
        let catalog: Arc<dyn Catalog> = session_catalog.as_catalog();

        ensure_namespace(catalog.as_ref(), &namespace).await?;

        if ct.if_not_exists && catalog.load_table(&table_ident).await.is_ok() {
            info!(table = %table_ident, "Table already exists, skipping (IF NOT EXISTS)");
            return Ok(vec![]);
        }

        // A variant column exists only from v3 (#849).
        let format_version = if schema_has_variant(&iceberg_schema) {
            FormatVersion::V3
        } else {
            self.format_version()
        };
        let mut props = self.format_version_props(format_version);
        // The source's JSON columns are strings here too; keep them JSON (#848).
        record_json_columns(
            &mut props,
            sqe_core::json_columns::json_columns(src_table.metadata().properties()),
        );
        let location = unique_table_location(catalog.as_ref(), &namespace, &name).await;
        let table_creation = TableCreation::builder()
            .name(name.clone())
            .schema(iceberg_schema)
            .location_opt(location)
            .format_version(format_version)
            .properties(props)
            .build();

        create_table_at_location(catalog.as_ref(), &namespace, table_creation)
            .await
            .map_err(|e| {
                let msg = format!("Failed to create table: {e}");
                sqe_core::catalog_scope::keep_scope_reason(&e, SqeError::Catalog(msg))
            })?;

        info!(namespace = %namespace, table = %name, "Table created successfully (LIKE)");
        self.after_commit(session, session_catalog.as_ref(), &table_ident)
            .await;
        Ok(vec![])
    }

    /// Handle DELETE FROM ns.table [WHERE ...]
    ///
    /// Uses Copy-on-Write: reads all data files, filters out rows matching
    /// the WHERE predicate, writes new files with surviving rows, and
    /// atomically swaps via rewrite_files().
    ///
    /// Without a WHERE clause, this is a truncate: commits a rewrite that
    /// removes all data files.
    #[instrument(skip(self, session, stmt, catalog, ctx, policy_summary_out), fields(username = %session.user.username))]
    pub async fn handle_delete(
        &self,
        session: &Session,
        stmt: &Statement,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let table_ident = resolve_delete_target_ident(stmt, session)?;
        catalog.admit_txn_write(&table_ident).await?;
        let delete = match stmt {
            Statement::Delete(d) => d,
            // unreachable: resolve_delete_target_ident above already filtered.
            other => {
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Expected DELETE statement, got: {other}"
                )))
            }
        };

        let table = catalog.load_table(&table_ident).await?;
        // A caller who may not write is refused here, before any file (#880).
        catalog.check_dml_write_access(&table_ident, &table).await?;

        let where_clause = &delete.selection;
        // Snapshot-independent setup (schema + policy predicates) runs once;
        // the data-file changes are retried against a reloaded snapshot on an
        // optimistic-concurrency conflict.
        let target_schema = build_arrow_schema_for_table(&table)?;
        let predicates = self
            .compute_write_predicates(
                session,
                catalog_qualifier(delete_target_object_name(stmt)?),
                &table_ident,
                target_schema,
                policy_summary_out,
            )
            .await?;

        // No WHERE = truncate. With no policy row filter we keep the fast
        // path: drop every file. With a row filter we must preserve rows
        // outside the user's view, so the truncate degrades into a CoW
        // rewrite under the row filter (handled by the main path below).
        if where_clause.is_none() && predicates.row_filter_sql.is_none() {
            let truncated_rows = self
                .truncate_via_rewrite(session, &catalog, &table_ident, "DELETE")
                .await?;
            return affected_rows_batch(truncated_rows as u64);
        }

        // Lift any `IN (subquery)` expressions out of the WHERE into materialised
        // scratch MemTables joined via LEFT JOIN. The guard must outlive every
        // rewrite below; its Drop deregisters the scratch tables.
        let raw_where = where_clause
            .as_ref()
            .map(|w| format!("{w}"))
            .unwrap_or_else(|| "TRUE".to_string());
        let (where_sql, joins_sql, _in_subq_guard) =
            self.lift_in_subqueries(session, &raw_where, ctx).await?;

        // Partition-pruned CoW under optimistic-concurrency retry: each attempt
        // re-reads the snapshot, rewrites only data files whose partition could
        // match the WHERE (rest untouched, #263), and commits. A commit conflict
        // re-runs the whole rewrite against the reloaded snapshot (#47) — the
        // loop itself lives in `commit_rewrite_with_retry` (506).
        let borrowed = (&where_sql[..], &joins_sql[..], &predicates, &table_ident);
        let total_deleted = self
            .commit_rewrite_with_retry(
                catalog.as_catalog().as_ref(),
                &table_ident,
                "delete-cow",
                "DELETE",
                move |fresh_table| {
                    // Every capture is a `Copy` reference so the per-attempt
                    // `async move` block can take its own copy out of the
                    // `FnMut` closure.
                    let (where_sql, joins_sql, predicates, table_ident) = borrowed;
                    async move {
                        let old_data_files = self.collect_data_files(&fresh_table).await?;
                        if old_data_files.is_empty() {
                            info!(table = %table_ident, "DELETE: table has no data files, nothing to delete");
                            return Ok(None);
                        }
                        let (to_rewrite, pruned_files) = partition_prune_cow_files(
                            old_data_files,
                            &fresh_table,
                            where_clause.as_ref(),
                        );
                        if to_rewrite.is_empty() {
                            info!(table = %table_ident, "DELETE: no partitions match the WHERE clause; nothing to rewrite");
                            return Ok(None);
                        }
                        if pruned_files > 0 {
                            info!(table = %table_ident, pruned_files, rewrite_files = to_rewrite.len(), "DELETE: partition-pruned CoW rewrite");
                        }
                        info!(
                            table = %table_ident,
                            file_count = to_rewrite.len(),
                            spec_ids = ?distinct_spec_ids(&to_rewrite),
                            where_clause = %where_sql,
                            policy_row_filter = predicates.row_filter_sql.is_some(),
                            policy_masks = predicates.column_mask_sqls.len(),
                            "DELETE: CoW rewrite"
                        );

                        let mut new_data_files = Vec::new();
                        let mut deleted_this_attempt = 0usize;
                        let tracker = new_upload_tracker();
                        let cleanup_guard = WriteCleanupGuard::new(
                            fresh_table.file_io().clone(),
                            tracker.clone(),
                            "delete-cow",
                        )
                        .with_metrics(self.metrics.clone());
                        let pool = ctx.runtime_env().memory_pool.clone();
                        let read_plan = self.plan_delete_aware_read(&fresh_table).await?;

                        for data_file in &to_rewrite {
                            let file_path = data_file.file_path();
                            let batches = self
                                .read_data_file_applying_deletes(&read_plan, file_path, ctx, true)
                                .await?;
                            if batches.is_empty() {
                                continue;
                            }
                            // Pool-track the surviving-rows accumulation (Layer A,
                            // cow-keep-buffer). Per-file and a subset of the file, but the
                            // decode reservation has already released by now, so this is
                            // its own tracked buffer, not a double-count.
                            let mut surviving = TrackedBatchBuffer::gated(
                                &pool,
                                "cow-keep-buffer",
                                self.config.query.write_buffer_tracking,
                            );
                            for batch in &batches {
                                let filtered = self
                                    .filter_batch_negate(
                                        ctx,
                                        session,
                                        batch,
                                        where_sql,
                                        joins_sql,
                                        table_ident,
                                        predicates,
                                    )
                                    .await?;
                                deleted_this_attempt += batch.num_rows() - filtered.num_rows();
                                if filtered.num_rows() > 0 {
                                    surviving.push(filtered)?;
                                }
                            }
                            if !surviving.is_empty() {
                                let new_files = write_data_files_with_metrics(
                                    &fresh_table,
                                    surviving.into_inner(),
                                    "delete",
                                    self.metrics.as_ref(),
                                    self.compression(session),
                                    tracker.clone(),
                                )
                                .await?;
                                new_data_files.extend(new_files);
                            }
                        }

                        info!(
                            table = %table_ident,
                            deleted_rows = deleted_this_attempt,
                            rewrite_files = to_rewrite.len(),
                            new_files = new_data_files.len(),
                            "DELETE: committing CoW rewrite"
                        );

                        let files_to_remove = self
                            .extend_with_superseded_deletes(&fresh_table, to_rewrite)
                            .await?;
                        Ok(Some(RewriteAttempt {
                            add: new_data_files,
                            remove: files_to_remove,
                            cleanup: Some(cleanup_guard),
                            value: deleted_this_attempt,
                        }))
                    }
                },
            )
            .await?;

        let Some(total_deleted) = total_deleted else {
            self.commit_empty_snapshot(session, &catalog, &table_ident)
                .await?;
            return affected_rows_batch(0);
        };
        // Row delta: carry the previous snapshot's Puffin NDV statistics as an
        // upper bound so the table does not lose them on its first DML (512).
        self.carry_puffin_statistics(
            catalog.as_catalog().as_ref(),
            &table_ident,
            crate::puffin_carry::CarryOp::RowDelta,
            None,
        )
        .await;
        self.after_commit(session, catalog.as_ref(), &table_ident)
            .await;
        info!(table = %table_ident, deleted_rows = total_deleted, "DELETE committed successfully");
        affected_rows_batch(total_deleted as u64)
    }

    /// Handle DELETE FROM using Merge-on-Read (position deletes).
    ///
    /// Instead of rewriting data files (CoW), this method writes position delete files
    /// that mark specific row positions for deletion. This is more efficient for small
    /// deletes on large tables — the cost is O(deleted rows) vs O(total rows) for CoW —
    /// but increases read amplification until the table is compacted.
    ///
    /// The position delete files are committed via `FastAppendAction`, which auto-routes
    /// `DataFile`s with `content_type = PositionDeletes` into the delete manifest.
    ///
    /// Without a WHERE clause this falls back to the CoW truncate path (same as
    /// `handle_delete`), since there is no efficiency benefit to writing delete files
    /// for every row.
    #[instrument(skip(self, session, stmt, catalog, ctx, policy_summary_out), fields(username = %session.user.username))]
    pub async fn handle_delete_mor(
        &self,
        session: &Session,
        stmt: &Statement,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let table_ident = resolve_delete_target_ident(stmt, session)?;
        catalog.admit_txn_write(&table_ident).await?;
        let delete = match stmt {
            Statement::Delete(d) => d,
            other => {
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Expected DELETE statement, got: {other}"
                )))
            }
        };

        let table = catalog.load_table(&table_ident).await?;
        // A caller who may not write is refused here, before any file (#880).
        catalog.check_dml_write_access(&table_ident, &table).await?;

        let old_data_files = self.collect_data_files(&table).await?;

        if old_data_files.is_empty() {
            info!(table = %table_ident, "MoR DELETE: table has no data files, nothing to delete");
            self.commit_empty_snapshot(session, &catalog, &table_ident)
                .await?;
            return affected_rows_batch(0);
        }

        let where_clause = &delete.selection;
        let target_schema = build_arrow_schema_for_table(&table)?;
        let predicates = self
            .compute_write_predicates(
                session,
                catalog_qualifier(delete_target_object_name(stmt)?),
                &table_ident,
                target_schema,
                policy_summary_out,
            )
            .await?;

        // No WHERE clause and no policy row filter: keep the fast truncate
        // path. With a row filter we cannot wipe every file because rows
        // outside the user's view must survive; the position-delete loop
        // below handles that case by emitting deletes only where the row
        // filter admits a row.
        if where_clause.is_none() && predicates.row_filter_sql.is_none() {
            info!(
                table = %table_ident,
                file_count = old_data_files.len(),
                "MoR DELETE: no WHERE clause, truncating table via CoW"
            );
            // Through the shared retryable truncate (506): this commit used to
            // be single-shot, so the same statement survived a concurrent
            // writer on a copy-on-write table and failed on a merge-on-read one.
            let truncated_rows = self
                .truncate_via_rewrite(session, &catalog, &table_ident, "MoR DELETE")
                .await?;
            return affected_rows_batch(truncated_rows as u64);
        }

        let raw_where = where_clause
            .as_ref()
            .map(|w| format!("{w}"))
            .unwrap_or_else(|| "TRUE".to_string());
        // Lift any `IN (subquery)` expressions; see `handle_delete` for details.
        // The guard must outlive the per-batch loop below.
        let (where_sql, joins_sql, _in_subq_guard) =
            self.lift_in_subqueries(session, &raw_where, ctx).await?;
        info!(
            table = %table_ident,
            file_count = old_data_files.len(),
            where_clause = %where_sql,
            policy_row_filter = predicates.row_filter_sql.is_some(),
            policy_masks = predicates.column_mask_sqls.len(),
            "MoR DELETE: collecting row positions to delete"
        );

        // Scan each data file and collect (file_path, row_position) pairs for matching rows.
        //
        // This read is deliberately RAW (`read_parquet_via_table`, no delete
        // application): position deletes address physical row offsets in the
        // file, so applying existing delete files here would shift positions
        // and delete the wrong rows. Re-marking an already-deleted position
        // is harmless.
        //
        // It is NOT harmless for the reported count (514): a row a previous
        // DELETE already hid is marked again, so re-running the same statement
        // reported the same non-zero count instead of 0 and defeated the
        // simplest reconciliation check. The count therefore comes from a
        // second, delete-aware read of the same file — only rows still visible
        // can be newly deleted. That read only happens for files that both
        // carry delete files and had a raw match, so an ordinary MoR DELETE on
        // a table with no deletes still reads each file once.
        let read_plan = self.plan_delete_aware_read(&table).await?;
        let mut deleted_count: usize = 0;

        // Architecture review 504: positions are flushed into the delete
        // writer one data file at a time instead of being collected for the
        // whole statement. The Iceberg spec wants rows inside a delete file
        // sorted by (file_path, pos), so files are visited in path order and
        // the writer sorts positions within each file; the accumulator then
        // holds at most one file's positions (8 bytes each, one shared
        // `Arc<str>` for the path) and those bytes are pool-visible through
        // `mor-delete-position-buffer`.
        let mut sorted_files: Vec<&iceberg::spec::DataFile> = old_data_files.iter().collect();
        sorted_files.sort_by(|a, b| a.file_path().cmp(b.file_path()));
        let pool = ctx.runtime_env().memory_pool.clone();
        let mut position_res = self
            .config
            .query
            .write_buffer_tracking
            .then(|| WriteReservation::new(&pool, "mor-delete-position-buffer"));
        let mut delete_writer =
            PositionDeleteWriter::open(&table, self.compression(session)).await?;
        let mut marked_positions: usize = 0;
        // V3: position-delete files are forbidden; each touched data file gets
        // one deletion vector holding ALL its deleted positions, and the files
        // it supersedes are retired in the same commit.
        let v3 = table.metadata().format_version() >= iceberg::spec::FormatVersion::V3;
        let base_snapshot_id = table.metadata().current_snapshot_id();
        let mut new_vectors: Vec<iceberg::spec::DataFile> = Vec::new();
        let mut retired_deletes: Vec<iceberg::spec::DataFile> = Vec::new();
        // V2: data files the position deletes point at, checked at commit.
        let mut referenced_paths: Vec<String> = Vec::new();

        for data_file in sorted_files {
            let file_path: Arc<str> = Arc::from(data_file.file_path());
            let batches = self
                .read_parquet_via_table(&table, &file_path, ctx, true)
                .await?;

            if batches.is_empty() {
                continue;
            }

            // Row positions are 0-based and contiguous across all batches in the file.
            let mut positions: Vec<i64> = Vec::new();
            let mut row_offset: i64 = 0;
            for batch in &batches {
                let match_mask = self
                    .filter_batch_match(
                        ctx,
                        session,
                        batch,
                        &where_sql,
                        &joins_sql,
                        &table_ident,
                        &predicates,
                    )
                    .await?;

                let batch_matches = match_mask.true_count();
                if batch_matches > 0 {
                    if let Some(r) = position_res.as_mut() {
                        r.try_grow(batch_matches * std::mem::size_of::<i64>())?;
                    }
                    positions.reserve(batch_matches);
                    for row_idx in 0..batch.num_rows() {
                        if match_mask.value(row_idx) {
                            positions.push(row_offset + row_idx as i64);
                        }
                    }
                }
                row_offset += batch.num_rows() as i64;
            }
            let raw_matches = positions.len();

            let file_has_deletes = read_plan
                .tasks_by_path
                .get(file_path.as_ref())
                .is_some_and(|tasks| tasks.iter().any(|t| !t.deletes().is_empty()));
            let live_matches = if raw_matches > 0 && file_has_deletes {
                let mut live = 0usize;
                for batch in self
                    .read_data_file_applying_deletes(&read_plan, &file_path, ctx, true)
                    .await?
                {
                    let mask = self
                        .filter_batch_match(
                            ctx,
                            session,
                            &batch,
                            &where_sql,
                            &joins_sql,
                            &table_ident,
                            &predicates,
                        )
                        .await?;
                    live += mask.true_count();
                }
                Some(live)
            } else {
                None
            };
            let newly_deleted = newly_deleted_row_count(raw_matches, live_matches);
            deleted_count += newly_deleted;

            // Only files that still have a visible matching row are marked:
            // re-marking positions a live delete file already hides would
            // upload bytes for a statement that may end up a no-op below.
            if newly_deleted > 0 {
                marked_positions += raw_matches;
                if v3 {
                    let task = read_plan
                        .tasks_by_path
                        .get(file_path.as_ref())
                        .and_then(|tasks| tasks.first());
                    let (vector, retired) = merge_into_deletion_vector(
                        &table,
                        data_file,
                        task,
                        std::mem::take(&mut positions),
                    )
                    .await?;
                    new_vectors.extend(vector);
                    retired_deletes.extend(retired);
                } else {
                    referenced_paths.push(file_path.to_string());
                    delete_writer
                        .write_file(Arc::clone(&file_path), std::mem::take(&mut positions))
                        .await?;
                }
            }
            if let Some(r) = position_res.as_mut() {
                r.shrink(raw_matches * std::mem::size_of::<i64>());
            }
        }

        // Zero live matches means either nothing matched at all or every match
        // is already hidden by a live delete file. Both are no-ops: writing a
        // delete file that re-marks already-deleted positions would burn a
        // snapshot without changing a single visible row.
        if deleted_count == 0 {
            info!(
                table = %table_ident,
                "MoR DELETE: no live matching rows, nothing to commit"
            );
            self.commit_empty_snapshot(session, &catalog, &table_ident)
                .await?;
            return affected_rows_batch(0);
        }

        info!(
            table = %table_ident,
            delete_count = deleted_count,
            marked_positions,
            "MoR DELETE: closing position delete files"
        );

        let delete_files = delete_writer.close().await?;

        // Commit. V2: a RowDelta adding the position delete files. V3: a RowDelta
        // that adds the new deletion vectors and retires what they supersede,
        // pinned to the snapshot the vectors were merged against. A concurrent
        // writer would otherwise leave two vectors on one data file, which the
        // spec forbids, so a moved table fails the commit instead.
        // V2 tolerates a moved table (a concurrent append is harmless) but
        // checks it by hand: a position delete names its data file by path,
        // and if a concurrent commit (compaction, CoW rewrite) retired that
        // file the delete would match nothing and the rows would survive a
        // DELETE that reported success. The V2 RowDelta is pinned to the
        // snapshot that check ran against, so a commit landing after the
        // check forces a retry that checks again.
        let files_for_retry = delete_files.clone();
        let vectors_for_retry = new_vectors.clone();
        let retired_for_retry = retired_deletes.clone();
        let referenced_for_retry = Arc::new(referenced_paths);
        let catalog_for_commit = catalog.clone();
        let target_branch =
            crate::commit::txn_target_branch(catalog.as_catalog().as_ref(), &table_ident).await?;
        let props = snapshot_props::current();
        commit_with_retry(
            catalog.as_catalog().as_ref(),
            &table_ident,
            "mor-delete",
            move |fresh_table| {
                let files = files_for_retry.clone();
                let vectors = vectors_for_retry.clone();
                let retired = retired_for_retry.clone();
                let referenced = Arc::clone(&referenced_for_retry);
                let cat = catalog_for_commit.clone();
                let target_branch = target_branch.clone();
                let props = props.clone();
                async move {
                    if !v3 && fresh_table.metadata().current_snapshot_id() != base_snapshot_id {
                        let live: std::collections::HashSet<String> =
                            crate::writer::collect_live_data_files(&fresh_table)
                                .await
                                .map_err(|e| {
                                    iceberg::Error::new(
                                        iceberg::ErrorKind::Unexpected,
                                        e.to_string(),
                                    )
                                })?
                                .iter()
                                .map(|f| f.file_path().to_string())
                                .collect();
                        if let Some(gone) = referenced.iter().find(|p| !live.contains(p.as_str())) {
                            return Err(iceberg::Error::new(
                                iceberg::ErrorKind::DataInvalid,
                                format!(
                                    "data file {gone} was replaced by a concurrent commit; \
                                     re-run the DELETE"
                                ),
                            ));
                        }
                    }
                    let tx = Transaction::new(&fresh_table);
                    let tx = if v3 {
                        let mut action = tx
                            .row_delta()
                            .add_delete_files(vectors)
                            .remove_delete_files(retired);
                        action = snapshot_props::stamp_row_delta(action, &props);
                        if let Some(base) = base_snapshot_id {
                            action = action.validate_from_snapshot(base);
                        }
                        if let Some(branch) = target_branch {
                            action = action.set_target_branch(branch);
                        }
                        action.apply(tx)?
                    } else {
                        // Pinned to the snapshot the live-file check above
                        // ran against. `Transaction::commit` reloads the
                        // table and silently re-applies an unpinned action
                        // on whatever is current, so a fast_append would
                        // land on a snapshot nobody checked. The pin turns
                        // that into a retryable "RowDelta conflict", and the
                        // next attempt re-runs the check on the new snapshot.
                        let mut action = tx.row_delta().add_delete_files(files);
                        action = snapshot_props::stamp_row_delta(action, &props);
                        if let Some(snap) = fresh_table.metadata().current_snapshot_id() {
                            action = action.validate_from_snapshot(snap);
                        }
                        if let Some(branch) = target_branch {
                            action = action.set_target_branch(branch);
                        }
                        action.apply(tx)?
                    };
                    self.before_commit_seam().await;
                    tx.commit(cat.as_catalog().as_ref()).await
                }
            },
        )
        .await
        .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to commit MoR DELETE: {e}")))?;

        // Row delta: carry the previous snapshot's Puffin NDV statistics as an
        // upper bound so the table does not lose them on its first DML (512).
        self.carry_puffin_statistics(
            catalog.as_catalog().as_ref(),
            &table_ident,
            crate::puffin_carry::CarryOp::RowDelta,
            None,
        )
        .await;
        self.after_commit(session, catalog.as_ref(), &table_ident)
            .await;

        info!(table = %table_ident, deleted_rows = deleted_count, "MoR DELETE committed successfully");
        affected_rows_batch(deleted_count as u64)
    }

    /// Handle DELETE FROM using Merge-on-Read with equality deletes.
    ///
    /// Phase E, tasks 6.7 and 6.8. Commits an equality-delete file that names
    /// the table's declared identifier fields (primary key). Downstream readers
    /// exclude any row where those fields match one of the emitted values.
    ///
    /// Advantages over position deletes:
    ///
    /// - Snapshot-stable: rows added later that match the equality keys are
    ///   also excluded without writing new deletes.
    /// - Compact: one delete file per batch of keys, regardless of how many
    ///   data files those keys span.
    ///
    /// The file is committed via `RowDeltaAction` so the operation classifies
    /// as `Overwrite` with `added-delete-files=1` in the snapshot summary,
    /// matching Java Iceberg and Spark semantics.
    #[instrument(skip(self, session, stmt, catalog, ctx, policy_summary_out), fields(username = %session.user.username))]
    pub async fn handle_delete_equality(
        &self,
        session: &Session,
        stmt: &Statement,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let table_ident = resolve_delete_target_ident(stmt, session)?;
        catalog.admit_txn_write(&table_ident).await?;
        let delete = match stmt {
            Statement::Delete(d) => d,
            other => {
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Expected DELETE statement, got: {other}"
                )))
            }
        };
        let table = catalog.load_table(&table_ident).await?;
        // A caller who may not write is refused here, before any file (#880).
        catalog.check_dml_write_access(&table_ident, &table).await?;

        // Equality deletes require declared identifier-field-ids (primary key).
        let identifier_field_ids: Vec<i32> = table
            .metadata()
            .current_schema()
            .identifier_field_ids()
            .collect();
        if identifier_field_ids.is_empty() {
            return Err(SqeError::with_code(SqeErrorCode::NotSupported, format!(
                "table {table_ident} has no identifier-field-ids; equality-delete path requires a primary key"
            )));
        }

        let old_data_files = self.collect_data_files(&table).await?;
        if old_data_files.is_empty() {
            info!(table = %table_ident, "equality DELETE: table has no data files");
            self.commit_empty_snapshot(session, &catalog, &table_ident)
                .await?;
            return affected_rows_batch(0);
        }

        let where_clause = &delete.selection;
        let target_schema = build_arrow_schema_for_table(&table)?;
        let predicates = self
            .compute_write_predicates(
                session,
                catalog_qualifier(delete_target_object_name(stmt)?),
                &table_ident,
                target_schema,
                policy_summary_out,
            )
            .await?;

        // DELETE without WHERE and without a policy row filter: fall back
        // to CoW truncate. Emitting an empty equality-delete file serves
        // no purpose. With a policy row filter we scan instead so rows
        // outside the user's view survive.
        if where_clause.is_none() && predicates.row_filter_sql.is_none() {
            info!(
                table = %table_ident,
                file_count = old_data_files.len(),
                "equality DELETE: no WHERE clause, falling back to CoW truncate"
            );
            // Shared retryable truncate (506); see `handle_delete_mor`.
            let truncated_rows = self
                .truncate_via_rewrite(session, &catalog, &table_ident, "equality DELETE")
                .await?;
            return affected_rows_batch(truncated_rows as u64);
        }

        let raw_where = where_clause
            .as_ref()
            .map(|w| format!("{w}"))
            .unwrap_or_else(|| "TRUE".to_string());
        let (where_sql, joins_sql, _in_subq_guard) =
            self.lift_in_subqueries(session, &raw_where, ctx).await?;
        info!(
            table = %table_ident,
            file_count = old_data_files.len(),
            where_clause = %where_sql,
            equality_ids = ?identifier_field_ids,
            policy_row_filter = predicates.row_filter_sql.is_some(),
            policy_masks = predicates.column_mask_sqls.len(),
            "equality DELETE: scanning for matching rows"
        );

        // Scan every data file and collect rows where WHERE matches. Equality
        // deletes need only the identifier columns, so each matched batch is
        // projected to the key columns before it is buffered, and the buffer
        // is pool-tracked (architecture review 504). Deletes are applied
        // during the read (#371) so already-deleted rows neither inflate the
        // affected-row count nor emit redundant delete keys.
        let pool = ctx.runtime_env().memory_pool.clone();
        let mut key_batches = TrackedBatchBuffer::gated(
            &pool,
            "mor-delete-key-buffer",
            self.config.query.write_buffer_tracking,
        );
        let iceberg_schema = table.metadata().current_schema().clone();
        let mut total_matched: usize = 0;
        let read_plan = self.plan_delete_aware_read(&table).await?;

        for data_file in &old_data_files {
            let file_path = data_file.file_path().to_string();
            let batches = self
                .read_data_file_applying_deletes(&read_plan, &file_path, ctx, true)
                .await?;
            if batches.is_empty() {
                continue;
            }
            for batch in batches {
                let match_mask = self
                    .filter_batch_match(
                        ctx,
                        session,
                        &batch,
                        &where_sql,
                        &joins_sql,
                        &table_ident,
                        &predicates,
                    )
                    .await?;
                let filtered = filter_record_batch(&batch, &match_mask).map_err(|e| {
                    SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("failed to filter match rows: {e}"))
                })?;
                if filtered.num_rows() == 0 {
                    continue;
                }
                total_matched += filtered.num_rows();
                let keys = project_to_identifier_columns(
                    &filtered,
                    &iceberg_schema,
                    &identifier_field_ids,
                )?;
                key_batches.push(keys)?;
            }
        }

        if total_matched == 0 {
            info!(table = %table_ident, "equality DELETE: no matching rows, nothing to commit");
            self.commit_empty_snapshot(session, &catalog, &table_ident)
                .await?;
            return affected_rows_batch(0);
        }

        // `key_batches` stays alive (and reserved) across the write.
        let delete_files = write_equality_delete_key_files(
            &table,
            key_batches.as_slice().to_vec(),
            identifier_field_ids,
            self.compression(session),
        )
        .await?;

        // Commit via RowDeltaAction: this emits Operation::Overwrite with
        // added-delete-files > 0 and no removed/added data files. The
        // SnapshotProducer's added-delete-files summary key mirrors Spark.
        let files_for_retry = delete_files.clone();
        let catalog_for_commit = catalog.clone();
        let target_branch =
            crate::commit::txn_target_branch(catalog.as_catalog().as_ref(), &table_ident).await?;
        let props = snapshot_props::current();
        commit_with_retry(
            catalog.as_catalog().as_ref(),
            &table_ident,
            "equality-delete",
            move |fresh_table| {
                let files = files_for_retry.clone();
                let cat = catalog_for_commit.clone();
                let target_branch = target_branch.clone();
                let props = props.clone();
                async move {
                    let snapshot_id = fresh_table.metadata().current_snapshot_id();
                    let tx = Transaction::new(&fresh_table);
                    let mut action = tx.row_delta().add_delete_files(files);
                    action = snapshot_props::stamp_row_delta(action, &props);
                    if let Some(snap) = snapshot_id {
                        action = action.validate_from_snapshot(snap);
                    }
                    if let Some(branch) = target_branch {
                        action = action.set_target_branch(branch);
                    }
                    let tx = action.apply(tx)?;
                    tx.commit(cat.as_catalog().as_ref()).await
                }
            },
        )
        .await
        .map_err(|e| {
            let msg = e.to_string().to_lowercase();
            if msg.contains("stale snapshot") || msg.contains("rowdelta conflict") {
                SqeError::Catalog(format!("commit conflict: {e}"))
            } else {
                SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to commit equality DELETE: {e}"))
            }
        })?;

        // Row delta: carry the previous snapshot's Puffin NDV statistics as an
        // upper bound so the table does not lose them on its first DML (512).
        self.carry_puffin_statistics(
            catalog.as_catalog().as_ref(),
            &table_ident,
            crate::puffin_carry::CarryOp::RowDelta,
            None,
        )
        .await;
        self.after_commit(session, catalog.as_ref(), &table_ident)
            .await;

        info!(
            table = %table_ident,
            deleted_rows = total_matched,
            "equality DELETE committed successfully"
        );
        affected_rows_batch(total_matched as u64)
    }

    /// Dispatch a DELETE statement to CoW, MoR position deletes, or MoR
    /// equality deletes based on the target table's `write.delete.mode`
    /// property (Phase E, task 6.8).
    ///
    /// Semantics:
    ///
    /// - `copy-on-write` (default): rewrite data files. Backward compatible.
    /// - `merge-on-read`: pick equality deletes when the table declares a
    ///   primary key (identifier-field-ids), otherwise fall back to position
    ///   deletes.
    pub async fn handle_delete_dispatch(
        &self,
        session: &Session,
        stmt: &Statement,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        plan_out: &mut Option<sqe_lineage::PlanOrHint>,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        // Resolve the target catalog from the table reference, mirroring INSERT,
        // so a DELETE against a discovered/non-default catalog loads and commits
        // against the right warehouse instead of the session-default one (#334).
        // On name-extraction failure keep the passed catalog; the slow path
        // surfaces the original error in context.
        let catalog = match delete_target_object_name(stmt) {
            Ok(name) => {
                let target = resolve_target_catalog(catalog_qualifier(name), session);
                self.resolve_session_catalog(session, target.as_deref())
                    .await?
            }
            Err(_) => catalog,
        };
        self.dispatch_delete_on(session, stmt, catalog, ctx, plan_out, policy_summary_out)
            .await
    }

    /// [`Self::handle_delete_dispatch`] against a catalog the caller already
    /// resolved. The embedded CLI holds its catalogs itself and has no
    /// coordinator session layer to resolve them through.
    pub async fn dispatch_delete_on(
        &self,
        session: &Session,
        stmt: &Statement,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        plan_out: &mut Option<sqe_lineage::PlanOrHint>,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        // Peek at the target table to read its properties. Any parse or
        // load error falls through to the default CoW path, which surfaces
        // the error at that point.
        let Ok(table_factor_name) = delete_target_object_name(stmt) else {
            return self
                .handle_delete(session, stmt, catalog, ctx, policy_summary_out)
                .await;
        };
        let Some(table_ident) = try_resolve_delete_target_ident(stmt, session) else {
            return self
                .handle_delete(session, stmt, catalog, ctx, policy_summary_out)
                .await;
        };
        let Ok(table) = catalog.load_table(&table_ident).await else {
            return self
                .handle_delete(session, stmt, catalog, ctx, policy_summary_out)
                .await;
        };

        // Capture lineage: a DELETE rewrites the target in place, so the
        // OL plan is `target -> target` with identity column lineage. We
        // synthesise this by planning `SELECT * FROM target` and wrapping
        // it in a synthetic INSERT against the same target. Errors are
        // swallowed because lineage capture is best-effort.
        self.capture_self_lineage(session, ctx, &table_ident, table_factor_name, plan_out)
            .await;

        let mode = resolve_delete_mode(table.metadata().properties())?;

        match mode {
            WriteMode::MergeOnRead => {
                // Prefer equality deletes when the table declares a PK.
                let has_ids = table
                    .metadata()
                    .current_schema()
                    .identifier_field_ids()
                    .next()
                    .is_some();
                if has_ids {
                    info!(
                        table = %table_ident,
                        "DELETE dispatch: MoR + equality deletes"
                    );
                    self.handle_delete_equality(session, stmt, catalog, ctx, policy_summary_out)
                        .await
                } else {
                    info!(
                        table = %table_ident,
                        "DELETE dispatch: MoR + position deletes (no PK declared)"
                    );
                    self.handle_delete_mor(session, stmt, catalog, ctx, policy_summary_out)
                        .await
                }
            }
            WriteMode::CopyOnWrite => {
                info!(table = %table_ident, "DELETE dispatch: CoW");
                self.handle_delete(session, stmt, catalog, ctx, policy_summary_out)
                    .await
            }
        }
    }

    /// Handle UPDATE ns.table SET col = expr [WHERE ...]
    ///
    /// Uses Copy-on-Write: reads all data files, applies SET assignments to
    /// rows matching WHERE, writes new files, atomically swaps.
    #[instrument(skip(self, session, stmt, catalog, ctx, policy_summary_out), fields(username = %session.user.username))]
    pub async fn handle_update(
        &self,
        session: &Session,
        stmt: &Statement,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let table_ident = resolve_update_target_ident(stmt, session)?;
        catalog.admit_txn_write(&table_ident).await?;
        let (assignments, selection) = match stmt {
            Statement::Update(update) => (&update.assignments, &update.selection),
            other => {
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Expected UPDATE statement, got: {other}"
                )))
            }
        };

        let table = catalog.load_table(&table_ident).await?;
        // A caller who may not write is refused here, before any file (#880).
        catalog.check_dml_write_access(&table_ident, &table).await?;
        check_update_set_columns(&table, assignments)?;

        // Snapshot-independent setup runs once. Schema, policy predicates, and
        // lifted IN-subqueries do not depend on the data snapshot, so they are
        // computed before the retry loop. Subquery values are evaluated against
        // the initial snapshot, consistent with UPDATE's snapshot isolation.
        let target_schema = build_arrow_schema_for_table(&table)?;
        let predicates = self
            .compute_write_predicates(
                session,
                catalog_qualifier(update_target_object_name(stmt)?),
                &table_ident,
                target_schema,
                policy_summary_out,
            )
            .await?;
        // Build the SET clause as SQL CASE expressions for a SELECT rewrite:
        // UPDATE t SET c1=e1 WHERE cond  ->  SELECT CASE WHEN cond THEN e1 ELSE c1 END, ...
        let raw_where = selection
            .as_ref()
            .map(|w| format!("{w}"))
            .unwrap_or_else(|| "TRUE".to_string());
        // Lift any `IN (subquery)` expressions; see `handle_delete` for details.
        // The guard must outlive every rewrite below.
        let (where_sql, joins_sql, _in_subq_guard) =
            self.lift_in_subqueries(session, &raw_where, ctx).await?;

        // Partition-pruned CoW under optimistic-concurrency retry. Each attempt
        // re-reads the current snapshot, rewrites only the data files whose
        // partition could match the WHERE (the rest stay untouched, #263), and
        // commits. On a commit conflict the whole rewrite re-runs against the
        // reloaded snapshot -- re-committing snapshot-specific rewritten files
        // would drop a concurrent writer's changes (#47, write-path race).
        let borrowed = (
            &where_sql[..],
            &joins_sql[..],
            &predicates,
            &table_ident,
            assignments,
        );
        let total_updated = self
            .commit_rewrite_with_retry(
                catalog.as_catalog().as_ref(),
                &table_ident,
                "update-cow",
                "UPDATE",
                move |fresh_table| {
                    // Copy references only; see `handle_delete` for why.
                    let (where_sql, joins_sql, predicates, table_ident, assignments) = borrowed;
                    async move {
                        let old_data_files = self.collect_data_files(&fresh_table).await?;
                        if old_data_files.is_empty() {
                            info!(table = %table_ident, "UPDATE: table has no data files");
                            return Ok(None);
                        }
                        let (to_rewrite, pruned_files) = partition_prune_cow_files(
                            old_data_files,
                            &fresh_table,
                            selection.as_ref(),
                        );
                        if to_rewrite.is_empty() {
                            info!(table = %table_ident, "UPDATE: no partitions match the WHERE clause; nothing to rewrite");
                            return Ok(None);
                        }
                        if pruned_files > 0 {
                            info!(table = %table_ident, pruned_files, rewrite_files = to_rewrite.len(), "UPDATE: partition-pruned CoW rewrite");
                        }
                        info!(
                            table = %table_ident,
                            file_count = to_rewrite.len(),
                            spec_ids = ?distinct_spec_ids(&to_rewrite),
                            assignments = assignments.len(),
                            where_clause = %where_sql,
                            policy_row_filter = predicates.row_filter_sql.is_some(),
                            policy_masks = predicates.column_mask_sqls.len(),
                            "UPDATE: CoW rewrite"
                        );

                        let mut new_data_files = Vec::new();
                        let mut updated_this_attempt = 0usize;
                        let tracker = new_upload_tracker();
                        let cleanup_guard = WriteCleanupGuard::new(
                            fresh_table.file_io().clone(),
                            tracker.clone(),
                            "update-cow",
                        )
                        .with_metrics(self.metrics.clone());
                        let pool = ctx.runtime_env().memory_pool.clone();
                        let read_plan = self.plan_delete_aware_read(&fresh_table).await?;

                        for data_file in &to_rewrite {
                            let file_path = data_file.file_path();
                            let batches = self
                                .read_data_file_applying_deletes(&read_plan, file_path, ctx, true)
                                .await?;
                            if batches.is_empty() {
                                continue;
                            }
                            // Pool-track the per-file rewritten accumulation (Layer A,
                            // cow-keep-buffer). The decode reservation has released by now,
                            // so this is its own tracked buffer.
                            let mut rewritten = TrackedBatchBuffer::gated(
                                &pool,
                                "cow-keep-buffer",
                                self.config.query.write_buffer_tracking,
                            );
                            for batch in &batches {
                                // 509: the affected-row count is the true count of
                                // the same match mask the MoR path computes, not a
                                // second planned-and-executed COUNT(*) per batch.
                                let mask = self
                                    .filter_batch_match(
                                        ctx,
                                        session,
                                        batch,
                                        where_sql,
                                        joins_sql,
                                        table_ident,
                                        predicates,
                                    )
                                    .await?;
                                let matched = mask.true_count();
                                if matched == 0 {
                                    // Nothing to rewrite in this batch: pass it
                                    // through untouched (no CASE evaluation).
                                    rewritten.push(batch.clone())?;
                                    continue;
                                }
                                updated_this_attempt += matched;
                                let out = self
                                    .apply_update_masked(
                                        ctx,
                                        session,
                                        batch,
                                        assignments,
                                        &mask,
                                        table_ident,
                                        predicates,
                                    )
                                    .await?;
                                rewritten.push(out)?;
                            }
                            let new_files = write_data_files_with_metrics(
                                &fresh_table,
                                rewritten.into_inner(),
                                "update",
                                self.metrics.as_ref(),
                                self.compression(session),
                                tracker.clone(),
                            )
                            .await?;
                            new_data_files.extend(new_files);
                        }

                        info!(
                            table = %table_ident,
                            updated_rows = updated_this_attempt,
                            rewrite_files = to_rewrite.len(),
                            new_files = new_data_files.len(),
                            "UPDATE: committing CoW rewrite"
                        );

                        let files_to_remove = self
                            .extend_with_superseded_deletes(&fresh_table, to_rewrite)
                            .await?;
                        Ok(Some(RewriteAttempt {
                            add: new_data_files,
                            remove: files_to_remove,
                            cleanup: Some(cleanup_guard),
                            value: updated_this_attempt,
                        }))
                    }
                },
            )
            .await?;

        let Some(total_updated) = total_updated else {
            self.commit_empty_snapshot(session, &catalog, &table_ident)
                .await?;
            return affected_rows_batch(0);
        };
        // Row delta: carry the previous snapshot's Puffin NDV statistics as an
        // upper bound so the table does not lose them on its first DML (512).
        self.carry_puffin_statistics(
            catalog.as_catalog().as_ref(),
            &table_ident,
            crate::puffin_carry::CarryOp::RowDelta,
            None,
        )
        .await;
        self.after_commit(session, catalog.as_ref(), &table_ident)
            .await;
        info!(table = %table_ident, updated_rows = total_updated, "UPDATE committed successfully");
        affected_rows_batch(total_updated as u64)
    }

    /// Dispatch an UPDATE statement to CoW or MoR based on
    /// `write.update.mode` (Phase H, task 9.4).
    ///
    /// - `copy-on-write` (default): rewrite affected data files in place.
    /// - `merge-on-read`: fall through to MoR only when the table declares
    ///   identifier-field-ids (primary key). Without a PK we cannot emit an
    ///   equality delete for the old row, so we fall back to CoW with a log
    ///   entry rather than fail.
    pub async fn handle_update_dispatch(
        &self,
        session: &Session,
        stmt: &Statement,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        plan_out: &mut Option<sqe_lineage::PlanOrHint>,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        // Resolve the target catalog from the table reference, mirroring INSERT,
        // so an UPDATE against a discovered/non-default catalog loads and commits
        // against the right warehouse instead of the session-default one (#334).
        let catalog = match update_target_object_name(stmt) {
            Ok(name) => {
                let target = resolve_target_catalog(catalog_qualifier(name), session);
                self.resolve_session_catalog(session, target.as_deref())
                    .await?
            }
            Err(_) => catalog,
        };
        self.dispatch_update_on(session, stmt, catalog, ctx, plan_out, policy_summary_out)
            .await
    }

    /// [`Self::handle_update_dispatch`] against a catalog the caller already
    /// resolved (the embedded CLI).
    pub async fn dispatch_update_on(
        &self,
        session: &Session,
        stmt: &Statement,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        plan_out: &mut Option<sqe_lineage::PlanOrHint>,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        // Peek at the target table to read its properties.
        let Ok(table_factor_name) = update_target_object_name(stmt) else {
            return self
                .handle_update(session, stmt, catalog, ctx, policy_summary_out)
                .await;
        };
        let Some(table_ident) = try_resolve_update_target_ident(stmt, session) else {
            return self
                .handle_update(session, stmt, catalog, ctx, policy_summary_out)
                .await;
        };
        let Ok(table) = catalog.load_table(&table_ident).await else {
            return self
                .handle_update(session, stmt, catalog, ctx, policy_summary_out)
                .await;
        };

        // Capture lineage: UPDATE rewrites target rows in place. v1 emits
        // identity column lineage; richer per-column SET-expression tracing
        // is deferred. See `capture_self_lineage` for details.
        self.capture_self_lineage(session, ctx, &table_ident, table_factor_name, plan_out)
            .await;

        let mode = resolve_update_mode(table.metadata().properties())?;

        match mode {
            WriteMode::MergeOnRead => {
                let has_ids = table
                    .metadata()
                    .current_schema()
                    .identifier_field_ids()
                    .next()
                    .is_some();
                if has_ids {
                    info!(
                        table = %table_ident,
                        "UPDATE dispatch: MoR + equality deletes"
                    );
                    self.handle_update_equality(session, stmt, catalog, ctx, policy_summary_out)
                        .await
                } else {
                    info!(
                        table = %table_ident,
                        "UPDATE dispatch: MoR requested but no PK; falling back to CoW"
                    );
                    self.handle_update(session, stmt, catalog, ctx, policy_summary_out)
                        .await
                }
            }
            WriteMode::CopyOnWrite => {
                info!(table = %table_ident, "UPDATE dispatch: CoW");
                self.handle_update(session, stmt, catalog, ctx, policy_summary_out)
                    .await
            }
        }
    }

    /// Handle UPDATE in Merge-on-Read mode.
    ///
    /// For each matched row we emit two records:
    ///
    /// 1. A row in a new data file carrying the UPDATE'd values.
    /// 2. A row in an equality-delete file carrying the old primary-key
    ///    values so the pre-update row is hidden at scan time.
    ///
    /// Both are committed atomically via `RowDeltaAction`. Unmatched rows
    /// in existing data files are left alone: no file rewrite. The SF100
    /// `trade_result_update_holding` pattern benefits here because the
    /// working set is the small set of matched rows, not every file in
    /// the partition.
    #[instrument(skip(self, session, stmt, catalog, ctx, policy_summary_out), fields(username = %session.user.username))]
    pub async fn handle_update_equality(
        &self,
        session: &Session,
        stmt: &Statement,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let table_ident = resolve_update_target_ident(stmt, session)?;
        catalog.admit_txn_write(&table_ident).await?;
        let (assignments, selection) = match stmt {
            Statement::Update(update) => (&update.assignments, &update.selection),
            other => {
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Expected UPDATE statement, got: {other}"
                )))
            }
        };
        let table = catalog.load_table(&table_ident).await?;
        // A caller who may not write is refused here, before any file (#880).
        catalog.check_dml_write_access(&table_ident, &table).await?;
        check_update_set_columns(&table, assignments)?;

        // MoR UPDATE requires declared identifier-field-ids (primary key)
        // so we can emit an equality delete for the old row. Without a PK
        // the dispatcher falls back to CoW; reaching this function without
        // a PK is a caller bug.
        let identifier_field_ids: Vec<i32> = table
            .metadata()
            .current_schema()
            .identifier_field_ids()
            .collect();
        if identifier_field_ids.is_empty() {
            return Err(SqeError::with_code(
                SqeErrorCode::NotSupported,
                format!("MoR UPDATE on {table_ident} requires identifier-field-ids (primary key)"),
            ));
        }

        let old_data_files = self.collect_data_files(&table).await?;
        if old_data_files.is_empty() {
            info!(table = %table_ident, "MoR UPDATE: table has no data files");
            self.commit_empty_snapshot(session, &catalog, &table_ident)
                .await?;
            return affected_rows_batch(0);
        }

        let target_schema = build_arrow_schema_for_table(&table)?;
        let predicates = self
            .compute_write_predicates(
                session,
                catalog_qualifier(update_target_object_name(stmt)?),
                &table_ident,
                target_schema,
                policy_summary_out,
            )
            .await?;

        let raw_where = selection
            .as_ref()
            .map(|w| format!("{w}"))
            .unwrap_or_else(|| "TRUE".to_string());
        let (where_sql, joins_sql, _in_subq_guard) =
            self.lift_in_subqueries(session, &raw_where, ctx).await?;

        info!(
            table = %table_ident,
            file_count = old_data_files.len(),
            assignments = assignments.len(),
            where_clause = %where_sql,
            equality_ids = ?identifier_field_ids,
            policy_row_filter = predicates.row_filter_sql.is_some(),
            policy_masks = predicates.column_mask_sqls.len(),
            "MoR UPDATE: scanning for matching rows"
        );

        // For each data file, find the matched rows twice:
        //   - once with the UPDATE applied, projected into a new data file
        //   - once as the raw matched rows, projected into an equality
        //     delete file keyed on identifier-field-ids
        //
        // The CoW `apply_update` helper returns a per-batch full rewrite
        // (matched rows get new values, others pass through). For MoR we
        // only want the matched rows, so we filter after apply_update.
        //
        // Both accumulators are pool-tracked (architecture review 504): the
        // new-row side cannot stream because `apply_update` evaluates one
        // batch at a time, and the key side holds only the projected
        // identifier columns.
        let pool = ctx.runtime_env().memory_pool.clone();
        let mut new_row_batches = TrackedBatchBuffer::gated(
            &pool,
            "mor-update-row-buffer",
            self.config.query.write_buffer_tracking,
        );
        let mut key_batches = TrackedBatchBuffer::gated(
            &pool,
            "mor-update-key-buffer",
            self.config.query.write_buffer_tracking,
        );
        let iceberg_schema = table.metadata().current_schema().clone();
        let mut total_updated: usize = 0;
        // Deletes applied during the read (#371): a row already removed by a
        // delete file must not be matched and re-emitted as an updated row.
        let read_plan = self.plan_delete_aware_read(&table).await?;

        for data_file in &old_data_files {
            let file_path = data_file.file_path().to_string();
            let batches = self
                .read_data_file_applying_deletes(&read_plan, &file_path, ctx, true)
                .await?;
            if batches.is_empty() {
                continue;
            }
            for batch in batches {
                let match_mask = self
                    .filter_batch_match(
                        ctx,
                        session,
                        &batch,
                        &where_sql,
                        &joins_sql,
                        &table_ident,
                        &predicates,
                    )
                    .await?;
                // Skip files with zero matches: no new data rows, no
                // equality deletes. Leaving them alone is the point of MoR.
                let matched_count = match_mask.true_count();
                if matched_count == 0 {
                    continue;
                }
                total_updated += matched_count;

                // Old PKs for the equality delete. Filter the original
                // batch by the match mask; the equality-delete writer
                // projects identifier columns from the Iceberg schema.
                let old_keys = filter_record_batch(&batch, &match_mask).map_err(|e| {
                    SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("failed to filter match rows: {e}"))
                })?;
                if old_keys.num_rows() > 0 {
                    let keys = project_to_identifier_columns(
                        &old_keys,
                        &iceberg_schema,
                        &identifier_field_ids,
                    )?;
                    key_batches.push(keys)?;
                }

                // New values for the data file. `apply_update` produces a
                // full-batch rewrite with CASE WHEN where THEN new ELSE
                // old END, then we filter to only the matched rows so we
                // do not re-write the unchanged ones.
                let full_rewrite = self
                    .apply_update_masked(
                        ctx,
                        session,
                        &batch,
                        assignments,
                        &match_mask,
                        &table_ident,
                        &predicates,
                    )
                    .await?;
                let new_rows = filter_record_batch(&full_rewrite, &match_mask).map_err(|e| {
                    SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("failed to filter updated rows: {e}"))
                })?;
                if new_rows.num_rows() > 0 {
                    new_row_batches.push(new_rows)?;
                }
            }
        }

        if total_updated == 0 {
            info!(table = %table_ident, "MoR UPDATE: no matching rows, nothing to commit");
            self.commit_empty_snapshot(session, &catalog, &table_ident)
                .await?;
            return affected_rows_batch(0);
        }

        // Write the data file with the new values and the equality delete
        // file with the old keys. Both go into one RowDelta commit. The
        // tracked buffers stay alive (reserved) across both writes.
        let tracker = new_upload_tracker();
        let cleanup_guard =
            WriteCleanupGuard::new(table.file_io().clone(), tracker.clone(), "update-mor");
        let new_data_files = write_data_files_with_metrics(
            &table,
            new_row_batches.as_slice().to_vec(),
            "update-mor",
            self.metrics.as_ref(),
            self.compression(session),
            tracker,
        )
        .await?;

        let delete_files = write_equality_delete_key_files(
            &table,
            key_batches.as_slice().to_vec(),
            identifier_field_ids,
            self.compression(session),
        )
        .await?;

        info!(
            table = %table_ident,
            updated_rows = total_updated,
            new_data_files = new_data_files.len(),
            equality_delete_files = delete_files.len(),
            "MoR UPDATE: committing row delta"
        );

        let data_files_for_retry = new_data_files.clone();
        let delete_files_for_retry = delete_files.clone();
        let catalog_for_commit = catalog.clone();
        let target_branch =
            crate::commit::txn_target_branch(catalog.as_catalog().as_ref(), &table_ident).await?;
        let props = snapshot_props::current();
        commit_with_retry(
            catalog.as_catalog().as_ref(),
            &table_ident,
            "mor-update",
            move |fresh_table| {
                let dfs = data_files_for_retry.clone();
                let dels = delete_files_for_retry.clone();
                let cat = catalog_for_commit.clone();
                let target_branch = target_branch.clone();
                let props = props.clone();
                async move {
                    let snapshot_id = fresh_table.metadata().current_snapshot_id();
                    let tx = Transaction::new(&fresh_table);
                    let mut action = tx.row_delta().add_data_files(dfs).add_delete_files(dels);
                    action = snapshot_props::stamp_row_delta(action, &props);
                    if let Some(snap) = snapshot_id {
                        action = action.validate_from_snapshot(snap);
                    }
                    if let Some(branch) = target_branch {
                        action = action.set_target_branch(branch);
                    }
                    let tx = action.apply(tx)?;
                    tx.commit(cat.as_catalog().as_ref()).await
                }
            },
        )
        .await
        .inspect_err(|e| cleanup_guard.keep_if_outcome_unknown(e))
        .map_err(|e| {
            let msg = e.to_string().to_lowercase();
            if msg.contains("stale snapshot") || msg.contains("rowdelta conflict") {
                SqeError::Catalog(format!("commit conflict: {e}"))
            } else {
                SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to commit MoR UPDATE: {e}"))
            }
        })?;
        cleanup_guard.mark_committed();
        // Row delta: carry the previous snapshot's Puffin NDV statistics as an
        // upper bound so the table does not lose them on its first DML (512).
        self.carry_puffin_statistics(
            catalog.as_catalog().as_ref(),
            &table_ident,
            crate::puffin_carry::CarryOp::RowDelta,
            None,
        )
        .await;
        self.after_commit(session, catalog.as_ref(), &table_ident)
            .await;

        info!(
            table = %table_ident,
            updated_rows = total_updated,
            "MoR UPDATE committed successfully"
        );
        affected_rows_batch(total_updated as u64)
    }

    /// Handle MERGE INTO target USING source ON condition WHEN ...
    ///
    /// Uses Copy-on-Write: reads all target data files, performs a FULL OUTER
    /// JOIN with the provided source batches to classify rows as matched /
    /// not-matched / target-only, applies the appropriate MERGE actions via
    /// CASE WHEN SQL expressions, writes new data files, and atomically swaps
    /// via rewrite_files().
    ///
    /// The caller is responsible for executing the source query and providing
    /// the result batches. This follows the same pattern as `handle_ctas` and
    /// `handle_insert`.
    ///
    /// `source_schema_hint` is the Arrow schema of the source's logical plan,
    /// supplied by the caller because zero batches carry no schema
    /// (architecture review 501). It is only consulted when the source
    /// returned no rows and the statement carries a `WHEN NOT MATCHED BY
    /// SOURCE` clause, which must still run against the whole target.
    #[allow(clippy::too_many_arguments)]
    #[instrument(skip(self, session, stmt, source_batches, source_schema_hint, catalog, ctx), fields(username = %session.user.username))]
    pub async fn handle_merge(
        &self,
        session: &Session,
        stmt: &Statement,
        source_batches: Vec<RecordBatch>,
        source_schema_hint: Option<arrow_schema::SchemaRef>,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        use sqlparser::ast::TableFactor;

        let (table_factor, source_factor, on_expr, clauses) = match stmt {
            Statement::Merge(merge) => (&merge.table, &merge.source, &merge.on, &merge.clauses),
            other => {
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Expected MERGE statement, got: {other}"
                )));
            }
        };

        // Extract target table name and optional alias
        let (target_table_name, target_alias) = match table_factor {
            TableFactor::Table { name, alias, .. } => {
                let alias_str = alias.as_ref().map(|a| a.name.value.clone());
                (name, alias_str)
            }
            other => {
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Expected table name in MERGE target, got: {other}"
                )));
            }
        };

        let table_ident = resolve_table_ident(target_table_name, session)?;
        catalog.admit_txn_write(&table_ident).await?;

        // Extract source alias (needed for column references in the JOIN)
        let source_alias = match source_factor {
            TableFactor::Table { alias, .. } => alias.as_ref().map(|a| a.name.value.clone()),
            TableFactor::Derived { alias, .. } => alias.as_ref().map(|a| a.name.value.clone()),
            _ => None,
        };

        let on_sql = format!("{on_expr}");

        info!(
            username = %session.user.username,
            table = %table_ident,
            on_condition = %on_sql,
            clause_count = clauses.len(),
            "Executing MERGE INTO"
        );

        // Load the target table for the snapshot-independent setup below (its
        // column names, the policy predicates, the compiled merge SQL). The
        // rewrite itself re-reads the target inside the retry closure: on a
        // commit conflict the whole merge re-runs against the reloaded
        // snapshot, because rewritten files are snapshot-specific (506).
        let table = catalog.load_table(&table_ident).await?;
        // A caller who may not write is refused here, before any file (#880).
        catalog.check_dml_write_access(&table_ident, &table).await?;

        // Column names for the merge SQL come from the table's current schema.
        // The per-attempt target relation derives its own Arrow schema from the
        // batches it read (or from this same metadata when the table is empty),
        // and the column names are identical either way.
        let target_schema = Arc::new(
            iceberg::arrow::schema_to_arrow_schema(table.metadata().current_schema()).map_err(
                |e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to convert Iceberg schema to Arrow: {e}")),
            )?,
        );

        let mut target_columns: Vec<String> = target_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();

        if target_columns.is_empty() {
            return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                "MERGE target table {table_ident} has no columns for match detection"
            )));
        }
        // V3: the target relation carries the row-lineage columns (the rewrite
        // read selects them); project them through so the writer persists them.
        if table.metadata().format_version() >= FormatVersion::V3 {
            target_columns.push(iceberg::metadata_columns::RESERVED_COL_NAME_ROW_ID.to_string());
            target_columns.push(
                iceberg::metadata_columns::RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER
                    .to_string(),
            );
        }

        // The caller's row filter and masks on the TARGET (architecture review
        // 202): DELETE and UPDATE already gate their target through
        // `compute_write_predicates`; MERGE enforced its source only, so a
        // caller filtered to EU could delete or update US rows by matching
        // them. The predicates are folded into the merge SQL by
        // `merge_sql` (guarded ON, guarded BY SOURCE class, masked user
        // references); hidden rows pass through the rewrite unchanged.
        let target_policy = self
            .compute_write_predicates(
                session,
                catalog_qualifier(target_table_name),
                &table_ident,
                target_schema.clone(),
                policy_summary_out,
            )
            .await?;

        // Use the target alias (or a default) for the merge scratch table names.
        // The scratch table names embed a per-invocation uuid so concurrent
        // MERGEs running in the same session do not clobber each other's
        // registrations.
        let t_alias = target_alias.clone().unwrap_or_else(|| "t".to_string());
        let s_alias = source_alias.clone().unwrap_or_else(|| "s".to_string());
        let merge_id = Uuid::now_v7().simple().to_string();
        // The `__sqe_` prefix marks both as engine scratch, so
        // `enforce_dml_eval` governs only the catalog tables around them.
        let target_table_ref = format!("__sqe_merge_target_{merge_id}");
        let source_table_ref = format!("__sqe_merge_source_{merge_id}");
        let qualified_target_ref = format!("datafusion.public.{target_table_ref}");
        let qualified_source_ref = format!("datafusion.public.{source_table_ref}");
        let _merge_scratch_guard = MergeScratchCleanup::new(
            ctx,
            vec![qualified_target_ref.clone(), qualified_source_ref.clone()],
        );

        // Use the pre-executed source batches (caller handles source query
        // execution). An empty source is NOT a shortcut: with no source rows
        // every target row is unmatched-by-source, so a WHEN NOT MATCHED BY
        // SOURCE clause has to run (501). The decision needs the clause
        // classification, which needs the source's column names, which zero
        // batches cannot supply -- hence `source_schema_hint` from the
        // caller's source plan. Without a hint we cannot build the merge SQL
        // at all and fall back to the historical no-op.
        let source_empty = source_batches.is_empty();
        let source_schema = match source_batches.first() {
            Some(first) => first.schema(),
            None => match source_schema_hint {
                Some(schema) => schema,
                None => {
                    info!(
                        table = %table_ident,
                        "MERGE: source returned no data and no source schema was \
                         supplied, nothing to merge"
                    );
                    self.commit_empty_snapshot(session, &catalog, &table_ident)
                        .await?;
                    return affected_rows_batch(0);
                }
            },
        };

        // Register source data as a MemTable (an empty partition list when the
        // source produced no batches, so the FULL OUTER JOIN still plans). The
        // source is snapshot-independent, so it is registered once; only the
        // target relation is rebuilt per attempt.
        let source_partitions = if source_empty {
            vec![vec![]]
        } else {
            vec![source_batches]
        };
        let source_mem =
            datafusion::datasource::MemTable::try_new(source_schema.clone(), source_partitions)
                .map_err(|e| {
                    SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to create source MemTable: {e}"))
                })?;
        ctx.register_table(&qualified_source_ref, Arc::new(source_mem))
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to register source MemTable: {e}")))?;

        // Rewrite the ON condition to use our MemTable names instead of
        // aliases, using the same identifier-aware rewriter as the clause
        // predicates so an alias cannot fire inside a substring, dotted path,
        // or string literal.
        let on_rewritten = crate::merge_sql::replace_alias_qualifier(
            &crate::merge_sql::replace_alias_qualifier(&on_sql, &t_alias, &target_table_ref),
            &s_alias,
            &source_table_ref,
        );

        let source_columns: Vec<String> = source_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();

        if source_columns.is_empty() {
            return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed,
                "MERGE source has no columns for match detection".to_string(),
            ));
        }

        // Classify the clauses (honoring statement order and per-clause
        // predicates) and compile them into one SELECT over a FULL OUTER
        // JOIN. Row classes are detected through NULL sentinels on the
        // first column of each side; rows a DELETE clause claims (or
        // source-only rows no INSERT clause claims) are dropped by the
        // keep-column WHERE inside the generated SQL.
        let column_defaults = write_default_sqls(table.metadata().current_schema())?;
        let merge_names = crate::merge_sql::MergeNames {
            target_ref: &target_table_ref,
            source_ref: &source_table_ref,
            t_alias: &t_alias,
            s_alias: &s_alias,
            target_columns: &target_columns,
            source_columns: &source_columns,
            target_policy: &target_policy,
            column_defaults: &column_defaults,
        };
        let classified = crate::merge_sql::classify_merge_clauses(clauses, &merge_names)?;
        let (matched_clauses, not_matched_clauses, by_source_clauses) = classified.counts();
        // The masked target view is (re)registered per attempt below, over
        // that attempt's target; this guard drops it with the statement.
        let _policy_view_guard = crate::merge_sql::target_policy_view(&merge_names)
            .map(|view| MergeScratchCleanup::new(ctx, vec![view]));

        // 501: the emptiness shortcut lives *after* classification. With an
        // empty source and no BY SOURCE clause nothing can change, so return
        // before the rewrite (no new snapshot). With a BY SOURCE clause the
        // merge runs: every target row is unmatched-by-source.
        //
        // An empty source matches nothing and inserts nothing, so BY SOURCE is
        // the only class that can change a row: the affected-row count is a
        // plain scan of the target, no join needed.
        let mut empty_source_count_sql: Option<String> = None;
        if source_empty {
            if crate::merge_sql::empty_source_is_no_op(&classified) {
                info!(
                    table = %table_ident,
                    "MERGE: source returned no data and no WHEN NOT MATCHED BY \
                     SOURCE clause, nothing to merge"
                );
                self.commit_empty_snapshot(session, &catalog, &table_ident)
                    .await?;
                return affected_rows_batch(0);
            }
            empty_source_count_sql = crate::merge_sql::empty_source_claim_count_sql(
                &classified,
                &merge_names,
                &qualified_target_ref,
            );
            info!(
                table = %table_ident,
                by_source_clauses,
                "MERGE: empty source, applying WHEN NOT MATCHED BY SOURCE to \
                 every target row"
            );
        }

        // Cardinality check: a target row matched by >1 source row would be
        // silently duplicated by the FULL OUTER JOIN. Only matched clauses can
        // trigger it, so skip the extra count pass for insert-only / by-source
        // merges.
        let cardinality_sql = if self.config.query.merge_cardinality_check && matched_clauses > 0 {
            Some(crate::merge_sql::build_cardinality_check_sql(
                &merge_names,
                &qualified_target_ref,
                &qualified_source_ref,
                &on_rewritten,
            ))
        } else {
            None
        };

        let select_sql = crate::merge_sql::build_merge_select(
            &classified,
            &merge_names,
            &qualified_target_ref,
            &qualified_source_ref,
            &on_rewritten,
        );
        // The rows the statement changed (updated, deleted, inserted). The
        // rewrite writes the rows that survive, so its row count is the size
        // of the new table, not this. The count runs per attempt (inside the
        // retry closure) because it reads the target relation of that attempt.
        let affected_count_sql = empty_source_count_sql.unwrap_or_else(|| {
            crate::merge_sql::build_merge_claimed_count_sql(
                &classified,
                &merge_names,
                &qualified_target_ref,
                &qualified_source_ref,
                &on_rewritten,
            )
        });

        info!(
            table = %table_ident,
            merge_sql = %select_sql,
            matched_clauses,
            not_matched_clauses,
            by_source_clauses,
            "MERGE: executing merge query"
        );

        // The rewrite under optimistic-concurrency retry (506). Each attempt
        // re-reads the target's data files, re-registers the target scratch
        // relation over that snapshot, re-runs the merge SELECT and writes new
        // files; a conflict drops the attempt's parquet files and starts over.
        // Before this, MERGE — the dbt incremental hot path, and the statement
        // most likely to run against a table the compaction scheduler is
        // rewriting — failed the whole statement on the first lost race.
        let with_check_sql = crate::merge_sql::build_merge_with_check_sql(
            &classified,
            &merge_names,
            &qualified_target_ref,
            &qualified_source_ref,
            &on_rewritten,
        );
        let borrowed = (
            &table_ident,
            &qualified_target_ref[..],
            &select_sql[..],
            &affected_count_sql[..],
            cardinality_sql.as_ref(),
            with_check_sql.as_deref(),
            &merge_names,
        );
        let outcome = self
            .commit_rewrite_with_retry(
                catalog.as_catalog().as_ref(),
                &table_ident,
                "merge-cow",
                "MERGE",
                move |fresh_table| {
                    let (
                        table_ident,
                        qualified_target_ref,
                        select_sql,
                        affected_count_sql,
                        cardinality_sql,
                        with_check_sql,
                        merge_names,
                    ) = borrowed;
                    async move {
                        let old_data_files = self.collect_data_files(&fresh_table).await?;
                        let read_plan = self.plan_delete_aware_read(&fresh_table).await?;
                        let (target_provider, _target_buf_hold) = self
                            .build_merge_target(
                                &fresh_table,
                                &old_data_files,
                                &read_plan,
                                ctx,
                                table_ident,
                            )
                            .await?;

                        // Register the target relation in the full session
                        // context (which has all catalog tables registered for
                        // cross-table subqueries). A retry replaces the
                        // previous attempt's registration under the same name.
                        ctx.register_table(qualified_target_ref, target_provider)
                            .map_err(|e| {
                                SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                                    "Failed to register target provider: {e}"
                                ))
                            })?;
                        // The masked target view captures the provider it is
                        // planned against, so rebuild it over this attempt's.
                        crate::merge_sql::register_target_policy_view(
                            ctx,
                            merge_names,
                            qualified_target_ref,
                        )
                        .await?;

                        if let Some((pair_sql, matched_sql)) = cardinality_sql {
                            self.check_merge_cardinality(ctx, session, pair_sql, matched_sql).await?;
                        }
                        if let Some(check_sql) = with_check_sql {
                            let label = "MERGE WITH CHECK";
                            let outside =
                                scalar_count(self.plan_merge_sql(ctx, session, check_sql, label).await?, label).await?;
                            if outside > 0 {
                                return Err(SqeError::with_code(
                                    SqeErrorCode::AccessDenied,
                                    format!(
                                        "write to {table_ident} violates row-level security policy: \
                                         {outside} row(s) fall outside the caller's row filter"
                                    ),
                                ));
                            }
                        }

                        let label = "MERGE affected-row count";
                        let claimed =
                            scalar_count(self.plan_merge_sql(ctx, session, affected_count_sql, label).await?, label)
                                .await?;
                        let affected = claimed.max(0) as usize;

                        let df = self.plan_merge_sql(ctx, session, select_sql, "MERGE query").await?;

                        // Layer B (output side): stream the merged output straight into the
                        // streaming sink instead of `df.collect()`-ing the whole merged result
                        // into a Vec and buffering it through `write_data_files_with_metrics`.
                        // The merged output is at least as large as the target table, so this
                        // removes the single biggest MERGE buffer. The join/CASE state stays
                        // inside DataFusion operators, which are pool-tracked (and spillable
                        // under subsystem A) rather than an invisible Vec.
                        //
                        // The stream must be fully consumed by the awaited write below before
                        // the `_target_buf_hold` reservation and the `MergeScratchCleanup`
                        // guard drop: the MemTableExec feeding the join holds Arc refs into
                        // the tracked target batches for the duration of the read.
                        // Rows removed by the MERGE (DELETE clauses, unclaimed source-only
                        // rows) are filtered by the keep-column WHERE inside `select_sql`, so
                        // the stream carries exactly the surviving rows.
                        let stream = self.execute_source_stream(df, "MERGE rewrite").await?;

                        // Write new data files from the merged results (streaming).
                        let tracker = new_upload_tracker();
                        let cleanup_guard = WriteCleanupGuard::new(
                            fresh_table.file_io().clone(),
                            tracker.clone(),
                            "merge-cow",
                        )
                        .with_metrics(self.metrics.clone());
                        let (new_data_files, total_rows) = write_data_files_streaming_with_metrics(
                            &fresh_table,
                            stream,
                            "merge",
                            self.metrics.as_ref(),
                            self.compression(session),
                            tracker,
                            self.fanout_limits(Some(ctx.runtime_env().memory_pool.clone())),
                        )
                        .await?;

                        info!(
                            table = %table_ident,
                            old_files = old_data_files.len(),
                            new_files = new_data_files.len(),
                            total_rows,
                            "MERGE: committing CoW rewrite"
                        );

                        // Atomic commit: remove all old files, add new merged files
                        if old_data_files.is_empty() && new_data_files.is_empty() {
                            cleanup_guard.mark_committed();
                            info!(table = %table_ident, "MERGE: no changes to commit");
                            return Ok(None);
                        }

                        let files_to_remove = self
                            .extend_with_superseded_deletes(&fresh_table, old_data_files)
                            .await?;
                        Ok(Some(RewriteAttempt {
                            add: new_data_files,
                            remove: files_to_remove,
                            cleanup: Some(cleanup_guard),
                            value: (total_rows, affected),
                        }))
                    }
                },
            )
            .await?;

        let Some((total_rows, affected)) = outcome else {
            self.commit_empty_snapshot(session, &catalog, &table_ident)
                .await?;
            return affected_rows_batch(0);
        };
        // Row delta: carry the previous snapshot's Puffin NDV statistics as an
        // upper bound so the table does not lose them on its first DML (512).
        self.carry_puffin_statistics(
            catalog.as_catalog().as_ref(),
            &table_ident,
            crate::puffin_carry::CarryOp::RowDelta,
            None,
        )
        .await;
        self.after_commit(session, catalog.as_ref(), &table_ident)
            .await;

        info!(table = %table_ident, total_rows, affected, "MERGE committed successfully");
        affected_rows_batch(affected as u64)
    }

    /// Build the DataFusion relation the merge SELECT reads its target from,
    /// for one snapshot. Returns the provider plus the pool reservation the
    /// caller must hold until the merged stream has been fully consumed
    /// (buffered path only; `None` in the streaming path).
    ///
    /// Two paths:
    ///  - Buffered (default): read the whole target into a pool-tracked Vec
    ///    (Layer A `merge-target-buffer`) and register it as a MemTable.
    ///  - Streaming (B2, opt-in via `merge_target_streaming`): scan the pinned
    ///    `old_data_files` lazily so the target flows through the merge join as
    ///    governed operator memory instead of a MemTable Vec.
    ///    See docs/internal/specs/2026-07-02-write-path-memory-safety-design.md.
    ///
    /// The streaming provider decodes raw parquet, so it must stand down when
    /// the snapshot carries delete files (#371): rewriting a target read
    /// without its position/equality deletes applied resurrects MoR-deleted
    /// rows. The buffered path applies them.
    async fn build_merge_target(
        &self,
        table: &IcebergTable,
        old_data_files: &[DataFile],
        read_plan: &DeleteAwareReadPlan,
        ctx: &DFSessionContext,
        table_ident: &TableIdent,
    ) -> sqe_core::Result<(
        Arc<dyn datafusion::datasource::TableProvider>,
        Option<TrackedBatchBuffer>,
    )> {
        let stream_target = self.config.query.merge_target_streaming
            && self.config.query.write_buffer_tracking
            && !read_plan.has_deletes();
        if self.config.query.merge_target_streaming
            && self.config.query.write_buffer_tracking
            && read_plan.has_deletes()
        {
            info!(
                table = %table_ident,
                "MERGE: target carries delete files; using the buffered \
                 (delete-applying) path instead of the streaming provider"
            );
        }

        if stream_target {
            let schema = Arc::new(
                iceberg::arrow::schema_to_arrow_schema(table.metadata().current_schema()).map_err(
                    |e| {
                        SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                            "Failed to convert Iceberg schema to Arrow: {e}"
                        ))
                    },
                )?,
            );
            let provider =
                crate::merge_target_provider::merge_target_table(table, old_data_files, schema)?;
            info!(
                table = %table_ident,
                files = old_data_files.len(),
                "MERGE: streaming target from pinned data files (B2)"
            );
            return Ok((Arc::new(provider), None));
        }

        let pool = ctx.runtime_env().memory_pool.clone();
        let mut target_buf = TrackedBatchBuffer::gated(
            &pool,
            "merge-target-buffer",
            self.config.query.write_buffer_tracking,
        );
        for data_file in old_data_files {
            let file_path = data_file.file_path();
            // track = false: the returned batches are re-registered into
            // `merge-target-buffer` just below, so tracking the decode here
            // too would double-count the same bytes.
            let batches = self
                .read_data_file_applying_deletes(read_plan, file_path, ctx, false)
                .await?;
            for batch in batches {
                target_buf.push(batch)?;
            }
        }

        // Target schema from existing data (or table metadata if empty).
        let target_schema = if let Some(first) = target_buf.as_slice().first() {
            first.schema()
        } else {
            // V3: same shape the rewrite read would have produced, lineage included.
            let iceberg_schema = if table.metadata().format_version() >= FormatVersion::V3 {
                sqe_compaction::writer::schema_with_row_lineage(table.metadata().current_schema())?
            } else {
                table.metadata().current_schema().clone()
            };
            Arc::new(
                iceberg::arrow::schema_to_arrow_schema(&iceberg_schema).map_err(|e| {
                    SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to convert Iceberg schema to Arrow: {e}"))
                })?,
            )
        };

        let target_mem = if target_buf.is_empty() {
            datafusion::datasource::MemTable::try_new(target_schema, vec![vec![]])
        } else {
            datafusion::datasource::MemTable::try_new(
                target_schema,
                vec![target_buf.as_slice().to_vec()],
            )
        }
        .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to create target MemTable: {e}")))?;
        Ok((Arc::new(target_mem), Some(target_buf)))
    }

    /// Plan one MoR MERGE new-row sub-query and return it as a stream whose
    /// rows are counted into `counter` as they pass (architecture review 504).
    /// The streams of every clause are chained into the streaming data-file
    /// writer by the caller, so new rows never materialise in a Vec.
    async fn merge_subquery_stream(
        &self,
        ctx: &DFSessionContext,
        session: &Session,
        sql: &str,
        label: &str,
        counter: Arc<std::sync::atomic::AtomicUsize>,
    ) -> sqe_core::Result<datafusion::execution::SendableRecordBatchStream> {
        let df = self.plan_merge_sql(ctx, session, sql, &format!("MoR MERGE {label}")).await?;
        let stream = self
            .execute_source_stream(df, &format!("MoR MERGE {label}"))
            .await?;
        let schema = stream.schema();
        let label = label.to_string();
        let counted = stream.map(move |item| match item {
            Ok(batch) => {
                counter.fetch_add(batch.num_rows(), std::sync::atomic::Ordering::Relaxed);
                Ok(batch)
            }
            Err(e) => Err(datafusion::error::DataFusionError::Execution(format!(
                "MoR MERGE {label} execution failed: {e}"
            ))),
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            Box::pin(counted),
        )))
    }

    /// Plan + drain one MoR MERGE old-key sub-query into the pool-tracked
    /// equality-delete key buffer, returning the number of key rows. The
    /// SELECT already projects only the identifier columns.
    async fn collect_merge_keys(
        &self,
        ctx: &DFSessionContext,
        session: &Session,
        sql: &str,
        label: &str,
        keys: &mut TrackedBatchBuffer,
    ) -> sqe_core::Result<usize> {
        let df = self.plan_merge_sql(ctx, session, sql, &format!("MoR MERGE {label}")).await?;
        let mut stream = self
            .execute_source_stream(df, &format!("MoR MERGE {label}"))
            .await?;
        let mut rows = 0usize;
        while let Some(item) = stream.next().await {
            let batch = item.map_err(|e| {
                SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("MoR MERGE {label} execution failed: {e}"))
            })?;
            if batch.num_rows() == 0 {
                continue;
            }
            rows += batch.num_rows();
            keys.push(batch)?;
        }
        Ok(rows)
    }

    /// Dispatch MERGE to CoW or MoR based on `write.merge.mode`
    /// (Phase H, task 9.7).
    ///
    /// - `copy-on-write` (default): rewrite all target files via
    ///   `handle_merge` (pre-existing behaviour).
    /// - `merge-on-read`: route to `handle_merge_equality` when the table
    ///   declares a primary key. Without a PK we fall back to CoW because
    ///   the MATCHED clauses need old-row keys for the equality delete.
    ///
    /// `source_schema_hint` carries the source plan's Arrow schema so an empty
    /// source can still be registered as a typed relation and a `WHEN NOT
    /// MATCHED BY SOURCE` clause can run against it (501).
    #[allow(clippy::too_many_arguments)]
    pub async fn handle_merge_dispatch(
        &self,
        session: &Session,
        stmt: &Statement,
        source_batches: Vec<RecordBatch>,
        source_schema_hint: Option<arrow_schema::SchemaRef>,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        source_plan: Option<LogicalPlan>,
        plan_out: &mut Option<sqe_lineage::PlanOrHint>,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        // Resolve the target catalog from the table reference, mirroring INSERT,
        // so a MERGE against a discovered/non-default catalog loads and commits
        // against the right warehouse instead of the session-default one (#334).
        let catalog = match stmt {
            Statement::Merge(merge) => match &merge.table {
                sqlparser::ast::TableFactor::Table { name, .. } => {
                    let target = resolve_target_catalog(catalog_qualifier(name), session);
                    self.resolve_session_catalog(session, target.as_deref())
                        .await?
                }
                _ => catalog,
            },
            _ => catalog,
        };
        self.dispatch_merge_on(
            session,
            stmt,
            source_batches,
            source_schema_hint,
            catalog,
            ctx,
            source_plan,
            plan_out,
            policy_summary_out,
        )
        .await
    }

    /// [`Self::handle_merge_dispatch`] against a catalog the caller already
    /// resolved (the embedded CLI).
    #[allow(clippy::too_many_arguments)]
    pub async fn dispatch_merge_on(
        &self,
        session: &Session,
        stmt: &Statement,
        source_batches: Vec<RecordBatch>,
        source_schema_hint: Option<arrow_schema::SchemaRef>,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        source_plan: Option<LogicalPlan>,
        plan_out: &mut Option<sqe_lineage::PlanOrHint>,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        // An unaliased target or source is named by its table name in ON,
        // WHEN and SET; both merge paths rename the sides through an alias.
        let aliased = crate::merge_sql::alias_unaliased_tables(stmt);
        let stmt = aliased.as_ref().unwrap_or(stmt);
        // Peek at the target table to read its properties.
        let merge_table = match stmt {
            Statement::Merge(merge) => &merge.table,
            _ => {
                return self
                    .handle_merge(
                        session,
                        stmt,
                        source_batches,
                        source_schema_hint,
                        catalog,
                        ctx,
                        policy_summary_out,
                    )
                    .await;
            }
        };
        let target_name = match merge_table {
            sqlparser::ast::TableFactor::Table { name, .. } => name,
            _ => {
                return self
                    .handle_merge(
                        session,
                        stmt,
                        source_batches,
                        source_schema_hint,
                        catalog,
                        ctx,
                        policy_summary_out,
                    )
                    .await;
            }
        };
        let Ok(table_ident) = resolve_table_ident(target_name, session) else {
            return self
                .handle_merge(
                    session,
                    stmt,
                    source_batches,
                    source_schema_hint,
                    catalog,
                    ctx,
                    policy_summary_out,
                )
                .await;
        };
        let Ok(table) = catalog.load_table(&table_ident).await else {
            return self
                .handle_merge(
                    session,
                    stmt,
                    source_batches,
                    source_schema_hint,
                    catalog,
                    ctx,
                    policy_summary_out,
                )
                .await;
        };

        // Capture lineage. The MERGE source SELECT was already planned and
        // executed by the caller. We re-wrap that source plan as a synthetic
        // INSERT into the target so OL events carry inputs (the source's
        // TableScans), output (the target), and identity column lineage.
        // v1 emits identity transformations; per-clause MERGE_INSERT /
        // MERGE_UPDATE annotation is deferred (spec §5.3 v1 limitation).
        if let Some(src_plan) = source_plan {
            let (lin_catalog, lin_namespace, lin_table) =
                lineage_target_parts(&self.config, session, target_name, &table_ident);
            match build_lineage_insert_plan(src_plan, None, &lin_catalog, &lin_namespace, &lin_table)
            {
                Ok(wrapper) => {
                    *plan_out = Some(sqe_lineage::PlanOrHint::Plan(Box::new(wrapper)));
                }
                Err(e) => {
                    tracing::debug!(
                        table = %table_ident,
                        error = %e,
                        "lineage capture: failed to build MERGE INSERT wrapper; skipping"
                    );
                }
            }
        }

        let mode = resolve_merge_mode(table.metadata().properties())?;
        match mode {
            WriteMode::MergeOnRead => {
                // The equality path now expresses the full clause surface
                // (predicates, multiple clauses per class, and NOT MATCHED BY
                // SOURCE) via first-match-wins guards, so every shape stays on
                // MoR as long as the table declares a primary key. Without a PK
                // there are no equality-delete keys, so fall back to CoW.
                let has_ids = table
                    .metadata()
                    .current_schema()
                    .identifier_field_ids()
                    .next()
                    .is_some();
                if has_ids {
                    info!(
                        table = %table_ident,
                        "MERGE dispatch: MoR + equality deletes"
                    );
                    self.handle_merge_equality(
                        session,
                        stmt,
                        source_batches,
                        source_schema_hint,
                        catalog,
                        ctx,
                        policy_summary_out,
                    )
                    .await
                } else {
                    info!(
                        table = %table_ident,
                        "MERGE dispatch: MoR requested but no PK; falling back to CoW"
                    );
                    self.handle_merge(
                        session,
                        stmt,
                        source_batches,
                        source_schema_hint,
                        catalog,
                        ctx,
                        policy_summary_out,
                    )
                    .await
                }
            }
            WriteMode::CopyOnWrite => {
                info!(table = %table_ident, "MERGE dispatch: CoW");
                self.handle_merge(
                    session,
                    stmt,
                    source_batches,
                    source_schema_hint,
                    catalog,
                    ctx,
                    policy_summary_out,
                )
                .await
            }
        }
    }

    /// Handle MERGE INTO in Merge-on-Read mode.
    ///
    /// Supports the full clause surface via first-match-wins guards (one
    /// guarded query per clause), so each MERGE clause maps onto RowDelta
    /// inputs:
    ///
    /// - `WHEN MATCHED THEN UPDATE`: emit a data file row with the new values
    ///   and an equality-delete row with the matched target's PK.
    /// - `WHEN MATCHED THEN DELETE`: emit an equality-delete row only.
    /// - `WHEN NOT MATCHED THEN INSERT`: emit a data file row only.
    /// - `WHEN NOT MATCHED BY SOURCE THEN DELETE / UPDATE`: act on target-only
    ///   rows (no source match) via an anti-join; DELETE emits an
    ///   equality-delete, UPDATE emits the old PK as a delete plus the
    ///   reassigned row as new data.
    ///
    /// Multiple clauses per class are honored in statement order: a target row
    /// belongs to the first clause in its class whose predicate passes, so the
    /// per-clause guards are mutually exclusive and no row is emitted twice.
    /// All outputs commit in one `RowDeltaAction`. Target rows claimed by no
    /// clause pass through untouched: no rewrite, no delete.
    ///
    /// `source_schema_hint` supplies the source's Arrow schema when the source
    /// produced zero batches, so a `WHEN NOT MATCHED BY SOURCE` clause still
    /// runs against every target row (501).
    #[allow(clippy::too_many_arguments)]
    #[instrument(
        skip(self, session, stmt, source_batches, source_schema_hint, catalog, ctx),
        fields(username = %session.user.username)
    )]
    pub async fn handle_merge_equality(
        &self,
        session: &Session,
        stmt: &Statement,
        source_batches: Vec<RecordBatch>,
        source_schema_hint: Option<arrow_schema::SchemaRef>,
        catalog: Arc<SessionCatalog>,
        ctx: &DFSessionContext,
        policy_summary_out: &mut Option<sqe_policy::PolicySummary>,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        use sqlparser::ast::TableFactor;

        let (table_factor, source_factor, on_expr, clauses) = match stmt {
            Statement::Merge(merge) => (&merge.table, &merge.source, &merge.on, &merge.clauses),
            other => {
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Expected MERGE statement, got: {other}"
                )));
            }
        };

        let (target_table_name, target_alias) = match table_factor {
            TableFactor::Table { name, alias, .. } => {
                let alias_str = alias.as_ref().map(|a| a.name.value.clone());
                (name, alias_str)
            }
            other => {
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Expected table name in MERGE target, got: {other}"
                )));
            }
        };
        let table_ident = resolve_table_ident(target_table_name, session)?;
        catalog.admit_txn_write(&table_ident).await?;

        let source_alias = match source_factor {
            TableFactor::Table { alias, .. } => alias.as_ref().map(|a| a.name.value.clone()),
            TableFactor::Derived { alias, .. } => alias.as_ref().map(|a| a.name.value.clone()),
            _ => None,
        };
        let on_sql = format!("{on_expr}");

        let table = catalog.load_table(&table_ident).await?;
        // A caller who may not write is refused here, before any file (#880).
        catalog.check_dml_write_access(&table_ident, &table).await?;
        let identifier_field_ids: Vec<i32> = table
            .metadata()
            .current_schema()
            .identifier_field_ids()
            .collect();
        if identifier_field_ids.is_empty() {
            return Err(SqeError::with_code(
                SqeErrorCode::NotSupported,
                format!("MoR MERGE on {table_ident} requires identifier-field-ids (primary key)"),
            ));
        }

        // Collect target batches for the JOIN. Unlike CoW we do not need
        // to rewrite them; the RowDelta only touches matched rows.
        let old_data_files = self.collect_data_files(&table).await?;
        // Pool-track the accumulated target read (Layer A), mirroring the CoW
        // MERGE path. track = false on the per-file read so the decode is not
        // double-counted against this buffer.
        let pool = ctx.runtime_env().memory_pool.clone();
        let mut target_buf = TrackedBatchBuffer::gated(
            &pool,
            "merge-eq-target-buffer",
            self.config.query.write_buffer_tracking,
        );
        // Deletes applied during the read (#371): an already-deleted target
        // row must not join as MATCHED and be re-emitted by the RowDelta.
        let read_plan = self.plan_delete_aware_read(&table).await?;
        for data_file in &old_data_files {
            let file_path = data_file.file_path();
            let batches = self
                .read_data_file_applying_deletes(&read_plan, file_path, ctx, false)
                .await?;
            for batch in batches {
                target_buf.push(batch)?;
            }
        }

        // Resolve schema from the existing data or the Iceberg metadata.
        let target_schema = if let Some(first) = target_buf.as_slice().first() {
            first.schema()
        } else {
            let iceberg_schema = table.metadata().current_schema();
            let arrow_schema =
                iceberg::arrow::schema_to_arrow_schema(iceberg_schema).map_err(|e| {
                    SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to convert Iceberg schema to Arrow: {e}"))
                })?;
            Arc::new(arrow_schema)
        };
        let target_columns: Vec<String> = target_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();

        let t_alias = target_alias.clone().unwrap_or_else(|| "t".to_string());
        let s_alias = source_alias.clone().unwrap_or_else(|| "s".to_string());
        let merge_id = Uuid::now_v7().simple().to_string();
        // `__sqe_` marks engine scratch for `enforce_dml_eval` (#804).
        let target_ref = format!("__sqe_merge_mor_target_{merge_id}");
        let source_ref = format!("__sqe_merge_mor_source_{merge_id}");
        let q_target = format!("datafusion.public.{target_ref}");
        let q_source = format!("datafusion.public.{source_ref}");
        let _merge_scratch_guard =
            MergeScratchCleanup::new(ctx, vec![q_target.clone(), q_source.clone()]);

        let target_mem = if target_buf.is_empty() {
            datafusion::datasource::MemTable::try_new(target_schema.clone(), vec![vec![]])
        } else {
            datafusion::datasource::MemTable::try_new(
                target_schema.clone(),
                vec![target_buf.as_slice().to_vec()],
            )
        }
        .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to create target MemTable: {e}")))?;
        ctx.register_table(&q_target, Arc::new(target_mem))
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to register target MemTable: {e}")))?;

        // An empty source is not a shortcut here either (501): the decision
        // needs the clause classification, which is below. Register the source
        // as an empty typed relation so the per-clause anti-joins still plan.
        let source_empty = source_batches.is_empty();
        let source_schema = match source_batches.first() {
            Some(first) => first.schema(),
            None => match source_schema_hint {
                Some(schema) => schema,
                None => {
                    info!(
                        table = %table_ident,
                        "MoR MERGE: source returned no data and no source schema \
                         was supplied, nothing to merge"
                    );
                    self.commit_empty_snapshot(session, &catalog, &table_ident)
                        .await?;
                    return affected_rows_batch(0);
                }
            },
        };
        let source_partitions = if source_empty {
            vec![vec![]]
        } else {
            vec![source_batches]
        };
        let source_mem =
            datafusion::datasource::MemTable::try_new(source_schema.clone(), source_partitions)
                .map_err(|e| {
                    SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to create source MemTable: {e}"))
                })?;
        ctx.register_table(&q_source, Arc::new(source_mem))
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to register source MemTable: {e}")))?;

        let source_columns: Vec<String> = source_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();

        // Identifier-aware ON rewrite (see the CoW path for rationale).
        let on_rewritten = crate::merge_sql::replace_alias_qualifier(
            &crate::merge_sql::replace_alias_qualifier(&on_sql, &t_alias, &target_ref),
            &s_alias,
            &source_ref,
        );

        // Classify clauses with the same classifier the CoW path uses: ordered
        // per row class, predicates rewritten to scratch refs, Oracle
        // sub-predicates rejected, NOT MATCHED BY SOURCE supported.
        // Target policy (architecture review 202), see the CoW path.
        let target_policy = self
            .compute_write_predicates(
                session,
                catalog_qualifier(target_table_name),
                &table_ident,
                target_schema.clone(),
                policy_summary_out,
            )
            .await?;
        let column_defaults = write_default_sqls(table.metadata().current_schema())?;
        let merge_names = crate::merge_sql::MergeNames {
            target_ref: &target_ref,
            source_ref: &source_ref,
            t_alias: &t_alias,
            s_alias: &s_alias,
            target_columns: &target_columns,
            source_columns: &source_columns,
            target_policy: &target_policy,
            column_defaults: &column_defaults,
        };
        // Every per-clause query below reads the target through its policy
        // relation (admit verdict + masked columns) and the guarded ON, so a
        // hidden target row is never matched, deleted or updated. Masked
        // columns come from a view planned in the separate mask context.
        let _policy_view_guard = crate::merge_sql::target_policy_view(&merge_names)
            .map(|view| MergeScratchCleanup::new(ctx, vec![view]));
        crate::merge_sql::register_target_policy_view(ctx, &merge_names, &q_target).await?;
        let q_target_rel = format!(
            "{} AS {target_ref}",
            crate::merge_sql::target_relation(&merge_names, &q_target)
        );
        let on_guarded = crate::merge_sql::guarded_on(&merge_names, &on_rewritten);
        // Target-only rows the caller cannot see are not "not matched by
        // source" for them: they are out of scope.
        let by_source_admit = crate::merge_sql::admit_guard(&merge_names)
            .map(|g| format!(" AND {g}"))
            .unwrap_or_default();
        let classified = crate::merge_sql::classify_merge_clauses(clauses, &merge_names)?;
        let (matched_count, not_matched_count, by_source_count) = classified.counts();

        // 501: emptiness shortcut after classification. Without a BY SOURCE
        // clause an empty source cannot change anything, so return before the
        // row delta (no new snapshot). With one, every target row is
        // unmatched-by-source and the BY SOURCE loop below acts on all of them.
        if source_empty && crate::merge_sql::empty_source_is_no_op(&classified) {
            info!(
                table = %table_ident,
                "MoR MERGE: source returned no data and no WHEN NOT MATCHED BY \
                 SOURCE clause, nothing to merge"
            );
            self.commit_empty_snapshot(session, &catalog, &table_ident)
                .await?;
            return affected_rows_batch(0);
        }

        // Cardinality check (shared with CoW): a matched target row hit by more
        // than one source row would be emitted multiple times. Only matched
        // clauses can trigger it.
        if self.config.query.merge_cardinality_check && matched_count > 0 {
            let (pair_sql, matched_sql) = crate::merge_sql::build_cardinality_check_sql(
                &merge_names,
                &q_target,
                &q_source,
                &on_rewritten,
            );
            self.check_merge_cardinality(ctx, session, &pair_sql, &matched_sql).await?;
        }

        info!(
            table = %table_ident,
            on_condition = %on_sql,
            matched_count,
            not_matched_count,
            by_source_count,
            "MoR MERGE: planning row delta"
        );

        // Architecture review 504: the new-row side is no longer collected.
        // Each per-clause SELECT is `execute_stream`ed and the streams are
        // chained into one `select_all` stream feeding the streaming data-file
        // writer, so new rows never sit in a Vec; the per-clause row counts
        // come from tap counters on the streams. The old-key side is still
        // buffered (an equality-delete file needs all keys before it closes)
        // but only the projected identifier columns, in a pool-tracked buffer.
        let mut new_row_streams: Vec<datafusion::execution::SendableRecordBatchStream> = Vec::new();
        let mut equality_delete_batches = TrackedBatchBuffer::gated(
            &pool,
            "mor-merge-key-buffer",
            self.config.query.write_buffer_tracking,
        );
        let updated_rows = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let inserted_rows = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut deleted_rows: usize = 0;

        // Old-key projection for an equality delete: only the identifier
        // columns, in identifier-field order, matching
        // `write_equality_delete_key_files`.
        let iceberg_schema = table.metadata().current_schema();
        let key_column_names = identifier_field_ids
            .iter()
            .map(|id| {
                iceberg_schema
                    .field_by_id(*id)
                    .map(|f| f.name.clone())
                    .ok_or_else(|| {
                        SqeError::with_code(
                            SqeErrorCode::ExecutionFailed,
                            format!("identifier field id {id} is not in the table schema"),
                        )
                    })
            })
            .collect::<sqe_core::Result<Vec<String>>>()?;
        let old_key_cols = || -> String {
            key_column_names
                .iter()
                .map(|col| {
                    let raw = crate::merge_sql::raw_target_col(&merge_names, col);
                    format!("{raw} AS \"{col}\"")
                })
                .collect::<Vec<_>>()
                .join(", ")
        };

        // MATCHED clauses (INNER JOIN target+source). First-match-wins guards
        // make each matched target row belong to at most one clause, so no row
        // is emitted twice across clauses.
        for (i, clause) in classified.matched.iter().enumerate() {
            let guard = crate::merge_sql::first_match_guard(&classified.matched, i);
            match &clause.op {
                crate::merge_sql::MergeOp::Update(assignments) => {
                    let update_cols: Vec<String> = target_columns
                        .iter()
                        .map(|col| {
                            // V3 row lineage: the updated row keeps `_row_id`
                            // (passthrough below) but its sequence number is
                            // nulled so it inherits the new file's.
                            if col == iceberg::metadata_columns::RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER {
                                return format!("CAST(NULL AS BIGINT) AS \"{col}\"");
                            }
                            let expr = crate::merge_sql::resolve_update_expr(
                                col,
                                assignments,
                                &merge_names,
                            );
                            format!("{expr} AS \"{col}\"")
                        })
                        .collect();
                    let new_sql = format!(
                        "SELECT {} FROM {q_target_rel} INNER JOIN {q_source} ON {on_guarded} WHERE {guard}",
                        update_cols.join(", ")
                    );
                    new_row_streams.push(
                        self.merge_subquery_stream(
                            ctx,
                            session,
                            &new_sql,
                            "MATCHED UPDATE new-row",
                            Arc::clone(&updated_rows),
                        )
                        .await?,
                    );
                    let old_sql = format!(
                        "SELECT {} FROM {q_target_rel} INNER JOIN {q_source} ON {on_guarded} WHERE {guard}",
                        old_key_cols()
                    );
                    self.collect_merge_keys(
                        ctx,
                        session,
                        &old_sql,
                        "MATCHED UPDATE old-key",
                        &mut equality_delete_batches,
                    )
                    .await?;
                }
                crate::merge_sql::MergeOp::Delete => {
                    let del_sql = format!(
                        "SELECT {} FROM {q_target_rel} INNER JOIN {q_source} ON {on_guarded} WHERE {guard}",
                        old_key_cols()
                    );
                    deleted_rows += self
                        .collect_merge_keys(
                            ctx,
                            session,
                            &del_sql,
                            "MATCHED DELETE",
                            &mut equality_delete_batches,
                        )
                        .await?;
                }
                crate::merge_sql::MergeOp::Insert(..) => {
                    return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed,
                        "internal error: INSERT classified as a matched MERGE clause".to_string(),
                    ));
                }
            }
        }

        // NOT MATCHED (source-only): INSERT via anti-join from source to target.
        for (i, clause) in classified.not_matched.iter().enumerate() {
            let guard = crate::merge_sql::first_match_guard(&classified.not_matched, i);
            if let crate::merge_sql::MergeOp::Insert(insert_cols, insert_kind) = &clause.op {
                let insert_exprs: Vec<String> = target_columns
                    .iter()
                    .map(|col| {
                        // V3 row lineage: an inserted row has none; typed so the
                        // chained new-row streams share one schema.
                        if col == iceberg::metadata_columns::RESERVED_COL_NAME_ROW_ID
                            || col == iceberg::metadata_columns::RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER
                        {
                            return format!("CAST(NULL AS BIGINT) AS \"{col}\"");
                        }
                        let expr = crate::merge_sql::resolve_insert_expr(
                            col,
                            insert_cols,
                            insert_kind,
                            &source_ref,
                            &source_columns,
                            &s_alias,
                            &t_alias,
                            &target_ref,
                            crate::merge_sql::omitted_value(&merge_names, col),
                        );
                        format!("{expr} AS \"{col}\"")
                    })
                    .collect();
                let insert_sql = format!(
                    "SELECT {} FROM {q_source} WHERE NOT EXISTS \
                     (SELECT 1 FROM {q_target_rel} WHERE {on_guarded}) AND ({guard})",
                    insert_exprs.join(", ")
                );
                new_row_streams.push(
                    self.merge_subquery_stream(
                        ctx,
                        session,
                        &insert_sql,
                        "NOT MATCHED INSERT",
                        Arc::clone(&inserted_rows),
                    )
                    .await?,
                );
            }
        }

        // NOT MATCHED BY SOURCE (target-only): UPDATE / DELETE target rows with
        // no source match. Source columns are absent for this class, so a BY
        // SOURCE clause references target columns only (SQL standard); a source
        // reference would fail to plan here.
        for (i, clause) in classified.by_source.iter().enumerate() {
            let guard = crate::merge_sql::first_match_guard(&classified.by_source, i);
            let anti = format!(
                "FROM {q_target_rel} WHERE NOT EXISTS \
                 (SELECT 1 FROM {q_source} WHERE {on_guarded}) AND ({guard}){by_source_admit}"
            );
            match &clause.op {
                crate::merge_sql::MergeOp::Delete => {
                    let del_sql = format!("SELECT {} {anti}", old_key_cols());
                    deleted_rows += self
                        .collect_merge_keys(
                            ctx,
                            session,
                            &del_sql,
                            "BY SOURCE DELETE",
                            &mut equality_delete_batches,
                        )
                        .await?;
                }
                crate::merge_sql::MergeOp::Update(assignments) => {
                    let new_cols: Vec<String> = target_columns
                        .iter()
                        .map(|col| {
                            // V3 row lineage: the updated row keeps `_row_id`
                            // (passthrough below) but its sequence number is
                            // nulled so it inherits the new file's.
                            if col == iceberg::metadata_columns::RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER {
                                return format!("CAST(NULL AS BIGINT) AS \"{col}\"");
                            }
                            let expr = crate::merge_sql::resolve_update_expr(
                                col,
                                assignments,
                                &merge_names,
                            );
                            format!("{expr} AS \"{col}\"")
                        })
                        .collect();
                    let new_sql = format!("SELECT {} {anti}", new_cols.join(", "));
                    new_row_streams.push(
                        self.merge_subquery_stream(
                            ctx,
                            session,
                            &new_sql,
                            "BY SOURCE UPDATE new-row",
                            Arc::clone(&updated_rows),
                        )
                        .await?,
                    );
                    let old_sql = format!("SELECT {} {anti}", old_key_cols());
                    self.collect_merge_keys(
                        ctx,
                        session,
                        &old_sql,
                        "BY SOURCE UPDATE old-key",
                        &mut equality_delete_batches,
                    )
                    .await?;
                }
                crate::merge_sql::MergeOp::Insert(..) => {
                    return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed,
                        "internal error: INSERT classified as a BY SOURCE MERGE clause".to_string(),
                    ));
                }
            }
        }

        // Scratch MemTables are deregistered by the `MergeScratchCleanup`
        // drop guard declared above. The guard and `target_buf` must outlive
        // the streaming write below: the MemTableExecs feeding the joins hold
        // references into the tracked target batches until the streams drain.

        let tracker = new_upload_tracker();
        let cleanup_guard =
            WriteCleanupGuard::new(table.file_io().clone(), tracker.clone(), "merge-mor");
        let new_data_files = if new_row_streams.is_empty() {
            vec![]
        } else {
            let chained = futures::stream::select_all(new_row_streams);
            let mut stream: datafusion::execution::SendableRecordBatchStream = Box::pin(
                RecordBatchStreamAdapter::new(target_schema.clone(), Box::pin(chained)),
            );
            // WITH CHECK (#729): every inserted or updated row must satisfy
            // the caller's row filter. Row filter only: an unassigned
            // restricted column carries its stored value through an update.
            if target_policy.row_filter_sql.is_some() {
                let row_filter_only = sqe_policy::write_predicates::WritePolicyPredicates {
                    row_filter_sql: target_policy.row_filter_sql.clone(),
                    column_mask_sqls: Default::default(),
                    mask_udfs: Vec::new(),
                };
                stream = checked_stream(ctx, &table_ident, row_filter_only, stream);
            }
            // A zero-row stream closes the writer without producing a file.
            let (files, _rows) = write_data_files_streaming_with_metrics(
                &table,
                stream,
                "merge-mor",
                self.metrics.as_ref(),
                self.compression(session),
                tracker,
                self.fanout_limits(Some(pool.clone())),
            )
            .await?;
            files
        };
        let updated_rows = updated_rows.load(std::sync::atomic::Ordering::Relaxed);
        let inserted_rows = inserted_rows.load(std::sync::atomic::Ordering::Relaxed);

        let total_touched = updated_rows + deleted_rows + inserted_rows;
        if total_touched == 0 {
            info!(table = %table_ident, "MoR MERGE: no matched or not-matched rows");
            self.commit_empty_snapshot(session, &catalog, &table_ident)
                .await?;
            return affected_rows_batch(0);
        }

        let delete_files = if !equality_delete_batches.is_empty() {
            write_equality_delete_key_files(
                &table,
                equality_delete_batches.as_slice().to_vec(),
                identifier_field_ids,
                self.compression(session),
            )
            .await?
        } else {
            vec![]
        };

        info!(
            table = %table_ident,
            updated_rows,
            deleted_rows,
            inserted_rows,
            new_data_files = new_data_files.len(),
            equality_delete_files = delete_files.len(),
            "MoR MERGE: committing row delta"
        );

        let data_files_for_retry = new_data_files.clone();
        let delete_files_for_retry = delete_files.clone();
        let catalog_for_commit = catalog.clone();
        let target_branch =
            crate::commit::txn_target_branch(catalog.as_catalog().as_ref(), &table_ident).await?;
        let props = snapshot_props::current();
        commit_with_retry(
            catalog.as_catalog().as_ref(),
            &table_ident,
            "mor-merge",
            move |fresh_table| {
                let dfs = data_files_for_retry.clone();
                let dels = delete_files_for_retry.clone();
                let cat = catalog_for_commit.clone();
                let target_branch = target_branch.clone();
                let props = props.clone();
                async move {
                    let snapshot_id = fresh_table.metadata().current_snapshot_id();
                    let tx = Transaction::new(&fresh_table);
                    let mut action = snapshot_props::stamp_row_delta(tx.row_delta(), &props);
                    if !dfs.is_empty() {
                        action = action.add_data_files(dfs);
                    }
                    if !dels.is_empty() {
                        action = action.add_delete_files(dels);
                    }
                    if let Some(snap) = snapshot_id {
                        action = action.validate_from_snapshot(snap);
                    }
                    if let Some(branch) = target_branch {
                        action = action.set_target_branch(branch);
                    }
                    let tx = action.apply(tx)?;
                    tx.commit(cat.as_catalog().as_ref()).await
                }
            },
        )
        .await
        .inspect_err(|e| cleanup_guard.keep_if_outcome_unknown(e))
        .map_err(|e| {
            let msg = e.to_string().to_lowercase();
            if msg.contains("stale snapshot") || msg.contains("rowdelta conflict") {
                SqeError::Catalog(format!("commit conflict: {e}"))
            } else {
                SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to commit MoR MERGE: {e}"))
            }
        })?;
        cleanup_guard.mark_committed();
        // Row delta: carry the previous snapshot's Puffin NDV statistics as an
        // upper bound so the table does not lose them on its first DML (512).
        self.carry_puffin_statistics(
            catalog.as_catalog().as_ref(),
            &table_ident,
            crate::puffin_carry::CarryOp::RowDelta,
            None,
        )
        .await;
        self.after_commit(session, catalog.as_ref(), &table_ident)
            .await;

        info!(
            table = %table_ident,
            updated_rows,
            deleted_rows,
            inserted_rows,
            "MoR MERGE committed successfully"
        );
        affected_rows_batch(total_touched as u64)
    }

    // -------------------------------------------------------------------------
    // CoW helper methods
    // -------------------------------------------------------------------------

    /// Commit already-written data files, either as an append (overwrite=false)
    /// or as an atomic overwrite swap (overwrite=true).
    ///
    /// Overwrite semantics:
    /// - Unpartitioned table (or a spec with no fields): full replace. Every
    ///   current data file is removed.
    /// - Partitioned table: dynamic overwrite. Only current data files whose
    ///   partition value appears in `new_data_files` are removed; untouched
    ///   partitions are preserved.
    ///
    /// In both cases the position-delete files covering the removed data files
    /// are dropped in the same commit (no superseded-delete debris). Equality
    /// deletes are left alone: `covered_position_deletes` only targets position
    /// deletes, and stale equality deletes are harmless here because the new
    /// data files land at a higher sequence number and are never matched by an
    /// older equality delete.
    ///
    /// A zero-length `new_data_files` with overwrite=true is a truncate on an
    /// unpartitioned table and a no-op on a partitioned one (no partitions
    /// touched). Callers MUST route zero-row overwrites here rather than taking
    /// an "empty SELECT" early return.
    ///
    /// `catalog` is the `SessionCatalog` the caller resolved: the erased
    /// `&dyn Catalog` bridge is derived from it for the commit, and the
    /// `SessionCatalog` itself is what [`Self::after_commit`] needs to evict
    /// the committed table for every token (507).
    async fn commit_written_files(
        &self,
        session: &Session,
        catalog: &Arc<SessionCatalog>,
        table_ident: &TableIdent,
        new_data_files: Vec<DataFile>,
        overwrite: bool,
    ) -> sqe_core::Result<Option<i64>> {
        let bridge = catalog.as_catalog();
        if !overwrite {
            if new_data_files.is_empty() {
                return self
                    .commit_empty_snapshot(session, catalog, table_ident)
                    .await;
            }
            let bridge_ref = bridge.as_ref();
            let target_branch = crate::commit::txn_target_branch(bridge_ref, table_ident).await?;
            let written_ref = target_branch.clone();
            let props = snapshot_props::current();
            let committed =
                commit_with_retry(bridge_ref, table_ident, "insert", move |fresh_table| {
                    let files = new_data_files.clone();
                    let target_branch = target_branch.clone();
                    let props = props.clone();
                    async move {
                        let tx = Transaction::new(&fresh_table);
                        let mut action = snapshot_props::stamp_append(
                            tx.fast_append().add_data_files(files),
                            &props,
                        );
                        if let Some(branch) = target_branch {
                            action = action.set_target_branch(branch);
                        }
                        let tx = action.apply(tx)?;
                        tx.commit(bridge_ref).await
                    }
                })
                .await
                .map_err(|e| {
                    SqeError::with_code(
                        SqeErrorCode::ExecutionFailed,
                        format!("Failed to commit INSERT: {e}"),
                    )
                })?;
            self.after_commit(session, catalog.as_ref(), table_ident)
                .await;
            // The append's snapshot, for lineage (the OL `version` facet).
            // Inside a transaction it is the branch head, not `main`; COMMIT
            // makes it part of `main`'s history.
            let metadata = committed.metadata();
            return Ok(match written_ref {
                Some(branch) => metadata.snapshot_for_ref(&branch).map(|s| s.snapshot_id()),
                None => metadata.current_snapshot_id(),
            });
        }

        // Distinct partitions touched by the new files (dynamic overwrite).
        // `Struct` derives PartialEq/Eq/Hash; partition cardinality per write
        // is small, so a Vec + linear membership check is fine.
        let mut touched_partitions: Vec<iceberg::spec::Struct> = Vec::new();
        for f in &new_data_files {
            let p = f.partition().clone();
            if !touched_partitions.contains(&p) {
                touched_partitions.push(p);
            }
        }

        let borrowed = (&new_data_files, &touched_partitions, table_ident);
        let committed = self
            .commit_rewrite_with_retry(
                bridge.as_ref(),
                table_ident,
                "insert-overwrite",
                "INSERT OVERWRITE",
                move |fresh_table| {
                    let (new_data_files, touched_partitions, table_ident) = borrowed;
                    async move {
                        // Partitioned iff the *current* default spec has fields;
                        // read it from the reloaded snapshot, not from a table
                        // loaded before the retry.
                        let default_spec = fresh_table.metadata().default_partition_spec().clone();
                        let partitioned = !default_spec.fields().is_empty();
                        let all_old = self.collect_data_files(&fresh_table).await?;

                        let removed_data: Vec<DataFile> = if !partitioned {
                            all_old
                        } else {
                            // A live file written under an older partition spec
                            // has a partition struct with a different arity or
                            // field order, so it never equals a new file's
                            // struct and dynamic overwrite used to leave its
                            // rows next to the replacement ones (architecture
                            // review 502). Legacy-spec files are therefore
                            // treated as touched: full-replace semantics for
                            // the spec generations the writer cannot address
                            // partition-by-partition.
                            let legacy: Vec<&DataFile> = all_old
                                .iter()
                                .filter(|df| df.partition_spec_id() != default_spec.spec_id())
                                .collect();
                            if !legacy.is_empty() {
                                warn!(
                                    table = %table_ident,
                                    default_spec_id = default_spec.spec_id(),
                                    legacy_files = legacy.len(),
                                    legacy_spec_ids = ?distinct_spec_ids(
                                        &legacy.into_iter().cloned().collect::<Vec<_>>()
                                    ),
                                    "INSERT OVERWRITE: table holds files from an older \
                                     partition spec; replacing all of them (their partition \
                                     values cannot be compared against the new spec). Run \
                                     rewrite_data_files to normalise the layout."
                                );
                            }
                            all_old
                                .into_iter()
                                .filter(|df| {
                                    df.partition_spec_id() != default_spec.spec_id()
                                        || touched_partitions.contains(df.partition())
                                })
                                .collect()
                        };

                        // Nothing to replace and nothing to add: genuine no-op.
                        if removed_data.is_empty() && new_data_files.is_empty() {
                            info!(table = %table_ident, "INSERT OVERWRITE: no partitions touched and no new rows; no-op");
                            return Ok(None);
                        }

                        // Drop position-delete files whose data files are all being
                        // removed, in the same atomic swap (#376).
                        let removed_data_count = removed_data.len();
                        let removed_spec_ids = distinct_spec_ids(&removed_data);
                        let files_to_remove = self
                            .extend_with_superseded_deletes(&fresh_table, removed_data)
                            .await?;

                        info!(
                            table = %table_ident,
                            partitioned,
                            default_spec_id = default_spec.spec_id(),
                            new_files = new_data_files.len(),
                            removed_data = removed_data_count,
                            spec_ids = ?removed_spec_ids,
                            "INSERT OVERWRITE: committing atomic swap"
                        );

                        Ok(Some(RewriteAttempt {
                            add: new_data_files.clone(),
                            remove: files_to_remove,
                            cleanup: None,
                            value: (),
                        }))
                    }
                },
            )
            .await?;

        if committed.is_some() {
            info!(table = %table_ident, "INSERT OVERWRITE committed successfully");
            self.after_commit(session, catalog.as_ref(), table_ident)
                .await;
        } else {
            self.commit_empty_snapshot(session, catalog, table_ident)
                .await?;
        }
        // The rewrite helper does not hand back the committed table; lineage
        // records no snapshot for an INSERT OVERWRITE.
        Ok(None)
    }

    /// Extend an about-to-be-removed set of data files with the position-delete
    /// files those data files fully supersede, so a copy-on-write rewrite drops
    /// dangling delete-file debris in the same commit (#376). This is the same
    /// cleanup the compaction path performs (`maintenance.rs`).
    ///
    /// Only position deletes whose referenced data file is entirely within
    /// `removed_data` are added. Equality deletes (which apply by value +
    /// sequence number, not by data-file path) and position deletes that still
    /// cover a surviving data file are left untouched: removing either could
    /// resurrect rows in files this rewrite keeps.
    async fn extend_with_superseded_deletes(
        &self,
        table: &IcebergTable,
        removed_data: Vec<DataFile>,
    ) -> sqe_core::Result<Vec<DataFile>> {
        use std::collections::HashSet;
        let removed_paths: HashSet<String> = removed_data
            .iter()
            .map(|d| d.file_path().to_string())
            .collect();
        let live_deletes = sqe_compaction::collect_live_delete_files(table).await?;
        let covered = sqe_compaction::covered_position_deletes(&removed_paths, &live_deletes);
        Ok(removed_data.into_iter().chain(covered).collect())
    }

    /// Collect all current DataFile objects from the table's manifest entries.
    ///
    /// Reads the current snapshot's manifest list, loads each manifest, and
    /// collects all data file entries that are Added or Existing (not Deleted).
    ///
    /// Routes reads through `Table::object_cache()` so warm CoW operations
    /// avoid redundant S3 GETs. Cold reads are parallelised with
    /// `buffer_unordered` at `config.catalog.manifest_concurrency`.
    async fn collect_data_files(&self, table: &IcebergTable) -> sqe_core::Result<Vec<DataFile>> {
        let metadata_ref = table.metadata_ref();
        let snapshot = match metadata_ref.current_snapshot() {
            Some(s) => s,
            None => return Ok(vec![]), // no snapshot = empty table
        };

        let cache = table.object_cache();
        let manifest_list = cache
            .get_manifest_list(snapshot, &metadata_ref)
            .await
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to load manifest list: {e}")))?;

        let concurrency = self.config.catalog.manifest_concurrency.max(1);
        let manifests: Vec<Arc<iceberg::spec::Manifest>> =
            futures::stream::iter(manifest_list.entries().iter().cloned())
                .map(|mf| {
                    let cache = cache.clone();
                    async move { cache.get_manifest(&mf).await }
                })
                .buffer_unordered(concurrency)
                .try_collect()
                .await
                .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to load manifest: {e}")))?;

        let data_files = manifests
            .into_iter()
            .flat_map(|manifest| {
                manifest
                    .entries()
                    .iter()
                    .filter(|entry| {
                        // Only include live data files (Added or Existing), skip Deleted
                        entry.status() != ManifestStatus::Deleted
                            && entry.data_file().content_type() == DataContentType::Data
                    })
                    .map(|entry| entry.data_file().clone())
                    .collect::<Vec<_>>()
            })
            .collect();

        Ok(data_files)
    }

    /// Read all RecordBatches from a Parquet data file using the table's FileIO.
    ///
    /// Uses iceberg-rust's scan infrastructure to read a single file via the
    /// table's already-configured FileIO (which handles S3 credentials, region, etc.).
    /// Read one Iceberg data file into memory as `RecordBatch`es.
    ///
    /// When `track` is true the copy-on-write decode is registered against the
    /// query memory pool (Layer A, write-path memory safety): the compressed
    /// file bytes and the decoded Arrow batches are both reserved, so a wide
    /// file decompressing to several GB of Arrow fails this one query with a
    /// typed `ResourceExhausted` instead of OOM-killing the coordinator. The
    /// peak residency is here, during decode, where both reservations are live;
    /// they release when this function returns. Callers that then accumulate
    /// the returned batches keep their own tracked buffer alive for that.
    ///
    /// `handle_merge` passes `track = false` because it pushes every returned
    /// batch into its own `merge-target-buffer`, and double-registering the
    /// same bytes would overstate the reservation.
    async fn read_parquet_via_table(
        &self,
        table: &IcebergTable,
        file_path: &str,
        ctx: &DFSessionContext,
        track: bool,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let pool = if track && self.config.query.write_buffer_tracking {
            Some(ctx.runtime_env().memory_pool.clone())
        } else {
            None
        };

        let file_io = table.file_io();
        let input = file_io
            .new_input(file_path)
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to open file '{file_path}': {e}")))?;

        let input_file = input
            .read()
            .await
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to read file '{file_path}': {e}")))?;

        // Reserve the compressed bytes for the lifetime of the decode below.
        // Dropped when this function returns (on success or via `?`).
        let _file_bytes_res = if let Some(p) = pool.as_ref() {
            let mut r = WriteReservation::new(p, "cow-file-bytes");
            r.try_grow(input_file.len())?;
            Some(r)
        } else {
            None
        };

        let reader = parquet::arrow::arrow_reader::ArrowReaderBuilder::try_new(input_file)
            .map_err(|e| {
                SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Failed to create Parquet reader for '{file_path}': {e}"
                ))
            })?;

        let reader = reader.build().map_err(|e| {
            SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                "Failed to build Parquet reader for '{file_path}': {e}"
            ))
        })?;

        let batches: Vec<RecordBatch> = if let Some(p) = pool.as_ref() {
            // Reserve each decoded batch as it is produced so an oversized file
            // is denied mid-decode rather than fully materialised first.
            let mut buf = TrackedBatchBuffer::new(p, "cow-decode-buffer");
            for item in reader {
                let batch = item.map_err(|e| {
                    SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to read Parquet file '{file_path}': {e}"))
                })?;
                buf.push(batch)?;
            }
            buf.into_inner()
        } else {
            reader
                .into_iter()
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| {
                    SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to read Parquet file '{file_path}': {e}"))
                })?
        };

        Ok(batches)
    }

    /// Plan a snapshot-pinned, delete-aware read for a DML rewrite (#371).
    ///
    /// `read_parquet_via_table` decodes a data file's raw bytes, which
    /// silently resurrects rows already removed by position/equality delete
    /// files: a MoR DELETE followed by a CoW UPDATE/DELETE/MERGE rewrote the
    /// deleted rows back into the table. This plan routes per-file rewrite
    /// reads through the Iceberg scan machinery instead, so every file's
    /// applicable delete files are applied during the read.
    ///
    /// Plan once per commit attempt, right after each `collect_data_files`
    /// on the same loaded table, so the task set matches the snapshot whose
    /// files the rewrite deletes.
    async fn plan_delete_aware_read(
        &self,
        table: &IcebergTable,
    ) -> sqe_core::Result<DeleteAwareReadPlan> {
        // V3: also selects the row-lineage columns (see rewrite_scan_builder).
        let scan = sqe_compaction::rewrite::rewrite_scan_builder(table).build().map_err(|e| {
            SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to build rewrite read scan: {e}"))
        })?;
        let tasks: Vec<iceberg::scan::FileScanTask> = scan
            .plan_files()
            .await
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to plan rewrite read: {e}")))?
            .try_collect()
            .await
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to plan rewrite read: {e}")))?;
        let mut tasks_by_path: std::collections::HashMap<String, Vec<iceberg::scan::FileScanTask>> =
            std::collections::HashMap::new();
        for task in tasks {
            tasks_by_path
                .entry(task.data_file_path().to_string())
                .or_default()
                .push(task);
        }
        Ok(DeleteAwareReadPlan {
            scan,
            tasks_by_path,
        })
    }

    /// Read one data file with its delete files applied, for CoW/MoR
    /// rewrites. Memory-tracking contract matches `read_parquet_via_table`:
    /// with `track` the decoded batches are reserved against the query pool
    /// while buffered here; callers that re-accumulate pass `track = false`.
    async fn read_data_file_applying_deletes(
        &self,
        plan: &DeleteAwareReadPlan,
        file_path: &str,
        ctx: &DFSessionContext,
        track: bool,
    ) -> sqe_core::Result<Vec<RecordBatch>> {
        let Some(tasks) = plan.tasks_by_path.get(file_path) else {
            // The file came from `collect_data_files` but is absent from the
            // scan plan's `tasks_by_path`. That should be unreachable when both
            // are derived from the same table load, but if a storage backend
            // normalises `data_file_path` differently between the manifest
            // entry and the scan task, silently raw-reading here would drop the
            // file's delete files and resurrect deleted rows. Fail loud instead
            // (see !576 review): a wrong DML result is worse than an error.
            return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                "delete-aware read: data file '{file_path}' is missing from the \
                 scan plan; refusing to read it without its delete files (this \
                 indicates a data-file path mismatch between the manifest and \
                 the scan planner)"
            )));
        };
        let stream: iceberg::scan::FileScanTaskStream =
            Box::pin(futures::stream::iter(tasks.clone().into_iter().map(Ok)));
        let result = plan
            .scan
            .read_tasks_to_arrow_with_metrics(stream)
            .map_err(|e| {
                SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to read data file '{file_path}': {e}"))
            })?;
        let mut batch_stream = result.stream();

        let pool = if track && self.config.query.write_buffer_tracking {
            Some(ctx.runtime_env().memory_pool.clone())
        } else {
            None
        };
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut buf = pool
            .as_ref()
            .map(|p| TrackedBatchBuffer::new(p, "cow-decode-buffer"));
        while let Some(item) = batch_stream.next().await {
            let batch = item.map_err(|e| {
                SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to read data file '{file_path}': {e}"))
            })?;
            if batch.num_rows() == 0 {
                continue;
            }
            // V3: plain longs for the row-lineage columns (no-op otherwise).
            let batch = sqe_compaction::writer::decode_lineage_columns(batch)?;
            match buf.as_mut() {
                Some(b) => b.push(batch)?,
                None => batches.push(batch),
            }
        }
        Ok(match buf {
            Some(b) => b.into_inner(),
            None => batches,
        })
    }

    /// Evaluate a WHERE clause against a RecordBatch and return rows that do NOT match.
    /// Used for DELETE: we keep the rows that don't match the WHERE predicate.
    ///
    /// `joins_sql` is a concatenation of `LEFT JOIN ...` clauses produced by
    /// [`Self::lift_in_subqueries`] and is spliced into the outer SELECT's
    /// FROM clause immediately after the aliased target. Pass an empty string
    /// when no lifted joins are needed.
    ///
    /// `predicates` carries the row-filter and column-mask SQL derived from
    /// the configured PolicyEnforcer. The row filter is ANDed onto the user's
    /// WHERE so DELETE only removes rows the policy admits, and masked
    /// columns are exposed via a wrapping subquery so any WHERE reference
    /// to a masked column sees the masked value.
    #[allow(clippy::too_many_arguments)]
    async fn filter_batch_negate(
        &self,
        ctx: &DFSessionContext,
        session: &Session,
        batch: &RecordBatch,
        where_sql: &str,
        joins_sql: &str,
        table_ident: &TableIdent,
        predicates: &sqe_policy::write_predicates::WritePolicyPredicates,
    ) -> sqe_core::Result<RecordBatch> {
        let matched = self
            .filter_batch_match(
                ctx,
                session,
                batch,
                where_sql,
                joins_sql,
                table_ident,
                predicates,
            )
            .await?;
        // Keep the rows that do not match. The mask has no NULLs (COALESCE).
        let negated = arrow::compute::not(&matched).map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("Failed to negate WHERE mask: {e}"),
            )
        })?;

        // Apply the mask to the original batch
        filter_record_batch(batch, &negated).map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("Failed to filter batch: {e}"),
            )
        })
    }

    /// Evaluate a WHERE clause against a RecordBatch and return a BooleanArray indicating
    /// which rows MATCH the predicate (i.e., rows to be deleted in a MoR DELETE).
    ///
    /// Unlike `filter_batch_negate`, this returns the raw match mask rather than the
    /// filtered batch, so the caller can record which row positions matched.
    ///
    /// `joins_sql` carries the `LEFT JOIN ...` clauses produced by
    /// [`Self::lift_in_subqueries`]; see `filter_batch_negate` for details.
    ///
    /// `predicates` augments the user's WHERE with the policy row filter and
    /// wraps masked columns so the predicate evaluates against masked values.
    #[allow(clippy::too_many_arguments)]
    async fn filter_batch_match(
        &self,
        ctx: &DFSessionContext,
        session: &Session,
        batch: &RecordBatch,
        where_sql: &str,
        joins_sql: &str,
        table_ident: &TableIdent,
        predicates: &sqe_policy::write_predicates::WritePolicyPredicates,
    ) -> sqe_core::Result<arrow_array::BooleanArray> {
        use arrow_array::BooleanArray;

        if batch.num_rows() == 0 {
            return Ok(BooleanArray::from(Vec::<bool>::new()));
        }
        refuse_internal_policy_aliases("WHERE", [where_sql])?;
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        let pos = policy_pos_alias(&nonce);
        let positioned = with_row_position(batch, &pos)?;
        // Scratch table with a per-call unique name, deregistered on drop (509).
        let scratch = ScratchTable::register(ctx, &positioned)?;
        let orig_name = table_ident.name();

        let augmented_where =
            augment_where_with_row_filter(where_sql, predicates, orig_name, &nonce);
        let policy_from = build_policy_from_clause(
            ctx,
            scratch.qualified(),
            orig_name,
            &positioned.schema(),
            predicates,
            &nonce,
            false,
        )
        .await?;
        let from_clause = &policy_from.sql;

        // Alias the scratch table to the original target name so correlated
        // subqueries inside WHERE can reference `tablename.col`.
        // TRUE-only: a NULL verdict neither deletes the row nor reports it.
        // The predicate is a real WHERE, not a projected boolean: DataFusion
        // decorrelates EXISTS / IN subqueries only in a Filter, so in the
        // SELECT list a correlated EXISTS failed to plan. The matched row
        // positions come back and become the mask below.
        let eval_sql = format!(
            "SELECT \"{orig_name}\".\"{pos}\" FROM {from_clause}{joins_sql} \
             WHERE COALESCE(CAST(({augmented_where}) AS BOOLEAN), FALSE)"
        );
        let df = sqe_catalog::file_tvf_prepare::plan_sql(ctx, &eval_sql)
            .await
            .map_err(|e| {
                // Planning fails on the user's predicate (an unknown column,
                // a type error): keep DataFusion's code, a client error,
                // rather than reporting it as an engine failure.
                let message = format!("Failed to evaluate WHERE clause: {e}");
                SqeError::with_code(SqeError::from(e).error_code(), message)
            })?;
        let df = self.enforce_dml_eval(ctx, session, df).await?;
        let result_batches: Vec<RecordBatch> = df.collect().await.map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("Failed to collect WHERE evaluation: {e}"),
            )
        })?;
        drop(scratch);

        mask_from_positions(&result_batches, batch.num_rows())
    }

    /// Apply UPDATE SET assignments to a RecordBatch: evaluates `where_sql`
    /// with [`Self::filter_batch_match`], then [`Self::apply_update_masked`].
    /// The write paths compute the mask themselves; the unit tests use this.
    ///
    /// `in_subquery_joins` carries the `LEFT JOIN ...` clauses produced by
    /// [`Self::lift_in_subqueries`]. Pass an empty string when no lifted joins
    /// are needed.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    async fn apply_update(
        &self,
        ctx: &DFSessionContext,
        session: &Session,
        batch: &RecordBatch,
        assignments: &[sqlparser::ast::Assignment],
        where_sql: &str,
        in_subquery_joins: &str,
        table_ident: &TableIdent,
        predicates: &sqe_policy::write_predicates::WritePolicyPredicates,
    ) -> sqe_core::Result<RecordBatch> {
        let mask = self
            .filter_batch_match(
                ctx,
                session,
                batch,
                where_sql,
                in_subquery_joins,
                table_ident,
                predicates,
            )
            .await?;
        self.apply_update_masked(
            ctx,
            session,
            batch,
            assignments,
            &mask,
            table_ident,
            predicates,
        )
        .await
    }

    /// [`Self::apply_update`] for a batch whose WHERE verdict is already known:
    /// `mask` comes from [`Self::filter_batch_match`] (row filter included),
    /// and the CASE expressions read it as a column. The WHERE itself never
    /// lands in the projection, where a correlated EXISTS cannot be planned.
    #[allow(clippy::too_many_arguments)]
    async fn apply_update_masked(
        &self,
        ctx: &DFSessionContext,
        session: &Session,
        batch: &RecordBatch,
        assignments: &[sqlparser::ast::Assignment],
        mask: &arrow_array::BooleanArray,
        table_ident: &TableIdent,
        predicates: &sqe_policy::write_predicates::WritePolicyPredicates,
    ) -> sqe_core::Result<RecordBatch> {
        if batch.num_rows() == 0 {
            return Ok(batch.clone());
        }
        let raw_nonce = uuid::Uuid::new_v4().simple().to_string();
        let pos = policy_pos_alias(&raw_nonce);
        let matched = policy_match_alias(&raw_nonce);
        let positioned = with_match_column(&with_row_position(batch, &pos)?, &matched, mask)?;
        // Scratch table with a per-call unique name, deregistered on drop (509).
        let scratch = ScratchTable::register(ctx, &positioned)?;
        let orig_name = table_ident.name();

        // Best-effort decorrelation of any `ScalarSubquery` nodes in the SET
        // expressions. DataFusion's physical planner cannot compile scalar
        // subqueries that survive inside a CASE WHEN ... THEN (subquery) ELSE
        // col END projection, so we rewrite recognised correlated-equality
        // shapes into LEFT JOINs at the outer FROM. Shapes we don't recognise
        // are left alone and will surface DataFusion's original error: no
        // change in behaviour for them.
        let (decorrelated, extra_joins) = decorrelate_scalar_subqueries(assignments, orig_name);
        let mut assignment_map = std::collections::HashMap::new();
        for d in &decorrelated {
            assignment_map.insert(d.col_name.clone(), d.expr_sql.clone());
        }

        // The raw and admit aliases are internal: user SQL naming them is
        // refused outright (the per-call nonce below already makes them
        // unguessable).
        refuse_internal_policy_aliases("UPDATE", assignment_map.values().map(String::as_str))?;

        // The WHERE verdict, row filter included (see `filter_batch_match`).
        let augmented_where = format!("\"{orig_name}\".\"{matched}\"");

        // Build SELECT with CASE expressions for assigned columns. A column
        // the caller reads through a mask or the row-filter guard needs
        // special handling: the ELSE branch must reference the raw alias so
        // unchanged rows (hidden ones included) keep their stored values on
        // disk. The policy subquery exposes a nonce-suffixed raw alias for
        // every such column next to the masked / guarded projection.
        let row_filtered = predicates.row_filter_sql.is_some();
        let columns: Vec<String> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| {
                let col = f.name().clone();
                let via_policy = predicates.column_mask_sqls.contains_key(&col) || row_filtered;
                let else_ref = if via_policy {
                    format!("\"{}\"", policy_raw_alias(&col, &raw_nonce))
                } else {
                    format!("\"{col}\"")
                };
                if let Some(expr) = assignment_map.get(&col) {
                    format!(
                        "CASE WHEN ({augmented_where}) THEN ({expr}) ELSE {else_ref} END AS \"{col}\""
                    )
                } else if col == iceberg::metadata_columns::RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER {
                    // V3 row lineage: an updated row keeps `_row_id` but its
                    // `_last_updated_sequence_number` is nulled so it inherits
                    // the new file's sequence number (spec, Row Lineage).
                    format!(
                        "CASE WHEN ({augmented_where}) THEN CAST(NULL AS BIGINT) ELSE {else_ref} END AS \"{col}\""
                    )
                } else if via_policy {
                    format!("{else_ref} AS \"{col}\"")
                } else {
                    format!("\"{col}\"")
                }
            })
            .collect();
        // WITH CHECK (as for INSERT, #729): flag the rows this UPDATE changes
        // so their new values can be held to the caller's row filter below.
        let mut columns = columns;
        if predicates.row_filter_sql.is_some() {
            columns.push(format!(
                "CAST(({augmented_where}) AS BOOLEAN) AS \"{UPDATE_CHANGED_COLUMN}\""
            ));
        }

        // Alias the scratch table back to the UPDATE target's original name so
        // correlated subqueries inside the SET expression can reference it.
        // e.g. `SET x = (SELECT ... WHERE ... = holding_summary.hs_ca_id)` needs
        // `holding_summary` to be in scope; without the alias DataFusion only
        // sees `__sqe_dml_<uuid>` and fails to resolve the correlation.
        //
        // `extra_joins` from the decorrelator above provide the `__corrN.__val`
        // columns substituted into the SET expressions. The WHERE's own joins
        // (lifted IN subqueries) are not needed: its verdict is a column.
        let joins_sql = if extra_joins.is_empty() {
            String::new()
        } else {
            format!(" {}", extra_joins.join(" "))
        };
        let policy_from = build_policy_from_clause(
            ctx,
            scratch.qualified(),
            orig_name,
            &positioned.schema(),
            predicates,
            &raw_nonce,
            true,
        )
        .await?;
        let from_clause = &policy_from.sql;
        // The joins reorder rows; ORDER BY the row position so the output
        // lines up with `batch` (the MoR caller filters it by position).
        let select_sql = format!(
            "SELECT {cols} FROM {from_clause}{joins} ORDER BY \"{orig_name}\".\"{pos}\"",
            cols = columns.join(", "),
            joins = joins_sql,
        );
        let df = sqe_catalog::file_tvf_prepare::plan_sql(ctx, &select_sql)
            .await
            .map_err(|e| {
                SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Failed to evaluate UPDATE: {e}"),
                )
            })?;
        let df = self.enforce_dml_eval(ctx, session, df).await?;
        let result_batches: Vec<RecordBatch> = df.collect().await.map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("Failed to collect UPDATE results: {e}"),
            )
        })?;
        drop(scratch);

        let Some(out) = concat_aligned(result_batches, batch.num_rows(), "UPDATE evaluation")?
        else {
            return Ok(batch.clone());
        };
        let Some(changed_idx) = out.schema().index_of(UPDATE_CHANGED_COLUMN).ok() else {
            return Ok(out);
        };
        let changed = out
            .column(changed_idx)
            .as_any()
            .downcast_ref::<arrow_array::BooleanArray>()
            .ok_or_else(|| SqeError::with_code(SqeErrorCode::ExecutionFailed, "UPDATE change flag is not boolean"))?
            .clone();
        let mut out = out;
        out.remove_column(changed_idx);
        let updated = filter_record_batch(&out, &changed)
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to filter updated rows: {e}")))?;
        // Row filter only: an unassigned restricted column legitimately
        // carries its stored value through an UPDATE.
        let row_filter_only = sqe_policy::write_predicates::WritePolicyPredicates {
            row_filter_sql: predicates.row_filter_sql.clone(),
            column_mask_sqls: Default::default(),
            mask_udfs: Vec::new(),
        };
        check_batch_within_policy(ctx, &updated, table_ident, &row_filter_only).await?;
        Ok(out)
    }


    /// Lift every `IN (subquery)` in `where_sql` into a LEFT JOIN over a
    /// pre-materialised DISTINCT keyset.
    ///
    /// Replaces the old literal-inlining rewriter. The old rewriter materialised
    /// each subquery into an `IN (v1, v2, ...)` or OR-of-ANDs list, producing
    /// O(N) plan text for N matching rows. TPC-E SF10 at 34,496 tuples crashed
    /// the coordinator with a stack overflow (see the regression test at
    /// `tests/in_subquery_or_stack_overflow.rs` for the failure mode).
    ///
    /// The new approach:
    ///
    /// 1. Execute each subquery once, projecting its columns as `__col0..__colK`
    ///    plus a constant `TRUE AS __matched` column, with NULL rows dropped and
    ///    DISTINCT applied.
    /// 2. Register the result as a scratch `MemTable` named `__sqe_in_subq_<id>`
    ///    where `<id>` is a process-global monotonic counter.
    /// 3. Emit a `LEFT JOIN` clause against the scratch table on the LHS columns.
    /// 4. Replace the original `IN (subquery)` node with
    ///    `COALESCE("__sq<alias_id>"."__matched", FALSE)`, wrapped in `NOT` for
    ///    `NOT IN`.
    ///
    /// Returns:
    /// - The rewritten WHERE string (O(1) in subquery cardinality).
    /// - A concatenated JOIN clause string to append to the outer SELECT's FROM.
    /// - An RAII guard that deregisters every scratch table on drop.
    ///
    /// Fast path: if `where_sql` contains no `SELECT` token, returns
    /// `(where_sql.to_string(), "", empty_guard)` with zero overhead. Matches
    /// the fast-path behaviour of the old rewriter.
    ///
    /// NULL semantics: rows where any matcher column is NULL are dropped from
    /// the scratch keyset, and outer rows with NULL in matcher columns do not
    /// match. This preserves the behaviour of the old rewriter (which skipped
    /// NULL subquery rows at the Rust level) and is a deliberate deviation from
    /// strict SQL `IN`/`NOT IN` semantics in the presence of NULLs.
    async fn lift_in_subqueries(
        &self,
        session: &Session,
        where_sql: &str,
        ctx: &DFSessionContext,
    ) -> sqe_core::Result<(String, String, InSubqueryCleanup)> {
        // #731: the keyset materialiser is a SELECT the user wrote; run it
        // through the same enforcer as INSERT/MERGE sources so a row filter
        // on the subquery's table cannot be probed via DELETE ... WHERE IN.
        let enforce = self
            .policy_enforcer
            .as_deref()
            .map(|enf| (enf, &session.user));
        lift_in_subqueries_enforced(where_sql, ctx, enforce).await
    }

    /// Refuse a statement that replaces `table`'s whole contents (INSERT
    /// OVERWRITE, CREATE OR REPLACE ... AS SELECT) when a row filter governs
    /// the caller on it. Follows the PostgreSQL RLS model: a whole-table
    /// replace is a bulk delete, and a caller may only delete rows they can
    /// see. Column masks and restrictions hide values, not rows, so they do
    /// not block a replace (dbt's `table` materialization relies on this).
    async fn refuse_replace_under_policy(
        &self,
        session: &Session,
        qualifier: Option<String>,
        table_ident: &TableIdent,
        table: &IcebergTable,
        what: &str,
    ) -> sqe_core::Result<()> {
        if self.policy_enforcer.is_none() {
            return Ok(());
        }
        let schema = Arc::new(
            iceberg::arrow::schema_to_arrow_schema(table.metadata().current_schema()).map_err(
                |e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to derive target Arrow schema: {e}")),
            )?,
        );
        let predicates = self
            .compute_write_predicates(session, qualifier, table_ident, schema, &mut None)
            .await?;
        if predicates.row_filter_sql.is_none() {
            return Ok(());
        }
        Err(SqeError::with_code(
            SqeErrorCode::AccessDenied,
            format!(
                "write to {table_ident} violates row-level security policy: \
                 {what} would remove rows hidden from this user"
            ),
        ))
    }

    /// PostgreSQL RLS `WITH CHECK` for appends (#729): a caller whose SELECT
    /// on `table` is row-filtered may not insert rows that filter would hide,
    /// nor non-NULL values into a column restricted (nullified) for them.
    /// Wraps `stream` so the first offending batch fails the statement before
    /// anything is committed. No enforcer or no target policy: pass-through.
    async fn with_check_guard(
        &self,
        session: &Session,
        ctx: &DFSessionContext,
        qualifier: Option<String>,
        table_ident: &TableIdent,
        table: &IcebergTable,
        stream: datafusion::execution::SendableRecordBatchStream,
    ) -> sqe_core::Result<datafusion::execution::SendableRecordBatchStream> {
        if self.policy_enforcer.is_none() {
            return Ok(stream);
        }
        let target_schema = Arc::new(
            iceberg::arrow::schema_to_arrow_schema(table.metadata().current_schema()).map_err(
                |e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to derive target Arrow schema: {e}")),
            )?,
        );
        let predicates = self
            .compute_write_predicates(session, qualifier, table_ident, target_schema, &mut None)
            .await?;
        if predicates.is_empty() {
            return Ok(stream);
        }
        Ok(checked_stream(ctx, table_ident, predicates, stream))
    }
}

/// Wrap `stream` so every batch passes [`check_batch_within_policy`].
fn checked_stream(
    ctx: &DFSessionContext,
    table_ident: &TableIdent,
    predicates: sqe_policy::write_predicates::WritePolicyPredicates,
    stream: datafusion::execution::SendableRecordBatchStream,
) -> datafusion::execution::SendableRecordBatchStream {
    let shared = Arc::new((ctx.clone(), table_ident.clone(), predicates));
    let schema = stream.schema();
    let checked = stream.and_then(move |batch| {
        let shared = shared.clone();
        async move {
            let (ctx, ident, predicates) = &*shared;
            check_batch_within_policy(ctx, &batch, ident, predicates)
                .await
                .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;
            Ok(batch)
        }
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, checked))
}

/// Refuse `batch` if any row falls outside the caller's row filter on the
/// target, or sets a restricted (nullified) column to a non-NULL value.
/// Row-filter evaluation reuses the DML scratch-table evaluator; the filter
/// runs over the RAW incoming values (masks do not gate writes, as in
/// PostgreSQL).
pub(crate) async fn check_batch_within_policy(
    ctx: &DFSessionContext,
    batch: &RecordBatch,
    table_ident: &TableIdent,
    predicates: &sqe_policy::write_predicates::WritePolicyPredicates,
) -> sqe_core::Result<()> {
    use arrow_array::Array as _;
    use datafusion::arrow::array::Int64Array;

    let denied = |what: String| {
        SqeError::with_code(
            SqeErrorCode::AccessDenied,
            format!("write to {table_ident} violates row-level security policy: {what}"),
        )
    };

    for (col, mask_sql) in &predicates.column_mask_sqls {
        let upper = mask_sql.trim().to_ascii_uppercase();
        let is_nullify = upper == "NULL" || upper.starts_with("CAST(NULL ");
        if !is_nullify {
            continue;
        }
        if let Some(array) = batch.column_by_name(col) {
            if array.null_count() < array.len() {
                return Err(denied(format!("column `{col}` is restricted for this user")));
            }
        }
    }

    let Some(rf) = &predicates.row_filter_sql else {
        return Ok(());
    };
    let scratch = ScratchTable::register(ctx, batch)?;
    let eval_sql = format!(
        "SELECT CAST(COUNT(*) AS BIGINT) FROM {scratch} AS \"{name}\" \
         WHERE NOT COALESCE(CAST(({rf}) AS BOOLEAN), FALSE)",
        scratch = scratch.qualified(),
        name = table_ident.name(),
    );
    let batches = sqe_catalog::file_tvf_prepare::plan_sql(ctx, &eval_sql)
        .await
        .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("WITH CHECK evaluation failed: {e}")))?
        .collect()
        .await
        .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("WITH CHECK evaluation failed: {e}")))?;
    drop(scratch);
    let outside = batches
        .first()
        .and_then(|b| b.column(0).as_any().downcast_ref::<Int64Array>())
        .filter(|a| a.len() == 1)
        .map(|a| a.value(0))
        .unwrap_or(0);
    if outside > 0 {
        return Err(denied(format!("{outside} row(s) fall outside the caller's row filter")));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Free-function form of the IN-subquery lifter.
//
// `WriteHandler::lift_in_subqueries` is a thin shim that delegates here. The
// method has no `self` dependencies; keeping the implementation free-standing
// lets integration tests drive it directly without constructing a full
// `SqeConfig` + `WriteHandler`.
// ---------------------------------------------------------------------------

/// See [`WriteHandler::lift_in_subqueries`] for semantics. Exposed for the
/// integration test in `tests/in_subquery_view_rewrite.rs`.
#[doc(hidden)]
pub async fn lift_in_subqueries(
    where_sql: &str,
    ctx: &DFSessionContext,
) -> sqe_core::Result<(String, String, InSubqueryCleanup)> {
    lift_in_subqueries_enforced(where_sql, ctx, None).await
}

/// [`lift_in_subqueries`] with the keyset SELECT run through `enforce`
/// (enforcer + user) before it is materialised (#731).
async fn lift_in_subqueries_enforced(
    where_sql: &str,
    ctx: &DFSessionContext,
    enforce: Option<(&dyn sqe_policy::PolicyEnforcer, &sqe_core::SessionUser)>,
) -> sqe_core::Result<(String, String, InSubqueryCleanup)> {
    use datafusion::datasource::MemTable;
    use sqlparser::ast::SetExpr;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    // Fast path: most WHERE clauses don't contain subqueries.
    if !where_sql.to_uppercase().contains("SELECT") {
        return Ok((
            where_sql.to_string(),
            String::new(),
            InSubqueryCleanup::empty(ctx),
        ));
    }

    // Parse the WHERE expression by wrapping it in a dummy SELECT.
    let dummy_sql = format!("SELECT * FROM __dummy WHERE {where_sql}");
    let mut stmts = Parser::parse_sql(&GenericDialect {}, &dummy_sql)
        .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("IN-subquery lift parse error: {e}")))?;

    let where_expr_opt = match stmts.first_mut() {
        Some(Statement::Query(q)) => match q.body.as_mut() {
            SetExpr::Select(sel) => sel.selection.take(),
            _ => {
                return Ok((
                    where_sql.to_string(),
                    String::new(),
                    InSubqueryCleanup::empty(ctx),
                ));
            }
        },
        _ => {
            return Ok((
                where_sql.to_string(),
                String::new(),
                InSubqueryCleanup::empty(ctx),
            ));
        }
    };

    let mut expr = match where_expr_opt {
        Some(e) => e,
        None => {
            return Ok((
                where_sql.to_string(),
                String::new(),
                InSubqueryCleanup::empty(ctx),
            ));
        }
    };

    // Walk the AST and replace every `InSubquery` node with a sentinel
    // identifier. The sentinel is a plain `Expr::Identifier` containing a
    // unique token; text-substitution at the end swaps each token for the
    // real COALESCE expression. Using a sentinel keeps the rewritten AST
    // depth O(1) in subquery cardinality and avoids the sqlparser-Display
    // trick that caused the old rewriter's stack overflow.
    let mut found: Vec<LiftedSubquery> = Vec::new();
    collect_and_sentinel_in_subqueries(&mut expr, &mut found);

    if found.is_empty() {
        return Ok((
            where_sql.to_string(),
            String::new(),
            InSubqueryCleanup::empty(ctx),
        ));
    }

    let mut joins: Vec<String> = Vec::with_capacity(found.len());
    let mut scratch_names: Vec<String> = Vec::with_capacity(found.len());
    let mut replacements: Vec<(String, String)> = Vec::with_capacity(found.len());

    for (alias_idx, lifted) in found.into_iter().enumerate() {
        let LiftedSubquery {
            lhs_cols,
            subquery_text,
            negated,
            sentinel,
        } = lifted;
        let num_cols = lhs_cols.len();

        // Preflight: get the subquery's output column names so we can alias
        // them positionally as __col0..__colN. Column names in the
        // subquery's projection may be arbitrary (e.g. `t.t_ca_id`); we do
        // not depend on them beyond this preflight.
        let preflight_sql = format!("SELECT * FROM ({subquery_text}) AS __sq");
        let pre_df = sqe_catalog::file_tvf_prepare::plan_sql(ctx, &preflight_sql)
            .await
            .map_err(|e| {
                SqeError::with_code(
                    SqeErrorCode::of_planning(&e),
                    format!("IN-subquery preflight failed for `{preflight_sql}`: {e}"),
                )
            })?;
        let subq_cols: Vec<String> = pre_df
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().to_string())
            .collect();
        drop(pre_df);

        if subq_cols.len() != num_cols {
            return Err(SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                format!(
                    "IN-subquery arity mismatch: LHS has {num_cols} column(s), \
                     subquery returns {} column(s)",
                    subq_cols.len()
                ),
            ));
        }

        // Build the scratch-materialiser SQL. Using `__sq."<name>"` avoids
        // ambiguity when the subquery contains joins whose output column
        // names collide; wrapping in `FROM ({subquery}) AS __sq` flattens
        // the projection to a single relation.
        let projections: Vec<String> = subq_cols
            .iter()
            .enumerate()
            .map(|(i, name)| {
                format!(
                    "\"__sq\".\"{esc_name}\" AS \"__col{i}\"",
                    esc_name = name.replace('"', "\"\""),
                )
            })
            .collect();
        let null_filters: Vec<String> = subq_cols
            .iter()
            .map(|name| {
                format!(
                    "\"__sq\".\"{esc_name}\" IS NOT NULL",
                    esc_name = name.replace('"', "\"\""),
                )
            })
            .collect();
        let materialiser_sql = format!(
            "SELECT DISTINCT {projs}, TRUE AS \"__matched\" \
                 FROM ({sub}) AS __sq \
                 WHERE {filters}",
            projs = projections.join(", "),
            sub = subquery_text,
            filters = null_filters.join(" AND "),
        );

        // Execute the materialiser and wrap its output into a MemTable.
        // The DataFrame's schema is taken before `collect()` consumes it so
        // we can build the MemTable even when the subquery returns zero
        // rows (in which case the scratch table has the right shape but no
        // data; every LEFT JOIN lookup misses and `COALESCE(..., FALSE)`
        // evaluates to FALSE — i.e. `IN (empty)` is FALSE and `NOT IN
        // (empty)` is TRUE, matching the old rewriter's behaviour).
        let mut mat_df = sqe_catalog::file_tvf_prepare::plan_sql(ctx, &materialiser_sql).await.map_err(|e| {
            SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("IN-subquery materialiser plan failed: {e}"))
        })?;
        // #731: the subquery is user SQL over policy-governed tables; apply
        // row filters / masks / restrictions exactly as a SELECT would.
        if let Some((enf, user)) = enforce {
            let (enforced, _summary) = enf
                .evaluate(
                    user,
                    &sqe_policy::TableScope::of(ctx),
                    mat_df.logical_plan().clone(),
                )
                .await?;
            mat_df = ctx.execute_logical_plan(enforced).await.map_err(|e| {
                SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("IN-subquery materialiser policy plan failed: {e}"))
            })?;
        }
        // The batches carry the analyzed types, which MemTable checks (#839).
        let schema: Arc<ArrowSchema> = Arc::new(
            sqe_catalog::file_tvf_prepare::analyzed_schema(ctx, mat_df.logical_plan())
                .map_err(SqeError::planning)?
                .as_arrow()
                .clone(),
        );
        let batches = mat_df.collect().await.map_err(|e| {
            SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("IN-subquery materialiser execution failed: {e}"))
        })?;

        let mem = MemTable::try_new(schema, vec![batches]).map_err(|e| {
            SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                "Failed to build MemTable for IN-subquery keyset: {e}"
            ))
        })?;

        // Register the scratch MemTable under the built-in `datafusion.public`
        // catalog/schema rather than the session's default. In production the
        // DML handler hands us a `SessionContext` whose default catalog is the
        // Iceberg catalog, whose `SchemaProvider` rejects `register_table` with
        // "schema provider does not support registering tables". The other
        // scratch-table call sites in this file (`ScratchTable::register`, used
        // by `filter_batch_negate`, `filter_batch_match`, `apply_update`) already
        // use this qualified path for the same reason — see commit 725a47c
        // "fix: register DML temp tables in datafusion catalog, not Iceberg
        // catalog". Keep register, JOIN reference, and deregister in lockstep
        // so the Drop impl on `InSubqueryCleanup` releases the same table it
        // registered.
        let counter_id = IN_SUBQUERY_COUNTER.fetch_add(1, Ordering::Relaxed);
        let scratch_name = format!("__sqe_in_subq_{counter_id}");
        let qualified_scratch = format!("datafusion.public.{scratch_name}");
        ctx.register_table(qualified_scratch.as_str(), Arc::new(mem))
            .map_err(|e| {
                SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Failed to register IN-subquery scratch MemTable: {e}"
                ))
            })?;
        scratch_names.push(qualified_scratch.clone());

        // Build the LEFT JOIN clause and the replacement expression text.
        // The per-statement alias `__sqN` is bounded by `found.len()` and
        // keeps the JOIN's ON clause readable in debug logs. The scratch
        // table is referenced through its fully-qualified catalog path to
        // match the registration above; a bare name would resolve against
        // the session's default catalog (Iceberg) and fail at plan time.
        let alias = format!("__sq{alias_idx}");
        let on_clauses: Vec<String> = (0..num_cols)
            .map(|i| format!("\"{alias}\".\"__col{i}\" = {lhs}", lhs = lhs_cols[i],))
            .collect();
        let join_clause = format!(
            " LEFT JOIN datafusion.public.\"{scratch_name}\" AS \"{alias}\" ON {on}",
            on = on_clauses.join(" AND "),
        );
        joins.push(join_clause);

        let coalesce_sql = format!("COALESCE(\"{alias}\".\"__matched\", FALSE)");
        let replacement = if negated {
            format!("(NOT {coalesce_sql})")
        } else {
            coalesce_sql
        };
        replacements.push((sentinel, replacement));
    }

    // Stringify the modified WHERE AST. Depth is O(1) in subquery
    // cardinality because every `InSubquery` node is now a single
    // `Expr::Identifier` sentinel.
    let mut rewritten = format!("{expr}");
    for (sentinel, replacement) in &replacements {
        rewritten = rewritten.replace(sentinel, replacement);
    }

    tracing::info!(
        original = %&where_sql[..where_sql.len().min(200)],
        rewritten = %&rewritten[..rewritten.len().min(200)],
        subquery_count = replacements.len(),
        "Lifted IN (subquery) into LEFT JOIN(s) for DML WHERE clause"
    );

    Ok((
        rewritten,
        joins.join(""),
        InSubqueryCleanup {
            ctx: ctx.clone(),
            scratch_tables: scratch_names,
        },
    ))
}

impl WriteHandler {
    fn format_version(&self) -> FormatVersion {
        match self.config.catalog.default_table_format_version {
            2 => FormatVersion::V2,
            1 => FormatVersion::V1,
            _ => FormatVersion::V3,
        }
    }

    /// Table-creation properties carrying the desired Iceberg format version.
    ///
    /// The reserved `format-version` property is a REST-catalog workaround:
    /// iceberg-rust's REST `create_table` does not translate
    /// `TableCreation.format_version` into the request, so the version is
    /// communicated via the property instead. Every non-REST catalog (Glue,
    /// S3 Tables, HMS, JDBC) reads `TableCreation.format_version` directly and
    /// REJECTS `format-version` as a reserved property
    /// (`Table properties should not contain reserved properties`). So we only
    /// emit the property for the REST backend; other backends rely solely on
    /// the `.format_version(...)` builder field.
    fn format_version_props(
        &self,
        format_version: FormatVersion,
    ) -> std::collections::HashMap<String, String> {
        format_version_props_for_backend(&self.config.catalog.backend, format_version)
    }

    /// Create a `SessionCatalogBridge` (which implements `iceberg::Catalog`)
    /// for the given session's write target.
    ///
    /// `target_warehouse` is the catalog qualifier of a 3-part target
    /// (`catalog.namespace.table`), or `None` for an unqualified target. When it
    /// names a non-default catalog and `catalog_discovery = polaris-auto` is on,
    /// the bridge is built against THAT catalog -- discovered via Polaris with the
    /// caller's bearer, mirroring the read path's `discover_catalog_provider` --
    /// instead of the configured default warehouse. Symmetric with the read
    /// path: an explicit catalog Polaris cannot resolve is an "unknown catalog"
    /// error, not a silent fall-through to the default warehouse.
    /// Resolve the typed [`SessionCatalog`] for a write target.
    ///
    /// `target_warehouse` is the catalog qualifier resolved from the table
    /// reference via [`resolve_target_catalog`]: `Some(w)` selects a
    /// discovered/non-default catalog; `None` (or the configured default)
    /// uses the session's default warehouse. Returns the concrete
    /// `Arc<SessionCatalog>` so the UPDATE/DELETE/MERGE handlers (which thread
    /// `Arc<SessionCatalog>`, not `dyn Catalog`) can load and commit against
    /// the right warehouse; [`Self::create_catalog_bridge`] wraps the same
    /// value as `dyn Catalog` for the INSERT/CTAS paths.
    async fn resolve_session_catalog(
        &self,
        session: &Session,
        target_warehouse: Option<&str>,
    ) -> sqe_core::Result<Arc<SessionCatalog>> {
        let configured = match (
            configured_write_target(&self.config, target_warehouse),
            &self.catalog_discovery,
        ) {
            (Some(name), Some(discovery)) => Some(
                discovery
                    .configured_session_catalog(
                        &name,
                        &self.config,
                        session,
                        self.table_cache.as_ref(),
                    )
                    .await
                    .ok_or_else(|| {
                        SqeError::Catalog(format!(
                            "Catalog '{name}' did not build for this session"
                        ))
                    })?,
            ),
            _ => None,
        };
        let session_catalog = match (configured, target_warehouse) {
            (Some(session_catalog), _) => session_catalog,
            (None, Some(warehouse))
                if warehouse != self.config.catalog.warehouse
                    && self.config.query.catalog_discovery
                        == sqe_core::config::CatalogDiscovery::PolarisAuto =>
            {
                let discovered = match &self.catalog_discovery {
                    Some(discovery) => {
                        discovery
                            .discover_session_catalog(
                                warehouse,
                                &self.config,
                                session,
                                self.table_cache.as_ref(),
                            )
                            .await
                    }
                    None => None,
                };
                discovered.ok_or_else(|| {
                    SqeError::Catalog(format!(
                        "Unknown catalog '{warehouse}': not resolvable via Polaris \
                         (nonexistent or not authorized for this user)"
                    ))
                })?
            }
            _ => Arc::new(
                SessionCatalog::for_session(
                    &self.config,
                    self.table_cache.clone(),
                    session.access_token().expose(),
                )
                .await?
                .into_write_catalog()
                .scoped_to(
                    session,
                    &default_write_catalog(&self.config, target_warehouse),
                )?,
            ),
        };

        // Warm up the REST catalog by listing namespaces. The RisingWave fork's
        // RestCatalog requires this initial API call to bootstrap its internal
        // session state before load_table works correctly.
        let _ = session_catalog.list_namespaces().await;

        Ok(session_catalog)
    }

    async fn create_catalog_bridge(
        &self,
        session: &Session,
        target_warehouse: Option<&str>,
    ) -> sqe_core::Result<Arc<dyn Catalog>> {
        Ok(self
            .resolve_session_catalog(session, target_warehouse)
            .await?
            .as_catalog())
    }
}

// ---------------------------------------------------------------------------
// IN-subquery view-lift: RAII cleanup + AST sentinelisation
// ---------------------------------------------------------------------------

/// Process-global monotonic counter for naming scratch MemTables registered
/// by [`WriteHandler::lift_in_subqueries`]. A plain atomic is sufficient:
/// DML statements across sessions never share scratch tables, and the counter
/// only has to guarantee distinctness, not ordering.
static IN_SUBQUERY_COUNTER: AtomicU64 = AtomicU64::new(0);

/// RAII handle that deregisters a set of scratch MemTables on drop.
///
/// Returned by [`WriteHandler::lift_in_subqueries`] and bound by the DML
/// handler so it outlives the per-batch SELECT loop. On drop, every
/// registered scratch table is deregistered from the session context.
///
/// `scratch_tables` stores the fully-qualified `datafusion.public.<name>`
/// path used at registration, so `deregister_table` resolves to the same
/// slot regardless of what the session's default catalog is (in production
/// that default is the Iceberg catalog).
///
/// Deregister errors are logged at `warn!` and swallowed: matches the
/// scratch-table cleanup behaviour of [`ScratchTable`] and
/// [`MergeScratchCleanup`] in this file.
#[doc(hidden)]
pub struct InSubqueryCleanup {
    ctx: DFSessionContext,
    /// Fully-qualified `datafusion.public.<scratch_name>` paths that Drop
    /// will deregister. Storing the qualified form (not the bare name)
    /// mirrors the registration path in `lift_in_subqueries`.
    scratch_tables: Vec<String>,
}

impl InSubqueryCleanup {
    /// Build a cleanup guard that holds no scratch tables. Used on fast-path
    /// returns from `lift_in_subqueries` where no subqueries were found.
    fn empty(ctx: &DFSessionContext) -> Self {
        Self {
            ctx: ctx.clone(),
            scratch_tables: Vec::new(),
        }
    }
}

impl Drop for InSubqueryCleanup {
    fn drop(&mut self) {
        for name in &self.scratch_tables {
            if let Err(e) = self.ctx.deregister_table(name.as_str()) {
                tracing::warn!(
                    table = %name,
                    error = %e,
                    "in-subquery scratch deregister failed"
                );
            }
        }
    }
}

/// RAII guard that deregisters MERGE scratch MemTables on drop.
///
/// MERGE writes register target and source RecordBatches as MemTables in
/// the shared session context. Two concurrent MERGEs in the same session
/// would clobber each other's registrations if the names were not unique
/// per invocation. The handler embeds a `Uuid::now_v7().simple()` suffix
/// into the scratch names; this guard ensures the registrations are
/// removed even if a `?` short-circuits the happy path.
struct MergeScratchCleanup {
    ctx: DFSessionContext,
    scratch_tables: Vec<String>,
}

impl MergeScratchCleanup {
    fn new(ctx: &DFSessionContext, scratch_tables: Vec<String>) -> Self {
        Self {
            ctx: ctx.clone(),
            scratch_tables,
        }
    }
}

impl Drop for MergeScratchCleanup {
    fn drop(&mut self) {
        for name in &self.scratch_tables {
            if let Err(e) = self.ctx.deregister_table(name.as_str()) {
                tracing::warn!(
                    table = %name,
                    error = %e,
                    "merge scratch deregister failed"
                );
            }
        }
    }
}

/// Prefix of every per-batch DML scratch MemTable (architecture review 509).
const DML_SCRATCH_PREFIX: &str = "__sqe_dml_";

/// RAII guard for one per-batch DML evaluator scratch table.
///
/// `filter_batch_negate`, `filter_batch_match` and `apply_update` register the
/// batch under evaluation as a `MemTable` in the shared session context and
/// run a generated SELECT against it. They used to register fixed names
/// (`__delete_<table>`, `__update_<table>`, ...) and deregister only on the
/// success path: a planning or collect error left the whole batch pinned in
/// the per-user context until the next DML on the same table overwrote it,
/// and two concurrent statements on one table raced on the same name.
///
/// `register` names the table `__sqe_dml_<uuid>` so concurrent evaluations
/// never collide, and the guard deregisters on drop (reusing
/// [`MergeScratchCleanup`]) so every `?` between register and result releases
/// the batch.
struct ScratchTable {
    qualified: String,
    _cleanup: MergeScratchCleanup,
}

impl ScratchTable {
    /// Register `batch` as a single-partition MemTable under a fresh
    /// `datafusion.public.__sqe_dml_<uuid>` name.
    fn register(ctx: &DFSessionContext, batch: &RecordBatch) -> sqe_core::Result<Self> {
        let qualified = format!(
            "datafusion.public.{DML_SCRATCH_PREFIX}{}",
            Uuid::now_v7().simple()
        );
        let mem_table =
            MemTable::try_new(batch.schema(), vec![vec![batch.clone()]]).map_err(|e| {
                SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Failed to create MemTable: {e}"),
                )
            })?;
        // Build the guard before registering so a registration error leaves
        // nothing behind (deregistering an absent name is a logged no-op).
        let cleanup = MergeScratchCleanup::new(ctx, vec![qualified.clone()]);
        ctx.register_table(qualified.as_str(), Arc::new(mem_table))
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to register temp table: {e}")))?;
        Ok(Self {
            qualified,
            _cleanup: cleanup,
        })
    }

    /// Fully-qualified `datafusion.public.__sqe_dml_<uuid>` reference.
    fn qualified(&self) -> &str {
        &self.qualified
    }
}

/// One `IN (subquery)` occurrence that the lifter needs to materialise.
struct LiftedSubquery {
    /// LHS columns as SQL text. For `col IN (...)` this has length 1; for
    /// `(c1, c2) IN (...)` it has length 2. The strings are used verbatim in
    /// the JOIN ON clause, so qualified references like `target.col` are
    /// preserved.
    lhs_cols: Vec<String>,
    /// Text of the parenthesised subquery (without outer `IN (` wrapper).
    subquery_text: String,
    /// Whether the original expression was `NOT IN`.
    negated: bool,
    /// Unique sentinel token substituted into the WHERE string. The lifter
    /// replaces the `Expr::InSubquery` AST node with `Expr::Identifier(sentinel)`
    /// before stringifying; after stringification the sentinel is swapped for
    /// the real `COALESCE(...)` expression text.
    sentinel: String,
}

/// Walk `expr` recursively. For every `InSubquery { expr, subquery, negated }`
/// found, collect its LHS column list, subquery text, and a unique sentinel
/// token, then replace the node with `Expr::Identifier(sentinel)` (no wrap:
/// the `negated` flag is encoded in the replacement text that gets
/// substituted later, not in the AST).
///
/// The sentinel token uses a `__SQE_IN_SUBQ_SENTINEL_<idx>__` form that does
/// not appear in user SQL and is stable across `Display` impls.
fn collect_and_sentinel_in_subqueries(
    expr: &mut sqlparser::ast::Expr,
    out: &mut Vec<LiftedSubquery>,
) {
    use sqlparser::ast::{Expr, Ident};

    match expr {
        Expr::InSubquery {
            expr: inner,
            subquery,
            negated,
        } => {
            let neg = *negated;
            let subquery_text = format!("{subquery}");
            let lhs_cols: Vec<String> = match inner.as_ref() {
                Expr::Tuple(items) => items.iter().map(|e| format!("{e}")).collect(),
                other => vec![format!("{other}")],
            };
            let idx = out.len();
            let sentinel = format!("__SQE_IN_SUBQ_SENTINEL_{idx}__");
            out.push(LiftedSubquery {
                lhs_cols,
                subquery_text,
                negated: neg,
                sentinel: sentinel.clone(),
            });
            *expr = Expr::Identifier(Ident::new(sentinel));
        }
        Expr::BinaryOp { left, right, .. } => {
            collect_and_sentinel_in_subqueries(left, out);
            collect_and_sentinel_in_subqueries(right, out);
        }
        Expr::UnaryOp { expr: inner, .. } => {
            collect_and_sentinel_in_subqueries(inner, out);
        }
        Expr::Nested(inner) => {
            collect_and_sentinel_in_subqueries(inner, out);
        }
        Expr::Between {
            expr: e, low, high, ..
        } => {
            collect_and_sentinel_in_subqueries(e, out);
            collect_and_sentinel_in_subqueries(low, out);
            collect_and_sentinel_in_subqueries(high, out);
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                collect_and_sentinel_in_subqueries(op, out);
            }
            // sqlparser 0.62: each WHEN/THEN pair is a CaseWhen { condition, result }
            // (previously parallel `conditions` and `results` Vecs).
            for c in conditions {
                collect_and_sentinel_in_subqueries(&mut c.condition, out);
                collect_and_sentinel_in_subqueries(&mut c.result, out);
            }
            if let Some(e) = else_result {
                collect_and_sentinel_in_subqueries(e, out);
            }
        }
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Correlated ScalarSubquery decorrelator (UPDATE SET)
// ---------------------------------------------------------------------------
//
// DataFusion's physical planner does not compile `Expr::ScalarSubquery` that
// survives into DML. The `ScalarSubqueryToJoin` optimizer rule rewrites most
// projection-scoped scalar subqueries, but it does not reach subqueries buried
// inside a `CASE WHEN cond THEN expr ELSE col END` — which is the exact shape
// `apply_update` generates from an `UPDATE ... SET col = <expr>` statement.
//
// We decorrelate here at the sqlparser-AST level for a narrow shape:
//
//     SET col = <expr_with>(SELECT <scalar>
//                           FROM <tables>
//                           WHERE <target>.k1 = <sub_alias>.k1'
//                             AND <target>.k2 = <sub_alias>.k2'
//                             AND <local_preds>
//                           [LIMIT 1])
//
// Rewritten to:
//
//     SET col = <expr_with> "__corrN"."__val"
//     (+ LEFT JOIN (
//          SELECT <sub_alias>.k1' AS __k0, <sub_alias>.k2' AS __k1,
//                 MAX(<scalar>)    AS __val
//          FROM <tables>
//          WHERE <local_preds>
//          GROUP BY <sub_alias>.k1', <sub_alias>.k2'
//        ) AS "__corrN"
//        ON __corrN.__k0 = <target>.k1 AND __corrN.__k1 = <target>.k2)
//
// The `MAX` aggregate is an approximation of `LIMIT 1`: any one value per
// correlation group. For UPDATE statements that expect a specific row
// (ORDER BY + LIMIT 1), MAX may pick a different row, so behaviour differs
// from e.g. PostgreSQL's UPDATE FROM JOIN semantics. Use only when the
// subquery is a simple correlated lookup.
//
// Any shape not matching the above (non-equality correlation, non-scalar
// projection, nested subqueries, no correlation at all) leaves the
// assignment unchanged — current behaviour then surfaces DataFusion's clear
// "ScalarSubquery not implemented" error.

/// Returned by [`decorrelate_scalar_subqueries`] for each SET assignment.
pub(crate) struct DecorrelatedAssignment {
    /// Target column name.
    pub col_name: String,
    /// Assignment RHS expression (with correlated scalar subqueries replaced
    /// by `"__corrN"."__val"` column references if decorrelation succeeded).
    pub expr_sql: String,
}

/// Walks the `assignments`, attempts to decorrelate every correlated
/// ScalarSubquery it finds, and returns the rewritten assignments plus the
/// LEFT JOIN clauses to append to the outer SELECT's FROM.
pub(crate) fn decorrelate_scalar_subqueries(
    assignments: &[sqlparser::ast::Assignment],
    target_name: &str,
) -> (Vec<DecorrelatedAssignment>, Vec<String>) {
    let mut out_assignments: Vec<DecorrelatedAssignment> = Vec::with_capacity(assignments.len());
    let mut joins: Vec<String> = Vec::new();
    let mut next_idx = 0usize;

    for a in assignments {
        // `check_set_columns` refused tuple targets before this runs.
        let col_name = crate::merge_sql::assignment_column(&a.target).unwrap_or_default();
        let mut expr = a.value.clone();
        rewrite_subqueries_in_expr(&mut expr, target_name, &mut next_idx, &mut joins);
        out_assignments.push(DecorrelatedAssignment {
            col_name,
            expr_sql: format!("{expr}"),
        });
    }

    (out_assignments, joins)
}

/// Recursively walk an Expr looking for `Expr::Subquery(Box<Query>)` nodes and
/// try to decorrelate each. On success, the node is replaced with a compound
/// identifier pointing at the joined lookup column; on failure, the node is
/// left untouched so the caller's current error path still fires.
fn rewrite_subqueries_in_expr(
    expr: &mut sqlparser::ast::Expr,
    target_name: &str,
    next_idx: &mut usize,
    joins: &mut Vec<String>,
) {
    use sqlparser::ast::Expr;

    match expr {
        Expr::Subquery(q) => {
            if let Some((join_sql, alias)) = try_decorrelate_query(q, target_name, *next_idx) {
                joins.push(join_sql);
                *expr = Expr::CompoundIdentifier(vec![
                    sqlparser::ast::Ident::with_quote('"', alias),
                    sqlparser::ast::Ident::with_quote('"', "__val".to_string()),
                ]);
                *next_idx += 1;
            }
        }
        Expr::BinaryOp { left, right, .. } => {
            rewrite_subqueries_in_expr(left, target_name, next_idx, joins);
            rewrite_subqueries_in_expr(right, target_name, next_idx, joins);
        }
        Expr::UnaryOp { expr: inner, .. } => {
            rewrite_subqueries_in_expr(inner, target_name, next_idx, joins);
        }
        Expr::Nested(inner) => {
            rewrite_subqueries_in_expr(inner, target_name, next_idx, joins);
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                rewrite_subqueries_in_expr(op, target_name, next_idx, joins);
            }
            // sqlparser 0.62: WHEN/THEN pairs live in CaseWhen { condition, result }.
            for c in conditions {
                rewrite_subqueries_in_expr(&mut c.condition, target_name, next_idx, joins);
                rewrite_subqueries_in_expr(&mut c.result, target_name, next_idx, joins);
            }
            if let Some(e) = else_result {
                rewrite_subqueries_in_expr(e, target_name, next_idx, joins);
            }
        }
        Expr::Function(_) => {
            // Most function arguments are expressions; the full sqlparser
            // walker is complex. For now we skip — correlated subqueries
            // buried inside function calls remain un-decorrelated and surface
            // DataFusion's original error, which is an acceptable fallback.
        }
        _ => {}
    }
}

/// Attempt to decorrelate a single scalar subquery against `target_name`.
/// Returns `(join_sql, alias)` when the shape matches, or `None` to skip.
fn try_decorrelate_query(
    q: &sqlparser::ast::Query,
    target_name: &str,
    idx: usize,
) -> Option<(String, String)> {
    use sqlparser::ast::{Expr, SelectItem, SetExpr};

    // Only plain SELECT (no UNION, no VALUES).
    let select = match q.body.as_ref() {
        SetExpr::Select(s) => s.as_ref(),
        _ => return None,
    };

    // Require a single unnamed scalar projection.
    if select.projection.len() != 1 {
        return None;
    }
    let scalar_expr_sql = match &select.projection[0] {
        SelectItem::UnnamedExpr(e) => format!("{e}"),
        SelectItem::ExprWithAlias { expr, .. } => format!("{expr}"),
        _ => return None,
    };

    // Need a WHERE clause — correlation has to live somewhere.
    let where_expr = select.selection.as_ref()?;

    // Partition the WHERE conjuncts into correlation predicates (equality
    // between a target-table column and a subquery-side column) and local
    // predicates (everything else).
    let mut conjuncts: Vec<&Expr> = Vec::new();
    collect_and_conjuncts(where_expr, &mut conjuncts);

    let mut correlation: Vec<(String, String)> = Vec::new();
    let mut local_preds: Vec<String> = Vec::new();
    for c in conjuncts {
        if let Some((t_col, s_col)) = extract_correlation_eq(c, target_name) {
            correlation.push((t_col, s_col));
        } else {
            local_preds.push(format!("{c}"));
        }
    }
    if correlation.is_empty() {
        return None;
    }

    // Rebuild FROM clause verbatim (sqlparser's Display handles joins).
    let from_sql = select
        .from
        .iter()
        .map(|t| format!("{t}"))
        .collect::<Vec<_>>()
        .join(", ");
    if from_sql.is_empty() {
        return None;
    }

    let alias = format!("__corr{idx}");
    let select_cols: Vec<String> = correlation
        .iter()
        .enumerate()
        .map(|(i, (_, s))| format!("({s}) AS __k{i}"))
        .collect();
    let group_by: Vec<String> = correlation.iter().map(|(_, s)| s.clone()).collect();

    let where_sql = if local_preds.is_empty() {
        "TRUE".to_string()
    } else {
        local_preds.join(" AND ")
    };

    let decorr_sql = format!(
        "SELECT {cols}, MAX({scalar}) AS __val FROM {from} WHERE {where_} GROUP BY {group_by}",
        cols = select_cols.join(", "),
        scalar = scalar_expr_sql,
        from = from_sql,
        where_ = where_sql,
        group_by = group_by.join(", "),
    );

    let on_clauses: Vec<String> = correlation
        .iter()
        .enumerate()
        .map(|(i, (t_col, _))| format!("\"{alias}\".__k{i} = \"{target_name}\".{t_col}"))
        .collect();

    let join_sql = format!(
        "LEFT JOIN ({sub}) AS \"{alias}\" ON {on}",
        sub = decorr_sql,
        on = on_clauses.join(" AND "),
    );

    Some((join_sql, alias))
}

/// Flatten `a AND b AND c ...` into `[a, b, c]`.
fn collect_and_conjuncts<'a>(
    expr: &'a sqlparser::ast::Expr,
    out: &mut Vec<&'a sqlparser::ast::Expr>,
) {
    use sqlparser::ast::{BinaryOperator, Expr};
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            collect_and_conjuncts(left, out);
            collect_and_conjuncts(right, out);
        }
        Expr::Nested(inner) => collect_and_conjuncts(inner, out),
        other => out.push(other),
    }
}

/// If `pred` is `<target>.col = <alias>.col'` (or the reversed form), return
/// `Some((<target>.col, <alias>.col'))`. The `<target>.col` is returned as
/// just the column name (outer target alias is the UPDATE target itself and
/// applied by the caller when building the ON clause).
fn extract_correlation_eq(
    pred: &sqlparser::ast::Expr,
    target_name: &str,
) -> Option<(String, String)> {
    use sqlparser::ast::{BinaryOperator, Expr};

    let (left, right) = match pred {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => (left.as_ref(), right.as_ref()),
        Expr::Nested(inner) => return extract_correlation_eq(inner, target_name),
        _ => return None,
    };

    let left_ref = compound_ident_parts(left);
    let right_ref = compound_ident_parts(right);
    match (left_ref, right_ref) {
        (Some((lq, lc)), Some((rq, rc))) if lq == target_name && rq != target_name => {
            Some((lc, format!("{rq}.{rc}")))
        }
        (Some((lq, lc)), Some((rq, rc))) if rq == target_name && lq != target_name => {
            Some((rc, format!("{lq}.{lc}")))
        }
        _ => None,
    }
}

/// If `expr` is a two-part compound identifier `a.b`, return `(a, b)`.
fn compound_ident_parts(expr: &sqlparser::ast::Expr) -> Option<(String, String)> {
    use sqlparser::ast::Expr;
    match expr {
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            Some((parts[0].value.clone(), parts[1].value.clone()))
        }
        _ => None,
    }
}

/// Convert a sqlparser SQL data type to an Arrow DataType, with `JSON` as a
/// string: the mapping for a format v1 / v2 table.
pub fn sql_type_to_arrow(
    sql_type: &sqlparser::ast::DataType,
) -> sqe_core::Result<arrow_schema::DataType> {
    sql_type_to_arrow_for(sql_type, false)
}

/// The Iceberg type of a `GEOMETRY` / `GEOGRAPHY` column type; `None` for
/// any other type (#863). An invalid CRS, algorithm or argument count is an
/// error.
pub fn geospatial_iceberg_type(
    sql_type: &sqlparser::ast::DataType,
) -> Option<sqe_core::Result<iceberg::spec::Type>> {
    let ty = sqe_sql::geospatial_type(sql_type)?;
    let parsed = serde_json::from_value::<iceberg::spec::PrimitiveType>(ty.into())
        .map(iceberg::spec::Type::Primitive)
        .map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::NotSupported,
                format!("Invalid column type {sql_type}: {e}"),
            )
        });
    Some(parsed)
}

/// [`sql_type_to_arrow_for`] for a STRUCT field, ARRAY element or MAP key or
/// value. A geospatial type is refused there: the Iceberg type is set on
/// top-level columns only, and a nested one would silently become binary.
fn nested_sql_type_to_arrow(
    sql_type: &sqlparser::ast::DataType,
    json_as_variant: bool,
) -> sqe_core::Result<arrow_schema::DataType> {
    if sqe_sql::geospatial_type(sql_type).is_some() {
        return Err(SqeError::NotImplemented(format!(
            "{sql_type} is supported as a top-level column only, not inside STRUCT, ARRAY or MAP"
        )));
    }
    sql_type_to_arrow_for(sql_type, json_as_variant)
}

/// Convert a sqlparser SQL data type to an Arrow DataType. With
/// `json_as_variant` (a format v3 table) `JSON` is stored as an Iceberg
/// variant, also inside STRUCT / ROW fields; without it, as a string (#849).
pub fn sql_type_to_arrow_for(
    sql_type: &sqlparser::ast::DataType,
    json_as_variant: bool,
) -> sqe_core::Result<arrow_schema::DataType> {
    use arrow_schema::DataType;
    use sqe_sql::{detect_ns_timestamp, NsTimestamp};
    use sqlparser::ast::DataType as SqlType;

    // V3 nanosecond timestamps arrive as `DataType::Custom` from sqlparser.
    // Route them through the sqe-sql helper so the mapping stays in one place.
    if let Some(kind) = detect_ns_timestamp(sql_type) {
        return Ok(match kind {
            NsTimestamp::WithoutTz => DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, None),
            NsTimestamp::WithTz => {
                DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, Some("UTC".into()))
            }
        });
    }

    // VARIANT (Iceberg V3) is stored as `Struct { metadata, value }`; the
    // Iceberg conversion tags it with the variant extension (#849).
    if sqe_sql::is_variant_type(sql_type) {
        return Ok(sqe_core::variant::storage_type());
    }

    // GEOMETRY / GEOGRAPHY (Iceberg V3) hold WKB bytes (#863).
    if let Some(geo) = geospatial_iceberg_type(sql_type) {
        geo?;
        return Ok(DataType::Binary);
    }

    match sql_type {
        SqlType::Boolean => Ok(DataType::Boolean),
        SqlType::TinyInt(_) | SqlType::Int8(_) => Ok(DataType::Int8),
        SqlType::SmallInt(_) | SqlType::Int16 => Ok(DataType::Int16),
        SqlType::Int(_) | SqlType::Integer(_) | SqlType::Int32 => Ok(DataType::Int32),
        SqlType::BigInt(_) | SqlType::Int64 => Ok(DataType::Int64),
        SqlType::Float(_) | SqlType::Real => Ok(DataType::Float32),
        SqlType::Double(_) | SqlType::DoublePrecision => Ok(DataType::Float64),
        SqlType::Varchar(_) | SqlType::CharVarying(_) | SqlType::Text | SqlType::String(_) => {
            Ok(DataType::Utf8)
        }
        SqlType::Char(_) | SqlType::Character(_) => Ok(DataType::Utf8),
        // UUID has no native Arrow logical type; alias it to Utf8 (the
        // canonical string form). Equality, regex, and CAST(... AS UUID)
        // all work transparently against the string representation.
        // Matches the same pattern as JSON above.
        SqlType::Uuid => Ok(DataType::Utf8),
        SqlType::Binary(_) | SqlType::Varbinary(_) | SqlType::Bytea => Ok(DataType::Binary),
        SqlType::Date => Ok(DataType::Date32),
        SqlType::Timestamp(precision, tz_info) => {
            let p = precision.unwrap_or(6);
            let tz = if sqe_sql::is_tz_variant(tz_info) {
                Some("UTC".into())
            } else {
                None
            };
            // Iceberg stores microseconds, so `timestamp(0..=3)` widens to
            // them exactly as CTAS does (`write_schema_for_format_version`).
            match p {
                0..=6 => Ok(DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, tz)),
                _ => Ok(DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, tz)),
            }
        }
        SqlType::Decimal(info) | SqlType::Numeric(info) => {
            let (precision, scale) = match info {
                sqlparser::ast::ExactNumberInfo::PrecisionAndScale(p, s) => (*p, *s),
                sqlparser::ast::ExactNumberInfo::Precision(p) => (*p, 0),
                sqlparser::ast::ExactNumberInfo::None => (38, 10),
            };
            Ok(DataType::Decimal128(precision as u8, scale as i8))
        }
        // On a v3 table JSON is an Iceberg variant, the type Spark 4, Trino
        // and Snowflake use for semi-structured data (#849).
        SqlType::JSON if json_as_variant => Ok(sqe_core::variant::storage_type()),
        // Before v3 JSON has no native type; alias it to Utf8.
        // CAST(json_col AS BIGINT|DOUBLE|...) goes through DataFusion's
        // built-in Utf8 -> target coercion. JSON-shaped extraction stays
        // available via json_extract / json_get_str / json_get_int /
        // json_get_float / json_get_bool registered at session start.
        SqlType::JSON => Ok(DataType::Utf8),
        // TIME (without timezone) maps to Arrow's Time64. Iceberg's
        // `time` primitive is microseconds-since-midnight, which lines up
        // with Time64(Microsecond). The same Time64 type already flows
        // through the engine: localtime() / current_time() return it,
        // and iceberg-rust's arrow bridge maps Iceberg time <-> Time64.
        // TIME WITH TIME ZONE has no Arrow equivalent and is rejected.
        SqlType::Time(precision, tz_info) => {
            if sqe_sql::is_tz_variant(tz_info) {
                return Err(SqeError::NotImplemented(
                    "TIME WITH TIME ZONE has no Arrow equivalent. \
                     Use TIMESTAMP WITH TIME ZONE instead."
                        .to_string(),
                ));
            }
            // Iceberg's `time` primitive is microseconds-since-midnight
            // (no `time_ns` exists in the spec, V2 or V3). Iceberg-rust's
            // arrow bridge therefore only round-trips `Time64(Microsecond)`.
            // We accept any precision <= 6 and store at microsecond
            // resolution. Higher precision is rejected with a clear message
            // so the user picks `TIMESTAMP(9)` if they really need
            // sub-microsecond resolution.
            let p = precision.unwrap_or(6);
            if p > 6 {
                return Err(SqeError::NotImplemented(format!(
                    "TIME({p}) precision exceeds Iceberg's microsecond `time` \
                     primitive. Use TIMESTAMP(9) for sub-microsecond resolution."
                )));
            }
            Ok(DataType::Time64(arrow_schema::TimeUnit::Microsecond))
        }
        // STRUCT<a INT, b VARCHAR> -> Arrow Struct (#321). sqlparser parses the
        // native `STRUCT<...>` form into structured fields, so each field type
        // (including nested structs and parameterized types) recurses cleanly.
        // Fields are nullable, matching how CTAS-derived struct schemas land.
        SqlType::Struct(fields, _) => {
            let arrow_fields = fields
                .iter()
                .enumerate()
                .map(|(i, sf)| {
                    let name = sf
                        .field_name
                        .as_ref()
                        .map(|id| id.value.clone())
                        .unwrap_or_else(|| format!("col{i}"));
                    Ok(arrow_schema::Field::new(
                        name,
                        nested_sql_type_to_arrow(&sf.field_type, json_as_variant)?,
                        true,
                    ))
                })
                .collect::<sqe_core::Result<Vec<_>>>()?;
            Ok(DataType::Struct(arrow_fields.into()))
        }
        // ARRAY<T>; the front door spells Trino's `array(T)` this way. The
        // element field is named as iceberg-rust names it.
        SqlType::Array(elem) => {
            use sqlparser::ast::ArrayElemTypeDef as Elem;
            let inner = match elem {
                Elem::AngleBracket(t)
                | Elem::Parenthesis(t)
                | Elem::SquareBracket(t, _)
                | Elem::Qualified(t, _) => t,
                Elem::None => {
                    return Err(SqeError::NotImplemented(
                        "ARRAY needs an element type, e.g. ARRAY(INTEGER)".to_string(),
                    ))
                }
            };
            Ok(DataType::List(std::sync::Arc::new(
                arrow_schema::Field::new(
                    iceberg::spec::LIST_FIELD_NAME,
                    nested_sql_type_to_arrow(inner, json_as_variant)?,
                    true,
                ),
            )))
        }
        // MAP(K, V); the front door spells Trino's `map<K, V>` this way.
        // Entries are `key_value { key non-null, value }`, as iceberg-rust
        // reads a map back.
        SqlType::Map(key, value, _) => {
            let entries = arrow_schema::Field::new(
                iceberg::arrow::DEFAULT_MAP_FIELD_NAME,
                DataType::Struct(
                    vec![
                        arrow_schema::Field::new(
                            iceberg::spec::MAP_KEY_FIELD_NAME,
                            nested_sql_type_to_arrow(key, json_as_variant)?,
                            false,
                        ),
                        arrow_schema::Field::new(
                            iceberg::spec::MAP_VALUE_FIELD_NAME,
                            nested_sql_type_to_arrow(value, json_as_variant)?,
                            true,
                        ),
                    ]
                    .into(),
                ),
                false,
            );
            Ok(DataType::Map(std::sync::Arc::new(entries), false))
        }
        // Trino's `ROW(a INT, b VARCHAR)` (#321) when it reaches here as a
        // `Custom("ROW", [a, INT, b, VARCHAR])` type with a flattened
        // name/type modifier list. Rebuild the equivalent `STRUCT<...>` text
        // and reparse, then map via the Struct arm above. The front door
        // already rewrites ROW column types to `STRUCT<...>`
        // (`sqe_sql::rewrite_trino_ddl_types`), parameterized fields included;
        // this arm covers callers that parse the SQL themselves.
        SqlType::Custom(name, modifiers)
            if name.0.len() == 1
                && name.0[0]
                    .as_ident()
                    .map(|i| i.value.eq_ignore_ascii_case("row"))
                    .unwrap_or(false)
                && !modifiers.is_empty()
                && modifiers.len() % 2 == 0 =>
        {
            let fields_str = modifiers
                .chunks(2)
                .map(|pair| format!("{} {}", pair[0], pair[1]))
                .collect::<Vec<_>>()
                .join(", ");
            let struct_type = parse_struct_type(&fields_str).ok_or_else(|| {
                SqeError::NotImplemented(format!(
                    "ROW type not supported for CREATE TABLE: ROW({fields_str}). \
                     Use STRUCT<...> for parameterized field types."
                ))
            })?;
            sql_type_to_arrow_for(&struct_type, json_as_variant)
        }
        // Iceberg V3 `unknown` (Spark spells it `VOID`): a column declared
        // before its type is known. It holds only NULLs, is never written to
        // data files, and is promoted later with ALTER COLUMN SET DATA TYPE.
        SqlType::Custom(name, modifiers)
            if modifiers.is_empty()
                && name.0.len() == 1
                && name.0[0].as_ident().is_some_and(|i| {
                    i.value.eq_ignore_ascii_case("unknown") || i.value.eq_ignore_ascii_case("void")
                }) =>
        {
            Ok(DataType::Null)
        }
        other => Err(SqeError::NotImplemented(format!(
            "SQL type not supported for CREATE TABLE: {other}"
        ))),
    }
}

/// Parse a `STRUCT<...>` field list (e.g. `a INT, b VARCHAR`) into the
/// sqlparser `Struct` data type by reconstructing a one-column `CREATE TABLE`
/// and pulling the column's type. Returns `None` if the reconstructed text does
/// not parse (e.g. a field type sqlparser cannot recover from a `ROW` modifier
/// list). Used to bridge Trino's `ROW(...)` syntax to the native struct mapping.
fn parse_struct_type(fields_str: &str) -> Option<sqlparser::ast::DataType> {
    use sqlparser::ast::{ColumnDef, Statement};
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    let sql = format!("CREATE TABLE __sqe_row (__c STRUCT<{fields_str}>)");
    let stmts = Parser::parse_sql(&GenericDialect {}, &sql).ok()?;
    let cols = match stmts.into_iter().next()? {
        Statement::CreateTable(ct) => ct.columns,
        _ => return None,
    };
    let ColumnDef { data_type, .. } = cols.into_iter().next()?;
    matches!(data_type, sqlparser::ast::DataType::Struct(..)).then_some(data_type)
}

/// A literal an identity-partition column is constrained to equal, lifted from
/// a WHERE clause. Used to skip data files whose partition provably cannot hold
/// a matching row, so Copy-on-Write UPDATE/DELETE rewrite only affected
/// partitions instead of the whole table. See issue #263.
#[derive(Debug, Clone, PartialEq)]
enum PartitionConstraintValue {
    Int(i64),
    Str(String),
    Bool(bool),
}

/// Lift top-level `col = <literal>` equality conjuncts from a WHERE clause.
/// Only AND-connected equalities qualify; anything under OR/NOT is ignored so
/// pruning stays conservative (we must never skip a file that could match).
/// Column names are lowercased for case-insensitive matching.
fn extract_partition_eq_constraints(
    where_expr: &sqlparser::ast::Expr,
) -> std::collections::HashMap<String, PartitionConstraintValue> {
    use sqlparser::ast::{BinaryOperator, Expr};
    let mut out = std::collections::HashMap::new();
    fn lit(e: &Expr) -> Option<PartitionConstraintValue> {
        use sqlparser::ast::Value;
        match e {
            Expr::Value(v) => match &v.value {
                Value::Number(n, _) => n.parse::<i64>().ok().map(PartitionConstraintValue::Int),
                Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => {
                    Some(PartitionConstraintValue::Str(s.clone()))
                }
                Value::Boolean(b) => Some(PartitionConstraintValue::Bool(*b)),
                // A bound statement keeps `$n` in its text; prune on the
                // value bound to it (`txn::with_params`).
                Value::Placeholder(id) => {
                    let n = id
                        .strip_prefix('$')?
                        .parse::<usize>()
                        .ok()?
                        .checked_sub(1)?;
                    bound_constraint(sqe_catalog::txn::params()?.get(n)?)
                }
                _ => None,
            },
            _ => None,
        }
    }
    fn bound_constraint(
        value: &datafusion::scalar::ScalarValue,
    ) -> Option<PartitionConstraintValue> {
        use datafusion::scalar::ScalarValue as S;
        match value {
            S::Int8(Some(v)) => Some(PartitionConstraintValue::Int(i64::from(*v))),
            S::Int16(Some(v)) => Some(PartitionConstraintValue::Int(i64::from(*v))),
            S::Int32(Some(v)) => Some(PartitionConstraintValue::Int(i64::from(*v))),
            S::Int64(Some(v)) => Some(PartitionConstraintValue::Int(*v)),
            S::UInt8(Some(v)) => Some(PartitionConstraintValue::Int(i64::from(*v))),
            S::UInt16(Some(v)) => Some(PartitionConstraintValue::Int(i64::from(*v))),
            S::UInt32(Some(v)) => Some(PartitionConstraintValue::Int(i64::from(*v))),
            S::Utf8(Some(s)) | S::LargeUtf8(Some(s)) | S::Utf8View(Some(s)) => {
                Some(PartitionConstraintValue::Str(s.clone()))
            }
            S::Boolean(Some(b)) => Some(PartitionConstraintValue::Bool(*b)),
            _ => None,
        }
    }
    fn walk(e: &Expr, out: &mut std::collections::HashMap<String, PartitionConstraintValue>) {
        match e {
            Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => {
                walk(left, out);
                walk(right, out);
            }
            Expr::Nested(inner) => walk(inner, out),
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Eq,
                right,
            } => {
                let pair = match (left.as_ref(), right.as_ref()) {
                    (Expr::Identifier(id), v) => Some((id, v)),
                    (v, Expr::Identifier(id)) => Some((id, v)),
                    _ => None,
                };
                if let Some((id, v)) = pair {
                    if let Some(cv) = lit(v) {
                        out.insert(id.value.to_ascii_lowercase(), cv);
                    }
                }
            }
            _ => {}
        }
    }
    walk(where_expr, &mut out);
    out
}

/// True when an iceberg partition literal is provably different from the
/// constrained value. Returns false for any pair we cannot compare exactly, so
/// uncertainty never prunes a file.
fn partition_literal_definitely_ne(
    lit: &iceberg::spec::Literal,
    want: &PartitionConstraintValue,
) -> bool {
    use iceberg::spec::{Literal, PrimitiveLiteral};
    match (lit, want) {
        (Literal::Primitive(PrimitiveLiteral::Int(v)), PartitionConstraintValue::Int(w)) => {
            (*v as i64) != *w
        }
        (Literal::Primitive(PrimitiveLiteral::Long(v)), PartitionConstraintValue::Int(w)) => v != w,
        (Literal::Primitive(PrimitiveLiteral::String(v)), PartitionConstraintValue::Str(w)) => {
            v != w
        }
        (Literal::Primitive(PrimitiveLiteral::Boolean(v)), PartitionConstraintValue::Bool(w)) => {
            v != w
        }
        _ => false,
    }
}

/// Decide whether a data file's partition could contain a row matching the
/// constraints. Returns `false` only when an identity-partition column is
/// constrained to a value the file's partition provably differs from; any
/// uncertainty (non-identity transform, null partition value, type mismatch,
/// unconstrained column) keeps the file (`true`). Conservative by design:
/// false negatives would silently lose data.
fn partition_could_match(
    partition: &iceberg::spec::Struct,
    spec: &iceberg::spec::PartitionSpec,
    schema: &IcebergSchema,
    constraints: &std::collections::HashMap<String, PartitionConstraintValue>,
) -> bool {
    if constraints.is_empty() {
        return true;
    }
    for (idx, pf) in spec.fields().iter().enumerate() {
        if !matches!(pf.transform, iceberg::spec::Transform::Identity) {
            continue;
        }
        let Some(src) = schema.field_by_id(pf.source_id) else {
            continue;
        };
        let Some(want) = constraints.get(&src.name.to_ascii_lowercase()) else {
            continue;
        };
        if let Some(Some(lit)) = partition.fields().get(idx) {
            if partition_literal_definitely_ne(lit, want) {
                return false;
            }
        }
    }
    true
}

/// Partition-prune the data files a CoW UPDATE/DELETE must rewrite. Returns the
/// subset of `files` whose partition could match `where_expr` (these get
/// rewritten); the rest are left untouched in the new snapshot. Falls back to
/// all files when the WHERE is absent or no identity-partition equality can be
/// lifted. Returns `(to_rewrite, pruned_count)`.
///
/// Each file is evaluated against *its own* partition spec
/// (`DataFile::partition_spec_id`), not the table's default one (architecture
/// review 502). After `ALTER TABLE ... ADD/DROP PARTITION FIELD` a table holds
/// files from several spec generations whose partition structs differ in arity
/// and field order; indexing an old-spec struct with the default spec's field
/// index lands on a different column, and a literal that "provably differs"
/// there pruned a file that did hold matching rows — a
/// `DELETE ... WHERE region = 'EU'` left EU rows alive in pre-evolution files.
/// A file whose spec id is absent from the metadata (should not happen, but a
/// manifest is data we do not control) is kept, as is one written under a spec
/// with no fields.
fn partition_prune_cow_files(
    files: Vec<DataFile>,
    table: &IcebergTable,
    where_expr: Option<&sqlparser::ast::Expr>,
) -> (Vec<DataFile>, usize) {
    let Some(where_expr) = where_expr else {
        return (files, 0);
    };
    let constraints = extract_partition_eq_constraints(where_expr);
    if constraints.is_empty() {
        return (files, 0);
    }
    let metadata = table.metadata();
    let schema = metadata.current_schema();
    let total = files.len();
    let to_rewrite: Vec<DataFile> = files
        .into_iter()
        .filter(|df| {
            let Some(spec) = metadata.partition_spec_by_id(df.partition_spec_id()) else {
                return true;
            };
            if spec.fields().is_empty() {
                return true;
            }
            partition_could_match(df.partition(), spec.as_ref(), schema.as_ref(), &constraints)
        })
        .collect();
    let pruned = total - to_rewrite.len();
    (to_rewrite, pruned)
}

/// Convert an Arrow schema to an Iceberg schema, assigning field IDs.
///
/// Arrow schemas from DataFusion queries carry no Parquet field-id metadata, so
/// `iceberg::arrow::arrow_schema_to_schema` (which requires `PARQUET_FIELD_ID`)
/// cannot be used. `arrow_schema_to_schema_auto_assign_ids` walks the schema and
/// assigns fresh Iceberg field IDs recursively, including nested struct, list,
/// and map fields. A manual top-level-only loop (the previous implementation)
/// could not: nested struct fields then hit iceberg-rust's "Field id not found
/// in metadata", which is the ROW/struct write failure in #321.
fn arrow_schema_to_iceberg(arrow_schema: &ArrowSchema) -> sqe_core::Result<IcebergSchema> {
    arrow_schema_to_schema_auto_assign_ids(&tag_variant_fields(arrow_schema)).map_err(|e| {
        SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("Failed to build Iceberg schema: {e}"),
        )
    })
}

/// The Iceberg type of a column added to a table whose highest field id is
/// `last_id`, and the new highest id. A nested type (struct, list, map)
/// needs a fresh id for every nested field, which
/// `iceberg::arrow::arrow_type_to_type` cannot assign: it reads them from
/// `PARQUET:field_id` metadata a DDL type does not carry.
pub fn arrow_column_to_iceberg_type(
    field: &arrow_schema::Field,
    last_id: i32,
) -> sqe_core::Result<(iceberg::spec::Type, i32)> {
    let schema = arrow_schema_to_iceberg(&ArrowSchema::new(vec![field.clone()]))?;
    let ty = shift_field_ids(&schema.as_struct().fields()[0].field_type, last_id);
    Ok((ty, last_id + schema.highest_field_id()))
}

/// `ty` with every nested field id raised by `by`.
fn shift_field_ids(ty: &iceberg::spec::Type, by: i32) -> iceberg::spec::Type {
    use iceberg::spec::{ListType, MapType, NestedField, StructType, Type};
    let shift = |f: &NestedField| {
        let mut f = f.clone();
        f.id += by;
        f.field_type = Box::new(shift_field_ids(&f.field_type, by));
        std::sync::Arc::new(f)
    };
    match ty {
        Type::Struct(s) => Type::Struct(StructType::new(
            s.fields().iter().map(|f| shift(f)).collect(),
        )),
        Type::List(l) => Type::List(ListType {
            element_field: shift(&l.element_field),
        }),
        Type::Map(m) => Type::Map(MapType {
            key_field: shift(&m.key_field),
            value_field: shift(&m.value_field),
        }),
        other => other.clone(),
    }
}

/// `arrow_schema` with every variant-shaped field tagged as a variant, so
/// iceberg-rust creates an Iceberg `variant` column rather than a struct of
/// two binaries (#849).
fn tag_variant_fields(arrow_schema: &ArrowSchema) -> ArrowSchema {
    let fields: Vec<arrow_schema::Field> = arrow_schema
        .fields()
        .iter()
        .map(|f| sqe_core::variant::tag(f))
        .collect();
    ArrowSchema::new_with_metadata(fields, arrow_schema.metadata().clone())
}

/// True when an Arrow schema holds a variant at any depth: the table it
/// creates must be format-version 3.
pub(crate) fn arrow_schema_has_variant(arrow_schema: &ArrowSchema) -> bool {
    arrow_schema
        .fields()
        .iter()
        .any(|f| sqe_core::variant::contains_variant(f))
}

/// True when an Iceberg type is or holds a `variant`.
fn type_has_variant(ty: &iceberg::spec::Type) -> bool {
    use iceberg::spec::Type;
    match ty {
        Type::Variant(_) => true,
        Type::Struct(s) => s.fields().iter().any(|f| type_has_variant(&f.field_type)),
        Type::List(l) => type_has_variant(&l.element_field.field_type),
        Type::Map(m) => {
            type_has_variant(&m.key_field.field_type) || type_has_variant(&m.value_field.field_type)
        }
        Type::Primitive(_) => false,
    }
}

/// True when an Iceberg schema holds a `variant` column at any depth.
pub fn schema_has_variant(schema: &IcebergSchema) -> bool {
    schema
        .as_struct()
        .fields()
        .iter()
        .any(|f| type_has_variant(&f.field_type))
}

/// Map timestamp columns onto a precision the target format version stores.
///
/// Iceberg has only microsecond timestamps (plus nanosecond from v3), so
/// second and millisecond timestamps widen to microseconds on every version.
/// That is lossless, and it is what a Parquet `timestamp(s)` / `timestamp(ms)`
/// column read by `read_parquet` arrives as, so CTAS from such a file used to
/// fail with "Unsupported Arrow data type: Timestamp(ms)". Nanosecond
/// timestamps narrow to microseconds below v3: `timestamp_ns` /
/// `timestamptz_ns` exist only from v3 (#773).
///
/// Iceberg has no unsigned integers either: `UInt64` (what `row_number`,
/// `rank`, `dense_rank` and `ntile` return) maps to `long`. The sink casts
/// with a checked cast (`apply_stamped_schema`), so a value above
/// `i64::MAX` fails the write instead of wrapping (#888).
// ponytail: top-level columns only; recurse into struct/list/map if a nested
// non-µs timestamp or unsigned integer ever reaches a CTAS.
pub(crate) fn write_schema_for_format_version(
    arrow_schema: &ArrowSchema,
    format_version: FormatVersion,
) -> ArrowSchema {
    use arrow_schema::{DataType, TimeUnit};
    let fields: Vec<arrow_schema::Field> = arrow_schema
        .fields()
        .iter()
        .map(|f| match f.data_type() {
            // Iceberg stores `timestamp`/`timestamptz` as UTC instants and
            // reads only a UTC zone back, so any zone (`Europe/Amsterdam`,
            // `+02:00`, `UTC`) is written as `+00:00`: same instants, and
            // seconds and milliseconds widen to microseconds.
            DataType::Timestamp(unit, tz) => {
                let unit = match unit {
                    TimeUnit::Nanosecond if format_version == FormatVersion::V3 => {
                        TimeUnit::Nanosecond
                    }
                    _ => TimeUnit::Microsecond,
                };
                let tz = tz.as_ref().map(|_| Arc::<str>::from("+00:00"));
                f.as_ref()
                    .clone()
                    .with_data_type(DataType::Timestamp(unit, tz))
            }
            DataType::UInt64 => f.as_ref().clone().with_data_type(DataType::Int64),
            _ => f.as_ref().clone(),
        })
        .collect();
    ArrowSchema::new_with_metadata(fields, arrow_schema.metadata().clone())
}

/// Build an Iceberg schema from an Arrow schema, applying column DEFAULTs.
///
/// For each column def with a `DEFAULT` option, extracts the literal and
/// sets both `initial_default` and `write_default` on the `NestedField`.
/// `initial_default` fills existing rows in case of retroactive `ADD COLUMN`;
/// `write_default` applies to new rows when no value is provided.
/// Build the Arrow fields for a `CREATE TABLE (cols)` statement, folding
/// unquoted column names to lowercase (quoted names preserved) so stored names
/// match Trino / DataFusion query-side identifier normalization (#337).
pub(crate) fn create_table_arrow_fields(
    column_defs: &[sqlparser::ast::ColumnDef],
    json_as_variant: bool,
) -> sqe_core::Result<Vec<arrow_schema::Field>> {
    column_defs
        .iter()
        .map(|col| {
            let arrow_type = sql_type_to_arrow_for(&col.data_type, json_as_variant)?;
            let nullable = !col
                .options
                .iter()
                .any(|opt| matches!(opt.option, sqlparser::ast::ColumnOption::NotNull));
            Ok(arrow_schema::Field::new(
                fold_unquoted_ident(&col.name),
                arrow_type,
                nullable,
            ))
        })
        .collect()
}

/// The format version a `CREATE TABLE` asked for through its options:
/// Iceberg's `format-version` or Trino's `format_version`. `None` when absent.
pub(crate) fn requested_format_version(
    options: &[sqlparser::ast::SqlOption],
) -> sqe_core::Result<Option<FormatVersion>> {
    use sqlparser::ast::SqlOption;
    let mut requested = None;
    for opt in options {
        let SqlOption::KeyValue { key, value } = opt else {
            continue;
        };
        if !key.value.eq_ignore_ascii_case("format-version")
            && !key.value.eq_ignore_ascii_case("format_version")
        {
            continue;
        }
        let raw = sql_expr_to_property_string(value);
        requested = Some(match raw.trim() {
            "1" => FormatVersion::V1,
            "2" => FormatVersion::V2,
            "3" => FormatVersion::V3,
            other => {
                return Err(SqeError::with_code(
                    SqeErrorCode::InvalidArguments,
                    format!("Unsupported {}: '{other}' (expected 1, 2 or 3)", key.value),
                ))
            }
        });
    }
    Ok(requested)
}

/// The format version a new table is created at (CREATE TABLE and CTAS,
/// #897): V3 when a column needs it (`needs_v3` names the kinds), else the
/// version the options ask for, else `default_version`. Asking for less than
/// a column needs is an error.
pub(crate) fn new_table_format_version(
    options: &[sqlparser::ast::SqlOption],
    needs_v3: Option<&str>,
    default_version: FormatVersion,
) -> sqe_core::Result<FormatVersion> {
    match (requested_format_version(options)?, needs_v3) {
        (Some(v), Some(kinds)) if v < FormatVersion::V3 => Err(SqeError::with_code(
            SqeErrorCode::NotSupported,
            format!(
                "format-version {v} was requested, but the table has a column \
                 ({kinds}) that needs format v3"
            ),
        )),
        (_, Some(_)) => Ok(FormatVersion::V3),
        (requested, None) => Ok(requested.unwrap_or(default_version)),
    }
}

/// Build the Arrow and Iceberg schemas of a `CREATE TABLE (cols)` and decide
/// its format version.
///
/// A column that needs V3 (variant, nanosecond timestamp, DEFAULT) makes the
/// table V3, and contradicting an explicit lower `format-version` is an
/// error. Otherwise the requested version wins, then `default_version`. On a
/// V3 table `JSON` is stored as a variant; below V3 it stays a string (#849).
pub(crate) fn plan_create_table_schema(
    column_defs: &[sqlparser::ast::ColumnDef],
    options: &[sqlparser::ast::SqlOption],
    default_version: FormatVersion,
) -> sqe_core::Result<(ArrowSchema, IcebergSchema, FormatVersion)> {
    let arrow_schema = ArrowSchema::new(create_table_arrow_fields(column_defs, false)?);
    let iceberg_schema = arrow_schema_to_iceberg_with_defaults(&arrow_schema, column_defs)?;
    let needs_v3 = requires_v3_features(column_defs, &iceberg_schema)
        .then_some("variant, geometry, geography, nanosecond timestamp or DEFAULT");
    let format_version = new_table_format_version(options, needs_v3, default_version)?;

    if format_version < FormatVersion::V3 {
        return Ok((arrow_schema, iceberg_schema, format_version));
    }
    let arrow_schema = ArrowSchema::new(create_table_arrow_fields(column_defs, true)?);
    let iceberg_schema = arrow_schema_to_iceberg_with_defaults(&arrow_schema, column_defs)?;
    Ok((arrow_schema, iceberg_schema, format_version))
}

pub fn arrow_schema_to_iceberg_with_defaults(
    arrow_schema: &ArrowSchema,
    column_defs: &[sqlparser::ast::ColumnDef],
) -> sqe_core::Result<IcebergSchema> {
    use sqe_sql::{extract_default_literal, DefaultLiteral};

    if arrow_schema.fields().len() != column_defs.len() {
        return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
            "Schema field count ({}) does not match column definition count ({})",
            arrow_schema.fields().len(),
            column_defs.len()
        )));
    }

    // Assign field IDs recursively first (handles nested struct/list/map, which
    // a top-level-only loop cannot -- see arrow_schema_to_iceberg / #321), then
    // attach column DEFAULTs to the top-level fields. DEFAULTs apply only to
    // top-level columns, so the nested IDs from the auto-assignment are
    // preserved unchanged.
    let base =
        arrow_schema_to_schema_auto_assign_ids(&tag_variant_fields(arrow_schema)).map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("Failed to build Iceberg schema: {e}"),
            )
        })?;

    let mut fields = Vec::with_capacity(column_defs.len());

    for (base_field, col_def) in base.as_struct().fields().iter().zip(column_defs.iter()) {
        let mut field: NestedField = (**base_field).clone();
        // A geospatial column is binary in Arrow; its Iceberg type comes from
        // the column type.
        if let Some(geo) = geospatial_iceberg_type(&col_def.data_type) {
            field.field_type = Box::new(geo?);
        }
        let iceberg_type = field.field_type.as_ref().clone();

        // Pull the DEFAULT from the column def (if any) and lift it into
        // an iceberg Literal compatible with the target type.
        let default_expr = col_def.options.iter().find_map(|o| match &o.option {
            sqlparser::ast::ColumnOption::Default(expr) => Some(expr),
            _ => None,
        });

        if let Some(expr) = default_expr {
            let sql_literal = extract_default_literal(expr).map_err(|e| {
                SqeError::with_code(
                    SqeErrorCode::InvalidArguments,
                    format!("Invalid DEFAULT for column '{}': {e}", col_def.name.value),
                )
            })?;

            match default_to_iceberg_literal(&sql_literal, &iceberg_type) {
                Ok(Some(iceberg_literal)) => {
                    field = field
                        .with_initial_default(iceberg_literal.clone())
                        .with_write_default(iceberg_literal);
                }
                Ok(None) if matches!(sql_literal, DefaultLiteral::Null) => {
                    // DefaultLiteral::Null is a no-op: NULL is already the absent default.
                }
                Ok(None) => {
                    return Err(SqeError::with_code(
                        SqeErrorCode::TypeMismatch,
                        format!(
                            "DEFAULT literal for column '{}' is not compatible with type {:?}",
                            col_def.name.value, iceberg_type
                        ),
                    ));
                }
                Err(msg) => {
                    return Err(SqeError::with_code(
                        SqeErrorCode::InvalidArguments,
                        format!("DEFAULT literal for column '{}': {msg}", col_def.name.value),
                    ));
                }
            }
        }

        fields.push(Arc::new(field));
    }

    IcebergSchema::builder()
        .with_fields(fields)
        .build()
        .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Failed to build Iceberg schema: {e}")))
}

/// Convert a SQL-surface default literal into an Iceberg `Literal`.
///
/// Returns `Ok(None)` if the combination of SQL literal and target Iceberg
/// type is not representable but is not an error (the caller decides whether
/// that is a hard error or a silent NULL). Returns `Err` when the literal
/// is structurally compatible but out of range for the target type, so the
/// user sees the failure instead of a silently wrapped value. Issue #77.
pub fn default_to_iceberg_literal(
    sql_literal: &sqe_sql::DefaultLiteral,
    target: &iceberg::spec::Type,
) -> Result<Option<iceberg::spec::Literal>, String> {
    use iceberg::spec::{Literal, PrimitiveType, Type};
    use sqe_sql::DefaultLiteral;

    let prim = match target {
        Type::Primitive(p) => p,
        // Struct/list/map defaults are not in scope.
        _ => return Ok(None),
    };

    let lit = match (sql_literal, prim) {
        (DefaultLiteral::Null, _) => None,
        (DefaultLiteral::Int(i), PrimitiveType::Int) => {
            let narrowed = i32::try_from(*i).map_err(|_| {
                format!("DEFAULT literal {i} does not fit in INT (range -2147483648 to 2147483647)")
            })?;
            Some(Literal::int(narrowed))
        }
        (DefaultLiteral::Int(i), PrimitiveType::Long) => Some(Literal::long(*i)),
        (DefaultLiteral::Int(i), PrimitiveType::Float) => {
            // f32 has ~24 bits of mantissa; reject literals that lose precision
            // so the on-disk value matches what the user wrote.
            if (*i as f32 as i64) != *i {
                return Err(format!(
                    "DEFAULT literal {i} cannot be represented exactly as FLOAT (24-bit mantissa)"
                ));
            }
            Some(Literal::float(*i as f32))
        }
        (DefaultLiteral::Int(i), PrimitiveType::Double) => {
            // f64 has 53 bits of mantissa; outside that range integer precision is lost.
            if (*i as f64 as i64) != *i {
                return Err(format!(
                    "DEFAULT literal {i} cannot be represented exactly as DOUBLE (53-bit mantissa)"
                ));
            }
            Some(Literal::double(*i as f64))
        }
        (DefaultLiteral::Float(f), PrimitiveType::Float) => Some(Literal::float(*f as f32)),
        (DefaultLiteral::Float(f), PrimitiveType::Double) => Some(Literal::double(*f)),
        (DefaultLiteral::Bool(b), PrimitiveType::Boolean) => Some(Literal::bool(*b)),
        (DefaultLiteral::String(s), PrimitiveType::String) => Some(Literal::string(s)),
        (DefaultLiteral::Int(i), PrimitiveType::Decimal { .. }) => {
            typed_default_from_text(&i.to_string(), target)?
        }
        (DefaultLiteral::Float(f), PrimitiveType::Decimal { .. }) => {
            typed_default_from_text(&f.to_string(), target)?
        }
        (DefaultLiteral::Bytes(b), PrimitiveType::Binary) => Some(Literal::binary(b.clone())),
        (DefaultLiteral::Bytes(b), PrimitiveType::Fixed(len)) => {
            if b.len() as u64 != *len {
                return Err(format!(
                    "DEFAULT literal has {} bytes; FIXED({len}) needs exactly {len}",
                    b.len()
                ));
            }
            Some(Literal::fixed(b.clone()))
        }
        // A quoted default for any other type is the value in text form
        // ('2024-01-02', '1.50', hex for BINARY). It must become a literal
        // of the column's own type: a string literal under a DATE column
        // made the metadata writer panic.
        (DefaultLiteral::String(s), _) => typed_default_from_text(s, target)?,
        _ => None,
    };
    if let Some(lit) = &lit {
        // The metadata writer serialises defaults with try_into_json and
        // panics when that fails; refuse such a value here instead.
        lit.clone()
            .try_into_json(target)
            .map_err(|e| format!("DEFAULT literal cannot be stored as {target}: {e}"))?;
    }
    Ok(lit)
}

/// Parse a DEFAULT given as text into a literal of `target`, through the
/// Iceberg JSON form. Numbers and booleans are read as JSON, everything else
/// as a JSON string. Timestamps also take a space between date and time,
/// and timestamptz takes `Z` or no offset as UTC.
fn typed_default_from_text(
    text: &str,
    target: &iceberg::spec::Type,
) -> Result<Option<iceberg::spec::Literal>, String> {
    use iceberg::spec::{PrimitiveType, Type};

    let invalid =
        |e: &dyn std::fmt::Display| format!("'{text}' is not a valid {target} value: {e}");
    let trimmed = text.trim();
    let json = match target {
        Type::Primitive(
            PrimitiveType::Int
            | PrimitiveType::Long
            | PrimitiveType::Float
            | PrimitiveType::Double
            | PrimitiveType::Boolean,
        ) => serde_json::from_str::<serde_json::Value>(&trimmed.to_ascii_lowercase())
            .map_err(|e| invalid(&e))?,
        Type::Primitive(
            PrimitiveType::Timestamp
            | PrimitiveType::TimestampNs
            | PrimitiveType::Timestamptz
            | PrimitiveType::TimestamptzNs,
        ) => {
            let mut ts = trimmed.replacen(' ', "T", 1);
            if matches!(
                target,
                Type::Primitive(PrimitiveType::Timestamptz | PrimitiveType::TimestamptzNs)
            ) {
                if let Some(utc) = ts.strip_suffix('Z') {
                    ts = format!("{utc}+00:00");
                } else if !ts[ts.find('T').map_or(0, |t| t + 1)..].contains(['+', '-']) {
                    ts.push_str("+00:00");
                }
            }
            serde_json::Value::String(ts)
        }
        Type::Primitive(PrimitiveType::Decimal { precision, scale }) => {
            // Rescaling to the column's scale rounds; refuse a value that
            // would not be stored exactly.
            let digits = trimmed.trim_start_matches(['+', '-']);
            let (int_part, frac_part) = digits.split_once('.').unwrap_or((digits, ""));
            let int_digits = int_part.trim_start_matches('0').len() as u32;
            let frac_digits = frac_part.trim_end_matches('0').len() as u32;
            if frac_digits > *scale || int_digits > precision.saturating_sub(*scale) {
                return Err(invalid(&format!(
                    "it does not fit DECIMAL({precision},{scale}) exactly"
                )));
            }
            serde_json::Value::String(trimmed.to_string())
        }
        _ => serde_json::Value::String(trimmed.to_string()),
    };
    iceberg::spec::Literal::try_from_json(json, target).map_err(|e| invalid(&e))
}

/// Decide whether a CREATE TABLE definition requires Iceberg format-version 3.
///
/// Triggers V3 when any column uses a V3-only SQL type (nanosec timestamps)
/// or when any column carries a write-default through the Iceberg schema.
pub fn requires_v3_features(
    column_defs: &[sqlparser::ast::ColumnDef],
    iceberg_schema: &IcebergSchema,
) -> bool {
    use sqe_sql::is_v3_only_type;

    // Nanosecond timestamps and other V3-only SQL types trigger V3.
    if column_defs.iter().any(|c| is_v3_only_type(&c.data_type)) {
        return true;
    }

    // A variant nested in a ROW / ARRAY / MAP column, or a write_default or
    // initial_default, means V3 too.
    schema_has_variant(iceberg_schema)
        || iceberg_schema
            .as_struct()
            .fields()
            .iter()
            .any(|f| f.write_default.is_some() || f.initial_default.is_some())
}

/// Build the table-properties map that signals the desired Iceberg format
/// version to a REST catalog (Polaris, Tabular, etc).
///
/// The Iceberg REST `CreateTableRequest` has no dedicated `format-version`
/// field; the spec uses the reserved `format-version` table property to
/// communicate the version at create time. iceberg-rust currently does not
/// auto-translate `TableCreation.format_version` into this property, so we
/// set it explicitly.
pub(crate) fn format_version_properties(
    format_version: FormatVersion,
) -> std::collections::HashMap<String, String> {
    let mut props = std::collections::HashMap::new();
    let value = match format_version {
        FormatVersion::V1 => "1",
        FormatVersion::V2 => "2",
        FormatVersion::V3 => "3",
    };
    props.insert("format-version".to_string(), value.to_string());
    props
}

/// Format-version table properties, gated by catalog backend.
///
/// The reserved `format-version` property is a REST-only workaround (see
/// [`format_version_properties`]). Non-REST catalogs (Glue, S3 Tables, HMS,
/// JDBC) read `TableCreation.format_version` directly and reject the reserved
/// property at `create_table` with "Table properties should not contain
/// reserved properties, but got: [format-version]". So we emit it only for the
/// REST backend; other backends get an empty map and rely on the builder's
/// `.format_version(...)` field.
pub(crate) fn format_version_props_for_backend(
    backend: &sqe_core::config::CatalogBackend,
    format_version: FormatVersion,
) -> std::collections::HashMap<String, String> {
    if matches!(backend, sqe_core::config::CatalogBackend::Rest) {
        format_version_properties(format_version)
    } else {
        std::collections::HashMap::new()
    }
}

/// Resolve the catalog a write statement targets: the explicit 3-part qualifier
/// from the statement if present, else the session's connection catalog
/// (`default_catalog`, set from the Trino `catalog=` header or a Flight default),
/// else `None` (the configured default warehouse). This lets unqualified
/// DDL/writes from a client connected to a non-default (polaris-auto workspace)
/// catalog land in that catalog -- the case a dbt/Trino connection hits, since
/// it sets the catalog once on the connection rather than in every statement.
pub(crate) fn resolve_target_catalog(
    explicit: Option<String>,
    session: &Session,
) -> Option<String> {
    explicit.or_else(|| session.default_catalog.clone())
}

/// Ensure `namespace` exists in `catalog`, creating it if missing. Idempotent:
/// treats already-exists (including losing a concurrent create) as success.
/// Logs on a real create so namespace creation is visible alongside the
/// "Creating empty table" line. Used as defense-in-depth before CREATE TABLE /
/// CTAS so a workspace catalog whose CREATE SCHEMA did not land still gets the
/// namespace, instead of failing opaquely with "namespace does not exist".
pub(crate) async fn ensure_namespace(
    catalog: &dyn Catalog,
    namespace: &NamespaceIdent,
) -> sqe_core::Result<()> {
    if catalog.namespace_exists(namespace).await.unwrap_or(false) {
        return Ok(());
    }
    match catalog
        .create_namespace(namespace, std::collections::HashMap::new())
        .await
    {
        Ok(_) => {
            info!(namespace = ?namespace, "Created namespace (auto, for table create)");
            Ok(())
        }
        Err(_) if catalog.namespace_exists(namespace).await.unwrap_or(false) => Ok(()),
        Err(e) => Err(SqeError::Catalog(format!(
            "Failed to ensure namespace: {e}"
        ))),
    }
}

/// Translate a sqlparser `PARTITIONED BY (...)` clause into an Iceberg
/// [`UnboundPartitionSpec`]. Supports the six standard transforms:
///
/// | SQL              | Transform              |
/// |------------------|------------------------|
/// | `col`            | `Identity`             |
/// | `year(col)`      | `Year`                 |
/// | `month(col)`     | `Month`                |
/// | `day(col)`       | `Day`                  |
/// | `hour(col)`      | `Hour`                 |
/// | `bucket(N, col)` | `Bucket(N)`            |
/// | `truncate(L, col)` | `Truncate(L)`        |
///
/// The partition field name is auto-derived following the Iceberg
/// convention: `<col>` for identity, `<col>_<transform>` for time
/// transforms, `<col>_bucket_<N>` for bucket, `<col>_trunc_<L>` for
/// truncate. Source column ids come from the table's iceberg schema.
///
/// Returns `Ok(None)` when no `PARTITIONED BY` clause is present so
/// callers can pass the result to `TableCreation::builder().partition_spec_opt()`
/// directly.
pub(crate) fn build_partition_spec(
    partition_by: Option<&sqlparser::ast::Expr>,
    iceberg_schema: &IcebergSchema,
) -> sqe_core::Result<Option<iceberg::spec::UnboundPartitionSpec>> {
    use iceberg::spec::UnboundPartitionSpec;
    use sqlparser::ast::Expr;

    let Some(expr) = partition_by else {
        return Ok(None);
    };

    // The PARTITIONED BY clause may be a single expression or a tuple
    // of expressions. sqlparser models multi-column partitioning as
    // `Expr::Tuple(Vec<Expr>)`; single-column as the bare expression.
    let exprs: Vec<&Expr> = match expr {
        Expr::Tuple(items) => items.iter().collect(),
        Expr::Nested(inner) => match inner.as_ref() {
            Expr::Tuple(items) => items.iter().collect(),
            other => vec![other],
        },
        other => vec![other],
    };

    // Iceberg V2 expects partition field ids to be unique across all
    // partition specs. By spec, fresh specs start their field ids at
    // 1000 and increment by 1 per field. iceberg-rust's UnboundPartitionSpec
    // serializes `field-id: null` when None, which Polaris's REST
    // endpoint rejects. Assigning the standard 1000+ ids up front keeps
    // the wire format compatible.
    let mut fields = Vec::with_capacity(exprs.len());
    for (next_field_id, partition_expr) in (1000_i32..).zip(exprs) {
        let (source_name, target_name, transform) = parse_partition_transform(partition_expr)?;
        let source_id = iceberg_schema
            .as_struct()
            .fields()
            .iter()
            .find(|f| f.name == source_name)
            .map(|f| f.id)
            .ok_or_else(|| {
                SqeError::with_code(
                    SqeErrorCode::ColumnNotFound,
                    format!("PARTITIONED BY references unknown column '{source_name}'"),
                )
            })?;
        fields.push(unbound_partition_field(
            source_id,
            Some(next_field_id),
            target_name,
            transform,
        )?);
    }

    let spec = UnboundPartitionSpec::builder()
        .with_spec_id(0)
        .add_partition_fields(fields)
        .map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                format!("Invalid PARTITIONED BY clause: {e}"),
            )
        })?
        .build();

    Ok(Some(spec))
}

/// A single-source partition field. Its fields are private, so every SQE
/// spec edit (CTAS, ALTER, Trino `partitioning`) builds one through here.
pub(crate) fn unbound_partition_field(
    source_id: i32,
    field_id: Option<i32>,
    name: String,
    transform: iceberg::spec::Transform,
) -> sqe_core::Result<iceberg::spec::UnboundPartitionField> {
    iceberg::spec::UnboundPartitionField::builder()
        .source_ids(vec![source_id])
        .field_id_opt(field_id)
        .name(name)
        .transform(transform)
        .build()
        .map_err(invalid_partition)
}

pub(crate) fn invalid_partition(e: iceberg::Error) -> SqeError {
    SqeError::with_code(
        SqeErrorCode::InvalidArguments,
        format!("Invalid partitioning: {e}"),
    )
}

/// Parse a raw partition transform SQL fragment such as `year(ts)`,
/// `bucket(16, user_id)`, or a bare column name `region`, returning
/// `(source_column, target_name, Transform)`.
///
/// Used by the partition-evolution handler (ALTER TABLE ADD/DROP/REPLACE
/// PARTITION FIELD) so it can share the exact same transform vocabulary as
/// CREATE TABLE's `PARTITIONED BY` clause.
pub fn parse_partition_transform_sql(
    transform_sql: &str,
) -> sqe_core::Result<(String, String, iceberg::spec::Transform)> {
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    let dialect = GenericDialect {};
    let mut parser = Parser::new(&dialect)
        .try_with_sql(transform_sql)
        .map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ParseError,
                format!("Failed to lex partition transform '{transform_sql}': {e}"),
            )
        })?;
    let expr = parser.parse_expr().map_err(|e| {
        SqeError::with_code(
            SqeErrorCode::ParseError,
            format!("Failed to parse partition transform '{transform_sql}': {e}"),
        )
    })?;
    parse_partition_transform(&expr)
}

/// Parse a single partition expression into `(source_column, target_name, Transform)`.
fn parse_partition_transform(
    expr: &sqlparser::ast::Expr,
) -> sqe_core::Result<(String, String, iceberg::spec::Transform)> {
    use iceberg::spec::Transform;
    use sqlparser::ast::{Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Value};

    match expr {
        // Bare column name = identity transform.
        Expr::Identifier(ident) => Ok((
            ident.value.clone(),
            ident.value.clone(),
            Transform::Identity,
        )),
        // Compound identifier (e.g. `t.col`) — take the last segment.
        Expr::CompoundIdentifier(parts) => {
            let name = parts.last().map(|p| p.value.clone()).ok_or_else(|| {
                SqeError::with_code(
                    SqeErrorCode::InvalidArguments,
                    "PARTITIONED BY: empty compound identifier".to_string(),
                )
            })?;
            Ok((name.clone(), name, Transform::Identity))
        }
        // Function call: year(col), bucket(N, col), truncate(L, col), etc.
        Expr::Function(func) => {
            let fn_name = func
                .name
                .0
                .last()
                .and_then(|p| p.as_ident())
                .map(|id| id.value.to_ascii_lowercase())
                .ok_or_else(|| {
                    SqeError::with_code(
                        SqeErrorCode::InvalidArguments,
                        "PARTITIONED BY: function call without a name".to_string(),
                    )
                })?;
            let args = match &func.args {
                FunctionArguments::List(list) => &list.args,
                _ => {
                    return Err(SqeError::with_code(
                        SqeErrorCode::InvalidArguments,
                        format!("PARTITIONED BY: unsupported argument form for {fn_name}()"),
                    ));
                }
            };

            // Extract the bare-expr arguments out of FunctionArg.
            let bare_args: Vec<&Expr> = args
                .iter()
                .filter_map(|a| match a {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Some(e),
                    _ => None,
                })
                .collect();

            // Helper closures.
            let column_name = |arg: &Expr| -> sqe_core::Result<String> {
                match arg {
                    // Fold the partition-by column ref so it matches the folded
                    // stored column name (#337).
                    Expr::Identifier(id) => Ok(fold_unquoted_ident(id)),
                    Expr::CompoundIdentifier(parts) => {
                        parts.last().map(fold_unquoted_ident).ok_or_else(|| {
                            SqeError::with_code(
                                SqeErrorCode::InvalidArguments,
                                format!("PARTITIONED BY {fn_name}(): empty compound identifier"),
                            )
                        })
                    }
                    other => Err(SqeError::with_code(
                        SqeErrorCode::InvalidArguments,
                        format!("PARTITIONED BY {fn_name}(): expected column name, got {other}"),
                    )),
                }
            };
            let int_arg = |arg: &Expr| -> sqe_core::Result<u32> {
                match arg {
                    Expr::Value(v) => match &v.value {
                        Value::Number(n, _) => n.parse::<u32>().map_err(|e| {
                            SqeError::with_code(
                                SqeErrorCode::InvalidArguments,
                                format!("PARTITIONED BY {fn_name}(): integer parameter '{n}': {e}"),
                            )
                        }),
                        other => Err(SqeError::with_code(
                            SqeErrorCode::InvalidArguments,
                            format!("PARTITIONED BY {fn_name}(): expected integer, got {other}"),
                        )),
                    },
                    other => Err(SqeError::with_code(
                        SqeErrorCode::InvalidArguments,
                        format!(
                            "PARTITIONED BY {fn_name}(): expected integer literal, got {other}"
                        ),
                    )),
                }
            };

            match fn_name.as_str() {
                "year" | "years" => {
                    if bare_args.len() != 1 {
                        return Err(SqeError::with_code(
                            SqeErrorCode::InvalidArguments,
                            "PARTITIONED BY year(): expected exactly one column",
                        ));
                    }
                    let col = column_name(bare_args[0])?;
                    Ok((col.clone(), format!("{col}_year"), Transform::Year))
                }
                "month" | "months" => {
                    if bare_args.len() != 1 {
                        return Err(SqeError::with_code(
                            SqeErrorCode::InvalidArguments,
                            "PARTITIONED BY month(): expected exactly one column",
                        ));
                    }
                    let col = column_name(bare_args[0])?;
                    Ok((col.clone(), format!("{col}_month"), Transform::Month))
                }
                "day" | "days" => {
                    if bare_args.len() != 1 {
                        return Err(SqeError::with_code(
                            SqeErrorCode::InvalidArguments,
                            "PARTITIONED BY day(): expected exactly one column",
                        ));
                    }
                    let col = column_name(bare_args[0])?;
                    Ok((col.clone(), format!("{col}_day"), Transform::Day))
                }
                "hour" | "hours" => {
                    if bare_args.len() != 1 {
                        return Err(SqeError::with_code(
                            SqeErrorCode::InvalidArguments,
                            "PARTITIONED BY hour(): expected exactly one column",
                        ));
                    }
                    let col = column_name(bare_args[0])?;
                    Ok((col.clone(), format!("{col}_hour"), Transform::Hour))
                }
                "bucket" => {
                    if bare_args.len() != 2 {
                        return Err(SqeError::with_code(
                            SqeErrorCode::InvalidArguments,
                            "PARTITIONED BY bucket(N, col): expected exactly two arguments",
                        ));
                    }
                    let n = int_arg(bare_args[0])?;
                    let col = column_name(bare_args[1])?;
                    Ok((
                        col.clone(),
                        format!("{col}_bucket_{n}"),
                        Transform::Bucket(n),
                    ))
                }
                "truncate" => {
                    if bare_args.len() != 2 {
                        return Err(SqeError::with_code(
                            SqeErrorCode::InvalidArguments,
                            "PARTITIONED BY truncate(L, col): expected exactly two arguments",
                        ));
                    }
                    let l = int_arg(bare_args[0])?;
                    let col = column_name(bare_args[1])?;
                    Ok((
                        col.clone(),
                        format!("{col}_trunc_{l}"),
                        Transform::Truncate(l),
                    ))
                }
                "void" => {
                    if bare_args.len() != 1 {
                        return Err(SqeError::with_code(
                            SqeErrorCode::InvalidArguments,
                            "PARTITIONED BY void(col): expected exactly one column",
                        ));
                    }
                    let col = column_name(bare_args[0])?;
                    Ok((col.clone(), format!("{col}_null"), Transform::Void))
                }
                other => Err(SqeError::with_code(
                    SqeErrorCode::NotSupported,
                    format!(
                        "PARTITIONED BY: unsupported transform '{other}'. \
                     Supported: identity (bare column), year, month, day, hour, \
                     bucket(N, col), truncate(L, col), void."
                    ),
                )),
            }
        }
        other => Err(SqeError::with_code(
            SqeErrorCode::NotSupported,
            format!("PARTITIONED BY: unsupported expression form: {other}"),
        )),
    }
}

#[cfg(test)]
mod tests {
    mod partition_transform_errors;

    use super::*;
    use arrow_schema::{DataType, Field, TimeUnit};
    use sqlparser::ast::{DataType as SqlType, ExactNumberInfo, TimezoneInfo};

    /// #412: a write source with an unbounded sort is refused at plan time
    /// when the sort grant cannot hold one merge buffer per input partition,
    /// with the same typed error a sorted SELECT gets; the same plan with a
    /// small fan-in is admitted and streams.
    #[tokio::test]
    async fn sorted_write_source_is_gated_by_merge_headroom() {
        use arrow_array::Int64Array;
        use datafusion::prelude::SessionConfig;

        let mut config = write_test_config();
        // 8 MiB is the grant floor; a quarter of it is merge headroom (2 MiB),
        // which holds 32 merge buffers of 64 KiB and not 64.
        config.query.max_query_memory = "8MB".to_string();
        let handler = WriteHandler::new(config);

        let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "a",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![3, 1, 2])) as _],
        )
        .unwrap();
        let source = |target_partitions: usize| {
            let ctx = DFSessionContext::new_with_config(
                SessionConfig::new().with_target_partitions(target_partitions),
            );
            ctx.register_table(
                "t",
                Arc::new(MemTable::try_new(Arc::clone(&schema), vec![vec![batch.clone()]]).unwrap()),
            )
            .unwrap();
            ctx
        };

        let refused = handler
            .execute_source_stream(
                source(64).sql("SELECT a FROM t ORDER BY a").await.unwrap(),
                "test",
            )
            .await
            .err()
            .expect("64-way merge must not fit a 2 MiB headroom");
        assert_eq!(
            refused.error_code(),
            SqeErrorCode::ExceededQueryMemoryLimit,
            "{refused}"
        );
        assert!(
            refused.to_string().contains("sort merge admission failed"),
            "{refused}"
        );
        assert!(
            refused
                .to_string()
                .contains("test with sort-on-write (ORDER BY)")
                && refused.to_string().contains("Write without the sort hint"),
            "refusal must name the statement shape and remedy: {refused}"
        );

        let stream = handler
            .execute_source_stream(
                source(2).sql("SELECT a FROM t ORDER BY a").await.unwrap(),
                "test",
            )
            .await
            .expect("2-way merge fits");
        let rows: usize = datafusion::physical_plan::common::collect(stream)
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 3);
    }

    /// 905: partitioned writes are bounded by default and charge the pool.
    #[test]
    fn fanout_limits_default_to_bounded_with_pool() {
        use datafusion::execution::memory_pool::{MemoryPool, UnboundedMemoryPool};
        let handler = WriteHandler::new(write_test_config());
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());

        let limits = handler.fanout_limits(Some(pool));
        assert!(limits.is_bounded(), "both knobs at 0 must auto-derive caps");
        assert!(
            limits.max_open >= 8 && limits.max_open <= 64,
            "{}",
            limits.max_open
        );
        assert!(limits.byte_budget > 0);
        assert!(
            limits.pool.is_some(),
            "pool is forwarded for shared accounting"
        );

        let mut config = write_test_config();
        config.query.fanout_max_open_writers = 3;
        let limits = WriteHandler::new(config).fanout_limits(None);
        assert_eq!(limits.max_open, 3, "explicit cap wins over auto");
        assert!(limits.byte_budget > 0, "budget still auto-derived");
        assert!(limits.pool.is_none());

        let mut config = write_test_config();
        config.query.write_buffer_tracking = false;
        assert!(
            !WriteHandler::new(config).fanout_limits(None).is_bounded(),
            "write_buffer_tracking = false is the escape hatch"
        );
    }

    // -------------------------------------------------------------------------
    // target-catalog resolution: explicit qualifier -> session catalog -> default
    // -------------------------------------------------------------------------

    #[test]
    fn create_table_arrow_fields_folds_unquoted_names() {
        // #337: unquoted column names fold to lowercase in the stored schema;
        // double-quoted names keep their case.
        use sqlparser::parser::Parser;
        let sql = r#"CREATE TABLE t (testInteger int, "KeepMe" int)"#;
        let stmts = Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, sql).unwrap();
        let cols = match &stmts[0] {
            Statement::CreateTable(ct) => &ct.columns,
            other => panic!("expected CreateTable, got {other:?}"),
        };
        let fields = create_table_arrow_fields(cols, false).unwrap();
        let names: Vec<&str> = fields.iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["testinteger", "KeepMe"]);
    }

    #[test]
    fn resolve_target_catalog_prefers_explicit_then_session() {
        let mut session = sqe_core::Session::new(
            "u".to_string(),
            sqe_core::SecretString::new("t".to_string()),
            None,
            chrono::Utc::now(),
            vec![],
        );
        // No explicit qualifier, no connection catalog -> None (default warehouse).
        assert_eq!(resolve_target_catalog(None, &session), None);

        // Unqualified statement uses the session's connection catalog (the dbt /
        // Trino case: catalog set once on the connection).
        session.default_catalog = Some("ws_team_a".to_string());
        assert_eq!(
            resolve_target_catalog(None, &session),
            Some("ws_team_a".to_string())
        );

        // An explicit 3-part qualifier wins over the connection catalog.
        assert_eq!(
            resolve_target_catalog(Some("other_wh".to_string()), &session),
            Some("other_wh".to_string())
        );
    }

    /// Horizon's refusal of a client-chosen location triggers the retry
    /// without one; every other create failure is returned as it came.
    #[test]
    fn only_a_refused_location_retries_the_create() {
        let refused = iceberg::Error::new(
            iceberg::ErrorKind::Unexpected,
            "Creating a table with an explicit location is not allowed  \
             [BadRequestException, HTTP 400]",
        );
        assert!(refuses_explicit_location(&refused));
        for other in [
            "Table already exists",
            "location overlaps with another table",
            "Forbidden: not allowed",
        ] {
            let e = iceberg::Error::new(iceberg::ErrorKind::Unexpected, other);
            assert!(!refuses_explicit_location(&e), "{other}");
        }
    }

    /// A write to a `[catalogs.<name>]` entry is built from that entry, not
    /// from the legacy `[catalog]` block: before, CREATE / INSERT / DML on
    /// `sf.schema.t` in a config of only `[catalogs.sf]` went to the legacy
    /// block's placeholder URL while SELECT read the right catalog.
    #[test]
    fn a_write_to_a_named_catalog_uses_that_catalog() {
        let legacy_only = write_test_config();
        assert_eq!(configured_write_target(&legacy_only, None), None);
        assert_eq!(configured_write_target(&legacy_only, Some("iceberg")), None);
        assert_eq!(configured_write_target(&legacy_only, Some("test_wh")), None);

        let mut named = write_test_config();
        let mut sf = named.catalog.clone();
        sf.catalog_url = "https://horizon.example/polaris/api/catalog".to_string();
        sf.warehouse = "SQE_INTEROP".to_string();
        named.catalogs.insert("sf".to_string(), sf.clone());
        named.catalogs.insert("other".to_string(), sf);
        assert_eq!(
            configured_write_target(&named, Some("sf")).as_deref(),
            Some("sf")
        );
        assert_eq!(
            configured_write_target(&named, Some("other")).as_deref(),
            Some("other")
        );
        // Unqualified: the legacy block is a dropped placeholder, so the
        // default catalog (first by name) takes the write.
        assert_eq!(
            configured_write_target(&named, None).as_deref(),
            Some("other")
        );
        // A name no block declares keeps the old path (Polaris discovery).
        assert_eq!(configured_write_target(&named, Some("ws_team_a")), None);

        // The legacy block named as the default stays on the legacy path.
        named.query.default_catalog = Some("iceberg".to_string());
        assert_eq!(configured_write_target(&named, None), None);
        assert_eq!(configured_write_target(&named, Some("iceberg")), None);
        assert_eq!(
            configured_write_target(&named, Some("sf")).as_deref(),
            Some("sf")
        );
    }

    /// Lineage labels a write with the catalog it resolves against, not the
    /// configured default: explicit qualifier, then the session catalog.
    #[test]
    fn lineage_target_parts_follow_the_write_catalog() {
        use sqlparser::ast::Ident;
        let config = write_test_config();
        let mut session = test_session(Some("sales"));
        let bare = ObjectName::from(vec![Ident::new("t")]);
        let ident = resolve_table_ident(&bare, &session).unwrap();
        assert_eq!(
            lineage_target_parts(&config, &session, &bare, &ident),
            (
                config.resolve_default_catalog(),
                "sales".to_string(),
                "t".to_string()
            )
        );

        session.default_catalog = Some("workspace1".to_string());
        assert_eq!(
            lineage_target_parts(&config, &session, &bare, &ident).0,
            "workspace1"
        );

        let full = ObjectName::from(vec![Ident::new("ws2"), Ident::new("s"), Ident::new("t")]);
        let ident = resolve_table_ident(&full, &session).unwrap();
        assert_eq!(
            lineage_target_parts(&config, &session, &full, &ident),
            ("ws2".to_string(), "s".to_string(), "t".to_string())
        );
    }

    /// An INSERT's lineage wrapper carries the target table's columns, so the
    /// output fields are the table's (`country, seg, n`), not the SELECT's
    /// (`country, segment, Int64(1)`).
    #[tokio::test]
    async fn insert_lineage_names_fields_after_the_target_table() {
        let ctx = DFSessionContext::new();
        let customers = Arc::new(arrow_schema::Schema::new(vec![
            Field::new("country", DataType::Utf8, false),
            Field::new("segment", DataType::Utf8, false),
        ]));
        ctx.register_table(
            "customers",
            Arc::new(MemTable::try_new(customers, vec![vec![]]).unwrap()),
        )
        .unwrap();
        let source = ctx
            .sql("SELECT country, segment, 1 FROM customers")
            .await
            .unwrap()
            .logical_plan()
            .clone();
        let target = arrow_schema::Schema::new(vec![
            Field::new("country", DataType::Utf8, true),
            Field::new("seg", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
        ]);
        let wrapper =
            build_lineage_insert_plan(source, Some(target), "workspace1", "default", "lin_probe")
                .unwrap();
        let lookup: sqe_lineage::extract::CatalogLookup =
            Arc::new(|n: &str| sqe_lineage::extract::CatalogInfo::new(n, None));
        let (_, outputs) = sqe_lineage::extract::extract_lineage(&wrapper, &lookup);
        let fields: Vec<&str> = outputs[0]
            .facets
            .schema
            .as_ref()
            .unwrap()
            .fields
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(fields, ["country", "seg", "n"]);
        let lineage = outputs[0].facets.columnLineage.as_ref().unwrap();
        assert_eq!(
            lineage.fields["seg"].inputFields[0].field, "segment",
            "seg is fed by customers.segment"
        );
        assert!(lineage.fields["n"].inputFields.is_empty());

        // After the commit the write records its snapshot on the wrapper;
        // the extractor reports it as the OL `version` facet and nothing else
        // about the output changes.
        let mut plan_out = Some(sqe_lineage::PlanOrHint::Plan(Box::new(wrapper)));
        record_lineage_snapshot(&mut plan_out, Some(4205761418235361718));
        let Some(sqe_lineage::PlanOrHint::Plan(recorded)) = plan_out else {
            panic!("wrapper kept")
        };
        let (_, outputs) = sqe_lineage::extract::extract_lineage(&recorded, &lookup);
        assert_eq!(
            outputs[0].facets.version.as_ref().unwrap().datasetVersion,
            "4205761418235361718"
        );
        assert_eq!(outputs[0].name, "default.lin_probe");
        assert_eq!(outputs[0].facets.schema.as_ref().unwrap().fields.len(), 3);

        // No snapshot (empty write, INSERT OVERWRITE): nothing recorded.
        let mut untouched = Some(sqe_lineage::PlanOrHint::Plan(recorded));
        record_lineage_snapshot(&mut untouched, None);
        assert!(matches!(untouched, Some(sqe_lineage::PlanOrHint::Plan(_))));
    }

    fn test_session(default_schema: Option<&str>) -> sqe_core::Session {
        let mut session = sqe_core::Session::new(
            "u".to_string(),
            sqe_core::SecretString::new("t".to_string()),
            None,
            chrono::Utc::now(),
            vec![],
        );
        session.default_schema = default_schema.map(|s| s.to_string());
        session
    }

    #[test]
    fn resolve_table_ident_table() {
        use sqlparser::ast::Ident;
        // (label, session schema, name parts, expected namespace, expected table)
        type Case<'a> = (&'a str, Option<&'a str>, &'a [&'a str], &'a str, &'a str);
        let cases: [Case; 5] = [
            // #357: an unqualified write target resolves against the session's
            // X-Trino-Schema, matching the read path, not the hard-coded
            // `default`.
            (
                "resolve_table_ident_unqualified_uses_session_schema",
                Some("sesstest"),
                &["s357"],
                "sesstest",
                "s357",
            ),
            // No session schema set (and empty-string treated as unset) ->
            // `default`.
            (
                "resolve_table_ident_unqualified_falls_back_to_default/unset",
                None,
                &["s357"],
                "default",
                "s357",
            ),
            (
                "resolve_table_ident_unqualified_falls_back_to_default/empty",
                Some(""),
                &["s357"],
                "default",
                "s357",
            ),
            // A 2- or 3-part name already names its namespace; the session
            // schema must not override it.
            (
                "resolve_table_ident_qualified_names_unchanged/two_parts",
                Some("sesstest"),
                &["otherns", "t"],
                "otherns",
                "t",
            ),
            (
                "resolve_table_ident_qualified_names_unchanged/three_parts",
                Some("sesstest"),
                &["cat", "otherns", "t"],
                "otherns",
                "t",
            ),
        ];
        let mut failures = Vec::new();
        for (label, schema, parts, namespace, table) in cases {
            let name = ObjectName::from(parts.iter().map(|p| Ident::new(*p)).collect::<Vec<_>>());
            let ident = resolve_table_ident(&name, &test_session(schema)).unwrap();
            if ident.namespace() != &NamespaceIdent::new(namespace.to_string())
                || ident.name() != table
            {
                failures.push(format!(
                    "{label}: got {:?}.{}, want {namespace}.{table}",
                    ident.namespace(),
                    ident.name()
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // -------------------------------------------------------------------------
    // format-version property gating by catalog backend
    // -------------------------------------------------------------------------

    #[test]
    fn format_version_property_only_for_rest_backend() {
        use sqe_core::config::CatalogBackend;

        // REST: the reserved `format-version` property IS emitted. iceberg-rust's
        // REST create_table does not translate TableCreation.format_version, so
        // Polaris reads the version from this property.
        let rest = format_version_props_for_backend(&CatalogBackend::Rest, FormatVersion::V2);
        assert_eq!(
            rest.get("format-version").map(String::as_str),
            Some("2"),
            "REST backend must carry the format-version property"
        );

        // Non-REST backends honor TableCreation.format_version directly and
        // REJECT `format-version` as a reserved property at create_table.
        // Regression test for the Glue CREATE TABLE failure: "Table properties
        // should not contain reserved properties, but got: [format-version]".
        let glue = format_version_props_for_backend(
            &CatalogBackend::Glue {
                region: "eu-central-1".to_string(),
                warehouse: String::new(),
                endpoint: None,
            },
            FormatVersion::V2,
        );
        assert!(
            glue.is_empty(),
            "Glue backend must not carry the reserved format-version property, got: {glue:?}"
        );

        let s3tables = format_version_props_for_backend(
            &CatalogBackend::S3tables {
                table_bucket_arn: "arn:aws:s3tables:eu-west-1:123456789012:bucket/b".to_string(),
                endpoint_url: None,
            },
            FormatVersion::V3,
        );
        assert!(
            s3tables.is_empty(),
            "S3 Tables backend must not carry the reserved format-version property"
        );
    }

    /// A user's own `TBLPROPERTIES ('format-version' = '3')` is a reserved
    /// property too: Glue rejected the CREATE TABLE with it (#854). The
    /// version still reaches the table via `TableCreation.format_version`.
    #[test]
    fn a_user_format_version_option_is_dropped_for_non_rest_backends() {
        use sqlparser::ast::{Expr, Ident, SqlOption, Value};

        let options = [
            SqlOption::KeyValue {
                key: Ident::new("format-version"),
                value: Expr::value(Value::SingleQuotedString("3".into())),
            },
            SqlOption::KeyValue {
                key: Ident::new("write.delete.mode"),
                value: Expr::value(Value::SingleQuotedString("merge-on-read".into())),
            },
        ];
        let props = create_table_properties(false, FormatVersion::V3, &options);
        assert_eq!(props.get("format-version"), None, "{props:?}");
        assert_eq!(
            props.get("write.delete.mode").map(String::as_str),
            Some("merge-on-read")
        );

        let props = create_table_properties(true, FormatVersion::V3, &options);
        assert_eq!(props.get("format-version").map(String::as_str), Some("3"));
        assert_eq!(
            props.get("write.delete.mode").map(String::as_str),
            Some("merge-on-read")
        );
    }

    // -------------------------------------------------------------------------
    // build_partition_spec JSON shape (for catalog interop debugging)
    // -------------------------------------------------------------------------

    #[test]
    fn partitioning_on_an_unknown_column_is_a_column_not_found() {
        use iceberg::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, Type};
        let schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![std::sync::Arc::new(NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap();
        let dialect = sqlparser::dialect::GenericDialect {};
        let expr = sqlparser::parser::Parser::new(&dialect)
            .try_with_sql("nope")
            .unwrap()
            .parse_expr()
            .unwrap();
        let err = build_partition_spec(Some(&expr), &schema).unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::ColumnNotFound, "{err}");
        assert!(err.to_string().contains("unknown column 'nope'"), "{err}");
    }

    #[test]
    fn build_partition_spec_emits_polaris_compatible_json() {
        use iceberg::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, Type};
        use std::sync::Arc;

        let schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "region",
                    Type::Primitive(PrimitiveType::String),
                )),
            ])
            .build()
            .unwrap();

        let dialect = sqlparser::dialect::GenericDialect {};
        let mut parser = sqlparser::parser::Parser::new(&dialect)
            .try_with_sql("region")
            .unwrap();
        let expr = parser.parse_expr().unwrap();
        let spec = build_partition_spec(Some(&expr), &schema).unwrap().unwrap();
        let json = serde_json::to_string_pretty(&spec).unwrap();
        eprintln!("PARTITION SPEC JSON:\n{json}");
        // The spec must serialize with kebab-case keys that Polaris recognises.
        assert!(json.contains("\"source-id\": 2"), "json: {json}");
        assert!(json.contains("\"transform\": \"identity\""), "json: {json}");
        assert!(json.contains("\"name\": \"region\""), "json: {json}");
    }

    // -------------------------------------------------------------------------
    // arrow_schema_to_iceberg tests
    // -------------------------------------------------------------------------

    #[test]
    fn test_arrow_schema_to_iceberg_basic() {
        let arrow_schema = ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("value", DataType::Float64, true),
        ]);

        let iceberg_schema = arrow_schema_to_iceberg(&arrow_schema).unwrap();
        let fields: Vec<_> = iceberg_schema.as_struct().fields().to_vec();

        assert_eq!(fields.len(), 3);
        assert_eq!(fields[0].name, "id");
        assert!(fields[0].required);
        assert_eq!(fields[1].name, "name");
        assert!(!fields[1].required);
        assert_eq!(fields[2].name, "value");
        assert!(!fields[2].required);
    }

    #[test]
    fn test_arrow_schema_to_iceberg_empty() {
        let arrow_schema = ArrowSchema::empty();
        let iceberg_schema = arrow_schema_to_iceberg(&arrow_schema).unwrap();
        assert_eq!(iceberg_schema.as_struct().fields().len(), 0);
    }

    #[test]
    fn test_arrow_schema_to_iceberg_wide_schema() {
        // Verify that a schema with many fields produces the correct count and IDs.
        let columns: Vec<Field> = (0..20)
            .map(|i| Field::new(format!("col_{i}"), DataType::Int64, i % 2 == 0))
            .collect();
        let count = columns.len();
        let arrow_schema = ArrowSchema::new(columns);

        let iceberg_schema = arrow_schema_to_iceberg(&arrow_schema).unwrap();
        let fields: Vec<_> = iceberg_schema.as_struct().fields().to_vec();

        assert_eq!(fields.len(), count);
        for (i, field) in fields.iter().enumerate() {
            assert_eq!(field.id, (i + 1) as i32);
            assert_eq!(field.name, format!("col_{i}"));
        }
    }

    #[test]
    fn test_arrow_schema_to_iceberg_various_numeric_types() {
        let arrow_schema = ArrowSchema::new(vec![
            Field::new("i8_col", DataType::Int8, true),
            Field::new("i16_col", DataType::Int16, true),
            Field::new("i32_col", DataType::Int32, true),
            Field::new("i64_col", DataType::Int64, true),
            Field::new("f32_col", DataType::Float32, true),
            Field::new("f64_col", DataType::Float64, true),
        ]);

        // Should convert without error; all numeric types are supported by Iceberg.
        let iceberg_schema = arrow_schema_to_iceberg(&arrow_schema).unwrap();
        assert_eq!(iceberg_schema.as_struct().fields().len(), 6);
    }

    #[test]
    fn test_arrow_schema_to_iceberg_temporal_types() {
        // Iceberg only supports Microsecond precision for timestamps (not Millisecond or
        // Nanosecond). This test verifies the supported subset converts cleanly.
        let arrow_schema = ArrowSchema::new(vec![
            Field::new("date_col", DataType::Date32, true),
            Field::new(
                "ts_us_col",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
        ]);

        let iceberg_schema = arrow_schema_to_iceberg(&arrow_schema).unwrap();
        assert_eq!(iceberg_schema.as_struct().fields().len(), 2);
    }

    #[test]
    fn test_arrow_schema_to_iceberg_millisecond_timestamp_is_unsupported() {
        // The underlying iceberg-rust library rejects Timestamp(Millisecond) — this is a
        // known limitation and the error path must be exercised rather than silently
        // producing a wrong schema.
        let arrow_schema = ArrowSchema::new(vec![Field::new(
            "ts_ms_col",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            true,
        )]);

        let result = arrow_schema_to_iceberg(&arrow_schema);
        assert!(
            result.is_err(),
            "Timestamp(Millisecond) should not convert to Iceberg"
        );
    }

    #[test]
    fn test_arrow_schema_to_iceberg_decimal_type() {
        let arrow_schema = ArrowSchema::new(vec![Field::new(
            "amount",
            DataType::Decimal128(18, 4),
            false,
        )]);

        let iceberg_schema = arrow_schema_to_iceberg(&arrow_schema).unwrap();
        let fields: Vec<_> = iceberg_schema.as_struct().fields().to_vec();

        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].name, "amount");
        assert!(fields[0].required);
    }

    #[test]
    fn test_arrow_schema_to_iceberg_binary_type() {
        let arrow_schema = ArrowSchema::new(vec![Field::new("payload", DataType::Binary, true)]);

        let iceberg_schema = arrow_schema_to_iceberg(&arrow_schema).unwrap();
        assert_eq!(iceberg_schema.as_struct().fields().len(), 1);
    }

    // -------------------------------------------------------------------------
    // sql_type_to_arrow tests (private fn accessed via super::)
    // -------------------------------------------------------------------------

    /// What `sql_type_to_arrow` returns for one row of the scalar table.
    enum ArrowWant {
        Is(DataType),
        /// `NotImplemented` whose message contains this text.
        NotImplemented(&'static str),
    }

    #[test]
    fn sql_type_to_arrow_scalar_table() {
        use sqlparser::ast::{Ident, ObjectName};
        use ArrowWant::{Is, NotImplemented};
        let ts_us = DataType::Timestamp(TimeUnit::Microsecond, None);
        let ts_ns = DataType::Timestamp(TimeUnit::Nanosecond, None);
        let utc = || Some("UTC".into());
        let custom = |name: &str| {
            SqlType::Custom(
                ObjectName::from(vec![Ident::new(name)]),
                vec!["9".to_string()],
            )
        };
        // (label, SQL type, expected)
        let mut cases: Vec<(String, SqlType, ArrowWant)> = Vec::new();
        let mut row = |label: &str, sql: SqlType, want: ArrowWant| {
            cases.push((label.to_string(), sql, want));
        };

        row(
            "test_sql_type_to_arrow_boolean",
            SqlType::Boolean,
            Is(DataType::Boolean),
        );
        for (name, sql, want) in [
            ("tinyint", SqlType::TinyInt(None), DataType::Int8),
            ("int8", SqlType::Int8(None), DataType::Int8),
            ("smallint", SqlType::SmallInt(None), DataType::Int16),
            ("int16", SqlType::Int16, DataType::Int16),
            ("int", SqlType::Int(None), DataType::Int32),
            ("integer", SqlType::Integer(None), DataType::Int32),
            ("int32", SqlType::Int32, DataType::Int32),
            ("bigint", SqlType::BigInt(None), DataType::Int64),
            ("int64", SqlType::Int64, DataType::Int64),
        ] {
            row(
                &format!("test_sql_type_to_arrow_integer_variants/{name}"),
                sql,
                Is(want),
            );
        }
        for (name, sql, want) in [
            (
                "float",
                SqlType::Float(ExactNumberInfo::None),
                DataType::Float32,
            ),
            ("real", SqlType::Real, DataType::Float32),
            (
                "double",
                SqlType::Double(ExactNumberInfo::None),
                DataType::Float64,
            ),
            (
                "double_precision",
                SqlType::DoublePrecision,
                DataType::Float64,
            ),
        ] {
            row(
                &format!("test_sql_type_to_arrow_float_variants/{name}"),
                sql,
                Is(want),
            );
        }
        for (name, sql) in [
            ("varchar", SqlType::Varchar(None)),
            ("text", SqlType::Text),
            ("char", SqlType::Char(None)),
            ("character", SqlType::Character(None)),
            ("char_varying", SqlType::CharVarying(None)),
            ("string", SqlType::String(None)),
            ("uuid", SqlType::Uuid),
        ] {
            row(
                &format!("test_sql_type_to_arrow_string_variants/{name}"),
                sql,
                Is(DataType::Utf8),
            );
        }
        for (name, sql) in [
            ("binary", SqlType::Binary(None)),
            ("varbinary", SqlType::Varbinary(None)),
            ("bytea", SqlType::Bytea),
        ] {
            row(
                &format!("test_sql_type_to_arrow_binary_variants/{name}"),
                sql,
                Is(DataType::Binary),
            );
        }
        row(
            "test_sql_type_to_arrow_date",
            SqlType::Date,
            Is(DataType::Date32),
        );
        // No precision -> defaults to 6 -> Microsecond.
        row(
            "test_sql_type_to_arrow_timestamp_default_precision",
            SqlType::Timestamp(None, TimezoneInfo::None),
            Is(ts_us.clone()),
        );
        // Precision 0-3 widens to Microsecond, the unit Iceberg stores (the
        // way CTAS widens), so `timestamp(3)` columns can be created.
        for p in 0u64..=3 {
            row(
                &format!("test_sql_type_to_arrow_timestamp_low_precision/{p}"),
                SqlType::Timestamp(Some(p), TimezoneInfo::None),
                Is(ts_us.clone()),
            );
            row(
                &format!("test_sql_type_to_arrow_timestamp_low_precision/{p}_with_time_zone"),
                SqlType::Timestamp(Some(p), TimezoneInfo::WithTimeZone),
                Is(DataType::Timestamp(TimeUnit::Microsecond, utc())),
            );
        }
        // Precision 4-6 -> Microsecond.
        for p in 4u64..=6 {
            row(
                &format!("test_sql_type_to_arrow_timestamp_mid_precision/{p}"),
                SqlType::Timestamp(Some(p), TimezoneInfo::None),
                Is(ts_us.clone()),
            );
        }
        // Precision 7+ -> Nanosecond.
        row(
            "test_sql_type_to_arrow_timestamp_high_precision",
            SqlType::Timestamp(Some(9), TimezoneInfo::None),
            Is(ts_ns.clone()),
        );
        // TIMESTAMP_NS(9) lands in sqlparser as DataType::Custom; lowercase
        // maps to the same type (identifiers are case-insensitive).
        row(
            "test_sql_type_to_arrow_timestamp_ns_custom_type",
            custom("TIMESTAMP_NS"),
            Is(ts_ns.clone()),
        );
        row(
            "test_sql_type_to_arrow_timestamp_ns_custom_type/lowercase",
            custom("timestamp_ns"),
            Is(ts_ns.clone()),
        );
        row(
            "test_sql_type_to_arrow_timestamptz_ns_custom_type",
            custom("TIMESTAMPTZ_NS"),
            Is(DataType::Timestamp(TimeUnit::Nanosecond, utc())),
        );
        // Through the parser: locks behaviour across the full parser -> mapper
        // path.
        row(
            "test_sql_type_to_arrow_ns_via_parser/timestamp_ns",
            col_sql_type("TIMESTAMP_NS(9)"),
            Is(ts_ns.clone()),
        );
        row(
            "test_sql_type_to_arrow_ns_via_parser/timestamptz_ns",
            col_sql_type("TIMESTAMPTZ_NS(9)"),
            Is(DataType::Timestamp(TimeUnit::Nanosecond, utc())),
        );
        row(
            "test_sql_type_to_arrow_decimal_full",
            SqlType::Decimal(ExactNumberInfo::PrecisionAndScale(18, 4)),
            Is(DataType::Decimal128(18, 4)),
        );
        // Scale defaults to 0.
        row(
            "test_sql_type_to_arrow_decimal_precision_only",
            SqlType::Decimal(ExactNumberInfo::Precision(10)),
            Is(DataType::Decimal128(10, 0)),
        );
        // Defaults to Decimal128(38, 10).
        row(
            "test_sql_type_to_arrow_decimal_no_info",
            SqlType::Decimal(ExactNumberInfo::None),
            Is(DataType::Decimal128(38, 10)),
        );
        // NUMERIC is the same as DECIMAL in the implementation.
        row(
            "test_sql_type_to_arrow_numeric_alias/decimal",
            SqlType::Decimal(ExactNumberInfo::PrecisionAndScale(12, 2)),
            Is(DataType::Decimal128(12, 2)),
        );
        row(
            "test_sql_type_to_arrow_numeric_alias/numeric",
            SqlType::Numeric(ExactNumberInfo::PrecisionAndScale(12, 2)),
            Is(DataType::Decimal128(12, 2)),
        );
        // JSON has no native Arrow logical type. The Stage-1 path is to alias
        // it to Utf8 so CAST(json_col AS BIGINT|VARCHAR|DOUBLE) rides
        // DataFusion's built-in Utf8 -> target coercion. JSON extraction stays
        // available via the json_extract / json_get_str / json_get_int /
        // json_get_float / json_get_bool UDFs registered at session start.
        row(
            "test_sql_type_to_arrow_json_aliases_to_utf8",
            SqlType::JSON,
            Is(DataType::Utf8),
        );
        // Default TIME (no precision) is microsecond, matching Iceberg's `time`
        // primitive and iceberg-rust's arrow bridge.
        row(
            "test_sql_type_to_arrow_time_default_precision",
            SqlType::Time(None, TimezoneInfo::None),
            Is(DataType::Time64(TimeUnit::Microsecond)),
        );
        // Iceberg's `time` primitive is microsecond-only; precisions 0..=6
        // collapse to Time64(Microsecond). Higher precisions are rejected with
        // a clear NotImplemented since Iceberg has no `time_ns` type.
        for p in 0u64..=6 {
            row(
                &format!("test_sql_type_to_arrow_time_precision_branches/{p}"),
                SqlType::Time(Some(p), TimezoneInfo::None),
                Is(DataType::Time64(TimeUnit::Microsecond)),
            );
        }
        row(
            "test_sql_type_to_arrow_time_precision_branches/9",
            SqlType::Time(Some(9), TimezoneInfo::None),
            NotImplemented("TIME(9)"),
        );
        // TIME WITH TIME ZONE has no Arrow equivalent. Reject with a clear
        // NotImplemented so users see the TIMESTAMP WITH TIME ZONE workaround
        // in the error message.
        row(
            "test_sql_type_to_arrow_time_with_timezone_rejected",
            SqlType::Time(None, TimezoneInfo::WithTimeZone),
            NotImplemented("TIME WITH TIME ZONE"),
        );

        let mut failures = Vec::new();
        for (label, sql, want) in cases {
            match (sql_type_to_arrow(&sql), want) {
                (Ok(got), Is(want)) => {
                    if got != want {
                        failures.push(format!("{label}: got {got:?}, want {want:?}"));
                    }
                }
                (Err(sqe_core::SqeError::NotImplemented(msg)), NotImplemented(text))
                    if msg.contains(text) => {}
                (got, _) => failures.push(format!("{label}: unexpected result {got:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Parse `CREATE TABLE x (c <type_decl>)` and return the column's SQL type,
    /// so struct/row type tests exercise the same AST shape production hits.
    fn col_sql_type(type_decl: &str) -> SqlType {
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;
        let sql = format!("CREATE TABLE x (c {type_decl})");
        let stmts = Parser::parse_sql(&GenericDialect {}, &sql).unwrap();
        match stmts.into_iter().next().unwrap() {
            sqlparser::ast::Statement::CreateTable(ct) => {
                ct.columns.into_iter().next().unwrap().data_type
            }
            _ => panic!("not a CREATE TABLE"),
        }
    }

    #[test]
    fn sql_type_to_arrow_struct_shapes() {
        // (label, type declaration, expected top-level (name, type) fields)
        type Case<'a> = (&'a str, &'a str, Vec<(&'a str, DataType)>);
        let cases: [Case; 3] = [
            // STRUCT<a INT, b VARCHAR> -> Arrow Struct with mapped, named fields.
            (
                "test_sql_type_to_arrow_struct_native",
                "STRUCT<a INT, b VARCHAR>",
                vec![("a", DataType::Int32), ("b", DataType::Utf8)],
            ),
            // #321: Trino ROW(a integer, b varchar) lands as Custom and must map
            // to the same Arrow Struct as the STRUCT<...> spelling.
            (
                "test_sql_type_to_arrow_row_maps_to_struct",
                "ROW(a integer, b varchar)",
                vec![("a", DataType::Int32), ("b", DataType::Utf8)],
            ),
            // Nested struct recurses through the field-type mapping.
            (
                "test_sql_type_to_arrow_nested_struct",
                "STRUCT<inner STRUCT<x BIGINT>>",
                vec![(
                    "inner",
                    DataType::Struct(
                        vec![arrow_schema::Field::new("x", DataType::Int64, true)].into(),
                    ),
                )],
            ),
        ];
        let mut failures = Vec::new();
        for (label, decl, want) in cases {
            let dt = sql_type_to_arrow(&col_sql_type(decl)).unwrap();
            let DataType::Struct(fields) = &dt else {
                failures.push(format!("{label}: expected Struct, got {dt:?}"));
                continue;
            };
            let got: Vec<(&str, &DataType)> = fields
                .iter()
                .map(|f| (f.name().as_str(), f.data_type()))
                .collect();
            let want: Vec<(&str, &DataType)> = want.iter().map(|(n, t)| (*n, t)).collect();
            // The nested field's nullability is not part of the contract.
            let same = got.len() == want.len()
                && got.iter().zip(&want).all(|((gn, gt), (wn, wt))| {
                    gn == wn
                        && match (gt, wt) {
                            (DataType::Struct(g), DataType::Struct(w)) => {
                                g.len() == w.len()
                                    && g.iter().zip(w.iter()).all(|(g, w)| {
                                        g.name() == w.name() && g.data_type() == w.data_type()
                                    })
                            }
                            (g, w) => g == w,
                        }
                });
            if !same {
                failures.push(format!("{label}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn test_sql_type_to_arrow_array_and_map() {
        let list_of = |dt: DataType| {
            DataType::List(std::sync::Arc::new(arrow_schema::Field::new(
                "element", dt, true,
            )))
        };
        for decl in ["ARRAY<INT>", "INT[]"] {
            assert_eq!(
                sql_type_to_arrow(&col_sql_type(decl)).unwrap(),
                list_of(DataType::Int32),
                "{decl}"
            );
        }
        let dt = sql_type_to_arrow(&col_sql_type("MAP(VARCHAR, ARRAY<BIGINT>)")).unwrap();
        let DataType::Map(entries, false) = &dt else {
            panic!("expected Map, got {dt:?}");
        };
        assert_eq!(entries.name(), "key_value");
        assert!(!entries.is_nullable());
        let DataType::Struct(kv) = entries.data_type() else {
            panic!("map entries not a struct: {dt:?}");
        };
        assert_eq!(kv[0].name(), "key");
        assert_eq!(kv[0].data_type(), &DataType::Utf8);
        assert!(!kv[0].is_nullable());
        assert_eq!(
            (kv[1].name().as_str(), kv[1].data_type()),
            ("value", &list_of(DataType::Int64))
        );
        // A JSON element of a v3 table is a variant, as in a struct field.
        assert_eq!(
            sql_type_to_arrow_for(&col_sql_type("ARRAY<JSON>"), true).unwrap(),
            list_of(sqe_core::variant::storage_type())
        );
    }

    #[test]
    fn test_arrow_schema_to_iceberg_assigns_nested_list_and_map_field_ids() {
        let arrow = arrow_schema::Schema::new(vec![
            arrow_schema::Field::new(
                "a",
                sql_type_to_arrow(&col_sql_type("ARRAY<STRUCT<x INT>>")).unwrap(),
                true,
            ),
            arrow_schema::Field::new(
                "m",
                sql_type_to_arrow(&col_sql_type("MAP(VARCHAR, BIGINT)")).unwrap(),
                true,
            ),
        ]);
        let schema = arrow_schema_to_iceberg(&arrow).unwrap();
        let ids: Vec<i32> = (1..=6)
            .filter(|id| schema.field_by_id(*id).is_some())
            .collect();
        assert_eq!(ids, vec![1, 2, 3, 4, 5, 6], "{schema:?}");

        // ALTER TABLE ADD COLUMN: a nested column numbers its fields after
        // the table's highest id.
        let (ty, last) = arrow_column_to_iceberg_type(arrow.field(1), 10).unwrap();
        let iceberg::spec::Type::Map(m) = ty else {
            panic!("expected a map: {ty:?}");
        };
        assert_eq!((m.key_field.id, m.value_field.id, last), (12, 13, 13));
    }

    #[test]
    fn test_timestamps_for_format_version_narrows_ns_to_us_on_v2_only() {
        // #773: `current_timestamp` is ns in DataFusion; v2 has no timestamp_ns.
        use arrow_array::TimestampNanosecondArray;
        use arrow_schema::Field;
        use iceberg::spec::{PrimitiveType, Type};

        let ns = ArrowSchema::new(vec![
            Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
            Field::new(
                "utcts",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
            Field::new("id", DataType::Int64, false),
        ]);

        let v2 = write_schema_for_format_version(&ns, FormatVersion::V2);
        assert_eq!(
            v2.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(
            v2.field(1).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
        );
        assert_eq!(v2.field(2).data_type(), &DataType::Int64);
        let iceberg = arrow_schema_to_iceberg(&v2).unwrap();
        let fields = iceberg.as_struct().fields();
        assert!(matches!(*fields[0].field_type, Type::Primitive(PrimitiveType::Timestamp)));
        assert!(matches!(*fields[1].field_type, Type::Primitive(PrimitiveType::Timestamptz)));

        // The sink casts ns batches onto the (µs) table schema.
        let stamped = sqe_compaction::writer::build_stamped_schema(&iceberg).unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(ns.clone()),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![1_700_000_000_123_456_789i64])),
                Arc::new(
                    TimestampNanosecondArray::from(vec![1_700_000_000_123_456_789i64])
                        .with_timezone("UTC"),
                ),
                Arc::new(arrow_array::Int64Array::from(vec![1])),
            ],
        )
        .unwrap();
        let cast = sqe_compaction::writer::apply_stamped_schema(batch, &stamped).unwrap();
        let us = cast
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(us.value(0), 1_700_000_000_123_456);

        // V3 keeps nanoseconds.
        let v3 = write_schema_for_format_version(&ns, FormatVersion::V3);
        assert_eq!(
            v3.field(0).data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
    }

    #[test]
    fn test_timestamps_for_format_version_widens_s_and_ms_to_us() {
        // A Parquet timestamp(s) column reads as Timestamp(ms); Iceberg has no
        // ms type, so CTAS from such a file failed before the widening.
        use arrow_array::{TimestampMillisecondArray, TimestampSecondArray};
        use arrow_schema::Field;
        use iceberg::spec::{PrimitiveType, Type};

        let coarse = ArrowSchema::new(vec![
            Field::new("ts_s", DataType::Timestamp(TimeUnit::Second, None), true),
            Field::new(
                "ts_ms",
                DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
                true,
            ),
        ]);
        assert!(arrow_schema_to_iceberg(&coarse).is_err());

        for version in [FormatVersion::V2, FormatVersion::V3] {
            let widened = write_schema_for_format_version(&coarse, version);
            assert_eq!(
                widened.field(0).data_type(),
                &DataType::Timestamp(TimeUnit::Microsecond, None)
            );
            assert_eq!(
                widened.field(1).data_type(),
                &DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
            );
            let iceberg = arrow_schema_to_iceberg(&widened).unwrap();
            let fields = iceberg.as_struct().fields();
            assert!(matches!(
                *fields[0].field_type,
                Type::Primitive(PrimitiveType::Timestamp)
            ));
            assert!(matches!(
                *fields[1].field_type,
                Type::Primitive(PrimitiveType::Timestamptz)
            ));

            // The sink casts the coarse batches onto the µs table schema
            // without losing a value.
            let stamped = sqe_compaction::writer::build_stamped_schema(&iceberg).unwrap();
            let batch = RecordBatch::try_new(
                Arc::new(coarse.clone()),
                vec![
                    Arc::new(TimestampSecondArray::from(vec![1_700_000_000i64])),
                    Arc::new(
                        TimestampMillisecondArray::from(vec![1_700_000_000_123i64])
                            .with_timezone("UTC"),
                    ),
                ],
            )
            .unwrap();
            let cast = sqe_compaction::writer::apply_stamped_schema(batch, &stamped).unwrap();
            let col = |i: usize| {
                cast.column(i)
                    .as_any()
                    .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
                    .unwrap()
                    .value(0)
            };
            assert_eq!(col(0), 1_700_000_000_000_000);
            assert_eq!(col(1), 1_700_000_000_123_000);
        }
    }

    #[test]
    fn test_write_schema_maps_uint64_to_long_and_checks_overflow() {
        // #888: row_number/rank/dense_rank/ntile are UInt64; Iceberg has none.
        use arrow_array::{Int64Array, UInt64Array};
        use arrow_schema::Field;
        use iceberg::spec::{PrimitiveType, Type};

        let unsigned = ArrowSchema::new(vec![Field::new("rn", DataType::UInt64, false)]);
        assert!(arrow_schema_to_iceberg(&unsigned).is_err());
        let mapped = write_schema_for_format_version(&unsigned, FormatVersion::V2);
        assert_eq!(mapped.field(0).data_type(), &DataType::Int64);
        let iceberg = arrow_schema_to_iceberg(&mapped).unwrap();
        let fields = iceberg.as_struct().fields();
        assert!(matches!(
            *fields[0].field_type,
            Type::Primitive(PrimitiveType::Long)
        ));

        let stamped = sqe_compaction::writer::build_stamped_schema(&iceberg).unwrap();
        let batch = |v: u64| {
            let col = Arc::new(UInt64Array::from(vec![v]));
            RecordBatch::try_new(Arc::new(unsigned.clone()), vec![col]).unwrap()
        };
        let cast = sqe_compaction::writer::apply_stamped_schema(batch(42), &stamped).unwrap();
        let col = cast
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(col.value(0), 42);
        // Above i64::MAX the write fails; it never wraps or turns NULL.
        let overflow = sqe_compaction::writer::apply_stamped_schema(batch(u64::MAX), &stamped);
        assert!(overflow.is_err(), "u64::MAX must not fit a long column");
    }

    #[test]
    fn test_arrow_to_iceberg_preserves_nanosec() {
        // Nanosecond Arrow timestamps must map to Iceberg TimestampNs / TimestamptzNs.
        use arrow_schema::Field;
        use iceberg::spec::{PrimitiveType, Type};

        let arrow_schema = ArrowSchema::new(vec![
            Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
            Field::new(
                "utcts",
                DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
        ]);
        let iceberg = arrow_schema_to_iceberg(&arrow_schema).unwrap();
        let fields: Vec<_> = iceberg.as_struct().fields().to_vec();
        assert!(matches!(
            *fields[0].field_type,
            Type::Primitive(PrimitiveType::TimestampNs)
        ));
        assert!(matches!(
            *fields[1].field_type,
            Type::Primitive(PrimitiveType::TimestamptzNs)
        ));
    }

    #[test]
    fn test_write_schema_normalises_every_zone_to_utc_offset() {
        // A `TIMESTAMP '... Europe/Amsterdam'` literal carries its zone into
        // CTAS; Iceberg only reads a UTC zone back, so the stored zone is
        // `+00:00` and the instants are untouched. Naive stays naive.
        use arrow_schema::Field;

        let schema = ArrowSchema::new(vec![
            Field::new(
                "ams",
                DataType::Timestamp(TimeUnit::Millisecond, Some("Europe/Amsterdam".into())),
                true,
            ),
            Field::new(
                "off",
                DataType::Timestamp(TimeUnit::Microsecond, Some("+02:00".into())),
                true,
            ),
            Field::new("naive", DataType::Timestamp(TimeUnit::Second, None), true),
        ]);
        for version in [FormatVersion::V2, FormatVersion::V3] {
            let out = write_schema_for_format_version(&schema, version);
            let us = TimeUnit::Microsecond;
            assert_eq!(
                out.field(0).data_type(),
                &DataType::Timestamp(us, Some("+00:00".into()))
            );
            assert_eq!(
                out.field(1).data_type(),
                &DataType::Timestamp(us, Some("+00:00".into()))
            );
            assert_eq!(out.field(2).data_type(), &DataType::Timestamp(us, None));
            assert!(arrow_schema_to_iceberg(&out).is_ok());
        }
    }

    #[test]
    fn test_ddl_timestamp_without_precision_stays_microsecond() {
        // The compat rewrite leaves DDL column types alone, so a plain
        // `timestamp` column is the microsecond type Iceberg stores.
        let ct = parse_create_table("CREATE TABLE t (ts timestamp)");
        let fields = create_table_arrow_fields(&ct.columns, false).unwrap();
        assert_eq!(
            fields[0].data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
    }

    // ------------------------------------------------------------------
    // DEFAULT literal handling and format-version gating
    // ------------------------------------------------------------------

    fn parse_create_table(sql: &str) -> sqlparser::ast::CreateTable {
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;

        let stmt = Parser::parse_sql(&GenericDialect {}, sql)
            .expect("sql parses")
            .into_iter()
            .next()
            .expect("one statement");
        match stmt {
            sqlparser::ast::Statement::CreateTable(ct) => ct,
            other => panic!("expected CreateTable, got {other:?}"),
        }
    }

    fn parse_where(cond: &str) -> sqlparser::ast::Expr {
        use sqlparser::ast::{SetExpr, Statement};
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;
        let sql = format!("SELECT 1 FROM t WHERE {cond}");
        let stmt = Parser::parse_sql(&GenericDialect {}, &sql)
            .unwrap()
            .into_iter()
            .next()
            .unwrap();
        match stmt {
            Statement::Query(q) => match *q.body {
                SetExpr::Select(s) => s.selection.expect("has WHERE"),
                _ => panic!("not a select"),
            },
            other => panic!("not a query: {other:?}"),
        }
    }

    #[test]
    fn extract_partition_eq_constraints_table() {
        use PartitionConstraintValue::{Int, Str};
        // (label, WHERE clause, lifted equalities (nothing else is lifted))
        type Case<'a> = (&'a str, &'a str, Vec<(&'a str, PartitionConstraintValue)>);
        let cases: Vec<Case> = vec![
            // IS NULL is not an equality.
            (
                "test_extract_partition_eq_constraints_and_conjuncts",
                "ol_w_id = 1 AND ol_d_id = 2 AND ol_delivery_d IS NULL",
                vec![("ol_w_id", Int(1)), ("ol_d_id", Int(2))],
            ),
            (
                "test_extract_partition_eq_constraints_literal_on_left_and_string",
                "1 = w_id AND name = 'BAR'",
                vec![("w_id", Int(1)), ("name", Str("BAR".to_string()))],
            ),
            // OR at the top level is not safe to prune on.
            (
                "test_extract_partition_eq_constraints_ignores_or/top_level",
                "w_id = 1 OR d_id = 2",
                vec![],
            ),
            // An OR nested under AND: only the AND-level equality is lifted.
            (
                "test_extract_partition_eq_constraints_ignores_or/nested",
                "w_id = 1 AND (a = 2 OR b = 3)",
                vec![("w_id", Int(1))],
            ),
        ];
        let mut failures = Vec::new();
        for (label, cond, want) in cases {
            let c = extract_partition_eq_constraints(&parse_where(cond));
            let same =
                c.len() == want.len() && want.iter().all(|(key, value)| c.get(*key) == Some(value));
            if !same {
                failures.push(format!("{label}: got {c:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn test_partition_literal_definitely_ne() {
        use iceberg::spec::{Literal, PrimitiveLiteral};
        let int1 = Literal::Primitive(PrimitiveLiteral::Int(1));
        let int2 = Literal::Primitive(PrimitiveLiteral::Int(2));
        let long1 = Literal::Primitive(PrimitiveLiteral::Long(1));
        let bar = Literal::Primitive(PrimitiveLiteral::String("BAR".into()));
        // provably different -> prunable
        assert!(partition_literal_definitely_ne(
            &int2,
            &PartitionConstraintValue::Int(1)
        ));
        // equal -> not prunable
        assert!(!partition_literal_definitely_ne(
            &int1,
            &PartitionConstraintValue::Int(1)
        ));
        assert!(!partition_literal_definitely_ne(
            &long1,
            &PartitionConstraintValue::Int(1)
        ));
        assert!(partition_literal_definitely_ne(
            &bar,
            &PartitionConstraintValue::Str("FOO".into())
        ));
        // type mismatch -> conservatively NOT provably different (keep the file)
        assert!(!partition_literal_definitely_ne(
            &int1,
            &PartitionConstraintValue::Str("1".into())
        ));
    }

    #[test]
    fn default_literal_table() {
        use iceberg::spec::{Literal, PrimitiveLiteral};
        // (label, DDL, column, expected write_default, expected initial_default
        //  (None = not asserted))
        let cases: [(&str, &str, &str, Literal, Option<Literal>); 2] = [
            (
                "test_default_string_sets_write_default",
                "CREATE TABLE orders (id BIGINT, status STRING DEFAULT 'pending')",
                "status",
                Literal::Primitive(PrimitiveLiteral::String("pending".into())),
                Some(Literal::Primitive(PrimitiveLiteral::String(
                    "pending".into(),
                ))),
            ),
            (
                "test_default_integer_on_bigint",
                "CREATE TABLE t (n BIGINT DEFAULT 42)",
                "n",
                Literal::Primitive(PrimitiveLiteral::Long(42)),
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, ddl, column, write_default, initial_default) in cases {
            let ct = parse_create_table(ddl);
            let arrow_fields: Vec<_> = ct
                .columns
                .iter()
                .map(|c| {
                    let ty = sql_type_to_arrow(&c.data_type).unwrap();
                    Field::new(c.name.value.clone(), ty, true)
                })
                .collect();
            let arrow_schema = ArrowSchema::new(arrow_fields);
            let iceberg =
                arrow_schema_to_iceberg_with_defaults(&arrow_schema, &ct.columns).unwrap();
            let fields: Vec<_> = iceberg.as_struct().fields().to_vec();
            let field = fields.iter().find(|f| f.name == column).unwrap();
            if field.write_default.as_ref() != Some(&write_default) {
                failures.push(format!(
                    "{label}: write_default should be {write_default:?}, got {:?}",
                    field.write_default
                ));
            }
            if let Some(initial_default) = initial_default {
                if field.initial_default.as_ref() != Some(&initial_default) {
                    failures.push(format!(
                        "{label}: initial_default should be {initial_default:?}, got {:?}",
                        field.initial_default
                    ));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn test_default_function_rejected_with_clear_error() {
        let ct = parse_create_table("CREATE TABLE t (ts TIMESTAMP DEFAULT current_timestamp())");
        let arrow_fields: Vec<_> = ct
            .columns
            .iter()
            .map(|c| {
                let ty = sql_type_to_arrow(&c.data_type).unwrap();
                Field::new(c.name.value.clone(), ty, true)
            })
            .collect();
        let arrow_schema = ArrowSchema::new(arrow_fields);
        let err = arrow_schema_to_iceberg_with_defaults(&arrow_schema, &ct.columns).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("current_timestamp"),
            "error should name rejected function: {msg}"
        );
        assert!(
            msg.contains("Accepted forms"),
            "error should list accepted forms: {msg}"
        );
    }

    #[test]
    fn requires_v3_features_table() {
        // (label, DDL, requires v3)
        let cases = [
            (
                "test_requires_v3_on_nanosec_timestamp",
                "CREATE TABLE t (ts TIMESTAMP_NS(9))",
                true,
            ),
            // #849
            (
                "test_requires_v3_on_write_default",
                "CREATE TABLE t (id BIGINT, status STRING DEFAULT 'pending')",
                true,
            ),
            (
                "test_does_not_require_v3_when_v2_only",
                "CREATE TABLE t (id BIGINT, name STRING)",
                false,
            ),
        ];
        let mut failures = Vec::new();
        for (label, ddl, want) in cases {
            let ct = parse_create_table(ddl);
            let arrow_fields: Vec<_> = ct
                .columns
                .iter()
                .map(|c| {
                    let ty = sql_type_to_arrow(&c.data_type).unwrap();
                    Field::new(c.name.value.clone(), ty, true)
                })
                .collect();
            let iceberg =
                arrow_schema_to_iceberg_with_defaults(&ArrowSchema::new(arrow_fields), &ct.columns)
                    .unwrap();
            let got = requires_v3_features(&ct.columns, &iceberg);
            if got != want {
                failures.push(format!("{label}: requires_v3_features {got}, want {want}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// #849: VARIANT maps to an Iceberg variant, nested ones included, and
    /// makes the table v3. The arrow fields carry no extension, as in a CTAS
    /// whose column came out of an expression.
    #[test]
    fn test_variant_column_is_an_iceberg_variant_and_requires_v3() {
        use iceberg::spec::Type;
        let ct = parse_create_table("CREATE TABLE t (id BIGINT, v VARIANT, r ROW(x VARIANT))");
        let arrow_fields: Vec<_> = ct
            .columns
            .iter()
            .map(|c| {
                let ty = sql_type_to_arrow(&c.data_type).unwrap();
                Field::new(c.name.value.clone(), ty, true)
            })
            .collect();
        let iceberg =
            arrow_schema_to_iceberg_with_defaults(&ArrowSchema::new(arrow_fields), &ct.columns)
                .unwrap();
        let fields = iceberg.as_struct().fields();
        assert!(matches!(fields[1].field_type.as_ref(), Type::Variant(_)));
        let Type::Struct(row) = fields[2].field_type.as_ref() else {
            panic!("ROW column expected, got {}", fields[2].field_type)
        };
        assert!(matches!(
            row.fields()[0].field_type.as_ref(),
            Type::Variant(_)
        ));
        assert!(requires_v3_features(&ct.columns, &iceberg));
        assert!(schema_has_variant(&iceberg));
    }

    /// Plan a CREATE TABLE against a configured default version.
    fn plan(sql: &str, default: FormatVersion) -> sqe_core::Result<(IcebergSchema, FormatVersion)> {
        let ct = parse_create_table(sql);
        let (_, iceberg, version) = plan_create_table_schema(
            &ct.columns,
            create_table_options_as_slice(&ct.table_options),
            default,
        )?;
        Ok((iceberg, version))
    }

    #[test]
    fn geospatial_columns_get_their_iceberg_type_and_need_v3() {
        let sql = "CREATE TABLE t (id BIGINT, g GEOMETRY(4326), m GEOMETRY(3857), \
                   h GEOGRAPHY, k GEOGRAPHY('OGC:CRS84', karney))";
        let (schema, version) = plan(sql, FormatVersion::V2).unwrap();
        assert_eq!(version, FormatVersion::V3);
        let types: Vec<String> = schema
            .as_struct()
            .fields()
            .iter()
            .map(|f| f.field_type.to_string())
            .collect();
        assert_eq!(
            types,
            [
                "long",
                "geometry(OGC:CRS84)",
                "geometry(EPSG:3857)",
                "geography(OGC:CRS84, spherical)",
                "geography(OGC:CRS84, karney)",
            ]
        );

        let v2 = "CREATE TABLE t (g GEOMETRY) WITH ('format-version' = '2')";
        let err = plan(v2, FormatVersion::V3).unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::NotSupported, "{err}");
        let err = err.to_string();
        assert!(err.contains("needs format v3"), "{err}");
    }

    #[test]
    fn invalid_or_nested_geospatial_columns_are_refused() {
        let invalid = "Invalid column type";
        let nested = "top-level column only";
        for (cols, want) in [
            ("g GEOMETRY(1, 2)", invalid),
            ("h GEOGRAPHY(4326, flat)", invalid),
            ("g GEOMETRY DEFAULT X'00'", "DEFAULT"),
            ("s STRUCT<g GEOMETRY>", nested),
            ("a ARRAY<GEOGRAPHY>", nested),
            ("m MAP(VARCHAR, GEOMETRY)", nested),
        ] {
            let sql = format!("CREATE TABLE t ({cols})");
            let err = plan(&sql, FormatVersion::V3).unwrap_err().to_string();
            assert!(err.contains(want), "{sql}: {err}");
        }
    }

    fn is_variant_column(schema: &IcebergSchema, idx: usize) -> bool {
        matches!(
            schema.as_struct().fields()[idx].field_type.as_ref(),
            iceberg::spec::Type::Variant(_)
        )
    }

    #[test]
    fn plan_format_version_table() {
        // (label, DDL, configured default, planned version, `j` is a variant)
        let cases = [
            (
                "json_is_a_string_on_a_v2_table",
                "CREATE TABLE t (id BIGINT, j JSON)",
                FormatVersion::V2,
                FormatVersion::V2,
                false,
            ),
            (
                "json_is_a_variant_when_the_default_is_v3",
                "CREATE TABLE t (id BIGINT, j JSON)",
                FormatVersion::V3,
                FormatVersion::V3,
                true,
            ),
            (
                "json_is_a_variant_when_v3_is_requested/with_string_key",
                "CREATE TABLE t (id BIGINT, j JSON) WITH ('format-version' = '3')",
                FormatVersion::V2,
                FormatVersion::V3,
                true,
            ),
            (
                "json_is_a_variant_when_v3_is_requested/with_ident_key",
                "CREATE TABLE t (id BIGINT, j JSON) WITH (format_version = 3)",
                FormatVersion::V2,
                FormatVersion::V3,
                true,
            ),
            (
                "json_is_a_variant_when_v3_is_requested/tblproperties",
                "CREATE TABLE t (id BIGINT, j JSON) TBLPROPERTIES ('format-version' = '3')",
                FormatVersion::V2,
                FormatVersion::V3,
                true,
            ),
            (
                "requested_v2_wins_over_a_v3_default",
                "CREATE TABLE t (id BIGINT, j JSON) WITH ('format-version' = '2')",
                FormatVersion::V3,
                FormatVersion::V2,
                false,
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, default, want_version, want_variant) in cases {
            let (schema, version) = plan(sql, default).unwrap();
            if version != want_version {
                failures.push(format!(
                    "{label}: version {version:?}, want {want_version:?}"
                ));
            }
            if is_variant_column(&schema, 1) != want_variant {
                failures.push(format!("{label}: variant column should be {want_variant}"));
            }
            if schema_has_variant(&schema) != want_variant {
                failures.push(format!(
                    "{label}: schema_has_variant should be {want_variant}"
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn json_beside_a_v3_column_is_a_variant_also_nested() {
        let (schema, version) = plan(
            "CREATE TABLE t (v VARIANT, j JSON, s STRUCT<x JSON>, r ROW(y JSON))",
            FormatVersion::V2,
        )
        .unwrap();
        assert_eq!(version, FormatVersion::V3);
        assert!(is_variant_column(&schema, 1));
        for idx in [2, 3] {
            let iceberg::spec::Type::Struct(s) =
                schema.as_struct().fields()[idx].field_type.as_ref()
            else {
                panic!("struct expected at {idx}")
            };
            assert!(matches!(
                s.fields()[0].field_type.as_ref(),
                iceberg::spec::Type::Variant(_)
            ));
        }
    }

    #[test]
    fn plan_refusals_table() {
        // (label, DDL, expected error text)
        let cases = [
            (
                "v3_column_contradicting_a_requested_v2_is_refused",
                "CREATE TABLE t (v VARIANT) WITH ('format-version' = '2')",
                "needs format v3",
                SqeErrorCode::NotSupported,
            ),
            (
                "unknown_format_version_is_refused",
                "CREATE TABLE t (id BIGINT) WITH ('format-version' = '4')",
                "expected 1, 2 or 3",
                SqeErrorCode::InvalidArguments,
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, want, code) in cases {
            match plan(sql, FormatVersion::V2) {
                Err(err) if err.to_string().contains(want) && err.error_code() == code => {}
                other => failures.push(format!("{label}: want an error with {want:?}: {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // ---------------------------------------------------------------------
    // Correlated ScalarSubquery decorrelator tests
    // ---------------------------------------------------------------------

    fn parse_update(sql: &str) -> Vec<sqlparser::ast::Assignment> {
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;
        let stmts = Parser::parse_sql(&GenericDialect {}, sql).expect("parse UPDATE");
        match stmts.into_iter().next().expect("one statement") {
            sqlparser::ast::Statement::Update(update) => update.assignments,
            _ => panic!("expected UPDATE"),
        }
    }

    #[test]
    fn decorrelator_rewrites_simple_correlated_subquery() {
        let sql = "\
UPDATE holding_summary \
SET hs_qty = hs_qty + ( \
    SELECT t.t_qty FROM trade t \
    WHERE t.t_ca_id = holding_summary.hs_ca_id \
      AND t.t_st_id = 'PNDG' \
    LIMIT 1 \
)";
        let assignments = parse_update(sql);
        let (rewritten, joins) = decorrelate_scalar_subqueries(&assignments, "holding_summary");
        assert_eq!(rewritten.len(), 1);
        assert_eq!(rewritten[0].col_name, "hs_qty");
        // The scalar subquery must have been replaced with a column reference
        // into the joined lookup.
        assert!(
            rewritten[0].expr_sql.contains("\"__corr0\".\"__val\""),
            "unexpected rewritten expr: {}",
            rewritten[0].expr_sql
        );
        assert_eq!(joins.len(), 1);
        assert!(joins[0].contains("LEFT JOIN"));
        assert!(joins[0].contains("GROUP BY t.t_ca_id"));
        assert!(joins[0].contains("MAX(t.t_qty)"));
        assert!(joins[0].contains("t.t_st_id = 'PNDG'"));
        assert!(joins[0].contains("\"__corr0\".__k0 = \"holding_summary\".hs_ca_id"));
    }

    #[test]
    fn decorrelator_handles_two_correlation_keys() {
        let sql = "\
UPDATE holding_summary \
SET hs_qty = ( \
    SELECT t.t_qty FROM trade t \
    WHERE t.t_ca_id = holding_summary.hs_ca_id \
      AND t.t_s_symb = holding_summary.hs_s_symb \
)";
        let assignments = parse_update(sql);
        let (_, joins) = decorrelate_scalar_subqueries(&assignments, "holding_summary");
        assert_eq!(joins.len(), 1);
        assert!(joins[0].contains("GROUP BY t.t_ca_id, t.t_s_symb"));
        assert!(joins[0].contains("__k0 = \"holding_summary\".hs_ca_id"));
        assert!(joins[0].contains("__k1 = \"holding_summary\".hs_s_symb"));
    }

    #[test]
    fn decorrelator_skips_table() {
        // (label, UPDATE, target table, expected rewritten expression)
        // `None` = only the joins are checked; `Some((text, exact))` also
        // checks the first assignment's expression.
        let cases = [
            (
                // Subquery with no reference to the UPDATE target: left as-is.
                "decorrelator_skips_when_no_correlation",
                "UPDATE customer SET c_balance = ( SELECT MAX(trade_price) FROM trade WHERE t_st_id = 'PNDG' )",
                "customer",
                Some(("SELECT", false)),
            ),
            (
                "decorrelator_skips_when_no_subquery",
                "UPDATE district SET d_ytd = d_ytd + 2500.00 WHERE d_id = 1",
                "district",
                Some(("d_ytd + 2500.00", true)),
            ),
            (
                // Correlation via `>`: only equality shapes are decorrelated.
                "decorrelator_skips_non_equality_correlation",
                "UPDATE t SET c = ( SELECT x FROM s WHERE s.k > t.k )",
                "t",
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, table, want_expr) in cases {
            let assignments = parse_update(sql);
            let (rewritten, joins) = decorrelate_scalar_subqueries(&assignments, table);
            if !joins.is_empty() {
                failures.push(format!("{label}: should not emit joins: {joins:?}"));
            }
            if let Some((text, exact)) = want_expr {
                let expr = &rewritten[0].expr_sql;
                let ok = if exact {
                    expr == text
                } else {
                    expr.contains(text)
                };
                if !ok {
                    failures.push(format!("{label}: expression {expr:?}, want {text:?}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // -------------------------------------------------------------------------
    // reorder_insert_select: INSERT INTO t (b, a) SELECT ... must not swap
    // columns by position. The writer stamps Iceberg field IDs positionally,
    // so reordering at SQL planning time is the only safe fix.
    // -------------------------------------------------------------------------

    fn make_target_schema() -> IcebergSchema {
        use iceberg::spec::{PrimitiveType, Type};
        IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "a",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    2,
                    "b",
                    Type::Primitive(PrimitiveType::Int),
                )),
                Arc::new(NestedField::optional(
                    3,
                    "c",
                    Type::Primitive(PrimitiveType::Int),
                )),
            ])
            .build()
            .unwrap()
    }

    fn ident(name: &str) -> sqlparser::ast::ObjectName {
        // reorder_insert_select takes a column list of ObjectName (sqlparser 0.62).
        sqlparser::ast::ObjectName::from(vec![sqlparser::ast::Ident::new(name.to_string())])
    }

    #[test]
    fn reorder_insert_swaps_columns_when_explicit_list_reverses_order() {
        let schema = make_target_schema();
        let columns = vec![ident("b"), ident("a"), ident("c")];
        let sql = reorder_insert_select("SELECT 1, 2, 3", &columns, &schema).unwrap();
        assert!(
            sql.contains("\"a\", \"b\", \"c\""),
            "outer projection must be in target order: {sql}"
        );
        assert!(
            sql.contains("__sqe_insert_src(\"b\", \"a\", \"c\")"),
            "inner CTE alias list must match user-provided order: {sql}"
        );
    }

    #[test]
    fn reorder_insert_fills_missing_columns_with_null() {
        let schema = make_target_schema();
        let columns = vec![ident("a")];
        let sql = reorder_insert_select("SELECT 99", &columns, &schema).unwrap();
        assert!(
            sql.contains("NULL AS \"b\""),
            "unmentioned columns must be NULL: {sql}"
        );
        assert!(sql.contains("NULL AS \"c\""), "{sql}");
        assert!(sql.contains("\"a\","), "{sql}");
    }

    #[test]
    fn reorder_insert_rejects_table() {
        let schema = make_target_schema();
        // (label, column list, select, expected error text)
        let cases = [
            (
                "reorder_insert_rejects_unknown_column",
                vec!["does_not_exist"],
                "SELECT 1",
                "does not exist",
            ),
            (
                "reorder_insert_rejects_duplicate_column",
                vec!["a", "a"],
                "SELECT 1, 2",
                "duplicate",
            ),
            // #597
            (
                "reorder_insert_rejects_more_columns_than_target",
                vec!["a", "b", "c", "d"],
                "SELECT 1, 2, 3, 4",
                "has 4 entries",
            ),
        ];
        let mut failures = Vec::new();
        for (label, names, select, want) in cases {
            let columns: Vec<_> = names.into_iter().map(ident).collect();
            match reorder_insert_select(select, &columns, &schema) {
                Err(err) if format!("{err}").contains(want) => {}
                other => failures.push(format!("{label}: want an error with {want:?}: {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// #828: an omitted column renders its `write_default` as a cast that
    /// DataFusion plans to the column's type and value.
    #[tokio::test]
    async fn omitted_column_sql_renders_each_default_as_its_typed_value() {
        use iceberg::spec::{Literal, PrimitiveType, Type};
        let field = |ty: PrimitiveType, lit: Option<Literal>| {
            let f = NestedField::optional(1, "c", Type::Primitive(ty));
            match lit {
                Some(l) => f.with_write_default(l),
                None => f,
            }
        };
        let ab = Literal::binary([1u8, 0xab]);
        let uuid = Literal::uuid(Uuid::from_u128(0x0102));
        let uuid_hex = "00000000000000000000000000000102";
        let cases = [
            (field(PrimitiveType::Int, Some(Literal::int(7))), "7"),
            (field(PrimitiveType::Long, Some(Literal::long(-3))), "-3"),
            (field(PrimitiveType::Double, Some(Literal::double(1.5))), "1.5"),
            (field(PrimitiveType::Boolean, Some(Literal::bool(true))), "true"),
            (field(PrimitiveType::String, Some(Literal::string("it's"))), "it's"),
            (field(PrimitiveType::Date, Some(Literal::date(20_000))), "2024-10-04"),
            (
                field(
                    PrimitiveType::Decimal { precision: 9, scale: 2 },
                    Some(Literal::decimal(12_345)),
                ),
                "123.45",
            ),
            (field(PrimitiveType::Binary, Some(ab.clone())), "01ab"),
            (field(PrimitiveType::Fixed(2), Some(ab)), "01ab"),
            (field(PrimitiveType::Uuid, Some(uuid)), uuid_hex),
            (field(PrimitiveType::String, None), ""),
        ];
        let ctx = DFSessionContext::new();
        for (f, want) in cases {
            let sql = omitted_column_sql(&f).unwrap();
            let batches = ctx
                .sql(&format!("SELECT {sql} AS c"))
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"))
                .collect()
                .await
                .unwrap();
            let col = batches[0].column(0);
            let want_type = iceberg::arrow::type_to_arrow_type(&f.field_type).unwrap();
            if f.write_default.is_none() {
                assert_eq!(sql, "NULL");
                continue;
            }
            assert_eq!(col.data_type(), &want_type, "{sql}");
            let got = arrow::util::display::array_value_to_string(col, 0).unwrap();
            assert_eq!(got, want, "{sql}");
        }
    }

    /// #865: a quoted DEFAULT on a non-string column becomes a literal of
    /// the column's type. It used to stay a string literal, which made the
    /// metadata writer panic at CREATE TABLE.
    #[test]
    fn default_text_becomes_a_literal_of_the_column_type() {
        use iceberg::spec::{PrimitiveType, Type};
        use sqe_sql::DefaultLiteral;
        let json = |lit: &DefaultLiteral, ty: PrimitiveType| {
            let ty = Type::Primitive(ty);
            default_to_iceberg_literal(lit, &ty)
                .map(|l| l.map(|l| l.try_into_json(&ty).unwrap().to_string()))
        };
        let s = |v: &str| DefaultLiteral::String(v.to_string());
        let bytes = || DefaultLiteral::Bytes(vec![1, 0xab]);
        let dec = || PrimitiveType::Decimal {
            precision: 10,
            scale: 2,
        };
        let (ts, tstz) = (PrimitiveType::Timestamp, PrimitiveType::Timestamptz);
        let at = "\"2024-01-02T03:04:05\"";
        let at_utc = "\"2024-01-02T03:04:05+00:00\"";
        let uuid = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
        let quoted_uuid = format!("\"{uuid}\"");
        let cases = [
            (s("2024-01-02"), PrimitiveType::Date, "\"2024-01-02\""),
            (s("2024-01-02 03:04:05"), ts.clone(), at),
            (s("2024-01-02T03:04:05"), ts, at),
            (s("2024-01-02 03:04:05Z"), tstz.clone(), at_utc),
            (s("2024-01-02 03:04:05"), tstz.clone(), at_utc),
            (s("03:04:05"), PrimitiveType::Time, "\"03:04:05\""),
            (s("1.5"), dec(), "\"1.50\""),
            (DefaultLiteral::Int(2), dec(), "\"2.00\""),
            (s("5"), PrimitiveType::Long, "5"),
            (s("TRUE"), PrimitiveType::Boolean, "true"),
            (s("01ab"), PrimitiveType::Binary, "\"01ab\""),
            (bytes(), PrimitiveType::Binary, "\"01ab\""),
            (bytes(), PrimitiveType::Fixed(2), "\"01ab\""),
            (s(uuid), PrimitiveType::Uuid, quoted_uuid.as_str()),
        ];
        for (lit, ty, want) in cases {
            let got = json(&lit, ty.clone()).unwrap_or_else(|e| panic!("{lit:?} as {ty}: {e}"));
            assert_eq!(got.as_deref(), Some(want), "{lit:?} as {ty}");
        }

        for (lit, ty) in [
            (s("not a date"), PrimitiveType::Date),
            (s("five"), PrimitiveType::Long),
            (s("1.555"), dec()),
            (s("123456789"), dec()),
            (s("0x01"), PrimitiveType::Binary),
            (s("2024-01-02 03:04:05+02:00"), tstz),
            (DefaultLiteral::Bytes(vec![1]), PrimitiveType::Fixed(2)),
        ] {
            let refused = json(&lit, ty.clone()).is_err();
            assert!(refused, "{lit:?} as {ty} should be refused");
        }
    }

    #[test]
    fn reorder_insert_writes_the_write_default_of_an_omitted_column() {
        use iceberg::spec::{Literal, PrimitiveType, Type};
        let schema = IcebergSchema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::optional(1, "a", Type::Primitive(PrimitiveType::Int))),
                Arc::new(
                    NestedField::optional(2, "b", Type::Primitive(PrimitiveType::String))
                        .with_write_default(Literal::string("pending")),
                ),
            ])
            .build()
            .unwrap();
        let sql = reorder_insert_select("SELECT 1", &[ident("a")], &schema).unwrap();
        assert!(sql.contains("arrow_cast('pending', 'Utf8') AS \"b\""), "{sql}");
    }

    #[test]
    fn reorder_insert_is_case_insensitive() {
        let schema = make_target_schema();
        let columns = vec![ident("A"), ident("B")];
        // Should not error; both "A" and "B" map to lowercase target names.
        reorder_insert_select("SELECT 1, 2", &columns, &schema).unwrap();
    }

    // -------------------------------------------------------------------------
    // 505: INSERT arity is checked at planning time, before the writer opens a
    // parquet part. A wider SELECT used to panic inside `apply_stamped_schema`
    // (indexing past the end of the stamped schema) in the write task.
    // -------------------------------------------------------------------------

    fn arity_table_ident() -> TableIdent {
        TableIdent::new(NamespaceIdent::new("default".to_string()), "t".to_string())
    }

    #[test]
    fn check_insert_arity_rejects_table() {
        // (label, source columns, message, message must match exactly)
        let schema = make_target_schema(); // a, b, c
        let cases = [
            // #487
            (
                "check_insert_arity_rejects_wider_select",
                vec!["a", "b", "c", "d"],
                "INSERT has 4 columns but target has 3",
                true,
            ),
            // #487
            (
                "check_insert_arity_rejects_narrower_select",
                vec!["a", "b"],
                "INSERT has 2 columns but target has 3",
                false,
            ),
        ];
        let mut failures = Vec::new();
        for (label, source, want, exact) in cases {
            let source: Vec<String> = source.into_iter().map(String::from).collect();
            match check_insert_arity(&source, &schema, &arity_table_ident()) {
                Err(err) => {
                    let msg = format!("{err}");
                    let ok = if exact {
                        msg == want
                    } else {
                        msg.contains(want)
                    };
                    if !ok {
                        failures.push(format!("{label}: error {msg:?}, want {want:?}"));
                    }
                }
                Ok(()) => failures.push(format!("{label}: expected an arity error")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn check_insert_arity_accepts_matching_and_reordered_names() {
        let schema = make_target_schema();
        // Exact match.
        check_insert_arity(
            &["a".to_string(), "b".to_string(), "c".to_string()],
            &schema,
            &arity_table_ident(),
        )
        .unwrap();
        // Positional semantics are SQL-standard: a name swap is legal (and
        // only logged), never an error.
        check_insert_arity(
            &["c".to_string(), "b".to_string(), "a".to_string()],
            &schema,
            &arity_table_ident(),
        )
        .unwrap();
        // Case differences are not a swap.
        check_insert_arity(
            &["A".to_string(), "B".to_string(), "C".to_string()],
            &schema,
            &arity_table_ident(),
        )
        .unwrap();
    }

    // -------------------------------------------------------------------------
    // 514: a MoR position DELETE must not count rows a live delete file
    // already hides, or the second run of an idempotent DELETE reports the
    // same non-zero count as the first.
    // -------------------------------------------------------------------------

    #[test]
    fn newly_deleted_row_count_ignores_already_hidden_rows() {
        // No delete files on the data file: every raw match is live.
        assert_eq!(newly_deleted_row_count(3, None), 3);
        assert_eq!(newly_deleted_row_count(0, None), 0);
        // Re-running the same DELETE: the rows still match the raw scan but
        // none of them is visible any more.
        assert_eq!(newly_deleted_row_count(3, Some(0)), 0);
        // Partially overlapping: only the rows still visible are deleted.
        assert_eq!(newly_deleted_row_count(3, Some(2)), 2);
        // Snapshot skew between the two reads can never inflate the count
        // past the positions actually marked.
        assert_eq!(newly_deleted_row_count(3, Some(9)), 3);
    }

    #[test]
    fn data_file_record_count_sums_manifest_counts() {
        use iceberg::spec::{DataContentType, DataFileBuilder, DataFileFormat, Struct};
        let file = |rows: u64| {
            DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(format!("s3://b/{rows}.parquet"))
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(1)
                .record_count(rows)
                .partition(Struct::from_iter(std::iter::empty()))
                .partition_spec_id(0)
                .build()
                .unwrap()
        };
        assert_eq!(data_file_record_count(&[]), 0);
        assert_eq!(data_file_record_count(&[file(10), file(5), file(1)]), 16);
    }

    // -------------------------------------------------------------------------
    // Policy enforcement on write paths (#36). The WriteHandler must run the
    // source SELECT through the configured PolicyEnforcer before writing.
    // -------------------------------------------------------------------------

    fn write_test_config() -> SqeConfig {
        let toml_text = r#"
[coordinator]
flight_sql_port = 0
trino_http_port = 0

[auth]
token_endpoint = "http://127.0.0.1:9/unused"
client_id = "test_client"

[catalog]
catalog_url = "http://127.0.0.1:9/unused"
warehouse = "test_wh"

[storage]
s3_endpoint = "http://127.0.0.1:9"
s3_access_key = "_"
s3_secret_key = "_"
s3_region = "us-east-1"
s3_path_style = true
"#;
        toml::from_str::<SqeConfig>(toml_text).expect("config parses")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn enforce_source_plan_passes_through_when_no_enforcer() {
        use datafusion::logical_expr::LogicalPlanBuilder;
        let handler = WriteHandler::new(write_test_config());
        let plan = LogicalPlanBuilder::empty(false).build().unwrap();
        let session = sqe_core::Session::new(
            "u".to_string(),
            sqe_core::SecretString::new("tok".to_string()),
            None,
            chrono::Utc::now(),
            vec![],
        );
        let before = format!("{plan:?}");
        let (after, summary) = handler.enforce_source_plan(&session, &sqe_policy::TableScope::default(), plan).await.unwrap();
        assert_eq!(before, format!("{after:?}"));
        assert_eq!(summary, sqe_policy::PolicySummary::default());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn enforce_source_plan_applies_mask_via_rewriter() {
        use arrow_schema::{DataType, Field, Schema as ArrowSchema2};
        use datafusion::common::TableReference;
        use datafusion::datasource::{provider_as_source, MemTable};
        use datafusion::logical_expr::LogicalPlanBuilder;
        use sqe_policy::plan_rewriter::PolicyPlanRewriter;
        use sqe_policy::policy_store::InMemoryPolicyStore;
        use sqe_policy::{MaskType, ResolvedPolicy};

        let arrow_schema = Arc::new(ArrowSchema2::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("ssn", DataType::Utf8, true),
        ]));
        let mem = Arc::new(MemTable::try_new(arrow_schema, vec![vec![]]).unwrap());
        let plan = LogicalPlanBuilder::scan(
            TableReference::bare("employees"),
            provider_as_source(mem),
            None,
        )
        .unwrap()
        .build()
        .unwrap();

        let store = InMemoryPolicyStore::new();
        let mut pol = ResolvedPolicy::default();
        pol.column_masks
            .insert("ssn".to_string(), MaskType::Redact("***".to_string()));
        store.add_table_policy("default", "employees", pol).await;
        let enforcer: Arc<dyn sqe_policy::PolicyEnforcer> =
            Arc::new(PolicyPlanRewriter::new(Arc::new(store)));

        let handler = WriteHandler::new(write_test_config()).with_policy_enforcer(enforcer);
        let session = sqe_core::Session::new(
            "u".to_string(),
            sqe_core::SecretString::new("tok".to_string()),
            None,
            chrono::Utc::now(),
            vec![],
        );
        let (rewritten, summary) = handler.enforce_source_plan(&session, &sqe_policy::TableScope::default(), plan).await.unwrap();
        let s = format!("{}", rewritten.display_indent());
        assert!(
            s.contains("Projection:") && s.contains("\"***\""),
            "expected redacted projection, got: {s}"
        );
        assert_eq!(summary.columns_masked, vec!["ssn".to_string()]);

        // Also verify the rewriter trait method can be called via the field
        // (the `_` import keeps the trait in scope even if a future code
        // change drops the explicit call site above).
        let _ = sqe_policy::PassthroughEnforcer;
    }

    // -------------------------------------------------------------------------
    // Policy enforcement on DELETE / UPDATE WHERE-evaluator paths (#36 finish).
    // Issue #36 documented an integrity bypass on INSERT and CTAS source SELECTs
    // that MR !195 closed. The DELETE and UPDATE handlers read parquet files
    // directly and evaluate WHERE per batch, which the rewriter never saw.
    // These tests drive the per-batch helpers with policy-derived predicates
    // and assert the WHERE actually gets the policy row filter ANDed onto it
    // and any mask substitution gets applied before evaluation.
    // -------------------------------------------------------------------------

    fn make_employee_batch() -> arrow_array::RecordBatch {
        use arrow_array::{Int64Array, StringArray};
        use arrow_schema::{DataType, Field, Schema as ArrowSchema2};
        let schema = Arc::new(ArrowSchema2::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("ssn", DataType::Utf8, true),
            Field::new("region", DataType::Utf8, true),
        ]));
        arrow_array::RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1_i64, 2, 3, 4])),
                Arc::new(StringArray::from(vec![
                    "111-11", "222-22", "333-33", "444-44",
                ])),
                Arc::new(StringArray::from(vec!["EU", "US", "EU", "US"])),
            ],
        )
        .unwrap()
    }

    async fn employees_handler_with_policy(
        row_filter: Option<datafusion::logical_expr::Expr>,
        masks: Vec<(&str, sqe_policy::MaskType)>,
    ) -> (
        WriteHandler,
        sqe_core::Session,
        TableIdent,
        DFSessionContext,
    ) {
        employees_handler_with_keyed_policy(row_filter, masks, None).await
    }

    /// [`employees_handler_with_policy`] with a HASH-mask key.
    async fn employees_handler_with_keyed_policy(
        row_filter: Option<datafusion::logical_expr::Expr>,
        masks: Vec<(&str, sqe_policy::MaskType)>,
        mask_key: Option<Arc<Vec<u8>>>,
    ) -> (
        WriteHandler,
        sqe_core::Session,
        TableIdent,
        DFSessionContext,
    ) {
        use sqe_policy::plan_rewriter::PolicyPlanRewriter;
        use sqe_policy::policy_store::InMemoryPolicyStore;
        use sqe_policy::ResolvedPolicy;

        let store = InMemoryPolicyStore::new();
        let mut pol = ResolvedPolicy::default();
        if let Some(rf) = row_filter {
            pol.row_filters.push(rf);
        }
        for (col, mask) in masks {
            pol.column_masks.insert(col.to_string(), mask);
        }
        store.add_table_policy("default", "employees", pol).await;
        let enforcer: Arc<dyn sqe_policy::PolicyEnforcer> =
            Arc::new(PolicyPlanRewriter::new(Arc::new(store)).with_mask_key(mask_key));

        let handler = WriteHandler::new(write_test_config()).with_policy_enforcer(enforcer);
        let session = sqe_core::Session::new(
            "alice".to_string(),
            "tok".to_string().into(),
            None,
            chrono::Utc::now(),
            vec![],
        );
        let table_ident = TableIdent::new(
            NamespaceIdent::new("default".to_string()),
            "employees".to_string(),
        );
        // Shaped like the coordinator's context (session_context.rs): the
        // default schema is the session's, else `default`, and
        // `datafusion.public` exists for DML scratch tables. With DataFusion's
        // own default (`public`) a bare `employees` resolved to
        // `public.employees`, a different table from the governed
        // `default.employees`.
        let ctx = DFSessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new()
                .with_default_catalog_and_schema("datafusion", "default"),
        );
        ctx.catalog("datafusion")
            .expect("default catalog")
            .register_schema(
                "public",
                Arc::new(datafusion::catalog::MemorySchemaProvider::new()),
            )
            .expect("register public");
        (handler, session, table_ident, ctx)
    }

    async fn compute_predicates_for_employees(
        handler: &WriteHandler,
        session: &sqe_core::Session,
        table_ident: &TableIdent,
    ) -> sqe_policy::write_predicates::WritePolicyPredicates {
        use arrow_schema::{DataType, Field, Schema as ArrowSchema2};
        let schema = Arc::new(ArrowSchema2::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("ssn", DataType::Utf8, true),
            Field::new("region", DataType::Utf8, true),
        ]));
        let mut policy_summary = None;
        handler
            .compute_write_predicates(session, None, table_ident, schema, &mut policy_summary)
            .await
            .unwrap()
    }

    /// DELETE, UPDATE and MERGE resolve the target's policy under the
    /// target's catalog: the statement's qualifier, else the session catalog.
    /// A catalog-scoped store holds the row filter under `ws_a.default`, so
    /// the same `default.employees` in `ws_b` is not filtered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dml_target_policy_is_keyed_on_the_target_catalog() {
        use datafusion::logical_expr::{col, lit};
        use sqe_policy::plan_rewriter::PolicyPlanRewriter;
        use sqe_policy::policy_store::InMemoryPolicyStore;
        use sqe_policy::{PolicyStore, ResolvedPolicy};
        use sqlparser::ast::TableFactor;
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;

        struct Scoped(InMemoryPolicyStore);
        #[async_trait::async_trait]
        impl PolicyStore for Scoped {
            fn catalog_scoped(&self) -> bool {
                true
            }
            async fn resolve(
                &self,
                user: &sqe_core::SessionUser,
                table: &str,
                namespace: &str,
            ) -> sqe_core::Result<ResolvedPolicy> {
                self.0.resolve(user, table, namespace).await
            }
        }
        let store = InMemoryPolicyStore::new();
        let mut pol = ResolvedPolicy::default();
        pol.row_filters.push(col("region").eq(lit("EU")));
        store.add_table_policy("ws_a.default", "employees", pol).await;
        let enforcer: Arc<dyn sqe_policy::PolicyEnforcer> =
            Arc::new(PolicyPlanRewriter::new(Arc::new(Scoped(store))));
        let handler = WriteHandler::new(write_test_config()).with_policy_enforcer(enforcer);
        let mut session = sqe_core::Session::new(
            "alice".to_string(),
            "tok".to_string().into(),
            None,
            chrono::Utc::now(),
            vec![],
        );
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, true),
            arrow_schema::Field::new("region", arrow_schema::DataType::Utf8, true),
        ]));

        let target = |sql: &str| -> ObjectName {
            let stmt = Parser::parse_sql(&GenericDialect {}, sql)
                .unwrap()
                .remove(0);
            match &stmt {
                Statement::Delete(_) => delete_target_object_name(&stmt).unwrap().clone(),
                Statement::Update(_) => update_target_object_name(&stmt).unwrap().clone(),
                Statement::Merge(m) => match &m.table {
                    TableFactor::Table { name, .. } => name.clone(),
                    other => panic!("merge target: {other}"),
                },
                other => panic!("unexpected statement: {other}"),
            }
        };
        let filtered = |session: &sqe_core::Session, name: ObjectName| {
            let (handler, schema) = (&handler, schema.clone());
            let session = session.clone();
            async move {
                let ident = resolve_table_ident(&name, &session).unwrap();
                handler
                    .compute_write_predicates(
                        &session,
                        catalog_qualifier(&name),
                        &ident,
                        schema,
                        &mut None,
                    )
                    .await
                    .unwrap()
                    .row_filter_sql
                    .is_some()
            }
        };

        for (catalog, expect) in [("ws_a", true), ("ws_b", false)] {
            for sql in [
                format!("DELETE FROM {catalog}.default.employees WHERE id = 1"),
                format!("UPDATE {catalog}.default.employees SET region = 'US'"),
                format!(
                    "MERGE INTO {catalog}.default.employees t USING src s ON t.id = s.id \
                     WHEN MATCHED THEN DELETE"
                ),
            ] {
                assert_eq!(filtered(&session, target(&sql)).await, expect, "{sql}");
            }
        }

        // An unqualified target takes the session catalog.
        session.default_catalog = Some("ws_a".to_string());
        assert!(filtered(&session, target("DELETE FROM default.employees WHERE id = 1")).await);
        session.default_catalog = Some("ws_b".to_string());
        assert!(!filtered(&session, target("DELETE FROM default.employees WHERE id = 1")).await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delete_with_row_filter_keeps_rows_outside_user_view() {
        use arrow_array::Array as _;
        use datafusion::logical_expr::{col, lit};
        let (handler, session, table_ident, ctx) =
            employees_handler_with_policy(Some(col("region").eq(lit("EU"))), vec![]).await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;
        assert!(predicates.row_filter_sql.is_some(), "row filter expected");

        // User says DELETE everything (WHERE TRUE). With the EU row filter the
        // effective predicate is "TRUE AND region = 'EU'", so only EU rows
        // (ids 1 and 3) get filtered out, leaving the US rows (ids 2 and 4).
        let batch = make_employee_batch();
        let survivors = handler
            .filter_batch_negate(&ctx, &session, &batch, "TRUE", "", &table_ident, &predicates)
            .await
            .unwrap();
        assert_eq!(survivors.num_rows(), 2, "US rows must survive");
        let regions = survivors
            .column_by_name("region")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap()
            .clone();
        for i in 0..regions.len() {
            assert_eq!(regions.value(i), "US", "EU rows must not survive");
        }
    }

    fn int64_column(batch: &arrow_array::RecordBatch, name: &str) -> Vec<Option<i64>> {
        let col = batch.column_by_name(name).expect("column");
        let col = arrow::compute::cast(col, &arrow_schema::DataType::Int64).unwrap();
        col.as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap()
            .iter()
            .collect()
    }

    /// A fallible WHERE / SET never runs on a row the caller's row filter
    /// hides: the evaluators read every column through the row-filter guard,
    /// so a hidden row is all NULL to the user's SQL. `1 / (id - 2)` divides
    /// by zero only on id 2, a hidden US row.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dml_caller_predicate_cannot_error_on_hidden_rows() {
        use datafusion::logical_expr::{col, lit};
        use sqe_policy::MaskType;
        let fallible = "1 / (id - 2) = 1";
        let batch = make_employee_batch();

        // Unguarded, the predicate fails on id 2.
        let (handler, session, table_ident, ctx) = employees_handler_with_policy(None, vec![]).await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;
        let err = handler
            .filter_batch_match(&ctx, &session, &batch, fallible, "", &table_ident, &predicates)
            .await
            .expect_err("unguarded, the predicate divides by zero");
        assert!(err.to_string().contains("Divide by zero"), "{err}");

        let (handler, session, table_ident, ctx) = employees_handler_with_policy(
            Some(col("region").eq(lit("EU"))),
            vec![("ssn", MaskType::Redact("***".to_string()))],
        )
        .await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;

        let survivors = handler
            .filter_batch_negate(&ctx, &session, &batch, fallible, "", &table_ident, &predicates)
            .await
            .unwrap();
        assert_eq!(int64_column(&survivors, "id"), vec![Some(1), Some(2), Some(4)]);

        let matched = handler
            .filter_batch_match(&ctx, &session, &batch, fallible, "", &table_ident, &predicates)
            .await
            .unwrap();
        assert_eq!(
            matched.iter().collect::<Vec<_>>(),
            vec![Some(false), Some(false), Some(true), Some(false)]
        );

        // UPDATE: only id 3 changes; every hidden column, the masked one
        // included, is written back as stored.
        let stmt = sqlparser::parser::Parser::parse_sql(
            &sqlparser::dialect::GenericDialect {},
            "UPDATE employees SET ssn = CAST(1 / (id - 2) AS VARCHAR)",
        )
        .unwrap()
        .pop()
        .unwrap();
        let sqlparser::ast::Statement::Update(update) = stmt else {
            panic!("expected UPDATE");
        };
        let out = handler
            .apply_update(&ctx, &session, &batch, &update.assignments, fallible, "", &table_ident, &predicates)
            .await
            .unwrap();
        let expected = arrow_array::RecordBatch::try_new(
            batch.schema(),
            vec![
                batch.column(0).clone(),
                Arc::new(arrow_array::StringArray::from(vec!["111-11", "222-22", "1", "444-44"])),
                batch.column(2).clone(),
            ],
        )
        .unwrap();
        let out = arrow::compute::cast(out.column(1), &arrow_schema::DataType::Utf8)
            .map(|ssn| {
                arrow_array::RecordBatch::try_new(
                    batch.schema(),
                    vec![out.column(0).clone(), ssn, out.column(2).clone()],
                )
                .unwrap()
            })
            .unwrap();
        assert_eq!(out, expected);
    }

    /// A row whose row-filter verdict is NULL is hidden: DELETE keeps it, and
    /// a boolean column reads NULL through the guard on it, so a predicate
    /// that fails unless the hidden value is NULL does not fail.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dml_null_row_filter_verdict_hides_the_row() {
        use arrow_array::{BooleanArray, Int64Array, StringArray};
        use arrow_schema::{DataType, Field, Schema as ArrowSchema2};
        use datafusion::logical_expr::{col, lit};
        let (handler, session, table_ident, ctx) =
            employees_handler_with_policy(Some(col("region").eq(lit("EU"))), vec![]).await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;
        let batch = arrow_array::RecordBatch::try_new(
            Arc::new(ArrowSchema2::new(vec![
                Field::new("id", DataType::Int64, true),
                Field::new("ssn", DataType::Utf8, true),
                Field::new("region", DataType::Utf8, true),
                Field::new("active", DataType::Boolean, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1_i64, 2, 3])),
                Arc::new(StringArray::from(vec!["111-11", "222-22", "333-33"])),
                Arc::new(StringArray::from(vec![Some("EU"), Some("US"), None])),
                Arc::new(BooleanArray::from(vec![true, false, false])),
            ],
        )
        .unwrap();

        let survivors = handler
            .filter_batch_negate(&ctx, &session, &batch, "TRUE", "", &table_ident, &predicates)
            .await
            .unwrap();
        assert_eq!(int64_column(&survivors, "id"), vec![Some(2), Some(3)]);

        let probe = "1 / (CASE WHEN active IS NULL OR id = 1 THEN 1 ELSE 0 END) = 1";
        let survivors = handler
            .filter_batch_negate(&ctx, &session, &batch, probe, "", &table_ident, &predicates)
            .await
            .unwrap();
        assert_eq!(int64_column(&survivors, "id"), vec![Some(2), Some(3)]);

        // Without a policy, a NULL WHERE verdict does not delete the row either.
        let (handler, session, table_ident, ctx) = employees_handler_with_policy(None, vec![]).await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;
        let survivors = handler
            .filter_batch_negate(&ctx, &session, &batch, "region = 'EU'", "", &table_ident, &predicates)
            .await
            .unwrap();
        assert_eq!(int64_column(&survivors, "id"), vec![Some(2), Some(3)]);
    }

    /// The admit and raw aliases are internal to the policy relation.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dml_where_cannot_reference_internal_policy_aliases() {
        use datafusion::logical_expr::{col, lit};
        let (handler, session, table_ident, ctx) =
            employees_handler_with_policy(Some(col("region").eq(lit("EU"))), vec![]).await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;
        let err = handler
            .filter_batch_match(&ctx, &session, &make_employee_batch(), "\"__pol_admit_x\"", "", &table_ident, &predicates)
            .await
            .expect_err("internal alias refused");
        assert!(err.to_string().contains("__pol_"), "{err}");
    }

    // #729: appends honour the target row filter / restricted columns
    // (PostgreSQL RLS WITH CHECK) instead of only the source SELECT.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn with_check_refuses_rows_outside_row_filter_and_restricted_values() {
        use datafusion::logical_expr::{col, lit};
        let (handler, session, table_ident, ctx) = employees_handler_with_policy(
            Some(col("region").eq(lit("EU"))),
            vec![("ssn", sqe_policy::MaskType::Nullify)],
        )
        .await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;

        // Mixed EU/US batch with plaintext ssn: refused (restricted column set).
        let err = check_batch_within_policy(&ctx, &make_employee_batch(), &table_ident, &predicates)
            .await
            .expect_err("non-NULL restricted column must be refused");
        assert!(err.to_string().contains("restricted"), "{err}");

        // NULL ssn, but a US row: refused by the row filter.
        let batch = make_employee_batch();
        let ssn_null = Arc::new(arrow_array::StringArray::from(vec![None::<&str>; 4]));
        let mixed = arrow_array::RecordBatch::try_new(
            batch.schema(),
            vec![batch.column(0).clone(), ssn_null.clone(), batch.column(2).clone()],
        )
        .unwrap();
        let err = check_batch_within_policy(&ctx, &mixed, &table_ident, &predicates)
            .await
            .expect_err("rows outside the row filter must be refused");
        assert!(err.to_string().contains("2 row(s) fall outside"), "{err}");

        // All EU, NULL ssn: admitted.
        let eu_only = arrow::compute::filter_record_batch(
            &mixed,
            &arrow_array::BooleanArray::from(vec![true, false, true, false]),
        )
        .unwrap();
        check_batch_within_policy(&ctx, &eu_only, &table_ident, &predicates)
            .await
            .expect("visible rows are admitted");
    }

    // Non-IN subqueries in a DML WHERE read other tables under the caller's
    // policy, not raw: a scalar subquery over a row-filtered table sees only
    // the caller's rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dml_where_scalar_subquery_applies_row_filter() {
        use datafusion::logical_expr::{col, lit};
        let (handler, session, _employees, ctx) =
            employees_handler_with_policy(Some(col("region").eq(lit("EU"))), vec![]).await;
        ctx.register_batch("employees", make_employee_batch()).unwrap();
        let mine = TableIdent::new(NamespaceIdent::new("default".to_string()), "mine".to_string());
        let no_policy = sqe_policy::write_predicates::WritePolicyPredicates::default();

        let mask = handler
            .filter_batch_match(
                &ctx,
                &session,
                &make_employee_batch(),
                "(SELECT COUNT(*) FROM employees WHERE region = 'US') > 0",
                "",
                &mine,
                &no_policy,
            )
            .await
            .unwrap();
        assert_eq!(mask.true_count(), 0, "US rows are hidden from the caller");
    }

    // A correlated SET subquery (decorrelated into a join) reads the other
    // table masked.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dml_set_scalar_subquery_applies_column_mask() {
        use arrow_array::Array as _;
        use sqe_policy::MaskType;
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;
        let (handler, session, _employees, ctx) =
            employees_handler_with_policy(None, vec![("ssn", MaskType::Redact("***".to_string()))])
                .await;
        ctx.register_batch("employees", make_employee_batch()).unwrap();
        let mine = TableIdent::new(NamespaceIdent::new("default".to_string()), "mine".to_string());
        let no_policy = sqe_policy::write_predicates::WritePolicyPredicates::default();

        let sql = "UPDATE mine SET region = (SELECT e.ssn FROM employees e WHERE e.id = mine.id)";
        let assignments = match Parser::parse_sql(&GenericDialect {}, sql).unwrap().pop().unwrap() {
            sqlparser::ast::Statement::Update(update) => update.assignments,
            _ => panic!("expected UPDATE"),
        };
        let out = handler
            .apply_update(
                &ctx,
                &session,
                &make_employee_batch(),
                &assignments,
                "TRUE",
                "",
                &mine,
                &no_policy,
            )
            .await
            .unwrap();
        let region = out
            .column_by_name("region")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap()
            .clone();
        for i in 0..region.len() {
            assert_eq!(region.value(i), "***", "raw ssn copied at index {i}");
        }
    }

    /// Register MERGE-shaped scratch relations (`__sqe_merge_*`, as the CoW
    /// and MoR paths name them) over the employee rows, for #804.
    fn register_merge_scratch(ctx: &DFSessionContext) {
        for name in ["__sqe_merge_target_x", "__sqe_merge_source_x"] {
            let provider = datafusion::datasource::MemTable::try_new(
                make_employee_batch().schema(),
                vec![vec![make_employee_batch()]],
            )
            .unwrap();
            ctx.register_table(format!("datafusion.public.{name}"), Arc::new(provider)).unwrap();
        }
    }

    // #804: a correlated SET subquery in a MERGE reads the other table
    // masked, while the scratch target and source are read as registered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn merge_set_subquery_applies_column_mask() {
        use arrow_array::Array as _;
        use sqe_policy::MaskType;
        let (handler, session, _employees, ctx) =
            employees_handler_with_policy(None, vec![("ssn", MaskType::Redact("***".to_string()))])
                .await;
        ctx.register_batch("employees", make_employee_batch()).unwrap();
        register_merge_scratch(&ctx);

        let sql = "SELECT t.ssn AS kept, (SELECT MAX(e.ssn) FROM employees e WHERE e.id = t.id) AS copied \
                   FROM datafusion.public.__sqe_merge_target_x t \
                   JOIN datafusion.public.__sqe_merge_source_x s ON t.id = s.id ORDER BY t.id";
        let batches = handler
            .plan_merge_sql(&ctx, &session, sql, "MERGE query")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let batch = arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap();
        let strings = |name: &str| -> Vec<String> {
            let col = arrow::compute::cast(batch.column_by_name(name).unwrap(), &arrow_schema::DataType::Utf8)
                .unwrap();
            let col = col.as_any().downcast_ref::<arrow_array::StringArray>().unwrap();
            (0..col.len()).map(|i| col.value(i).to_string()).collect()
        };
        assert_eq!(strings("copied"), vec!["***"; 4], "raw ssn copied from the other table");
        assert_eq!(strings("kept"), vec!["111-11", "222-22", "333-33", "444-44"], "scratch re-masked");
    }

    // #804: an ON / WHEN subquery reads the other table row-filtered, in the
    // merge query and in the count queries (cardinality, WITH CHECK, empty
    // source) alike, so neither the merged rows nor a count reveal hidden rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn merge_on_subquery_applies_row_filter() {
        use datafusion::logical_expr::{col, lit};
        let (handler, session, _employees, ctx) =
            employees_handler_with_policy(Some(col("region").eq(lit("EU"))), vec![]).await;
        ctx.register_batch("employees", make_employee_batch()).unwrap();
        register_merge_scratch(&ctx);

        let from = "FROM datafusion.public.__sqe_merge_target_x t \
                    JOIN datafusion.public.__sqe_merge_source_x s ON t.id = s.id \
                    AND EXISTS (SELECT 1 FROM employees e WHERE e.id = t.id AND e.region = 'US')";
        let count = |sql: String| {
            let handler = &handler;
            let (ctx, session) = (&ctx, &session);
            async move {
                scalar_count(handler.plan_merge_sql(ctx, session, &sql, "MERGE count").await.unwrap(), "MERGE count")
                    .await
                    .unwrap()
            }
        };
        assert_eq!(count(format!("SELECT COUNT(*) {from}")).await, 0, "US rows are hidden from the caller");
        // The scratch relations themselves are not filtered: 4 matched pairs.
        assert_eq!(
            count(
                "SELECT COUNT(*) FROM datafusion.public.__sqe_merge_target_x t \
                 JOIN datafusion.public.__sqe_merge_source_x s ON t.id = s.id"
                    .to_string()
            )
            .await,
            4
        );

        // The cardinality check runs the same governed planning: a duplicate
        // match that only exists through hidden rows is not a violation.
        let pair = "SELECT COUNT(*) FROM datafusion.public.__sqe_merge_target_x t \
                    JOIN datafusion.public.__sqe_merge_source_x s \
                    ON t.id = s.id OR EXISTS (SELECT 1 FROM employees e WHERE e.region = 'US')";
        let matched = "SELECT COUNT(*) FROM datafusion.public.__sqe_merge_target_x";
        handler
            .check_merge_cardinality(&ctx, &session, pair, matched)
            .await
            .expect("hidden rows cannot create a cardinality violation");
    }

    // #731: the IN-subquery keyset SELECT goes through the enforcer, so a
    // DELETE/UPDATE ... WHERE id IN (SELECT ...) only sees the caller's rows.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn in_subquery_lift_applies_row_filter_to_keyset() {
        use datafusion::logical_expr::{col, lit};
        let (handler, session, _table_ident, ctx) =
            employees_handler_with_policy(Some(col("region").eq(lit("EU"))), vec![]).await;
        ctx.register_batch("employees", make_employee_batch()).unwrap();

        let (where_sql, joins_sql, _guard) = handler
            .lift_in_subqueries(&session, "id IN (SELECT id FROM employees)", &ctx)
            .await
            .unwrap();
        // The outer scan is deliberately unenforced: only the keyset decides.
        let rows: usize = ctx
            .sql(&format!("SELECT id FROM employees{joins_sql} WHERE {where_sql}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert_eq!(rows, 2, "keyset must contain only the EU ids (1, 3)");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delete_count_with_row_filter_matches_admitted_rows() {
        use datafusion::logical_expr::{col, lit};
        let (handler, session, table_ident, ctx) =
            employees_handler_with_policy(Some(col("region").eq(lit("EU"))), vec![]).await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;

        // User says DELETE WHERE TRUE. Policy restricts to EU rows. Match
        // count must be the EU rows (2), not every row (4).
        let batch = make_employee_batch();
        let mask = handler
            .filter_batch_match(&ctx, &session, &batch, "TRUE", "", &table_ident, &predicates)
            .await
            .unwrap();
        let matched: u32 = (0..mask.len()).map(|i| mask.value(i) as u32).sum();
        assert_eq!(matched, 2, "only EU rows should be marked for deletion");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn delete_match_with_column_mask_uses_masked_value_in_where() {
        use sqe_policy::MaskType;
        let (handler, session, table_ident, ctx) =
            employees_handler_with_policy(None, vec![("ssn", MaskType::Redact("***".to_string()))])
                .await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;
        assert!(predicates.column_mask_sqls.contains_key("ssn"));

        // User asks to delete rows where ssn = '111-11'. The mask redacts
        // ssn to '***', so the WHERE evaluator must see '***' for every row
        // and match zero rows.
        let batch = make_employee_batch();
        let mask = handler
            .filter_batch_match(
                &ctx,
                &session,
                &batch,
                "ssn = '111-11'",
                "",
                &table_ident,
                &predicates,
            )
            .await
            .unwrap();
        let matched: u32 = (0..mask.len()).map(|i| mask.value(i) as u32).sum();
        assert_eq!(matched, 0, "masked ssn must not match the raw value");

        // The complementary check: WHERE ssn = '***' matches every row when
        // the mask is in effect. Confirms the policy substitution actually
        // runs in the evaluator.
        let mask2 = handler
            .filter_batch_match(&ctx, &session, &batch, "ssn = '***'", "", &table_ident, &predicates)
            .await
            .unwrap();
        let matched2: u32 = (0..mask2.len()).map(|i| mask2.value(i) as u32).sum();
        assert_eq!(matched2, 4, "every row matches the redacted ssn");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn update_with_row_filter_only_modifies_admitted_rows() {
        use arrow_array::Array as _;
        use datafusion::logical_expr::{col, lit};
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;
        let (handler, session, table_ident, ctx) =
            employees_handler_with_policy(Some(col("region").eq(lit("EU"))), vec![]).await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;

        // UPDATE employees SET ssn = 'X' WHERE TRUE. Policy restricts to EU.
        let sql = "UPDATE employees SET ssn = 'X'";
        let stmt = Parser::parse_sql(&GenericDialect {}, sql)
            .unwrap()
            .pop()
            .unwrap();
        let assignments = match stmt {
            sqlparser::ast::Statement::Update(update) => update.assignments,
            _ => panic!("expected UPDATE"),
        };
        let batch = make_employee_batch();
        let rewritten = handler
            .apply_update(
                &ctx,
                &session,
                &batch,
                &assignments,
                "TRUE",
                "",
                &table_ident,
                &predicates,
            )
            .await
            .unwrap();
        // EU rows (ids 1 and 3) should have ssn = 'X'; US rows (ids 2 and 4)
        // should keep their original ssn.
        let ssn = rewritten
            .column_by_name("ssn")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap()
            .clone();
        let region = rewritten
            .column_by_name("region")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap()
            .clone();
        for i in 0..rewritten.num_rows() {
            if region.value(i) == "EU" {
                assert_eq!(ssn.value(i), "X", "EU row must be updated at index {i}");
            } else {
                assert_ne!(
                    ssn.value(i),
                    "X",
                    "US row must keep its original ssn at index {i}"
                );
            }
        }
    }

    // A HASH mask calls the internal keyed function, which the user's session
    // never registers. UPDATE and DELETE still plan (the masked relation comes
    // from the separate mask context), read the keyed hash, keep the stored
    // value of an unassigned masked column, and leave the function out of
    // reach of user SQL.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dml_under_keyed_hash_mask_plans_without_exposing_mask_udf() {
        use arrow_array::StringArray;
        use sqe_policy::sha256_udf::{sha256_udf, MASK_HASH_UDF_NAME};
        use sqe_policy::MaskType;
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;

        let key = Arc::new(b"mask-key".to_vec());
        let (handler, session, table_ident, ctx) = employees_handler_with_keyed_policy(
            None,
            vec![("ssn", MaskType::Hash)],
            Some(key.clone()),
        )
        .await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;

        let hash_of = |udf: datafusion::logical_expr::ScalarUDF, v: &str| {
            let v = v.to_string();
            async move {
                let c = DFSessionContext::new();
                c.register_udf(udf.clone());
                let b = c
                    .sql(&format!("SELECT {}('{v}')", udf.name()))
                    .await
                    .unwrap()
                    .collect()
                    .await
                    .unwrap();
                let a =
                    arrow::compute::cast(b[0].column(0), &arrow_schema::DataType::Utf8).unwrap();
                a.as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .value(0)
                    .to_string()
            }
        };
        let keyed = hash_of(sha256_udf(Some(key.clone())), "111-11").await;
        let unkeyed = hash_of(sha256_udf(None), "111-11").await;
        assert_ne!(keyed, unkeyed, "the mask must be the keyed hash");

        let assignments = |sql: &str| match Parser::parse_sql(&GenericDialect {}, sql)
            .unwrap()
            .pop()
            .unwrap()
        {
            sqlparser::ast::Statement::Update(update) => update.assignments,
            _ => panic!("expected UPDATE"),
        };
        let batch = make_employee_batch();
        let out = handler
            .apply_update(
                &ctx,
                &session,
                &batch,
                &assignments("UPDATE employees SET region = ssn WHERE id = 1"),
                "id = 1",
                "",
                &table_ident,
                &predicates,
            )
            .await
            .expect("UPDATE under a HASH mask must plan");
        let column = |name: &str| {
            out.column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone()
        };
        let (ssn, region) = (column("ssn"), column("region"));
        assert_eq!(region.value(0), keyed, "SET reads the keyed mask");
        assert_eq!(
            (0..4).map(|i| ssn.value(i)).collect::<Vec<_>>(),
            vec!["111-11", "222-22", "333-33", "444-44"],
            "the unassigned masked column keeps its stored values"
        );
        assert_eq!(
            (1..4).map(|i| region.value(i)).collect::<Vec<_>>(),
            vec!["US", "EU", "US"],
            "rows outside WHERE are unchanged"
        );

        // DELETE's WHERE reads the same keyed mask.
        let matched = handler
            .filter_batch_match(
                &ctx,
                &session,
                &batch,
                &format!("ssn = '{keyed}'"),
                "",
                &table_ident,
                &predicates,
            )
            .await
            .expect("DELETE under a HASH mask must plan");
        assert_eq!(matched.true_count(), 1);

        // The internal function stays out of the user's session.
        assert!(
            !ctx.state()
                .scalar_functions()
                .contains_key(MASK_HASH_UDF_NAME),
            "mask UDF leaked into the session"
        );
        assert!(
            ctx.sql(&format!("SELECT {MASK_HASH_UDF_NAME}('111-11')"))
                .await
                .is_err(),
            "user SQL must not resolve the keyed mask function"
        );
        let res = handler
            .apply_update(
                &ctx,
                &session,
                &batch,
                &assignments(&format!(
                    "UPDATE employees SET region = {MASK_HASH_UDF_NAME}(region)"
                )),
                "TRUE",
                "",
                &table_ident,
                &predicates,
            )
            .await;
        assert!(
            res.is_err(),
            "user SET must not resolve the keyed mask function"
        );
    }

    // WITH CHECK: an updated row must still satisfy the caller's row filter,
    // so it cannot be moved out of their view.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn update_refuses_rows_moved_outside_row_filter() {
        use datafusion::logical_expr::{col, lit};
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;
        let (handler, session, table_ident, ctx) =
            employees_handler_with_policy(Some(col("region").eq(lit("EU"))), vec![]).await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;
        let update = |sql: &str| match Parser::parse_sql(&GenericDialect {}, sql).unwrap().pop().unwrap() {
            sqlparser::ast::Statement::Update(update) => update.assignments,
            _ => panic!("expected UPDATE"),
        };
        let batch = make_employee_batch();

        let err = handler
            .apply_update(&ctx, &session, &batch, &update("UPDATE employees SET region = 'US'"), "TRUE", "", &table_ident, &predicates)
            .await
            .expect_err("moving EU rows to US must be refused");
        assert!(err.to_string().contains("row-level security"), "{err}");

        // Staying inside the filter is fine, and hidden US rows are untouched.
        handler
            .apply_update(&ctx, &session, &batch, &update("UPDATE employees SET ssn = 'X'"), "TRUE", "", &table_ident, &predicates)
            .await
            .expect("in-filter update is allowed");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn update_with_column_mask_writes_raw_value_for_unchanged_rows() {
        use arrow_array::Array as _;
        use sqe_policy::MaskType;
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;
        let (handler, session, table_ident, ctx) =
            employees_handler_with_policy(None, vec![("ssn", MaskType::Redact("***".to_string()))])
                .await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;

        // UPDATE employees SET region = 'XX' WHERE id = 1. The ssn column is
        // masked but is NOT being assigned. The CASE-ELSE branch must write
        // the raw ssn back to disk for every row, not the masked '***'.
        let sql = "UPDATE employees SET region = 'XX' WHERE id = 1";
        let stmt = Parser::parse_sql(&GenericDialect {}, sql)
            .unwrap()
            .pop()
            .unwrap();
        let (assignments, where_sql) = match stmt {
            sqlparser::ast::Statement::Update(update) => {
                (update.assignments, format!("{}", update.selection.unwrap()))
            }
            _ => panic!("expected UPDATE"),
        };

        let batch = make_employee_batch();
        let rewritten = handler
            .apply_update(
                &ctx,
                &session,
                &batch,
                &assignments,
                &where_sql,
                "",
                &table_ident,
                &predicates,
            )
            .await
            .unwrap();
        let ssn = rewritten
            .column_by_name("ssn")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap()
            .clone();
        for i in 0..ssn.len() {
            assert_ne!(
                ssn.value(i),
                "***",
                "raw ssn must persist for unchanged column at index {i}"
            );
        }
    }

    // The raw-value alias for a masked column is internal: a SET or WHERE
    // naming it must not read the unmasked value.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn update_cannot_reference_internal_raw_alias() {
        use arrow_array::Array as _;
        use sqe_policy::MaskType;
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;
        let (handler, session, table_ident, ctx) =
            employees_handler_with_policy(None, vec![("ssn", MaskType::Redact("***".to_string()))])
                .await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;

        let sql = "UPDATE employees SET region = \"__pol_raw_ssn\"";
        let stmt = Parser::parse_sql(&GenericDialect {}, sql)
            .unwrap()
            .pop()
            .unwrap();
        let assignments = match stmt {
            sqlparser::ast::Statement::Update(update) => update.assignments,
            _ => panic!("expected UPDATE"),
        };
        let batch = make_employee_batch();
        let result = handler
            .apply_update(&ctx, &session, &batch, &assignments, "TRUE", "", &table_ident, &predicates)
            .await;
        if let Ok(rewritten) = result {
            let region = rewritten
                .column_by_name("region")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .unwrap()
                .clone();
            for i in 0..region.len() {
                assert!(
                    !region.value(i).contains('-'),
                    "raw ssn leaked into region at index {i}"
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn update_count_with_row_filter_matches_admitted_rows() {
        // 509: the CoW UPDATE derives its affected-row count from the match
        // mask's true_count() instead of a second COUNT(*) plan per batch.
        use datafusion::logical_expr::{col, lit};
        let (handler, session, table_ident, ctx) =
            employees_handler_with_policy(Some(col("region").eq(lit("EU"))), vec![]).await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;
        let batch = make_employee_batch();
        let mask = handler
            .filter_batch_match(&ctx, &session, &batch, "TRUE", "", &table_ident, &predicates)
            .await
            .unwrap();
        assert_eq!(
            mask.true_count(),
            2,
            "row filter must shrink the affected count"
        );
    }

    // -------------------------------------------------------------------------
    // 509: per-batch evaluator scratch tables
    // -------------------------------------------------------------------------

    /// Names of every table registered in the `datafusion.public` schema of
    /// `ctx` that looks like a DML evaluator scratch table (new or legacy).
    fn dml_scratch_tables(ctx: &DFSessionContext) -> Vec<String> {
        ctx.catalog("datafusion")
            .expect("datafusion catalog")
            .schema("public")
            .expect("public schema")
            .table_names()
            .into_iter()
            .filter(|n| {
                n.starts_with(DML_SCRATCH_PREFIX)
                    || n.starts_with("__delete_")
                    || n.starts_with("__mor_delete_")
                    || n.starts_with("__update_")
                    || n.starts_with("__count_")
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failing_predicate_leaves_no_scratch_tables_registered() {
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;
        let (handler, session, table_ident, ctx) =
            employees_handler_with_policy(None, vec![]).await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;
        let batch = make_employee_batch();

        // A WHERE that references a column the batch does not have fails at
        // planning, after the scratch table was registered.
        let err = handler
            .filter_batch_match(
                &ctx,
                &session,
                &batch,
                "no_such_column = 1",
                "",
                &table_ident,
                &predicates,
            )
            .await
            .expect_err("unknown column must fail to plan");
        assert!(err.to_string().contains("no_such_column"), "{err}");
        assert!(
            dml_scratch_tables(&ctx).is_empty(),
            "filter_batch_match leaked: {:?}",
            dml_scratch_tables(&ctx)
        );

        handler
            .filter_batch_negate(
                &ctx,
                &session,
                &batch,
                "no_such_column = 1",
                "",
                &table_ident,
                &predicates,
            )
            .await
            .expect_err("unknown column must fail to plan");
        assert!(
            dml_scratch_tables(&ctx).is_empty(),
            "filter_batch_negate leaked: {:?}",
            dml_scratch_tables(&ctx)
        );

        let stmt = Parser::parse_sql(
            &GenericDialect {},
            "UPDATE employees SET ssn = no_such_column WHERE id = 1",
        )
        .unwrap()
        .pop()
        .unwrap();
        let assignments = match stmt {
            sqlparser::ast::Statement::Update(update) => update.assignments,
            _ => panic!("expected UPDATE"),
        };
        handler
            .apply_update(
                &ctx,
                &session,
                &batch,
                &assignments,
                "id = 1",
                "",
                &table_ident,
                &predicates,
            )
            .await
            .expect_err("unknown column must fail to plan");
        assert!(
            dml_scratch_tables(&ctx).is_empty(),
            "apply_update leaked: {:?}",
            dml_scratch_tables(&ctx)
        );

        // And the success path leaves nothing behind either.
        handler
            .filter_batch_match(&ctx, &session, &batch, "id > 2", "", &table_ident, &predicates)
            .await
            .unwrap();
        assert!(dml_scratch_tables(&ctx).is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn interleaved_evaluations_on_same_table_are_independent() {
        use arrow_array::{Int64Array, StringArray};
        let (handler, session, table_ident, ctx) =
            employees_handler_with_policy(None, vec![]).await;
        let predicates = compute_predicates_for_employees(&handler, &session, &table_ident).await;

        // Two different batches of the same table evaluated concurrently in
        // one session context. With the old fixed `__mor_delete_employees`
        // name the second registration replaced the first and one evaluation
        // saw the other's rows.
        let batch_a = make_employee_batch(); // ids 1..4 -> "id > 2" matches 2
        let batch_b = arrow_array::RecordBatch::try_new(
            batch_a.schema(),
            vec![
                Arc::new(Int64Array::from(vec![10_i64, 20, 30, 40, 50])),
                Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e"])),
                Arc::new(StringArray::from(vec!["EU", "EU", "EU", "EU", "EU"])),
            ],
        )
        .unwrap(); // "id > 2" matches all 5

        let mut joined = Vec::new();
        for _ in 0..8 {
            let a = handler.filter_batch_match(
                &ctx,
                &session,
                &batch_a,
                "id > 2",
                "",
                &table_ident,
                &predicates,
            );
            let b = handler.filter_batch_match(
                &ctx,
                &session,
                &batch_b,
                "id > 2",
                "",
                &table_ident,
                &predicates,
            );
            let (ra, rb) = futures::join!(a, b);
            joined.push((ra.unwrap(), rb.unwrap()));
        }
        for (ma, mb) in joined {
            assert_eq!(ma.len(), 4, "mask A must be batch A's length");
            assert_eq!(ma.true_count(), 2, "batch A: ids 3 and 4 match");
            assert_eq!(mb.len(), 5, "mask B must be batch B's length");
            assert_eq!(mb.true_count(), 5, "batch B: every id matches");
        }
        assert!(dml_scratch_tables(&ctx).is_empty());
    }

    // -------------------------------------------------------------------------
    // 504: MoR key accumulation is pool-visible
    // -------------------------------------------------------------------------

    /// A MoR DELETE whose matched keys exceed the pool fails with a typed
    /// `ResourceExhausted` naming the consumer, not an abort. Exercised at the
    /// accumulator level: the handler pushes each projected key batch through
    /// exactly this buffer, and a full MoR DELETE needs a live catalog + table
    /// (integration rig), which the unit suite does not have.
    #[test]
    fn mor_key_buffer_denies_over_pool_naming_consumer() {
        use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool};
        let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(4 * 1024));
        let mut keys = TrackedBatchBuffer::gated(&pool, "mor-delete-key-buffer", true);
        let batch = make_employee_batch();
        let key_only = batch.project(&[0]).unwrap();
        let mut denied = None;
        for _ in 0..1024 {
            if let Err(e) = keys.push(key_only.clone()) {
                denied = Some(e);
                break;
            }
        }
        let err = denied.expect("4 KiB pool must deny the key accumulation");
        assert_eq!(err.error_code(), SqeErrorCode::ResourceExhausted);
        assert!(
            err.to_string().contains("mor-delete-key-buffer"),
            "error must name the consumer: {err}"
        );
        // Pool accounting is intact after the denial.
        assert_eq!(pool.reserved(), keys.reserved_bytes());
        drop(keys);
        assert_eq!(pool.reserved(), 0, "reservation released on drop");
    }

    // -------------------------------------------------------------------------
    // commit conflict retry classifier (#47)
    // -------------------------------------------------------------------------

    #[test]
    fn is_conflict_message_table() {
        // (label, message, is a conflict)
        let cases = [
            (
                "is_conflict_message_matches_vendor_conflicts/commit_conflicted",
                "Commit conflicted for table: db.t",
                true,
            ),
            (
                "is_conflict_message_matches_vendor_conflicts/catalog_commit_conflicts",
                "CatalogCommitConflicts: stale snapshot 12345",
                true,
            ),
            (
                "is_conflict_message_matches_vendor_conflicts/row_delta",
                "RowDelta conflict on partition",
                true,
            ),
            (
                "is_conflict_message_matches_vendor_conflicts/retryable",
                "Operation marked retryable=true",
                true,
            ),
            (
                "is_conflict_message_ignores_unrelated_errors/not_found",
                "table not found",
                false,
            ),
            (
                "is_conflict_message_ignores_unrelated_errors/parquet_footer",
                "malformed parquet footer",
                false,
            ),
            (
                "is_conflict_message_ignores_unrelated_errors/refused",
                "connection refused",
                false,
            ),
        ];
        let mut failures = Vec::new();
        for (label, msg, want) in cases {
            if is_conflict_message(msg) != want {
                failures.push(format!("{label}: {msg:?} should be conflict={want}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // -------------------------------------------------------------------------
    // 506: the shared rewrite-commit retry helper
    // 502: partition-spec-aware CoW pruning
    // 507: the post-commit invalidation hook
    // -------------------------------------------------------------------------

    /// Local `Table` with fs FileIO rooted at `dir` and the metadata in `json`
    /// (the `{location}` placeholder is filled in). No snapshots: the rewrite
    /// commit under test only ADDS files, and `check_file_existence` is off by
    /// default in `RewriteFilesAction`, so nothing has to exist on storage.
    fn local_table(dir: &tempfile::TempDir, json: &str) -> IcebergTable {
        let json = json.replace("{location}", dir.path().to_str().unwrap());
        let metadata: iceberg::spec::TableMetadata =
            serde_json::from_str(&json).expect("test table metadata");
        let file_io = iceberg::io::FileIO::new_with_fs();
        IcebergTable::builder()
            .runtime(iceberg::Runtime::current())
            .metadata(metadata)
            .identifier(TableIdent::from_strs(["ns", "tbl"]).unwrap())
            .file_io(file_io)
            .build()
            .expect("test table")
    }

    const UNPARTITIONED_META: &str = r#"{
      "format-version": 2,
      "table-uuid": "0a1b2c3d-4e5f-4a7b-8c9d-0e1f2a3b4c5d",
      "location": "{location}",
      "last-sequence-number": 1,
      "last-updated-ms": 1602638573590,
      "last-column-id": 1,
      "current-schema-id": 0,
      "schemas": [
        {"type": "struct", "schema-id": 0, "fields": [
          {"id": 1, "name": "id", "required": true, "type": "int"}
        ]}
      ],
      "default-spec-id": 0,
      "partition-specs": [{"spec-id": 0, "fields": []}],
      "last-partition-id": 999,
      "default-sort-order-id": 0,
      "sort-orders": [{"order-id": 0, "fields": []}],
      "properties": {}
    }"#;

    /// A table that has been through `ALTER TABLE ... REPLACE PARTITION FIELD`:
    /// spec 0 (the generation the older files were written under) partitions by
    /// `country`, spec 1 — the default — by `region`. Both partition values are
    /// strings at index 0, which is exactly the shape the pre-502 pruning
    /// misread: it indexed an old-spec file's struct with the DEFAULT spec's
    /// field index and compared the file's `country` value against a `region`
    /// constraint.
    const EVOLVED_SPEC_META: &str = r#"{
      "format-version": 2,
      "table-uuid": "1a1b2c3d-4e5f-4a7b-8c9d-0e1f2a3b4c5d",
      "location": "{location}",
      "last-sequence-number": 3,
      "last-updated-ms": 1602638573590,
      "last-column-id": 3,
      "current-schema-id": 0,
      "schemas": [
        {"type": "struct", "schema-id": 0, "fields": [
          {"id": 1, "name": "id", "required": true, "type": "int"},
          {"id": 2, "name": "region", "required": false, "type": "string"},
          {"id": 3, "name": "country", "required": false, "type": "string"}
        ]}
      ],
      "default-spec-id": 1,
      "partition-specs": [
        {"spec-id": 0, "fields": [
          {"source-id": 3, "field-id": 1000, "name": "country", "transform": "identity"}
        ]},
        {"spec-id": 1, "fields": [
          {"source-id": 2, "field-id": 1001, "name": "region", "transform": "identity"}
        ]}
      ],
      "last-partition-id": 1001,
      "default-sort-order-id": 0,
      "sort-orders": [{"order-id": 0, "fields": []}],
      "properties": {}
    }"#;

    /// Fabricated `DataFile` carrying an explicit spec id and partition struct
    /// (same shape as `crates/sqe-compaction/src/rewrite.rs`'s `data_file_part`).
    fn test_data_file(path: &str, spec_id: i32, partition: iceberg::spec::Struct) -> DataFile {
        use iceberg::spec::{DataFileBuilder, DataFileFormat};
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(128)
            .record_count(1)
            .partition(partition)
            .partition_spec_id(spec_id)
            .build()
            .expect("build data file")
    }

    /// `iceberg::Catalog` whose `update_table` loses the first `fail_first`
    /// optimistic-concurrency races. The conflict is reported the way a real
    /// catalog reports it in the *message* but WITHOUT `retryable`: the
    /// vendored `Transaction::commit` has its own inner retry for retryable
    /// errors, which would swallow the conflict before the helper under test
    /// ever saw it.
    ///
    /// `unauthorized_load`, when set, is the 1-based `load_table` call that
    /// fails with the 401 `SessionCatalogBridge` hands back (sqe#803).
    #[derive(Debug)]
    struct FlakyCatalog {
        table: IcebergTable,
        fail_first: usize,
        commits: std::sync::Mutex<usize>,
        unauthorized_load: Option<usize>,
        loads: std::sync::Mutex<usize>,
        /// The first `unknown_commits` commits fail with an unknown outcome.
        unknown_commits: usize,
        /// Served by `load_table` once `moved_after` commits were sent: the
        /// table as it would look if one of them had landed.
        moved: Option<IcebergTable>,
        moved_after: usize,
    }

    impl FlakyCatalog {
        fn new(table: IcebergTable, fail_first: usize) -> Self {
            Self {
                table,
                fail_first,
                commits: std::sync::Mutex::new(0),
                unauthorized_load: None,
                loads: std::sync::Mutex::new(0),
                unknown_commits: 0,
                moved: None,
                moved_after: 1,
            }
        }

        fn commit_count(&self) -> usize {
            *self.commits.lock().expect("commit counter")
        }
    }

    #[async_trait::async_trait]
    impl Catalog for FlakyCatalog {
        async fn load_table(&self, _table: &TableIdent) -> iceberg::Result<IcebergTable> {
            let mut n = self.loads.lock().expect("load counter");
            *n += 1;
            if self.unauthorized_load == Some(*n) {
                // The shape `SessionCatalogBridge::load_table` produces for a
                // catalog 401.
                return Err(iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "Catalog HTTP 401 (other): Failed to load table: Unexpected, context: \
                     { status: 401 Unauthorized } => Received response with unexpected status code",
                )
                .with_context("status", "401"));
            }
            drop(n);
            if self.commit_count() >= self.moved_after {
                if let Some(moved) = &self.moved {
                    return Ok(moved.clone());
                }
            }
            Ok(self.table.clone())
        }

        async fn update_table(
            &self,
            _commit: iceberg::TableCommit,
        ) -> iceberg::Result<IcebergTable> {
            let mut n = self.commits.lock().expect("commit counter");
            *n += 1;
            if *n <= self.unknown_commits {
                // iceberg-rust's REST catalog text for a 5xx on the commit.
                return Err(iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "An unknown server-side problem occurred; the commit state is unknown.",
                ));
            }
            if *n <= self.fail_first {
                Err(iceberg::Error::new(
                    iceberg::ErrorKind::DataInvalid,
                    "Commit conflicted for table: ns.tbl",
                ))
            } else {
                Ok(self.table.clone())
            }
        }

        async fn list_namespaces(
            &self,
            _parent: Option<&NamespaceIdent>,
        ) -> iceberg::Result<Vec<NamespaceIdent>> {
            unimplemented!("not used by the retry helper")
        }
        async fn create_namespace(
            &self,
            _namespace: &NamespaceIdent,
            _properties: std::collections::HashMap<String, String>,
        ) -> iceberg::Result<iceberg::Namespace> {
            unimplemented!("not used by the retry helper")
        }
        async fn get_namespace(
            &self,
            _namespace: &NamespaceIdent,
        ) -> iceberg::Result<iceberg::Namespace> {
            unimplemented!("not used by the retry helper")
        }
        async fn namespace_exists(&self, _namespace: &NamespaceIdent) -> iceberg::Result<bool> {
            unimplemented!("not used by the retry helper")
        }
        async fn update_namespace(
            &self,
            _namespace: &NamespaceIdent,
            _properties: std::collections::HashMap<String, String>,
        ) -> iceberg::Result<()> {
            unimplemented!("not used by the retry helper")
        }
        async fn drop_namespace(&self, _namespace: &NamespaceIdent) -> iceberg::Result<()> {
            unimplemented!("not used by the retry helper")
        }
        async fn list_tables(
            &self,
            _namespace: &NamespaceIdent,
        ) -> iceberg::Result<Vec<TableIdent>> {
            unimplemented!("not used by the retry helper")
        }
        async fn create_table(
            &self,
            _namespace: &NamespaceIdent,
            _creation: TableCreation,
        ) -> iceberg::Result<IcebergTable> {
            unimplemented!("not used by the retry helper")
        }
        async fn drop_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
            unimplemented!("not used by the retry helper")
        }
        async fn purge_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
            unimplemented!("not used by the retry helper")
        }
        async fn table_exists(&self, _table: &TableIdent) -> iceberg::Result<bool> {
            unimplemented!("not used by the retry helper")
        }
        async fn rename_table(&self, _src: &TableIdent, _dest: &TableIdent) -> iceberg::Result<()> {
            unimplemented!("not used by the retry helper")
        }
        async fn register_table(
            &self,
            _table: &TableIdent,
            _metadata_location: String,
        ) -> iceberg::Result<IcebergTable> {
            unimplemented!("not used by the retry helper")
        }
    }

    /// 506: the closure re-runs the whole rewrite per attempt, the helper stops
    /// once the commit lands, and each lost race is counted on
    /// `sqe_write_commit_retries_total{op}`.
    #[tokio::test]
    async fn commit_rewrite_with_retry_reruns_the_rewrite_and_counts_conflicts() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        let dir = tempfile::tempdir().expect("tempdir");
        let table = local_table(&dir, UNPARTITIONED_META);
        let catalog = FlakyCatalog::new(table.clone(), 2);
        let metrics = Arc::new(sqe_metrics::MetricsRegistry::new().expect("metrics"));
        let handler = WriteHandler::new(write_test_config()).with_metrics(metrics.clone());
        let ident = TableIdent::from_strs(["ns", "tbl"]).unwrap();

        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_for_closure = attempts.clone();
        let outcome = handler
            .commit_rewrite_with_retry(&catalog, &ident, "unit-test", "UNIT TEST", move |_fresh| {
                let attempts = attempts_for_closure.clone();
                async move {
                    let n = attempts.fetch_add(1, AtomicOrdering::SeqCst) + 1;
                    Ok(Some(RewriteAttempt {
                        add: vec![test_data_file(
                            &format!("s3://bucket/attempt-{n}.parquet"),
                            0,
                            iceberg::spec::Struct::empty(),
                        )],
                        remove: vec![],
                        cleanup: None,
                        value: n,
                    }))
                }
            })
            .await
            .expect("the third attempt commits");

        assert_eq!(outcome, Some(3), "the winning attempt's value is returned");
        assert_eq!(
            attempts.load(AtomicOrdering::SeqCst),
            3,
            "the rewrite re-runs per attempt; re-committing stale files would \
             drop the concurrent writer's changes"
        );
        assert_eq!(catalog.commit_count(), 3);
        assert_eq!(
            metrics
                .write_commit_retries_total
                .with_label_values(&["unit-test"])
                .get(),
            2,
            "one increment per lost race, not per attempt"
        );
    }

    /// 506: a closure that reports "nothing to do" never reaches a commit.
    #[tokio::test]
    async fn commit_rewrite_with_retry_skips_the_commit_when_there_is_nothing_to_do() {
        let dir = tempfile::tempdir().expect("tempdir");
        let table = local_table(&dir, UNPARTITIONED_META);
        let catalog = FlakyCatalog::new(table, 0);
        let handler = WriteHandler::new(write_test_config());
        let ident = TableIdent::from_strs(["ns", "tbl"]).unwrap();

        let outcome: Option<usize> = handler
            .commit_rewrite_with_retry(&catalog, &ident, "unit-test", "UNIT TEST", |_fresh| async {
                Ok(None)
            })
            .await
            .expect("no-op is not an error");

        assert!(outcome.is_none());
        assert_eq!(catalog.commit_count(), 0, "no snapshot for a no-op");
    }

    /// 506: a non-conflict error propagates on the first attempt, labelled with
    /// the statement the user typed.
    #[tokio::test]
    async fn commit_rewrite_with_retry_does_not_retry_a_non_conflict_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let table = local_table(&dir, UNPARTITIONED_META);
        // Any positive count: the error message below is what decides.
        let catalog = FlakyCatalog::new(table, 1);
        let handler = WriteHandler::new(write_test_config());
        let ident = TableIdent::from_strs(["ns", "tbl"]).unwrap();

        let err = handler
            .commit_rewrite_with_retry(
                &catalog,
                &ident,
                "unit-test",
                "DELETE",
                |_fresh| async move {
                    Err::<Option<RewriteAttempt<()>>, _>(SqeError::with_code(SqeErrorCode::ExecutionFailed,
                        "read failed".to_string(),
                    ))
                },
            )
            .await
            .expect_err("the closure's error propagates");
        assert!(format!("{err}").contains("read failed"), "err: {err}");
        assert_eq!(catalog.commit_count(), 0);
    }

    /// sqe#803: a 401 on the reload inside `Transaction::commit` (the second
    /// `load_table`) used to end a finished CTAS. The attempt is retried and
    /// the data files are appended exactly once.
    #[tokio::test]
    async fn commit_with_retry_survives_a_401_on_the_commit_reload() {
        let dir = tempfile::tempdir().expect("tempdir");
        let table = local_table(&dir, UNPARTITIONED_META);
        let catalog = FlakyCatalog {
            unauthorized_load: Some(2),
            ..FlakyCatalog::new(table, 0)
        };
        let ident = TableIdent::from_strs(["ns", "tbl"]).unwrap();
        let files = vec![test_data_file(
            "s3://bucket/ctas.parquet",
            0,
            iceberg::spec::Struct::empty(),
        )];

        commit_with_retry(&catalog, &ident, "unit-test", |fresh| {
            let files = files.clone();
            let catalog = &catalog;
            async move {
                let tx = Transaction::new(&fresh);
                let tx = tx.fast_append().add_data_files(files).apply(tx)?;
                tx.commit(catalog).await
            }
        })
        .await
        .expect("the 401 is retried");

        assert_eq!(
            catalog.commit_count(),
            1,
            "one update_table, no double append"
        );
        assert_eq!(
            *catalog.loads.lock().expect("load counter"),
            4,
            "two loads per attempt, two attempts"
        );
    }

    fn table_at(table: &IcebergTable, metadata_location: &str) -> IcebergTable {
        IcebergTable::builder()
            .runtime(iceberg::Runtime::current())
            .metadata(table.metadata_ref())
            .metadata_location(metadata_location)
            .identifier(table.identifier().clone())
            .file_io(table.file_io().clone())
            .build()
            .expect("test table")
    }

    /// `engine_write`: a reload the write gate refused (keyless, marked
    /// `sqe.write-denied`) never gets a commit built on it.
    #[tokio::test]
    async fn commit_with_retry_refuses_a_write_denied_reload() {
        let dir = tempfile::tempdir().expect("tempdir");
        let plain = local_table(&dir, UNPARTITIONED_META);
        let mut props = plain.file_io().config().props().clone();
        props.insert(
            sqe_catalog::engine_identity::WRITE_DENIED_PROP.to_string(),
            "true".to_string(),
        );
        let denied = IcebergTable::builder()
            .runtime(iceberg::Runtime::current())
            .metadata(plain.metadata_ref())
            .identifier(plain.identifier().clone())
            .file_io(
                iceberg::io::FileIOBuilder::new(sqe_catalog::storage_factory())
                    .with_props(props)
                    .build(),
            )
            .build()
            .expect("denied table");
        assert!(sqe_catalog::engine_identity::is_write_denied(&denied));
        let catalog = FlakyCatalog::new(denied, 0);
        let err = append_once(&catalog)
            .await
            .expect_err("a write-denied reload must not be committed");
        assert!(err.to_string().contains("Access denied"), "{err}");
        // A commit site's usual wrap still reaches the client as ACCESS_DENIED.
        let wrapped = SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("Failed to commit INSERT: {err}"),
        );
        assert_eq!(wrapped.error_code(), SqeErrorCode::AccessDenied);
        assert_eq!(catalog.commit_count(), 0);
    }

    async fn append_once(catalog: &FlakyCatalog) -> iceberg::Result<IcebergTable> {
        let ident = TableIdent::from_strs(["ns", "tbl"]).unwrap();
        let files = vec![test_data_file(
            "s3://bucket/insert.parquet",
            0,
            iceberg::spec::Struct::empty(),
        )];
        commit_with_retry(catalog, &ident, "unit-test", |fresh| {
            let files = files.clone();
            async move {
                let tx = Transaction::new(&fresh);
                let tx = tx.fast_append().add_data_files(files).apply(tx)?;
                tx.commit(catalog).await
            }
        })
        .await
    }

    /// Snowflake Horizon answers a commit sent right after the previous one
    /// with a 500 that applied nothing. The table still sits at the location
    /// the attempt was built on, so the commit is sent again.
    #[tokio::test(start_paused = true)]
    async fn an_unknown_outcome_on_an_unmoved_table_is_retried() {
        let dir = tempfile::tempdir().expect("tempdir");
        let table = table_at(
            &local_table(&dir, UNPARTITIONED_META),
            "mem://t/v1.metadata.json",
        );
        let catalog = FlakyCatalog {
            unknown_commits: 1,
            ..FlakyCatalog::new(table, 0)
        };

        append_once(&catalog)
            .await
            .expect("the unknown outcome is retried");
        assert_eq!(catalog.commit_count(), 2);
    }

    /// The table moved after the unknown outcome: the commit may have landed,
    /// so it is not sent again and the caller gets the unknown-state error
    /// (and keeps its data files).
    #[tokio::test(start_paused = true)]
    async fn an_unknown_outcome_on_a_moved_table_is_returned() {
        let dir = tempfile::tempdir().expect("tempdir");
        let base = local_table(&dir, UNPARTITIONED_META);
        let catalog = FlakyCatalog {
            unknown_commits: 1,
            moved: Some(table_at(&base, "mem://t/v2.metadata.json")),
            ..FlakyCatalog::new(table_at(&base, "mem://t/v1.metadata.json"), 0)
        };

        let err = append_once(&catalog).await.expect_err("not retried");
        assert!(crate::commit::is_unknown_outcome(&err), "err: {err}");
        assert_eq!(catalog.commit_count(), 1, "sent once");
    }

    /// Once an attempt's outcome was unknown, a later conflict must not
    /// rebuild on a moved table either: the move may be that first commit.
    #[tokio::test(start_paused = true)]
    async fn after_an_unknown_outcome_a_conflict_on_a_moved_table_stops() {
        let dir = tempfile::tempdir().expect("tempdir");
        let base = local_table(&dir, UNPARTITIONED_META);
        // Commit 1: unknown, table unmoved on reload (moved only serves after
        // commit 2). Commit 2: conflict. Reload: moved -> stop.
        let catalog = FlakyCatalog {
            unknown_commits: 1,
            moved: Some(table_at(&base, "mem://t/v2.metadata.json")),
            moved_after: 2,
            ..FlakyCatalog::new(table_at(&base, "mem://t/v1.metadata.json"), 2)
        };

        let err = append_once(&catalog)
            .await
            .expect_err("stops on the moved table");
        assert!(crate::commit::is_unknown_outcome(&err), "err: {err}");
        assert_eq!(catalog.commit_count(), 2);
    }

    /// A table without a metadata location cannot be checked, so an unknown
    /// outcome on it is never retried.
    #[tokio::test(start_paused = true)]
    async fn an_unknown_outcome_without_a_location_is_returned() {
        let dir = tempfile::tempdir().expect("tempdir");
        let catalog = FlakyCatalog {
            unknown_commits: 1,
            ..FlakyCatalog::new(local_table(&dir, UNPARTITIONED_META), 0)
        };

        let err = append_once(&catalog).await.expect_err("not retried");
        assert!(crate::commit::is_unknown_outcome(&err), "err: {err}");
        assert_eq!(catalog.commit_count(), 1);
    }

    /// 502: an old-spec file is partitioned by `country`, not by `region`, so
    /// `DELETE ... WHERE region = 'EU'` cannot rule it out. Evaluated against
    /// the DEFAULT spec (as it was before this fix) its `country = 'US'` value
    /// read as `region = 'US'`, "provably differed" from `'EU'`, and the file
    /// was dropped from the rewrite set — leaving its EU rows alive.
    #[tokio::test]
    async fn partition_prune_keeps_files_from_an_older_partition_spec() {
        use iceberg::spec::{Literal, Struct};
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;

        let dir = tempfile::tempdir().expect("tempdir");
        let table = local_table(&dir, EVOLVED_SPEC_META);

        let sql = "DELETE FROM t WHERE region = 'EU'";
        let stmt = Parser::parse_sql(&GenericDialect {}, sql)
            .unwrap()
            .remove(0);
        let where_expr = match &stmt {
            Statement::Delete(d) => d.selection.clone().expect("WHERE"),
            other => panic!("expected DELETE, got {other}"),
        };

        // Old-spec file partitioned by country=US (it may still hold EU rows),
        // plus two files from the current spec.
        let legacy = test_data_file(
            "s3://b/legacy.parquet",
            0,
            Struct::from_iter([Some(Literal::string("US"))]),
        );
        let eu = test_data_file(
            "s3://b/eu.parquet",
            1,
            Struct::from_iter([Some(Literal::string("EU"))]),
        );
        let us = test_data_file(
            "s3://b/us.parquet",
            1,
            Struct::from_iter([Some(Literal::string("US"))]),
        );

        let (to_rewrite, pruned) = partition_prune_cow_files(
            vec![legacy.clone(), eu.clone(), us.clone()],
            &table,
            Some(&where_expr),
        );
        let paths: Vec<&str> = to_rewrite.iter().map(|f| f.file_path()).collect();
        assert!(
            paths.contains(&"s3://b/legacy.parquet"),
            "a pre-evolution file must never be pruned: {paths:?}"
        );
        assert!(paths.contains(&"s3://b/eu.parquet"), "{paths:?}");
        assert!(
            !paths.contains(&"s3://b/us.parquet"),
            "a new-spec file whose partition provably differs is still pruned: {paths:?}"
        );
        assert_eq!(pruned, 1);

        // The bug's fingerprint, pinned so the fix cannot be undone quietly:
        // evaluated against the DEFAULT spec the legacy file DOES look
        // provably different, which is what used to prune it.
        let constraints = extract_partition_eq_constraints(&where_expr);
        assert!(
            !partition_could_match(
                legacy.partition(),
                table.metadata().default_partition_spec().as_ref(),
                table.metadata().current_schema().as_ref(),
                &constraints,
            ),
            "the default spec misreads an old-spec file; per-file spec lookup is the fix"
        );
    }

    /// 502: a file whose spec id is not in the table metadata is kept. The
    /// manifest is data we do not control, and dropping such a file from the
    /// rewrite set loses rows silently.
    #[tokio::test]
    async fn partition_prune_keeps_files_with_an_unknown_spec_id() {
        use iceberg::spec::{Literal, Struct};
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;

        let dir = tempfile::tempdir().expect("tempdir");
        let table = local_table(&dir, EVOLVED_SPEC_META);
        let stmt = Parser::parse_sql(&GenericDialect {}, "DELETE FROM t WHERE region = 'EU'")
            .unwrap()
            .remove(0);
        let where_expr = match &stmt {
            Statement::Delete(d) => d.selection.clone().expect("WHERE"),
            other => panic!("expected DELETE, got {other}"),
        };

        let unknown = test_data_file(
            "s3://b/unknown-spec.parquet",
            7,
            Struct::from_iter([Some(Literal::string("US"))]),
        );
        let (to_rewrite, pruned) =
            partition_prune_cow_files(vec![unknown], &table, Some(&where_expr));
        assert_eq!(to_rewrite.len(), 1, "unknown spec id is never pruned");
        assert_eq!(pruned, 0);
    }

    /// Records which eviction `after_commit` asked for.
    #[derive(Default)]
    struct RecordingInvalidator {
        seen: std::sync::Mutex<Vec<String>>,
    }

    #[async_trait::async_trait]
    impl TableCacheInvalidator for RecordingInvalidator {
        async fn invalidate_table_all_tokens(&self, table_ident: &TableIdent) {
            self.seen
                .lock()
                .expect("recorded idents")
                .push(format!("all:{table_ident}"));
        }

        async fn invalidate_table(&self, table_ident: &TableIdent) {
            self.seen
                .lock()
                .expect("recorded idents")
                .push(format!("own:{table_ident}"));
        }
    }

    /// 507: `after_commit` evicts the committed table for EVERY token, not just
    /// the writer's. `SessionCatalog` needs a live REST catalog to construct,
    /// so the assertion runs through the `TableCacheInvalidator` seam the hook
    /// takes.
    #[tokio::test]
    async fn after_commit_evicts_the_table_for_every_token() {
        let handler = WriteHandler::new(write_test_config());
        let session = test_session(Some("ns"));
        let recorder = RecordingInvalidator::default();
        let ident = TableIdent::from_strs(["ns", "tbl"]).unwrap();

        handler.after_commit(&session, &recorder, &ident).await;

        assert_eq!(
            recorder.seen.lock().expect("recorded idents").as_slice(),
            &["all:ns.tbl".to_string()]
        );
    }

    /// openspec 2.4: a commit inside a transaction moved only its branch, so
    /// only the writer's cached copy is evicted.
    #[tokio::test]
    async fn after_commit_inside_a_transaction_evicts_only_the_writer() {
        let handler = WriteHandler::new(write_test_config());
        let session = test_session(Some("ns"));
        let recorder = RecordingInvalidator::default();
        let ident = TableIdent::from_strs(["ns", "tbl"]).unwrap();

        sqe_catalog::txn::scope(
            Some(sqe_catalog::txn::TxnScope::new(sqe_core::txn_id::new_txn_id())),
            handler.after_commit(&session, &recorder, &ident),
        )
        .await;

        assert_eq!(
            recorder.seen.lock().expect("recorded idents").as_slice(),
            &["own:ns.tbl".to_string()]
        );
    }

    // -------------------------------------------------------------------------
    // 500: CREATE OR REPLACE TABLE AS SELECT — in-place swap vs. staged rename
    // -------------------------------------------------------------------------

    /// Iceberg + Arrow schema pair for a SELECT, the way
    /// `handle_ctas_streaming` derives them from the DataFrame.
    fn select_schemas(fields: Vec<arrow_schema::Field>) -> (Arc<ArrowSchema>, IcebergSchema) {
        let arrow = Arc::new(ArrowSchema::new(fields));
        let iceberg = arrow_schema_to_iceberg(&arrow).expect("iceberg schema");
        (arrow, iceberg)
    }

    /// Column set, order, type and nullability all have to match: the
    /// streaming writer stamps each batch onto the LIVE schema positionally, so
    /// anything else would cast into the old types or fail mid-write.
    #[tokio::test]
    async fn ctas_replace_is_not_in_place_when_the_schema_differs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = local_table(&dir, UNPARTITIONED_META);

        let (extra_col, extra_ice) = select_schemas(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("added", DataType::Utf8, true),
        ]);
        assert!(!ctas_replace_is_in_place(
            &live, &extra_col, None, &extra_ice
        ));

        let (widened, widened_ice) = select_schemas(vec![Field::new("id", DataType::Int64, false)]);
        assert!(!ctas_replace_is_in_place(
            &live,
            &widened,
            None,
            &widened_ice
        ));

        let (renamed, renamed_ice) =
            select_schemas(vec![Field::new("key", DataType::Int32, false)]);
        assert!(!ctas_replace_is_in_place(
            &live,
            &renamed,
            None,
            &renamed_ice
        ));

        let (nullable, nullable_ice) =
            select_schemas(vec![Field::new("id", DataType::Int32, true)]);
        assert!(!ctas_replace_is_in_place(
            &live,
            &nullable,
            None,
            &nullable_ice
        ));
    }

    /// An in-place replace keeps the live properties, so a SELECT that adds
    /// or drops a JSON text column has to stage the table instead (#848).
    #[tokio::test]
    async fn ctas_replace_is_not_in_place_when_the_json_columns_differ() {
        use sqe_core::json_columns::JSON_FIELD_MARKER;
        use std::collections::HashMap;
        let meta = |props: &str| {
            UNPARTITIONED_META
                .replace(
                    r#"{"id": 1, "name": "id", "required": true, "type": "int"}"#,
                    r#"{"id": 1, "name": "j", "required": false, "type": "string"}"#,
                )
                .replace(r#""properties": {}"#, &format!(r#""properties": {props}"#))
        };
        let plain = Field::new("j", DataType::Utf8, true);
        let marked = plain.clone().with_metadata(HashMap::from([(
            JSON_FIELD_MARKER.to_string(),
            "true".to_string(),
        )]));
        let (plain_arrow, plain_ice) = select_schemas(vec![plain]);
        let (json_arrow, json_ice) = select_schemas(vec![marked]);

        let dir = tempfile::tempdir().expect("tempdir");
        let live_plain = local_table(&dir, &meta("{}"));
        assert!(ctas_replace_is_in_place(&live_plain, &plain_arrow, None, &plain_ice));
        assert!(!ctas_replace_is_in_place(&live_plain, &json_arrow, None, &json_ice));

        let live_json = local_table(&dir, &meta(r#"{"sqe.json-columns": "[\"j\"]"}"#));
        assert!(ctas_replace_is_in_place(&live_json, &json_arrow, None, &json_ice));
        assert!(!ctas_replace_is_in_place(&live_json, &plain_arrow, None, &plain_ice));
    }

    /// CREATE TABLE records the folded names of its `JSON` columns; a quoted
    /// name keeps its case (#848).
    #[test]
    fn declared_json_columns_folds_the_json_column_names() {
        let sql = r#"CREATE TABLE t (id INT, Doc JSON, "Raw" JSON, note VARCHAR)"#;
        let stmt = sqlparser::parser::Parser::parse_sql(
            &sqlparser::dialect::GenericDialect {},
            sql,
        )
        .expect("parse")
        .remove(0);
        let sqlparser::ast::Statement::CreateTable(ct) = stmt else {
            panic!("expected CREATE TABLE");
        };
        let columns = declared_json_columns(&ct.columns);
        assert_eq!(
            columns.into_iter().collect::<Vec<_>>(),
            vec!["Raw".to_string(), "doc".to_string()]
        );

        let mut props = std::collections::HashMap::new();
        record_json_columns(&mut props, Default::default());
        assert!(props.is_empty(), "no JSON columns, no property");
        record_json_columns(&mut props, declared_json_columns(&ct.columns));
        assert_eq!(props["sqe.json-columns"], r#"["Raw","doc"]"#);
    }

    /// An explicit `PARTITIONED BY` has to name the same source columns and
    /// transforms as the live default spec — the writer partitions with the
    /// live spec, so a differing clause would be silently ignored.
    #[tokio::test]
    async fn ctas_replace_in_place_requires_matching_partitioning() {
        use sqlparser::dialect::GenericDialect;
        use sqlparser::parser::Parser;

        let dir = tempfile::tempdir().expect("tempdir");
        // Default spec partitions by `region`; spec 0 by `country`.
        let live = local_table(&dir, EVOLVED_SPEC_META);
        let (arrow, iceberg) = select_schemas(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("region", DataType::Utf8, true),
            Field::new("country", DataType::Utf8, true),
        ]);

        let partition_expr = |sql: &str| -> sqlparser::ast::Expr {
            let stmt = Parser::parse_sql(&GenericDialect {}, sql)
                .unwrap()
                .remove(0);
            match stmt {
                Statement::Query(q) => match *q.body {
                    sqlparser::ast::SetExpr::Select(select) => {
                        select.projection.first().cloned().map(|p| match p {
                            sqlparser::ast::SelectItem::UnnamedExpr(e) => e,
                            other => panic!("expected a bare expression, got {other}"),
                        })
                    }
                    other => panic!("expected SELECT, got {other}"),
                }
                .expect("projection"),
                other => panic!("expected query, got {other}"),
            }
        };

        let same = build_partition_spec(Some(&partition_expr("SELECT region")), &iceberg)
            .expect("spec")
            .expect("some");
        assert!(ctas_replace_is_in_place(
            &live,
            &arrow,
            Some(&same),
            &iceberg
        ));

        let different = build_partition_spec(Some(&partition_expr("SELECT country")), &iceberg)
            .expect("spec")
            .expect("some");
        assert!(!ctas_replace_is_in_place(
            &live,
            &arrow,
            Some(&different),
            &iceberg
        ));

        // No PARTITIONED BY means unpartitioned (#892), so it does not fit a
        // partitioned live table.
        assert!(!ctas_replace_is_in_place(&live, &arrow, None, &iceberg));
    }

    // -------------------------------------------------------------------------
    // 513: the committing write paths, in process.
    //
    // Every test below drives a production `WriteHandler` (built from the
    // rig's config, so `resolve_session_catalog` yields a real
    // `SessionCatalog` over sqlite) through the same entry points
    // `query_handler` calls, commits real Parquet to a tempdir warehouse, and
    // reads the result back through the Iceberg table scan (delete-aware) or
    // a DataFusion `SELECT` over `SqeTableProvider`.
    //
    // Run with:
    //   RUST_MIN_STACK=33554432 cargo test -p sqe-coordinator \
    //       --features test-sqlite -- write_handler::
    //
    // CI: `aikido-test-rust` runs `cargo test --workspace --all-features`
    // under the same RUST_MIN_STACK, which enables `test-sqlite`, so these run
    // on every MR. Rig details: `crate::test_support::sqlite_rig`.
    // -------------------------------------------------------------------------
    #[cfg(feature = "test-sqlite")]
    mod committing {
        mod ctas_failures;
        mod fault_catalog;
        mod format_version;
        mod merge_cardinality;
        mod retry_failures;
        mod schema_drop;
        mod schema_tag_projection;
        mod set_columns;
        mod shape_replace;
        mod tag_audit;
        mod tag_guard;
        mod txn_failures;

        use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

        use super::*;
        use crate::test_support::sqlite_rig::{
            append_rows, ctas_select_sql, id_v_batch, id_v_pairs, id_v_schema, identity_spec,
            insert_select_sql, parse_one, rows_affected, SqliteRig,
        };
        use arrow_schema::{DataType, Field};

        fn handler(rig: &SqliteRig) -> WriteHandler {
            WriteHandler::new(rig.config.clone())
        }

        fn snapshot_count(table: &IcebergTable) -> usize {
            table.metadata().snapshots().count()
        }

        /// `CREATE TABLE ...` through `handle_create_table`.
        async fn run_create(h: &WriteHandler, rig: &SqliteRig, sql: &str) {
            h.handle_create_table(&rig.session(), &parse_one(sql))
                .await
                .expect("CREATE TABLE");
        }

        /// `INSERT ...` the way `query_handler` issues it; returns
        /// `rows_affected`.
        async fn run_insert(h: &WriteHandler, rig: &SqliteRig, sql: &str) -> sqe_core::Result<i64> {
            let stmt = parse_one(sql);
            let select_sql = insert_select_sql(&stmt);
            let ctx = DFSessionContext::new();
            let out = h
                .handle_insert_streaming(
                    &rig.session(),
                    &stmt,
                    &ctx,
                    &select_sql,
                    &mut None,
                    &mut None,
                )
                .await?;
            Ok(rows_affected(&out))
        }

        /// `CREATE [OR REPLACE] TABLE ... AS SELECT` through
        /// `handle_ctas_streaming`.
        async fn run_ctas(h: &WriteHandler, rig: &SqliteRig, sql: &str) -> Vec<RecordBatch> {
            let stmt = parse_one(sql);
            let select_sql = ctas_select_sql(&stmt);
            let ctx = DFSessionContext::new();
            h.handle_ctas_streaming(
                &rig.session(),
                &stmt,
                &ctx,
                &select_sql,
                &mut None,
                &mut None,
            )
            .await
            .expect("CTAS")
        }

        /// `DELETE ...` through the CoW/MoR dispatcher; returns
        /// `rows_affected`.
        async fn run_delete(h: &WriteHandler, rig: &SqliteRig, sql: &str) -> sqe_core::Result<i64> {
            let ctx = DFSessionContext::new();
            let out = h
                .handle_delete_dispatch(
                    &rig.session(),
                    &parse_one(sql),
                    rig.session_catalog().await,
                    &ctx,
                    &mut None,
                    &mut None,
                )
                .await?;
            Ok(rows_affected(&out))
        }

        /// `UPDATE ...` through the dispatcher; returns `rows_affected`.
        async fn run_update(h: &WriteHandler, rig: &SqliteRig, sql: &str) -> sqe_core::Result<i64> {
            let ctx = DFSessionContext::new();
            let out = h
                .handle_update_dispatch(
                    &rig.session(),
                    &parse_one(sql),
                    rig.session_catalog().await,
                    &ctx,
                    &mut None,
                    &mut None,
                )
                .await?;
            Ok(rows_affected(&out))
        }

        /// `MERGE ...` through the dispatcher with pre-executed source
        /// batches (the caller runs the source query in production); returns
        /// `rows_affected`.
        async fn run_merge(
            h: &WriteHandler,
            rig: &SqliteRig,
            sql: &str,
            source: Vec<RecordBatch>,
            source_schema_hint: Option<arrow_schema::SchemaRef>,
        ) -> sqe_core::Result<i64> {
            let ctx = DFSessionContext::new();
            let out = h
                .handle_merge_dispatch(
                    &rig.session(),
                    &parse_one(sql),
                    source,
                    source_schema_hint,
                    rig.session_catalog().await,
                    &ctx,
                    None,
                    &mut None,
                    &mut None,
                )
                .await?;
            Ok(rows_affected(&out))
        }

        /// A seeded `(id, v)` table `default.<name>` with rows 1..=3.
        async fn seeded_id_v(rig: &SqliteRig, name: &str) -> TableIdent {
            seeded_id_v_with(rig, name, std::collections::HashMap::new()).await
        }

        async fn seeded_id_v_with(
            rig: &SqliteRig,
            name: &str,
            props: std::collections::HashMap<String, String>,
        ) -> TableIdent {
            let table = rig
                .local_fs_table_with_properties(name, &id_v_schema(), None, props)
                .await;
            rig.commit_rows(&table, vec![id_v_batch(&[(1, "a"), (2, "b"), (3, "c")])])
                .await;
            rig.ident(name)
        }

        /// A hook that lands ONE concurrent append of `(99, "late")` on
        /// `ident` the first time a commit is about to happen, then stays
        /// quiet so the retry can succeed.
        fn late_append_hook(
            rig: &SqliteRig,
            ident: &TableIdent,
        ) -> (CommitRaceHook, Arc<AtomicBool>) {
            let fired = Arc::new(AtomicBool::new(false));
            let catalog = rig.catalog.clone();
            let ident = ident.clone();
            let fired_for_hook = fired.clone();
            let hook: CommitRaceHook = Arc::new(move || {
                let fired = fired_for_hook.clone();
                let catalog = catalog.clone();
                let ident = ident.clone();
                Box::pin(async move {
                    if fired.swap(true, AtomicOrdering::SeqCst) {
                        return;
                    }
                    append_rows(&catalog, &ident, vec![id_v_batch(&[(99, "late")])]).await;
                })
            });
            (hook, fired)
        }

        fn s(v: &str) -> Option<String> {
            Some(v.to_string())
        }

        // --- Snapshot properties (write-snapshot-properties, 3.3 / 3.4) ----
        //
        // The coordinator runs a statement inside `write_scope(.., Some(props), ..)`
        // after `SET SNAPSHOT_PROPERTIES`; these drive the real write paths the
        // same way and read the properties back from the snapshot summary.

        const RUN: &[(&str, &str)] = &[("run-id", "r1"), ("ticket", "T-9")];

        async fn with_props<F: std::future::Future>(pairs: &[(&str, &str)], f: F) -> F::Output {
            let props = sqe_core::snapshot_properties::SnapshotProperties::try_new(
                pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())),
            )
            .expect("valid snapshot properties");
            sqe_catalog::txn::write_scope(None, None, Some(Arc::new(props)), f).await
        }

        /// The summary of `ident`'s current snapshot.
        async fn head_summary(rig: &SqliteRig, ident: &TableIdent) -> iceberg::spec::Summary {
            rig.load(ident)
                .await
                .metadata()
                .current_snapshot()
                .expect("a snapshot")
                .summary()
                .clone()
        }

        fn assert_stamped(summary: &iceberg::spec::Summary) {
            assert_eq!(
                summary
                    .additional_properties
                    .get("run-id")
                    .map(String::as_str),
                Some("r1")
            );
            assert_eq!(
                summary
                    .additional_properties
                    .get("ticket")
                    .map(String::as_str),
                Some("T-9")
            );
        }

        fn mor_props() -> std::collections::HashMap<String, String> {
            std::collections::HashMap::from([(
                sqe_core::table_properties::WRITE_DELETE_MODE.to_string(),
                "merge-on-read".to_string(),
            )])
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn insert_stamps_the_snapshot_and_keeps_the_computed_summary() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let ident = seeded_id_v(&rig, "sp_insert").await;

            with_props(
                RUN,
                run_insert(&h, &rig, "INSERT INTO default.sp_insert VALUES (4, 'd')"),
            )
            .await
            .expect("INSERT");
            let summary = head_summary(&rig, &ident).await;
            assert_stamped(&summary);
            assert_eq!(summary.operation, iceberg::spec::Operation::Append);
            assert_eq!(
                summary
                    .additional_properties
                    .get("added-data-files")
                    .map(String::as_str),
                Some("1"),
                "the computed metrics stay"
            );

            // The next write, without properties, carries none of them.
            run_insert(&h, &rig, "INSERT INTO default.sp_insert VALUES (5, 'e')")
                .await
                .expect("INSERT");
            let summary = head_summary(&rig, &ident).await;
            assert!(
                !summary.additional_properties.contains_key("run-id"),
                "{summary:?}"
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn cow_delete_update_and_merge_stamp_the_snapshot() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let ident = seeded_id_v(&rig, "sp_cow").await;

            with_props(
                RUN,
                run_delete(&h, &rig, "DELETE FROM default.sp_cow WHERE id = 2"),
            )
            .await
            .expect("DELETE");
            let summary = head_summary(&rig, &ident).await;
            assert_stamped(&summary);
            assert_eq!(summary.operation, iceberg::spec::Operation::Overwrite);

            let ident_u = seeded_id_v(&rig, "sp_cow_update").await;
            with_props(
                RUN,
                run_update(
                    &h,
                    &rig,
                    "UPDATE default.sp_cow_update SET v = 'z' WHERE id = 1",
                ),
            )
            .await
            .expect("UPDATE");
            assert_stamped(&head_summary(&rig, &ident_u).await);

            let ident_m = seeded_id_v(&rig, "sp_cow_merge").await;
            with_props(
                RUN,
                run_merge(
                    &h,
                    &rig,
                    "MERGE INTO default.sp_cow_merge AS t USING src AS s ON t.id = s.id \
                     WHEN MATCHED THEN UPDATE SET v = s.v \
                     WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
                    vec![id_v_batch(&[(2, "B"), (9, "new")])],
                    None,
                ),
            )
            .await
            .expect("MERGE");
            assert_stamped(&head_summary(&rig, &ident_m).await);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn mor_delete_update_and_merge_stamp_the_snapshot() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let ident = seeded_id_v_with(&rig, "sp_mor", mor_props()).await;

            with_props(
                RUN,
                run_delete(&h, &rig, "DELETE FROM default.sp_mor WHERE id = 2"),
            )
            .await
            .expect("DELETE");
            let summary = head_summary(&rig, &ident).await;
            assert_stamped(&summary);
            assert!(
                summary
                    .additional_properties
                    .contains_key("added-delete-files"),
                "a position-delete commit: {summary:?}"
            );

            let ident_u = seeded_id_v_with(&rig, "sp_mor_update", mor_props()).await;
            with_props(
                RUN,
                run_update(
                    &h,
                    &rig,
                    "UPDATE default.sp_mor_update SET v = 'z' WHERE id = 1",
                ),
            )
            .await
            .expect("UPDATE");
            assert_stamped(&head_summary(&rig, &ident_u).await);

            let ident_m = seeded_id_v_with(&rig, "sp_mor_merge", mor_props()).await;
            with_props(
                RUN,
                run_merge(
                    &h,
                    &rig,
                    "MERGE INTO default.sp_mor_merge AS t USING src AS s ON t.id = s.id \
                     WHEN MATCHED THEN UPDATE SET v = s.v \
                     WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
                    vec![id_v_batch(&[(2, "B"), (9, "new")])],
                    None,
                ),
            )
            .await
            .expect("MERGE");
            assert_stamped(&head_summary(&rig, &ident_m).await);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn insert_overwrite_and_ctas_stamp_the_snapshot() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let ident = seeded_id_v(&rig, "sp_ow").await;
            with_props(
                RUN,
                run_insert(
                    &h,
                    &rig,
                    "INSERT OVERWRITE default.sp_ow SELECT * FROM (VALUES (7, 'z')) AS s(id, v)",
                ),
            )
            .await
            .expect("INSERT OVERWRITE");
            assert_stamped(&head_summary(&rig, &ident).await);

            with_props(
                RUN,
                run_ctas(
                    &h,
                    &rig,
                    "CREATE TABLE default.sp_ctas AS SELECT * FROM (VALUES (1, 'a')) AS s(id, v)",
                ),
            )
            .await;
            assert_stamped(&head_summary(&rig, &rig.ident("sp_ctas")).await);
        }

        /// 3.4: a write that changes nothing commits an empty `fast_append`
        /// that carries the properties; without properties it commits
        /// nothing, as before.
        #[tokio::test(flavor = "multi_thread")]
        async fn an_empty_write_commits_a_marker_snapshot_only_with_properties() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);

            // DELETE on a table that has no snapshot at all.
            run_create(
                &h,
                &rig,
                "CREATE TABLE default.sp_empty (id BIGINT, v VARCHAR)",
            )
            .await;
            let ident = rig.ident("sp_empty");
            let n = run_delete(&h, &rig, "DELETE FROM default.sp_empty WHERE id = 1")
                .await
                .expect("DELETE");
            assert_eq!(n, 0);
            assert_eq!(
                snapshot_count(&rig.load(&ident).await),
                0,
                "no properties: no commit"
            );

            let n = with_props(
                RUN,
                run_delete(&h, &rig, "DELETE FROM default.sp_empty WHERE id = 1"),
            )
            .await
            .expect("DELETE");
            assert_eq!(n, 0, "still reports zero rows");
            assert_eq!(
                snapshot_count(&rig.load(&ident).await),
                1,
                "the marker snapshot"
            );
            let summary = head_summary(&rig, &ident).await;
            assert_stamped(&summary);
            assert_eq!(summary.operation, iceberg::spec::Operation::Append);
            assert!(
                summary
                    .additional_properties
                    .get("added-data-files")
                    .is_none_or(|n| n == "0"),
                "no data file added: {summary:?}"
            );
            assert!(
                rows_of(rig.load(&ident).await).await.is_empty(),
                "no data change"
            );

            // A DELETE that matches nothing in a MoR table with rows.
            let mor = seeded_id_v_with(&rig, "sp_empty_mor", mor_props()).await;
            let before = snapshot_count(&rig.load(&mor).await);
            run_delete(&h, &rig, "DELETE FROM default.sp_empty_mor WHERE id = 999")
                .await
                .expect("DELETE");
            assert_eq!(
                snapshot_count(&rig.load(&mor).await),
                before,
                "no properties: no commit"
            );
            with_props(
                RUN,
                run_delete(&h, &rig, "DELETE FROM default.sp_empty_mor WHERE id = 999"),
            )
            .await
            .expect("DELETE");
            let table = rig.load(&mor).await;
            assert_eq!(snapshot_count(&table), before + 1);
            assert_stamped(&head_summary(&rig, &mor).await);
            assert_eq!(rows_of(table).await.len(), 3, "rows untouched");

            // An empty INSERT ... SELECT.
            let ins = seeded_id_v(&rig, "sp_empty_ins").await;
            let before = snapshot_count(&rig.load(&ins).await);
            let none = "INSERT INTO default.sp_empty_ins SELECT * FROM (VALUES (1, 'a')) AS s(id, v) WHERE id < 0";
            run_insert(&h, &rig, none).await.expect("INSERT");
            assert_eq!(snapshot_count(&rig.load(&ins).await), before);
            with_props(RUN, run_insert(&h, &rig, none))
                .await
                .expect("INSERT");
            assert_eq!(snapshot_count(&rig.load(&ins).await), before + 1);
            assert_stamped(&head_summary(&rig, &ins).await);

            // An empty CTAS: the table is created, and with properties it has
            // the marker snapshot.
            let empty_ctas = |name: &str| {
                format!(
                    "CREATE TABLE default.{name} AS SELECT * FROM (VALUES (1, 'a')) AS s(id, v) WHERE id < 0"
                )
            };
            run_ctas(&h, &rig, &empty_ctas("sp_ctas_plain")).await;
            assert_eq!(
                snapshot_count(&rig.load(&rig.ident("sp_ctas_plain")).await),
                0
            );
            with_props(RUN, run_ctas(&h, &rig, &empty_ctas("sp_ctas_marked"))).await;
            let marked = rig.ident("sp_ctas_marked");
            assert_eq!(snapshot_count(&rig.load(&marked).await), 1);
            assert_stamped(&head_summary(&rig, &marked).await);
        }

        /// The marker commit goes through `commit_with_retry`, so a concurrent
        /// append between its load and its commit is retried, not an error,
        /// and the marker still carries the properties.
        #[tokio::test(flavor = "multi_thread")]
        async fn the_marker_commit_survives_a_concurrent_append() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v_with(&rig, "sp_empty_race", mor_props()).await;
            let before = snapshot_count(&rig.load(&ident).await);
            let (hook, fired) = late_append_hook(&rig, &ident);
            let h = handler(&rig).with_test_commit_race_hook(hook);
            with_props(
                RUN,
                run_delete(&h, &rig, "DELETE FROM default.sp_empty_race WHERE id = 999"),
            )
            .await
            .expect("DELETE");
            assert!(fired.load(AtomicOrdering::SeqCst), "the race was exercised");
            // Seed + the late append + the marker.
            assert_eq!(snapshot_count(&rig.load(&ident).await), before + 2);
            assert_stamped(&head_summary(&rig, &ident).await);
        }

        // --- Explicit transactions (#821) ---------------------------------
        //
        // The coordinator runs every statement of a transaction inside
        // `sqe_catalog::txn::scope`; these drive the real write paths the
        // same way and publish or discard outside it, as COMMIT / ROLLBACK do.

        fn new_txn() -> Arc<sqe_catalog::txn::TxnScope> {
            sqe_catalog::txn::TxnScope::new(uuid::Uuid::new_v4().to_string())
        }

        /// `(id, v)` rows of `table` at its current snapshot, ordered by id.
        async fn rows_of(table: IcebergTable) -> Vec<(i64, Option<String>)> {
            if table.metadata().current_snapshot_id().is_none() {
                return Vec::new();
            }
            let provider = sqe_catalog::table_provider::SqeTableProvider::try_new(
                table,
                sqe_catalog::schema_tags::SchemaTagState::NotInherited,
                sqe_catalog::catalog_tags::CatalogTagState::NotInherited,
            )
            .await
            .expect("table provider");
            let ctx = DFSessionContext::new();
            ctx.register_table("t", Arc::new(provider))
                .expect("register");
            let batches = ctx
                .sql("SELECT id, v FROM t ORDER BY id")
                .await
                .expect("plan")
                .collect()
                .await
                .expect("execute");
            id_v_pairs(&batches)
        }

        /// What a statement inside `txn` reads for `ident`: the load goes
        /// through the session catalog, which pins it to the branch.
        async fn rows_in_txn(
            rig: &SqliteRig,
            txn: &Arc<sqe_catalog::txn::TxnScope>,
            ident: &TableIdent,
        ) -> Vec<(i64, Option<String>)> {
            let catalog = rig.session_catalog().await.as_catalog();
            let table = sqe_catalog::txn::scope(Some(Arc::clone(txn)), catalog.load_table(ident))
                .await
                .expect("load inside the transaction");
            rows_of(table).await
        }

        async fn insert_in(
            h: &WriteHandler,
            rig: &SqliteRig,
            txn: &Arc<sqe_catalog::txn::TxnScope>,
            sql: &str,
        ) -> sqe_core::Result<i64> {
            sqe_catalog::txn::scope(Some(Arc::clone(txn)), run_insert(h, rig, sql)).await
        }

        fn txn_refs(table: &IcebergTable) -> Vec<String> {
            table
                .metadata()
                .refs_iter()
                .map(|(name, _)| name.to_string())
                .filter(|name| sqe_catalog::txn::is_txn_ref(name))
                .collect()
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn transaction_writes_stay_on_the_branch_until_commit() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let ident = seeded_id_v(&rig, "tx_commit").await;
            let main_before = rig.load(&ident).await.metadata().current_snapshot_id();
            let txn = new_txn();

            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_commit VALUES (4, 'd')")
                .await
                .expect("first INSERT");
            // The second INSERT commits on top of the first one's branch head.
            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_commit VALUES (5, 'e')")
                .await
                .expect("second INSERT");

            let all = vec![(1, s("a")), (2, s("b")), (3, s("c")), (4, s("d")), (5, s("e"))];
            assert_eq!(rows_in_txn(&rig, &txn, &ident).await, all, "reads its own writes");
            let outside = rig.load(&ident).await;
            assert_eq!(outside.metadata().current_snapshot_id(), main_before);
            assert_eq!(
                rows_of(outside).await,
                vec![(1, s("a")), (2, s("b")), (3, s("c"))],
                "other sessions see main"
            );

            sqe_catalog::txn::publish(&txn).await.expect("COMMIT");
            let published = rig.load(&ident).await;
            assert!(txn_refs(&published).is_empty(), "COMMIT removes the branch");
            assert_eq!(
                txn.published(),
                vec![(
                    ident.clone(),
                    published.metadata().current_snapshot_id().expect("main head")
                )],
                "the audit trail names the snapshot COMMIT put on main"
            );
            assert_eq!(rows_of(published).await, all);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn dml_inside_a_transaction_sees_its_own_inserts() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let ident = seeded_id_v(&rig, "tx_dml").await;
            let txn = new_txn();
            let scope = || Some(Arc::clone(&txn));

            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_dml VALUES (4, 'd')")
                .await
                .expect("INSERT");
            let deleted = sqe_catalog::txn::scope(
                scope(),
                run_delete(&h, &rig, "DELETE FROM default.tx_dml WHERE id = 4"),
            )
            .await
            .expect("DELETE");
            assert_eq!(deleted, 1, "the DELETE reads the transaction's branch");
            let updated = sqe_catalog::txn::scope(
                scope(),
                run_update(&h, &rig, "UPDATE default.tx_dml SET v = 'z' WHERE id = 1"),
            )
            .await
            .expect("UPDATE");
            assert_eq!(updated, 1);

            sqe_catalog::txn::publish(&txn).await.expect("COMMIT");
            assert_eq!(
                rows_of(rig.load(&ident).await).await,
                vec![(1, s("z")), (2, s("b")), (3, s("c"))]
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_concurrent_commit_to_main_rolls_the_transaction_back() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let ident = seeded_id_v(&rig, "tx_conflict").await;
            let txn = new_txn();

            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_conflict VALUES (4, 'd')")
                .await
                .expect("INSERT");
            append_rows(&rig.catalog, &ident, vec![id_v_batch(&[(99, "late")])]).await;

            let err = sqe_catalog::txn::publish(&txn)
                .await
                .expect_err("main moved under the transaction");
            assert_eq!(err.error_code(), sqe_core::SqeErrorCode::TransactionConflict, "{err}");
            let table = rig.load(&ident).await;
            assert!(txn_refs(&table).is_empty(), "a conflict drops the branch");
            assert_eq!(
                rows_of(table).await,
                vec![(1, s("a")), (2, s("b")), (3, s("c")), (99, s("late"))],
                "the transaction's row never reaches main"
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn rollback_drops_the_branch_and_leaves_main_alone() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let ident = seeded_id_v(&rig, "tx_rollback").await;
            let main_before = rig.load(&ident).await.metadata().current_snapshot_id();
            let txn = new_txn();

            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_rollback VALUES (4, 'd')")
                .await
                .expect("INSERT");
            assert_eq!(txn_refs(&rig.load(&ident).await).len(), 1);

            sqe_catalog::txn::discard(&txn).await;
            let table = rig.load(&ident).await;
            assert!(txn_refs(&table).is_empty());
            assert_eq!(table.metadata().current_snapshot_id(), main_before);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn the_stale_branch_sweep_drops_only_branches_past_the_lifetime() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let ident = seeded_id_v(&rig, "tx_sweep").await;
            let main_before = rig.load(&ident).await.metadata().current_snapshot_id();
            let txn = new_txn();
            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_sweep VALUES (4, 'd')")
                .await
                .expect("INSERT");
            let sweep = |now_ms: i64| {
                sqe_catalog::txn::drop_stale_branches(rig.catalog.as_ref(), &ident, now_ms)
            };

            let now_ms = chrono::Utc::now().timestamp_millis();
            let dropped = sweep(now_ms).await.expect("sweep now");
            assert!(dropped.is_empty(), "an open transaction's branch is not stale");
            assert_eq!(txn_refs(&rig.load(&ident).await).len(), 1);

            // Two days on, no transaction can still be open.
            let lifetime_ms = sqe_catalog::txn::MAX_LIFETIME.as_millis() as i64;
            let dropped = sweep(now_ms + 2 * lifetime_ms).await.expect("sweep later");
            assert_eq!(dropped.len(), 1);
            let table = rig.load(&ident).await;
            assert!(txn_refs(&table).is_empty());
            assert_eq!(table.metadata().current_snapshot_id(), main_before);

            // Had the transaction still been open, it aborts: no lost write.
            let err = sqe_catalog::txn::publish(&txn).await.expect_err("COMMIT");
            assert_eq!(err.error_code(), sqe_core::SqeErrorCode::TransactionConflict, "{err}");
            assert_eq!(rows_of(rig.load(&ident).await).await.len(), 3);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_transaction_on_an_empty_table_creates_its_branch_on_first_write() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            run_create(&h, &rig, "CREATE TABLE default.tx_empty (id BIGINT NOT NULL, v VARCHAR)")
                .await;
            let ident = rig.ident("tx_empty");
            let txn = new_txn();

            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_empty VALUES (1, 'a')")
                .await
                .expect("first INSERT");
            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_empty VALUES (2, 'b')")
                .await
                .expect("second INSERT");
            assert!(rig.load(&ident).await.metadata().current_snapshot_id().is_none());
            assert_eq!(rows_in_txn(&rig, &txn, &ident).await, vec![(1, s("a")), (2, s("b"))]);

            sqe_catalog::txn::publish(&txn).await.expect("COMMIT");
            assert_eq!(
                rows_of(rig.load(&ident).await).await,
                vec![(1, s("a")), (2, s("b"))]
            );
        }

        // --- Multi-table transactions (#823) -----------------------------

        #[tokio::test(flavor = "multi_thread")]
        async fn two_tables_publish_together_at_commit() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let a = seeded_id_v(&rig, "tx_multi_a").await;
            let b = seeded_id_v(&rig, "tx_multi_b").await;
            let txn = new_txn();

            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_multi_a VALUES (4, 'd')")
                .await
                .expect("INSERT into a");
            let deleted = sqe_catalog::txn::scope(
                Some(Arc::clone(&txn)),
                run_delete(&h, &rig, "DELETE FROM default.tx_multi_b WHERE id = 2"),
            )
            .await
            .expect("DELETE from b");
            assert_eq!(deleted, 1);
            assert_eq!(txn.tables().len(), 2);
            assert_eq!(
                rows_in_txn(&rig, &txn, &b).await,
                vec![(1, s("a")), (3, s("c"))],
                "reads its own delete"
            );
            let seed = vec![(1, s("a")), (2, s("b")), (3, s("c"))];
            assert_eq!(rows_of(rig.load(&a).await).await, seed, "a: main untouched");
            assert_eq!(rows_of(rig.load(&b).await).await, seed, "b: main untouched");

            sqe_catalog::txn::publish(&txn).await.expect("COMMIT");
            let (ta, tb) = (rig.load(&a).await, rig.load(&b).await);
            assert!(txn_refs(&ta).is_empty() && txn_refs(&tb).is_empty());
            assert_eq!(
                rows_of(ta).await,
                vec![(1, s("a")), (2, s("b")), (3, s("c")), (4, s("d"))]
            );
            assert_eq!(rows_of(tb).await, vec![(1, s("a")), (3, s("c"))]);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_conflict_on_one_table_rolls_back_both() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let a = seeded_id_v(&rig, "tx_multi_conflict_a").await;
            let b = seeded_id_v(&rig, "tx_multi_conflict_b").await;
            let a_main = rig.load(&a).await.metadata().current_snapshot_id();
            let txn = new_txn();

            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_multi_conflict_a VALUES (4, 'd')")
                .await
                .expect("INSERT into a");
            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_multi_conflict_b VALUES (4, 'd')")
                .await
                .expect("INSERT into b");
            // Another session commits to b only.
            append_rows(&rig.catalog, &b, vec![id_v_batch(&[(99, "late")])]).await;

            let err = sqe_catalog::txn::publish(&txn)
                .await
                .expect_err("b's main moved under the transaction");
            assert_eq!(err.error_code(), sqe_core::SqeErrorCode::TransactionConflict, "{err}");
            let (ta, tb) = (rig.load(&a).await, rig.load(&b).await);
            assert!(txn_refs(&ta).is_empty(), "a conflict drops a's branch too");
            assert!(txn_refs(&tb).is_empty());
            assert_eq!(ta.metadata().current_snapshot_id(), a_main, "a never moved");
            assert_eq!(
                rows_of(tb).await,
                vec![(1, s("a")), (2, s("b")), (3, s("c")), (99, s("late"))]
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn rollback_drops_every_branch() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let a = seeded_id_v(&rig, "tx_multi_rb_a").await;
            let b = seeded_id_v(&rig, "tx_multi_rb_b").await;
            let txn = new_txn();

            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_multi_rb_a VALUES (4, 'd')")
                .await
                .expect("INSERT into a");
            insert_in(&h, &rig, &txn, "INSERT INTO default.tx_multi_rb_b VALUES (4, 'd')")
                .await
                .expect("INSERT into b");
            assert_eq!(txn_refs(&rig.load(&a).await).len(), 1);
            assert_eq!(txn_refs(&rig.load(&b).await).len(), 1);

            sqe_catalog::txn::discard(&txn).await;
            assert!(txn_refs(&rig.load(&a).await).is_empty());
            assert!(txn_refs(&rig.load(&b).await).is_empty());
        }

        // --- Session WRITE_BRANCH (#829) -----------------------------------
        //
        // The coordinator runs a data write outside a transaction inside
        // `sqe_catalog::txn::write_scope` when the session set a branch.
        // `main` and the branch diverge first, so a write that read or
        // committed `main` shows up in the rows.

        /// `ident` with branch `dev` at the seed rows, then `(99, "late")`
        /// appended to `main` only.
        async fn diverged_dev(rig: &SqliteRig, name: &str, mor: bool) -> TableIdent {
            let props = if mor {
                std::collections::HashMap::from([(
                    sqe_core::table_properties::WRITE_DELETE_MODE.to_string(),
                    "merge-on-read".to_string(),
                )])
            } else {
                std::collections::HashMap::new()
            };
            let ident = seeded_id_v_with(rig, name, props).await;
            let table = rig.load(&ident).await;
            let head = table.metadata().current_snapshot_id().expect("seeded");
            let tx = Transaction::new(&table);
            let tx = tx
                .create_branch("dev".to_string())
                .with_snapshot_id(head)
                .apply(tx)
                .expect("create branch");
            tx.commit(rig.catalog.as_ref()).await.expect("commit branch");
            append_rows(&rig.catalog, &ident, vec![id_v_batch(&[(99, "late")])]).await;
            ident
        }

        async fn on_dev<F: std::future::Future>(f: F) -> F::Output {
            sqe_catalog::txn::write_scope(None, s("dev"), None, f).await
        }

        async fn dev_rows(rig: &SqliteRig, ident: &TableIdent) -> Vec<(i64, Option<String>)> {
            rows_of(rig.load(ident).await.pinned_to_ref("dev").expect("dev")).await
        }

        async fn write_branch_dml_reads_and_writes_the_branch(name: &str, mor: bool) {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let ident = diverged_dev(&rig, name, mor).await;
            let main_before = rig.load(&ident).await.metadata().current_snapshot_id();
            let tbl = format!("default.{name}");

            let n = on_dev(run_insert(&h, &rig, &format!("INSERT INTO {tbl} VALUES (4, 'd')")))
                .await
                .expect("INSERT");
            assert_eq!(n, 1);
            let n = on_dev(run_delete(&h, &rig, &format!("DELETE FROM {tbl} WHERE id = 99")))
                .await
                .expect("DELETE of a main-only row");
            assert_eq!(n, 0, "the DELETE reads dev, where id 99 never existed");
            let n = on_dev(run_delete(&h, &rig, &format!("DELETE FROM {tbl} WHERE id = 2")))
                .await
                .expect("DELETE");
            assert_eq!(n, 1);
            let n = on_dev(run_update(&h, &rig, &format!("UPDATE {tbl} SET v = 'z' WHERE id = 1")))
                .await
                .expect("UPDATE");
            assert_eq!(n, 1);

            assert_eq!(
                dev_rows(&rig, &ident).await,
                vec![(1, s("z")), (3, s("c")), (4, s("d"))],
                "dev keeps its own rows and none of main's"
            );
            let main = rig.load(&ident).await;
            assert_eq!(main.metadata().current_snapshot_id(), main_before, "main never moved");
            assert_eq!(
                rows_of(main).await,
                vec![(1, s("a")), (2, s("b")), (3, s("c")), (99, s("late"))]
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn write_branch_cow_dml_stays_on_the_branch() {
            write_branch_dml_reads_and_writes_the_branch("wb_cow", false).await;
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn write_branch_mor_dml_stays_on_the_branch() {
            write_branch_dml_reads_and_writes_the_branch("wb_mor", true).await;
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn write_branch_merge_stays_on_the_branch() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let ident = diverged_dev(&rig, "wb_merge", false).await;
            let main_before = rig.load(&ident).await.metadata().current_snapshot_id();

            on_dev(run_merge(
                &h,
                &rig,
                "MERGE INTO default.wb_merge AS t USING src AS s ON t.id = s.id \
                 WHEN MATCHED THEN UPDATE SET v = s.v \
                 WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
                vec![id_v_batch(&[(2, "B"), (99, "new")])],
                None,
            ))
            .await
            .expect("MERGE");

            assert_eq!(
                dev_rows(&rig, &ident).await,
                vec![(1, s("a")), (2, s("B")), (3, s("c")), (99, s("new"))],
                "id 99 is not on dev, so the MERGE inserts it"
            );
            assert_eq!(rig.load(&ident).await.metadata().current_snapshot_id(), main_before);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn write_branch_that_does_not_exist_is_refused() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let ident = seeded_id_v(&rig, "wb_missing").await;
            let main_before = rig.load(&ident).await.metadata().current_snapshot_id();

            let err = on_dev(run_insert(&h, &rig, "INSERT INTO default.wb_missing VALUES (4, 'd')"))
                .await
                .expect_err("no branch dev");
            assert_eq!(err.error_code(), sqe_core::SqeErrorCode::InvalidArguments, "{err}");
            assert!(err.to_string().contains("CREATE BRANCH dev"), "{err}");
            let table = rig.load(&ident).await;
            assert!(table.metadata().snapshot_for_ref("dev").is_none(), "no branch was created");
            assert_eq!(table.metadata().current_snapshot_id(), main_before);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn insert_then_select_round_trip() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            run_create(
                &h,
                &rig,
                "CREATE TABLE default.rt (id BIGINT NOT NULL, v VARCHAR)",
            )
            .await;

            let n = run_insert(
                &h,
                &rig,
                "INSERT INTO default.rt SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) AS s(id, v)",
            )
            .await
            .expect("INSERT");
            assert_eq!(n, 3, "rows_affected reports the written rows");

            // SELECT through DataFusion over the committed table.
            let table = rig.load(&rig.ident("rt")).await;
            assert_eq!(snapshot_count(&table), 1);
            let provider = sqe_catalog::table_provider::SqeTableProvider::try_new(
                table,
                sqe_catalog::schema_tags::SchemaTagState::NotInherited,
                sqe_catalog::catalog_tags::CatalogTagState::NotInherited,
            )
            .await
            .expect("table provider");
            let ctx = DFSessionContext::new();
            ctx.register_table("rt", Arc::new(provider))
                .expect("register");
            let batches = ctx
                .sql("SELECT id, v FROM rt ORDER BY id")
                .await
                .expect("plan")
                .collect()
                .await
                .expect("execute");
            assert_eq!(
                id_v_pairs(&batches),
                vec![(1, s("a")), (2, s("b")), (3, s("c"))]
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn insert_overwrite_replaces_only_touched_partitions() {
            let rig = SqliteRig::new().await;
            let schema = ArrowSchema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("part", DataType::Utf8, false),
            ]);
            rig.local_fs_table("ow", &schema, Some(identity_spec(&schema, &["part"])))
                .await;
            let h = handler(&rig);

            let n = run_insert(
                &h,
                &rig,
                "INSERT INTO default.ow SELECT * FROM (VALUES (1, 'a'), (2, 'a'), (3, 'b')) AS s(id, part)",
            )
            .await
            .expect("INSERT");
            assert_eq!(n, 3);

            // Dynamic overwrite: only partition `a` is touched; `b` survives.
            let n = run_insert(
                &h,
                &rig,
                "INSERT OVERWRITE default.ow SELECT * FROM (VALUES (10, 'a')) AS s(id, part)",
            )
            .await
            .expect("INSERT OVERWRITE");
            assert_eq!(n, 1);

            let ident = rig.ident("ow");
            assert_eq!(rig.scan_i64(&ident, "id").await, vec![3, 10]);
            let files = rig.live_files(&ident).await;
            assert_eq!(files.len(), 2, "one file per live partition: {files:?}");
            let rows: u64 = files.iter().map(|f| f.record_count()).sum();
            assert_eq!(rows, 2);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn cow_delete_retries_after_concurrent_append() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v(&rig, "cow").await;
            let metrics = Arc::new(sqe_metrics::MetricsRegistry::new().expect("metrics"));
            let (hook, fired) = late_append_hook(&rig, &ident);
            let h = handler(&rig)
                .with_metrics(metrics.clone())
                .with_test_commit_race_hook(hook);

            let n = run_delete(&h, &rig, "DELETE FROM default.cow WHERE id = 2")
                .await
                .expect("CoW DELETE survives the lost race");

            assert!(fired.load(AtomicOrdering::SeqCst), "the race was exercised");
            assert_eq!(n, 1, "rows_affected counts the deleted row once");
            assert_eq!(
                rig.scan_i64(&ident, "id").await,
                vec![1, 3, 99],
                "deleted row gone, concurrently appended row kept"
            );
            // Snapshot order proves the append landed first and the DELETE
            // committed on top of it: seed, late append, then the rewrite.
            let table = rig.load(&ident).await;
            assert_eq!(snapshot_count(&table), 3, "seed + late append + rewrite");
            // The rewrite carries `RefSnapshotIdMatch`, so its first commit
            // against the pre-append snapshot is a retryable conflict. The
            // vendored `Transaction::commit` absorbs retryable conflicts with
            // its own reload-and-reapply loop before `commit_rewrite_with_retry`
            // sees them, so the handler-level counter only counts conflicts
            // that escape that loop: zero here, never more than one.
            assert!(
                metrics
                    .write_commit_retries_total
                    .with_label_values(&["delete-cow"])
                    .get()
                    <= 1
            );
        }

        /// A CoW rewrite changes data, so it must not be a `replace`
        /// snapshot: incremental readers skip those as compaction.
        #[tokio::test(flavor = "multi_thread")]
        async fn cow_delete_and_update_commit_overwrite_snapshots() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v(&rig, "cow_op").await;
            let h = handler(&rig);
            let op = |table: &IcebergTable| {
                let snapshot = table.metadata().current_snapshot().expect("snapshot");
                snapshot.summary().operation.clone()
            };
            let overwrite = iceberg::spec::Operation::Overwrite;

            let sql = "DELETE FROM default.cow_op WHERE id = 2";
            run_delete(&h, &rig, sql).await.expect(sql);
            assert_eq!(op(&rig.load(&ident).await), overwrite);

            let sql = "UPDATE default.cow_op SET v = 'x' WHERE id = 3";
            run_update(&h, &rig, sql).await.expect(sql);
            assert_eq!(op(&rig.load(&ident).await), overwrite);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn mor_delete_retries_after_concurrent_append() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v_with(
                &rig,
                "mor",
                std::collections::HashMap::from([(
                    sqe_core::table_properties::WRITE_DELETE_MODE.to_string(),
                    "merge-on-read".to_string(),
                )]),
            )
            .await;
            let (hook, fired) = late_append_hook(&rig, &ident);
            let h = handler(&rig).with_test_commit_race_hook(hook);

            let n = run_delete(&h, &rig, "DELETE FROM default.mor WHERE id = 2")
                .await
                .expect("MoR DELETE survives the lost race");

            assert!(fired.load(AtomicOrdering::SeqCst), "the race was exercised");
            assert_eq!(n, 1);
            // Logical view applies the position delete; the physical data
            // file is untouched (MoR) and the late append is a second file.
            assert_eq!(rig.scan_i64(&ident, "id").await, vec![1, 3, 99]);
            let data_files = rig.live_files(&ident).await;
            assert_eq!(
                data_files.len(),
                2,
                "seed file kept + late file: {data_files:?}"
            );
            let table = rig.load(&ident).await;
            let deletes = sqe_compaction::collect_live_delete_files(&table)
                .await
                .expect("live delete files");
            assert_eq!(deletes.len(), 1, "one position-delete file committed");
        }

        /// A compaction that rewrites the scanned data file between the scan
        /// and the commit leaves the position deletes pointing at a file that
        /// is no longer live. The DELETE must fail instead of reporting rows
        /// it never removed.
        #[tokio::test(flavor = "multi_thread")]
        async fn mor_delete_fails_when_concurrent_compaction_replaces_file() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v_with(
                &rig,
                "mor_compact",
                std::collections::HashMap::from([(
                    sqe_core::table_properties::WRITE_DELETE_MODE.to_string(),
                    "merge-on-read".to_string(),
                )]),
            )
            .await;
            let fired = Arc::new(AtomicBool::new(false));
            let catalog = rig.catalog.clone();
            let hook_ident = ident.clone();
            let fired_for_hook = fired.clone();
            let hook: CommitRaceHook = Arc::new(move || {
                let fired = fired_for_hook.clone();
                let catalog = catalog.clone();
                let ident = hook_ident.clone();
                Box::pin(async move {
                    if fired.swap(true, AtomicOrdering::SeqCst) {
                        return;
                    }
                    let table = catalog.load_table(&ident).await.expect("reload");
                    let old = crate::writer::collect_live_data_files(&table)
                        .await
                        .expect("live files");
                    let new = crate::writer::write_data_files(
                        &table,
                        vec![id_v_batch(&[(1, "a"), (2, "b"), (3, "c")])],
                        "compact",
                        crate::writer::parse_parquet_compression("zstd"),
                        crate::writer::new_upload_tracker(),
                    )
                    .await
                    .expect("write compacted file");
                    let tx = Transaction::new(&table);
                    let tx = tx
                        .rewrite_files()
                        .add_data_files(new)
                        .delete_files(old)
                        .apply(tx)
                        .expect("apply rewrite");
                    tx.commit(catalog.as_ref())
                        .await
                        .expect("commit compaction");
                })
            });
            let h = handler(&rig).with_test_commit_race_hook(hook);

            let res = run_delete(&h, &rig, "DELETE FROM default.mor_compact WHERE id = 2").await;

            assert!(fired.load(AtomicOrdering::SeqCst), "the race was exercised");
            let err = res.expect_err("DELETE must not report success");
            assert!(
                err.to_string().contains("replaced by a concurrent commit"),
                "fails on the live-file check, not an exhausted retry: {err}"
            );
            assert_eq!(rig.scan_i64(&ident, "id").await, vec![1, 2, 3]);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn merge_matched_update_and_not_matched_insert() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v(&rig, "m1").await;
            let h = handler(&rig);
            let n = run_merge(
                &h,
                &rig,
                "MERGE INTO default.m1 AS t USING src AS s ON t.id = s.id \
                 WHEN MATCHED THEN UPDATE SET v = s.v \
                 WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
                vec![id_v_batch(&[(2, "B"), (4, "d")])],
                None,
            )
            .await
            .expect("MERGE");
            // The rows the clauses changed, not the 4 the rewrite wrote.
            assert_eq!(n, 2, "one update plus one insert");
            assert_eq!(
                rig.scan_id_v(&ident).await,
                vec![(1, s("a")), (2, s("B")), (3, s("c")), (4, s("d"))]
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn merge_matched_delete() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v(&rig, "m2").await;
            let h = handler(&rig);
            let n = run_merge(
                &h,
                &rig,
                "MERGE INTO default.m2 AS t USING src AS s ON t.id = s.id \
                 WHEN MATCHED THEN DELETE",
                vec![id_v_batch(&[(1, "x")])],
                None,
            )
            .await
            .expect("MERGE");
            assert_eq!(n, 1, "the one deleted row, not the two survivors");
            assert_eq!(rig.scan_id_v(&ident).await, vec![(2, s("b")), (3, s("c"))]);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn merge_not_matched_by_source_delete() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v(&rig, "m3").await;
            let h = handler(&rig);
            let n = run_merge(
                &h,
                &rig,
                "MERGE INTO default.m3 AS t USING src AS s ON t.id = s.id \
                 WHEN MATCHED THEN UPDATE SET v = s.v \
                 WHEN NOT MATCHED BY SOURCE THEN DELETE",
                vec![id_v_batch(&[(1, "A")])],
                None,
            )
            .await
            .expect("MERGE");
            assert_eq!(n, 3, "one update plus two BY SOURCE deletes");
            assert_eq!(rig.scan_id_v(&ident).await, vec![(1, s("A"))]);
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn merge_not_matched_by_source_update() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v(&rig, "m4").await;
            let h = handler(&rig);
            let n = run_merge(
                &h,
                &rig,
                "MERGE INTO default.m4 AS t USING src AS s ON t.id = s.id \
                 WHEN NOT MATCHED BY SOURCE THEN UPDATE SET v = 'gone'",
                vec![id_v_batch(&[(1, "a")])],
                None,
            )
            .await
            .expect("MERGE");
            assert_eq!(n, 2, "id 1 matched, but no clause claims it");
            assert_eq!(
                rig.scan_id_v(&ident).await,
                vec![(1, s("a")), (2, s("gone")), (3, s("gone"))]
            );
        }

        /// Each claimed row counts once, whichever clause claims it; an
        /// unclaimed matched row does not count.
        #[tokio::test(flavor = "multi_thread")]
        async fn merge_mixed_clauses_count_claimed_rows() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v(&rig, "m6").await;
            let h = handler(&rig);
            let n = run_merge(
                &h,
                &rig,
                "MERGE INTO default.m6 AS t USING src AS s ON t.id = s.id \
                 WHEN MATCHED AND s.v = 'del' THEN DELETE \
                 WHEN MATCHED AND s.v <> 'keep' THEN UPDATE SET v = s.v \
                 WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
                vec![id_v_batch(&[(1, "del"), (2, "B"), (3, "keep"), (4, "d")])],
                None,
            )
            .await
            .expect("MERGE");
            assert_eq!(n, 3, "delete 1, update 2, insert 4; 3 is unclaimed");
            assert_eq!(
                rig.scan_id_v(&ident).await,
                vec![(2, s("B")), (3, s("c")), (4, s("d"))]
            );
        }

        /// 501: an empty source is not a shortcut when a BY SOURCE clause
        /// exists; every target row is unmatched-by-source.
        #[tokio::test(flavor = "multi_thread")]
        async fn merge_empty_source_still_runs_not_matched_by_source() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v(&rig, "m5").await;
            let h = handler(&rig);
            let n = run_merge(
                &h,
                &rig,
                "MERGE INTO default.m5 AS t USING src AS s ON t.id = s.id \
                 WHEN MATCHED THEN DELETE \
                 WHEN NOT MATCHED BY SOURCE THEN DELETE",
                vec![],
                Some(id_v_schema()),
            )
            .await
            .expect("MERGE");
            assert_eq!(n, 3, "all target rows were unmatched by source");
            assert!(rig.scan_id_v(&ident).await.is_empty());
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn merge_empty_source_without_by_source_clause_is_a_noop() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v(&rig, "m6").await;
            let before = snapshot_count(&rig.load(&ident).await);
            let h = handler(&rig);
            let n = run_merge(
                &h,
                &rig,
                "MERGE INTO default.m6 AS t USING src AS s ON t.id = s.id \
                 WHEN MATCHED THEN UPDATE SET v = s.v \
                 WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, s.v)",
                vec![],
                Some(id_v_schema()),
            )
            .await
            .expect("MERGE");
            assert_eq!(n, 0);
            assert_eq!(
                rig.scan_id_v(&ident).await,
                vec![(1, s("a")), (2, s("b")), (3, s("c"))]
            );
            assert_eq!(snapshot_count(&rig.load(&ident).await), before, "no commit");
        }

        /// 500: same schema and partitioning -> the contents are swapped in
        /// with one rewrite commit; the table keeps its UUID and history.
        #[tokio::test(flavor = "multi_thread")]
        async fn create_or_replace_in_place_keeps_table_identity() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            run_ctas(
                &h,
                &rig,
                "CREATE TABLE default.cr AS SELECT * FROM (VALUES (1, 'a')) AS s(id, v)",
            )
            .await;
            let ident = rig.ident("cr");
            let before = rig.load(&ident).await;
            let uuid_before = before.metadata().uuid();
            assert_eq!(rig.scan_id_v(&ident).await, vec![(1, s("a"))]);

            let out = run_ctas(
                &h,
                &rig,
                "CREATE OR REPLACE TABLE default.cr AS SELECT * FROM (VALUES (7, 'z'), (8, 'y')) AS s(id, v)",
            )
            .await;
            assert_eq!(rows_affected(&out), 2);

            let after = rig.load(&ident).await;
            assert_eq!(after.metadata().uuid(), uuid_before, "same table");
            assert!(
                snapshot_count(&after) > snapshot_count(&before),
                "history kept and extended"
            );
            assert_eq!(rig.scan_id_v(&ident).await, vec![(7, s("z")), (8, s("y"))]);
        }

        /// #897: `CREATE TABLE IF NOT EXISTS ... AS SELECT` on an existing
        /// table (dbt-trino `on_table_exists = 'skip'`) is a no-op reporting
        /// 0 rows, like Trino; it used to fail with "table already exists".
        /// On a missing table it creates and fills it as a plain CTAS.
        #[tokio::test(flavor = "multi_thread")]
        async fn ctas_if_not_exists_skips_an_existing_table() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            let out = run_ctas(
                &h,
                &rig,
                "CREATE TABLE IF NOT EXISTS default.cine AS SELECT * FROM (VALUES (1, 'a')) AS s(id, v)",
            )
            .await;
            assert_eq!(rows_affected(&out), 1);
            let ident = rig.ident("cine");
            let before = rig.load(&ident).await;

            let stmt = parse_one(
                "CREATE TABLE IF NOT EXISTS default.cine AS SELECT * FROM (VALUES (2, 'b')) AS s(id, v)",
            );
            let (sql, ctx, mut plan) = (ctas_select_sql(&stmt), DFSessionContext::new(), None);
            let out = h
                .handle_ctas_streaming(&rig.session(), &stmt, &ctx, &sql, &mut plan, &mut None)
                .await
                .expect("CTAS");
            assert_eq!(rows_affected(&out), 0);
            // Lineage names the untouched target as skipped, with no plan.
            let Some(sqe_lineage::PlanOrHint::Hint(sqe_lineage::LineageHint::SkippedWrite {
                schema,
                table,
                ..
            })) = plan
            else {
                panic!("skipped-write lineage hint");
            };
            assert_eq!((schema.as_str(), table.as_str()), ("default", "cine"));
            let after = rig.load(&ident).await;
            assert_eq!(
                after.metadata().uuid(),
                before.metadata().uuid(),
                "same table"
            );
            assert_eq!(snapshot_count(&after), snapshot_count(&before), "no commit");
            assert_eq!(rig.scan_id_v(&ident).await, vec![(1, s("a"))]);
        }

        /// A caller with a row filter on the target cannot replace its whole
        /// contents (INSERT OVERWRITE / CREATE OR REPLACE ... AS SELECT):
        /// that would remove rows the filter hides from them.
        #[tokio::test(flavor = "multi_thread")]
        async fn overwrite_and_replace_refused_under_target_row_filter() {
            use datafusion::logical_expr::{col, lit};
            let rig = SqliteRig::new().await;
            run_ctas(
                &handler(&rig),
                &rig,
                "CREATE TABLE default.rf AS SELECT * FROM (VALUES (1, 'a'), (100, 'b')) AS s(id, v)",
            )
            .await;

            let store = sqe_policy::policy_store::InMemoryPolicyStore::new();
            let mut pol = sqe_policy::ResolvedPolicy::default();
            pol.row_filters.push(col("id").lt(lit(50_i64)));
            store.add_table_policy("default", "rf", pol).await;
            let h = handler(&rig).with_policy_enforcer(Arc::new(
                sqe_policy::plan_rewriter::PolicyPlanRewriter::new(Arc::new(store)),
            ));

            let err = run_insert(
                &h,
                &rig,
                "INSERT OVERWRITE default.rf SELECT * FROM (VALUES (2, 'c')) AS s(id, v)",
            )
            .await
            .expect_err("INSERT OVERWRITE under a row filter must be refused");
            assert!(err.to_string().contains("row-level security"), "{err}");

            let stmt = parse_one(
                "CREATE OR REPLACE TABLE default.rf AS SELECT * FROM (VALUES (2, 'c')) AS s(id, v)",
            );
            let err = h
                .handle_ctas_streaming(
                    &rig.session(),
                    &stmt,
                    &DFSessionContext::new(),
                    &ctas_select_sql(&stmt),
                    &mut None,
                    &mut None,
                )
                .await
                .expect_err("CREATE OR REPLACE under a row filter must be refused");
            assert!(err.to_string().contains("row-level security"), "{err}");

            assert_eq!(
                rig.scan_id_v(&rig.ident("rf")).await,
                vec![(1, s("a")), (100, s("b"))],
                "hidden row survives"
            );
        }

        /// Masks and restrictions hide values, not rows: a caller with only a
        /// column mask (no row filter) on the target may still replace its
        /// whole contents, as dbt's `table` materialization does.
        #[tokio::test(flavor = "multi_thread")]
        async fn overwrite_and_replace_allowed_under_mask_only() {
            let rig = SqliteRig::new().await;
            run_ctas(
                &handler(&rig),
                &rig,
                "CREATE TABLE default.mk AS SELECT * FROM (VALUES (1, 'a'), (100, 'b')) AS s(id, v)",
            )
            .await;

            let store = sqe_policy::policy_store::InMemoryPolicyStore::new();
            let mut pol = sqe_policy::ResolvedPolicy::default();
            pol.column_masks.insert(
                "v".to_string(),
                sqe_policy::MaskType::Redact("***".to_string()),
            );
            store.add_table_policy("default", "mk", pol).await;
            let h = handler(&rig).with_policy_enforcer(Arc::new(
                sqe_policy::plan_rewriter::PolicyPlanRewriter::new(Arc::new(store)),
            ));

            run_insert(
                &h,
                &rig,
                "INSERT OVERWRITE default.mk SELECT * FROM (VALUES (2, 'c')) AS s(id, v)",
            )
            .await
            .expect("INSERT OVERWRITE under a mask only must be allowed");
            assert_eq!(rig.scan_id_v(&rig.ident("mk")).await, vec![(2, s("c"))]);

            run_ctas(
                &h,
                &rig,
                "CREATE OR REPLACE TABLE default.mk AS SELECT * FROM (VALUES (3, 'd')) AS s(id, v)",
            )
            .await;
            assert_eq!(rig.scan_id_v(&rig.ident("mk")).await, vec![(3, s("d"))]);
        }

        /// 502: files written under an older partition spec are still
        /// candidates for a DELETE whose predicate names the NEW partition
        /// column. Spec 0 partitions by `country`; after evolving to `region`,
        /// `DELETE ... WHERE region = 'EU'` must reach the EU rows inside the
        /// `country`-partitioned legacy files too.
        #[tokio::test(flavor = "multi_thread")]
        async fn partition_evolution_then_delete_reaches_legacy_spec_files() {
            let rig = SqliteRig::new().await;
            let schema = ArrowSchema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("country", DataType::Utf8, false),
                Field::new("region", DataType::Utf8, false),
            ]);
            rig.local_fs_table("evo", &schema, Some(identity_spec(&schema, &["country"])))
                .await;
            let ident = rig.ident("evo");
            let h = handler(&rig);

            let n = run_insert(
                &h,
                &rig,
                "INSERT INTO default.evo SELECT * FROM (VALUES \
                 (1, 'US', 'EU'), (2, 'DE', 'EU'), (3, 'US', 'NA')) AS s(id, country, region)",
            )
            .await
            .expect("INSERT under spec 0");
            assert_eq!(n, 3);
            let legacy_files = rig.live_files(&ident).await;
            assert_eq!(legacy_files.len(), 2, "US and DE partitions");

            rig.evolve_partition_spec(&ident, identity_spec(&schema, &["region"]))
                .await;
            let evolved = rig.load(&ident).await;
            assert_eq!(evolved.metadata().default_partition_spec().spec_id(), 1);

            let n = run_insert(
                &h,
                &rig,
                "INSERT INTO default.evo SELECT * FROM (VALUES (4, 'FR', 'EU')) AS s(id, country, region)",
            )
            .await
            .expect("INSERT under spec 1");
            assert_eq!(n, 1);
            let spec_ids: std::collections::BTreeSet<i32> = rig
                .live_files(&ident)
                .await
                .iter()
                .map(|f| f.partition_spec_id())
                .collect();
            assert_eq!(
                spec_ids,
                [0, 1].into_iter().collect(),
                "both spec generations live"
            );

            let n = run_delete(&h, &rig, "DELETE FROM default.evo WHERE region = 'EU'")
                .await
                .expect("DELETE across spec generations");
            assert_eq!(n, 3, "EU rows in legacy files (1, 2) and the new file (4)");
            assert_eq!(rig.scan_i64(&ident, "id").await, vec![3]);
        }

        /// 505: a mis-shaped INSERT fails at planning time, before any file is
        /// written or committed.
        #[tokio::test(flavor = "multi_thread")]
        async fn insert_with_wider_arity_is_a_planning_error() {
            let rig = SqliteRig::new().await;
            rig.local_fs_table("ar", &id_v_schema(), None).await;
            let ident = rig.ident("ar");
            let h = handler(&rig);

            let err = run_insert(
                &h,
                &rig,
                "INSERT INTO default.ar SELECT * FROM (VALUES (1, 'a', 2)) AS s(id, v, w)",
            )
            .await
            .expect_err("three source columns into a two-column table");
            let msg = err.to_string();
            assert!(
                msg.contains("INSERT has 3 columns but target has 2"),
                "planning-time arity error, got: {msg}"
            );

            let table = rig.load(&ident).await;
            assert_eq!(snapshot_count(&table), 0, "nothing was committed");
            assert!(rig.live_files(&ident).await.is_empty());
            let data_dir = format!(
                "{}/data",
                table.metadata().location().trim_start_matches("file://")
            );
            let stray = std::fs::read_dir(&data_dir)
                .map(|d| d.filter_map(Result::ok).count())
                .unwrap_or(0);
            assert_eq!(stray, 0, "no parquet part was written");
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn update_reports_rows_affected() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v(&rig, "up").await;
            let h = handler(&rig);
            let n = run_update(&h, &rig, "UPDATE default.up SET v = 'z' WHERE id >= 2")
                .await
                .expect("UPDATE");
            assert_eq!(n, 2);
            assert_eq!(
                rig.scan_id_v(&ident).await,
                vec![(1, s("a")), (2, s("z")), (3, s("z"))]
            );
        }

        /// 514: a truncate reports the manifest row count, not "unknown".
        #[tokio::test(flavor = "multi_thread")]
        async fn delete_without_where_truncates_and_reports_rows_affected() {
            let rig = SqliteRig::new().await;
            let ident = seeded_id_v(&rig, "tr").await;
            let h = handler(&rig);
            let n = run_delete(&h, &rig, "DELETE FROM default.tr")
                .await
                .expect("truncate");
            assert_eq!(n, 3);
            assert!(rig.scan_id_v(&ident).await.is_empty());
            assert!(rig.live_files(&ident).await.is_empty());
        }

        /// A table whose every non-key column carries a DEFAULT (#828).
        const DEFAULTS_DDL: &str = "CREATE TABLE default.{name} (id BIGINT NOT NULL, \
             status VARCHAR DEFAULT 'pending', n INT DEFAULT 7, \
             ratio DOUBLE DEFAULT 1.5, flag BOOLEAN DEFAULT true, note VARCHAR)";

        /// Every row of `ident` rendered as text, sorted by `id`.
        async fn rendered_rows(rig: &SqliteRig, ident: &TableIdent) -> Vec<Vec<String>> {
            use arrow::util::display::{ArrayFormatter, FormatOptions};
            let opts = FormatOptions::default().with_null("NULL");
            let mut rows = Vec::new();
            for batch in rig.scan_all(ident).await {
                let fmts: Vec<_> = batch
                    .columns()
                    .iter()
                    .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).expect("formatter"))
                    .collect();
                for r in 0..batch.num_rows() {
                    rows.push(fmts.iter().map(|f| f.value(r).to_string()).collect());
                }
            }
            rows.sort_by_key(|r: &Vec<String>| r[0].parse::<i64>().expect("id"));
            rows
        }

        fn row(cells: &[&str]) -> Vec<String> {
            cells.iter().map(|c| c.to_string()).collect()
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn insert_writes_the_default_of_an_omitted_column() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            run_create(&h, &rig, &DEFAULTS_DDL.replace("{name}", "cd_insert")).await;
            let ident = rig.ident("cd_insert");

            run_insert(&h, &rig, "INSERT INTO default.cd_insert (id) VALUES (1)")
                .await
                .expect("INSERT omitting every defaulted column");
            run_insert(
                &h,
                &rig,
                "INSERT INTO default.cd_insert (n, id, status) VALUES (0, 2, 'done')",
            )
            .await
            .expect("INSERT naming some defaulted columns");
            // An explicit NULL is a value, not an omission.
            run_insert(&h, &rig, "INSERT INTO default.cd_insert (id, status) VALUES (3, NULL)")
                .await
                .expect("INSERT with an explicit NULL");

            assert_eq!(
                rendered_rows(&rig, &ident).await,
                vec![
                    row(&["1", "pending", "7", "1.5", "true", "NULL"]),
                    row(&["2", "done", "0", "1.5", "true", "NULL"]),
                    row(&["3", "NULL", "7", "1.5", "true", "NULL"]),
                ]
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn merge_insert_writes_the_default_of_an_omitted_column() {
            let rig = SqliteRig::new().await;
            let h = handler(&rig);
            run_create(&h, &rig, &DEFAULTS_DDL.replace("{name}", "cd_merge")).await;
            let ident = rig.ident("cd_merge");
            run_insert(&h, &rig, "INSERT INTO default.cd_merge (id, status) VALUES (1, 'old')")
                .await
                .expect("seed");

            run_merge(
                &h,
                &rig,
                "MERGE INTO default.cd_merge AS t USING src AS s ON t.id = s.id \
                 WHEN MATCHED THEN UPDATE SET note = s.v \
                 WHEN NOT MATCHED THEN INSERT (id, note) VALUES (s.id, s.v)",
                vec![id_v_batch(&[(1, "seen"), (2, "new")])],
                None,
            )
            .await
            .expect("MERGE");

            assert_eq!(
                rendered_rows(&rig, &ident).await,
                vec![
                    row(&["1", "old", "7", "1.5", "true", "seen"]),
                    row(&["2", "pending", "7", "1.5", "true", "new"]),
                ]
            );
        }
    }
}
