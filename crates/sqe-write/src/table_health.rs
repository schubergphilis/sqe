//! Pure analysis for `CALL system.table_health` (Phase 4a advisory
//! compaction, Task 3).
//!
//! `table_health` is read-only: it reports compaction debt for a table
//! without rewriting anything. It reuses the exact helpers
//! `rewrite_data_files` uses to plan a real rewrite
//! (`collect_live_data_files`, `collect_live_delete_files`,
//! `plan_delete_aware_read`, `delete_heavy_files`,
//! `pack_file_groups_partition_aware`, all in `sqe_compaction` or `crate::writer`). The
//! later advisory scheduler task reuses [`analyze_table_health`] directly to
//! emit per-table metrics without going through the `CALL` surface.
//!
//! `eligible_groups` / `est_rewrite_bytes` report the PURE bin-pack count
//! (`pack_file_groups_partition_aware` with no forced inclusions, filtered on
//! `min_input_files`) and therefore UNDER-count relative to a subsequent
//! `rewrite_data_files(delete_file_threshold => N)` call: that call also
//! force-includes and rewrites any group containing a delete-heavy file even
//! when the group is smaller than `min_input_files`. `delete_heavy_files`
//! (this struct's own field) is exactly that set; a caller that wants the
//! full picture should treat "small-file debt" (`eligible_groups`) and
//! "delete-heavy debt" (`delete_heavy_files`) as two separate signals rather
//! than assuming the former subsumes the latter.
//!
//! [`analyze_table_health`] itself is pure: it takes already-collected
//! `DataFile`/delete/task data and never touches the catalog, object store,
//! or a live `TableScan`. That is what makes it unit-testable with synthetic
//! files instead of a docker-backed integration test.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{BooleanArray, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use iceberg::scan::FileScanTask;
use iceberg::spec::DataFile;

use sqe_core::config::MaintenanceCompactionConfig;

/// Table property that opts a table into the (later) advisory scheduler.
/// `table_health` reports whether the scheduler would even consider this
/// table; the scheduler itself does not exist yet in Phase 4a.
pub const MAINTENANCE_ENABLED_PROPERTY: &str = "sqe.maintenance.enabled";

/// Compaction-debt snapshot for one table.
///
/// Read-only: computed entirely from already-collected file/delete/task
/// data. Never loads, scans, or mutates anything itself.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TableHealth {
    /// Number of live data files in the current snapshot.
    pub live_data_files: u64,
    /// Number of live data files below `target_file_size_bytes`.
    pub small_files: u64,
    /// Mean data file size in bytes (0 when there are no data files).
    pub avg_file_bytes: u64,
    /// Median data file size in bytes (0 when there are no data files).
    pub p50_file_bytes: u64,
    /// Number of live delete files (position + equality).
    pub delete_files: u64,
    /// Number of data files with at least `delete_file_threshold` distinct
    /// delete files applying to them, or a deleted-row share of at least
    /// `delete_ratio_threshold` (the V3 signal: one deletion vector per data
    /// file never reaches a count threshold above 1).
    pub delete_heavy_files: u64,
    /// Number of pure bin-pack groups meeting `min_input_files`
    /// (`group.len() >= min_input_files`, no forced inclusions). This is the
    /// small-file debt signal only: it does NOT include groups a
    /// `rewrite_data_files(delete_file_threshold => N)` call would also
    /// rewrite purely because they contain a delete-heavy file (see
    /// `delete_heavy_files`, a separate signal).
    pub eligible_groups: u64,
    /// Total bytes of the data files in `eligible_groups`. Same caveat as
    /// `eligible_groups`: excludes delete-heavy-only groups.
    pub est_rewrite_bytes: u64,
    /// Timestamp (epoch ms) of the most recent snapshot stamped by a
    /// compaction job, or `None` if none has run. Echoes `analyze_table_health`'s
    /// `last_compaction_ms` parameter, which the caller computes from the
    /// already-loaded `IcebergTable`'s snapshot log via
    /// `crate::procedures::last_compaction_snapshot_ms` (the newest
    /// snapshot whose summary carries any `sqe.maintenance.*` property).
    pub last_compaction_snapshot_ms: Option<i64>,
    /// Whether `sqe.maintenance.enabled == "true"` is set on the table, i.e.
    /// whether the (later) advisory scheduler would consider this table.
    pub maintenance_enabled: bool,
}

/// Analyze compaction debt for one table's already-collected data files,
/// delete files, and delete-aware read plan task map.
///
/// Pure and unit-testable: takes data the caller already collected (via
/// `crate::writer::collect_live_data_files`,
/// `collect_live_delete_files`, and `plan_delete_aware_read`) and never loads
/// or scans anything itself.
///
/// `tasks_by_path` is `DeleteAwareReadPlan::tasks_by_path` (the per-data-file
/// scan task list, each carrying its applicable delete files). It is passed
/// as a bare map rather than the `DeleteAwareReadPlan` wrapper because that
/// wrapper also carries a live `TableScan`, which only a real table can
/// produce; keeping this function's inputs to plain data lets tests build
/// them with synthetic `FileScanTask`s instead of a docker-backed table.
///
/// `last_compaction_ms` is likewise collected by the caller (via
/// `crate::procedures::last_compaction_snapshot_ms`, which walks the
/// already-loaded `IcebergTable`'s snapshot log) rather than computed here:
/// this function stays pure and never touches a live table, snapshot log,
/// or catalog.
pub fn analyze_table_health(
    data: &[DataFile],
    deletes: &[DataFile],
    tasks_by_path: &HashMap<String, Vec<FileScanTask>>,
    cfg: &MaintenanceCompactionConfig,
    props: &HashMap<String, String>,
    last_compaction_ms: Option<i64>,
) -> TableHealth {
    let target = cfg.target_file_size_bytes;

    let mut sizes: Vec<u64> = data.iter().map(DataFile::file_size_in_bytes).collect();
    let small_files = sizes.iter().filter(|&&s| s < target).count() as u64;
    let avg_file_bytes = if sizes.is_empty() {
        0
    } else {
        sizes.iter().sum::<u64>() / sizes.len() as u64
    };
    sizes.sort_unstable();
    let p50_file_bytes = sizes.get(sizes.len() / 2).copied().unwrap_or(0);

    // The same helper `rewrite_data_files_once` uses, so a threshold of 0 means
    // that trigger is off, not "every file qualifies".
    let delete_heavy: HashSet<String> = sqe_compaction::delete_triggered_files(
        tasks_by_path,
        Some(cfg.delete_file_threshold),
        Some(cfg.delete_ratio_threshold),
    );

    let no_force: HashSet<String> = HashSet::new();
    let groups = sqe_compaction::pack_file_groups_partition_aware(data, target, &no_force);
    let eligible_groups: Vec<&Vec<DataFile>> = groups
        .iter()
        .filter(|g| g.len() >= cfg.min_input_files)
        .collect();
    let est_rewrite_bytes: u64 = eligible_groups
        .iter()
        .flat_map(|g| g.iter())
        .map(DataFile::file_size_in_bytes)
        .sum();

    let maintenance_enabled = props
        .get(MAINTENANCE_ENABLED_PROPERTY)
        .map(|v| v == "true")
        .unwrap_or(false);

    TableHealth {
        live_data_files: data.len() as u64,
        small_files,
        avg_file_bytes,
        p50_file_bytes,
        delete_files: deletes.len() as u64,
        delete_heavy_files: delete_heavy.len() as u64,
        eligible_groups: eligible_groups.len() as u64,
        est_rewrite_bytes,
        last_compaction_snapshot_ms: last_compaction_ms,
        maintenance_enabled,
    }
}

/// Shape `health` into the single-row `RecordBatch` the `CALL` returns.
pub fn table_health_batch(health: &TableHealth) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("live_data_files", DataType::Int64, false),
        Field::new("small_files", DataType::Int64, false),
        Field::new("avg_file_bytes", DataType::Int64, false),
        Field::new("p50_file_bytes", DataType::Int64, false),
        Field::new("delete_files", DataType::Int64, false),
        Field::new("delete_heavy_files", DataType::Int64, false),
        Field::new("eligible_groups", DataType::Int64, false),
        Field::new("est_rewrite_bytes", DataType::Int64, false),
        Field::new("last_compaction_snapshot_ms", DataType::Int64, true),
        Field::new("maintenance_enabled", DataType::Boolean, false),
    ]));

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![health.live_data_files as i64])),
            Arc::new(Int64Array::from(vec![health.small_files as i64])),
            Arc::new(Int64Array::from(vec![health.avg_file_bytes as i64])),
            Arc::new(Int64Array::from(vec![health.p50_file_bytes as i64])),
            Arc::new(Int64Array::from(vec![health.delete_files as i64])),
            Arc::new(Int64Array::from(vec![health.delete_heavy_files as i64])),
            Arc::new(Int64Array::from(vec![health.eligible_groups as i64])),
            Arc::new(Int64Array::from(vec![health.est_rewrite_bytes as i64])),
            Arc::new(Int64Array::from(vec![health.last_compaction_snapshot_ms])),
            Arc::new(BooleanArray::from(vec![health.maintenance_enabled])),
        ],
    )
    .expect("table_health_batch: fixed single-row schema construction cannot fail")
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Array;
    use iceberg::scan::FileScanTaskDeleteFile;
    use iceberg::spec::{
        DataContentType, DataFileBuilder, DataFileFormat, Literal, NestedField, PrimitiveType,
        Schema, Struct, Type,
    };

    fn cfg(
        target_bytes: u64,
        min_input_files: usize,
        delete_file_threshold: usize,
    ) -> MaintenanceCompactionConfig {
        MaintenanceCompactionConfig {
            target_file_size_bytes: target_bytes,
            min_input_files,
            delete_file_threshold,
            delete_ratio_threshold: 0.0,
            strategy: "binpack".to_string(),
        }
    }

    fn data_file_of_size(path: &str, size: u64) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(size)
            .record_count(1)
            .partition(Struct::from_iter([Some(Literal::long(0))]))
            .partition_spec_id(0)
            .build()
            .expect("build data file")
    }

    /// Like `data_file_of_size` but lets the test vary the partition value,
    /// so partition-aware grouping can be exercised the same way the
    /// maintenance-module tests do.
    fn data_file_part(path: &str, size: u64, part: i64) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(size)
            .record_count(1)
            .partition(Struct::from_iter([Some(Literal::long(part))]))
            .partition_spec_id(0)
            .build()
            .expect("build data file")
    }

    fn delete_file(path: &str) -> DataFile {
        DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path(path.to_string())
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(1)
            .record_count(1)
            .partition(Struct::from_iter([Some(Literal::long(0))]))
            .partition_spec_id(0)
            .build()
            .expect("build delete file")
    }

    fn minimal_schema() -> std::sync::Arc<Schema> {
        std::sync::Arc::new(
            Schema::builder()
                .with_fields(vec![NestedField::required(
                    1,
                    "id",
                    Type::Primitive(PrimitiveType::Long),
                )
                .into()])
                .build()
                .expect("build schema"),
        )
    }

    /// A scan task for `data_path` whose `.deletes` list carries one
    /// position-delete descriptor per entry in `delete_paths`, mirroring what
    /// the scan planner attaches.
    fn scan_task(data_path: &str, delete_paths: &[&str]) -> FileScanTask {
        let deletes: Vec<FileScanTaskDeleteFile> = delete_paths
            .iter()
            .map(|p| {
                FileScanTaskDeleteFile::builder()
                    .with_file_path(p.to_string())
                    .with_file_size_in_bytes(1)
                    .with_file_type(DataContentType::PositionDeletes)
                    .with_file_format(DataFileFormat::Parquet)
                    .with_partition_spec_id(0)
                    .build()
                    .unwrap()
            })
            .collect();
        FileScanTask::builder()
            .with_file_size_in_bytes(1)
            .with_start(0)
            .with_length(0)
            .with_data_file_path(data_path.to_string())
            .with_data_file_format(DataFileFormat::Parquet)
            .with_schema(minimal_schema())
            .with_project_field_ids(vec![1])
            .with_deletes(deletes)
            .with_case_sensitive(true)
            .build()
            .expect("scan task")
    }

    fn tasks_by_path(tasks: Vec<FileScanTask>) -> HashMap<String, Vec<FileScanTask>> {
        let mut map: HashMap<String, Vec<FileScanTask>> = HashMap::new();
        for t in tasks {
            map.entry(t.data_file_path().to_string())
                .or_default()
                .push(t);
        }
        map
    }

    #[test]
    fn empty_table_reports_zeros() {
        let health = analyze_table_health(
            &[],
            &[],
            &HashMap::new(),
            &cfg(1024, 5, 2),
            &HashMap::new(),
            None,
        );
        assert_eq!(health.live_data_files, 0);
        assert_eq!(health.small_files, 0);
        assert_eq!(health.avg_file_bytes, 0);
        assert_eq!(health.p50_file_bytes, 0);
        assert_eq!(health.delete_files, 0);
        assert_eq!(health.delete_heavy_files, 0);
        assert_eq!(health.eligible_groups, 0);
        assert_eq!(health.est_rewrite_bytes, 0);
        assert_eq!(health.last_compaction_snapshot_ms, None);
        assert!(!health.maintenance_enabled);
    }

    #[test]
    fn small_files_counts_below_target() {
        let target = 1000u64;
        // 3 below target, 7 at/above target.
        let mut files: Vec<DataFile> = (0..3)
            .map(|i| data_file_of_size(&format!("small{i}"), 100))
            .collect();
        files.extend((0..7).map(|i| data_file_of_size(&format!("big{i}"), 2000)));

        let health = analyze_table_health(
            &files,
            &[],
            &HashMap::new(),
            &cfg(target, 5, 2),
            &HashMap::new(),
            None,
        );
        assert_eq!(health.live_data_files, 10);
        assert_eq!(health.small_files, 3);
    }

    #[test]
    fn delete_files_counts_live_deletes() {
        let files = vec![data_file_of_size("a", 100)];
        let deletes = vec![delete_file("d1"), delete_file("d2")];
        let health = analyze_table_health(
            &files,
            &deletes,
            &HashMap::new(),
            &cfg(1000, 5, 2),
            &HashMap::new(),
            None,
        );
        assert_eq!(health.delete_files, 2);
    }

    #[test]
    fn delete_heavy_files_matches_threshold() {
        // "heavy" has 2 distinct delete files (meets threshold=2); "light"
        // has 1 (below threshold).
        let tasks = tasks_by_path(vec![
            scan_task("heavy", &["d1", "d2"]),
            scan_task("light", &["d1"]),
        ]);
        let files = vec![
            data_file_of_size("heavy", 100),
            data_file_of_size("light", 100),
        ];
        let health =
            analyze_table_health(&files, &[], &tasks, &cfg(1000, 5, 2), &HashMap::new(), None);
        assert_eq!(health.delete_heavy_files, 1);
    }

    #[test]
    fn delete_heavy_files_zero_threshold_disables_override() {
        // threshold=0 must not flag every file as delete-heavy (mirrors the
        // rewrite_data_files_once guard).
        let tasks = tasks_by_path(vec![scan_task("a", &["d1"])]);
        let files = vec![data_file_of_size("a", 100)];
        let health =
            analyze_table_health(&files, &[], &tasks, &cfg(1000, 5, 0), &HashMap::new(), None);
        assert_eq!(health.delete_heavy_files, 0);
    }

    /// A V3 table: one deletion vector per data file, so the count trigger
    /// (threshold 2) never fires, and the row-share trigger is what reports
    /// the file whose DV covers 40 of its 100 rows.
    #[test]
    fn delete_heavy_files_counts_the_deleted_row_share() {
        let with_dv = |data: &str, deleted: u64| {
            let dv = FileScanTaskDeleteFile::builder()
                .with_file_path(format!("{data}.puffin"))
                .with_file_size_in_bytes(1)
                .with_file_type(DataContentType::PositionDeletes)
                .with_file_format(DataFileFormat::Puffin)
                .with_partition_spec_id(0)
                .with_referenced_data_file(Some(data.to_string()))
                .with_content_offset(Some(4))
                .with_content_size_in_bytes(Some(40))
                .with_record_count(Some(deleted))
                .build()
                .unwrap();
            FileScanTask::builder()
                .with_file_size_in_bytes(1)
                .with_start(0)
                .with_length(0)
                .with_record_count(Some(100))
                .with_data_file_path(data.to_string())
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(minimal_schema())
                .with_project_field_ids(vec![1])
                .with_deletes(vec![dv])
                .with_case_sensitive(true)
                .build()
                .expect("scan task")
        };
        let tasks = tasks_by_path(vec![with_dv("heavy", 40), with_dv("light", 10)]);
        let files = vec![
            data_file_of_size("heavy", 100),
            data_file_of_size("light", 100),
        ];
        let off =
            analyze_table_health(&files, &[], &tasks, &cfg(1000, 5, 2), &HashMap::new(), None);
        assert_eq!(
            off.delete_heavy_files, 0,
            "the count alone never fires on V3"
        );

        let mut on = cfg(1000, 5, 2);
        on.delete_ratio_threshold = 0.3;
        let health = analyze_table_health(&files, &[], &tasks, &on, &HashMap::new(), None);
        assert_eq!(health.delete_heavy_files, 1);
    }

    #[test]
    fn eligible_groups_matches_binpack_min_input_filter() {
        let target = 1000u64;
        let min_input = 3usize;
        // 10 tiny files in one partition pack into a single group of 10
        // (well under target), which meets min_input_files=3.
        let files: Vec<DataFile> = (0..10)
            .map(|i| data_file_part(&format!("f{i}"), 10, 0))
            .collect();

        let health = analyze_table_health(
            &files,
            &[],
            &HashMap::new(),
            &cfg(target, min_input, 2),
            &HashMap::new(),
            None,
        );

        let expected_groups =
            sqe_compaction::pack_file_groups_partition_aware(&files, target, &HashSet::new());
        let expected_eligible = expected_groups
            .iter()
            .filter(|g| g.len() >= min_input)
            .count() as u64;
        assert_eq!(health.eligible_groups, expected_eligible);
        assert_eq!(health.eligible_groups, 1);
    }

    #[test]
    fn eligible_groups_below_min_input_excluded() {
        let target = 1000u64;
        // 2 tiny files in one partition: one group of 2, below min_input=5.
        let files = vec![data_file_part("f0", 10, 0), data_file_part("f1", 10, 0)];
        let health = analyze_table_health(
            &files,
            &[],
            &HashMap::new(),
            &cfg(target, 5, 2),
            &HashMap::new(),
            None,
        );
        assert_eq!(health.eligible_groups, 0);
        assert_eq!(health.est_rewrite_bytes, 0);
    }

    #[test]
    fn est_rewrite_bytes_sums_eligible_group_bytes() {
        let target = 1000u64;
        let files: Vec<DataFile> = (0..5)
            .map(|i| data_file_part(&format!("f{i}"), 100, 0))
            .collect();
        let health = analyze_table_health(
            &files,
            &[],
            &HashMap::new(),
            &cfg(target, 3, 2),
            &HashMap::new(),
            None,
        );
        assert_eq!(health.eligible_groups, 1);
        assert_eq!(health.est_rewrite_bytes, 500);
    }

    #[test]
    fn avg_and_p50_file_bytes() {
        let files = vec![
            data_file_of_size("a", 100),
            data_file_of_size("b", 200),
            data_file_of_size("c", 300),
        ];
        let health = analyze_table_health(
            &files,
            &[],
            &HashMap::new(),
            &cfg(1_000_000, 5, 2),
            &HashMap::new(),
            None,
        );
        assert_eq!(health.avg_file_bytes, 200);
        assert_eq!(health.p50_file_bytes, 200);
    }

    #[test]
    fn maintenance_enabled_reads_table_property() {
        let files = vec![data_file_of_size("a", 100)];
        let mut props = HashMap::new();
        props.insert("sqe.maintenance.enabled".to_string(), "true".to_string());
        let health =
            analyze_table_health(&files, &[], &HashMap::new(), &cfg(1000, 5, 2), &props, None);
        assert!(health.maintenance_enabled);
    }

    #[test]
    fn maintenance_enabled_defaults_false() {
        let files = vec![data_file_of_size("a", 100)];
        let health = analyze_table_health(
            &files,
            &[],
            &HashMap::new(),
            &cfg(1000, 5, 2),
            &HashMap::new(),
            None,
        );
        assert!(!health.maintenance_enabled);
    }

    #[test]
    fn maintenance_enabled_false_value_is_not_enabled() {
        let files = vec![data_file_of_size("a", 100)];
        let mut props = HashMap::new();
        props.insert("sqe.maintenance.enabled".to_string(), "false".to_string());
        let health =
            analyze_table_health(&files, &[], &HashMap::new(), &cfg(1000, 5, 2), &props, None);
        assert!(!health.maintenance_enabled);
    }

    #[test]
    fn last_compaction_snapshot_ms_absent_when_no_compaction_ever_ran() {
        let files = vec![data_file_of_size("a", 100)];
        let health = analyze_table_health(
            &files,
            &[],
            &HashMap::new(),
            &cfg(1000, 5, 2),
            &HashMap::new(),
            None,
        );
        assert_eq!(health.last_compaction_snapshot_ms, None);
    }

    #[test]
    fn last_compaction_snapshot_ms_echoes_caller_supplied_value() {
        // `analyze_table_health` is pure: it never computes this itself, it
        // only echoes whatever the caller (which walked the loaded table's
        // snapshot log via `crate::procedures::last_compaction_snapshot_ms`)
        // passed in.
        let files = vec![data_file_of_size("a", 100)];
        let health = analyze_table_health(
            &files,
            &[],
            &HashMap::new(),
            &cfg(1000, 5, 2),
            &HashMap::new(),
            Some(1_700_000_000_000),
        );
        assert_eq!(health.last_compaction_snapshot_ms, Some(1_700_000_000_000));
    }

    #[test]
    fn table_health_batch_shapes_single_row() {
        let health = TableHealth {
            live_data_files: 10,
            small_files: 3,
            avg_file_bytes: 500,
            p50_file_bytes: 450,
            delete_files: 2,
            delete_heavy_files: 1,
            eligible_groups: 1,
            est_rewrite_bytes: 5000,
            last_compaction_snapshot_ms: None,
            maintenance_enabled: true,
        };
        let batch = table_health_batch(&health);
        assert_eq!(batch.num_rows(), 1);
        assert_eq!(batch.num_columns(), 10);

        let live = batch
            .column_by_name("live_data_files")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(live.value(0), 10);

        let snapshot_col = batch.column_by_name("last_compaction_snapshot_ms").unwrap();
        assert!(
            snapshot_col.is_null(0),
            "None must round-trip as a null cell"
        );

        let enabled = batch
            .column_by_name("maintenance_enabled")
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(enabled.value(0));
    }
}
