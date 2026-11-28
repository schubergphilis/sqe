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

//! Parquet file data reader

use std::sync::Arc;

use futures::future::BoxFuture;

use crate::Result;
use crate::arrow::caching_delete_file_loader::CachingDeleteFileLoader;
use crate::expr::DynamicPredicate;
use crate::io::FileIO;
use crate::runtime::Runtime;
use crate::util::available_parallelism;

/// SQE PATCH (sqe#131): default split target for large file scan tasks, in
/// bytes. Whole-file Parquet tasks at least twice this size are split into
/// ranged subtasks so their row groups decode in parallel across runtime
/// worker threads.
pub const DEFAULT_TASK_SPLIT_TARGET_SIZE: u64 = 128 * 1024 * 1024;

/// SQE PATCH (sqe#870): engine-side row-group pruning for conditions an
/// Iceberg [`crate::expr::Predicate`] cannot express, such as a comparison on
/// a shredded variant field (whose Parquet leaves carry no field id).
///
/// The reader calls [`RowGroupPruner::select`] once per file scan (sub)task,
/// after byte-range selection and before predicate, bloom and page-index
/// pruning, with the row groups still in play. It must return a subset of
/// `candidates`; a row group it drops is never read. Returning `candidates`
/// unchanged is always correct.
pub trait RowGroupPruner: Send + Sync + std::fmt::Debug {
    /// The row groups of `candidates` that may hold a matching row.
    fn select(
        &self,
        metadata: &parquet::file::metadata::ParquetMetaData,
        candidates: Vec<usize>,
    ) -> Vec<usize>;
}

/// SQE PATCH (sqe#367): admission control for file scan task decode work.
///
/// The reader calls [`DecodeGate::admit`] before dispatching each file scan
/// (sub)task on the parallel decode path and holds the returned guard until
/// that subtask's batches have all been forwarded. Engines implement this to
/// bound decode concurrency across the scan's partitions (each `read()` call
/// otherwise gets its own `concurrency_limit_data_files`-wide semaphore) and
/// to reserve the estimated decode memory against an operator memory pool,
/// so memory pressure surfaces as a typed scan error instead of a host OOM
/// kill.
pub trait DecodeGate: Send + Sync + std::fmt::Debug {
    /// Admit a decode whose compressed input is approximately
    /// `estimated_bytes`. Resolves once capacity is available; the returned
    /// guard releases the admission on drop. An error denies the decode and
    /// fails the scan stream.
    fn admit(&self, estimated_bytes: u64) -> BoxFuture<'_, Result<Box<dyn std::any::Any + Send>>>;

    /// SQE PATCH (sqe#scan-fetch-pipeline): admit the FETCH stage of a
    /// subtask (metadata load + row-group column-chunk fetch + row-filter
    /// evaluation), whose compressed input is approximately
    /// `estimated_bytes`. Only called on the fetch-staged path
    /// ([`ArrowReaderBuilder::with_fetch_ahead`]). Implementations bound the
    /// number of subtasks concurrently in their fetch stage and reserve the
    /// fetched bytes against a memory pool. The default admits immediately
    /// with no bound, matching pre-staging behaviour for gates that only
    /// implement `admit`.
    fn admit_fetch(
        &self,
        estimated_bytes: u64,
    ) -> BoxFuture<'_, Result<Box<dyn std::any::Any + Send>>> {
        let _ = estimated_bytes;
        Box::pin(async { Ok(Box::new(()) as Box<dyn std::any::Any + Send>) })
    }
}

/// SQE PATCH: engine-side reader controls carried from the builder into
/// the reader and the per-task pipeline. Kept in one struct so the apache
/// builder/reader shape only gains a single field.
#[derive(Clone, Debug)]
pub(crate) struct SqeReadOptions {
    /// Sampled once per file scan task and ANDed into the static predicate.
    pub(crate) dynamic_predicate: Option<Arc<dyn DynamicPredicate>>,
    /// Byte-range split target for large whole-file tasks; `None` disables.
    pub(crate) task_split_target_size: Option<u64>,
    /// SQE PATCH (sqe#367): optional decode admission gate.
    pub(crate) decode_gate: Option<Arc<dyn DecodeGate>>,
    /// SQE PATCH (sqe#369): parquet bloom-filter (SBBF) row-group probing.
    pub(crate) bloom_filter_probing_enabled: bool,
    /// SQE PATCH (sqe#369): literal cap for a bloom-probed conjunct.
    pub(crate) bloom_probe_max_values: usize,
    /// SQE PATCH (sqe#scan-fetch-pipeline): fetch/decode pipelining depth;
    /// `0` disables staging.
    pub(crate) fetch_ahead: usize,
    /// SQE PATCH (sqe#870): engine-side row-group pruning.
    pub(crate) row_group_pruner: Option<Arc<dyn RowGroupPruner>>,
    /// SQE PATCH (string view): decode top-level string columns as `Utf8View`.
    pub(crate) string_view: bool,
    /// SQE PATCH (static row filter): evaluate the scan's own predicate as
    /// a per-row parquet `RowFilter`.
    pub(crate) static_row_filter: bool,
    /// SQE PATCH (sqe#870): the shredded variant fields the query reads.
    pub(crate) variant_fields: Option<Arc<crate::arrow::variant_projection::VariantFieldHints>>,
}

impl Default for SqeReadOptions {
    fn default() -> Self {
        Self {
            dynamic_predicate: None,
            task_split_target_size: Some(DEFAULT_TASK_SPLIT_TARGET_SIZE),
            decode_gate: None,
            bloom_filter_probing_enabled: true,
            bloom_probe_max_values:
                crate::expr::sbbf_row_group_evaluator::DEFAULT_BLOOM_PROBE_MAX_VALUES,
            fetch_ahead: 0,
            row_group_pruner: None,
            string_view: false,
            static_row_filter: true,
            variant_fields: None,
        }
    }
}

/// Default gap between byte ranges below which they are coalesced into a
/// single request.
///
/// SQE PATCH (sqe#read-amplification): 64 KiB, not object_store's 1 MiB.
/// Column chunks of small files (a partitioned table's monthly file is a few
/// MB) are all under 1 MiB, so a 1 MiB gap merged in every unprojected column
/// between two projected ones: TPC-H SF1 q21 read 408 MB of lineitem for
/// 152 MB of projected chunks. No coalescing at all is slower again (request
/// count), so the gap stays, only smaller.
const DEFAULT_RANGE_COALESCE_BYTES: u64 = 64 * 1024;

/// Default maximum number of coalesced byte ranges fetched concurrently.
/// Matches object_store's `OBJECT_STORE_COALESCE_PARALLEL`.
const DEFAULT_RANGE_FETCH_CONCURRENCY: usize = 10;

/// Default number of bytes to prefetch when parsing Parquet footer metadata.
///
/// SQE PATCH (sqe#read-amplification): 64 KiB, not DataFusion's 512 KiB. The
/// footer SQE writes is a few KB (7.5 KB for a 16-column, one-row-group
/// lineitem file), so 512 KiB per file was 16% of a 3 MB file on every scan.
/// A footer larger than the hint costs one extra ranged read, nothing more.
const DEFAULT_METADATA_SIZE_HINT: usize = 64 * 1024;

mod file_reader;
mod options;
mod pipeline;
mod positional_deletes;
mod predicate_visitor;
mod projection;
mod row_filter;
mod row_lineage;
pub use file_reader::ArrowFileReader;
pub use options::{ArrowReaderOptions, ParquetReadOptions};
use predicate_visitor::{CollectFieldIdVisitor, PredicateConverter};
use projection::{
    add_fallback_field_ids_to_arrow_schema, apply_name_mapping_to_arrow_schema,
    coerce_fixed_size_lists, find_leaf_by_field_id,
};

/// Builder to create ArrowReader
pub struct ArrowReaderBuilder {
    options: ArrowReaderOptions,
    file_io: FileIO,
    runtime: Runtime,
    sqe: SqeReadOptions,
}

impl ArrowReaderBuilder {
    /// Create a new ArrowReaderBuilder
    pub fn new(file_io: FileIO, runtime: Runtime) -> Self {
        ArrowReaderBuilder {
            options: ArrowReaderOptions::default(),
            file_io,
            runtime,
            sqe: SqeReadOptions::default(),
        }
    }

    /// SQE PATCH (sqe#scan-fetch-pipeline): enable fetch/decode pipelining
    /// with up to `fetch_ahead` subtasks per stream in their fetch stage.
    /// `0` (default) keeps the single-stage behaviour, where one admission
    /// gates a subtask's whole fetch + decode + emit lifetime. Staged, a
    /// subtask holds only a fetch admission ([`DecodeGate::admit_fetch`])
    /// through metadata load, column-chunk fetch and row-filter evaluation,
    /// and swaps it for a decode admission ([`DecodeGate::admit`]) before
    /// draining decoded batches. Needs a decode gate; ignored without one.
    pub fn with_fetch_ahead(mut self, fetch_ahead: usize) -> Self {
        self.sqe.fetch_ahead = fetch_ahead;
        self
    }

    /// SQE PATCH (sqe#369): enable or disable parquet bloom-filter (SBBF)
    /// row-group probing for positive membership conjuncts (`IN` sets /
    /// equality literals, including sealed hash-join runtime filters).
    /// Requires row group filtering and blooms present in the file.
    pub fn with_bloom_filter_probing_enabled(mut self, enabled: bool) -> Self {
        self.sqe.bloom_filter_probing_enabled = enabled;
        self
    }

    /// SQE PATCH (sqe#369): cap on the number of literals a membership
    /// conjunct may carry and still be bloom-probed.
    pub fn with_bloom_probe_max_values(mut self, max_values: usize) -> Self {
        self.sqe.bloom_probe_max_values = max_values;
        self
    }

    /// SQE PATCH (sqe#870): attach a [`RowGroupPruner`] consulted once per
    /// file scan (sub)task. Ignored when row group filtering is disabled.
    pub fn with_row_group_pruner(mut self, pruner: Arc<dyn RowGroupPruner>) -> Self {
        self.sqe.row_group_pruner = Some(pruner);
        self
    }

    /// SQE PATCH (string view): decode top-level string columns as
    /// `Utf8View` instead of `Utf8`. The parquet reader then builds views
    /// over the page buffers rather than copying every value into an offset
    /// buffer, and DataFusion's view-aware group-by and comparison kernels
    /// apply. Nested string members keep `Utf8`.
    pub fn with_string_view(mut self, enabled: bool) -> Self {
        self.sqe.string_view = enabled;
        self
    }

    /// SQE PATCH (static row filter): whether the task's own predicate also
    /// becomes a per-row parquet `RowFilter` (default `true`, as upstream).
    ///
    /// With `false` the predicate still prunes row groups, pages and bloom
    /// probes, but rows inside surviving row groups come back unfiltered, so
    /// the caller must apply the predicate itself (DataFusion's
    /// `pushdown_filters = false`). A predicate most rows pass costs more as
    /// a `RowFilter` than as a filter above the scan: every batch is decoded,
    /// evaluated and re-sliced into a fragmented selection. Equality deletes
    /// and the dynamic predicate always stay in the `RowFilter`; deletes
    /// rely on it for correctness.
    pub fn with_static_row_filter(mut self, enabled: bool) -> Self {
        self.sqe.static_row_filter = enabled;
        self
    }

    /// SQE PATCH (sqe#870): read only these object fields of each shredded
    /// variant column, keyed by its field id (see
    /// [`crate::arrow::variant_projection::narrow_variant_projection`]). A
    /// column whose file does not shred every hinted field is read whole.
    pub fn with_variant_fields(
        mut self,
        fields: Option<Arc<crate::arrow::variant_projection::VariantFieldHints>>,
    ) -> Self {
        self.sqe.variant_fields = fields;
        self
    }

    /// SQE PATCH (sqe#367): attach a [`DecodeGate`] consulted before each
    /// file scan (sub)task decode. See the trait docs.
    pub fn with_decode_gate(mut self, gate: Arc<dyn DecodeGate>) -> Self {
        self.sqe.decode_gate = Some(gate);
        self
    }

    /// SQE PATCH (sqe#131): sets the byte-range split target for large
    /// Parquet file scan tasks, or disables splitting with `None`. Whole-file
    /// tasks at least twice this size are split into ranged subtasks (row
    /// groups assigned by midpoint) so a handful of large files decode on
    /// many cores. Has no effect when the data-file concurrency limit is 1
    /// and no decode gate is set.
    pub fn with_task_split_target_size(mut self, val: Option<u64>) -> Self {
        self.sqe.task_split_target_size = val;
        self
    }

    /// SQE PATCH (dynamic predicate, apache/iceberg-rust#2376): attach a
    /// [`DynamicPredicate`] that the reader samples once per file scan task
    /// and ANDs into the static predicate. See
    /// [`crate::scan::TableScanBuilder::with_dynamic_predicate`].
    pub fn with_dynamic_predicate(mut self, dynamic_predicate: Arc<dyn DynamicPredicate>) -> Self {
        self.sqe.dynamic_predicate = Some(dynamic_predicate);
        self
    }

    // SQE PATCH (reader-compat): the per-setting builder methods below predate
    // `ArrowReaderOptions` (apache/iceberg-rust#3514) and are kept so SQE call
    // sites keep compiling. Each writes into `self.options`.
    // Drop when: SQE builds its readers from `ArrowReaderOptions` directly.

    /// Sets the max number of in flight data files that are being fetched
    pub fn with_data_file_concurrency_limit(mut self, val: usize) -> Self {
        self.options.data_file_concurrency_limit = Some(val);
        self
    }

    /// Sets the desired size of batches in the response
    /// to something other than the default
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.options.batch_size = Some(batch_size);
        self
    }

    /// Determines whether to enable row group filtering.
    pub fn with_row_group_filtering_enabled(mut self, row_group_filtering_enabled: bool) -> Self {
        self.options.row_group_filtering_enabled = row_group_filtering_enabled;
        self
    }

    /// Determines whether to enable row selection.
    pub fn with_row_selection_enabled(mut self, row_selection_enabled: bool) -> Self {
        self.options.row_selection_enabled = row_selection_enabled;
        self
    }

    /// Determines whether to enable bloom filter-based row group filtering.
    ///
    /// When enabled, if a read is performed with an equality or IN predicate,
    /// the bloom filter for relevant columns in each row group is read and
    /// checked. Row groups where the bloom filter proves the value is absent
    /// are skipped entirely.
    ///
    /// Defaults to disabled. Each bloom filter is a separate read, and they are
    /// issued serially — one round trip per relevant column per row group, before
    /// any data is read. TODO(#3191)
    pub fn with_bloom_filter_enabled(mut self, bloom_filter_enabled: bool) -> Self {
        self.options.bloom_filter_enabled = bloom_filter_enabled;
        self
    }

    /// Provide a hint as to the number of bytes to prefetch for parsing the Parquet metadata
    ///
    /// This hint can help reduce the number of fetch requests. For more details see the
    /// [ParquetMetaDataReader documentation](https://docs.rs/parquet/latest/parquet/file/metadata/struct.ParquetMetaDataReader.html#method.with_prefetch_hint).
    pub fn with_metadata_size_hint(mut self, metadata_size_hint: usize) -> Self {
        self.options.parquet_options.metadata_size_hint = metadata_size_hint;
        self
    }

    /// Sets the gap threshold for merging nearby byte ranges into a single request.
    /// Ranges with gaps smaller than this value will be coalesced.
    ///
    /// Defaults to 64 KiB (SQE PATCH, see `DEFAULT_RANGE_COALESCE_BYTES`).
    pub fn with_range_coalesce_bytes(mut self, range_coalesce_bytes: u64) -> Self {
        self.options.parquet_options.range_coalesce_bytes = range_coalesce_bytes;
        self
    }

    /// Sets the maximum number of merged byte ranges to fetch concurrently.
    ///
    /// Defaults to 10, matching object_store's OBJECT_STORE_COALESCE_PARALLEL.
    pub fn with_range_fetch_concurrency(mut self, range_fetch_concurrency: usize) -> Self {
        self.options.parquet_options.range_fetch_concurrency = range_fetch_concurrency;
        self
    }

    /// Replaces all reader settings while preserving local I/O and runtime resources.
    pub fn with_options(mut self, options: ArrowReaderOptions) -> Self {
        self.options = options;
        self
    }

    /// Replaces Parquet I/O settings while preserving other reader settings.
    pub fn with_parquet_options(mut self, options: ParquetReadOptions) -> Self {
        self.options = self.options.with_parquet_options(options);
        self
    }

    /// Build the ArrowReader.
    pub fn build(self) -> ArrowReader {
        let options = self
            .options
            .with_data_file_concurrency_limit_if_unset(available_parallelism().get().max(1));
        let concurrency_limit_data_files = options
            .data_file_concurrency_limit()
            .expect("reader concurrency was set above")
            .max(1);
        ArrowReader {
            options,
            file_io: self.file_io.clone(),
            delete_file_loader: CachingDeleteFileLoader::new(
                self.file_io.clone(),
                concurrency_limit_data_files,
                self.runtime.clone(),
            ),
            runtime: self.runtime.clone(),
            sqe: self.sqe,
        }
    }
}

/// Reads data from Parquet files
#[derive(Clone)]
pub struct ArrowReader {
    options: ArrowReaderOptions,
    file_io: FileIO,
    delete_file_loader: CachingDeleteFileLoader,
    /// SQE PATCH (sqe#131): spawns the per-subtask decode workers.
    runtime: Runtime,
    sqe: SqeReadOptions,
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::{TryStreamExt, stream};

    use super::{ArrowReaderBuilder, ArrowReaderOptions, ParquetReadOptions};
    use crate::io::FileIO;
    use crate::test_utils::test_runtime;
    use crate::util::available_parallelism;

    #[tokio::test]
    async fn deserialized_zero_concurrency_completes_reads() {
        let options: ArrowReaderOptions =
            serde_json::from_str(r#"{"data_file_concurrency_limit":0}"#).unwrap();
        let reader = ArrowReaderBuilder::new(FileIO::new_with_memory(), test_runtime())
            .with_options(options)
            .build();
        let batches = tokio::time::timeout(
            Duration::from_secs(1),
            reader
                .read(Box::pin(stream::empty()))
                .unwrap()
                .stream()
                .try_collect::<Vec<_>>(),
        )
        .await
        .expect("zero concurrency must not stall the task stream")
        .unwrap();
        assert!(batches.is_empty());
    }

    #[test]
    fn default_options_restore_local_reader_defaults() {
        let reader = ArrowReaderBuilder::new(FileIO::new_with_memory(), test_runtime())
            .with_options(
                ArrowReaderOptions::builder()
                    .with_batch_size(1024)
                    .with_data_file_concurrency_limit(3)
                    .with_row_group_filtering_enabled(false)
                    .with_row_selection_enabled(true)
                    .with_bloom_filter_enabled(true)
                    .with_parquet_options(
                        ParquetReadOptions::builder()
                            .with_range_fetch_concurrency(99)
                            .build(),
                    )
                    .build(),
            )
            .with_options(ArrowReaderOptions::default())
            .build();
        assert_eq!(
            reader.options,
            ArrowReaderOptions::builder()
                .with_data_file_concurrency_limit(available_parallelism().get())
                .build()
        );
    }

    #[test]
    fn explicit_options_configure_reader_settings() {
        let parquet = ParquetReadOptions::builder()
            .with_metadata_size_hint(4096)
            .with_range_coalesce_bytes(8192)
            .with_range_fetch_concurrency(2)
            .build();
        let options = ArrowReaderOptions::builder()
            .with_batch_size(17)
            .with_data_file_concurrency_limit(3)
            .with_row_group_filtering_enabled(false)
            .with_row_selection_enabled(true)
            .with_bloom_filter_enabled(true)
            .with_parquet_options(parquet)
            .build();
        let reader = ArrowReaderBuilder::new(FileIO::new_with_memory(), test_runtime())
            .with_options(options.clone())
            .build();
        assert_eq!(reader.options, options);
    }
}
