# iceberg-rust (SQE vendored copy)

Built from these layers, in this order:

1. **The previous vendored tree**: apache `main` @ `119fad92c` (2026-09-24), with
   risingwavelabs/iceberg-rust `dev_rebase_main_20260807` @ `07906417c` merged on top
   and the SQE patch families below. The RisingWave layer brought the row-level write
   stack apache still lacks: `ReplaceFilesAction` (rewrite and overwrite),
   position-delete and deletion-vector writers, rewrite manifests, snapshot and orphan
   cleanup, delete pruning by file metrics (RW #213, #214), the V3 row-lineage reader
   (RW #239) and ~40 fixes. What apache has since shipped replaced the RW copy.
2. **apache/iceberg-rust `main` @ `b879b9626`** (2026-11-10, the last commit on Arrow /
   Parquet 59), merged into that tree in one merge commit. Every apache backport the old
   README listed (rounds 1 to 3, and #3277, #3516, #3454, #3145, #3354, #3107, #3267,
   #3341, #3342) is part of this base, so the backports are gone.
   On top of it, apache **`6c9739191`** (#3257, Bump to Arrow 60) is merged for the
   DataFusion 56 / Arrow 60 upgrade: the dependency versions and the page-index reader
   port (`arrow/reader/row_filter.rs`, `expr/visitors/page_index_evaluator.rs`). The
   commits between `b879b9626` and `6c9739191` are not taken.
   Then apache **`main` @ `90e454aa5`** (2026-11-23, #3540: keep matching rows when
   filtering a promoted column) is merged in one more merge commit, which takes the
   31 commits after `6c9739191` as well, among them lazy delete-file sizes (#3433,
   `FileScanTaskDeleteFile::file_size_in_bytes` is now `Option<u64>`), portable reader
   options (#3514, `TableScan::to_arrow` takes `ArrowReaderOptions`), one manifest per
   partition spec on fast append (#3662), V2 manifests that drop V3-only
   fields (#3533), and refs kept in format-version 1 metadata (#3693).
3. **Open apache PRs, applied at a pinned PR tip** until they merge upstream:

   | PR | Tip | What |
   |---|---|---|
   | apache #3564 | `38c731493` | Merging snapshot producer and manifest filter (`transaction/snapshot/merging.rs`, `manifest_filter.rs`) |
   | apache #3769 | `633bead0` | `AuthSession::on_unauthorized` -> `UnauthorizedAction` and `HttpRequest::try_clone`: a REST request rejected with 401 or 419 is retried when the session asks. Replaces SQE's own refresh-after-401 patch |

   Drop a row when the PR merges and the next refresh picks it up.
4. **SQE patch families**, re-applied on the result. Every site is marked
   `SQE PATCH (...)`.

The DataFusion integration moved out of iceberg-rust on 2026-09-17 (apache #3228). It
is vendored separately in `../datafusion-iceberg`.

Iceberg `binary` maps to Arrow `Binary` since apache #2710 (this tree mapped it to
`LargeBinary` before). Geometry and geography read and write as apache ships them
(#3341, #3342); SQE's `GeoBoundsAggregator` backport is gone.

## Crates

| Crate | Used by |
|---|---|
| `iceberg` | always |
| `iceberg-storage-opendal` | always; object storage left core, SQE builds it via `sqe_catalog::storage_factory()` |
| `iceberg-catalog-rest` | always (`aws-sigv4` feature for SigV4) |
| `iceberg-catalog-loader` | always (SQE feature gates, `Send + Sync` builder) |
| `iceberg-catalog-{glue,hms,s3tables,sql}` | sqe-catalog features |
| `iceberg-property-macro`, `iceberg_test_utils` | build / dev |

Not vendored: Python bindings, examples, integration tests, the moka cache integration.
Upstream `testdata/` is vendored in full, so `cargo test -p iceberg --lib` runs here.

## SQE patch families

Scan and read path:

| Patch | Where |
|---|---|
| `DynamicPredicate` runtime-filter pushdown (apache PR #2376) | `expr/dynamic.rs`, `scan/mod.rs`, `arrow/reader/file_reader.rs` |
| Current-schema projection for non-time-travel scans (sqe#358) | `scan/mod.rs` |
| `DecodeGate` decode admission (sqe#367); a waiting admission races the consumer going away, so a cancelled scan stops (sqe#788) | `arrow/reader/mod.rs`, `pipeline.rs` (`read_parallel`) |
| SBBF bloom row-group probing for runtime filters (sqe#369); skips when apache's own bloom pass is on | `expr/visitors/sbbf_row_group_evaluator.rs`, `arrow/reader/pipeline.rs` |
| Fetch / decode pipelining (`with_fetch_ahead`, `DecodeGate::admit_fetch`) | `arrow/reader/pipeline.rs` |
| `read_parallel` workers race each open and batch read against the consumer closing (`cancel-open`) | `arrow/reader/pipeline.rs` |
| Strict-metrics residual elimination | `scan/context.rs` |
| Intra-file row-group split (sqe#131), `FileScanTask::with_byte_range` | `arrow/reader/pipeline.rs`, `scan/task.rs` |
| Hash-set membership for large `IN` row filters | `arrow/reader/predicate_visitor.rs` |
| A page index is `Optional`, not `Required`: an incomplete one (Snowflake writes no offset index for VARIANT and nested columns) is dropped instead of failing the file (`partial-page-index`) | `arrow/reader/file_reader.rs` (`preload_policy`) |
| Read amplification: 64 KiB footer prefetch and 64 KiB range-coalesce gap (upstream 512 KiB / 1 MiB) | `arrow/reader/mod.rs` |
| Strings as `Utf8View`: `with_string_view` decodes top-level string columns as views; view literals in the predicate visitor, view constants and defaults in the transformer (`string view`) | `arrow/reader/mod.rs`, `pipeline.rs` (in apache's `configure_arrow_reader_metadata`), `predicate_visitor.rs`, `arrow/record_batch_transformer.rs`, `arrow/schema.rs`, `arrow/value.rs`, `scan/mod.rs` |
| Static row filter opt-out: `with_static_row_filter(false)` keeps the task predicate for row-group, page-index and bloom pruning but leaves it out of the per-row parquet `RowFilter`; equality deletes and the dynamic predicate stay in it. Default `true` (upstream behaviour) | `arrow/reader/mod.rs`, `pipeline.rs`, `scan/mod.rs` |
| `RowGroupPruner`: an engine hook that drops row groups after the byte-range selection and before the predicate, for conditions iceberg-rust cannot express (shredded variant fields) (sqe#870) | `arrow/reader/mod.rs`, `pipeline.rs`, `scan/mod.rs` |
| A column the file predates reads its `initial-default` in predicates, not NULL (sqe#830) | `arrow/reader/predicate_visitor.rs` |
| Shredded V3 variants read: variant manifest bounds skipped, `typed_value` storage accepted and unshredded by `PromotePlan::Unshred` (`v3-shredded-variant`); a variant is recognised by shape because apache-avro 0.22 strips `logicalType` from records (`v3-variant`) | `spec/manifest/_serde.rs`, `arrow/reader/projection.rs`, `arrow/record_batch_transformer.rs` |
| The delete file's sequence number survives `FileScanTask` serde; apache's shim dropped it and a worker read every delete as sequence 0 (`delete-sequence-number`) | `scan/task.rs` |
| `RangeNotSatisfied` maps to `DataInvalid`; the parquet reader relies on it (`range-not-satisfied`) | `storage/opendal` |
| Puffin footer ranges checked for overflow and EOF before reading | `puffin/reader.rs` |
| Reader settings stay on the scan: `to_arrow(options)` is upstream's (the options replace the upstream part of the settings, SQE knobs still apply); `to_arrow_with_metrics` and `read_tasks_to_arrow_with_metrics` read with the scan's own settings, as the old `to_arrow()` did (`reader-compat`) | `scan/mod.rs`, `arrow/reader/{mod,options}.rs` |
| Manifest cache weighs entries by estimated heap size, inside upstream's lazily built cache; `share_entries_with` shares the cache cell (`cache-weigher`) | `io/object_cache.rs` |
| An equality-delete file's field ids are validated before the load is claimed, so a refused file is not marked loaded (upstream order, kept through the merge) | `arrow/caching_delete_file_loader.rs` |

Write path and transactions:

| Patch | Where |
|---|---|
| Commits to a named branch: `set_target_branch` on the apache producers. A missing branch forks from the current snapshot, a tag is refused, a dangling ref is refused, retention is kept; Java semantics. No apache PR commits to a non-`main` branch (`target-branch`) | `transaction/snapshot/{mod,simple,merging}.rs`, `transaction/append.rs` |
| Transaction branches: `Table::pinned_to_ref`, `TableMetadata::pinned_to_ref`, branch publish action, `TableCommit::updates`, `RowDeltaAction` on a target branch (#821) | `table.rs`, `spec/table_metadata.rs`, `transaction/branch.rs`, `catalog/mod.rs`, `transaction/row_delta.rs` |
| Legacy-producer bridge: `RowDeltaAction`, `ReplaceFilesAction` and `RewriteManifestsAction` still run on the SQE / RW snapshot producer behind apache's action trait. Exit: port each onto `MergingSnapshotProducer` (`legacy-producer`) | `transaction/legacy_snapshot.rs` |
| `RowDeltaAction` (apache PR #2203; no upstream equivalent) | `transaction/row_delta.rs` |
| `create_branch` / `create_tag` / `remove_ref` actions | `transaction/branch.rs` |
| New-delete conflict guard on `ReplaceFilesAction` (`set_validate_from_snapshot_id`) | `transaction/replace_files.rs` |
| `ReplaceTableShapeAction`: a schema- and spec-changing replace as one commit on the live table (field ids kept by name, explicit `spec-id` on `add-spec`, shape pins), and `with_sort_order` to make a requested sort order default in the same commit (sqe#897); `TableMetadata::schema_for_partition_spec` binds an old spec whose source column was dropped to a schema that still holds it (sqe#892) | `transaction/replace_shape.rs`, `transaction/legacy_snapshot.rs`, `spec/table_metadata.rs` |
| Unknown transforms are refused by the shared producers before a commit, checked against each data file's own spec inside upstream's per-spec grouping (`unknown-transform`) | `transaction/snapshot/{mod,simple}.rs` (`validate_known_transforms`) |
| Every branch keeps its retention on commit (`branch_retention`); it replaces upstream's main-only `main_retention` (#3694) | `transaction/snapshot/mod.rs` |
| Manifest size estimate stays uncompressed after apache #3643 deflates manifests: same entries per manifest as before (`manifest-estimate`); revisit at the benchmark gate | `spec/manifest/writer.rs` |
| `ManifestFile::load_manifest` shim over apache's `ManifestReader`, for the RW transaction and maintenance code | `spec/manifest_list/manifest_file.rs` |
| V3 `unknown` columns are never written to a data file (top-level projected out, nested refused) (`v3-unknown`) | `writer/file_writer/parquet_writer.rs` |
| V3 deletion vectors in the delete loader and the legacy producers | `arrow/caching_delete_file_loader.rs`, `transaction/legacy_snapshot.rs`, `transaction/row_delta.rs` |
| V3 partition fields: SQE's bound `PartitionFieldSerde` and unknown transforms; apache #3267 reads `source-ids` on unbound fields (sqe#864) | `spec/partition.rs` |
| `TaskWriter` drops the projected `_partition` column before the file writer: parquet 60 refuses a batch wider than the file schema, older versions ignored the extra column (`parquet-60`) | `writer/task_writer.rs` |

Catalogs and storage:

| Patch | Where |
|---|---|
| REST SigV4 as an `AuthManager` (`rest.sigv4-enabled`, server-advertised, never replaces a bearer); forwards apache's per-call session when it does not sign (`aws-sigv4`) | `catalog/rest/src/sigv4.rs` |
| Vended credentials win: `storage-credentials` longest-prefix selection, vended `s3.*`/`gcs.*`/`adls.sas-token*` keys replace local static keys in table FileIO; apache's table cache skips any table carrying vended keys (`vended-credentials`). `is_vended_credential_key`, `select_storage_credential` and `table_file_io_props` are `pub` so engine-keyed reads merge keys from `/credentials` by the same rules (#934) | `catalog/rest/src/catalog.rs` (`table_file_io_props`) |
| `RestCatalog::path_prefix`: the server-advertised `{prefix}`, for SQE's raw REST calls (sqe#873) | `catalog/rest/src/catalog.rs` |
| `RestCatalog::update_namespace`: `POST .../namespaces/{namespace}/properties` with the given keys as `updates`, nothing removed; upstream returns `FeatureUnsupported` (sqe#922) | `catalog/rest/src/catalog.rs` |
| Multi-table `commit_transaction` (sqe#823) | `catalog/rest/src/{catalog,types}.rs`, `catalog/mod.rs`, `transaction/mod.rs` |
| Embedded OAuth2 views: `bearer_token` / `bearer_token_rejected` over apache's per-call session | `catalog/rest/src/{catalog,client}.rs` |
| An empty bearer token, or a `/v1/config` override that clears it, is refused (sqe#2) | `catalog/rest/src/auth/oauth2.rs` |
| 429 Too Many Requests replayed up to 6 times, `Retry-After` honoured (capped 10 s), else jittered backoff, re-authenticating each replay; Snowflake Horizon throttles bursts (`catalog-429`) | `catalog/rest/src/client.rs` (`send_throttled`) |
| REST client span with W3C `traceparent`, and a warning on 401 (sqe#803, `observability`) | `catalog/rest/src/client.rs` |
| Loader feature gates + `Send + Sync` (`loader-features`) | `catalog/loader` |
| sqlx 0.9 (`AssertSqlSafe`, `LIMIT 0` schema probe) | `catalog/sql` |
| Concurrent catalog bootstrap: a failed `CREATE TABLE IF NOT EXISTS` is ignored when the table exists afterwards (sqe#872) | `catalog/sql/src/catalog.rs` (`create_table_if_missing`) |
| `TableCommit::from_parts`: a public constructor so SQE's ALTER TABLE updates reach a non-REST `Catalog::update_table` (`embedded-alter`) | `catalog/mod.rs` |
| apache-avro 0.23 and zstd 0.14 (upstream is on 0.22 / 0.13): no zstd 0.13 in SQE's graph, so no vendored zstd and no advisory ignore; the decimal precision is `NonZero` (`avro-0.23`). Drop when upstream moves | root `Cargo.toml`, `avro/schema.rs` |
| Ring-only TLS: no `default-https-client`, opendal no-provider transport installed on first use | root `Cargo.toml`, `storage/opendal` (`install_http_transport`) |
| `Storage::list` for the OpenDAL storages; `remove_orphan_files` needs `FileIO::list` (`storage-list`) | `storage/opendal` |
| OpenDAL Prometheus metrics layer, ported from RW #232 (`opendal metrics`) | `storage/opendal` (`install_prometheus_metrics`) |
| OpenDAL held at 0.58: upstream's 0.59 (#3728) changes the layer API the metrics layer is built on. Drop when that layer is ported (`opendal-0.58`) | root `Cargo.toml` |

SQE turns apache's REST table cache off (`rest-table-cache.max-entries=0`, set in
`sqe-catalog`): SQE's own per-user metadata cache already revalidates with ETag / 304
and is invalidated on every write.

## Dropped in this refresh

- The RW snapshot producer (`transaction/snapshot.rs`) and `BoxedTransactionAction`:
  apache's `snapshot/{mod,simple}.rs` and #3564's merging producer replace them; three
  actions stay on the legacy bridge above.
- The RW OpenDAL operator cache (RW #210, #236) and RW `IO_*` options (apache #3605
  carries retry config). The benchmark gate decides whether the operator cache comes back.
- The RW azblob backend and BigLake GCP token exchange (SQE enables neither).
- Fast-append extras: `set_snapshot_id` / `generate_snapshot_id`, delete files through
  fast append, `set_check_duplicate` (apache has `with_check_duplicate`). SQE has no
  caller; deletes commit through `RowDeltaAction`.
- SQE's refresh-after-401 patch (replaced by apache #3769), its `promote_to` copy in
  `transform.rs` (equal to #3564's fix), its unbound partition-field serde (apache
  #3267), the geo bounds backport (apache #3342) and RW's name-mapping backport (apache
  #3384, #3437).

Not taken from RisingWave: RW #263 (one delete manifest per spec) and #265 (deleting
duplicate data file references) are on a later RW branch than the one merged here.
Until #265 lands somewhere, such a delete fails with "referenced multiple times".

## Fixes the merged test suite surfaced

- Invalid-UTF-8 string bounds are treated as unknown in manifest pruning (a lossy
  decoded lower bound sorts above the real one).
- Snapshot summary totals never underflow (a remove larger than the known total
  skipped the total instead of writing `u64::MAX`), matching iceberg-java.
- SQL catalog schema detection reports a missing table instead of calling it V0.
- Apache's pos-delete routing test used random paths that RW #214 pruning made flaky.
- Two reader fixtures followed arrow/parquet 60: arrow-rs now names map children
  `key`/`value` (the name-mapping fixture spells out `keys`/`values`), and one open
  reads 597 footer bytes instead of 547.

The `90e454aa5` merge needed these test updates:

- V2 manifests no longer carry `content_offset`, so the two deletion-vector tests in
  `transaction/manifest_filter.rs` build a V3 table and write V3 delete manifests.
- The reader-options test expects SQE's 64 KiB range-coalesce default; the shredded
  `typed_value` case leaves upstream's variant rejection test (SQE reads it); the
  open-bytes fixture reads 598 footer bytes.
- The sqe#830 predicate test passes the file's parquet schema, which
  `apply_predicate_to_batch` now takes.

`public-api.txt` is a hand-made union of the SQE setters and upstream's options API,
not regenerated (that needs `cargo public-api` on nightly).

## Refreshing

Work in a scratch clone that holds the current vendored tree as a commit, with
`apache` as a remote:

```
git merge --no-ff apache/main                      # one merge, not per-commit picks
git fetch apache pull/<n>/head && git cherry-pick <base>..<tip>   # each open PR above
cargo +<toolchain> test -p iceberg --lib           # then each catalog / storage crate
```

Port SQE patches that conflict by intent, one commit per family, and keep a ledger of
what was taken, dropped and re-ported. Check every `SQE PATCH` marker and every
serde shim field by eye: marker counts miss unmarked code.

Then copy `crates/{iceberg,property-macro,catalog,storage,test_utils}`, `Cargo.toml`,
`LICENSE`, `NOTICE` here, trim the workspace members, run `cargo hakari generate`, and
run SQE's gates plus `make test-integration`. Compare the integration result against a
main baseline; main carries its own reds.
