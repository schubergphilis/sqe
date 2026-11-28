//! Puffin NDV sketch sidecar writer.
//!
//! Emits one `apache-datasketches-theta-v1` blob per data column after a
//! successful CTAS/INSERT commit. The blob's `fields` vector carries the
//! Iceberg field id; the `properties` map includes a best-effort `ndv`
//! estimate so a reader can skip the sketch body when only the cardinality
//! is needed.
//!
//! ## Scope
//!
//! Phase F of the iceberg-matrix-parity change: this module is the writer
//! plus the metadata-only reader. DataFusion 55 has `StatisticsRequest` and
//! the opt-in physical `StatisticsRegistry`, but it does not request or
//! consume Iceberg Puffin statistics on its own; the SQE request rule lives in
//! `crates/sqe-planner/src/stats.rs`.
//!
//! ## Sketch format
//!
//! The blob body is the Apache DataSketches compact theta image (serial
//! version 3, uncompressed, ordered), the layout the Puffin spec names for
//! `apache-datasketches-theta-v1`. `datasketches` 0.7 writes it
//! (`CompactThetaSketch::serialize`), so any DataSketches implementation can
//! parse the body and read its estimate. The `ndv` blob property still
//! mirrors the estimate at emit time, and the planner reads only that.
//!
//! Values are hashed the way `ThetaSketch::update` hashes Rust values, not
//! from Iceberg's single-value serialisation, so a sketch written here is
//! not yet unionable with one written by another engine. Changing the value
//! encoding would make every existing body non-unionable with new ones, so
//! it is a separate change.
//!
//! Sidecars written before the compact image carry the retained 64-bit
//! hashes little-endian, with theta in the `sqe.theta` property (or derived
//! from `ndv` on the oldest ones). [`looks_like_compact_theta`] tells the two
//! apart; the carry-forward code in `sqe-write` decodes both and writes only
//! the compact image.
//!
//! ## Opt-in
//!
//! Emission is gated by the table property `write.puffin.stats = 'true'`.
//! The default stays off until the consumer below clears its benchmark gate
//! (task 7.14); flipping it is a follow-up.
//!
//! ## Consumer side
//!
//! [`PuffinNdvCache`] and [`parse_ndv_properties`] read the `ndv` property
//! back from the snapshot's `StatisticsFile` blob metadata, so answering a
//! DataFusion `StatisticsRequest::DistinctCount` never fetches the Puffin
//! body. `SqeTableProvider::scan_with_args` applies them as
//! `Precision::Inexact` distinct counts; the request producer is
//! `PuffinStatisticsRequestRule` in `crates/sqe-planner/src/stats.rs`. Both
//! sit behind `query.puffin_statistics` (default false).

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
/// Re-exported so downstream crates (the coordinator's carry-forward helper)
/// can name the sketch type inside [`ColumnSketches`] without depending on
/// `datasketches` directly.
pub use datasketches::theta::{CompactThetaSketch, ThetaSketch, ThetaSketchBuilder};

use iceberg::io::FileIO;
use iceberg::puffin::{
    Blob, CompressionCodec, PuffinReader, PuffinWriter, APACHE_DATASKETCHES_THETA_V1,
};
use iceberg::spec::BlobMetadata as SpecBlobMetadata;
use iceberg::spec::{Schema as IcebergSchema, StatisticsFile};
use tracing::{debug, warn};

/// Canonicalize an f64 the way Java's `Double.doubleToLongBits` does, before
/// feeding it to a theta sketch.
///
/// datasketches 0.2 provided `ThetaSketch::update_f64`, which applied this
/// canonicalization internally "for compatibility with Java"; 0.3 removed both
/// the typed update methods and the canonicalization, leaving only the generic
/// `update<T: Hash>`. Puffin theta sketches are a persisted, cross-engine
/// statistics format, so calling `update(value)` directly -- as rustc's
/// suggestion for the removed method proposes -- would silently change the
/// hashed bytes for -0.0 and NaN, disagreeing both with other DataSketches
/// implementations and with sketches this engine wrote previously. Keep the
/// 0.2 behaviour here, where the format requirement is visible.
fn canonical_double(value: f64) -> i64 {
    if value.is_nan() {
        // Java's Double.doubleToLongBits() canonical NaN.
        0x7ff8000000000000i64
    } else {
        // -0.0 + 0.0 == +0.0 under IEEE754 roundTiesToEven, which Rust
        // guarantees, so this collapses signed zero branchlessly.
        (value + 0.0).to_bits() as i64
    }
}

/// Iceberg table property enabling Puffin NDV sidecar emission.
pub const PROP_PUFFIN_STATS: &str = "write.puffin.stats";

/// Blob property key for the estimated distinct count.
pub const PROP_NDV: &str = "ndv";

/// Blob property key for the field id (for readers that do not index on
/// `fields`).
pub const PROP_FIELD_ID: &str = "field_id";

/// Blob property key for the sketch's `theta64`, written only by the legacy
/// body layout (retained hashes without a preamble, see the module docs).
/// Compact images carry theta themselves, so new blobs omit it; readers
/// still use it to decode legacy bodies, and its presence marks a body as
/// legacy.
pub const PROP_THETA: &str = "sqe.theta";

/// Largest theta (`i64::MAX`): every hash is retained, the sketch is exact.
pub const MAX_THETA: u64 = i64::MAX as u64;

/// Serial version of the uncompressed compact theta image.
const COMPACT_SERIAL_VERSION: u8 = 3;
/// DataSketches family id of a compact theta sketch.
const THETA_FAMILY_ID: u8 = 3;
/// Read-only, compact and ordered flag bits of the image's flags byte.
const COMPACT_ORDERED_FLAGS: u8 = (1 << 1) | (1 << 3) | (1 << 4);
/// The canonical image of an empty sketch (flags add the empty bit; the
/// seed hash is zero).
const EMPTY_COMPACT_IMAGE: [u8; 8] = [1, COMPACT_SERIAL_VERSION, THETA_FAMILY_ID, 0, 0, 0x1e, 0, 0];

/// Blob property flag (`"true"`): the `ndv` value is an upper bound carried
/// from an earlier snapshot, not a fresh estimate over this snapshot's rows.
/// Set by DELETE/UPDATE row-delta carry-forward and by INSERT merges whose
/// previous body could not be decoded.
pub const PROP_NDV_UPPER_BOUND: &str = "sqe.ndv_upper_bound";

/// Blob property key naming the snapshot whose statistics this blob was
/// carried or merged from.
pub const PROP_CARRIED_FROM: &str = "sqe.carried_from_snapshot";

/// Blob property carrying the column name for human readers.
pub const PROP_COLUMN: &str = "column";

/// Snapshot-keyed cache of NDV estimates advertised in Iceberg statistics
/// metadata.
///
/// The `ndv` property is duplicated into the Iceberg `StatisticsFile` entry,
/// so answering a DataFusion statistics request does not need to fetch the
/// Puffin body. Keeping the parsed map on the snapshot-bound table provider
/// also avoids reparsing metadata when a prepared statement is planned more
/// than once.
#[derive(Debug, Default)]
pub struct PuffinNdvCache {
    by_snapshot: RwLock<HashMap<i64, Arc<HashMap<i32, usize>>>>,
    /// `(table uuid, snapshot id)` keyed entries for the process-global
    /// instance, where snapshots of different tables share one map.
    by_table_snapshot: RwLock<HashMap<(uuid::Uuid, i64), NdvByFieldId>>,
}

/// Parsed `field id -> NDV estimate` map for one snapshot.
type NdvByFieldId = Arc<HashMap<i32, usize>>;

/// Process-global NDV cache shared by every table provider (review 307).
///
/// `SqeTableProvider::try_new` used to allocate a private cache per provider,
/// and a provider is built per `table()` lookup, so "shared by clones" never
/// crossed a query boundary. Keyed by `(table uuid, snapshot id)` like the
/// snapshot statistics cache; a snapshot's statistics file is immutable, so
/// no DDL invalidation is needed.
pub static PUFFIN_NDV_CACHE: std::sync::LazyLock<PuffinNdvCache> =
    std::sync::LazyLock::new(PuffinNdvCache::default);

impl PuffinNdvCache {
    /// Return parsed field-id to NDV estimates for `snapshot_id` of the
    /// table identified by `table_uuid`. Same semantics as
    /// [`Self::for_snapshot`] with the table folded into the key.
    pub fn for_table_snapshot(
        &self,
        table_uuid: uuid::Uuid,
        snapshot_id: i64,
        statistics_file: Option<&StatisticsFile>,
    ) -> Arc<HashMap<i32, usize>> {
        let key = (table_uuid, snapshot_id);
        if let Ok(cache) = self.by_table_snapshot.read() {
            if let Some(ndv) = cache.get(&key) {
                return Arc::clone(ndv);
            }
        }

        let parsed = Arc::new(
            statistics_file
                .map(parse_ndv_properties)
                .unwrap_or_default(),
        );
        if let Ok(mut cache) = self.by_table_snapshot.write() {
            return Arc::clone(cache.entry(key).or_insert_with(|| Arc::clone(&parsed)));
        }
        parsed
    }

    /// Return parsed field-id to NDV estimates for `snapshot_id`.
    pub fn for_snapshot(
        &self,
        snapshot_id: i64,
        statistics_file: Option<&StatisticsFile>,
    ) -> Arc<HashMap<i32, usize>> {
        if let Ok(cache) = self.by_snapshot.read() {
            if let Some(ndv) = cache.get(&snapshot_id) {
                return Arc::clone(ndv);
            }
        }

        let parsed = Arc::new(
            statistics_file
                .map(parse_ndv_properties)
                .unwrap_or_default(),
        );
        if let Ok(mut cache) = self.by_snapshot.write() {
            return Arc::clone(
                cache
                    .entry(snapshot_id)
                    .or_insert_with(|| Arc::clone(&parsed)),
            );
        }
        parsed
    }
}

/// Parse standard theta-sketch NDV properties from an Iceberg statistics file.
///
/// Malformed, multi-column, stale-snapshot, and unrelated blobs are ignored.
/// A sketch estimate is inherently approximate, so callers must expose these
/// values to DataFusion as `Precision::Inexact`.
pub fn parse_ndv_properties(statistics_file: &StatisticsFile) -> HashMap<i32, usize> {
    statistics_file
        .blob_metadata
        .iter()
        .filter(|blob| {
            blob.r#type == APACHE_DATASKETCHES_THETA_V1
                && blob.snapshot_id == statistics_file.snapshot_id
                && blob.fields.len() == 1
        })
        .filter_map(|blob| {
            let field_id = *blob.fields.first()?;
            let ndv = blob.properties.get(PROP_NDV)?.parse::<usize>().ok()?;
            Some((field_id, ndv))
        })
        .collect()
}

/// Return true when the table property opts in to Puffin emission.
pub fn puffin_stats_enabled(table_properties: &HashMap<String, String>) -> bool {
    table_properties
        .get(PROP_PUFFIN_STATS)
        .map(|v| matches!(v.as_str(), "true" | "TRUE" | "True" | "1"))
        .unwrap_or(false)
}

/// Build one theta sketch per top-level column in the schema.
///
/// Per-column theta sketches keyed by Iceberg field id, in schema order:
/// `(field_id, column_name, sketch, ndv_estimate)`.
pub type ColumnSketches = Vec<(i32, String, ThetaSketch, u64)>;

/// Incremental theta-sketch builder for a write that streams its batches.
///
/// The buffered CTAS/INSERT paths hold every batch in memory and can call
/// [`build_theta_sketches`] after the fact. The streaming paths cannot: they
/// hand each batch to the Parquet writer and drop it. This accumulator sits
/// on the batch stream instead, so NDV statistics cost one bounded sketch per
/// column (k = 4096 retained hashes) rather than a second copy of the data.
///
/// Sketchable columns are decided from the first batch seen, matching the
/// batch-slice builder. Nulls are ignored.
pub struct ThetaSketchAccumulator {
    fields: Vec<(i32, String)>,
    /// `(schema column index, field id, name, sketch)`; populated lazily on
    /// the first batch so the Arrow types are known.
    sketches: Option<Vec<(usize, i32, String, ThetaSketch)>>,
}

impl std::fmt::Debug for ThetaSketchAccumulator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThetaSketchAccumulator")
            .field("columns", &self.fields.len())
            .field("initialised", &self.sketches.is_some())
            .finish()
    }
}

impl ThetaSketchAccumulator {
    /// Prepare an accumulator for the table's current schema. Batches are
    /// expected in schema column order, which is what both the CTAS SELECT
    /// and a column-reordered INSERT SELECT deliver.
    pub fn new(schema: &IcebergSchema) -> Self {
        Self {
            fields: schema
                .as_struct()
                .fields()
                .iter()
                .map(|f| (f.id, f.name.clone()))
                .collect(),
            sketches: None,
        }
    }

    /// Feed one batch. The first batch fixes which columns are sketched.
    pub fn update(&mut self, batch: &RecordBatch) {
        let sketches = self.sketches.get_or_insert_with(|| {
            self.fields
                .iter()
                .enumerate()
                .filter_map(|(col_idx, (field_id, name))| {
                    if batch.num_columns() <= col_idx {
                        return None;
                    }
                    let arrow_type = batch.column(col_idx).data_type();
                    if !is_sketchable_type(arrow_type) {
                        debug!(
                            field = %name,
                            data_type = ?arrow_type,
                            "skipping non-primitive column for theta sketch"
                        );
                        return None;
                    }
                    // datasketches 0.5: the builder is `Default` and `build`
                    // is fallible (it validates lg_k / seed). The defaults
                    // are valid, so an error here would be a library bug;
                    // skip the column rather than abort the write.
                    let sketch = match ThetaSketchBuilder::default().build() {
                        Ok(sketch) => sketch,
                        Err(e) => {
                            warn!(field = %name, error = %e, "could not build theta sketch; skipping column");
                            return None;
                        }
                    };
                    Some((col_idx, *field_id, name.clone(), sketch))
                })
                .collect()
        });
        for (col_idx, _, _, sketch) in sketches.iter_mut() {
            if *col_idx < batch.num_columns() {
                feed_column_into_sketch(sketch, batch.column(*col_idx).as_ref());
            }
        }
    }

    /// True when no batch has been fed yet; there is nothing to write.
    pub fn is_empty(&self) -> bool {
        self.sketches.is_none()
    }

    /// Finish and return the per-column sketches with their NDV estimates.
    pub fn finish(self) -> ColumnSketches {
        self.sketches
            .unwrap_or_default()
            .into_iter()
            .map(|(_, field_id, name, sketch)| {
                // estimate() returns f64; use rounded value for the `ndv` property.
                let ndv = sketch.estimate().round().max(0.0) as u64;
                (field_id, name, sketch, ndv)
            })
            .collect()
    }
}

/// Returns `(field_id, name, sketch, ndv_estimate)` tuples in schema order.
/// Columns whose Arrow type is not hashable in a meaningful way (structs,
/// lists, maps) are skipped with a warning, which matches the Java writer's
/// behaviour of only sketching primitives.
pub fn build_theta_sketches(schema: &IcebergSchema, batches: &[RecordBatch]) -> ColumnSketches {
    let mut acc = ThetaSketchAccumulator::new(schema);
    for batch in batches {
        acc.update(batch);
    }
    acc.finish()
}

/// Decide whether an Arrow type can be fed into a theta sketch.
///
/// We accept numeric, boolean, and string-like primitives. Nested and
/// binary-with-hash-mismatch types are skipped because the sketch `update`
/// contract relies on `Hash`; nested hashing would give unstable cardinality
/// across engines.
fn is_sketchable_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Date32
            | DataType::Date64
            | DataType::Time32(_)
            | DataType::Time64(_)
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
    )
}

/// Feed a single Arrow column into a theta sketch, one non-null value at a
/// time. Nulls are ignored, matching DataSketches semantics.
fn feed_column_into_sketch(sketch: &mut ThetaSketch, column: &dyn Array) {
    match column.data_type() {
        DataType::Boolean => {
            let arr = column.as_boolean();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    sketch.update(arr.value(i));
                }
            }
        }
        DataType::Int32 => {
            let arr = column.as_primitive::<arrow_array::types::Int32Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    sketch.update(arr.value(i));
                }
            }
        }
        DataType::Int64 => {
            let arr = column.as_primitive::<arrow_array::types::Int64Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    sketch.update(arr.value(i));
                }
            }
        }
        DataType::UInt64 => {
            let arr = column.as_primitive::<arrow_array::types::UInt64Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    sketch.update(arr.value(i));
                }
            }
        }
        DataType::Float64 => {
            let arr = column.as_primitive::<arrow_array::types::Float64Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    sketch.update(canonical_double(arr.value(i)));
                }
            }
        }
        DataType::Float32 => {
            let arr = column.as_primitive::<arrow_array::types::Float32Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    // datasketches 0.2 defined `update_f32(v)` as
                    // `update_f64(v as f64)`; widen first to keep the same hash.
                    sketch.update(canonical_double(f64::from(arr.value(i))));
                }
            }
        }
        DataType::Utf8 => {
            let arr = column.as_string::<i32>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    sketch.update(arr.value(i));
                }
            }
        }
        DataType::LargeUtf8 => {
            let arr = column.as_string::<i64>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    sketch.update(arr.value(i));
                }
            }
        }
        // DataFusion 55 reads Parquet strings as Utf8View by default
        // (`schema_force_view_types`), so CTAS/INSERT SELECT batches carry
        // this type, not Utf8. Same bytes, same hash.
        DataType::Utf8View => {
            let arr = column.as_string_view();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    sketch.update(arr.value(i));
                }
            }
        }
        DataType::Int8 => feed_primitive::<arrow_array::types::Int8Type>(sketch, column),
        DataType::Int16 => feed_primitive::<arrow_array::types::Int16Type>(sketch, column),
        DataType::UInt8 => feed_primitive::<arrow_array::types::UInt8Type>(sketch, column),
        DataType::UInt16 => feed_primitive::<arrow_array::types::UInt16Type>(sketch, column),
        DataType::UInt32 => feed_primitive::<arrow_array::types::UInt32Type>(sketch, column),
        DataType::Date32 => feed_primitive::<arrow_array::types::Date32Type>(sketch, column),
        DataType::Date64 => feed_primitive::<arrow_array::types::Date64Type>(sketch, column),
        DataType::Time32(TimeUnit::Second) => {
            feed_primitive::<arrow_array::types::Time32SecondType>(sketch, column)
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            feed_primitive::<arrow_array::types::Time32MillisecondType>(sketch, column)
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            feed_primitive::<arrow_array::types::Time64MicrosecondType>(sketch, column)
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            feed_primitive::<arrow_array::types::Time64NanosecondType>(sketch, column)
        }
        // Decimals hash their unscaled integer representation. TPC-H/TPC-DS
        // money columns are Decimal128 and used to fall through to the
        // "missing handler" warning on every batch.
        DataType::Decimal128(_, _) => {
            feed_primitive::<arrow_array::types::Decimal128Type>(sketch, column)
        }
        DataType::Decimal256(_, _) => {
            let arr = column.as_primitive::<arrow_array::types::Decimal256Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    sketch.update(arr.value(i).to_le_bytes());
                }
            }
        }
        DataType::Timestamp(_, _) => {
            // All timestamp variants store an i64 internally. Cast via the
            // downcast helpers for the microsecond unit since Iceberg stores
            // timestamps at microsecond precision; other units are covered by
            // the generic primitive path below.
            if let Some(arr) = column
                .as_any()
                .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
            {
                for i in 0..arr.len() {
                    if arr.is_valid(i) {
                        sketch.update(arr.value(i));
                    }
                }
            } else if let Some(arr) = column
                .as_any()
                .downcast_ref::<arrow_array::TimestampNanosecondArray>()
            {
                for i in 0..arr.len() {
                    if arr.is_valid(i) {
                        sketch.update(arr.value(i));
                    }
                }
            } else if let Some(arr) = column
                .as_any()
                .downcast_ref::<arrow_array::TimestampMillisecondArray>()
            {
                for i in 0..arr.len() {
                    if arr.is_valid(i) {
                        sketch.update(arr.value(i));
                    }
                }
            } else if let Some(arr) = column
                .as_any()
                .downcast_ref::<arrow_array::TimestampSecondArray>()
            {
                for i in 0..arr.len() {
                    if arr.is_valid(i) {
                        sketch.update(arr.value(i));
                    }
                }
            }
        }
        other => {
            // Types classified as sketchable above that we have not wired a
            // fast-path for yet. Unreachable in practice: is_sketchable_type
            // is the single source of truth. Warn so a gap surfaces during
            // testing rather than silently ignoring data.
            warn!(data_type = ?other, "theta sketch missing type handler; column skipped");
        }
    }
}

/// Feed every non-null value of a primitive column whose native type hashes
/// directly (integers, dates, times, `i128` decimals).
fn feed_primitive<T>(sketch: &mut ThetaSketch, column: &dyn Array)
where
    T: arrow_array::ArrowPrimitiveType,
    T::Native: std::hash::Hash,
{
    let arr = column.as_primitive::<T>();
    for i in 0..arr.len() {
        if arr.is_valid(i) {
            sketch.update(arr.value(i));
        }
    }
}

/// Serialise a theta sketch into a Puffin blob body: the DataSketches
/// compact image, ordered and uncompressed (see the module docs).
pub fn serialise_theta_body(sketch: &ThetaSketch) -> Vec<u8> {
    sketch.compact(true).serialize()
}

/// Seed hash of the default update seed, which every sketch here uses.
fn default_seed_hash() -> u16 {
    static SEED_HASH: std::sync::LazyLock<u16> = std::sync::LazyLock::new(|| {
        ThetaSketchBuilder::default()
            .build()
            .map(|s| s.seed_hash())
            .unwrap_or_default()
    });
    *SEED_HASH
}

/// Write the compact image of a sketch held as `theta` plus its retained
/// hashes, for sketches built outside `datasketches` (a carry-forward
/// union): the crate has no public constructor from those parts.
///
/// `hashes` must be ascending, distinct and each in `1..theta`. The bytes
/// equal `CompactThetaSketch::serialize` of the same sketch (pinned by
/// tests). With no hashes and `theta == MAX_THETA` the sketch is empty;
/// with no hashes and a lower theta it is a non-empty sketch in estimation
/// mode that retained nothing.
pub fn encode_compact_theta(theta: u64, hashes: &[u64]) -> Vec<u8> {
    debug_assert!(hashes.windows(2).all(|w| w[0] < w[1]));
    debug_assert!(hashes.iter().all(|h| *h > 0 && *h < theta));
    let estimation = theta < MAX_THETA;
    if hashes.is_empty() && !estimation {
        return EMPTY_COMPACT_IMAGE.to_vec();
    }
    let pre_longs: u8 = if estimation {
        3
    } else if hashes.len() == 1 {
        1
    } else {
        2
    };
    let mut out = Vec::with_capacity((usize::from(pre_longs) + hashes.len()) * 8);
    out.extend_from_slice(&[pre_longs, COMPACT_SERIAL_VERSION, THETA_FAMILY_ID, 0, 0]);
    out.push(COMPACT_ORDERED_FLAGS);
    out.extend_from_slice(&default_seed_hash().to_le_bytes());
    if pre_longs > 1 {
        let count = u32::try_from(hashes.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&count.to_le_bytes());
        out.extend_from_slice(&[0; 4]);
    }
    if estimation {
        out.extend_from_slice(&theta.to_le_bytes());
    }
    for h in hashes {
        out.extend_from_slice(&h.to_le_bytes());
    }
    out
}

/// Whether `body` starts with a DataSketches theta preamble: preamble longs
/// 1-3, serial version 1-4, family id 3. A legacy body (raw hashes) can
/// match only by chance, so callers check [`PROP_THETA`] first, which every
/// legacy body written since that property existed carries.
pub fn looks_like_compact_theta(body: &[u8]) -> bool {
    body.len() >= 8
        && (1..=3).contains(&body[0])
        && (1..=4).contains(&body[1])
        && body[2] == THETA_FAMILY_ID
}

/// Decode a compact theta image (any serial version `datasketches` reads,
/// including other implementations' images) into theta and its retained
/// hashes. `None` when the image is malformed or uses another seed.
pub fn decode_compact_theta(body: &[u8]) -> Option<(u64, Vec<u64>)> {
    let sketch = CompactThetaSketch::deserialize(body).ok()?;
    Some((sketch.theta64(), sketch.iter().map(|e| e.hash()).collect()))
}

/// Write a Puffin sidecar containing one theta blob per column of the
/// supplied batches and return the on-disk descriptor.
///
/// `base_dir` is the directory (e.g. `s3://bucket/ns/table/metadata`) where
/// the file should land; the caller is responsible for passing a location
/// that the catalog accepts as a sibling of the current metadata file.
pub async fn write_puffin_sidecar(
    file_io: &FileIO,
    base_dir: &str,
    schema: &IcebergSchema,
    batches: &[RecordBatch],
    snapshot_id: i64,
    sequence_number: i64,
) -> iceberg::Result<StatisticsFile> {
    let sketches = build_theta_sketches(schema, batches);
    write_puffin_sidecar_from_sketches(file_io, base_dir, &sketches, snapshot_id, sequence_number)
        .await
}

/// Write a Puffin sidecar from already-built sketches (the streaming write
/// paths accumulate them with [`ThetaSketchAccumulator`] while batches flow
/// to the Parquet writer). See [`write_puffin_sidecar`] for the layout.
pub async fn write_puffin_sidecar_from_sketches(
    file_io: &FileIO,
    base_dir: &str,
    sketches: &ColumnSketches,
    snapshot_id: i64,
    sequence_number: i64,
) -> iceberg::Result<StatisticsFile> {
    let blobs = sketches_to_blobs(sketches);
    write_puffin_sidecar_from_blobs(file_io, base_dir, &blobs, snapshot_id, sequence_number).await
}

/// One per-column NDV blob, decoupled from the live `ThetaSketch` so a
/// sidecar can be rebuilt from a previous snapshot's file (carry-forward
/// after compaction, union after INSERT, upper bound after DELETE) without
/// re-scanning data. `properties` carries anything beyond the standard
/// `ndv` / `field_id` / `column` keys, which the writer always sets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NdvBlob {
    pub field_id: i32,
    pub name: String,
    /// Serialised body: the compact image of [`serialise_theta_body`], or a
    /// legacy body read back from an older sidecar (see the module docs).
    pub body: Vec<u8>,
    pub ndv: u64,
    pub properties: HashMap<String, String>,
}

impl NdvBlob {
    /// Build a blob from a live sketch. The compact image carries theta, so
    /// no extra property is needed to decode it later.
    pub fn from_sketch(field_id: i32, name: &str, sketch: &ThetaSketch, ndv: u64) -> Self {
        Self {
            field_id,
            name: name.to_string(),
            body: serialise_theta_body(sketch),
            ndv,
            properties: HashMap::new(),
        }
    }

    /// Full property map as written to the Puffin footer and mirrored into
    /// the Iceberg `StatisticsFile` blob metadata.
    fn full_properties(&self) -> HashMap<String, String> {
        let mut props = self.properties.clone();
        props.insert(PROP_NDV.to_string(), self.ndv.to_string());
        props.insert(PROP_FIELD_ID.to_string(), self.field_id.to_string());
        props.insert(PROP_COLUMN.to_string(), self.name.clone());
        props
    }
}

/// Convert freshly built sketches into writable blobs.
pub fn sketches_to_blobs(sketches: &ColumnSketches) -> Vec<NdvBlob> {
    sketches
        .iter()
        .map(|(field_id, name, sketch, ndv)| NdvBlob::from_sketch(*field_id, name, sketch, *ndv))
        .collect()
}

/// Write a Puffin sidecar from pre-built blobs. This is the single writer
/// every emission path ends in; see [`write_puffin_sidecar`] for the layout.
pub async fn write_puffin_sidecar_from_blobs(
    file_io: &FileIO,
    base_dir: &str,
    blobs: &[NdvBlob],
    snapshot_id: i64,
    sequence_number: i64,
) -> iceberg::Result<StatisticsFile> {
    let uuid = uuid::Uuid::new_v4();
    let sidecar_path = format!("{base_dir}/{snapshot_id}-{uuid}.stats");

    let output_file = file_io.new_output(&sidecar_path)?;
    let mut writer = PuffinWriter::new(&output_file, HashMap::new(), false).await?;

    let mut blob_metadata_specs: Vec<SpecBlobMetadata> = Vec::with_capacity(blobs.len());

    for ndv_blob in blobs {
        let props = ndv_blob.full_properties();
        let blob = Blob::builder()
            .r#type(APACHE_DATASKETCHES_THETA_V1.to_string())
            .fields(vec![ndv_blob.field_id])
            .snapshot_id(snapshot_id)
            .sequence_number(sequence_number)
            .data(ndv_blob.body.clone())
            .properties(props.clone())
            .build();

        writer.add(blob, CompressionCodec::None).await?;

        blob_metadata_specs.push(SpecBlobMetadata {
            r#type: APACHE_DATASKETCHES_THETA_V1.to_string(),
            snapshot_id,
            sequence_number,
            fields: vec![ndv_blob.field_id],
            properties: props,
        });
    }

    let result = writer.close_with_metadata().await?;
    debug!(
        path = %sidecar_path,
        blob_count = blobs.len(),
        size = result.file_size_in_bytes,
        "wrote Puffin NDV sidecar"
    );

    Ok(StatisticsFile {
        snapshot_id,
        statistics_path: sidecar_path,
        file_size_in_bytes: result.file_size_in_bytes as i64,
        // The Puffin footer size is the last 4 bytes' length field; we do not
        // surface it back from the writer. Reading the file can recompute it.
        // Setting 0 is valid per the Iceberg REST spec, which treats missing
        // values as unknown.
        file_footer_size_in_bytes: 0,
        key_metadata: None,
        blob_metadata: blob_metadata_specs,
    })
}

/// Read every single-field theta blob of an existing sidecar back into
/// [`NdvBlob`]s (body included), so a later snapshot can carry or union them.
///
/// Blobs of other types, multi-field blobs, and blobs without a parsable
/// `ndv` property are skipped. Any I/O or footer error propagates: the caller
/// decides whether to fall back to the metadata-only `ndv` values.
pub async fn read_ndv_blobs(
    file_io: &FileIO,
    statistics_file: &StatisticsFile,
) -> iceberg::Result<Vec<NdvBlob>> {
    let input = file_io.new_input(&statistics_file.statistics_path)?;
    let reader = PuffinReader::new(input).await?;
    let file_metadata = reader.file_metadata().await?;
    let mut out = Vec::new();
    for meta in file_metadata.blobs() {
        if meta.blob_type() != APACHE_DATASKETCHES_THETA_V1 || meta.fields().len() != 1 {
            continue;
        }
        let Some(ndv) = meta
            .properties()
            .get(PROP_NDV)
            .and_then(|v| v.parse::<u64>().ok())
        else {
            continue;
        };
        let blob = reader.blob(meta).await?;
        let field_id = meta.fields()[0];
        let mut properties = blob.properties().clone();
        properties.remove(PROP_NDV);
        properties.remove(PROP_FIELD_ID);
        let name = properties.remove(PROP_COLUMN).unwrap_or_default();
        out.push(NdvBlob {
            field_id,
            name,
            body: blob.data().to_vec(),
            ndv,
            properties,
        });
    }
    Ok(out)
}

/// Metadata-only fallback for [`read_ndv_blobs`]: rebuild blobs from the
/// `ndv` properties mirrored into the Iceberg `StatisticsFile`, with empty
/// bodies. Used when the sidecar object itself cannot be read; the caller
/// is expected to flag the result as an upper bound.
pub fn ndv_blobs_from_metadata(statistics_file: &StatisticsFile) -> Vec<NdvBlob> {
    statistics_file
        .blob_metadata
        .iter()
        .filter(|blob| blob.r#type == APACHE_DATASKETCHES_THETA_V1 && blob.fields.len() == 1)
        .filter_map(|blob| {
            let ndv = blob.properties.get(PROP_NDV)?.parse::<u64>().ok()?;
            let mut properties = blob.properties.clone();
            properties.remove(PROP_NDV);
            properties.remove(PROP_FIELD_ID);
            let name = properties.remove(PROP_COLUMN).unwrap_or_default();
            Some(NdvBlob {
                field_id: blob.fields[0],
                name,
                body: Vec::new(),
                ndv,
                properties,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    /// Puffin theta sketches are a persisted, cross-engine format, so the f64
    /// canonicalization must match Java's `Double.doubleToLongBits` exactly.
    /// datasketches 0.3 dropped the `update_f64` that used to do this, so the
    /// behaviour now lives in this crate and needs pinning.
    #[test]
    fn canonical_double_matches_java_bits() {
        // Signed zero collapses: -0.0 and 0.0 must hash identically, or a
        // column containing both would over-count distinct values.
        assert_eq!(super::canonical_double(-0.0), super::canonical_double(0.0));
        assert_eq!(super::canonical_double(0.0), 0i64);

        // All NaNs map to Java's single canonical NaN bit pattern.
        assert_eq!(super::canonical_double(f64::NAN), 0x7ff8000000000000i64);
        assert_eq!(super::canonical_double(-f64::NAN), 0x7ff8000000000000i64);

        // Ordinary values are raw IEEE754 bits, reinterpreted as i64.
        assert_eq!(super::canonical_double(1.0), 1.0f64.to_bits() as i64);
        assert_eq!(super::canonical_double(-2.5), (-2.5f64).to_bits() as i64);
    }

    /// datasketches 0.2 defined `update_f32(v)` as `update_f64(v as f64)`, so
    /// widening before canonicalization is what preserves existing sketches.
    #[test]
    fn f32_widens_before_canonicalization() {
        assert_eq!(
            super::canonical_double(f64::from(1.5f32)),
            super::canonical_double(1.5f64)
        );
        assert_eq!(
            super::canonical_double(f64::from(-0.0f32)),
            super::canonical_double(0.0f64)
        );
    }

    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
    use iceberg::spec::{NestedField, PrimitiveType, Schema as IcebergSchema, Type};
    use tempfile::TempDir;

    use super::*;

    fn statistics_file_with_blobs(blob_metadata: Vec<SpecBlobMetadata>) -> StatisticsFile {
        StatisticsFile {
            snapshot_id: 42,
            statistics_path: "memory://table/metadata/42.stats".to_string(),
            file_size_in_bytes: 100,
            file_footer_size_in_bytes: 50,
            key_metadata: None,
            blob_metadata,
        }
    }

    #[test]
    fn parses_only_valid_single_field_theta_ndv_properties() {
        let blob = |kind: &str, snapshot_id: i64, fields: Vec<i32>, ndv: &str| SpecBlobMetadata {
            r#type: kind.to_string(),
            snapshot_id,
            sequence_number: 1,
            fields,
            properties: HashMap::from([(PROP_NDV.to_string(), ndv.to_string())]),
        };
        let file = statistics_file_with_blobs(vec![
            blob(APACHE_DATASKETCHES_THETA_V1, 42, vec![7], "123"),
            blob(APACHE_DATASKETCHES_THETA_V1, 41, vec![8], "456"),
            blob(APACHE_DATASKETCHES_THETA_V1, 42, vec![9, 10], "2"),
            blob("other-sketch", 42, vec![11], "3"),
            blob(APACHE_DATASKETCHES_THETA_V1, 42, vec![12], "invalid"),
        ]);

        assert_eq!(parse_ndv_properties(&file), HashMap::from([(7, 123)]));
    }

    #[test]
    fn caches_parsed_ndv_by_snapshot() {
        let cache = PuffinNdvCache::default();
        let first = statistics_file_with_blobs(vec![SpecBlobMetadata {
            r#type: APACHE_DATASKETCHES_THETA_V1.to_string(),
            snapshot_id: 42,
            sequence_number: 1,
            fields: vec![7],
            properties: HashMap::from([(PROP_NDV.to_string(), "123".to_string())]),
        }]);
        let changed = statistics_file_with_blobs(vec![]);

        assert_eq!(cache.for_snapshot(42, Some(&first)).get(&7), Some(&123));
        assert_eq!(cache.for_snapshot(42, Some(&changed)).get(&7), Some(&123));
        assert!(cache.for_snapshot(43, None).is_empty());
    }

    fn schema_id_name() -> IcebergSchema {
        IcebergSchema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()
            .expect("schema")
    }

    fn sample_batch(ids: Vec<i64>, names: Vec<&str>) -> RecordBatch {
        let arrow_schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", ArrowDataType::Int64, false),
            Field::new("name", ArrowDataType::Utf8, false),
        ]));
        let id_array = Arc::new(Int64Array::from(ids));
        let name_array = Arc::new(StringArray::from(names));
        RecordBatch::try_new(arrow_schema, vec![id_array, name_array]).unwrap()
    }

    #[test]
    fn puffin_stats_enabled_reads_table_property() {
        let mut on = HashMap::new();
        on.insert(PROP_PUFFIN_STATS.to_string(), "true".to_string());
        assert!(puffin_stats_enabled(&on));

        let mut off = HashMap::new();
        off.insert(PROP_PUFFIN_STATS.to_string(), "false".to_string());
        assert!(!puffin_stats_enabled(&off));

        let empty = HashMap::new();
        assert!(!puffin_stats_enabled(&empty));
    }

    /// The streaming write paths feed batches one at a time; the estimate must
    /// not depend on how the rows were chunked.
    #[test]
    fn accumulator_over_split_batches_matches_single_batch() {
        let schema = schema_id_name();
        let whole = sample_batch(vec![1, 2, 3, 1, 2, 4], vec!["a", "b", "c", "a", "b", "d"]);
        let expected = build_theta_sketches(&schema, &[whole]);

        let mut acc = ThetaSketchAccumulator::new(&schema);
        assert!(acc.is_empty());
        acc.update(&sample_batch(vec![1, 2], vec!["a", "b"]));
        acc.update(&sample_batch(vec![3, 1], vec!["c", "a"]));
        acc.update(&sample_batch(vec![2, 4], vec!["b", "d"]));
        assert!(!acc.is_empty());
        let got = acc.finish();

        assert_eq!(got.len(), expected.len());
        for (g, e) in got.iter().zip(expected.iter()) {
            assert_eq!(g.0, e.0, "field id");
            assert_eq!(g.1, e.1, "name");
            assert_eq!(g.3, e.3, "ndv for {}", g.1);
            assert_eq!(g.3, 4);
        }
    }

    /// Every type `is_sketchable_type` admits must have a feeding handler.
    /// Before this test, Decimal128 and Date32 were admitted but unhandled,
    /// so TPC-H money and date columns shipped `ndv = 0` and a WARN per batch;
    /// Utf8View (what DataFusion 55 reads Parquet strings as) was not admitted
    /// at all, so string columns had no blob.
    #[test]
    fn every_sketchable_type_yields_an_estimate() {
        use arrow_array::{
            Date32Array, Decimal128Array, Int16Array, StringViewArray, Time64MicrosecondArray,
            TimestampSecondArray, UInt32Array,
        };
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("i16", Arc::new(Int16Array::from(vec![1, 2, 1]))),
            ("u32", Arc::new(UInt32Array::from(vec![7, 8, 7]))),
            ("d32", Arc::new(Date32Array::from(vec![10, 11, 10]))),
            (
                "dec",
                Arc::new(
                    Decimal128Array::from(vec![100, 200, 100])
                        .with_precision_and_scale(15, 2)
                        .unwrap(),
                ),
            ),
            ("sv", Arc::new(StringViewArray::from(vec!["a", "b", "a"]))),
            ("t64", Arc::new(Time64MicrosecondArray::from(vec![1, 2, 1]))),
            ("ts", Arc::new(TimestampSecondArray::from(vec![5, 6, 5]))),
        ];
        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, arr)| Field::new(*name, arr.data_type().clone(), false))
            .collect();
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(fields)),
            columns.iter().map(|(_, a)| Arc::clone(a)).collect(),
        )
        .unwrap();
        let iceberg_fields: Vec<_> = columns
            .iter()
            .enumerate()
            .map(|(i, (name, _))| {
                NestedField::required(i as i32 + 1, *name, Type::Primitive(PrimitiveType::Long))
                    .into()
            })
            .collect();
        let schema = IcebergSchema::builder()
            .with_fields(iceberg_fields)
            .build()
            .unwrap();

        let sketches = build_theta_sketches(&schema, &[batch]);
        assert_eq!(sketches.len(), columns.len(), "every column sketched");
        for (_, name, _, ndv) in &sketches {
            assert_eq!(*ndv, 2, "ndv for {name}");
        }
    }

    /// An accumulator that never saw a batch yields nothing to write.
    #[test]
    fn accumulator_without_batches_finishes_empty() {
        let acc = ThetaSketchAccumulator::new(&schema_id_name());
        assert!(acc.is_empty());
        assert!(acc.finish().is_empty());
    }

    #[test]
    fn build_theta_sketches_emits_one_per_column() {
        let schema = schema_id_name();
        let batch = sample_batch(vec![1, 2, 3, 1, 2], vec!["a", "b", "c", "a", "b"]);
        let sketches = build_theta_sketches(&schema, &[batch]);
        assert_eq!(sketches.len(), 2);
        // id has 3 distinct values
        assert_eq!(sketches[0].0, 1); // field id
        assert_eq!(sketches[0].1, "id");
        assert_eq!(sketches[0].3, 3);
        // name has 3 distinct values
        assert_eq!(sketches[1].0, 2);
        assert_eq!(sketches[1].1, "name");
        assert_eq!(sketches[1].3, 3);
    }

    fn sketch_of(range: std::ops::Range<u64>) -> ThetaSketch {
        let mut s = ThetaSketchBuilder::default()
            .build()
            .expect("default theta sketch parameters are valid");
        for v in range {
            s.update(v);
        }
        s
    }

    #[test]
    fn serialise_theta_body_is_the_compact_image() {
        let schema = schema_id_name();
        let batch = sample_batch(vec![1, 2, 3], vec!["a", "b", "c"]);
        let sketches = build_theta_sketches(&schema, &[batch]);
        let (_, _, sk, _) = &sketches[0];
        let body = serialise_theta_body(sk);
        // Exact mode, three entries: two preamble longs plus one per hash.
        assert_eq!(body.len(), (2 + sk.num_retained()) * 8);
        assert!(looks_like_compact_theta(&body));
        let parsed = CompactThetaSketch::deserialize(&body).expect("parses as compact");
        assert_eq!(parsed.num_retained(), 3);
        assert_eq!(parsed.estimate(), sk.estimate());
    }

    #[test]
    fn empty_sketch_body_is_the_canonical_empty_image() {
        let body = serialise_theta_body(&sketch_of(0..0));
        assert_eq!(body, vec![1, 3, 3, 0, 0, 0x1e, 0, 0]);
        assert_eq!(encode_compact_theta(MAX_THETA, &[]), body);
    }

    #[test]
    fn encode_compact_theta_matches_the_library_in_every_shape() {
        // Empty, single exact entry, exact, estimation mode.
        for range in [0..0, 0..1, 0..100, 0..100_000] {
            let live = sketch_of(range.clone());
            let compact = live.compact(true);
            let hashes: Vec<u64> = compact.iter().map(|e| e.hash()).collect();
            let ours = encode_compact_theta(compact.theta64(), &hashes);
            assert_eq!(ours, compact.serialize(), "range {range:?}");
            let back = CompactThetaSketch::deserialize(&ours).expect("parses");
            assert_eq!(back.estimate(), live.estimate(), "range {range:?}");
        }
    }

    #[test]
    fn estimation_mode_with_no_retained_hashes_is_not_the_empty_image() {
        let body = encode_compact_theta(MAX_THETA / 2, &[]);
        assert_ne!(body, EMPTY_COMPACT_IMAGE.to_vec());
        let (theta, hashes) = decode_compact_theta(&body).expect("parses");
        assert_eq!((theta, hashes.len()), (MAX_THETA / 2, 0));
    }

    #[test]
    fn decode_compact_theta_rejects_malformed_images() {
        let mut body = serialise_theta_body(&sketch_of(0..10));
        body.truncate(20);
        assert!(looks_like_compact_theta(&body));
        assert!(decode_compact_theta(&body).is_none());
        assert!(!looks_like_compact_theta(&[0u8; 8]));
    }

    #[tokio::test]
    async fn write_puffin_sidecar_emits_file_with_blobs_per_column() {
        let temp = TempDir::new().unwrap();
        let base_dir = temp.path().to_string_lossy().to_string();

        let file_io = iceberg::io::FileIO::new_with_fs();
        let schema = schema_id_name();
        let batch = sample_batch(vec![1, 2, 3, 4], vec!["a", "b", "c", "d"]);

        let stats = write_puffin_sidecar(&file_io, &base_dir, &schema, &[batch], 1, 1)
            .await
            .expect("write puffin");

        assert_eq!(stats.snapshot_id, 1);
        assert!(stats.file_size_in_bytes > 0);
        assert_eq!(
            stats.blob_metadata.len(),
            2,
            "one blob per primitive column"
        );

        let id_meta = stats
            .blob_metadata
            .iter()
            .find(|m| m.fields == vec![1])
            .expect("id blob");
        assert_eq!(id_meta.r#type, APACHE_DATASKETCHES_THETA_V1);
        assert_eq!(id_meta.properties.get(PROP_NDV), Some(&"4".to_string()));
    }

    #[tokio::test]
    async fn read_ndv_blobs_round_trips_body_and_properties() {
        let temp = TempDir::new().unwrap();
        let base_dir = temp.path().to_string_lossy().to_string();
        let file_io = iceberg::io::FileIO::new_with_fs();
        let schema = schema_id_name();
        let batch = sample_batch(vec![1, 2, 3, 4], vec!["a", "b", "c", "d"]);
        let sketches = build_theta_sketches(&schema, &[batch]);
        let written = sketches_to_blobs(&sketches);

        let stats = write_puffin_sidecar_from_blobs(&file_io, &base_dir, &written, 7, 3)
            .await
            .expect("write puffin");

        let read_back = read_ndv_blobs(&file_io, &stats).await.expect("read puffin");
        assert_eq!(read_back.len(), written.len());
        for (w, r) in written.iter().zip(read_back.iter()) {
            assert_eq!(w.field_id, r.field_id);
            assert_eq!(w.name, r.name);
            assert_eq!(w.ndv, r.ndv);
            assert_eq!(w.body, r.body, "body bytes survive the round trip");
            assert!(
                !r.properties.contains_key(PROP_THETA),
                "compact bodies carry theta themselves"
            );
            assert!(
                !r.properties.contains_key(PROP_NDV) && !r.properties.contains_key(PROP_COLUMN),
                "standard keys are lifted into the struct fields, not duplicated"
            );
        }

        // Metadata-only fallback agrees on field ids and ndv, with empty bodies.
        let from_meta = ndv_blobs_from_metadata(&stats);
        assert_eq!(from_meta.len(), written.len());
        for (w, m) in written.iter().zip(from_meta.iter()) {
            assert_eq!((w.field_id, w.ndv), (m.field_id, m.ndv));
            assert!(m.body.is_empty());
        }
    }

    #[tokio::test]
    async fn ndv_estimate_within_five_percent_of_one_million() {
        // Task 7.9: sketch NDV within 5% of true count on 1M distinct values.
        let schema = IcebergSchema::builder()
            .with_fields(vec![NestedField::required(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            )
            .into()])
            .build()
            .unwrap();

        let mut ids: Vec<i64> = Vec::with_capacity(1_000_000);
        for i in 0..1_000_000i64 {
            ids.push(i);
        }
        let arrow_schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            ArrowDataType::Int64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(arrow_schema, vec![Arc::new(Int64Array::from(ids)) as _]).unwrap();

        let sketches = build_theta_sketches(&schema, &[batch]);
        let (_, _, _, ndv) = sketches[0];
        let err = (ndv as f64 - 1_000_000.0).abs() / 1_000_000.0;
        assert!(
            err < 0.05,
            "theta sketch NDV {ndv} differs from 1M by {:.2}%",
            err * 100.0
        );
    }
}
