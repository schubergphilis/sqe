//! Trino-compatible functions that DataFusion is missing or mis-resolves (#356).
//!
//! - `count_if(pred)`: aggregate that counts TRUE rows (ignores false + NULL).
//! - `element_at(array|map, k)`: DataFusion binds `element_at` to `map_extract`,
//!   which errors on arrays. This registers a type-dispatching UDF: 1-based
//!   array indexing (negative from the end, out-of-bounds -> NULL) and, on a
//!   map, DataFusion's semantics: a list holding the value (`[]` for an absent
//!   key). `trino_element_at` is the same function with Trino's map semantics,
//!   the value itself (NULL for an absent key). The Trino front door renames
//!   `element_at` to it, so each protocol keeps its own semantics.
//! - `contains(array, x)`: DataFusion's `contains` is the string function.
//!   This overrides it to dispatch: array membership (three-valued, NULL when
//!   the element is absent but the array holds a NULL) and the original string
//!   `contains` behaviour is preserved.
//! - `cosine_similarity(array, array)`: Trino's vector similarity (#907),
//!   `dot(a, b) / (|a| * |b|)`. DataFusion has only `cosine_distance`.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, ListArray, MapArray, StringArray};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result as DFResult, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, ColumnarValue, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;

/// Register the functions defined in this module.
pub fn register_coverage_fns(ctx: &SessionContext) {
    ctx.register_udaf(AggregateUDF::from(CountIf::new()));
    ctx.register_udf(ScalarUDF::from(ElementAt { trino: false }));
    ctx.register_udf(ScalarUDF::from(ElementAt { trino: true }));
    ctx.register_udf(ScalarUDF::from(Contains));
    ctx.register_udf(ScalarUDF::from(CosineSimilarity::default()));
    // Trino semantics: DataFusion's `cosine_distance` returns a small non-zero
    // value for identical vectors; this one is exactly `1 - cosine_similarity`.
    ctx.register_udf(ScalarUDF::from(CosineSimilarity {
        distance: Default::default(),
        as_distance: true,
    }));
    // Trino's `euclidean_distance` is DataFusion's `array_distance`.
    ctx.register_udf(
        ScalarUDF::from(datafusion::functions_nested::distance::ArrayDistance::new())
            .with_aliases(["euclidean_distance"]),
    );
}

// ─── count_if(pred) ──────────────────────────────────────────────────────────

/// `count_if(x)` counts the rows where `x` is TRUE. false and NULL are ignored,
/// matching Trino. `AggregateUDFImpl` requires `Debug + Eq + Hash`; `count_if`
/// carries no distinguishing state, so all instances are equal.
struct CountIf {
    signature: Signature,
}

impl std::fmt::Debug for CountIf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CountIf")
    }
}
impl PartialEq for CountIf {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}
impl Eq for CountIf {}
impl std::hash::Hash for CountIf {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        "count_if".hash(state);
    }
}

impl CountIf {
    fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Boolean], Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for CountIf {
    fn name(&self) -> &str {
        "count_if"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Int64)
    }
    fn accumulator(&self, _acc_args: AccumulatorArgs) -> DFResult<Box<dyn Accumulator>> {
        Ok(Box::new(CountIfAccumulator { count: 0 }))
    }
    fn state_fields(&self, args: StateFieldsArgs) -> DFResult<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format!("{}[count]", args.name),
            DataType::Int64,
            false,
        ))])
    }
}

#[derive(Debug)]
struct CountIfAccumulator {
    count: i64,
}

impl Accumulator for CountIfAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> DFResult<()> {
        let arr = values[0]
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| DataFusionError::Plan("count_if: arg is not Boolean".into()))?;
        // Only TRUE increments; false and NULL are skipped.
        self.count += arr.iter().filter(|v| *v == Some(true)).count() as i64;
        Ok(())
    }
    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        Ok(ScalarValue::Int64(Some(self.count)))
    }
    fn size(&self) -> usize {
        std::mem::size_of_val(self)
    }
    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Int64(Some(self.count))])
    }
    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        let arr = states[0]
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| DataFusionError::Plan("count_if: state is not Int64".into()))?;
        for v in arr.iter().flatten() {
            self.count += v;
        }
        Ok(())
    }
}

// ─── element_at(array|map, k) ────────────────────────────────────────────────

/// Name of the Trino-semantics variant. The same string as
/// `sqe_core::TRINO_ELEMENT_AT`, which the Trino front door renames to; this
/// crate does not depend on sqe-core, so a test pins the two together.
pub const TRINO_ELEMENT_AT: &str = "trino_element_at";

/// `element_at` on arrays (both modes) and maps. On a map, `trino` returns
/// the value (NULL for an absent key); otherwise it returns DataFusion's
/// `map_extract` shape, a list holding the value (`[]` for an absent key,
/// NULL for a NULL map). The return type differs, so the two cannot be one
/// function switched by session config: return types are resolved without it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ElementAt {
    trino: bool,
}

impl ScalarUDFImpl for ElementAt {
    fn name(&self) -> &str {
        if self.trino {
            TRINO_ELEMENT_AT
        } else {
            "element_at"
        }
    }
    fn signature(&self) -> &Signature {
        static SIG: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| Signature::any(2, Volatility::Immutable));
        &SIG
    }
    fn return_type(&self, args: &[DataType]) -> DFResult<DataType> {
        match args.first() {
            Some(DataType::List(field)) | Some(DataType::LargeList(field)) => {
                Ok(field.data_type().clone())
            }
            Some(DataType::Map(entries, _)) => match entries.data_type() {
                // Map's entries is Struct([key, value]).
                DataType::Struct(fields) if fields.len() == 2 => {
                    let value = fields[1].data_type().clone();
                    if self.trino {
                        Ok(value)
                    } else {
                        Ok(DataType::List(Arc::new(Field::new_list_field(value, true))))
                    }
                }
                other => Err(DataFusionError::Plan(format!(
                    "element_at: unexpected map entry type {other:?}"
                ))),
            },
            other => Err(DataFusionError::Plan(format!(
                "element_at: first argument must be an array or map, got {other:?}"
            ))),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let rows = args.number_rows;
        let container = args.args[0].to_array(rows)?;
        let keys = args.args[1].to_array(rows)?;

        if let Some(list) = container.as_any().downcast_ref::<ListArray>() {
            let offsets = list.value_offsets();
            let values = list.values();
            // Trino coerces an `integer` index to `bigint`; integer literals
            // are `integer` since the literal-typing change.
            if !keys.data_type().is_integer() && !keys.data_type().is_null() {
                return Err(DataFusionError::Plan(
                    "element_at: array index must be an integer".into(),
                ));
            }
            let keys = arrow::compute::cast(&keys, &DataType::Int64)?;
            let idx = keys.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                DataFusionError::Plan("element_at: array index must be bigint".into())
            })?;
            let mut take_idx: Vec<Option<i64>> = Vec::with_capacity(rows);
            for i in 0..rows {
                if list.is_null(i) || idx.is_null(i) {
                    take_idx.push(None);
                    continue;
                }
                let start = offsets[i] as i64;
                let len = offsets[i + 1] as i64 - start;
                let n = idx.value(i);
                // Trino element_at is 1-based; negative counts from the end.
                let j = if n > 0 {
                    n - 1
                } else if n < 0 {
                    len + n
                } else {
                    -1 // index 0 does not exist -> NULL
                };
                take_idx.push(if j >= 0 && j < len {
                    Some(start + j)
                } else {
                    None
                });
            }
            let index_array = Int64Array::from(take_idx);
            let result = arrow::compute::take(values.as_ref(), &index_array, None)?;
            return Ok(ColumnarValue::Array(result));
        }

        if let Some(map) = container.as_any().downcast_ref::<MapArray>() {
            let found = map_lookup(map, &keys)?;
            let map_values = map.values();
            if self.trino {
                let index_array = Int64Array::from(found);
                let result = arrow::compute::take(map_values.as_ref(), &index_array, None)?;
                return Ok(ColumnarValue::Array(result));
            }
            // DataFusion's `map_extract` shape: one element per match, `[]`
            // otherwise, NULL where the map is NULL.
            let lengths = found.iter().map(|f| usize::from(f.is_some()));
            let matched: Vec<i64> = found.iter().flatten().copied().collect();
            let values =
                arrow::compute::take(map_values.as_ref(), &Int64Array::from(matched), None)?;
            let list = ListArray::try_new(
                Arc::new(Field::new_list_field(map_values.data_type().clone(), true)),
                arrow::buffer::OffsetBuffer::from_lengths(lengths),
                values,
                map.nulls().cloned(),
            )?;
            return Ok(ColumnarValue::Array(Arc::new(list)));
        }

        Err(DataFusionError::Plan(format!(
            "element_at: unsupported container type {:?}",
            container.data_type()
        )))
    }
}

/// Index into `map.values()` of the entry whose key equals `keys[i]`, per
/// row; `None` for a NULL map, a NULL key or no match. The probe key is cast
/// to the map's key type first, so an `integer` literal finds `bigint` keys
/// and a `Utf8` literal finds `Utf8View` keys.
fn map_lookup(map: &MapArray, keys: &ArrayRef) -> DFResult<Vec<Option<i64>>> {
    let map_keys = map.keys();
    let keys = if keys.data_type() != map_keys.data_type() && !keys.data_type().is_null() {
        arrow::compute::cast(keys, map_keys.data_type())?
    } else {
        Arc::clone(keys)
    };
    let offsets = map.value_offsets();
    let mut found_idx: Vec<Option<i64>> = Vec::with_capacity(map.len());
    for i in 0..map.len() {
        if map.is_null(i) || keys.is_null(i) {
            found_idx.push(None);
            continue;
        }
        let wanted = ScalarValue::try_from_array(&keys, i)?;
        let start = offsets[i] as usize;
        let end = offsets[i + 1] as usize;
        let mut found = None;
        for k in start..end {
            if ScalarValue::try_from_array(map_keys, k)? == wanted {
                found = Some(k as i64);
                break;
            }
        }
        found_idx.push(found);
    }
    Ok(found_idx)
}

// ─── contains ────────────────────────────────────────────────────────────────

#[derive(Debug, PartialEq, Eq, Hash)]
struct Contains;

impl ScalarUDFImpl for Contains {
    fn name(&self) -> &str {
        "contains"
    }
    fn signature(&self) -> &Signature {
        static SIG: std::sync::LazyLock<Signature> =
            std::sync::LazyLock::new(|| Signature::any(2, Volatility::Immutable));
        &SIG
    }
    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Boolean)
    }
    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let rows = args.number_rows;
        let first = args.args[0].to_array(rows)?;

        // Trino `contains(array, element)`: three-valued membership test.
        if let Some(list) = first.as_any().downcast_ref::<ListArray>() {
            // Compare in the list's item type: a 'x' literal is Utf8 while a
            // scanned array<string> holds Utf8View, and ScalarValue equality
            // is type-strict.
            let elems = args.args[1].to_array(rows)?;
            let item = list.value_type();
            let elems = if elems.data_type() != &item
                && arrow::compute::can_cast_types(elems.data_type(), &item)
            {
                arrow::compute::cast(&elems, &item)?
            } else {
                elems
            };
            let mut out: Vec<Option<bool>> = Vec::with_capacity(rows);
            for i in 0..rows {
                if list.is_null(i) || elems.is_null(i) {
                    out.push(None);
                    continue;
                }
                let wanted = ScalarValue::try_from_array(&elems, i)?;
                let row = list.value(i);
                let mut found = false;
                let mut saw_null = false;
                for k in 0..row.len() {
                    let e = ScalarValue::try_from_array(&row, k)?;
                    if e.is_null() {
                        saw_null = true;
                    } else if e == wanted {
                        found = true;
                        break;
                    }
                }
                // Absent but a NULL was present -> cannot confirm absence -> NULL.
                out.push(if found {
                    Some(true)
                } else if saw_null {
                    None
                } else {
                    Some(false)
                });
            }
            return Ok(ColumnarValue::Array(
                Arc::new(BooleanArray::from(out)) as ArrayRef
            ));
        }

        // Preserve DataFusion's string `contains(haystack, needle)`.
        args.args = crate::helpers::utf8_string_args(std::mem::take(&mut args.args))?;
        let first = args.args[0].to_array(rows)?;
        let haystack = first
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "contains: first argument must be an array or string, got {:?}",
                    first.data_type()
                ))
            })?;
        let needle = args.args[1].to_array(rows)?;
        let needle = needle
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| DataFusionError::Plan("contains: string needle expected".into()))?;
        let out: BooleanArray = haystack
            .iter()
            .zip(needle.iter())
            .map(|(h, n)| match (h, n) {
                (Some(h), Some(n)) => Some(h.contains(n)),
                _ => None,
            })
            .collect();
        Ok(ColumnarValue::Array(Arc::new(out) as ArrayRef))
    }
}

// ─── cosine_similarity(a, b) ─────────────────────────────────────────────────

/// Trino `cosine_similarity(array(double), array(double))`: 1 for the same
/// direction, 0 for orthogonal, -1 for opposite. Arguments are coerced the
/// way DataFusion's `cosine_distance` coerces them (any numeric list, fixed
/// size lists, `LargeList`), so both functions accept the same columns. The
/// value is computed directly rather than as `1 - cosine_distance`, which
/// would lose precision near 0.
///
/// NULL when either array is NULL, holds a NULL element, or is all zeros
/// (Trino raises on NULL elements). Arrays of different length are an error,
/// as in Trino. Also accepts Trino's `map(varchar, double)` form, where a key
/// missing from one map counts as 0.
#[derive(Debug, Default, PartialEq, Eq, Hash)]
struct CosineSimilarity {
    distance: datafusion::functions_nested::cosine_distance::CosineDistance,
    /// Return `1 - similarity` (registered as `cosine_distance`).
    as_distance: bool,
}

impl ScalarUDFImpl for CosineSimilarity {
    fn name(&self) -> &str {
        if self.as_distance {
            "cosine_distance"
        } else {
            "cosine_similarity"
        }
    }
    fn aliases(&self) -> &[String] {
        if self.as_distance {
            self.distance.aliases()
        } else {
            &[]
        }
    }
    fn signature(&self) -> &Signature {
        self.distance.signature()
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> DFResult<Vec<DataType>> {
        // The `map(varchar, double)` overload is read as-is and cast per
        // batch; only the array form needs `cosine_distance`'s coercion.
        if let [DataType::Map(..), DataType::Map(..)] = arg_types {
            return Ok(arg_types.to_vec());
        }
        self.distance.coerce_types(arg_types)
    }
    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Float64)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let rows = args.number_rows;
        let [a, b] = &args.args[..] else {
            return Err(DataFusionError::Plan(
                "cosine_similarity takes two arguments".into(),
            ));
        };
        let (a, b) = (a.to_array(rows)?, b.to_array(rows)?);
        let mut out = match (a.data_type(), b.data_type()) {
            (DataType::Map(..), DataType::Map(..)) => cosine_similarity_of_maps(&a, &b)?,
            (DataType::List(_), DataType::List(_)) => cosine_similarity_of::<i32>(&a, &b)?,
            (DataType::LargeList(_), DataType::LargeList(_)) => {
                cosine_similarity_of::<i64>(&a, &b)?
            }
            (l, r) => {
                return Err(DataFusionError::Internal(format!(
                    "cosine_similarity: unexpected types after coercion: {l} and {r}"
                )));
            }
        };
        if self.as_distance {
            out = out.unary(|s| 1.0 - s);
        }
        Ok(ColumnarValue::Array(Arc::new(out) as ArrayRef))
    }
}

/// Row-wise cosine similarity of two `map(varchar, double)` columns. A key
/// absent from one map counts as 0 there. NULL when either map is NULL, a
/// value is NULL, or a map has no non-zero value.
fn cosine_similarity_of_maps(a: &ArrayRef, b: &ArrayRef) -> DFResult<arrow::array::Float64Array> {
    use arrow::array::{AsArray, Float64Array};
    use arrow::datatypes::Float64Type;
    use std::collections::HashMap;

    // Flat keys and values of one map column, cast to varchar and double.
    let flat = |arr: &ArrayRef| -> DFResult<(ArrayRef, ArrayRef)> {
        let map = arr
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or_else(|| DataFusionError::Plan("cosine_similarity: expected a map".into()))?;
        let keys = arrow::compute::cast(map.keys(), &DataType::Utf8)?;
        let values = arrow::compute::cast(map.values(), &DataType::Float64)?;
        Ok((keys, values))
    };
    let (a_keys, a_vals) = flat(a)?;
    let (b_keys, b_vals) = flat(b)?;
    let (a_map, b_map) = (a.as_map(), b.as_map());
    let (a_keys, b_keys) = (a_keys.as_string::<i32>(), b_keys.as_string::<i32>());
    let (a_vals, b_vals) = (
        a_vals.as_primitive::<Float64Type>(),
        b_vals.as_primitive::<Float64Type>(),
    );

    let mut out = Float64Array::builder(a_map.len());
    for row in 0..a_map.len() {
        if a_map.is_null(row) || b_map.is_null(row) {
            out.append_null();
            continue;
        }
        let (a_off, b_off) = (a_map.value_offsets(), b_map.value_offsets());
        let (a_range, b_range) = (
            a_off[row] as usize..a_off[row + 1] as usize,
            b_off[row] as usize..b_off[row + 1] as usize,
        );
        if a_range
            .clone()
            .any(|i| a_vals.is_null(i) || a_keys.is_null(i))
            || b_range
                .clone()
                .any(|i| b_vals.is_null(i) || b_keys.is_null(i))
        {
            out.append_null();
            continue;
        }
        let mut b_by_key: HashMap<&str, f64> = HashMap::new();
        for i in b_range.clone() {
            b_by_key.insert(b_keys.value(i), b_vals.value(i));
        }
        let (mut dot, mut xx, mut yy) = (0.0, 0.0, 0.0);
        for i in a_range {
            let x = a_vals.value(i);
            xx += x * x;
            if let Some(y) = b_by_key.get(a_keys.value(i)) {
                dot += x * y;
            }
        }
        for i in b_range {
            let y = b_vals.value(i);
            yy += y * y;
        }
        if xx == 0.0 || yy == 0.0 {
            out.append_null();
        } else {
            out.append_value(dot / (xx.sqrt() * yy.sqrt()));
        }
    }
    Ok(out.finish())
}

/// Row-wise cosine similarity of two `Float64` lists (after coercion).
fn cosine_similarity_of<O: arrow::array::OffsetSizeTrait>(
    a: &ArrayRef,
    b: &ArrayRef,
) -> DFResult<arrow::array::Float64Array> {
    use arrow::array::{AsArray, Float64Array};
    use arrow::datatypes::Float64Type;
    let (a, b) = (a.as_list::<O>(), b.as_list::<O>());
    let mut out = Float64Array::builder(a.len());
    for row in 0..a.len() {
        if a.is_null(row) || b.is_null(row) {
            out.append_null();
            continue;
        }
        let (x, y) = (a.value(row), b.value(row));
        if x.len() != y.len() {
            return Err(DataFusionError::Execution(format!(
                "cosine_similarity: arrays must have the same length, got {} and {}",
                x.len(),
                y.len()
            )));
        }
        if x.null_count() != 0 || y.null_count() != 0 {
            out.append_null();
            continue;
        }
        let x = x.as_primitive::<Float64Type>();
        let y = y.as_primitive::<Float64Type>();
        let (mut dot, mut xx, mut yy) = (0.0, 0.0, 0.0);
        for (p, q) in x.values().iter().zip(y.values()) {
            dot += p * q;
            xx += p * p;
            yy += q * q;
        }
        if xx == 0.0 || yy == 0.0 {
            out.append_null();
        } else {
            // sqrt(xx*yy) first: for identical vectors it is exactly |x|, so
            // the similarity is exactly 1 (and the distance exactly 0). The
            // split form is the fallback when the product over/underflows.
            let product = (xx * yy).sqrt();
            let norm = if product.is_finite() && product > 0.0 {
                product
            } else {
                xx.sqrt() * yy.sqrt()
            };
            out.append_value((dot / norm).clamp(-1.0, 1.0));
        }
    }
    Ok(out.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn one_i64(sql: &str) -> Option<i64> {
        let ctx = crate::duckdb_test_ctx();
        register_coverage_fns(&ctx);
        let b = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let a = b[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        if a.is_null(0) {
            None
        } else {
            Some(a.value(0))
        }
    }

    async fn one_bool(sql: &str) -> Option<bool> {
        let ctx = crate::duckdb_test_ctx();
        register_coverage_fns(&ctx);
        let b = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let a = b[0]
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        if a.is_null(0) {
            None
        } else {
            Some(a.value(0))
        }
    }

    #[tokio::test]
    async fn count_if_counts_true_only() {
        // true, false, true, NULL -> 2
        assert_eq!(
            one_i64("SELECT count_if(x) FROM (VALUES (true),(false),(true),(CAST(NULL AS boolean))) t(x)").await,
            Some(2)
        );
        assert_eq!(
            one_i64("SELECT count_if(x > 1) FROM (VALUES (1),(2),(3)) t(x)").await,
            Some(2)
        );
    }

    #[tokio::test]
    async fn element_at_array_matches_trino() {
        assert_eq!(
            one_i64("SELECT element_at(make_array(10,20,30), 2)").await,
            Some(20)
        );
        assert_eq!(
            one_i64("SELECT element_at(make_array(10,20,30), -1)").await,
            Some(30)
        );
        // out of bounds -> NULL
        assert_eq!(
            one_i64("SELECT element_at(make_array(10,20,30), 9)").await,
            None
        );
        assert_eq!(
            one_i64("SELECT element_at(make_array(10,20,30), 0)").await,
            None
        );
        // An `integer` index (integer literals are `integer`, as in Trino).
        assert_eq!(
            one_i64("SELECT element_at(make_array(10,20,30), CAST(2 AS INTEGER))").await,
            Some(20)
        );
        assert_eq!(
            one_i64("SELECT element_at(make_array(10,20,30), CAST(-1 AS SMALLINT))").await,
            Some(30)
        );
    }

    #[tokio::test]
    async fn trino_element_at_map_returns_scalar_value() {
        assert_eq!(
            one_i64("SELECT trino_element_at(MAP(make_array('a','b'), make_array(1,2)), 'b')")
                .await,
            Some(2)
        );
        assert_eq!(
            one_i64("SELECT trino_element_at(MAP(make_array('a'), make_array(1)), 'z')").await,
            None
        );
        // A present key holding NULL, and a NULL map.
        assert_eq!(
            one_i64(
                "SELECT trino_element_at(MAP(make_array('a'), make_array(CAST(NULL AS BIGINT))), 'a')"
            )
            .await,
            None
        );
        // The probe key is cast to the map's key type: an `integer` literal
        // finds `bigint` keys, a `Utf8` literal finds `Utf8View` keys.
        assert_eq!(
            one_i64(
                "SELECT trino_element_at(MAP(make_array(CAST(7 AS BIGINT)), make_array(70)), 7)"
            )
            .await,
            Some(70)
        );
        assert_eq!(
            one_i64(
                "SELECT trino_element_at(MAP(make_array(arrow_cast('k', 'Utf8View')), make_array(5)), 'k')"
            )
            .await,
            Some(5)
        );
        // Arrays index the same way in both modes.
        assert_eq!(
            one_i64("SELECT trino_element_at(make_array(10,20,30), -1)").await,
            Some(30)
        );
    }

    /// Rendered first value, `NULL` for a NULL.
    async fn one_rendered(sql: &str) -> String {
        let ctx = crate::duckdb_test_ctx();
        register_coverage_fns(&ctx);
        let b = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let col = b[0].column(0);
        if col.is_null(0) {
            "NULL".to_string()
        } else {
            arrow::util::display::array_value_to_string(col, 0).unwrap()
        }
    }

    #[tokio::test]
    async fn element_at_map_returns_a_list_like_map_extract() {
        assert_eq!(
            one_rendered("SELECT element_at(MAP(make_array('a','b'), make_array(1,2)), 'b')").await,
            "[2]"
        );
        assert_eq!(
            one_rendered("SELECT element_at(MAP(make_array('a'), make_array(1)), 'z')").await,
            "[]"
        );
        // A present key holding NULL is a one-element list, not `[]`.
        assert_eq!(
            one_rendered(
                "SELECT array_length(element_at(MAP(make_array('a'), make_array(CAST(NULL AS BIGINT))), 'a'))"
            )
            .await,
            "1"
        );
        assert_eq!(
            one_rendered(
                "SELECT element_at(MAP(make_array(CAST(7 AS BIGINT)), make_array(70)), 7)"
            )
            .await,
            "[70]"
        );
        // Same type as DataFusion's own map_extract.
        assert_eq!(
            one_rendered(
                "SELECT arrow_typeof(element_at(MAP(make_array('a'), make_array(1)), 'a')) \
                     = arrow_typeof(map_extract(MAP(make_array('a'), make_array(1)), 'a'))"
            )
            .await,
            "true"
        );
    }

    #[tokio::test]
    async fn contains_cases() {
        // (label, sql, expected). #356
        let cases: [(&str, &str, Option<bool>); 5] = [
            (
                "contains_array_is_three_valued/present",
                "SELECT contains(make_array(1,2,3), 2)",
                Some(true),
            ),
            (
                "contains_array_is_three_valued/absent",
                "SELECT contains(make_array(1,2,3), 9)",
                Some(false),
            ),
            // absent + a NULL present -> NULL
            (
                "contains_array_is_three_valued/null_element",
                "SELECT contains(make_array(1, CAST(NULL AS int), 3), 2)",
                None,
            ),
            (
                "contains_string_still_works/present",
                "SELECT contains('hello world', 'world')",
                Some(true),
            ),
            (
                "contains_string_still_works/absent",
                "SELECT contains('hello', 'zzz')",
                Some(false),
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, want) in cases {
            let got = one_bool(sql).await;
            if got != want {
                failures.push(format!("{label}: {sql}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    async fn one_f64(sql: &str) -> Option<f64> {
        let ctx = crate::duckdb_test_ctx();
        register_coverage_fns(&ctx);
        let b = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let a = b[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Float64Array>()
            .unwrap();
        (!a.is_null(0)).then(|| a.value(0))
    }

    #[tokio::test]
    async fn cosine_similarity_matches_trino() {
        let cases = [
            ("[1.0, 2.0], [2.0, 4.0]", 1.0),
            ("[1.0, 0.0], [0.0, 1.0]", 0.0),
            ("[1.0, 2.0], [-1.0, -2.0]", -1.0),
            ("[1.0, 2.0], [2.0, 3.0]", 8.0 / (5f64.sqrt() * 13f64.sqrt())),
            // integer and real lists coerce like cosine_distance
            ("[1, 2], [2, 4]", 1.0),
            (
                "arrow_cast([3.0, 4.0], 'FixedSizeList(2, Float32)'), [4.0, 3.0]",
                24.0 / 25.0,
            ),
        ];
        for (args, want) in cases {
            let got = one_f64(&format!("SELECT cosine_similarity({args})"))
                .await
                .unwrap_or_else(|| panic!("{args}: NULL"));
            assert!((got - want).abs() < 1e-12, "{args}: {got} != {want}");
        }
    }

    #[tokio::test]
    async fn cosine_similarity_null_cases_and_length_mismatch() {
        for args in [
            "[0.0, 0.0], [1.0, 2.0]",
            "CAST(NULL AS double[]), [1.0]",
            "[1.0, CAST(NULL AS double)], [1.0, 2.0]",
        ] {
            let got = one_f64(&format!("SELECT cosine_similarity({args})")).await;
            assert_eq!(got, None, "{args}");
        }
        let ctx = crate::duckdb_test_ctx();
        register_coverage_fns(&ctx);
        let err = match ctx.sql("SELECT cosine_similarity([1.0], [1.0, 2.0])").await {
            Ok(df) => df.collect().await.unwrap_err(),
            Err(e) => e,
        };
        assert!(err.to_string().contains("same length"), "{err}");
    }

    #[tokio::test]
    async fn cosine_similarity_of_maps_matches_trino() {
        // One shared key of two: dot = 1, norms = sqrt(5) each.
        let got = one_f64(
            "SELECT cosine_similarity(map(['a', 'b'], [1.0, 2.0]), map(['a', 'c'], [1.0, 2.0]))",
        )
        .await;
        assert!((got.unwrap() - 0.2).abs() < 1e-12);
        // Identical maps, and a column-fed multi-row case.
        let got = one_f64(
            "SELECT sum(cosine_similarity(m, m)) FROM (VALUES (map(['x'], [3.0])), \
             (map(['y', 'z'], [1.0, 1.0]))) t(m)",
        )
        .await;
        assert!((got.unwrap() - 2.0).abs() < 1e-12);
        // A map with no non-zero value gives NULL.
        let got = one_f64("SELECT cosine_similarity(map(['a'], [0.0]), map(['a'], [1.0]))").await;
        assert_eq!(got, None);
    }

    #[tokio::test]
    async fn cosine_similarity_is_one_minus_cosine_distance() {
        let got = one_f64(
            "SELECT cosine_similarity(v, w) + cosine_distance(v, w) \
             FROM (VALUES ([0.3, -1.2, 5.0], [2.0, 0.5, 1.5])) t(v, w)",
        )
        .await;
        assert!((got.unwrap() - 1.0).abs() < 1e-12);
    }
}
