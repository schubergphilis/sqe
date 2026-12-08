//! Arrow values to Trino JSON `data` cells: the inverse of [`crate::decode`].
//!
//! One value encoding for every JSON surface that renders Arrow rows the way a
//! Trino client expects (`sqe-trino-compat`'s `/v1/statement` pages, the MCP
//! tool results). It lived in the Trino *server* crate, so `sqe-mcp` linked
//! the whole HTTP server for this one function (review 803, item 3).

use arrow_schema::{DataType, Field};
use base64::Engine;

/// Field metadata key that marks a Utf8 value as JSON text rather than a
/// string (#848): set on the result of `json_parse`, `json_extract`,
/// `json_array_get` and `CAST(.. AS JSON)`. Private on purpose: the
/// canonical `ARROW:extension:name = arrow.json` would make Flight clients
/// (pyarrow, ADBC) read the column as a JSON extension array.
pub const JSON_TEXT_MARKER: &str = "sqe.json";

/// True when `field` is string JSON text carrying [`JSON_TEXT_MARKER`]. A
/// stored V2 `JSON` column is read as `Utf8View` (the scan's string layout)
/// and carries the marker too (#848).
pub fn is_json_text(field: &Field) -> bool {
    matches!(
        field.data_type(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    ) && field.metadata().get(JSON_TEXT_MARKER).map(String::as_str) == Some("true")
}

/// The fractional-second digits Trino reports for an Arrow timestamp unit:
/// `timestamp(0)` for seconds, 3 for milliseconds, 6 for microseconds and 9
/// for nanoseconds. The type label and the rendered text both use this.
fn timestamp_digits(unit: &arrow_schema::TimeUnit) -> usize {
    match unit {
        arrow_schema::TimeUnit::Second => 0,
        arrow_schema::TimeUnit::Millisecond => 3,
        arrow_schema::TimeUnit::Microsecond => 6,
        arrow_schema::TimeUnit::Nanosecond => 9,
    }
}

/// Where a rendered timestamp's zone suffix (`+00:00`, `-05:00`, `Z`) begins,
/// or the string's length when it has none. The first 11 characters
/// (`YYYY-MM-DD `) are skipped so the date's `-` separators are not mistaken
/// for an offset.
fn timestamp_zone_start(s: &str) -> usize {
    s.char_indices()
        .skip(11)
        .find(|(_, c)| *c == '+' || *c == '-' || *c == 'Z')
        .map(|(i, _)| i)
        .unwrap_or(s.len())
}

/// Normalize a rendered timestamp string to exactly `digits` fractional-second
/// digits (truncating extra precision, padding shorter, none and no dot for
/// 0), preserving any trailing timezone offset (`+00:00`, `Z`). The digits
/// follow the column's unit, which is also its `timestamp(p)` label, so a
/// value never shows more or fewer digits than its type claims.
fn normalize_timestamp_fraction(s: &str, digits: usize) -> String {
    let (body, suffix) = s.split_at(timestamp_zone_start(s));

    let normalized_body = if let Some(dot) = body.find('.') {
        if digits == 0 {
            body[..dot].to_string()
        } else {
            let mut frac: String = body[dot + 1..].chars().take(digits).collect();
            while frac.len() < digits {
                frac.push('0');
            }
            format!("{}.{}", &body[..dot], frac)
        }
    } else if digits == 0 {
        body.trim_end().to_string()
    } else {
        format!("{}.{}", body.trim_end(), "0".repeat(digits))
    };
    format!("{normalized_body}{suffix}")
}

/// Format an interval as Trino's day-to-second literal `D HH:MM:SS.mmm`
/// (e.g. one day -> `1 00:00:00.000`), from a day count and a nanosecond
/// remainder. Negative intervals carry a leading `-`.
fn format_day_time_interval(days: i64, nanos: i64) -> String {
    let total_nanos = days
        .saturating_mul(86_400_000_000_000)
        .saturating_add(nanos);
    let neg = total_nanos < 0;
    let n = total_nanos.unsigned_abs();
    let millis_total = n / 1_000_000;
    let secs_total = millis_total / 1000;
    let millis = millis_total % 1000;
    let d = secs_total / 86_400;
    let rem = secs_total % 86_400;
    let (h, m, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let sign = if neg { "-" } else { "" };
    format!("{sign}{d} {h:02}:{m:02}:{s:02}.{millis:03}")
}

/// Format a year-month interval as Trino's `Y-M` literal (e.g. 14 months ->
/// `1-2`). Negative intervals carry a leading `-`.
fn format_year_month_interval(months: i32) -> String {
    let neg = months < 0;
    let m = months.unsigned_abs();
    let sign = if neg { "-" } else { "" };
    format!("{sign}{}-{}", m / 12, m % 12)
}

fn display(array: &dyn arrow_array::Array, row: usize) -> String {
    arrow_cast::display::array_value_to_string(array, row).unwrap_or_default()
}

/// JSON has no NaN or infinity, so Trino sends `double` and `real` ones as
/// the strings Java's `Double.toString` writes. JSON null would read as SQL
/// NULL.
fn non_finite_json(v: f64) -> serde_json::Value {
    let text = if v.is_nan() {
        "NaN"
    } else if v > 0.0 {
        "Infinity"
    } else {
        "-Infinity"
    };
    serde_json::Value::String(text.to_string())
}

/// Render one Arrow cell as the JSON value a Trino client expects in `data`.
///
/// Numbers stay numbers (u64 included, Trino types them `bigint`), doubles
/// follow Java's `Double.toString` notation switch, timestamps are
/// `YYYY-MM-DD HH:MM:SS.ffffff` with a space separator and six fractional
/// digits (zoned ones add ` UTC` or ` +HH:MM`), binary is base64, intervals use Trino's `D HH:MM:SS.mmm` and `Y-M`
/// literals. Arrays and rows are JSON arrays, maps JSON objects. Everything
/// else falls back to Arrow's display string.
pub fn arrow_value_to_json(array: &dyn arrow_array::Array, row: usize) -> serde_json::Value {
    use arrow_array::cast::AsArray;
    use arrow_array::*;

    if array.is_null(row) {
        return serde_json::Value::Null;
    }

    match array.data_type() {
        DataType::Boolean => {
            let arr = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            serde_json::Value::Bool(arr.value(row))
        }
        DataType::Int8 => {
            let arr = array.as_any().downcast_ref::<Int8Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::UInt8 => {
            let arr = array.as_any().downcast_ref::<UInt8Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Int16 => {
            let arr = array.as_any().downcast_ref::<Int16Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::UInt16 => {
            let arr = array.as_any().downcast_ref::<UInt16Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Int32 => {
            let arr = array.as_any().downcast_ref::<Int32Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::UInt32 => {
            let arr = array.as_any().downcast_ref::<UInt32Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Int64 => {
            let arr = array.as_any().downcast_ref::<Int64Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::UInt64 => {
            // Mapped to bigint; render as a JSON number, not a decimal string. (#4)
            let arr = array.as_any().downcast_ref::<UInt64Array>().unwrap();
            serde_json::json!(arr.value(row))
        }
        DataType::Float32 => {
            let arr = array.as_any().downcast_ref::<Float32Array>().unwrap();
            let v = arr.value(row);
            if v.is_finite() {
                serde_json::json!(v)
            } else {
                non_finite_json(f64::from(v))
            }
        }
        DataType::Float64 => {
            let arr = array.as_any().downcast_ref::<Float64Array>().unwrap();
            let v = arr.value(row);
            // Match Trino's DOUBLE formatting: Java's Double.toString() uses
            // scientific notation for abs(v) >= 1e7 or abs(v) < 1e-3 (except 0).
            // JSON allows 1.23E8 as a valid number literal.
            // serde_json uses decimal notation; we override for Trino compat.
            let abs_v = v.abs();
            if !v.is_finite() {
                non_finite_json(v)
            } else if v == 0.0 || (1e-3..1e7).contains(&abs_v) {
                // Normal range: decimal notation (3.14, 1000.0)
                serde_json::json!(v)
            } else {
                // Large/small values: scientific notation to match Trino
                // serde_json::Number doesn't support E notation directly,
                // so we use a raw JSON value via from_str
                let formatted = format!("{:e}", v);
                serde_json::from_str::<serde_json::Value>(&formatted)
                    .unwrap_or_else(|_| serde_json::json!(v))
            }
        }
        DataType::Utf8 => {
            let arr = array.as_any().downcast_ref::<StringArray>().unwrap();
            serde_json::Value::String(arr.value(row).to_string())
        }
        DataType::LargeUtf8 => {
            let arr = array.as_any().downcast_ref::<LargeStringArray>().unwrap();
            serde_json::Value::String(arr.value(row).to_string())
        }
        // Timestamps must use Trino format: "2024-03-20 08:00:00.000" (space separator, millis)
        // The JDBC driver rejects ISO 8601 "T" separator.
        DataType::Timestamp(unit, tz) => {
            let s = display(array, row);
            let digits = timestamp_digits(unit);
            // Replace 'T' with space (the JDBC driver rejects ISO 8601 'T').
            let s = s.replace('T', " ");
            // Strip timezone suffix for naive timestamps (Trino handles tz separately).
            let s = if tz.is_none() {
                s.trim_end_matches('Z')
                    .trim_end_matches("+00:00")
                    .trim_end_matches("+00")
                    .to_string()
            } else {
                s
            };
            // Render exactly the digits of the column's `timestamp(p)` label
            // (p follows the unit), so the text never disagrees with the type.
            let s = normalize_timestamp_fraction(&s, digits);
            if tz.is_none() {
                return serde_json::Value::String(s);
            }
            // Trino renders `timestamp with time zone` as `<local> <zone>`,
            // space separated; the Python client splits on that space. Arrow
            // writes the zone straight after the fraction (`Z`, `+02:00`).
            // The wall clock is already in the column's zone; the zone shown
            // is that zone's name (`Europe/Amsterdam`), `UTC` for any UTC
            // spelling, the offset text for an offset zone.
            let (body, offset) = s.split_at(timestamp_zone_start(&s));
            let zone = match tz.as_deref() {
                Some("+00:00" | "Z" | "UTC" | "") => "UTC",
                Some(name) => name,
                None => offset,
            };
            serde_json::Value::String(format!("{body} {zone}"))
        }
        DataType::Date32 | DataType::Date64 => serde_json::Value::String(display(array, row)),
        DataType::Utf8View => {
            let arr = array.as_any().downcast_ref::<StringViewArray>().unwrap();
            serde_json::Value::String(arr.value(row).to_string())
        }
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
            serde_json::Value::String(display(array, row))
        }
        DataType::Time32(_) | DataType::Time64(_) => {
            serde_json::Value::String(display(array, row))
        }
        DataType::Binary => {
            let arr = array.as_any().downcast_ref::<BinaryArray>().unwrap();
            serde_json::Value::String(
                base64::engine::general_purpose::STANDARD.encode(arr.value(row)),
            )
        }
        DataType::LargeBinary => {
            let arr = array.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
            serde_json::Value::String(
                base64::engine::general_purpose::STANDARD.encode(arr.value(row)),
            )
        }
        DataType::BinaryView => {
            let arr = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            serde_json::Value::String(
                base64::engine::general_purpose::STANDARD.encode(arr.value(row)),
            )
        }
        DataType::FixedSizeBinary(_) => {
            let arr = array
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .unwrap();
            serde_json::Value::String(
                base64::engine::general_purpose::STANDARD.encode(arr.value(row)),
            )
        }
        // Intervals: Trino renders day-to-second as `D HH:MM:SS.mmm` and
        // year-to-month as `Y-M`; Arrow's display ("1 days") is not Trino-valid.
        DataType::Interval(arrow_schema::IntervalUnit::YearMonth) => {
            let arr = array
                .as_any()
                .downcast_ref::<IntervalYearMonthArray>()
                .unwrap();
            serde_json::Value::String(format_year_month_interval(arr.value(row)))
        }
        DataType::Interval(arrow_schema::IntervalUnit::DayTime) => {
            let arr = array
                .as_any()
                .downcast_ref::<IntervalDayTimeArray>()
                .unwrap();
            let v = arr.value(row);
            serde_json::Value::String(format_day_time_interval(
                v.days as i64,
                (v.milliseconds as i64) * 1_000_000,
            ))
        }
        DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano) => {
            let arr = array
                .as_any()
                .downcast_ref::<IntervalMonthDayNanoArray>()
                .unwrap();
            let v = arr.value(row);
            // A pure month interval renders year-to-month; anything with a day
            // or sub-day component renders day-to-second.
            if v.days == 0 && v.nanoseconds == 0 {
                serde_json::Value::String(format_year_month_interval(v.months))
            } else {
                serde_json::Value::String(format_day_time_interval(v.days as i64, v.nanoseconds))
            }
        }
        DataType::Duration(unit) => {
            let nanos: i64 = match unit {
                arrow_schema::TimeUnit::Second => array
                    .as_any()
                    .downcast_ref::<DurationSecondArray>()
                    .unwrap()
                    .value(row)
                    .saturating_mul(1_000_000_000),
                arrow_schema::TimeUnit::Millisecond => array
                    .as_any()
                    .downcast_ref::<DurationMillisecondArray>()
                    .unwrap()
                    .value(row)
                    .saturating_mul(1_000_000),
                arrow_schema::TimeUnit::Microsecond => array
                    .as_any()
                    .downcast_ref::<DurationMicrosecondArray>()
                    .unwrap()
                    .value(row)
                    .saturating_mul(1_000),
                arrow_schema::TimeUnit::Nanosecond => array
                    .as_any()
                    .downcast_ref::<DurationNanosecondArray>()
                    .unwrap()
                    .value(row),
            };
            serde_json::Value::String(format_day_time_interval(0, nanos))
        }
        // Nested values are structured JSON, as Trino sends them: the JDBC
        // driver decodes an `array`/`map`/`row` cell by its type signature and
        // rejects a string there. Elements recurse, so nulls stay JSON null
        // at every depth.
        DataType::List(_) => elements_to_json(array.as_list::<i32>().value(row).as_ref()),
        DataType::LargeList(_) => elements_to_json(array.as_list::<i64>().value(row).as_ref()),
        DataType::FixedSizeList(_, _) => {
            elements_to_json(array.as_fixed_size_list().value(row).as_ref())
        }
        // A map is a JSON object; Trino's object keys are strings, so a
        // non-string key is rendered as its JSON text.
        DataType::Map(_, _) => {
            let entries = array.as_map().value(row);
            let (keys, values) = (entries.column(0), entries.column(1));
            let object = (0..entries.len())
                .map(|i| {
                    let key = match arrow_value_to_json(keys.as_ref(), i) {
                        serde_json::Value::String(s) => s,
                        other => other.to_string(),
                    };
                    (key, arrow_value_to_json(values.as_ref(), i))
                })
                .collect();
            serde_json::Value::Object(object)
        }
        // An Iceberg V3 variant is sent as its JSON text, the way a `json`
        // column is (#849).
        DataType::Struct(_) if is_variant_storage(array.data_type()) => {
            match variant_json(array, row) {
                Ok(text) => serde_json::Value::String(text),
                Err(e) => serde_json::Value::String(format!("<invalid variant: {e}>")),
            }
        }
        // A row is a JSON array of its field values, in field order.
        DataType::Struct(_) => serde_json::Value::Array(
            array
                .as_struct()
                .columns()
                .iter()
                .map(|c| arrow_value_to_json(c.as_ref(), row))
                .collect(),
        ),
        _ => serde_json::Value::String(display(array, row)),
    }
}

/// True when `data_type` is Iceberg variant storage: a struct of `metadata`
/// and `value` binaries, plus `typed_value` when the file was shredded.
/// DataFusion drops the `arrow.parquet.variant` field extension through most
/// expressions, so the shape is what is left to go on.
pub fn is_variant_storage(data_type: &DataType) -> bool {
    let DataType::Struct(fields) = data_type else {
        return false;
    };
    let binary = |name: &str| {
        fields.iter().any(|f| {
            f.name() == name
                && matches!(
                    f.data_type(),
                    DataType::Binary | DataType::LargeBinary | DataType::BinaryView
                )
        })
    };
    let known = fields
        .iter()
        .all(|f| matches!(f.name().as_str(), "metadata" | "value" | "typed_value"));
    known && binary("metadata") && (binary("value") || fields.len() == 2)
}

/// The JSON text of the variant at `row`.
pub fn variant_json(
    array: &dyn arrow_array::Array,
    row: usize,
) -> Result<String, arrow_schema::ArrowError> {
    use parquet_variant_json::VariantToJson;
    let variants = parquet_variant_compute::VariantArray::try_new(&array.slice(row, 1))?;
    variants.try_value(0)?.to_json_string()
}

/// Every element of a list cell's child array as JSON.
fn elements_to_json(elements: &dyn arrow_array::Array) -> serde_json::Value {
    serde_json::Value::Array(
        (0..elements.len())
            .map(|i| arrow_value_to_json(elements, i))
            .collect(),
    )
}

/// The Trino type name of an Arrow type: the column type the server reports
/// and what `typeof` returns. It lives here, next to the value encoding, so
/// the function crate shares it without linking the server (#867).
///
/// A variant is `json` at any depth: clients have no variant type, and the
/// value is sent as JSON text (#849).
pub fn arrow_to_trino_type(dt: &DataType) -> String {
    trino_type_name(dt, Spelling::Wire)
}

/// The Trino type name as declared: [`arrow_to_trino_type`], except that a
/// variant is `variant`, at any depth. `typeof`, DESCRIBE and
/// `information_schema.columns` report this one, so a VARIANT column reads
/// back as declared while its values still travel as `json`.
pub fn arrow_to_declared_trino_type(dt: &DataType) -> String {
    trino_type_name(dt, Spelling::Declared)
}

/// The column type `SHOW CREATE TABLE` writes: [`arrow_to_declared_trino_type`]
/// (a timestamp's precision comes from its unit in every spelling).
pub fn arrow_to_ddl_trino_type(dt: &DataType) -> String {
    trino_type_name(dt, Spelling::Ddl)
}

#[derive(Clone, Copy)]
enum Spelling {
    Wire,
    Declared,
    Ddl,
}

fn trino_type_name(dt: &DataType, spelling: Spelling) -> String {
    match dt {
        DataType::Null => "unknown".to_string(),
        DataType::Boolean => "boolean".to_string(),
        // An unsigned type takes the next wider signed one, which holds all
        // its values; Flight SQL sends the same (`client_schema`).
        DataType::Int8 => "tinyint".to_string(),
        DataType::Int16 | DataType::UInt8 => "smallint".to_string(),
        DataType::Int32 | DataType::UInt16 => "integer".to_string(),
        // u64 nominally exceeds i64::MAX, but the only u64 columns SQE produces
        // are computed aggregates -- count(*), approx_distinct(), row_number()
        // OVER(...) -- whose values fit i64 in practice, and Trino itself types
        // those as bigint. Mapping to bigint (not decimal(20,0)) matches Trino
        // so BI clients see integer columns, not decimals. (#4)
        DataType::UInt32 | DataType::Int64 | DataType::UInt64 => "bigint".to_string(),
        DataType::Float16 | DataType::Float32 => "real".to_string(),
        DataType::Float64 => "double".to_string(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "varchar".to_string(),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "varbinary".to_string(),
        DataType::Date32 | DataType::Date64 => "date".to_string(),
        DataType::Time32(_) | DataType::Time64(_) => "time".to_string(),
        // The precision is the unit's: s 0, ms 3, us 6, ns 9, the same label
        // on every spelling and the digits the values are rendered with.
        DataType::Timestamp(unit, tz) => {
            let precision = timestamp_digits(unit);
            let zone = if tz.is_some() { " with time zone" } else { "" };
            format!("timestamp({precision}){zone}")
        }
        DataType::Duration(_) => "interval day to second".to_string(),
        DataType::Interval(arrow_schema::IntervalUnit::YearMonth) => {
            "interval year to month".to_string()
        }
        DataType::Interval(_) => "interval day to second".to_string(),
        DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => format!("decimal({p},{s})"),
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            format!("array({})", trino_type_name(f.data_type(), spelling))
        }
        DataType::Map(entries_field, _) => {
            if let DataType::Struct(fields) = entries_field.data_type() {
                if fields.len() == 2 {
                    let key_type = trino_type_name(fields[0].data_type(), spelling);
                    let val_type = trino_type_name(fields[1].data_type(), spelling);
                    return format!("map({key_type},{val_type})");
                }
            }
            "map(varchar,varchar)".to_string()
        }
        DataType::Struct(_) if is_variant_storage(dt) => match spelling {
            Spelling::Wire => "json".to_string(),
            Spelling::Declared | Spelling::Ddl => "variant".to_string(),
        },
        DataType::Struct(fields) => {
            let cols: Vec<String> = fields
                .iter()
                .map(|f| {
                    // An unnamed Arrow field is an anonymous Trino row field
                    // (`row(varchar, bigint)`), as `zip` and `map_entries`
                    // produce.
                    if f.name().is_empty() {
                        return trino_type_name(f.data_type(), spelling);
                    }
                    format!(
                        "{} {}",
                        row_field_name(f.name()),
                        trino_type_name(f.data_type(), spelling)
                    )
                })
                .collect();
            format!("row({})", cols.join(","))
        }
        other => format!("{other:?}"),
    }
}

/// A row field name as it appears in a `row(...)` type string: bare when it
/// is a plain lowercase identifier, otherwise double-quoted with `"` doubled,
/// so a name holding a space, comma, parenthesis or uppercase letter cannot
/// be misread as part of the field's type.
fn row_field_name(name: &str) -> String {
    let plain = name
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if plain {
        name.to_string()
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalize_timestamp_fraction() {
        // Truncate 9 (nanosecond) -> 6.
        assert_eq!(
            normalize_timestamp_fraction("2024-03-20 08:00:00.123456789", 6),
            "2024-03-20 08:00:00.123456"
        );
        // Pad missing fractional.
        assert_eq!(
            normalize_timestamp_fraction("2024-03-20 08:00:00", 6),
            "2024-03-20 08:00:00.000000"
        );
        assert_eq!(
            normalize_timestamp_fraction("2024-03-20 08:00:00", 3),
            "2024-03-20 08:00:00.000"
        );
        // Keep every nanosecond digit at 9.
        assert_eq!(
            normalize_timestamp_fraction("2024-03-20 08:00:00.5", 9),
            "2024-03-20 08:00:00.500000000"
        );
        // Zero digits: no fraction and no dot.
        assert_eq!(
            normalize_timestamp_fraction("2024-03-20 08:00:00", 0),
            "2024-03-20 08:00:00"
        );
        assert_eq!(
            normalize_timestamp_fraction("2024-03-20 08:00:00.5", 0),
            "2024-03-20 08:00:00"
        );
        // Already 6 -> unchanged.
        assert_eq!(
            normalize_timestamp_fraction("2024-03-20 08:00:00.500000", 6),
            "2024-03-20 08:00:00.500000"
        );
        // Preserve a timezone offset suffix while normalizing the fraction.
        assert_eq!(
            normalize_timestamp_fraction("2024-03-20 08:00:00.123456789+00:00", 6),
            "2024-03-20 08:00:00.123456+00:00"
        );
        assert_eq!(
            normalize_timestamp_fraction("2024-03-20 08:00:00+02:00", 0),
            "2024-03-20 08:00:00+02:00"
        );
    }

    #[test]
    fn test_trino_interval_formatting() {
        // day-to-second `D HH:MM:SS.mmm`
        assert_eq!(format_day_time_interval(1, 0), "1 00:00:00.000");
        assert_eq!(
            format_day_time_interval(0, 90 * 60 * 1_000_000_000),
            "0 01:30:00.000"
        );
        assert_eq!(format_day_time_interval(0, 1_500_000_000), "0 00:00:01.500");
        assert_eq!(format_day_time_interval(-1, 0), "-1 00:00:00.000");
        // year-to-month `Y-M`
        assert_eq!(format_year_month_interval(14), "1-2");
        assert_eq!(format_year_month_interval(3), "0-3");
        assert_eq!(format_year_month_interval(-5), "-0-5");
    }

    #[test]
    fn test_interval_value_renders_trino() {
        use arrow_array::types::IntervalMonthDayNano;
        use arrow_array::IntervalMonthDayNanoArray;
        // one day -> "1 00:00:00.000"
        let arr = IntervalMonthDayNanoArray::from(vec![IntervalMonthDayNano::new(0, 1, 0)]);
        assert_eq!(
            arrow_value_to_json(&arr, 0),
            serde_json::Value::String("1 00:00:00.000".to_string())
        );
    }

    #[test]
    fn arrow_value_to_json_scalar_table() {
        use arrow_array::ArrayRef;
        use std::sync::Arc;
        let s = |v: &str| serde_json::Value::String(v.to_string());
        let fixed_size_data: Vec<&[u8]> = vec![&[0u8, 1, 2, 3]];
        // (label, array, row, want)
        let cases: Vec<(&str, ArrayRef, usize, serde_json::Value)> = vec![
            (
                "test_arrow_value_to_json_int",
                Arc::new(arrow_array::Int64Array::from(vec![42])),
                0,
                serde_json::json!(42),
            ),
            (
                "test_arrow_value_to_json_string",
                Arc::new(arrow_array::StringArray::from(vec!["hello"])),
                0,
                s("hello"),
            ),
            (
                "test_arrow_value_to_json_null",
                Arc::new(arrow_array::Int64Array::from(vec![Some(1), None])),
                1,
                serde_json::Value::Null,
            ),
            (
                "test_arrow_value_to_json_utf8view",
                Arc::new(arrow_array::StringViewArray::from(vec!["hello"])),
                0,
                s("hello"),
            ),
            (
                "test_arrow_value_to_json_decimal128",
                Arc::new(
                    arrow_array::Decimal128Array::from(vec![12345])
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                0,
                s("123.45"),
            ),
            // u64 must render as a JSON number, not a string
            (
                "test_uint64_value_rendered_as_number",
                Arc::new(arrow_array::UInt64Array::from(vec![42u64])),
                0,
                serde_json::json!(42u64),
            ),
            // #129
            (
                "test_binary_rendered_as_base64",
                Arc::new(arrow_array::BinaryArray::from_iter_values([
                    b"Hello".as_slice()
                ])),
                0,
                s("SGVsbG8="),
            ),
            // #129
            (
                "test_fixed_size_binary_rendered_as_base64",
                Arc::new(
                    arrow_array::FixedSizeBinaryArray::try_from_iter(fixed_size_data.into_iter())
                        .unwrap(),
                ),
                0,
                s("AAECAw=="),
            ),
        ];
        let mut failures = Vec::new();
        for (label, arr, row, want) in cases {
            let got = arrow_value_to_json(&*arr, row);
            if got != want {
                failures.push(format!("{label}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn test_arrow_value_to_json_time64() {
        use arrow_array::types::Time64MicrosecondType;
        let micros = 10 * 3_600_000_000i64 + 30 * 60_000_000;
        let arr = arrow_array::PrimitiveArray::<Time64MicrosecondType>::from(vec![micros]);
        let val = arrow_value_to_json(&arr, 0);
        assert!(val.as_str().unwrap().starts_with("10:30:00"));
    }

    #[test]
    fn test_timestamp_renders_space_separated_six_digits() {
        use arrow_array::types::TimestampMicrosecondType;
        // 2024-03-20 08:00:00.5 UTC in microseconds.
        let micros = 1_710_921_600_500_000i64;
        let arr = arrow_array::PrimitiveArray::<TimestampMicrosecondType>::from(vec![micros]);
        assert_eq!(
            arrow_value_to_json(&arr, 0),
            serde_json::Value::String("2024-03-20 08:00:00.500000".to_string())
        );
    }

    /// The label and the digits both follow the unit: second 0, millisecond
    /// 3, microsecond 6, nanosecond 9.
    #[test]
    fn timestamp_label_and_digits_follow_the_unit() {
        use arrow_array::types::{
            TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
            TimestampSecondType,
        };
        use arrow_schema::TimeUnit;
        let sec = 1_710_921_600i64;
        let render = |arr: &dyn arrow_array::Array| arrow_value_to_json(arr, 0);
        let s = arrow_array::PrimitiveArray::<TimestampSecondType>::from(vec![sec]);
        let ms =
            arrow_array::PrimitiveArray::<TimestampMillisecondType>::from(vec![sec * 1000 + 5]);
        let us = arrow_array::PrimitiveArray::<TimestampMicrosecondType>::from(vec![
            sec * 1_000_000 + 5,
        ]);
        let ns = arrow_array::PrimitiveArray::<TimestampNanosecondType>::from(vec![
            sec * 1_000_000_000 + 5,
        ]);
        assert_eq!(render(&s), serde_json::json!("2024-03-20 08:00:00"));
        assert_eq!(render(&ms), serde_json::json!("2024-03-20 08:00:00.005"));
        assert_eq!(render(&us), serde_json::json!("2024-03-20 08:00:00.000005"));
        assert_eq!(
            render(&ns),
            serde_json::json!("2024-03-20 08:00:00.000000005")
        );
        for (unit, label) in [
            (TimeUnit::Second, "timestamp(0)"),
            (TimeUnit::Millisecond, "timestamp(3)"),
            (TimeUnit::Microsecond, "timestamp(6)"),
            (TimeUnit::Nanosecond, "timestamp(9)"),
        ] {
            let dt = DataType::Timestamp(unit, None);
            assert_eq!(arrow_to_trino_type(&dt), label);
            assert_eq!(arrow_to_declared_trino_type(&dt), label);
            assert_eq!(arrow_to_ddl_trino_type(&dt), label);
            let zoned = DataType::Timestamp(unit, Some("UTC".into()));
            assert_eq!(
                arrow_to_trino_type(&zoned),
                format!("{label} with time zone")
            );
        }
    }

    /// `timestamp with time zone` values are `<local> <zone>` like Trino's,
    /// not Arrow's `...Z` / `...+02:00`: the Python client splits on the space.
    #[test]
    fn zoned_timestamp_renders_the_zone_after_a_space() {
        use arrow_array::types::{TimestampMicrosecondType, TimestampMillisecondType};
        let micros = 1_710_921_600_500_000i64;
        let cases = [
            ("+00:00", "2024-03-20 08:00:00.500000 UTC"),
            ("UTC", "2024-03-20 08:00:00.500000 UTC"),
            ("+02:00", "2024-03-20 10:00:00.500000 +02:00"),
            // A region renders its name, not the offset in force.
            (
                "Europe/Amsterdam",
                "2024-03-20 09:00:00.500000 Europe/Amsterdam",
            ),
            (
                "America/New_York",
                "2024-03-20 04:00:00.500000 America/New_York",
            ),
        ];
        for (tz, expected) in cases {
            let arr = arrow_array::PrimitiveArray::<TimestampMicrosecondType>::from(vec![micros])
                .with_timezone(tz);
            assert_eq!(
                arrow_value_to_json(&arr, 0),
                serde_json::json!(expected),
                "{tz}"
            );
        }
        let ms = arrow_array::PrimitiveArray::<TimestampMillisecondType>::from(vec![
            1_710_921_600_500i64,
        ])
        .with_timezone("+02:00");
        assert_eq!(
            arrow_value_to_json(&ms, 0),
            serde_json::json!("2024-03-20 10:00:00.500 +02:00")
        );
    }

    #[test]
    fn list_values_are_json_arrays_with_null_elements() {
        use arrow_array::types::Int64Type;
        let arr = arrow_array::ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(1), None, Some(3)]),
            None,
            Some(vec![]),
        ]);
        assert_eq!(
            arrow_value_to_json(&arr, 0),
            serde_json::json!([1, null, 3])
        );
        assert_eq!(arrow_value_to_json(&arr, 1), serde_json::Value::Null);
        assert_eq!(arrow_value_to_json(&arr, 2), serde_json::json!([]));

        let large = arrow_array::LargeListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(7)]),
        ]);
        assert_eq!(arrow_value_to_json(&large, 0), serde_json::json!([7]));

        let fixed = arrow_array::FixedSizeListArray::from_iter_primitive::<Int64Type, _, _>(
            vec![Some(vec![Some(1), Some(2)])],
            2,
        );
        assert_eq!(arrow_value_to_json(&fixed, 0), serde_json::json!([1, 2]));
    }

    #[test]
    fn map_values_are_json_objects_with_string_keys() {
        use arrow_array::builder::{Int64Builder, MapBuilder, StringBuilder};
        let mut b = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        b.keys().append_value("a");
        b.values().append_value(1);
        b.keys().append_value("b");
        b.values().append_null();
        b.append(true).unwrap();
        b.append(false).unwrap();
        let arr = b.finish();
        assert_eq!(
            arrow_value_to_json(&arr, 0),
            serde_json::json!({ "a": 1, "b": null })
        );
        assert_eq!(arrow_value_to_json(&arr, 1), serde_json::Value::Null);

        let mut b = MapBuilder::new(None, Int64Builder::new(), StringBuilder::new());
        b.keys().append_value(10);
        b.values().append_value("x");
        b.append(true).unwrap();
        assert_eq!(
            arrow_value_to_json(&b.finish(), 0),
            serde_json::json!({ "10": "x" })
        );
    }

    /// Unnamed struct fields are anonymous row fields, as in Trino's
    /// `array(row(varchar, bigint))` for `map_entries`.
    #[test]
    fn unnamed_struct_fields_are_anonymous_row_fields() {
        use std::sync::Arc;

        use arrow_schema::Fields;

        let anon = DataType::Struct(Fields::from(vec![
            Field::new("", DataType::Utf8, true),
            Field::new("", DataType::Int64, true),
        ]));
        assert_eq!(arrow_to_trino_type(&anon), "row(varchar,bigint)");
        let list = DataType::List(Arc::new(Field::new("item", anon, true)));
        assert_eq!(arrow_to_trino_type(&list), "array(row(varchar,bigint))");
        let named = DataType::Struct(Fields::from(vec![Field::new("a", DataType::Int64, true)]));
        assert_eq!(arrow_to_trino_type(&named), "row(a bigint)");
    }

    /// #849: a variant cell is sent as its JSON text, not as a row of two
    /// binaries; a NULL variant is JSON null.
    #[test]
    fn variant_values_are_json_text() {
        use std::sync::Arc;

        use arrow_array::{Array, ArrayRef, StringArray};

        let text: ArrayRef = Arc::new(StringArray::from(vec![Some(r#"{"a": [1, "x"]}"#), None]));
        let variants = parquet_variant_compute::json_to_variant(&text)
            .unwrap()
            .into_inner();
        assert!(is_variant_storage(variants.data_type()));
        assert_eq!(
            arrow_value_to_json(&variants, 0),
            serde_json::Value::String(r#"{"a":[1,"x"]}"#.to_string())
        );
        assert_eq!(arrow_value_to_json(&variants, 1), serde_json::Value::Null);
    }

    #[test]
    fn struct_values_are_json_arrays_in_field_order() {
        use std::sync::Arc;

        use arrow_array::{ArrayRef, FixedSizeListArray, Int32Array, StringArray, StructArray};
        use arrow_schema::{Field, Fields};

        let fields = Fields::from(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ]);
        let arr = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(Int32Array::from(vec![Some(1), None, Some(3)])) as ArrayRef,
                Arc::new(StringArray::from(vec![Some("x"), Some("y"), None])),
            ],
            Some(vec![true, true, false].into()),
        );
        assert_eq!(arrow_value_to_json(&arr, 0), serde_json::json!([1, "x"]));
        assert_eq!(arrow_value_to_json(&arr, 1), serde_json::json!([null, "y"]));
        assert_eq!(arrow_value_to_json(&arr, 2), serde_json::Value::Null);

        // array(row(a integer, b varchar)): rows nest inside the list.
        let list = FixedSizeListArray::new(
            Arc::new(Field::new("item", DataType::Struct(fields), true)),
            2,
            Arc::new(arr.slice(0, 2)),
            None,
        );
        assert_eq!(
            arrow_value_to_json(&list, 0),
            serde_json::json!([[1, "x"], [null, "y"]])
        );
    }

    /// NaN and infinities are the strings Trino sends, not JSON null, for
    /// `double`, `real` and an array element; the decoder reads them back.
    #[test]
    fn non_finite_floats_are_trino_strings() {
        use arrow_array::types::Float64Type;
        use arrow_array::{Float32Array, Float64Array, ListArray};
        let expected = serde_json::json!(["NaN", "Infinity", "-Infinity", 1.5]);
        let doubles = Float64Array::from(vec![f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1.5]);
        let reals = Float32Array::from(vec![f32::NAN, f32::INFINITY, f32::NEG_INFINITY, 1.5]);
        for array in [&doubles as &dyn arrow_array::Array, &reals] {
            let cells: Vec<_> = (0..4).map(|row| arrow_value_to_json(array, row)).collect();
            assert_eq!(serde_json::Value::Array(cells), expected);
        }
        let list = ListArray::from_iter_primitive::<Float64Type, _, _>(vec![Some(vec![
            Some(f64::NAN),
            Some(f64::NEG_INFINITY),
        ])]);
        assert_eq!(
            arrow_value_to_json(&list, 0),
            serde_json::json!(["NaN", "-Infinity"])
        );

        let cols = [crate::types::TrinoColumn {
            name: "d".to_string(),
            r#type: "double".to_string(),
            type_signature: crate::types::type_signature_for("double"),
        }];
        let rows: Vec<Vec<serde_json::Value>> = (0..4)
            .map(|row| vec![arrow_value_to_json(&doubles, row)])
            .collect();
        let batch = crate::decode::rows_to_record_batch(&cols, &rows).unwrap();
        let back = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(back.value(0).is_nan());
        assert_eq!(back.value(1), f64::INFINITY);
        assert_eq!(back.value(2), f64::NEG_INFINITY);
    }
}
