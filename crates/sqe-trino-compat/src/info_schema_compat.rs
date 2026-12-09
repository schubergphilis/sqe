//! Trino-compatibility layer over DataFusion's built-in `information_schema`.
//!
//! We keep DataFusion's standard built-in `information_schema` (it serves every
//! catalog uniformly and survives without live Iceberg connectivity). It has
//! two traits that break BI tools speaking the Trino protocol, which this layer
//! corrects on the HTTP result boundary only:
//!
//!  1. `data_type` is rendered with Arrow display names (`Utf8`, `Int64`,
//!     `Timestamp(µs)`) -- Trino clients parse these as Trino SQL type names
//!     and fall back to "unknown", breaking schema sync. We translate them.
//!  2. The built-in is global: it merges every catalog, including SQE's
//!     internal `system`/`datafusion` catalogs, so a BI tool filtering only by
//!     `table_schema` sees engine internals. We scope the listing to the
//!     session catalog (or, absent one, drop the internal catalogs).
//!
//! This runs only for statements the SQL front door classified as metadata
//! reads (`sqe_sql::NormalizedSql::is_metadata_query`, decided from the AST:
//! an `information_schema` relation, `SHOW COLUMNS` or `DESCRIBE <table>`) on
//! the Trino path; Flight SQL metadata RPCs build Arrow directly and are
//! untouched. Qualifying an unqualified `information_schema.<x>` with the
//! session catalog (#2) is likewise an AST pass in the front door
//! (`sqe_sql::qualify_information_schema`), so literals and comments that
//! mention `information_schema` are never touched (finding 704).

use std::sync::Arc;

use arrow_array::{Array, BooleanArray, RecordBatch, StringArray};

/// Internal catalogs the built-in `information_schema` exposes that a Trino BI
/// client should never see.
const INTERNAL_CATALOGS: [&str; 2] = ["system", "datafusion"];

/// Map a DataFusion Arrow type display string to the declared Trino type
/// name. The string is parsed back to the Arrow type and named by the same
/// mapper as the wire columns and `typeof`, so `information_schema` agrees
/// with what a client reads (`timestamp(6)`, `array(bigint)`,
/// `row(a integer)`), except that a variant is `variant`, as declared.
/// A string Arrow cannot parse passes through unchanged rather than being
/// mangled.
pub fn arrow_display_to_trino_type(s: &str) -> String {
    match parse_arrow_display(s) {
        Some(dt) => sqe_trino_protocol::encode::arrow_to_declared_trino_type(&dt),
        None => s.to_string(),
    }
}

/// The column type `SHOW CREATE TABLE` writes for an Arrow type display
/// string ([`sqe_trino_protocol::encode::arrow_to_ddl_trino_type`]), or the
/// string unchanged when Arrow cannot parse it.
pub fn arrow_display_to_ddl_type(s: &str) -> String {
    match parse_arrow_display(s) {
        Some(dt) => sqe_trino_protocol::encode::arrow_to_ddl_trino_type(&dt),
        None => s.to_string(),
    }
}

/// The Arrow type behind a display string, as DataFusion's
/// `information_schema` prints it.
fn parse_arrow_display(s: &str) -> Option<arrow_schema::DataType> {
    strip_field_metadata(s.trim()).parse().ok()
}

/// Drop the `, metadata: {..}` a nested field prints (Iceberg's
/// `PARQUET:field_id` on every nested field), which Arrow's type parser
/// does not read back. Quoted names and values are skipped whole, so a field
/// named `metadata` or a value holding a brace is left alone.
fn strip_field_metadata(s: &str) -> String {
    const MARKER: &str = ", metadata: {";
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(c) = rest.chars().next() {
        if c == '"' || c == '\'' {
            let len = quoted_len(rest, c);
            out.push_str(&rest[..len]);
            rest = &rest[len..];
        } else if rest.starts_with(MARKER) {
            let mut body = &rest[MARKER.len()..];
            while let Some(c) = body.chars().next() {
                if c == '}' {
                    body = &body[1..];
                    break;
                }
                let len = if c == '"' || c == '\'' {
                    quoted_len(body, c)
                } else {
                    c.len_utf8()
                };
                body = &body[len..];
            }
            rest = body;
        } else {
            out.push(c);
            rest = &rest[c.len_utf8()..];
        }
    }
    out
}

/// Byte length of the quoted string `s` starts with, quotes included; a
/// backslash escapes the next character. An unterminated quote runs to the end.
fn quoted_len(s: &str, quote: char) -> usize {
    let mut escaped = false;
    for (i, c) in s.char_indices().skip(1) {
        if escaped {
            escaped = false;
        } else if c == '\\' {
            escaped = true;
        } else if c == quote {
            return i + c.len_utf8();
        }
    }
    s.len()
}

/// Normalize an `information_schema` result for Trino clients: translate the
/// `data_type` column to Trino type names and scope the catalog listing.
///
/// `session_catalog` is the catalog on the connection (`X-Trino-Catalog`); when
/// present, only rows for that catalog are kept. When absent, internal catalogs
/// are dropped but real catalogs remain.
pub fn apply_info_schema_compat(
    batches: Vec<RecordBatch>,
    session_catalog: Option<&str>,
) -> Vec<RecordBatch> {
    batches
        .into_iter()
        .map(|b| scope_catalog(translate_data_type(b), session_catalog))
        .collect()
}

/// Reshape a SHOW COLUMNS / DESCRIBE result from SQE's
/// `[column_name, data_type, is_nullable]` to Trino's
/// `[Column, Type, Extra, Comment]`. The `data_type` values must already be
/// Trino type names (run [`apply_info_schema_compat`] first). Batches whose
/// shape doesn't match are returned unchanged. The server gates the call on
/// the statement being `SHOW COLUMNS` or `DESCRIBE <table>` in the AST, so
/// plain `information_schema.columns` selects keep their native column names.
pub fn reshape_describe_to_trino(batches: Vec<RecordBatch>) -> Vec<RecordBatch> {
    batches.into_iter().map(reshape_describe_batch).collect()
}

fn reshape_describe_batch(batch: RecordBatch) -> RecordBatch {
    let schema = batch.schema();
    let (Ok(name_idx), Ok(type_idx)) =
        (schema.index_of("column_name"), schema.index_of("data_type"))
    else {
        return batch;
    };
    let n = batch.num_rows();
    let empty: arrow_array::ArrayRef = Arc::new(StringArray::from(vec![""; n]));
    // The coordinator's SHOW COLUMNS layout carries the column comment.
    let comment = schema
        .index_of("comment")
        .ok()
        .filter(|&i| schema.field(i).data_type() == &arrow_schema::DataType::Utf8)
        .map_or_else(|| empty.clone(), |i| batch.column(i).clone());
    let out_schema = Arc::new(arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("Column", arrow_schema::DataType::Utf8, false),
        arrow_schema::Field::new("Type", arrow_schema::DataType::Utf8, false),
        arrow_schema::Field::new("Extra", arrow_schema::DataType::Utf8, true),
        arrow_schema::Field::new("Comment", arrow_schema::DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        out_schema,
        vec![
            batch.column(name_idx).clone(),
            batch.column(type_idx).clone(),
            empty,
            comment,
        ],
    )
    .unwrap_or(batch)
}

/// Replace the Arrow display strings in a `data_type` column with Trino names.
fn translate_data_type(batch: RecordBatch) -> RecordBatch {
    let schema = batch.schema();
    let idx = match schema.index_of("data_type") {
        Ok(i) => i,
        Err(_) => return batch,
    };
    let col = match batch.column(idx).as_any().downcast_ref::<StringArray>() {
        Some(c) => c,
        None => return batch,
    };
    let translated: StringArray = col
        .iter()
        .map(|v| v.map(arrow_display_to_trino_type))
        .collect();
    let mut cols = batch.columns().to_vec();
    cols[idx] = Arc::new(translated);
    RecordBatch::try_new(schema, cols).unwrap_or(batch)
}

/// Drop catalogs a Trino client should not see: scope to the session catalog
/// when set, otherwise hide the engine-internal catalogs.
fn scope_catalog(batch: RecordBatch, session_catalog: Option<&str>) -> RecordBatch {
    let schema = batch.schema();
    let cat_idx = schema
        .index_of("table_catalog")
        .or_else(|_| schema.index_of("catalog_name"));
    let cat_idx = match cat_idx {
        Ok(i) => i,
        Err(_) => return batch,
    };
    let col = match batch.column(cat_idx).as_any().downcast_ref::<StringArray>() {
        Some(c) => c,
        None => return batch,
    };
    // `system` is SQE's virtual schemas plus, when one exists, a Polaris
    // catalog of that name (#901): only the virtual rows are internal.
    let schema_col = schema
        .index_of("table_schema")
        .or_else(|_| schema.index_of("schema_name"))
        .ok()
        .and_then(|i| batch.column(i).as_any().downcast_ref::<StringArray>());
    let internal = |i: usize, catalog: &str| {
        if catalog == sqe_core::system_catalog::SYSTEM_CATALOG {
            return match schema_col {
                Some(s) if !s.is_null(i) => {
                    sqe_core::system_catalog::is_virtual_system_ref(catalog, s.value(i))
                }
                _ => true,
            };
        }
        INTERNAL_CATALOGS.contains(&catalog)
    };
    let mask: BooleanArray = (0..col.len())
        .map(|i| {
            if col.is_null(i) {
                return Some(true);
            }
            let v = col.value(i);
            Some(match session_catalog {
                Some(sc) => v == sc,
                None => !internal(i, v),
            })
        })
        .collect();
    match arrow::compute::filter_record_batch(&batch, &mask) {
        Ok(filtered) => filtered,
        Err(_) => batch,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::RecordBatch;
    use arrow_schema::{DataType, Field, Schema};

    #[test]
    fn describe_reshape_to_trino_columns() {
        // [column_name, data_type, is_nullable] -> [Column, Type, Extra, Comment]
        let schema = Arc::new(Schema::new(vec![
            Field::new("column_name", DataType::Utf8, false),
            Field::new("data_type", DataType::Utf8, false),
            Field::new("is_nullable", DataType::Utf8, false),
        ]));
        let b = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["id", "name"])),
                Arc::new(StringArray::from(vec!["bigint", "varchar"])),
                Arc::new(StringArray::from(vec!["NO", "YES"])),
            ],
        )
        .unwrap();
        let out = reshape_describe_to_trino(vec![b]);
        let s = out[0].schema();
        assert_eq!(
            s.fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec!["Column", "Type", "Extra", "Comment"]
        );
        assert_eq!(out[0].num_rows(), 2);
    }

    #[test]
    fn describe_reshape_keeps_the_comment() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("column_name", DataType::Utf8, false),
            Field::new("data_type", DataType::Utf8, false),
            Field::new("is_nullable", DataType::Utf8, false),
            Field::new("comment", DataType::Utf8, true),
        ]));
        let b = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["id", "name"])),
                Arc::new(StringArray::from(vec!["bigint", "varchar"])),
                Arc::new(StringArray::from(vec!["NO", "YES"])),
                Arc::new(StringArray::from(vec![Some("order id"), None])),
            ],
        )
        .unwrap();
        let out = reshape_describe_to_trino(vec![b]);
        let comment = out[0]
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(comment.value(0), "order id");
        assert!(comment.is_null(1));
    }

    #[test]
    fn trino_type_mapping_is_idempotent() {
        // The coordinator maps DESCRIBE types to Trino names and the Trino
        // front end maps them again; a second pass must not change them.
        for arrow in [
            "Int32",
            "Int64",
            "Utf8",
            "Boolean",
            "Date32",
            "Decimal128(10, 2)",
            "Timestamp(Microsecond, None)",
            "Timestamp(Microsecond, Some(\"UTC\"))",
            "List(Int64)",
            "Struct(\"a\": Int32, \"b\": Utf8)",
        ] {
            let once = arrow_display_to_trino_type(arrow);
            assert_ne!(once, arrow, "{arrow} did not map");
            assert_eq!(arrow_display_to_trino_type(&once), once, "{arrow}");
        }
    }

    // ── type mapping (ground truth from the live stack discriminator) ──────
    #[test]
    fn arrow_display_to_trino_type_table() {
        // (label, arrow display string, trino type)
        let cases = [
            (
                "maps_known_arrow_display_strings/Boolean",
                "Boolean",
                "boolean",
            ),
            ("maps_known_arrow_display_strings/Int8", "Int8", "tinyint"),
            (
                "maps_known_arrow_display_strings/Int16",
                "Int16",
                "smallint",
            ),
            ("maps_known_arrow_display_strings/Int32", "Int32", "integer"),
            ("maps_known_arrow_display_strings/Int64", "Int64", "bigint"),
            (
                "maps_known_arrow_display_strings/Float32",
                "Float32",
                "real",
            ),
            (
                "maps_known_arrow_display_strings/Float64",
                "Float64",
                "double",
            ),
            ("maps_known_arrow_display_strings/Utf8", "Utf8", "varchar"),
            (
                "maps_known_arrow_display_strings/LargeUtf8",
                "LargeUtf8",
                "varchar",
            ),
            ("maps_known_arrow_display_strings/Date32", "Date32", "date"),
            (
                "maps_known_arrow_display_strings/LargeBinary",
                "LargeBinary",
                "varbinary",
            ),
            (
                "maps_known_arrow_display_strings/Decimal128",
                "Decimal128(10, 2)",
                "decimal(10,2)",
            ),
            (
                "maps_known_arrow_display_strings/Time64",
                "Time64(µs)",
                "time",
            ),
            (
                "maps_known_arrow_display_strings/Timestamp",
                "Timestamp(µs)",
                "timestamp(6)",
            ),
            (
                "maps_known_arrow_display_strings/TimestampTz",
                "Timestamp(µs, \"+00:00\")",
                "timestamp(6) with time zone",
            ),
            (
                "unknown_type_passes_through",
                "SomeFutureType",
                "SomeFutureType",
            ),
            (
                "composite_types_map_to_trino_kinds/variant",
                r#"Struct("metadata": non-null Binary, "value": non-null Binary)"#,
                "variant",
            ),
            (
                "composite_types_map_to_trino_kinds/row",
                r#"Struct("metadata": Utf8, "value": Binary)"#,
                "row(metadata varchar,value varbinary)",
            ),
            (
                "composite_types_map_to_trino_kinds/row_extra_field",
                r#"Struct("metadata": Binary, "value": Binary, "x": Int32)"#,
                "row(metadata varbinary,value varbinary,x integer)",
            ),
        ];
        let mut failures = Vec::new();
        for (label, input, want) in cases {
            let got = arrow_display_to_trino_type(input);
            if got != want {
                failures.push(format!(
                    "{label}: input {input}: got {got:?}, want {want:?}"
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// `information_schema` names every type as the wire columns do, read
    /// from the Arrow type itself, except that a variant is `variant`.
    #[test]
    fn display_string_matches_the_wire_type_name() {
        use arrow_schema::{Fields, TimeUnit};
        use std::collections::HashMap;
        let field_id = |f: Field, id: &str| {
            f.with_metadata(HashMap::from([(
                "PARQUET:field_id".to_string(),
                id.to_string(),
            )]))
        };
        let variant = DataType::Struct(Fields::from(vec![
            Field::new("metadata", DataType::Binary, false),
            Field::new("value", DataType::Binary, false),
        ]));
        let types = [
            DataType::UInt8,
            DataType::UInt64,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Decimal128(38, 0),
            DataType::List(Arc::new(field_id(
                Field::new("element", DataType::Int64, false),
                "3",
            ))),
            DataType::Struct(Fields::from(vec![
                field_id(Field::new("a", DataType::Int32, true), "4"),
                field_id(Field::new("Odd, name {", DataType::Utf8, true), "5"),
            ])),
            DataType::Map(
                Arc::new(Field::new(
                    "key_value",
                    DataType::Struct(Fields::from(vec![
                        field_id(Field::new("key", DataType::Utf8, false), "6"),
                        field_id(Field::new("value", DataType::Float64, true), "7"),
                    ])),
                    false,
                )),
                false,
            ),
        ];
        for dt in types {
            assert_eq!(
                arrow_display_to_trino_type(&dt.to_string()),
                sqe_trino_protocol::encode::arrow_to_trino_type(&dt),
                "display {dt}"
            );
        }
        let nested = DataType::List(Arc::new(field_id(Field::new("v", variant, true), "8")));
        assert_eq!(
            arrow_display_to_trino_type(&nested.to_string()),
            "array(variant)"
        );
    }

    /// A timestamp's precision is its unit's in every spelling, so SHOW
    /// CREATE TABLE recreates the table as it was and information_schema
    /// agrees with the wire.
    #[test]
    fn ddl_type_keeps_the_timestamp_unit() {
        assert_eq!(arrow_display_to_ddl_type("Timestamp(ns)"), "timestamp(9)");
        assert_eq!(
            arrow_display_to_ddl_type("Timestamp(µs, \"UTC\")"),
            "timestamp(6) with time zone"
        );
        assert_eq!(arrow_display_to_trino_type("Timestamp(ns)"), "timestamp(9)");
        assert_eq!(arrow_display_to_trino_type("Timestamp(ms)"), "timestamp(3)");
        assert_eq!(
            arrow_display_to_ddl_type(r#"Struct("metadata": Binary, "value": Binary)"#),
            "variant"
        );
        assert_eq!(
            arrow_display_to_ddl_type("SomeFutureType"),
            "SomeFutureType"
        );
    }

    // ── result normalization ───────────────────────────────────────────────
    fn columns_batch(names: &[&str], types: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("column_name", DataType::Utf8, false),
            Field::new("data_type", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(names.to_vec())),
                Arc::new(StringArray::from(types.to_vec())),
            ],
        )
        .unwrap()
    }

    fn data_type_values(b: &RecordBatch) -> Vec<String> {
        let idx = b.schema().index_of("data_type").unwrap();
        let col = b
            .column(idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        (0..col.len()).map(|i| col.value(i).to_string()).collect()
    }

    #[test]
    fn translates_data_type_column() {
        let b = columns_batch(&["a", "b"], &["Int64", "Utf8"]);
        let out = apply_info_schema_compat(vec![b], None);
        assert_eq!(data_type_values(&out[0]), vec!["bigint", "varchar"]);
    }

    fn tables_batch(catalogs: &[&str], schemas: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("table_catalog", DataType::Utf8, false),
            Field::new("table_schema", DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(catalogs.to_vec())),
                Arc::new(StringArray::from(schemas.to_vec())),
            ],
        )
        .unwrap()
    }

    fn catalog_values(b: &RecordBatch) -> Vec<String> {
        let idx = b.schema().index_of("table_catalog").unwrap();
        let col = b
            .column(idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        (0..col.len()).map(|i| col.value(i).to_string()).collect()
    }

    #[test]
    fn apply_info_schema_compat_scope_table() {
        // (label, catalogs, schemas, session catalog, kept catalogs, kept schemas
        // (None = not asserted))
        type Case = (
            &'static str,
            &'static [&'static str],
            &'static [&'static str],
            Option<&'static str>,
            &'static [&'static str],
            Option<&'static [&'static str]>,
        );
        let cases: [Case; 3] = [
            (
                "scopes_to_session_catalog_when_set",
                &["iceberg", "iceberg", "system", "datafusion"],
                &["default", "sales", "jdbc", "information_schema"],
                Some("iceberg"),
                &["iceberg", "iceberg"],
                None,
            ),
            (
                "drops_internal_catalogs_when_no_session_catalog",
                &["iceberg", "system", "datafusion"],
                &["default", "jdbc", "information_schema"],
                None,
                &["iceberg"],
                None,
            ),
            // #901: `system.access` is a Polaris catalog `system`; only SQE's
            // virtual schemas under `system` are internal.
            (
                "keeps_polaris_system_schemas_when_no_session_catalog",
                &["system", "system", "system", "datafusion"],
                &["runtime", "access", "information_schema", "public"],
                None,
                &["system"],
                Some(&["access"]),
            ),
        ];
        let mut failures = Vec::new();
        for (label, catalogs, schemas, session, want_catalogs, want_schemas) in cases {
            let b = tables_batch(catalogs, schemas);
            let out = apply_info_schema_compat(vec![b], session);
            let got = catalog_values(&out[0]);
            if got != want_catalogs {
                failures.push(format!("{label}: catalogs {got:?}, want {want_catalogs:?}"));
            }
            if let Some(want) = want_schemas {
                let col = out[0]
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                let got: Vec<&str> = (0..col.len()).map(|i| col.value(i)).collect();
                if got != want {
                    failures.push(format!("{label}: schemas {got:?}, want {want:?}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn passthrough_when_no_relevant_columns() {
        // A normal query result (no data_type / table_catalog) is unchanged.
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let b = RecordBatch::try_new(
            schema,
            vec![Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let out = apply_info_schema_compat(vec![b], Some("iceberg"));
        assert_eq!(out[0].num_rows(), 3);
    }

    // ── information_schema qualification on the Trino path (#2, 704) ───────
    //
    // The qualification itself is `sqe_sql::qualify_information_schema`, an
    // AST pass the SQL front door runs when the session has a catalog. These
    // tests drive it exactly the way the Trino server does, so they pin the
    // behaviour the wire sees: relations are qualified, literals, comments and
    // identifier substrings are not.

    use sqe_sql::{SqlFrontDoor, WireDialect};

    fn qualify(sql: &str, session_catalog: Option<&str>) -> String {
        SqlFrontDoor::new(WireDialect::Trino)
            .with_session_catalog(session_catalog)
            .normalize(sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .sql()
            .to_string()
    }

    fn qualifier(catalog: &str) -> String {
        format!("\"{}\".information_schema", catalog.replace('"', "\"\""))
    }

    #[test]
    fn qualify_exact_output_table() {
        // (label, sql, session catalog, exact output)
        let cases: [(&str, &str, Option<&str>, &str); 7] = [
            (
                "qualifies_unqualified_information_schema",
                "SELECT table_name FROM information_schema.tables WHERE table_schema='gold'",
                Some("ws_energy_co"),
                "SELECT table_name FROM \"ws_energy_co\".information_schema.tables WHERE table_schema = 'gold'",
            ),
            (
                "leaves_identifier_substring_unchanged",
                "SELECT * FROM my_information_schema.t",
                Some("ws_energy_co"),
                "SELECT * FROM my_information_schema.t",
            ),
            (
                "no_session_catalog_is_noop",
                "SELECT * FROM information_schema.tables",
                None,
                "SELECT * FROM information_schema.tables",
            ),
            (
                "case_insensitive_preserves_original_case",
                "SELECT * FROM INFORMATION_SCHEMA.TABLES",
                Some("ws"),
                "SELECT * FROM \"ws\".INFORMATION_SCHEMA.TABLES",
            ),
            // The X-Trino-Catalog header is attacker-controlled. A double-quote
            // in the value must be doubled so it cannot close the quoted
            // identifier and inject SQL into the rewritten statement. The raw
            // breakout sequence `evil".oops` must not appear in the output.
            (
                "malicious_session_catalog_cannot_break_out_of_quoted_identifier",
                "SELECT * FROM information_schema.tables",
                Some("evil\".oops--"),
                "SELECT * FROM \"evil\"\".oops--\".information_schema.tables",
            ),
            // #630: `"information_schema".tables` names the same relation as the
            // bare form; the AST pass sees the identifier value, not the quoting.
            (
                "quoted_information_schema_identifier_is_qualified_too",
                "SELECT * FROM \"information_schema\".tables",
                Some("ws"),
                "SELECT * FROM \"ws\".\"information_schema\".tables",
            ),
            // #630: a leading comment used to defeat prefix detection. It is
            // dropped when the AST is re-serialized, the documented cost of any
            // rewrite firing.
            (
                "leading_comment_does_not_block_qualification",
                "-- list tables )\nSELECT * FROM information_schema.tables",
                Some("ws"),
                "SELECT * FROM \"ws\".information_schema.tables",
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, session, want) in cases {
            let out = qualify(sql, session);
            if out != want {
                failures.push(format!("{label}: got {out:?}, want {want:?}"));
            }
            if label.starts_with("malicious") && out.contains("evil\".oops") {
                failures.push(format!("{label}: breakout present: {out}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn leaves_already_qualified_unchanged() {
        let out = qualify(
            "SELECT 1 FROM ws_energy_co.information_schema.columns",
            Some("ws_energy_co"),
        );
        assert!(!out.contains(&qualifier("ws_energy_co")), "{out}");
        assert!(
            out.contains("FROM ws_energy_co.information_schema.columns"),
            "{out}"
        );
    }

    #[test]
    fn leaves_string_literal_unchanged() {
        let out = qualify(
            "SELECT 1 WHERE table_schema = 'information_schema'",
            Some("ws_energy_co"),
        );
        assert!(!out.contains(&qualifier("ws_energy_co")), "{out}");
        assert!(out.contains("'information_schema'"), "{out}");
    }

    #[test]
    fn qualifies_multiple_occurrences() {
        let out = qualify(
            "SELECT * FROM information_schema.tables t JOIN information_schema.columns c ON true",
            Some("ws"),
        );
        assert_eq!(out.matches(&qualifier("ws")).count(), 2, "{out}");
        assert!(out.contains("\"ws\".information_schema.tables"), "{out}");
        assert!(out.contains("\"ws\".information_schema.columns"), "{out}");
    }

    // ── Adversarial inputs: comments, quoted identifiers, literals (#630) ──

    /// Finding 704 acceptance: `'information_schema.tables'` in a WHERE clause
    /// is a value the query compares against, not a relation, and keeps its
    /// bytes.
    #[test]
    fn information_schema_dot_inside_literal_is_untouched() {
        let out = qualify(
            "SELECT 1 WHERE table_schema = 'information_schema.tables'",
            Some("ws"),
        );
        assert!(!out.contains(&qualifier("ws")), "{out}");
        assert!(out.contains("= 'information_schema.tables'"), "{out}");

        // Returned verbatim when nothing else rewrites the statement.
        let sql = "SELECT * FROM t WHERE note LIKE '%information_schema.%'";
        assert_eq!(qualify(sql, Some("ws")), sql);
    }

    #[test]
    fn information_schema_dot_inside_comment_is_untouched() {
        let sql = "SELECT * FROM t -- see information_schema.tables";
        assert_eq!(qualify(sql, Some("ws")), sql);

        let out = qualify("-- see information_schema.tables\nSELECT 1", Some("ws"));
        assert!(!out.contains(&qualifier("ws")), "{out}");
    }

    mod props {
        use super::*;
        use proptest::prelude::*;

        /// Scanner-hostile bytes with no quotes and no `*`, plus the needle
        /// itself in both cases and followed by a dot.
        fn payload() -> impl Strategy<Value = String> {
            prop::collection::vec(
                prop_oneof![
                    Just(")".to_string()),
                    Just(".".to_string()),
                    Just(" information_schema".to_string()),
                    Just(" INFORMATION_SCHEMA.".to_string()),
                    Just("information_schema.tables".to_string()),
                    Just("x_information_schema.".to_string()),
                    Just(" -- ".to_string()),
                    Just(" /* ".to_string()),
                    "[a-z0-9 ]{1,4}",
                ],
                1..6,
            )
            .prop_map(|parts| parts.concat())
        }

        fn catalog() -> impl Strategy<Value = String> {
            prop_oneof![
                "[a-z][a-z0-9_]{0,8}",
                Just("evil\".oops--".to_string()),
                Just("ws energy".to_string()),
            ]
        }

        fn literal() -> impl Strategy<Value = String> {
            payload().prop_map(|p| format!("'{p}'"))
        }

        fn line_comment() -> impl Strategy<Value = String> {
            payload().prop_map(|p| format!("--{p}\n"))
        }

        fn block_comment() -> impl Strategy<Value = String> {
            payload().prop_map(|p| format!("/*{}*/", p.replace("/*", "/ *")))
        }

        proptest! {
            /// (a) A literal's bytes survive the rewrite untouched, and exactly
            /// the one relation is qualified, however hostile the literal and
            /// the surrounding comments look to a text scanner.
            #[test]
            fn literal_bytes_survive_the_rewrite(
                l in literal(),
                lc in line_comment(),
                bc in block_comment(),
                cat in catalog(),
            ) {
                let sql = format!("{lc}SELECT {l} AS v FROM information_schema.tables {bc}");
                let out = qualify(&sql, Some(&cat));
                prop_assert!(out.contains(&l), "literal changed: {out}");
                prop_assert_eq!(out.matches(&qualifier(&cat)).count(), 1, "{}", out);
            }

            /// (b) With no relation to qualify, comments and literals that
            /// mention the needle leave the statement byte-identical.
            #[test]
            fn needle_in_literal_or_comment_is_identity(
                l in literal(),
                lc in line_comment(),
                bc in block_comment(),
                cat in catalog(),
            ) {
                let sql = format!("{lc}SELECT * FROM t WHERE x = {l} {bc}");
                prop_assert_eq!(qualify(&sql, Some(&cat)), sql);
            }
        }
    }
}
