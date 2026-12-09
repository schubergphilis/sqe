/// The one Arrow-to-Trino-JSON value encoding and the Arrow-to-Trino type
/// name live in the wire crate so the MCP endpoint and the function crate
/// share them without linking this server (review 803, #867).
pub use sqe_trino_protocol::encode::{
    arrow_to_declared_trino_type, arrow_to_trino_type, arrow_value_to_json,
};

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::DataType;

    #[test]
    fn arrow_to_trino_type_table() {
        use arrow_schema::{Field, IntervalUnit, TimeUnit};
        use std::sync::Arc;
        // (label, arrow type, trino type)
        let cases: Vec<(&str, DataType, &str)> = vec![
            (
                "test_arrow_to_trino_type_basic/variant",
                sqe_core::variant::storage_type(),
                "json",
            ),
            (
                "test_arrow_to_trino_type_basic/int64",
                DataType::Int64,
                "bigint",
            ),
            (
                "test_arrow_to_trino_type_basic/utf8",
                DataType::Utf8,
                "varchar",
            ),
            (
                "test_arrow_to_trino_type_basic/boolean",
                DataType::Boolean,
                "boolean",
            ),
            (
                "test_arrow_to_trino_type_basic/float64",
                DataType::Float64,
                "double",
            ),
            (
                "test_arrow_to_trino_type_basic/int32",
                DataType::Int32,
                "integer",
            ),
            (
                "test_arrow_to_trino_type_timestamp/us",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                "timestamp(6)",
            ),
            (
                "test_arrow_to_trino_type_timestamp/us_tz",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                "timestamp(6) with time zone",
            ),
            (
                "test_arrow_to_trino_type_timestamp/second",
                DataType::Timestamp(TimeUnit::Second, None),
                "timestamp(0)",
            ),
            (
                "test_arrow_to_trino_type_timestamp/millisecond",
                DataType::Timestamp(TimeUnit::Millisecond, None),
                "timestamp(3)",
            ),
            (
                "test_arrow_to_trino_type_timestamp/nanosecond",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                "timestamp(9)",
            ),
            (
                "test_arrow_to_trino_type_decimal",
                DataType::Decimal128(18, 2),
                "decimal(18,2)",
            ),
            // count(*) / row_number() produce UInt64; Trino types those as bigint. (#4)
            ("test_uint64_maps_to_bigint", DataType::UInt64, "bigint"),
            (
                "test_arrow_to_trino_type_extended/utf8view",
                DataType::Utf8View,
                "varchar",
            ),
            (
                "test_arrow_to_trino_type_extended/binaryview",
                DataType::BinaryView,
                "varbinary",
            ),
            (
                "test_arrow_to_trino_type_extended/time32",
                DataType::Time32(TimeUnit::Millisecond),
                "time",
            ),
            (
                "test_arrow_to_trino_type_extended/time64",
                DataType::Time64(TimeUnit::Microsecond),
                "time",
            ),
            (
                "test_arrow_to_trino_type_extended/duration",
                DataType::Duration(TimeUnit::Microsecond),
                "interval day to second",
            ),
            (
                "test_arrow_to_trino_type_extended/interval_year_month",
                DataType::Interval(IntervalUnit::YearMonth),
                "interval year to month",
            ),
            (
                "test_arrow_to_trino_type_extended/interval_day_time",
                DataType::Interval(IntervalUnit::DayTime),
                "interval day to second",
            ),
            (
                "test_arrow_to_trino_type_extended/fixed_size_binary",
                DataType::FixedSizeBinary(16),
                "varbinary",
            ),
            (
                "test_arrow_to_trino_type_extended/list",
                DataType::List(Arc::new(Field::new("item", DataType::Int32, true))),
                "array(integer)",
            ),
            (
                "test_arrow_to_trino_type_extended/map",
                DataType::Map(
                    Arc::new(Field::new(
                        "entries",
                        DataType::Struct(
                            vec![
                                Field::new("key", DataType::Utf8, false),
                                Field::new("value", DataType::Int64, true),
                            ]
                            .into(),
                        ),
                        false,
                    )),
                    false,
                ),
                "map(varchar,bigint)",
            ),
            (
                "test_arrow_to_trino_type_extended/null",
                DataType::Null,
                "unknown",
            ),
        ];
        let mut failures = Vec::new();
        for (label, dt, want) in cases {
            let got = arrow_to_trino_type(&dt);
            if got != want {
                failures.push(format!("{label}: {dt:?} -> {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Every scalar (non-nested) Arrow type SQE can put in a result.
    fn scalar_type() -> impl proptest::strategy::Strategy<Value = DataType> {
        use arrow_schema::{IntervalUnit, TimeUnit};
        use proptest::prelude::*;
        let unit = prop_oneof![
            Just(TimeUnit::Second),
            Just(TimeUnit::Millisecond),
            Just(TimeUnit::Microsecond),
            Just(TimeUnit::Nanosecond),
        ];
        prop_oneof![
            proptest::sample::select(vec![
                DataType::Boolean,
                DataType::Int8,
                DataType::UInt8,
                DataType::Int16,
                DataType::UInt16,
                DataType::Int32,
                DataType::UInt32,
                DataType::Int64,
                DataType::UInt64,
                DataType::Float16,
                DataType::Float32,
                DataType::Float64,
                DataType::Utf8,
                DataType::LargeUtf8,
                DataType::Utf8View,
                DataType::Binary,
                DataType::LargeBinary,
                DataType::BinaryView,
                DataType::FixedSizeBinary(16),
                DataType::Date32,
                DataType::Date64,
                DataType::Time32(TimeUnit::Millisecond),
                DataType::Time64(TimeUnit::Microsecond),
                DataType::Duration(TimeUnit::Microsecond),
                DataType::Interval(IntervalUnit::YearMonth),
                DataType::Interval(IntervalUnit::DayTime),
                DataType::Interval(IntervalUnit::MonthDayNano),
            ]),
            (1u8..=38)
                .prop_flat_map(|p| (Just(p), -10i8..=p as i8))
                .prop_map(|(p, s)| DataType::Decimal128(p, s)),
            (39u8..=76, 0i8..=38).prop_map(|(p, s)| DataType::Decimal256(p, s)),
            (unit, proptest::option::of(Just("UTC")))
                .prop_map(|(u, tz)| DataType::Timestamp(u, tz.map(Into::into))),
        ]
    }

    proptest::proptest! {
        /// The client side (`parse_trino_type`, which the CLI and MCP decoders
        /// use) understands every scalar type name the server emits, so no
        /// scalar column decodes as an opaque string.
        #[test]
        fn scalar_type_names_parse_back(dt in scalar_type()) {
            use sqe_trino_protocol::types::{parse_trino_type, TrinoType};
            let name = arrow_to_trino_type(&dt);
            let parsed = parse_trino_type(&name);
            proptest::prop_assert!(
                !matches!(parsed, TrinoType::Other(_)),
                "{dt:?} -> {name:?} parses as {parsed:?}"
            );
            match dt {
                DataType::Decimal128(p, s) | DataType::Decimal256(p, s) => {
                    proptest::prop_assert_eq!(
                        parsed,
                        TrinoType::Decimal { precision: p, scale: s }
                    );
                }
                DataType::Timestamp(unit, tz) => {
                    // The precision is the unit's: s 0, ms 3, us 6, ns 9.
                    let precision = match unit {
                        arrow_schema::TimeUnit::Second => 0,
                        arrow_schema::TimeUnit::Millisecond => 3,
                        arrow_schema::TimeUnit::Microsecond => 6,
                        arrow_schema::TimeUnit::Nanosecond => 9,
                    };
                    proptest::prop_assert_eq!(
                        parsed,
                        TrinoType::Timestamp { precision, with_time_zone: tz.is_some() }
                    );
                }
                _ => {}
            }
        }

        /// The JDBC driver's ClientTypeSignature rejects a parameterized
        /// `rawType` (#345): parameters belong in `arguments`.
        #[test]
        fn scalar_type_signatures_keep_parameters_out_of_raw_type(dt in scalar_type()) {
            let name = arrow_to_trino_type(&dt);
            let sig = sqe_trino_protocol::types::type_signature_for(&name);
            proptest::prop_assert!(!sig.raw_type.contains('('), "{name:?} -> {:?}", sig.raw_type);
            if let DataType::Decimal128(p, s) | DataType::Decimal256(p, s) = dt {
                let args: Vec<_> = sig.arguments.iter().map(|a| a.value.clone()).collect();
                proptest::prop_assert_eq!(
                    args,
                    vec![serde_json::json!(p), serde_json::json!(s)]
                );
            }
        }
    }

    /// Nested types of any depth: a client parses the type string the
    /// coordinator reports, so every one must be a Trino type, never the
    /// `Debug` fallback, and a container must name exactly its children.
    mod nested {
        use std::sync::Arc;

        use arrow_schema::{Field, Fields, IntervalUnit, TimeUnit};
        use proptest::prelude::*;

        use super::*;

        fn leaf() -> impl Strategy<Value = DataType> {
            prop_oneof![
                Just(DataType::Null),
                Just(DataType::Boolean),
                Just(DataType::Int8),
                Just(DataType::UInt8),
                Just(DataType::Int16),
                Just(DataType::UInt16),
                Just(DataType::Int32),
                Just(DataType::UInt32),
                Just(DataType::Int64),
                Just(DataType::UInt64),
                Just(DataType::Float16),
                Just(DataType::Float32),
                Just(DataType::Float64),
                Just(DataType::Utf8),
                Just(DataType::LargeUtf8),
                Just(DataType::Utf8View),
                Just(DataType::Binary),
                Just(DataType::LargeBinary),
                Just(DataType::BinaryView),
                (1i32..64).prop_map(DataType::FixedSizeBinary),
                Just(DataType::Date32),
                Just(DataType::Date64),
                Just(DataType::Time32(TimeUnit::Millisecond)),
                Just(DataType::Time64(TimeUnit::Microsecond)),
                Just(DataType::Timestamp(TimeUnit::Microsecond, None)),
                Just(DataType::Timestamp(
                    TimeUnit::Nanosecond,
                    Some("UTC".into())
                )),
                Just(DataType::Duration(TimeUnit::Microsecond)),
                Just(DataType::Interval(IntervalUnit::YearMonth)),
                Just(DataType::Interval(IntervalUnit::MonthDayNano)),
                (1u8..=38, 0i8..=10).prop_map(|(p, s)| DataType::Decimal128(p, s)),
                (1u8..=76, 0i8..=10).prop_map(|(p, s)| DataType::Decimal256(p, s)),
            ]
        }

        fn map_of(k: DataType, v: DataType) -> DataType {
            let entries = Fields::from(vec![
                Field::new("key", k, false),
                Field::new("value", v, true),
            ]);
            DataType::Map(
                Arc::new(Field::new("entries", DataType::Struct(entries), false)),
                false,
            )
        }

        fn nested() -> impl Strategy<Value = DataType> {
            leaf().prop_recursive(4, 32, 4, |inner| {
                prop_oneof![
                    inner
                        .clone()
                        .prop_map(|t| DataType::List(Arc::new(Field::new("item", t, true)))),
                    inner
                        .clone()
                        .prop_map(|t| DataType::LargeList(Arc::new(Field::new("item", t, true)))),
                    (inner.clone(), inner.clone()).prop_map(|(k, v)| map_of(k, v)),
                    prop::collection::vec(inner, 1..4).prop_map(|ts| {
                        DataType::Struct(
                            ts.into_iter()
                                .enumerate()
                                .map(|(i, t)| Field::new(format!("f{i}"), t, true))
                                .collect(),
                        )
                    }),
                ]
            })
        }

        proptest! {
            /// No `Debug` fallback leaks out: Trino type names are lowercase
            /// words, digits and `(),_ `, with balanced parentheses.
            #[test]
            fn every_type_renders_as_a_trino_type(t in nested()) {
                let s = arrow_to_trino_type(&t);
                prop_assert!(
                    s.chars().all(|c| c.is_ascii_lowercase()
                        || c.is_ascii_digit()
                        || "(),_ ".contains(c)),
                    "{t:?} -> {s}"
                );
                let mut depth = 0i32;
                for c in s.chars() {
                    depth += match c { '(' => 1, ')' => -1, _ => 0 };
                    prop_assert!(depth >= 0, "{s}");
                }
                prop_assert_eq!(depth, 0, "{}", s);
            }

            /// A container's type is built from its children's, so nesting
            /// never changes how an element type is reported.
            #[test]
            fn containers_compose_their_children(k in nested(), v in nested()) {
                let (ks, vs) = (arrow_to_trino_type(&k), arrow_to_trino_type(&v));
                let list = DataType::List(Arc::new(Field::new("item", v.clone(), true)));
                prop_assert_eq!(arrow_to_trino_type(&list), format!("array({vs})"));
                prop_assert_eq!(
                    arrow_to_trino_type(&map_of(k.clone(), v.clone())),
                    format!("map({ks},{vs})")
                );
                let row = DataType::Struct(Fields::from(vec![
                    Field::new("a", k, true),
                    Field::new("b", v, true),
                ]));
                prop_assert_eq!(arrow_to_trino_type(&row), format!("row(a {ks},b {vs})"));
            }

            /// The JDBC driver's ClientTypeSignature rejects a `rawType`
            /// holding `<`, `>` or `,`: at every depth the base name goes
            /// in `rawType` and the children in `arguments`.
            #[test]
            fn nested_type_signatures_keep_parameters_out_of_raw_type(t in nested()) {
                fn raw_types(v: &serde_json::Value, out: &mut Vec<String>) {
                    match v {
                        serde_json::Value::Object(m) => {
                            if let Some(serde_json::Value::String(raw)) = m.get("rawType") {
                                out.push(raw.clone());
                            }
                            m.values().for_each(|c| raw_types(c, out));
                        }
                        serde_json::Value::Array(a) => a.iter().for_each(|c| raw_types(c, out)),
                        _ => {}
                    }
                }
                let name = arrow_to_trino_type(&t);
                let sig = sqe_trino_protocol::types::type_signature_for(&name);
                let expected_base = match &t {
                    DataType::List(_) | DataType::LargeList(_) => Some("array"),
                    DataType::Map(..) => Some("map"),
                    DataType::Struct(_) => Some("row"),
                    _ => None,
                };
                if let Some(base) = expected_base {
                    prop_assert_eq!(sig.raw_type.as_str(), base, "{}", name);
                }
                let mut raws = Vec::new();
                raw_types(&serde_json::to_value(&sig).unwrap(), &mut raws);
                for raw in raws {
                    prop_assert!(
                        !raw.contains(['(', ')', ',', '<', '>']),
                        "{name} -> rawType {raw:?}"
                    );
                }
            }

            /// Any field name survives the trip through the `row(...)` type
            /// string into the signature's `fieldName`, however it is
            /// spelled, and the field's type is signed as if it stood alone.
            #[test]
            fn row_field_names_round_trip_through_the_signature(
                field in "[a-zA-Z0-9 ,\"()_]{1,8}",
                t in nested(),
            ) {
                let row = DataType::Struct(Fields::from(vec![
                    Field::new(field.clone(), t.clone(), true),
                    Field::new("z", DataType::Int64, true),
                ]));
                let name = arrow_to_trino_type(&row);
                let sig = serde_json::to_value(
                    sqe_trino_protocol::types::type_signature_for(&name),
                ).unwrap();
                let args = sig["arguments"].as_array().unwrap();
                prop_assert_eq!(args.len(), 2, "{}", name);
                prop_assert_eq!(&args[0]["value"]["fieldName"]["name"], &serde_json::json!(field), "{}", name);
                let alone = serde_json::to_value(
                    sqe_trino_protocol::types::type_signature_for(&arrow_to_trino_type(&t)),
                ).unwrap();
                prop_assert_eq!(&args[0]["value"]["typeSignature"], &alone, "{}", name);
                prop_assert_eq!(&args[1]["value"]["fieldName"]["name"], &serde_json::json!("z"));
            }
        }
    }
}
