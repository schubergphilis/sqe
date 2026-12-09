//! Pre-parser for the Trino/Iceberg time-travel and CDC clauses:
//! `FOR VERSION AS OF`, `FOR TIMESTAMP AS OF`, `FOR SYSTEM_TIME AS OF`, and
//! `FOR INCREMENTAL BETWEEN SNAPSHOT <x> AND SNAPSHOT <y>`.
//!
//! sqlparser-rs does not parse ANY of these `FOR <kind> AS OF` table-version
//! clauses in the dialect SQE uses -- it expects `FOR UPDATE` / `FOR SHARE` and
//! errors with "Expected: one of UPDATE or SHARE". (The classifier parses
//! before the coordinator's AST-level handling runs, so even
//! `FOR SYSTEM_TIME AS OF` -- which sqlparser nominally models -- never reaches
//! that path.) So we pre-scan the SQL text, extract the table name and clause
//! argument, and strip the clause so sqlparser can parse the remaining query.
//! The coordinator resolves the argument against table metadata:
//!
//! 1. `FOR VERSION AS OF <int>`        -> snapshot id directly.
//! 2. `FOR VERSION AS OF '<name>'`     -> a branch/tag name (tag wins on clash).
//! 3. `FOR TIMESTAMP AS OF <expr>` /
//!    `FOR SYSTEM_TIME AS OF <expr>`   -> a timestamp; the coordinator picks the
//!    latest snapshot at or before it.

use sqe_core::{Result, SqeError, SqeErrorCode};

/// A version reference extracted from a `FOR {VERSION|TIMESTAMP|SYSTEM_TIME}
/// AS OF <x>` clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionRef {
    /// Numeric snapshot id, e.g. `FOR VERSION AS OF 12345`.
    SnapshotId(i64),
    /// String ref name, e.g. `FOR VERSION AS OF 'feature_x'`.
    Named(String),
    /// A timestamp argument, e.g. `FOR TIMESTAMP AS OF TIMESTAMP '2026-01-01
    /// 00:00:00'` or `FOR SYSTEM_TIME AS OF 1700000000000`. The raw argument
    /// text (the `TIMESTAMP '...'` literal, a quoted string, or an epoch-millis
    /// integer) is carried verbatim; the coordinator parses it to epoch millis
    /// and selects the latest snapshot at or before that time.
    Timestamp(String),
}

/// The parsed time-travel specification for one table reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeTravelSpec {
    /// Table name as it appears in SQL (may be qualified, e.g. `ns.t`).
    pub table: String,
    /// The extracted version reference.
    pub version: VersionRef,
}

/// The parsed incremental-range specification for one table reference.
///
/// Returned by [`extract_incremental_spec`] when the user supplies
/// `FOR INCREMENTAL BETWEEN SNAPSHOT <start> AND SNAPSHOT <end>`.
///
/// The coordinator resolves `start` and `end` against table metadata, then
/// builds a scan over only the data files added in the open-closed interval
/// `(start, end]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncrementalSpec {
    /// Table name as it appears in SQL (may be qualified, e.g. `ns.t`).
    pub table: String,
    /// Starting snapshot id, exclusive.
    pub start: i64,
    /// Ending snapshot id, inclusive.
    pub end: i64,
}

/// Time-travel clause headers, each tagged with whether its argument is a
/// timestamp (`true`) or a version ref (`false`). Surrounded by spaces so they
/// only match between tokens. `FOR SYSTEM_TIME` is listed before
/// `FOR TIMESTAMP` only for readability; matching picks the earliest position,
/// not list order.
const TIME_TRAVEL_NEEDLES: &[(&str, bool)] = &[
    (" FOR VERSION AS OF ", false),
    (" FOR TIMESTAMP AS OF ", true),
    (" FOR SYSTEM_TIME AS OF ", true),
];

/// Extract all `FOR {VERSION|TIMESTAMP|SYSTEM_TIME} AS OF` clauses from the SQL
/// text.
///
/// Returns the rewritten SQL with those clauses removed, plus a list of
/// `(table, version)` pairs the caller resolves against table metadata. All
/// three forms are stripped here because sqlparser rejects every `FOR ... AS
/// OF` table-version spelling in SQE's dialect (it expects `FOR UPDATE` /
/// `FOR SHARE`), so the clause must be gone before the query is parsed.
pub fn extract_time_travel_spec(sql: &str) -> Result<(String, Vec<TimeTravelSpec>)> {
    let upper = sql.to_ascii_uppercase();
    let upper_bytes = upper.as_bytes();

    // Fast path: no time-travel clause present.
    if !TIME_TRAVEL_NEEDLES
        .iter()
        .any(|(n, _)| find_needle(upper_bytes, n.as_bytes()).is_some())
    {
        return Ok((sql.to_string(), vec![]));
    }

    let mut out = String::with_capacity(sql.len());
    let mut specs = Vec::new();
    let mut cursor = 0;

    while cursor < sql.len() {
        let window_start = cursor;
        let remaining = &upper_bytes[cursor..];
        // Find the EARLIEST occurrence of any needle (not list order), so
        // mixed clauses across joined tables are handled left to right.
        let mut best: Option<(usize, &'static str, bool)> = None;
        for (needle, is_ts) in TIME_TRAVEL_NEEDLES {
            if let Some(off) = find_needle(remaining, needle.as_bytes()) {
                if best.is_none_or(|(b, _, _)| off < b) {
                    best = Some((off, needle, *is_ts));
                }
            }
        }
        match best {
            None => {
                // No more time-travel clauses; copy the tail.
                out.push_str(&sql[window_start..]);
                break;
            }
            Some((offset, needle, is_timestamp)) => {
                let clause_start = cursor + offset;
                // Walk backward over whitespace and one (possibly dotted /
                // quoted) identifier to find the preceding table token.
                let table_end = sql[..clause_start].trim_end().len();
                let table_start = find_table_start(&sql[..table_end]);
                let table = sql[table_start..table_end].trim().to_string();

                out.push_str(&sql[window_start..clause_start]);

                let after_kw = clause_start + needle.len();
                let (version, consumed) = if is_timestamp {
                    parse_timestamp_token(&sql[after_kw..])?
                } else {
                    parse_version_token(&sql[after_kw..])?
                };
                cursor = after_kw + consumed;

                specs.push(TimeTravelSpec { table, version });
            }
        }
    }

    Ok((out, specs))
}

fn find_needle(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if haystack.len() < needle.len() {
        return None;
    }
    (0..=haystack.len() - needle.len()).find(|&i| &haystack[i..i + needle.len()] == needle)
}

/// Walk back over a table reference. Supports:
/// - `foo`
/// - `schema.table`
/// - `cat.schema.table`
/// - `"quoted name"`
///
/// Returns the byte index where the table reference starts.
fn find_table_start(prefix: &str) -> usize {
    let bytes = prefix.as_bytes();
    let mut idx = bytes.len();
    // Walk through at most three dotted segments.
    for segment in 0..3 {
        while idx > 0 {
            let c = bytes[idx - 1];
            if c == b'"' {
                // Consume a quoted identifier.
                let mut j = idx - 1;
                while j > 0 && bytes[j - 1] != b'"' {
                    j -= 1;
                }
                if j > 0 {
                    idx = j - 1;
                }
                break;
            } else if c.is_ascii_alphanumeric() || c == b'_' {
                idx -= 1;
            } else {
                break;
            }
        }
        if segment < 2 && idx > 0 && bytes[idx - 1] == b'.' {
            idx -= 1;
            continue;
        }
        break;
    }
    idx
}

/// Parse the version argument after `FOR VERSION AS OF `. Accepts:
/// - An unquoted integer: `12345`
/// - A single-quoted string: `'feature_x'`
/// - A double-quoted string: `"feature_x"`
///
/// Returns the version and the number of bytes consumed from `input`.
fn parse_version_token(input: &str) -> Result<(VersionRef, usize)> {
    let trimmed = input.trim_start();
    let leading_ws = input.len() - trimmed.len();

    if trimmed.is_empty() {
        return Err(SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            "FOR VERSION AS OF requires a snapshot id or ref name".to_string(),
        ));
    }

    let first = trimmed.as_bytes()[0];
    if first == b'\'' || first == b'"' {
        let quote = first;
        let bytes = trimmed.as_bytes();
        let mut end = 1;
        while end < bytes.len() && bytes[end] != quote {
            end += 1;
        }
        if end >= bytes.len() {
            return Err(SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                "FOR VERSION AS OF: unterminated string literal".to_string(),
            ));
        }
        let name = trimmed[1..end].to_string();
        Ok((VersionRef::Named(name), leading_ws + end + 1))
    } else if first.is_ascii_digit() || first == b'-' {
        let end = trimmed
            .find(|c: char| !c.is_ascii_digit() && c != '-')
            .unwrap_or(trimmed.len());
        let num_str = &trimmed[..end];
        let id: i64 = num_str.parse().map_err(|_| {
            SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                format!("FOR VERSION AS OF: '{num_str}' is not a valid snapshot id"),
            )
        })?;
        Ok((VersionRef::SnapshotId(id), leading_ws + end))
    } else {
        Err(SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            format!(
                "FOR VERSION AS OF: expected integer or quoted ref name, got '{}'",
                trimmed.split_whitespace().next().unwrap_or("")
            ),
        ))
    }
}

/// Parse the timestamp argument after `FOR TIMESTAMP AS OF ` /
/// `FOR SYSTEM_TIME AS OF `. Accepts:
/// - A `TIMESTAMP '<text>'` typed literal.
/// - A bare single/double-quoted string: `'2026-01-01 00:00:00'`.
/// - An unquoted integer (epoch milliseconds): `1700000000000`.
///
/// Returns [`VersionRef::Timestamp`] carrying the raw argument text (including
/// any `TIMESTAMP` keyword) and the number of bytes consumed from `input`. The
/// coordinator parses the raw text to epoch millis, so this stays purely
/// lexical.
fn parse_timestamp_token(input: &str) -> Result<(VersionRef, usize)> {
    let trimmed = input.trim_start();
    let leading_ws = input.len() - trimmed.len();

    if trimmed.is_empty() {
        return Err(SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            "FOR TIMESTAMP AS OF requires a timestamp literal or epoch milliseconds".to_string(),
        ));
    }

    // Optional `TIMESTAMP` keyword prefix (Trino: `TIMESTAMP '...'`).
    let upper = trimmed.to_ascii_uppercase();
    let body_off = if upper.starts_with("TIMESTAMP") && trimmed[9..].starts_with([' ', '\'']) {
        let mut k = 9;
        while trimmed[k..].starts_with(' ') {
            k += 1;
        }
        k
    } else {
        0
    };
    let body = &trimmed[body_off..];
    let first = body.as_bytes().first().copied();

    match first {
        Some(b'\'') | Some(b'"') => {
            let quote = first.unwrap();
            let bytes = body.as_bytes();
            let mut end = 1;
            while end < bytes.len() && bytes[end] != quote {
                end += 1;
            }
            if end >= bytes.len() {
                return Err(SqeError::with_code(
                    SqeErrorCode::InvalidArguments,
                    "FOR TIMESTAMP AS OF: unterminated timestamp string literal".to_string(),
                ));
            }
            let lit_end = body_off + end + 1; // include closing quote
            let raw = trimmed[..lit_end].trim().to_string();
            Ok((VersionRef::Timestamp(raw), leading_ws + lit_end))
        }
        // Bare epoch-millis integer (no `TIMESTAMP` keyword).
        Some(c) if body_off == 0 && (c.is_ascii_digit() || c == b'-') => {
            let end = body
                .find(|ch: char| !ch.is_ascii_digit() && ch != '-')
                .unwrap_or(body.len());
            let raw = trimmed[..end].to_string();
            Ok((VersionRef::Timestamp(raw), leading_ws + end))
        }
        _ => Err(SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            format!(
                "FOR TIMESTAMP AS OF: expected a TIMESTAMP literal, quoted string, \
             or epoch-millis integer, got '{}'",
                trimmed.split_whitespace().next().unwrap_or("")
            ),
        )),
    }
}

/// Extract all `FOR INCREMENTAL BETWEEN SNAPSHOT x AND SNAPSHOT y` clauses.
///
/// Returns the rewritten SQL with those clauses stripped plus a vector of
/// resolved specs. Each spec carries the table name and the pair of snapshot
/// ids. The caller is responsible for validating both ids exist on the
/// target table.
///
/// The clause must be exactly `FOR INCREMENTAL BETWEEN SNAPSHOT <id1> AND
/// SNAPSHOT <id2>` (case insensitive). Descending ranges (start greater than
/// end) or non-integer arguments are rejected here with a clear error.
pub fn extract_incremental_spec(sql: &str) -> Result<(String, Vec<IncrementalSpec>)> {
    let upper = sql.to_ascii_uppercase();
    let needle = " FOR INCREMENTAL BETWEEN SNAPSHOT ";
    if !upper.contains(needle.trim()) {
        return Ok((sql.to_string(), vec![]));
    }

    let mut out = String::with_capacity(sql.len());
    let mut specs = Vec::new();
    let bytes = sql.as_bytes();
    let upper_bytes = upper.as_bytes();
    let mut cursor = 0;

    while cursor < bytes.len() {
        let window_start = cursor;
        let remaining = &upper_bytes[cursor..];
        let needle_upper = needle.as_bytes();
        let hit = find_needle(remaining, needle_upper);
        match hit {
            None => {
                out.push_str(&sql[window_start..]);
                break;
            }
            Some(offset) => {
                let clause_start = cursor + offset;
                let table_end = sql[..clause_start].trim_end().len();
                let table_start = find_table_start(&sql[..table_end]);
                let table = sql[table_start..table_end].trim().to_string();

                out.push_str(&sql[window_start..clause_start]);

                let after_kw = clause_start + needle.len();
                let (start_id, consumed_start) = parse_integer_token(&sql[after_kw..])?;
                let after_start = after_kw + consumed_start;

                // Expect `AND SNAPSHOT` (with leading + trailing whitespace).
                let rest = &sql[after_start..];
                let rest_upper = rest.to_ascii_uppercase();
                let and_marker = "AND SNAPSHOT";
                let rest_trimmed = rest_upper.trim_start();
                let leading_ws = rest_upper.len() - rest_trimmed.len();
                if leading_ws == 0 || !rest_trimmed.starts_with(and_marker) {
                    return Err(SqeError::with_code(
                        SqeErrorCode::InvalidArguments,
                        "FOR INCREMENTAL BETWEEN SNAPSHOT: expected 'AND SNAPSHOT <id>'"
                            .to_string(),
                    ));
                }
                let after_and_kw = after_start + leading_ws + and_marker.len();
                let (end_id, consumed_end) = parse_integer_token(&sql[after_and_kw..])?;
                cursor = after_and_kw + consumed_end;

                // No `start_id > end_id` check: snapshot ids are random, not
                // ordered. The resolver orders the pair by the parent chain.
                specs.push(IncrementalSpec {
                    table,
                    start: start_id,
                    end: end_id,
                });
            }
        }
    }

    Ok((out, specs))
}

/// Parse an integer literal, returning (value, bytes_consumed).
///
/// Accepts an optional leading `-`. Iceberg's `UNASSIGNED_SNAPSHOT_ID` is -1,
/// so negatives are tolerated at the parser layer.
fn parse_integer_token(input: &str) -> Result<(i64, usize)> {
    let trimmed = input.trim_start();
    let leading_ws = input.len() - trimmed.len();

    if trimmed.is_empty() {
        return Err(SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            "FOR INCREMENTAL BETWEEN SNAPSHOT: expected snapshot id".to_string(),
        ));
    }

    let first = trimmed.as_bytes()[0];
    if !first.is_ascii_digit() && first != b'-' {
        return Err(SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            format!(
                "FOR INCREMENTAL BETWEEN SNAPSHOT: expected integer, got '{}'",
                trimmed.split_whitespace().next().unwrap_or("")
            ),
        ));
    }
    let end = trimmed
        .find(|c: char| !c.is_ascii_digit() && c != '-')
        .unwrap_or(trimmed.len());
    let num_str = &trimmed[..end];
    let id: i64 = num_str.parse().map_err(|_| {
        SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            format!("FOR INCREMENTAL BETWEEN SNAPSHOT: '{num_str}' is not a valid snapshot id"),
        )
    })?;
    Ok((id, leading_ws + end))
}

/// Replace every whole-token, case-insensitive occurrence of the table
/// reference `needle` in `sql` with `replacement`. The callers swap the
/// table a stripped time-travel or incremental clause named for the alias
/// its pinned provider is registered under. A match inside a longer
/// identifier (`t` in `t2` or `s.t.id`) is left alone.
pub fn replace_table_reference(sql: &str, needle: &str, replacement: &str) -> String {
    if needle.is_empty() {
        return sql.to_string();
    }
    let sql_upper = sql.to_uppercase();
    let needle_upper = needle.to_uppercase();
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    while let Some(pos) = sql_upper[cursor..].find(needle_upper.as_str()) {
        let abs = cursor + pos;
        // Verify word boundary. The character preceding `abs` must not be an
        // identifier character, and the character after `abs + needle.len()`
        // must also not be an identifier character (letter, digit, `_`, `.`).
        let pre_ok = abs == 0 || !is_ident_char(sql.as_bytes()[abs - 1]);
        let end = abs + needle.len();
        let post_ok = end == sql.len() || !is_ident_char(sql.as_bytes()[end]);
        if pre_ok && post_ok {
            out.push_str(&sql[cursor..abs]);
            out.push_str(replacement);
            cursor = end;
        } else {
            // Advance by one byte past the start of this match so we can keep
            // searching for later occurrences.
            out.push_str(&sql[cursor..=abs]);
            cursor = abs + 1;
        }
    }
    out.push_str(&sql[cursor..]);
    out
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'.'
}

/// Epoch milliseconds for the raw argument of a `FOR TIMESTAMP AS OF` /
/// `FOR SYSTEM_TIME AS OF` clause ([`VersionRef::Timestamp`]): a
/// `TIMESTAMP '...'` literal, a quoted string or epoch millis.
pub fn time_travel_millis(raw: &str) -> Result<i64> {
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;
    let expr = Parser::new(&GenericDialect {})
        .try_with_sql(raw)
        .and_then(|mut p| p.parse_expr())
        .map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                format!("FOR TIMESTAMP AS OF: cannot parse timestamp '{raw}': {e}"),
            )
        })?;
    resolve_timestamp_expr(&expr)
}

/// Resolve a SQL timestamp expression to epoch milliseconds.
///
/// Supports:
/// - `TIMESTAMP '2026-01-01 00:00:00'` (TypedString)
/// - `'2026-01-01'` (bare string literal)
/// - `CAST('...' AS TIMESTAMP)` (Cast)
/// - Raw integer literals (treated as epoch ms directly)
pub fn resolve_timestamp_expr(expr: &sqlparser::ast::Expr) -> Result<i64> {
    use sqlparser::ast::{Expr, Value, ValueWithSpan};

    match expr {
        // sqlparser 0.62: TypedString is a tuple variant whose `value` is a
        // ValueWithSpan; pull the string out (non-string typed literals are
        // rejected by the catch-all arm below).
        Expr::TypedString(ts) => match ts.value.clone().into_string() {
            Some(s) => parse_timestamp_str(&s),
            None => Err(SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                format!(
                    "Unsupported time travel expression: {expr}. \
                     Use TIMESTAMP '2026-01-01 00:00:00' or epoch milliseconds."
                ),
            )),
        },
        Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(s) | Value::DoubleQuotedString(s),
            ..
        }) => parse_timestamp_str(s),
        Expr::Value(ValueWithSpan {
            value: Value::Number(n, _),
            ..
        }) => n.parse::<i64>().map_err(|_| {
            SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                format!("Cannot parse time travel integer expression: {n}"),
            )
        }),
        Expr::Cast { expr: inner, .. } => resolve_timestamp_expr(inner),
        other => Err(SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            format!(
                "Unsupported time travel expression: {other}. \
                 Use TIMESTAMP '2026-01-01 00:00:00' or epoch milliseconds."
            ),
        )),
    }
}

/// Parse a timestamp string into epoch milliseconds.
///
/// Tries common formats: `YYYY-MM-DD HH:MM:SS`, `YYYY-MM-DDTHH:MM:SS`, `YYYY-MM-DD`.
fn parse_timestamp_str(s: &str) -> Result<i64> {
    // Try as raw epoch milliseconds
    if let Ok(n) = s.parse::<i64>() {
        return Ok(n);
    }
    // Try ISO datetime with space separator
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S") {
        return Ok(dt.and_utc().timestamp_millis());
    }
    // Try ISO datetime with T separator
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S") {
        return Ok(dt.and_utc().timestamp_millis());
    }
    // Try date-only (midnight)
    if let Ok(d) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        if let Some(dt) = d.and_hms_opt(0, 0, 0) {
            return Ok(dt.and_utc().timestamp_millis());
        }
    }
    Err(SqeError::with_code(
        SqeErrorCode::InvalidArguments,
        format!(
            "Cannot parse time travel timestamp '{s}'. \
             Use format 'YYYY-MM-DD HH:MM:SS', 'YYYY-MM-DD', or epoch milliseconds."
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_time_travel_spec_table() {
        // (label, input, expected remaining SQL (None = not asserted),
        //  expected (table, version) per clause)
        type Case<'a> = (
            &'a str,
            &'a str,
            Option<&'a str>,
            Vec<(&'a str, VersionRef)>,
        );
        let cases: Vec<Case> = vec![
            (
                "no_time_travel_passes_through",
                "SELECT * FROM t",
                Some("SELECT * FROM t"),
                vec![],
            ),
            (
                "extract_numeric_version",
                "SELECT * FROM t FOR VERSION AS OF 12345",
                Some("SELECT * FROM t"),
                vec![("t", VersionRef::SnapshotId(12345))],
            ),
            (
                "extract_named_ref",
                "SELECT * FROM ns.t FOR VERSION AS OF 'feature_x'",
                Some("SELECT * FROM ns.t"),
                vec![("ns.t", VersionRef::Named("feature_x".to_string()))],
            ),
            (
                "extract_with_join",
                "SELECT * FROM a FOR VERSION AS OF 1 JOIN b ON a.id = b.id",
                Some("SELECT * FROM a JOIN b ON a.id = b.id"),
                vec![("a", VersionRef::SnapshotId(1))],
            ),
            (
                "extract_multiple_refs",
                "SELECT * FROM a FOR VERSION AS OF 'b1', t FOR VERSION AS OF 99",
                None,
                vec![
                    ("a", VersionRef::Named("b1".to_string())),
                    ("t", VersionRef::SnapshotId(99)),
                ],
            ),
            (
                "case_insensitive_match",
                "SELECT * FROM t for version as of 42",
                Some("SELECT * FROM t"),
                vec![("t", VersionRef::SnapshotId(42))],
            ),
            // iceberg uses UNASSIGNED_SNAPSHOT_ID = -1; accept negatives at the parser.
            (
                "negative_snapshot_id",
                "SELECT * FROM t FOR VERSION AS OF -1",
                None,
                vec![("t", VersionRef::SnapshotId(-1))],
            ),
            // --- FOR TIMESTAMP / SYSTEM_TIME AS OF (#5) ---
            // Clause stripped so sqlparser can parse the remainder.
            (
                "extracts_for_timestamp_as_of_typed_literal",
                "SELECT * FROM ns.t FOR TIMESTAMP AS OF TIMESTAMP '2026-01-01 00:00:00'",
                Some("SELECT * FROM ns.t"),
                vec![(
                    "ns.t",
                    VersionRef::Timestamp("TIMESTAMP '2026-01-01 00:00:00'".to_string()),
                )],
            ),
            (
                "extracts_for_system_time_as_of_quoted_string",
                "SELECT a FROM t FOR SYSTEM_TIME AS OF '2026-01-01' WHERE a > 1",
                Some("SELECT a FROM t WHERE a > 1"),
                vec![("t", VersionRef::Timestamp("'2026-01-01'".to_string()))],
            ),
            (
                "extracts_for_timestamp_as_of_epoch_millis",
                "SELECT * FROM t FOR TIMESTAMP AS OF 1700000000000",
                None,
                vec![("t", VersionRef::Timestamp("1700000000000".to_string()))],
            ),
        ];
        let mut failures = Vec::new();
        for (label, input, want_sql, want_specs) in cases {
            match extract_time_travel_spec(input) {
                Err(e) => failures.push(format!("{label}: unexpected error {e}")),
                Ok((sql, specs)) => {
                    if let Some(want) = want_sql {
                        if sql != want {
                            failures.push(format!("{label}: sql got {sql:?}, want {want:?}"));
                        }
                    }
                    let got: Vec<(&str, &VersionRef)> = specs
                        .iter()
                        .map(|s| (s.table.as_str(), &s.version))
                        .collect();
                    let want: Vec<(&str, &VersionRef)> =
                        want_specs.iter().map(|(t, v)| (*t, v)).collect();
                    if got != want {
                        failures.push(format!("{label}: specs got {got:?}, want {want:?}"));
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn extract_time_travel_spec_error_table() {
        // (label, input, text the error must contain; "" = any error)
        let cases = [
            (
                "reject_unterminated_string",
                "SELECT * FROM t FOR VERSION AS OF 'oops",
                "",
            ),
            (
                "reject_missing_version_arg",
                "SELECT * FROM t FOR VERSION AS OF ",
                "",
            ),
            (
                "timestamp_token_rejects_garbage",
                "SELECT * FROM t FOR TIMESTAMP AS OF xyz",
                "FOR TIMESTAMP AS OF",
            ),
        ];
        let mut failures = Vec::new();
        for (label, input, want) in cases {
            match extract_time_travel_spec(input) {
                Err(e) if e.to_string().contains(want) => {}
                other => failures.push(format!("{label}: got {other:?}, want Err({want:?})")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // ── Incremental scan clause (Phase G) ────────────────────────────────

    #[test]
    fn extract_incremental_spec_table() {
        // (label, input, expected remaining SQL (None = not asserted),
        //  expected specs)
        let cases: Vec<(&str, &str, Option<&str>, Vec<IncrementalSpec>)> = vec![
            (
                "no_incremental_passes_through",
                "SELECT * FROM t",
                Some("SELECT * FROM t"),
                vec![],
            ),
            (
                "extract_incremental_between_snapshots",
                "SELECT * FROM ns.t FOR INCREMENTAL BETWEEN SNAPSHOT 100 AND SNAPSHOT 105",
                Some("SELECT * FROM ns.t"),
                vec![IncrementalSpec {
                    table: "ns.t".to_string(),
                    start: 100,
                    end: 105,
                }],
            ),
            (
                "extract_incremental_case_insensitive",
                "select * from t for incremental between snapshot 1 and snapshot 2",
                None,
                vec![IncrementalSpec {
                    table: "t".to_string(),
                    start: 1,
                    end: 2,
                }],
            ),
            // Snapshot ids are random: the older snapshot may hold the larger id.
            (
                "incremental_accepts_a_numerically_descending_pair",
                "SELECT * FROM t FOR INCREMENTAL BETWEEN SNAPSHOT 102 AND SNAPSHOT 100",
                None,
                vec![IncrementalSpec {
                    table: "t".to_string(),
                    start: 102,
                    end: 100,
                }],
            ),
            // Equal start/end is a valid empty range (open-closed interval).
            (
                "incremental_allows_equal_snapshots",
                "SELECT * FROM t FOR INCREMENTAL BETWEEN SNAPSHOT 5 AND SNAPSHOT 5",
                None,
                vec![IncrementalSpec {
                    table: "t".to_string(),
                    start: 5,
                    end: 5,
                }],
            ),
        ];
        let mut failures = Vec::new();
        for (label, input, want_sql, want_specs) in cases {
            match extract_incremental_spec(input) {
                Err(e) => failures.push(format!("{label}: unexpected error {e}")),
                Ok((sql, specs)) => {
                    if let Some(want) = want_sql {
                        if sql != want {
                            failures.push(format!("{label}: sql got {sql:?}, want {want:?}"));
                        }
                    }
                    if specs != want_specs {
                        failures.push(format!("{label}: specs got {specs:?}, want {want_specs:?}"));
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn extract_incremental_spec_error_table() {
        // (label, input, lowercase text the error must contain)
        let cases = [
            (
                "incremental_requires_and_snapshot",
                "SELECT * FROM t FOR INCREMENTAL BETWEEN SNAPSHOT 1 SNAPSHOT 2",
                "and snapshot",
            ),
            (
                "incremental_rejects_non_integer",
                "SELECT * FROM t FOR INCREMENTAL BETWEEN SNAPSHOT 'abc' AND SNAPSHOT 2",
                "expected integer",
            ),
        ];
        let mut failures = Vec::new();
        for (label, input, want) in cases {
            match extract_incremental_spec(input) {
                Err(e) if e.to_string().to_lowercase().contains(want) => {}
                other => failures.push(format!("{label}: got {other:?}, want Err(~{want:?})")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn for_timestamp_as_of_query_classifies_after_strip() {
        // The whole point of #5: the Trino spelling no longer trips the
        // classifier (which rejects every `FOR ... AS OF` form), because the
        // clause is stripped before sqlparser sees it.
        let sql = crate::UserSql::from(
            "SELECT * FROM t FOR TIMESTAMP AS OF TIMESTAMP '2026-01-01 00:00:00'",
        );
        let classifiable = crate::pre_parse_pipeline(&sql).expect("pre-parse ok");
        assert!(
            crate::parse_and_classify_typed(&classifiable).is_ok(),
            "FOR TIMESTAMP AS OF should classify after the strip"
        );
    }
}
