//! Column-tag authoring DDL: `ALTER TABLE ... SET TAGS / UNSET TAGS` (SQE-native)
//! and the Snowflake-compatible `MODIFY|ALTER COLUMN <col> SET TAG / UNSET TAG`
//! forms. These author column->tag-label associations stored in the
//! `sqe.column-tags` table property. They are DISTINCT from Iceberg snapshot
//! tags (`CREATE TAG` / `DROP TAG`, see `ddl.rs`).

use std::collections::BTreeMap;

use sqe_core::{Result, SqeError, SqeErrorCode};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TagAction {
    Set,
    /// Remove the listed tags; an empty tag list removes ALL tags on the column.
    Unset,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnTagOp {
    pub column: String,
    pub tags: Vec<String>,
    pub action: TagAction,
    /// Values of the tags in `tags` that were given one (`'k' = 'v'`,
    /// `SET TAG k = 'v'`), by tag key. A `Set` of a key with no entry here
    /// stores the key without a value. Always empty for `Unset`.
    pub values: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetTagsStatement {
    pub table: String,
    pub ops: Vec<ColumnTagOp>,
}

/// Try to parse a column-tag DDL. Returns `Ok(None)` if `sql` is not one of the
/// SET TAGS / UNSET TAGS / MODIFY|ALTER COLUMN SET TAG forms, so the caller falls
/// through to sqlparser. Returns `Err` when the input is recognizably a tag
/// statement but malformed.
pub fn try_parse_set_tags(sql: &str) -> Result<Option<SetTagsStatement>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("ALTER TABLE ") {
        return Ok(None);
    }
    let after_at = trimmed["ALTER TABLE ".len()..].trim_start();
    let (table, rest) = split_identifier(after_at)?;
    let rest = rest.trim_start();
    let rest_upper = rest.to_ascii_uppercase();

    if rest_upper.starts_with("SET TAGS") {
        let body = rest["SET TAGS".len()..].trim_start();
        if is_object_tag_list(body, "SET TAGS")? {
            return Ok(None);
        }
        let ops = parse_native_set_list(body)?;
        return Ok(Some(SetTagsStatement { table, ops }));
    }
    if rest_upper.starts_with("UNSET TAGS") {
        let body = rest["UNSET TAGS".len()..].trim_start();
        if is_object_tag_list(body, "UNSET TAGS")? {
            return Ok(None);
        }
        let ops = parse_native_unset_list(body)?;
        return Ok(Some(SetTagsStatement { table, ops }));
    }

    let after_col = if rest_upper.starts_with("MODIFY COLUMN ") {
        Some(&rest["MODIFY COLUMN ".len()..])
    } else if rest_upper.starts_with("ALTER COLUMN ") {
        Some(&rest["ALTER COLUMN ".len()..])
    } else {
        None
    };
    if let Some(after) = after_col {
        let (column, rest2) = split_identifier(after)?;
        let rest2 = rest2.trim_start();
        let rest2_upper = rest2.to_ascii_uppercase();
        // Databricks: `ALTER COLUMN c SET TAGS ('k' = 'v', 'k2')` and
        // `ALTER COLUMN c UNSET TAGS ('k')`. Checked before the singular
        // Snowflake forms, which are prefixes of these.
        if let Some(body) = strip_kw(rest2, &rest2_upper, "SET TAGS") {
            let (tags, values) = keys_and_values(parse_databricks_tag_list(body, "SET TAGS")?);
            return Ok(Some(SetTagsStatement {
                table,
                ops: vec![ColumnTagOp {
                    column,
                    tags,
                    action: TagAction::Set,
                    values,
                }],
            }));
        }
        if let Some(body) = strip_kw(rest2, &rest2_upper, "UNSET TAGS") {
            let mut tags = Vec::new();
            for (key, value) in parse_databricks_tag_list(body, "UNSET TAGS")? {
                if value.is_some() {
                    return Err(SqeError::with_code(
                        SqeErrorCode::ExecutionFailed,
                        format!(
                            "UNSET TAGS: name the tag to remove without a value, got `{key} = ...`"
                        ),
                    ));
                }
                tags.push(key);
            }
            return Ok(Some(SetTagsStatement {
                table,
                ops: vec![ColumnTagOp {
                    column,
                    tags,
                    action: TagAction::Unset,
                    values: BTreeMap::new(),
                }],
            }));
        }
        // SET TAG (singular) but not SET TAGS (plural, native form).
        if rest2_upper.starts_with("SET TAG") && !rest2_upper.starts_with("SET TAGS") {
            let body = rest2["SET TAG".len()..].trim_start();
            let (tags, values) = keys_and_values(parse_snowflake_assignments(body)?);
            return Ok(Some(SetTagsStatement {
                table,
                ops: vec![ColumnTagOp {
                    column,
                    tags,
                    action: TagAction::Set,
                    values,
                }],
            }));
        }
        if rest2_upper.starts_with("UNSET TAG") && !rest2_upper.starts_with("UNSET TAGS") {
            let body = rest2["UNSET TAG".len()..].trim_start();
            let tags = parse_snowflake_names(body)?;
            return Ok(Some(SetTagsStatement {
                table,
                ops: vec![ColumnTagOp {
                    column,
                    tags,
                    action: TagAction::Unset,
                    values: BTreeMap::new(),
                }],
            }));
        }
        // MODIFY/ALTER COLUMN but not a tag op: not ours.
        return Ok(None);
    }
    Ok(None)
}

/// `ALTER TABLE t MODIFY COLUMN c SET MASKING POLICY p` and its `UNSET` form.
///
/// Snowflake's spelling for binding a named masking policy to a column. `policy`
/// is `None` for `UNSET MASKING POLICY`, which Snowflake also writes without a
/// name because a column carries at most one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaskingPolicyOp {
    pub table: String,
    pub column: String,
    /// `None` means detach whatever is attached.
    pub policy: Option<String>,
}

/// Try to parse the masking-policy attach/detach DDL.
///
/// Separate from `try_parse_set_tags` because the two cannot be resolved at the
/// same layer: a tag name is final at parse time, while a POLICY name has to be
/// looked up in the policy store to find the tag it is keyed on. The parser has no
/// store, so it hands the name onward.
pub fn try_parse_masking_policy(sql: &str) -> Result<Option<MaskingPolicyOp>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let upper = trimmed.to_ascii_uppercase();
    if !upper.starts_with("ALTER TABLE ") {
        return Ok(None);
    }
    let after_at = trimmed["ALTER TABLE ".len()..].trim_start();
    let (table, rest) = split_identifier(after_at)?;
    let rest = rest.trim_start();
    let rest_upper = rest.to_ascii_uppercase();

    let after_col = if rest_upper.starts_with("MODIFY COLUMN ") {
        &rest["MODIFY COLUMN ".len()..]
    } else if rest_upper.starts_with("ALTER COLUMN ") {
        &rest["ALTER COLUMN ".len()..]
    } else {
        return Ok(None);
    };
    let (column, rest2) = split_identifier(after_col)?;
    let rest2 = rest2.trim_start();
    let rest2_upper = rest2.to_ascii_uppercase();

    // UNSET is checked FIRST. "SET MASKING POLICY" is a SUFFIX of
    // "UNSET MASKING POLICY", so testing SET first matches the UNSET form and turns
    // a detach into an attach -- silently, and in the unsafe direction. Unlike the
    // POLICY/POLICIES pair in the classifier, where I once claimed an ordering
    // hazard that did not exist, this one is real: swapping these two branches
    // fails `unset_is_never_read_as_set` and `the_detach_form_parses_...`.
    if let Some(body) = strip_kw(rest2, &rest2_upper, "UNSET MASKING POLICY") {
        let name = body.trim();
        if !name.is_empty() {
            // Snowflake allows naming the policy on a detach. The name is not
            // needed (a column carries one policy) but it is still parsed, so a
            // malformed one is an error rather than being ignored.
            let (_named, _) = split_identifier(name)?;
        }
        return Ok(Some(MaskingPolicyOp {
            table,
            column,
            policy: None,
        }));
    }
    if let Some(body) = strip_kw(rest2, &rest2_upper, "SET MASKING POLICY") {
        // Checked BEFORE split_identifier, whose own error names "SET TAGS" --
        // accurate for the forms it was written for, misleading here. A caller who
        // forgot the name should be told how to find one.
        if body.trim().is_empty() {
            return Err(SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                "SET MASKING POLICY needs a policy name. Run SHOW MASKING POLICIES \
                 to see what is available."
                    .to_string(),
            ));
        }
        let (name, _) = split_identifier(body)?;
        return Ok(Some(MaskingPolicyOp {
            table,
            column,
            policy: Some(name),
        }));
    }
    Ok(None)
}

/// Strip a case-insensitive keyword prefix, returning the remainder.
pub(crate) fn strip_kw<'a>(s: &'a str, upper: &str, keyword: &str) -> Option<&'a str> {
    upper.starts_with(keyword).then(|| &s[keyword.len()..])
}

/// Read a leading (possibly dotted/quoted) identifier; return (cleaned, rest).
/// `"a"."b"` and `a.b` both yield `a.b`. Quotes are stripped, dots preserved.
pub(crate) fn split_identifier(s: &str) -> Result<(String, &str)> {
    let s = s.trim_start();
    let mut out = String::new();
    let mut in_quote = false;
    let mut end = 0usize;
    for (i, c) in s.char_indices() {
        match c {
            '"' => {
                in_quote = !in_quote;
                end = i + c.len_utf8();
            }
            _ if in_quote => {
                out.push(c);
                end = i + c.len_utf8();
            }
            _ if c.is_alphanumeric() || c == '_' || c == '.' => {
                out.push(c);
                end = i + c.len_utf8();
            }
            _ => break,
        }
    }
    if in_quote {
        return Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("SET TAGS: unterminated double-quote in identifier near `{s}`"),
        ));
    }
    if out.is_empty() {
        return Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("SET TAGS: expected an identifier near `{s}`"),
        ));
    }
    Ok((out, &s[end..]))
}

/// Strip a balanced outer `( ... )` and return the inner slice. `context`
/// names what is being parsed (e.g. the column) so a missing paren points the
/// operator at the offending token.
fn strip_parens<'a>(s: &'a str, context: &str) -> Result<&'a str> {
    let s = s.trim();
    if !s.starts_with('(') {
        return Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("SET TAGS: {context}: expected a `(` to open the tag list, got `{s}`"),
        ));
    }
    s.strip_prefix('(')
        .and_then(|x| x.strip_suffix(')'))
        .ok_or_else(|| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("SET TAGS: {context}: missing closing `)` for the tag list near `{s}`"),
            )
        })
}

/// Split on top-level `,` (ignoring commas inside parentheses or single quotes).
fn split_top_level(s: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut depth = 0i32;
    let mut in_str = false;
    let mut cur = String::new();
    for c in s.chars() {
        match c {
            '\'' => {
                in_str = !in_str;
                cur.push(c);
            }
            '(' if !in_str => {
                depth += 1;
                cur.push(c);
            }
            ')' if !in_str => {
                depth -= 1;
                cur.push(c);
            }
            ',' if !in_str && depth == 0 => {
                parts.push(cur.trim().to_string());
                cur.clear();
            }
            _ => cur.push(c),
        }
    }
    if !cur.trim().is_empty() {
        parts.push(cur.trim().to_string());
    }
    parts
}

/// Strip surrounding single quotes or double quotes from a tag/name token.
fn unquote(s: &str) -> String {
    let s = s.trim();
    if (s.starts_with('\'') && s.ends_with('\'') && s.len() >= 2)
        || (s.starts_with('"') && s.ends_with('"') && s.len() >= 2)
    {
        s[1..s.len() - 1].to_string()
    } else {
        s.to_string()
    }
}

/// Byte offset of the first `=` outside single or double quotes.
fn find_top_level_eq(s: &str) -> Option<usize> {
    let mut quote: Option<char> = None;
    for (i, c) in s.char_indices() {
        match (quote, c) {
            (None, '\'' | '"') => quote = Some(c),
            (Some(q), _) if c == q => quote = None,
            (None, '=') => return Some(i),
            _ => {}
        }
    }
    None
}

/// Databricks' tag list `( 'key' = 'value', 'key2', ... )` as `(key, value)`
/// pairs; a key-only tag has no value. Keys are string literals in Databricks;
/// bare and double-quoted names are accepted as well. Keys are kept as
/// written (no case folding, dots allowed), like the native form's tags.
pub(crate) fn parse_databricks_tag_list(
    body: &str,
    context: &str,
) -> Result<Vec<(String, Option<String>)>> {
    let inner = strip_parens(body, context)?;
    let mut tags = Vec::new();
    for item in split_top_level(inner) {
        // `'k' =` with nothing after it is an error; `'k' = ''` is an empty
        // value, which `keys_and_values` stores as a key-only tag.
        let (key, value, missing_value) = match find_top_level_eq(&item) {
            Some(eq) => {
                let raw = &item[eq + 1..];
                (
                    unquote(&item[..eq]),
                    Some(unquote(raw)),
                    raw.trim().is_empty(),
                )
            }
            None => (unquote(&item), None, false),
        };
        if key.is_empty() {
            return Err(SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("{context}: expected a tag name, got `{item}`"),
            ));
        }
        if missing_value {
            return Err(SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("{context}: tag `{key}` has `=` but no value"),
            ));
        }
        tags.push((key, value));
    }
    if tags.is_empty() {
        return Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("{context}: empty tag list"),
        ));
    }
    Ok(tags)
}

/// Whether a `SET TAGS` / `UNSET TAGS` list on a table tags the table
/// itself (Databricks: `('k' = 'v', 'k2')`, every item a string literal)
/// rather than its columns (the native `(col = ('tag'))` / `(col)`, every
/// item an identifier). The object form belongs to
/// [`crate::object_tags::try_parse_object_tags`]. A list mixing the two is
/// refused rather than read either way.
pub(crate) fn is_object_tag_list(body: &str, context: &str) -> Result<bool> {
    let Ok(inner) = strip_parens(body, context) else {
        // The caller's own parser reports the malformed list.
        return Ok(false);
    };
    let items = split_top_level(inner);
    let literal = items
        .iter()
        .filter(|i| i.trim_start().starts_with('\''))
        .count();
    if literal == 0 {
        return Ok(false);
    }
    if literal < items.len() {
        return Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!(
                "{context}: a list cannot mix tags on the table ('key' = 'value') and tags \
                 on its columns (column = ('tag')). Use one statement for each"
            ),
        ));
    }
    Ok(true)
}

/// `( col = ( 'tag', ... ), col2 = (...) )`
fn parse_native_set_list(body: &str) -> Result<Vec<ColumnTagOp>> {
    let inner = strip_parens(body, "tag list")?;
    let mut ops = Vec::new();
    for item in split_top_level(inner) {
        let eq = item.find('=').ok_or_else(|| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("SET TAGS: expected `col = (...)`, got `{item}`"),
            )
        })?;
        let (col, _) = split_identifier(item[..eq].trim())?;
        let tags_part = item[eq + 1..].trim();
        let tags_inner = strip_parens(tags_part, &format!("column `{col}`"))?;
        let items = split_top_level(tags_inner);
        // This form has no value syntax: `'k' = 'v'` used to be unquoted into
        // the key `k' = 'v` and stored as if it were a tag name.
        if items.iter().any(|t| find_top_level_eq(t).is_some()) {
            return Err(SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!(
                    "SET TAGS: column `{col}`: this form takes tag names only. To set a \
                     value use ALTER TABLE <table> ALTER COLUMN {col} SET TAGS ('key' = 'value')"
                ),
            ));
        }
        let tags: Vec<String> = items
            .into_iter()
            .map(|t| unquote(&t))
            .filter(|t| !t.is_empty())
            .collect();
        if tags.is_empty() {
            return Err(SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("SET TAGS: column `{col}` has no tags"),
            ));
        }
        ops.push(ColumnTagOp {
            column: col,
            tags,
            action: TagAction::Set,
            values: BTreeMap::new(),
        });
    }
    if ops.is_empty() {
        return Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            "SET TAGS: empty tag list",
        ));
    }
    Ok(ops)
}

/// `( col, col2, ... )` -> Unset with empty tags (remove all on each column).
fn parse_native_unset_list(body: &str) -> Result<Vec<ColumnTagOp>> {
    let inner = strip_parens(body, "column list")?;
    let mut ops = Vec::new();
    for item in split_top_level(inner) {
        let (col, _) = split_identifier(item.trim())?;
        ops.push(ColumnTagOp {
            column: col,
            tags: vec![],
            action: TagAction::Unset,
            values: BTreeMap::new(),
        });
    }
    if ops.is_empty() {
        return Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            "UNSET TAGS: empty column list",
        ));
    }
    Ok(ops)
}

/// Snowflake `name [= 'val'] [, name [= 'val']]*` -> tag names (values discarded).
fn parse_snowflake_assignments(body: &str) -> Result<Vec<(String, Option<String>)>> {
    let mut names = Vec::new();
    for item in split_top_level(body) {
        let (name_part, value) = match find_top_level_eq(&item) {
            Some(eq) => {
                let value = unquote(item[eq + 1..].trim());
                (item[..eq].trim(), (!value.is_empty()).then_some(value))
            }
            None => (item.trim(), None),
        };
        let (name, _) = split_identifier(&unquote(name_part))?;
        names.push((name, value));
    }
    if names.is_empty() {
        return Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            "SET TAG: expected a tag name",
        ));
    }
    Ok(names)
}

/// Split parsed `(key, value)` pairs into the op's key list and value map.
/// Keys keep their first position; a key given twice keeps its last value.
/// An empty value (`'k' = ''`) is stored as a key-only tag, which is how
/// Databricks reports a key-only tag.
pub(crate) fn keys_and_values(
    pairs: Vec<(String, Option<String>)>,
) -> (Vec<String>, BTreeMap<String, String>) {
    let mut tags: Vec<String> = Vec::new();
    let mut values = BTreeMap::new();
    for (key, value) in pairs {
        match value.filter(|v| !v.is_empty()) {
            Some(v) => {
                values.insert(key.clone(), v);
            }
            None => {
                values.remove(&key);
            }
        }
        if !tags.contains(&key) {
            tags.push(key);
        }
    }
    (tags, values)
}

/// Snowflake `name [, name]*` -> tag names.
fn parse_snowflake_names(body: &str) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for item in split_top_level(body) {
        let (name, _) = split_identifier(&unquote(item.trim()))?;
        names.push(name);
    }
    if names.is_empty() {
        return Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            "UNSET TAG: expected a tag name",
        ));
    }
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a parse row asserts about one op; unset fields are not checked.
    #[derive(Default)]
    struct OpWant<'a> {
        column: Option<&'a str>,
        tags: Option<&'a [&'a str]>,
        action: Option<TagAction>,
        /// The whole `values` map.
        values_exact: Option<&'a [(&'a str, &'a str)]>,
        /// Entries that must be present in `values`.
        values_has: &'a [(&'a str, &'a str)],
    }

    struct ParseRow<'a> {
        label: &'a str,
        sql: &'a str,
        table: Option<&'a str>,
        n_ops: Option<usize>,
        ops: Vec<OpWant<'a>>,
    }

    fn row<'a>(label: &'a str, sql: &'a str, ops: Vec<OpWant<'a>>) -> ParseRow<'a> {
        ParseRow {
            label,
            sql,
            table: None,
            n_ops: None,
            ops,
        }
    }

    #[test]
    fn set_tags_parse_table() {
        let rows = vec![
            ParseRow {
                table: Some("sales.orders"),
                n_ops: Some(1),
                ..row(
                    "native_set_single_column_multi_tag",
                    "ALTER TABLE sales.orders SET TAGS (email = ('PII','GDPR'))",
                    vec![OpWant {
                        column: Some("email"),
                        tags: Some(&["PII", "GDPR"]),
                        action: Some(TagAction::Set),
                        ..Default::default()
                    }],
                )
            },
            ParseRow {
                n_ops: Some(2),
                ..row(
                    "native_set_multi_column",
                    "ALTER TABLE t SET TAGS (email = ('PII'), salary = ('PII','CONF'))",
                    vec![
                        OpWant {
                            column: Some("email"),
                            tags: Some(&["PII"]),
                            ..Default::default()
                        },
                        OpWant {
                            column: Some("salary"),
                            tags: Some(&["PII", "CONF"]),
                            ..Default::default()
                        },
                    ],
                )
            },
            // Tags may be bare identifiers, not just quoted strings.
            row(
                "native_set_bare_identifier_tags",
                "ALTER TABLE t SET TAGS (email = (PII, GDPR))",
                vec![OpWant {
                    tags: Some(&["PII", "GDPR"]),
                    ..Default::default()
                }],
            ),
            // A quoted name holding `=` is still a name.
            row(
                "native_set_refuses_a_value_instead_of_storing_it_as_a_name/quoted_eq_is_a_name",
                "ALTER TABLE t SET TAGS (ssn = ('a=b'))",
                vec![OpWant {
                    tags: Some(&["a=b"]),
                    ..Default::default()
                }],
            ),
            ParseRow {
                n_ops: Some(2),
                ..row(
                    "native_unset_tags_removes_all",
                    "ALTER TABLE t UNSET TAGS (email, salary)",
                    vec![
                        OpWant {
                            column: Some("email"),
                            tags: Some(&[]),
                            action: Some(TagAction::Unset),
                            ..Default::default()
                        },
                        OpWant {
                            column: Some("salary"),
                            action: Some(TagAction::Unset),
                            ..Default::default()
                        },
                    ],
                )
            },
            ParseRow {
                n_ops: Some(1),
                ..row(
                    "snowflake_modify_column_set_tag_keeps_the_value",
                    "ALTER TABLE t MODIFY COLUMN email SET TAG PII = 'true'",
                    vec![OpWant {
                        column: Some("email"),
                        tags: Some(&["PII"]),
                        action: Some(TagAction::Set),
                        values_exact: Some(&[("PII", "true")]),
                        ..Default::default()
                    }],
                )
            },
            row(
                "snowflake_modify_column_multi_tag",
                "ALTER TABLE t MODIFY COLUMN email SET TAG PII = 'true', GDPR = 'x'",
                vec![OpWant {
                    tags: Some(&["PII", "GDPR"]),
                    values_has: &[("GDPR", "x")],
                    ..Default::default()
                }],
            ),
            row(
                "an_empty_or_missing_value_is_key_only/snowflake",
                "ALTER TABLE t MODIFY COLUMN email SET TAG PII = '', GDPR",
                vec![OpWant {
                    tags: Some(&["PII", "GDPR"]),
                    values_exact: Some(&[]),
                    ..Default::default()
                }],
            ),
            row(
                "an_empty_or_missing_value_is_key_only/databricks",
                "ALTER TABLE t ALTER COLUMN email SET TAGS ('pii' = '')",
                vec![OpWant {
                    values_exact: Some(&[]),
                    ..Default::default()
                }],
            ),
            row(
                "a_key_given_twice_keeps_the_last_value",
                "ALTER TABLE t ALTER COLUMN email SET TAGS ('k' = 'a', 'k' = 'b')",
                vec![OpWant {
                    values_has: &[("k", "b")],
                    ..Default::default()
                }],
            ),
            // ALTER COLUMN is a synonym for MODIFY COLUMN.
            row(
                "snowflake_alter_column_synonym",
                "ALTER TABLE t ALTER COLUMN email SET TAG PII",
                vec![OpWant {
                    column: Some("email"),
                    tags: Some(&["PII"]),
                    ..Default::default()
                }],
            ),
            row(
                "snowflake_unset_tag_named",
                "ALTER TABLE t MODIFY COLUMN email UNSET TAG GDPR",
                vec![OpWant {
                    column: Some("email"),
                    tags: Some(&["GDPR"]),
                    action: Some(TagAction::Unset),
                    ..Default::default()
                }],
            ),
            ParseRow {
                table: Some("c.s.t"),
                n_ops: Some(1),
                ..row(
                    "databricks_column_set_tags_key_value_and_key_only/key_value",
                    "ALTER TABLE c.s.t ALTER COLUMN email SET TAGS ('lt_uc' = 'v', 'pii')",
                    vec![OpWant {
                        column: Some("email"),
                        tags: Some(&["lt_uc", "pii"]),
                        action: Some(TagAction::Set),
                        values_exact: Some(&[("lt_uc", "v")]),
                        ..Default::default()
                    }],
                )
            },
            row(
                "databricks_column_set_tags_key_value_and_key_only/lower_case_key_only",
                "alter table c.s.t alter column email set tags ('lt_uc');",
                vec![OpWant {
                    tags: Some(&["lt_uc"]),
                    action: Some(TagAction::Set),
                    ..Default::default()
                }],
            ),
            row(
                "databricks_column_unset_tags_names_the_tags",
                "ALTER TABLE c.s.t ALTER COLUMN email UNSET TAGS ('lt_uc', 'pii')",
                vec![OpWant {
                    column: Some("email"),
                    tags: Some(&["lt_uc", "pii"]),
                    action: Some(TagAction::Unset),
                    ..Default::default()
                }],
            ),
            // A tag key is a string literal: dots, case and commas inside the
            // quotes are part of it, and an `=` inside a value does not split.
            row(
                "databricks_tag_keys_keep_dots_case_and_quoted_commas",
                "ALTER TABLE t ALTER COLUMN \"Email\" SET TAGS ('Live.PII' = 'a=b', 'x,y', \"dq\")",
                vec![OpWant {
                    column: Some("Email"),
                    tags: Some(&["Live.PII", "x,y", "dq"]),
                    values_has: &[("Live.PII", "a=b")],
                    ..Default::default()
                }],
            ),
            // `SET TAG` is a prefix of `SET TAGS`; the singular form must
            // still reach the Snowflake parser.
            row(
                "snowflake_singular_forms_still_parse_after_databricks_check/set",
                "ALTER TABLE t ALTER COLUMN email SET TAG tags_owner = 'x'",
                vec![OpWant {
                    tags: Some(&["tags_owner"]),
                    ..Default::default()
                }],
            ),
            row(
                "snowflake_singular_forms_still_parse_after_databricks_check/unset",
                "ALTER TABLE t ALTER COLUMN email UNSET TAG tags_owner",
                vec![OpWant {
                    tags: Some(&["tags_owner"]),
                    action: Some(TagAction::Unset),
                    ..Default::default()
                }],
            ),
            ParseRow {
                table: Some("sales.orders"),
                ..row(
                    "quoted_table_and_column",
                    r#"ALTER TABLE "sales"."orders" SET TAGS ("email" = ('PII'))"#,
                    vec![OpWant {
                        column: Some("email"),
                        ..Default::default()
                    }],
                )
            },
            row(
                "trailing_semicolon_ok",
                "ALTER TABLE t SET TAGS (c = ('X'));",
                vec![OpWant {
                    tags: Some(&["X"]),
                    ..Default::default()
                }],
            ),
        ];
        let mut failures = Vec::new();
        for r in rows {
            let s = match try_parse_set_tags(r.sql) {
                Ok(Some(s)) => s,
                other => {
                    failures.push(format!("{}: got {other:?}", r.label));
                    continue;
                }
            };
            if let Some(t) = r.table {
                if s.table != t {
                    failures.push(format!("{}: table {:?}, want {t:?}", r.label, s.table));
                }
            }
            if let Some(n) = r.n_ops {
                if s.ops.len() != n {
                    failures.push(format!("{}: {} ops, want {n}", r.label, s.ops.len()));
                }
            }
            for (i, want) in r.ops.iter().enumerate() {
                let Some(op) = s.ops.get(i) else {
                    failures.push(format!("{}: op {i} missing", r.label));
                    continue;
                };
                if let Some(c) = want.column {
                    if op.column != c {
                        failures.push(format!(
                            "{}: op {i} column {:?}, want {c:?}",
                            r.label, op.column
                        ));
                    }
                }
                if let Some(t) = want.tags {
                    if op.tags != t {
                        failures.push(format!(
                            "{}: op {i} tags {:?}, want {t:?}",
                            r.label, op.tags
                        ));
                    }
                }
                if let Some(a) = &want.action {
                    if op.action != *a {
                        failures.push(format!(
                            "{}: op {i} action {:?}, want {a:?}",
                            r.label, op.action
                        ));
                    }
                }
                if let Some(v) = want.values_exact {
                    let want_map: BTreeMap<String, String> = v
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect();
                    if op.values != want_map {
                        failures.push(format!(
                            "{}: op {i} values {:?}, want {want_map:?}",
                            r.label, op.values
                        ));
                    }
                }
                for (k, v) in want.values_has {
                    if op.values.get(*k).map(String::as_str) != Some(*v) {
                        failures.push(format!(
                            "{}: op {i} values {:?} lack {k}={v}",
                            r.label, op.values
                        ));
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn set_tags_error_table() {
        // (label, input, texts the error must contain; empty = any error)
        let cases: [(&str, &str, &[&str]); 17] = [
            // native_set_refuses_a_value_instead_of_storing_it_as_a_name
            (
                "native_set_refuses_a_value_instead_of_storing_it_as_a_name/1",
                "ALTER TABLE t SET TAGS (ssn = ('live.pii' = 'high', 'PII'))",
                &["takes tag names only", "ALTER COLUMN ssn SET TAGS"],
            ),
            (
                "native_set_refuses_a_value_instead_of_storing_it_as_a_name/2",
                "ALTER TABLE t SET TAGS (ssn = (PII = 'x'))",
                &["takes tag names only", "ALTER COLUMN ssn SET TAGS"],
            ),
            (
                "native_set_refuses_a_value_instead_of_storing_it_as_a_name/3",
                "ALTER TABLE t SET TAGS (a = ('x'), ssn = ('PII', 'k'='v'))",
                &["takes tag names only", "ALTER COLUMN ssn SET TAGS"],
            ),
            (
                "databricks_unset_tags_with_a_value_errors",
                "ALTER TABLE t ALTER COLUMN email UNSET TAGS ('k' = 'v')",
                &["without a value"],
            ),
            // databricks_malformed_column_tag_lists_error
            (
                "databricks_malformed_column_tag_lists_error/empty_set",
                "ALTER TABLE t ALTER COLUMN email SET TAGS ()",
                &[],
            ),
            (
                "databricks_malformed_column_tag_lists_error/missing_value",
                "ALTER TABLE t ALTER COLUMN email SET TAGS ('k' = )",
                &[],
            ),
            (
                "databricks_malformed_column_tag_lists_error/no_parens",
                "ALTER TABLE t ALTER COLUMN email SET TAGS 'k' = 'v'",
                &[],
            ),
            (
                "databricks_malformed_column_tag_lists_error/empty_unset",
                "ALTER TABLE t ALTER COLUMN email UNSET TAGS ()",
                &[],
            ),
            (
                "databricks_malformed_column_tag_lists_error/unclosed_paren",
                "ALTER TABLE t ALTER COLUMN email SET TAGS ('k' = 'v'",
                &[],
            ),
            // a_list_mixing_table_and_column_tags_is_refused
            (
                "a_list_mixing_table_and_column_tags_is_refused/table_first",
                "ALTER TABLE t SET TAGS ('k' = 'v', email = ('pii'))",
                &["cannot mix"],
            ),
            (
                "a_list_mixing_table_and_column_tags_is_refused/column_first",
                "ALTER TABLE t SET TAGS (email = ('pii'), 'k' = 'v')",
                &["cannot mix"],
            ),
            (
                "a_list_mixing_table_and_column_tags_is_refused/unset",
                "ALTER TABLE t UNSET TAGS ('k', email)",
                &["cannot mix"],
            ),
            // Recognizably SET TAGS but broken -> Err, not None (clear diagnostic).
            (
                "malformed_set_tags_errors/missing_value",
                "ALTER TABLE t SET TAGS (email = )",
                &[],
            ),
            (
                "malformed_set_tags_errors/no_parens",
                "ALTER TABLE t SET TAGS email = ('PII')",
                &[],
            ),
            // `SET TAGS (email = ('PII'` is missing the closing `)` on both the
            // tag list and the column's value list. Must Err (not None, not a
            // wrong parse) and name the offending column.
            (
                "unbalanced_inner_paren_errors_and_names_column",
                "ALTER TABLE t SET TAGS (email = ('PII'",
                &["email"],
            ),
            // Junk after the closing `)` of the tag list must not be silently
            // ignored: it indicates a malformed statement.
            (
                "trailing_garbage_after_tag_list_errors",
                "ALTER TABLE t SET TAGS (email = ('PII')) junk",
                &[],
            ),
            // An unterminated double-quote in an identifier must error instead
            // of silently truncating the rest of the statement.
            (
                "unterminated_quoted_identifier_errors",
                r#"ALTER TABLE "orders SET TAGS (email = ('PII'))"#,
                &["unterminated"],
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, texts) in cases {
            match try_parse_set_tags(sql) {
                Err(e) => {
                    let msg = e.to_string();
                    for t in texts {
                        if !msg.contains(t) {
                            failures.push(format!("{label}: error {msg:?} lacks {t:?}"));
                        }
                    }
                }
                other => failures.push(format!("{label}: got {other:?}, want Err")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn set_tags_not_claimed_table() {
        // Databricks table-level tags are left to the object parser; the rest
        // (SET TBLPROPERTIES, ADD COLUMN, ALTER COLUMN TYPE, CREATE/DROP TAG)
        // must all fall through (Ok(None)).
        let cases = [
            (
                "databricks_table_level_tags_are_left_to_the_object_parser/set_kv",
                "ALTER TABLE c.s.t SET TAGS ('lt_uc' = 'v')",
            ),
            (
                "databricks_table_level_tags_are_left_to_the_object_parser/set_key",
                "ALTER TABLE c.s.t SET TAGS ('lt_uc')",
            ),
            (
                "databricks_table_level_tags_are_left_to_the_object_parser/unset",
                "ALTER TABLE c.s.t UNSET TAGS ('lt_uc')",
            ),
            (
                "not_set_tags_returns_none/tblproperties",
                "ALTER TABLE t SET TBLPROPERTIES ('write.format.default' = 'parquet')",
            ),
            (
                "not_set_tags_returns_none/add_column",
                "ALTER TABLE t ADD COLUMN x INT",
            ),
            (
                "not_set_tags_returns_none/alter_column_type",
                "ALTER TABLE t ALTER COLUMN x TYPE BIGINT",
            ),
            (
                "not_set_tags_returns_none/create_tag",
                "ALTER TABLE t CREATE TAG v1",
            ),
            (
                "not_set_tags_returns_none/drop_tag",
                "ALTER TABLE t DROP TAG v1",
            ),
            ("not_set_tags_returns_none/select", "SELECT 1"),
        ];
        let mut failures = Vec::new();
        for (label, sql) in cases {
            match try_parse_set_tags(sql) {
                Ok(None) => {}
                other => failures.push(format!("{label}: got {other:?}, want Ok(None)")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}

#[cfg(test)]
mod masking_policy_parse_tests {
    use super::*;

    #[test]
    fn the_snowflake_attach_form_parses() {
        for sql in [
            "ALTER TABLE c.ns.t MODIFY COLUMN ssn SET MASKING POLICY mask_ssn",
            "alter table c.ns.t alter column ssn set masking policy mask_ssn;",
            "ALTER TABLE \"c\".\"ns\".\"t\" MODIFY COLUMN \"ssn\" SET MASKING POLICY \"mask_ssn\"",
        ] {
            let op = try_parse_masking_policy(sql)
                .expect(sql)
                .unwrap_or_else(|| panic!("not parsed: {sql}"));
            assert_eq!(op.table, "c.ns.t", "{sql}");
            assert_eq!(op.column, "ssn", "{sql}");
            assert_eq!(op.policy.as_deref(), Some("mask_ssn"), "{sql}");
        }
    }

    #[test]
    fn the_detach_form_parses_with_and_without_a_name() {
        for sql in [
            "ALTER TABLE c.ns.t MODIFY COLUMN ssn UNSET MASKING POLICY",
            "ALTER TABLE c.ns.t MODIFY COLUMN ssn UNSET MASKING POLICY mask_ssn",
        ] {
            let op = try_parse_masking_policy(sql).expect(sql).expect(sql);
            assert_eq!(op.policy, None, "{sql}: UNSET always detaches");
            assert_eq!(op.column, "ssn");
        }
    }

    #[test]
    fn an_attach_with_no_policy_name_is_an_error() {
        let err =
            try_parse_masking_policy("ALTER TABLE c.ns.t MODIFY COLUMN ssn SET MASKING POLICY")
                .expect_err("a name is required");
        assert!(
            err.to_string().contains("SHOW MASKING POLICIES"),
            "the error should point at how to find a name, got: {err}"
        );
    }

    /// Not ours: fall through to sqlparser rather than erroring.
    #[test]
    fn unrelated_alter_statements_are_not_claimed() {
        for sql in [
            "ALTER TABLE c.ns.t ADD COLUMN x VARCHAR",
            "ALTER TABLE c.ns.t MODIFY COLUMN ssn SET TAG pii = 'true'",
            "ALTER TABLE c.ns.t RENAME COLUMN a TO b",
            "SELECT 1",
        ] {
            assert_eq!(
                try_parse_masking_policy(sql).expect(sql),
                None,
                "{sql} must not be claimed as a masking-policy statement"
            );
        }
    }

    /// The tag parser must not claim the masking-policy forms either, or the
    /// classifier would route them to the tag handler with "MASKING" as a tag name.
    #[test]
    fn the_tag_parser_does_not_claim_the_masking_policy_forms() {
        for sql in [
            "ALTER TABLE c.ns.t MODIFY COLUMN ssn SET MASKING POLICY mask_ssn",
            "ALTER TABLE c.ns.t MODIFY COLUMN ssn UNSET MASKING POLICY",
        ] {
            assert!(
                matches!(try_parse_set_tags(sql), Ok(None)),
                "{sql}: the tag parser claimed a masking-policy statement: {:?}",
                try_parse_set_tags(sql)
            );
        }
    }
}
