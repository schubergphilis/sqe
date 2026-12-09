//! The JSON path subset Trino's `json_extract`, `json_extract_scalar` and
//! `json_size` accept: `$`, then any run of `.key`, `[n]`, `["key"]` and
//! `['key']`, for example `$.items[0].name` or `$["a.b"][1]`.
//!
//! A path that does not start with `$` is read as if it were `$.` followed
//! by it (`items.0.name`), and a dotted numeric segment indexes an array
//! (`$.items.0`): both are what SQE accepted before brackets were parsed,
//! kept so existing queries do not change. A path that does not parse, or
//! that names a missing key or index, yields `None` (SQL NULL).

use serde_json::Value;

/// One step of a parsed path.
#[derive(Debug, PartialEq, Eq)]
enum Step {
    /// `.key`: an object member, or an array index when the key is numeric.
    Dotted(String),
    /// `["key"]` / `['key']`: an object member only.
    Member(String),
    /// `[n]`: an array element only.
    Index(usize),
}

/// The value `path` names inside `value`, or `None`.
pub(crate) fn navigate<'a>(value: &'a Value, path: &str) -> Option<&'a Value> {
    let mut current = value;
    for step in parse(path)? {
        current = match step {
            Step::Dotted(key) => match current {
                Value::Object(obj) => obj.get(&key)?,
                Value::Array(arr) => arr.get(key.parse::<usize>().ok()?)?,
                _ => return None,
            },
            Step::Member(key) => current.as_object()?.get(&key)?,
            Step::Index(idx) => current.as_array()?.get(idx)?,
        };
    }
    Some(current)
}

/// The steps of `path`, or `None` when it does not parse.
fn parse(path: &str) -> Option<Vec<Step>> {
    let path = path.trim();
    let rest = match path.strip_prefix('$') {
        Some(rest) => rest,
        // Legacy form without `$`: `a.b` reads as `$.a.b`.
        None if path.is_empty() => "",
        None => return parse(&format!("$.{path}")),
    };
    let chars: Vec<char> = rest.chars().collect();
    let mut steps = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '.' => {
                let start = i + 1;
                let mut end = start;
                while end < chars.len() && chars[end] != '.' && chars[end] != '[' {
                    end += 1;
                }
                let key: String = chars[start..end].iter().collect();
                let key = key.trim();
                // `$.` alone, or `a..b`: skip the empty segment, as before.
                if !key.is_empty() {
                    steps.push(Step::Dotted(key.to_string()));
                }
                i = end;
            }
            '[' => {
                let close = chars[i..].iter().position(|&c| c == ']')? + i;
                let inner: String = chars[i + 1..close].iter().collect();
                let inner = inner.trim();
                let quoted = inner.len() >= 2
                    && ((inner.starts_with('"') && inner.ends_with('"'))
                        || (inner.starts_with('\'') && inner.ends_with('\'')));
                if quoted {
                    steps.push(Step::Member(inner[1..inner.len() - 1].to_string()));
                } else {
                    steps.push(Step::Index(inner.parse().ok()?));
                }
                i = close + 1;
            }
            c if c.is_whitespace() => i += 1,
            _ => return None,
        }
    }
    Some(steps)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn at(doc: &Value, path: &str) -> Option<Value> {
        navigate(doc, path).cloned()
    }

    #[test]
    fn paths_match_trino() {
        let obj = json!({"a": {"b": 1}});
        let items = json!({"items": [{"name": "x"}, {"name": "y"}]});
        let nested = json!([[1, 2], [3, 4]]);
        let quoted = json!({"a.b": {"c d": true}});
        let mixed = json!({"o": {"0": 1}, "a": [1]});
        let legacy = json!({"items": [{"name": "x"}], "o": {"0": "zero"}});
        let arr = json!({"a": [1]});
        // (label, doc, path, expected)
        let cases: Vec<(&str, &Value, &str, Option<Value>)> = vec![
            ("root_and_dotted_members/root", &obj, "$", Some(obj.clone())),
            ("root_and_dotted_members/a.b", &obj, "$.a.b", Some(json!(1))),
            ("root_and_dotted_members/missing", &obj, "$.a.missing", None),
            (
                "bracket_index_after_member/0",
                &items,
                "$.items[0].name",
                Some(json!("x")),
            ),
            (
                "bracket_index_after_member/1",
                &items,
                "$.items[1].name",
                Some(json!("y")),
            ),
            (
                "bracket_index_after_member/out_of_range",
                &items,
                "$.items[2].name",
                None,
            ),
            (
                "bracket_index_at_root_and_nested/nested",
                &nested,
                "$[1][0]",
                Some(json!(3)),
            ),
            (
                "bracket_index_at_root_and_nested/spaces",
                &nested,
                "$[ 0 ]",
                Some(json!([1, 2])),
            ),
            (
                "quoted_member_keeps_dots_and_spaces/double",
                &quoted,
                r#"$["a.b"]["c d"]"#,
                Some(json!(true)),
            ),
            (
                "quoted_member_keeps_dots_and_spaces/single",
                &quoted,
                "$['a.b']['c d']",
                Some(json!(true)),
            ),
            (
                "index_on_object_and_member_on_array_are_null/index_on_object",
                &mixed,
                "$.o[0]",
                None,
            ),
            (
                "index_on_object_and_member_on_array_are_null/member_on_array",
                &mixed,
                r#"$.a["0"]"#,
                None,
            ),
            (
                "legacy_forms_still_resolve/dollar_dotted_index",
                &legacy,
                "$.items.0.name",
                Some(json!("x")),
            ),
            (
                "legacy_forms_still_resolve/no_dollar",
                &legacy,
                "items.0.name",
                Some(json!("x")),
            ),
            (
                "legacy_forms_still_resolve/object_numeric_key",
                &legacy,
                "$.o.0",
                Some(json!("zero")),
            ),
            (
                "legacy_forms_still_resolve/empty",
                &legacy,
                "",
                Some(legacy.clone()),
            ),
            (
                "legacy_forms_still_resolve/dollar_dot",
                &legacy,
                "$.",
                Some(legacy.clone()),
            ),
            ("malformed_paths_are_null/unclosed", &arr, "$.a[0", None),
            ("malformed_paths_are_null/non_numeric", &arr, "$.a[x]", None),
            ("malformed_paths_are_null/negative", &arr, "$.a[-1]", None),
            ("malformed_paths_are_null/no_dot", &arr, "$a", None),
        ];
        let mut failures = Vec::new();
        for (label, doc, path, want) in cases {
            let got = at(doc, path);
            if got != want {
                failures.push(format!("{label}: {path}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
