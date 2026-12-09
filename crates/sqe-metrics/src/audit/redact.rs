//! PII redaction for audit payloads: SQL literal scrubbing and GDPR identifier
//! handling ([`GdprIdentifierMode`]).

/// Redact common PII patterns and secret literals from SQL text for audit
/// log safety.
///
/// Replaces:
/// - Email addresses -> [EMAIL]
/// - Phone numbers (US/intl) -> [PHONE]
/// - SSN patterns (XXX-XX-XXXX) -> [SSN]
/// - Credit card-like numbers (13-19 digits) -> [CARD]
/// - Quoted secret literals (`TOKEN '...'`, `PASSWORD '...'`,
///   `ACCESS_KEY_ID '...'` / `KEY_ID '...'`, `SECRET_ACCESS_KEY '...'`,
///   `SESSION_TOKEN '...'`, `SECRET '...'`) -> [REDACTED]
///
/// The secret-literal pass is the belt-and-suspenders guard for issue #4:
/// without it, `CREATE SECRET ... TOKEN '<jwt>'` lands verbatim in the audit
/// JSONL, OTel/Loki sinks, and any debug-level trace, exfiltrating every
/// long-lived bearer ever created in the cluster.
///
/// IMPORTANT (SQL-07): `redact_pii` is **best-effort pattern matching**, not a
/// guarantee. It catches email / SSN / phone / card / secret-keyword *shapes*;
/// it does NOT catch free-form sensitive literals such as
/// `WHERE patient_id = 'P-998877'` or `WHERE diagnosis = 'HIV positive'`. For
/// sinks at a different trust boundary (lineage), prefer [`strip_sql_literals`]
/// (which removes ALL literals) plus the SQL hash.
pub fn redact_pii(sql: &str) -> String {
    use std::sync::OnceLock;

    static EMAIL_RE: OnceLock<regex::Regex> = OnceLock::new();
    static SSN_RE: OnceLock<regex::Regex> = OnceLock::new();
    static PHONE_RE: OnceLock<regex::Regex> = OnceLock::new();
    static CARD_RE: OnceLock<regex::Regex> = OnceLock::new();
    static SECRET_RE: OnceLock<regex::Regex> = OnceLock::new();
    static SECRET_KV_RE: OnceLock<regex::Regex> = OnceLock::new();

    let email_re = EMAIL_RE.get_or_init(|| {
        regex::Regex::new(r"'[^']*[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}[^']*'").unwrap()
    });
    let ssn_re = SSN_RE.get_or_init(|| regex::Regex::new(r"'\d{3}-\d{2}-\d{4}'").unwrap());
    let phone_re = PHONE_RE.get_or_init(|| {
        regex::Regex::new(r"'(?:\+?\d{1,3}[-.\s]?)?\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4}'").unwrap()
    });
    let card_re = CARD_RE
        .get_or_init(|| regex::Regex::new(r"'\d{4}[-\s]?\d{4}[-\s]?\d{4}[-\s]?\d{1,7}'").unwrap());
    let secret_re = SECRET_RE.get_or_init(|| {
        regex::Regex::new(
            // Keyword = any identifier ENDING in a secret-ish suffix, so the
            // ATTACH dialect (`S3_SECRET_KEY`, `S3_ACCESS_KEY`,
            // `S3_SESSION_TOKEN`) and `CLIENT_SECRET` / `ACCESS_KEY_ID` all
            // match without a per-dialect list (#744 #762). `KEY_ID` also
            // covers the DuckDB-style S3 secret's bare `KEY_ID` and
            // `KMS_KEY_ID`; it replaces `ACCESS_KEY_ID`, which it contains.
            // The literal accepts SQL `''` escapes so `PASSWORD 'it''s'` is
            // consumed whole instead of stopping at the doubled quote (#733).
            // `=>` is the named TVF argument form (`secret_key => '...'`).
            r"(?i)\b([A-Z0-9_]*(?:TOKEN|PASSWORD|PASSWD|SECRET|ACCESS_KEY|KEY_ID|SECRET_KEY|API_KEY|BEARER))\b(\s*=>\s*|\s*=\s*|\s+|\s*\(\s*)'(?:[^']|'')*'",
        )
        .unwrap()
    });
    // A whole `'<secret-ish key>=value'` literal (option-string form).
    let secret_kv_re = SECRET_KV_RE.get_or_init(|| {
        regex::Regex::new(
            r"(?i)'([A-Z0-9_]*(?:TOKEN|PASSWORD|PASSWD|SECRET|ACCESS_KEY|KEY_ID|SECRET_KEY|API_KEY|BEARER)\s*=)(?:[^']|'')*'",
        )
        .unwrap()
    });

    let mut result = sql.to_string();
    result = email_re.replace_all(&result, "'[EMAIL]'").to_string();
    result = ssn_re.replace_all(&result, "'[SSN]'").to_string();
    result = phone_re.replace_all(&result, "'[PHONE]'").to_string();
    result = card_re.replace_all(&result, "'[CARD]'").to_string();
    result = secret_re
        .replace_all(&result, "$1$2'[REDACTED]'")
        .to_string();
    result = secret_kv_re
        .replace_all(&result, "'$1[REDACTED]'")
        .to_string();
    result
}

use sha2::{Digest, Sha256};

/// Modes for handling GDPR-tagged column identifiers in logged SQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GdprIdentifierMode {
    /// Replace the identifier with a stable per-(salt, column) token of the
    /// form `col_<first 8 hex digits of sha256(salt + lowercased name)>`.
    /// Queries referencing the same column share the same token across log
    /// lines, so they remain correlatable without leaking the column name.
    Tokenize,
    /// Replace the identifier with the literal string `[GDPR]`.
    Drop,
    /// Leave the identifier in place (name is not sensitive by itself).
    Keep,
}

/// Mask GDPR-tagged column identifiers (and adjacent literal values) in `sql`.
///
/// For each column name in `masked_columns`:
/// - The identifier is replaced case-insensitively (word boundaries) per `mode`.
/// - If any masked column matched, ALL string and numeric literals in the
///   resulting SQL are stripped via [`strip_sql_literals`] so adjacent VALUES
///   cannot survive regardless of quoting or position.
///
/// Empty `masked_columns` returns `sql` unchanged (byte-identical).
pub fn mask_gdpr_columns(
    sql: &str,
    masked_columns: &[String],
    mode: GdprIdentifierMode,
    salt: &str,
) -> String {
    if masked_columns.is_empty() {
        return sql.to_string();
    }
    let mut out = sql.to_string();
    let mut any = false;
    for col in masked_columns {
        let pattern = format!(r"(?i)\b{}\b", regex::escape(col));
        let re = match regex::Regex::new(&pattern) {
            Ok(r) => r,
            Err(_) => continue,
        };
        if !re.is_match(&out) {
            continue;
        }
        any = true;
        let replacement = match mode {
            GdprIdentifierMode::Keep => col.clone(),
            GdprIdentifierMode::Drop => "[GDPR]".to_string(),
            GdprIdentifierMode::Tokenize => {
                let mut h = Sha256::new();
                h.update(salt.as_bytes());
                h.update(col.to_lowercase().as_bytes());
                let hex = hex::encode(h.finalize());
                format!("col_{}", &hex[..8])
            }
        };
        out = re.replace_all(&out, replacement.as_str()).to_string();
    }
    if any {
        out = strip_sql_literals(&out);
    }
    out
}

/// SQL-07: replace every string and numeric literal in `sql` with a `?`
/// placeholder, leaving structure (keywords, identifiers, operators) intact.
///
/// Unlike [`redact_pii`] (pattern-only, best-effort), this removes ALL literal
/// values, so free-form sensitive data in predicates
/// (`WHERE patient_id = 'P-998877'`, `WHERE diagnosis = 'HIV positive'`,
/// `WHERE balance > 50000`) cannot reach a sink. Use it for sinks that sit at
/// a different trust boundary than the SQL client (lineage). The query shape is
/// preserved for debugging; correlate exact text via the SQL hash if needed.
///
/// Single-quoted strings (with `''` escapes) become `'?'`; standalone numeric
/// literals become `?`. A best-effort lexer, not a full SQL parser, but it is
/// total (never panics) and fail-closed (an unterminated quote consumes to EOL).
pub fn strip_sql_literals(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        if c == b'\'' {
            // String literal: consume until the closing quote, handling the
            // doubled-quote ('') escape. Emit a single placeholder.
            out.push_str("'?'");
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\'' {
                    // Doubled quote -> escaped quote, stay in the string.
                    if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    i += 1; // closing quote
                    break;
                }
                i += 1;
            }
        } else if c.is_ascii_digit() && (i == 0 || !is_ident_byte(bytes[i - 1])) {
            // Numeric literal not part of an identifier (e.g. not `col1`).
            // Consume digits, decimal point, and exponent.
            out.push('?');
            i += 1;
            while i < bytes.len()
                && (bytes[i].is_ascii_digit()
                    || bytes[i] == b'.'
                    || bytes[i] == b'e'
                    || bytes[i] == b'E'
                    || bytes[i] == b'+'
                    || bytes[i] == b'-')
            {
                // Stop a trailing +/- that is an operator, not an exponent sign.
                if (bytes[i] == b'+' || bytes[i] == b'-')
                    && !(i > 0 && (bytes[i - 1] == b'e' || bytes[i - 1] == b'E'))
                {
                    break;
                }
                i += 1;
            }
        } else {
            // Push this UTF-8 character whole (i is at a char boundary here
            // because string/number branches only advance over ASCII bytes).
            let ch_len = utf8_char_len(c);
            let end = (i + ch_len).min(bytes.len());
            out.push_str(&sql[i..end]);
            i = end;
        }
    }
    out
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn utf8_char_len(first: u8) -> usize {
    if first < 0x80 {
        1
    } else if first >> 5 == 0b110 {
        2
    } else if first >> 4 == 0b1110 {
        3
    } else if first >> 3 == 0b11110 {
        4
    } else {
        1
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- Task 7: GDPR column masking ---

    #[test]
    fn tokenize_hides_value_and_replaces_identifier_stably() {
        let sql = "SELECT id FROM users WHERE email = 'alice@x.io' AND email <> 'bob@x.io'";
        let out = mask_gdpr_columns(sql, &["email".into()], GdprIdentifierMode::Tokenize, "s1");
        assert!(!out.contains("alice@x.io"));
        assert!(!out.contains("bob@x.io"));
        assert!(!out.contains("email"));
        // Same column tokenizes to the same token within one salt (correlatable).
        let token_count = out.matches("col_").count();
        assert_eq!(token_count, 2);
    }

    #[test]
    fn mask_gdpr_columns_table() {
        // (label, sql, mode, substrings the output must hold, substrings it
        // must not, whether the output must equal the input)
        type Case<'a> = (
            &'a str,
            &'a str,
            GdprIdentifierMode,
            Vec<&'a str>,
            Vec<&'a str>,
            bool,
        );
        let cases: Vec<Case> = vec![
            (
                "drop_mode_removes_identifier_entirely",
                "SELECT email FROM users",
                GdprIdentifierMode::Drop,
                vec![],
                vec!["email"],
                false,
            ),
            (
                "keep_mode_keeps_identifier_but_strips_value",
                "SELECT id FROM users WHERE email = 'alice@x.io'",
                GdprIdentifierMode::Keep,
                vec!["email"],
                vec!["alice@x.io"],
                false,
            ),
            (
                "non_gdpr_columns_untouched",
                "SELECT id FROM users WHERE country = 'NL'",
                GdprIdentifierMode::Tokenize,
                vec![],
                vec![],
                true,
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, mode, present, absent, unchanged) in cases {
            let out = mask_gdpr_columns(sql, &["email".into()], mode, "s1");
            for needle in present {
                if !out.contains(needle) {
                    failures.push(format!("{label}: {needle:?} missing from {out}"));
                }
            }
            for needle in absent {
                if out.contains(needle) {
                    failures.push(format!("{label}: {needle:?} must not appear in {out}"));
                }
            }
            if unchanged && out != sql {
                failures.push(format!("{label}: got {out:?}, want unchanged {sql:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn redact_pii_patterns_table() {
        // (label, sql, substrings the output must hold, substrings it must not)
        let cases = [
            (
                "redact_email_in_where_clause",
                "SELECT * FROM users WHERE email = 'alice@example.com'",
                vec!["[EMAIL]"],
                vec!["alice@example.com"],
            ),
            (
                "redact_ssn",
                "SELECT * FROM records WHERE ssn = '123-45-6789'",
                vec!["[SSN]"],
                vec!["123-45-6789"],
            ),
            (
                "redact_phone",
                "SELECT * FROM contacts WHERE phone = '(555) 123-4567'",
                vec!["[PHONE]"],
                vec![],
            ),
            (
                "redact_multiple_patterns",
                "INSERT INTO users (email, ssn) VALUES ('bob@test.com', '987-65-4321')",
                vec!["[EMAIL]", "[SSN]"],
                vec!["bob@test.com"],
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, present, absent) in cases {
            let redacted = redact_pii(sql);
            for needle in present {
                if !redacted.contains(needle) {
                    failures.push(format!("{label}: {needle:?} missing from {redacted}"));
                }
            }
            for needle in absent {
                if redacted.contains(needle) {
                    failures.push(format!("{label}: {needle:?} must not appear in {redacted}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn redact_pii_unchanged_table() {
        let cases = [
            (
                "no_redaction_for_normal_sql",
                "SELECT id, name FROM products WHERE category = 'electronics'",
            ),
            (
                "redact_does_not_touch_column_named_token",
                "SELECT token FROM creds WHERE id = 1",
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql) in cases {
            let redacted = redact_pii(sql);
            if redacted != sql {
                failures.push(format!("{label}: got {redacted:?}, want unchanged {sql:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // --- Secret-literal redaction (issue #4 regression tests) ---

    #[test]
    fn redact_secret_literals_table() {
        // (label, sql, literals that must not survive, substrings the output
        // must hold, minimum [REDACTED] count, substring of the uppercased
        // output)
        type Case<'a> = (
            &'a str,
            &'a str,
            Vec<&'a str>,
            Vec<&'a str>,
            usize,
            Option<&'a str>,
        );
        let cases: Vec<Case> = vec![
            (
                "redact_create_secret_bearer_token",
                "CREATE SECRET my_token (TYPE bearer, TOKEN 'eyJhbGciOiJSUzI1NiJ9.payload.sig')",
                vec!["eyJhbGciOiJSUzI1NiJ9.payload.sig"],
                vec![],
                1,
                Some("TOKEN"),
            ),
            (
                "redact_create_secret_password",
                "CREATE SECRET my_pw (TYPE password, PASSWORD 'hunter2!correct horse')",
                vec!["hunter2!correct horse"],
                vec![],
                1,
                None,
            ),
            (
                "redact_create_secret_aws_keys",
                // nosemgrep: opt.aikido.semgrep-rules.generic.secrets.gitleaks.aws-access-token -- AWS's documented example key, redaction test input
                "CREATE SECRET aws (TYPE aws, ACCESS_KEY_ID 'AKIAIOSFODNN7EXAMPLE', \
                SECRET_ACCESS_KEY 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY', \
                SESSION_TOKEN 'FQoDYXdzEPv...EXAMPLE')",
                // nosemgrep: opt.aikido.semgrep-rules.generic.secrets.gitleaks.aws-access-token -- AWS's documented example key, asserting it is redacted
                vec![
                    "AKIAIOSFODNN7EXAMPLE",
                    "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
                    "FQoDYXdzEPv...EXAMPLE",
                ],
                vec![],
                3,
                None,
            ),
            (
                "redact_secret_kv_equals_style",
                "CREATE SECRET s WITH (token = 'abc.def.ghi', password = 'hunter2')",
                vec!["abc.def.ghi", "hunter2"],
                vec![],
                0,
                None,
            ),
            (
                "redact_secret_case_insensitive",
                "CREATE SECRET x (token 'abc', Password 'def', api_key 'ghi')",
                vec!["'abc'", "'def'", "'ghi'"],
                vec![],
                0,
                None,
            ),
            (
                // #733: `''` inside the literal must not end the match early.
                "redact_secret_with_doubled_quote_escape",
                "CREATE SECRET s (TYPE password, PASSWORD 'it''s-secret-tail')",
                vec!["secret-tail"],
                vec!["PASSWORD '[REDACTED]'"],
                0,
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, leaked, present, min_redacted, upper) in cases {
            let redacted = redact_pii(sql);
            for needle in leaked {
                if redacted.contains(needle) {
                    failures.push(format!("{label}: {needle:?} survived: {redacted}"));
                }
            }
            for needle in present {
                if !redacted.contains(needle) {
                    failures.push(format!("{label}: {needle:?} missing from {redacted}"));
                }
            }
            let count = redacted.matches("[REDACTED]").count();
            if count < min_redacted {
                failures.push(format!(
                    "{label}: {count} [REDACTED] markers, want >= {min_redacted}: {redacted}"
                ));
            }
            if let Some(needle) = upper {
                if !redacted.to_uppercase().contains(needle) {
                    failures.push(format!("{label}: {needle:?} missing from {redacted}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// DuckDB-style S3 secrets spell the access key id `KEY_ID`. The pattern
    /// only knew `ACCESS_KEY_ID`, so the id reached both audit files verbatim
    /// (seen live: `KEY_ID 'AKIA...'` in audit.jsonl and audit.ocsf.jsonl).
    #[test]
    fn redact_bare_key_id() {
        // nosemgrep: opt.aikido.semgrep-rules.generic.secrets.gitleaks.aws-access-token -- AWS's documented example key, redaction test input
        let sql = "CREATE SECRET s (TYPE s3, KEY_ID 'AKIAIOSFODNN7EXAMPLE', SECRET 'x', \
            KMS_KEY_ID = 'arn:aws:kms:eu-west-1:000000000000:key/abc')";
        let redacted = redact_pii(sql);
        // nosemgrep: opt.aikido.semgrep-rules.generic.secrets.gitleaks.aws-access-token -- AWS's documented example key, asserting it is redacted
        assert!(!redacted.contains("AKIAIOSFODNN7EXAMPLE"), "{redacted}");
        assert!(!redacted.contains("key/abc"), "{redacted}");
        assert!(redacted.contains("KEY_ID '[REDACTED]'"), "{redacted}");
        // A column that merely ends in _ID is not a credential keyword.
        let plain = redact_pii("SELECT * FROM t WHERE customer_id = '42'");
        assert!(plain.contains("'42'"), "{plain}");
    }

    #[test]
    fn redact_attach_s3_credentials() {
        // #744 #762: ATTACH dialect option names.
        let sql = "ATTACH 'x' AS lake (TYPE iceberg_rest, S3_ACCESS_KEY 'AKIAEXAMPLE', \
            S3_SECRET_KEY = 'wJalrXUtnFEMI/EXAMPLE', S3_SESSION_TOKEN 'FQoDEXAMPLE', \
            CLIENT_SECRET 'oidc-secret', S3_ENDPOINT 'http://minio:9000')";
        let redacted = redact_pii(sql);
        for leaked in [
            "AKIAEXAMPLE",
            "wJalrXUtnFEMI/EXAMPLE",
            "FQoDEXAMPLE",
            "oidc-secret",
        ] {
            assert!(!redacted.contains(leaked), "{leaked} leaked: {redacted}");
        }
        assert!(
            redacted.contains("S3_SECRET_KEY = '[REDACTED]'"),
            "{redacted}"
        );
        assert!(
            redacted.contains("'http://minio:9000'"),
            "non-secret option must survive: {redacted}"
        );
    }

    #[test]
    fn redact_tvf_named_and_key_value_secret_args() {
        // Named TVF arguments (`secret_key => '...'`) and `'key=value'`
        // option literals.
        let sql = "SELECT * FROM read_parquet('s3://b/x.parquet', \
            access_key => 'AKIAEXAMPLE', secret_key=>'wJalrEXAMPLE', \
            'session_token=FQoDEXAMPLE', endpoint => 'http://minio:9000')";
        let redacted = redact_pii(sql);
        for leaked in ["AKIAEXAMPLE", "wJalrEXAMPLE", "FQoDEXAMPLE"] {
            assert!(!redacted.contains(leaked), "{leaked} leaked: {redacted}");
        }
        assert!(
            redacted.contains("secret_key=>'[REDACTED]'"),
            "{redacted}"
        );
        assert!(
            redacted.contains("'session_token=[REDACTED]'"),
            "{redacted}"
        );
        assert!(
            redacted.contains("'http://minio:9000'"),
            "non-secret arg must survive: {redacted}"
        );
    }

    // --- SQL-07: literal stripping for lineage sinks ---

    #[test]
    fn strip_literals_removes_freeform_pii() {
        // The exact case redact_pii misses: a non-pattern sensitive literal.
        let sql = "SELECT * FROM patients WHERE patient_id = 'P-998877'";
        let stripped = strip_sql_literals(sql);
        assert!(
            !stripped.contains("P-998877"),
            "freeform literal leaked: {stripped}"
        );
        assert!(
            stripped.contains("'?'"),
            "string literal must become a placeholder"
        );
        // Structure (table + column) is preserved for debugging.
        assert!(stripped.contains("patients"));
        assert!(stripped.contains("patient_id"));
    }

    #[test]
    fn strip_literals_removes_numbers_but_keeps_identifiers() {
        let sql = "SELECT col1, col2 FROM t WHERE balance > 50000 AND year = 2026";
        let stripped = strip_sql_literals(sql);
        assert!(
            !stripped.contains("50000"),
            "numeric literal leaked: {stripped}"
        );
        assert!(
            !stripped.contains("2026"),
            "numeric literal leaked: {stripped}"
        );
        // `col1`/`col2` are identifiers with trailing digits, not literals.
        assert!(
            stripped.contains("col1"),
            "identifier must survive: {stripped}"
        );
        assert!(
            stripped.contains("col2"),
            "identifier must survive: {stripped}"
        );
    }

    #[test]
    fn strip_sql_literals_table() {
        // (label, sql, substrings the output must not hold, substrings it must)
        let cases = [
            (
                "strip_literals_handles_escaped_quotes",
                "SELECT * FROM t WHERE name = 'O''Brien'",
                vec!["Brien"],
                vec!["'?'"],
            ),
            // Must not panic; consumes to end of input.
            (
                "strip_literals_total_on_unterminated_quote",
                "SELECT * FROM t WHERE x = 'oops",
                vec!["oops"],
                vec![],
            ),
            // Non-ASCII identifier/comment bytes must pass through without
            // panic.
            (
                "strip_literals_preserves_non_ascii_structure",
                "SELECT * FROM t -- café WHERE x = 'sécret'",
                vec!["sécret"],
                vec!["café"],
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, absent, present) in cases {
            let stripped = strip_sql_literals(sql);
            for needle in absent {
                if stripped.contains(needle) {
                    failures.push(format!("{label}: {needle:?} leaked: {stripped}"));
                }
            }
            for needle in present {
                if !stripped.contains(needle) {
                    failures.push(format!("{label}: {needle:?} missing from {stripped}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
