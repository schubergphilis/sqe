//! Token-level helpers shared by the classifier and the SQL front door.
//!
//! Everything here operates on sqlparser's token stream rather than on the
//! raw text, so quoting, comments, whitespace and case are handled the way
//! the parser handles them. The classifier used to test uppercased string
//! prefixes before the parser ran (review finding 107); these helpers are
//! what replaced those tests.

use sqe_core::{SqeError, SqeErrorCode};
use sqlparser::dialect::Dialect;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};

/// Typed syntax error without an upstream source.
pub(crate) fn syntax_error(message: impl Into<String>) -> SqeError {
    SqeError::with_code(SqeErrorCode::SyntaxError, message.into())
}

/// Typed syntax error that keeps the sqlparser error as its source.
pub(crate) fn parse_error(e: ParserError) -> SqeError {
    SqeError::sourced(SqeErrorCode::SyntaxError, format!("Parse error: {e}"), e)
}

/// Tokenize `sql` once, keeping locations. Tokenizer failures (unterminated
/// string, bad escape) surface as typed syntax errors.
pub(crate) fn tokenize(dialect: &dyn Dialect, sql: &str) -> sqe_core::Result<Vec<TokenWithSpan>> {
    Tokenizer::new(dialect, sql)
        .tokenize_with_location()
        .map_err(|e| parse_error(ParserError::TokenizerError(e.to_string())))
}

/// Append the source text of `tok`, for rewrites that rebuild SQL from a
/// token stream. `Token`'s `Display` is not a round trip for a `--` comment:
/// the tokenizer stops the comment before its newline and emits the newline
/// as its own token, while `Display` writes the comment with a newline, so
/// every rewritten comment gained a blank line (and a comment at the end of
/// the input gained a newline).
pub(crate) fn push_token(out: &mut String, tok: &Token) {
    use sqlparser::tokenizer::Whitespace;
    match tok {
        Token::Whitespace(Whitespace::SingleLineComment { prefix, comment }) => {
            out.push_str(prefix);
            out.push_str(comment);
        }
        other => out.push_str(&other.to_string()),
    }
}

/// The source text of `tok`; see [`push_token`].
pub(crate) fn token_text(tok: &Token) -> String {
    let mut out = String::new();
    push_token(&mut out, tok);
    out
}

fn is_significant(tok: &Token) -> bool {
    !matches!(tok, Token::Whitespace(_) | Token::EOF)
}

/// Reject input that carries more than one statement. Trailing semicolons
/// (`SELECT 1;`, `SELECT 1;;`) are fine; a semicolon followed by another
/// significant token is not. The error names the position of the second
/// statement so a client that concatenated a script can see where the cut
/// is. Only the first statement used to be executed and the rest silently
/// dropped (finding 107).
pub(crate) fn reject_multi_statement(tokens: &[TokenWithSpan]) -> sqe_core::Result<()> {
    let mut after_semicolon = false;
    for tok in tokens {
        match &tok.token {
            Token::SemiColon => after_semicolon = true,
            t if after_semicolon && is_significant(t) => {
                let loc = tok.span.start;
                return Err(syntax_error(format!(
                    "Parse error: multiple statements are not supported; a second statement \
                     starts at line {}, column {}. Send one statement per request.",
                    loc.line, loc.column
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Reject text that [`crate::front_door::ExecutionDialect`] tokenizes
/// differently from `GenericDialect` (#683). Every classifier parses with
/// Generic, but DataFusion plans the text under the execution dialect, and
/// the two disagree on nested block comments, `q'[...]'`, `E'...'` and
/// `U&'...'` strings and `@`/`#` in identifiers. `/* /* */ INSERT INTO t ...;
/// -- */ SELECT * FROM t` was a SELECT to the classifier and an INSERT to the
/// planner. `tokens` is the Generic stream of `sql`; comments count, so the
/// two must agree on where every comment ends as well.
pub(crate) fn reject_dialect_divergence(
    sql: &str,
    tokens: &[TokenWithSpan],
) -> sqe_core::Result<()> {
    let execution = tokenize(&crate::front_door::ExecutionDialect, sql).unwrap_or_default();
    let Some(at) = tokens
        .iter()
        .zip(&execution)
        .position(|(generic, engine)| generic.token != engine.token)
        .or((tokens.len() != execution.len()).then(|| tokens.len().min(execution.len())))
    else {
        return Ok(());
    };
    let loc = tokens.get(at).or(tokens.last()).map(|t| t.span.start);
    Err(syntax_error(format!(
        "Parse error: the engine's SQL dialect reads this statement differently from \
         line {}, column {} (a nested block comment, or a q'[...]', E'...' or U&'...' \
         string); rewrite it without them.",
        loc.map_or(1, |l| l.line),
        loc.map_or(1, |l| l.column)
    )))
}

/// Convert a tokenizer `Location` (1-based line and column, columns counted
/// in characters) into a byte offset into `sql`. Used to hand the text of a
/// statement body -- starting at its first significant token, so leading
/// comments and whitespace are dropped -- to the sub-parsers that still
/// operate on strings.
pub(crate) fn byte_offset(sql: &str, loc: Location) -> usize {
    if loc.line == 0 {
        return 0;
    }
    let mut line = 1u64;
    let mut column = 1u64;
    for (idx, ch) in sql.char_indices() {
        if line == loc.line && column == loc.column {
            return idx;
        }
        if ch == '\n' {
            line += 1;
            column = 1;
        } else {
            column += 1;
        }
    }
    sql.len()
}

/// Case-insensitive ASCII prefix strip. `prefix` must be ASCII, so its byte
/// length is a char boundary in `s`; matching and slicing the same string
/// avoids the uppercase-then-slice mismatch that used to panic (finding 107).
pub(crate) fn strip_prefix_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    let pfx = prefix.as_bytes();
    let head = s.as_bytes().get(..pfx.len())?;
    head.eq_ignore_ascii_case(pfx).then(|| &s[pfx.len()..])
}

/// True for a byte that can continue an unquoted SQL identifier.
pub(crate) fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// The uppercased value of the token at `parser`'s current position plus `n`
/// when it is an unquoted word (keyword or plain identifier); `None` for
/// quoted identifiers, literals, punctuation and EOF.
pub(crate) fn word_at(parser: &Parser, n: usize) -> Option<String> {
    match parser.peek_nth_token(n).token {
        Token::Word(w) if w.quote_style.is_none() => Some(w.value.to_ascii_uppercase()),
        _ => None,
    }
}

/// Uppercased leading unquoted words, at most `max`, stopping at the first
/// token that is not an unquoted word. This is what the classifier
/// dispatches on.
pub(crate) fn leading_words(parser: &Parser, max: usize) -> Vec<String> {
    (0..max).map_while(|n| word_at(parser, n)).collect()
}

/// Consume the next token when it is the unquoted word `word` (case
/// insensitive). Works for both reserved keywords and plain identifiers such
/// as `TAGS` or `WRITE_BRANCH`, which sqlparser does not model as keywords.
pub(crate) fn consume_word(parser: &mut Parser, word: &str) -> bool {
    if word_at(parser, 0).as_deref() == Some(&word.to_ascii_uppercase()) {
        parser.next_token();
        true
    } else {
        false
    }
}

/// Consume the exact sequence `words`, or consume nothing and return false.
pub(crate) fn consume_words(parser: &mut Parser, words: &[&str]) -> bool {
    let all_match = words
        .iter()
        .enumerate()
        .all(|(i, w)| word_at(parser, i).as_deref() == Some(&w.to_ascii_uppercase()));
    if all_match {
        for _ in words {
            parser.next_token();
        }
    }
    all_match
}

/// Require the unquoted word `word` next; error otherwise.
pub(crate) fn expect_word(parser: &mut Parser, word: &str) -> sqe_core::Result<()> {
    if consume_word(parser, word) {
        Ok(())
    } else {
        let found = parser.peek_token();
        parser.expected::<()>(word, found).map_err(parse_error)
    }
}

/// Require that only trailing semicolons remain. Anything else is a syntax
/// error naming the offending token.
pub(crate) fn expect_end(parser: &mut Parser) -> sqe_core::Result<()> {
    while parser.consume_token(&Token::SemiColon) {}
    let tok = parser.peek_token();
    if tok.token == Token::EOF {
        Ok(())
    } else {
        parser
            .expected::<()>("end of statement", tok)
            .map_err(parse_error)
    }
}

/// True when only trailing semicolons remain.
pub(crate) fn at_end(parser: &mut Parser) -> bool {
    while parser.consume_token(&Token::SemiColon) {}
    parser.peek_token().token == Token::EOF
}

/// Parse a possibly dotted, possibly quoted object reference and return it
/// as written (quotes preserved), e.g. `"my ns"."my tbl"`. Handlers that
/// receive these strings already split and unquote them themselves.
pub(crate) fn parse_name_ref(parser: &mut Parser) -> sqe_core::Result<String> {
    parser
        .parse_object_name(false)
        .map(|n| n.to_string())
        .map_err(parse_error)
}

/// Parse a principal or policy name: a bare or double-quoted identifier, or a
/// single-quoted string. Returns the unquoted value.
pub(crate) fn parse_principal_name(parser: &mut Parser) -> sqe_core::Result<String> {
    match parser.peek_token().token {
        Token::SingleQuotedString(s) => {
            parser.next_token();
            Ok(s)
        }
        _ => parser
            .parse_identifier()
            .map(|i| i.value)
            .map_err(parse_error),
    }
}

/// Remaining source text from the parser's current token to the end, with
/// trailing semicolons and whitespace removed. Empty when at EOF.
pub(crate) fn remaining_text<'a>(parser: &Parser, sql: &'a str) -> &'a str {
    let tok = parser.peek_token();
    if tok.token == Token::EOF {
        return "";
    }
    sql[byte_offset(sql, tok.span.start)..]
        .trim()
        .trim_end_matches(';')
        .trim()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::GenericDialect;

    fn toks(sql: &str) -> Vec<TokenWithSpan> {
        tokenize(&GenericDialect {}, sql).unwrap()
    }

    #[test]
    fn reject_multi_statement_cases() {
        // (label, input, None = accepted, Some(position) = SyntaxError naming it)
        let cases: [(&str, &str, Option<&str>); 6] = [
            (
                "trailing_semicolons_are_not_a_second_statement/single",
                "SELECT 1;",
                None,
            ),
            (
                "trailing_semicolons_are_not_a_second_statement/doubled",
                "SELECT 1;;  ",
                None,
            ),
            (
                "trailing_semicolons_are_not_a_second_statement/literal",
                "SELECT ';' ; ",
                None,
            ),
            (
                "a_second_statement_is_named_by_position",
                "SELECT 1;\n  SELECT 2",
                Some("line 2, column 3"),
            ),
            (
                "a_semicolon_inside_a_literal_or_comment_is_ignored/line_comment",
                "SELECT 'a; b' -- ; SELECT 2",
                None,
            ),
            (
                "a_semicolon_inside_a_literal_or_comment_is_ignored/block_comment",
                "SELECT 1 /* ; SELECT 2 */",
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, input, want) in cases {
            match (reject_multi_statement(&toks(input)), want) {
                (Ok(()), None) => {}
                (Err(err), Some(position)) => {
                    if err.error_code() != SqeErrorCode::SyntaxError {
                        failures.push(format!("{label}: code {:?}", err.error_code()));
                    }
                    if !err.to_string().contains(position) {
                        failures.push(format!("{label}: {err} lacks {position:?}"));
                    }
                }
                (got, want) => failures.push(format!("{label}: got {got:?}, want {want:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn byte_offset_handles_multibyte_and_newlines() {
        let sql = "-- caf\u{e9}\nSELECT 1";
        let tokens = toks(sql);
        let first = tokens.iter().find(|t| is_significant(&t.token)).unwrap();
        assert_eq!(&sql[byte_offset(sql, first.span.start)..], "SELECT 1");
    }

    #[test]
    fn leading_words_stop_at_quoted_identifier() {
        let dialect = GenericDialect {};
        let parser = Parser::new(&dialect)
            .try_with_sql("show tags on \"My Table\"")
            .unwrap();
        assert_eq!(leading_words(&parser, 6), vec!["SHOW", "TAGS", "ON"]);
    }
}
