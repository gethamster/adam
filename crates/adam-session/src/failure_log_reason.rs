//! A provider-log-safe reason for a failed run.
//!
//! A session created with retention 0 keeps no step events, so the terminal failure's log line
//! is the only place the cause can survive. The private `session.failed` event keeps the raw
//! error. The log line keeps only the error's shape: names, codes and plain words. Quoted text,
//! JSON, paths, URLs, addresses, identifiers and credentials are replaced, so no secret, prompt or
//! tool content reaches provider logs.

use adam_protocol::JsonValue;

/// How many causes below the top error the reason follows.
const MAX_CAUSES: usize = 3;
/// The longest reason a log line carries, in characters.
const MAX_REASON_CHARS: usize = 320;
/// The longest plain word that is kept. Longer letter runs can be credentials.
const MAX_WORD_CHARS: usize = 24;
/// The longest upper-case code with an underscore (`WORKFLOW_EXECUTION_FAILED`) that is kept.
const MAX_CODE_CHARS: usize = 40;
const REDACTED: &str = "<redacted>";

/// The reason for `error`, for one log line. `summary` is the cataloged message, when the error
/// is a known one.
pub(crate) fn failure_log_reason(error: &JsonValue, summary: Option<&str>) -> String {
    let mut parts = vec![describe(error, summary)];
    let mut cause = error.get("cause");
    while let Some(current) = cause.filter(|value| !value.is_null()) {
        if parts.len() > MAX_CAUSES {
            break;
        }
        parts.push(format!("cause: {}", describe(current, None)));
        cause = current.get("cause");
    }
    truncate(&parts.join("; "))
}

fn describe(error: &JsonValue, summary: Option<&str>) -> String {
    let field = |key: &str| error.get(key).and_then(JsonValue::as_str);
    let name = field("name").map(redact).unwrap_or_default();
    let code = field("code").map(redact).filter(|code| !code.is_empty());
    let message = summary
        .or_else(|| field("message"))
        .map(redact)
        .unwrap_or_else(|| match error {
            // A thrown value that is not an error object: keep its kind, never its content.
            JsonValue::String(text) => redact(text),
            JsonValue::Object(_) => String::new(),
            other => kind(other).to_string(),
        });
    let head = match (name.is_empty(), code) {
        (true, None) => String::new(),
        (true, Some(code)) => format!("({code})"),
        (false, None) => name,
        (false, Some(code)) => format!("{name} ({code})"),
    };
    match (head.is_empty(), message.is_empty()) {
        (true, _) => message,
        (false, true) => head,
        (false, false) => format!("{head}: {message}"),
    }
}

fn kind(value: &JsonValue) -> &'static str {
    match value {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Number(_) => "number",
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}

/// Keeps plain words, short numbers and upper-case codes; replaces everything else.
pub(crate) fn redact(text: &str) -> String {
    let mut words: Vec<String> = Vec::new();
    for token in strip_enclosed(text).split_whitespace() {
        let word = redact_token(token);
        let repeated = word == REDACTED && words.last().is_some_and(|last| last == REDACTED);
        if !repeated {
            words.push(word);
        }
    }
    words.join(" ")
}

/// Replaces quoted spans and bracketed JSON with a marker, so their content never reaches
/// token classification.
fn strip_enclosed(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        let close = match ch {
            '"' => Some('"'),
            '`' => Some('`'),
            '\u{201c}' => Some('\u{201d}'),
            '{' => Some('}'),
            '[' => Some(']'),
            // An apostrophe inside a word ("don't") is not a quote.
            '\'' if !out.chars().last().is_some_and(char::is_alphanumeric) => Some('\''),
            _ => None,
        };
        let Some(close) = close else {
            out.push(ch);
            continue;
        };
        let mut depth = 1usize;
        for next in chars.by_ref() {
            if (ch == '{' || ch == '[') && next == ch {
                depth += 1;
            } else if next == close {
                depth -= 1;
                if depth == 0 {
                    break;
                }
            }
        }
        out.push(' ');
        out.push_str(REDACTED);
        out.push(' ');
    }
    out
}

fn redact_token(token: &str) -> String {
    let trimmed = token.trim_end_matches([',', ';', ':', '.', ')', '!', '?']);
    let suffix = &token[trimmed.len()..];
    let core = trimmed.trim_start_matches('(');
    if core == REDACTED {
        return REDACTED.to_string();
    }
    let chars = core.chars().count();
    let plain_word = chars <= MAX_WORD_CHARS
        && core
            .chars()
            .all(|ch| ch.is_alphabetic() || ch == '-' || ch == '\'')
        && core.chars().any(char::is_alphabetic);
    let short_number = (1..=5).contains(&chars) && core.chars().all(|ch| ch.is_ascii_digit());
    let code = (2..=MAX_CODE_CHARS).contains(&chars)
        && core.starts_with(|ch: char| ch.is_ascii_uppercase())
        && core
            .chars()
            .all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_')
        && core.contains('_');
    if core.is_empty() || plain_word || short_number || code {
        token.to_string()
    } else {
        format!("{REDACTED}{suffix}")
    }
}

fn truncate(reason: &str) -> String {
    if reason.chars().count() <= MAX_REASON_CHARS {
        return reason.to_string();
    }
    let mut cut: String = reason.chars().take(MAX_REASON_CHARS).collect();
    cut.push('…');
    cut
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn keeps_names_codes_and_plain_words() {
        let error = json!({
            "name": "TypeError",
            "message": "fetch failed",
            "cause": { "name": "Error", "code": "ECONNREFUSED", "message": "connect refused on port 443" },
        });
        assert_eq!(
            failure_log_reason(&error, None),
            "TypeError: fetch failed; cause: Error (ECONNREFUSED): connect refused on port 443"
        );
    }

    #[test]
    fn replaces_quoted_text_json_paths_urls_and_credentials() {
        let reason = redact(
            "tool \"orient\" returned {\"secret\": \"x\"} for 'can you create a github repo?' \
             at /sandbox/app.ts via https://api.example.com/v1?key=abc with Bearer \
             sk-proj-1234567890abcdef from 10.1.2.3 user max@example.com",
        );
        assert_eq!(
            reason,
            "tool <redacted> returned <redacted> for <redacted> at <redacted> via <redacted> \
             with Bearer <redacted> from <redacted> user <redacted>"
        );
    }

    #[test]
    fn keeps_word_apostrophes_and_trailing_punctuation() {
        assert_eq!(
            redact("can't resume, stream closed."),
            "can't resume, stream closed."
        );
    }

    #[test]
    fn a_long_letter_run_is_treated_as_a_credential() {
        assert_eq!(
            redact("key abcdefghijklmnopqrstuvwxyzABCDEF"),
            "key <redacted>"
        );
    }

    #[test]
    fn an_upper_case_run_that_looks_like_a_key_is_redacted() {
        assert_eq!(
            redact(
                "key ZXQ9TRV2LMN8PQS4WXY7 seed JBSWY3DPEHPK3PXP token ABCDEFGHIJKLMNOPQRSTUVWXYZABCDEF"
            ),
            "key <redacted> seed <redacted> token <redacted>"
        );
        assert_eq!(
            redact("WORKFLOW_EXECUTION_FAILED after ECONNREFUSED and SQLITE_IOERR_SHORT_READ"),
            "WORKFLOW_EXECUTION_FAILED after ECONNREFUSED and SQLITE_IOERR_SHORT_READ"
        );
    }

    #[test]
    fn a_thrown_non_error_value_keeps_only_its_kind() {
        assert_eq!(failure_log_reason(&json!(42), None), "number");
        assert_eq!(failure_log_reason(&json!({ "prompt": "hello" }), None), "");
    }

    #[test]
    fn bounds_the_cause_chain_and_the_length() {
        let mut error = json!({ "name": "Error", "message": "leaf" });
        for _ in 0..10 {
            error = json!({ "name": "Error", "message": "wrapped", "cause": error });
        }
        assert_eq!(
            failure_log_reason(&error, None).matches("cause:").count(),
            MAX_CAUSES
        );
        let long = json!({ "message": "word ".repeat(200) });
        assert!(failure_log_reason(&long, None).chars().count() <= MAX_REASON_CHARS + 1);
    }
}
