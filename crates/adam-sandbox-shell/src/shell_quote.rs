//! Direct port of `shared/shell-quote.ts` (also re-exported by eve's
//! `execution/sandbox/shell-quote.ts`): wraps a value in POSIX single quotes, escaping embedded
//! single quotes, so it can be embedded verbatim in a generated shell command line.

/// Wraps `value` in POSIX single quotes, escaping embedded single quotes.
pub fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotes_plain_values() {
        assert_eq!(shell_quote("hello"), "'hello'");
    }

    #[test]
    fn escapes_embedded_single_quotes() {
        assert_eq!(shell_quote("it's"), "'it'\\''s'");
    }

    #[test]
    fn quotes_empty_string() {
        assert_eq!(shell_quote(""), "''");
    }
}
