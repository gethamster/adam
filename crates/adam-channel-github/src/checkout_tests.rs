use super::*;

#[test]
fn shell_quote_escapes_embedded_single_quotes() {
    assert_eq!(shell_quote("it's"), "'it'\\''s'");
}

#[test]
fn is_full_git_sha_requires_forty_hex_characters() {
    assert!(is_full_git_sha(&"a".repeat(40)));
    assert!(!is_full_git_sha("abc123"));
}
