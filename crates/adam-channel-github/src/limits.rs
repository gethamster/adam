//! Ports eve's `public/channels/github/limits.ts`.

/// Maximum body length accepted by GitHub issue and pull-request comments.
pub const GITHUB_COMMENT_BODY_MAX_LENGTH: usize = 65_536;

/// Splits a long comment body into GitHub-sized comment bodies.
pub fn split_github_comment_body(body: &str, max_length: usize) -> Vec<String> {
    if body.chars().count() <= max_length {
        return vec![body.to_string()];
    }

    let mut chunks = Vec::new();
    let mut remaining = body;
    while remaining.chars().count() > max_length {
        let split_at = find_comment_split_index(remaining, max_length);
        let (head, tail) = split_at_char(remaining, split_at);
        chunks.push(head.trim_end().to_string());
        remaining = tail.trim_start();
    }
    if !remaining.is_empty() {
        chunks.push(remaining.to_string());
    }
    chunks
}

/// Splits `value` into `(before, from)` at char index `at`.
fn split_at_char(value: &str, at: usize) -> (&str, &str) {
    match value.char_indices().nth(at) {
        Some((byte_index, _)) => value.split_at(byte_index),
        None => (value, ""),
    }
}

fn find_comment_split_index(value: &str, max_length: usize) -> usize {
    let chars: Vec<char> = value.chars().collect();
    let bound = max_length.min(chars.len());
    if let Some(newline) = rfind_char(&chars, '\n', bound)
        && newline as f64 > max_length as f64 * 0.5
    {
        return newline;
    }
    if let Some(space) = rfind_char(&chars, ' ', bound)
        && space as f64 > max_length as f64 * 0.5
    {
        return space;
    }
    max_length
}

/// Last index of `needle` within `chars[..=limit]` (inclusive), mirroring
/// `String.lastIndexOf(needle, limit)`.
fn rfind_char(chars: &[char], needle: char, limit: usize) -> Option<usize> {
    let bound = limit.min(chars.len().saturating_sub(1));
    (0..=bound).rev().find(|&index| chars[index] == needle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn splits_comment_bodies_at_readable_boundaries() {
        assert_eq!(
            split_github_comment_body("one two three four", 8),
            vec!["one two", "three", "four"]
        );
    }

    #[test]
    fn returns_the_body_unchanged_when_under_the_limit() {
        assert_eq!(
            split_github_comment_body("short", GITHUB_COMMENT_BODY_MAX_LENGTH),
            vec!["short"]
        );
    }
}
