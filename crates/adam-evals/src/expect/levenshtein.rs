//! Normalized edit similarity (`evals/expect/levenshtein.ts`).

/// Normalized edit similarity (1 = identical, 0 = entirely different).
///
/// Counts UTF-16 code units, matching eve (JavaScript's `string.length`), so an astral
/// character such as an emoji is two units and two emoji sharing a high surrogate score 0.5.
pub fn levenshtein_similarity(left: &str, right: &str) -> f64 {
    if left == right {
        return 1.0;
    }
    let mut left: Vec<u16> = left.encode_utf16().collect();
    let mut right: Vec<u16> = right.encode_utf16().collect();
    if left.len() < right.len() {
        std::mem::swap(&mut left, &mut right);
    }
    if left.is_empty() {
        return 1.0;
    }

    let mut row: Vec<usize> = (0..=right.len()).collect();
    for i in 1..=left.len() {
        let mut diagonal = row[0];
        row[0] = i;
        for j in 1..=right.len() {
            let above = row[j];
            let substitution = diagonal + usize::from(left[i - 1] != right[j - 1]);
            row[j] = (above + 1).min(row[j - 1] + 1).min(substitution);
            diagonal = above;
        }
    }
    1.0 - (row[right.len()] as f64) / (left.len() as f64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identical_strings_score_one() {
        assert_eq!(levenshtein_similarity("abc", "abc"), 1.0);
        assert_eq!(levenshtein_similarity("", ""), 1.0);
    }

    #[test]
    fn disjoint_strings_score_zero() {
        assert_eq!(levenshtein_similarity("abc", "xyz"), 0.0);
    }

    #[test]
    fn one_edit_in_four_scores_three_quarters() {
        assert_eq!(levenshtein_similarity("abcd", "abcx"), 0.75);
    }

    #[test]
    fn normalizes_by_the_longer_string() {
        assert_eq!(levenshtein_similarity("ab", "abcd"), 0.5);
        assert_eq!(levenshtein_similarity("abcd", "ab"), 0.5);
    }

    #[test]
    fn an_empty_side_scores_zero_against_a_non_empty_one() {
        assert_eq!(levenshtein_similarity("abc", ""), 0.0);
    }
}
