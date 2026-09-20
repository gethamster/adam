//! Shared output truncation utilities for framework tool executors
//! (`execution/sandbox/truncate-output.ts`).

/// Maximum number of lines kept after truncation.
pub const MAX_OUTPUT_LINES: usize = 2000;
/// Maximum byte size of the truncated output.
pub const MAX_OUTPUT_BYTES: usize = 50 * 1024;
/// Maximum length of a single line (in UTF-16 code units, matching JavaScript) before it is
/// truncated.
pub const MAX_LINE_LENGTH: usize = 2000;
/// Suffix appended to lines exceeding [`MAX_LINE_LENGTH`].
pub const LINE_TRUNCATION_SUFFIX: &str = " [truncated]";

/// Result of a [`truncate_tail`] or [`truncate_head`] call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TruncationResult {
    pub output: String,
    pub truncated: bool,
    pub total_lines: usize,
    pub output_lines: usize,
}

/// Keeps the first lines that fit within the line and byte budgets.
pub fn truncate_head(text: &str) -> TruncationResult {
    truncate_by_direction(text, true)
}

/// Keeps the last lines that fit within the line and byte budgets.
pub fn truncate_tail(text: &str) -> TruncationResult {
    truncate_by_direction(text, false)
}

fn truncate_by_direction(text: &str, from_start: bool) -> TruncationResult {
    let raw_lines: Vec<&str> = text.split('\n').collect();
    let total_lines = count_logical_lines(&raw_lines);
    let mut kept: Vec<String> = Vec::new();
    let mut bytes = 0usize;
    let iter: Box<dyn Iterator<Item = &&str>> = if from_start {
        Box::new(raw_lines.iter())
    } else {
        Box::new(raw_lines.iter().rev())
    };
    for line in iter {
        if kept.len() >= MAX_OUTPUT_LINES {
            break;
        }
        let line = cap_line_length(line);
        let line_bytes = line.len() + 1;
        if bytes + line_bytes > MAX_OUTPUT_BYTES && !kept.is_empty() {
            break;
        }
        bytes += line_bytes;
        kept.push(line);
    }
    if !from_start {
        kept.reverse();
    }
    let output_lines = kept.len();
    TruncationResult {
        output: kept.join("\n"),
        truncated: output_lines < total_lines,
        total_lines,
        output_lines,
    }
}

/// Caps a single line at [`MAX_LINE_LENGTH`] characters, appending [`LINE_TRUNCATION_SUFFIX`].
pub fn cap_line_length(line: &str) -> String {
    let units = utf16_len(line);
    if units <= MAX_LINE_LENGTH {
        return line.to_string();
    }
    let mut taken = 0usize;
    let mut end = 0usize;
    for (index, ch) in line.char_indices() {
        let width = ch.len_utf16();
        if taken + width > MAX_LINE_LENGTH {
            break;
        }
        taken += width;
        end = index + ch.len_utf8();
    }
    format!("{}{LINE_TRUNCATION_SUFFIX}", &line[..end])
}

fn utf16_len(text: &str) -> usize {
    text.chars().map(char::len_utf16).sum()
}

/// Counts logical lines: a trailing empty element from splitting on `\n` is not a line.
pub fn count_logical_lines(lines: &[&str]) -> usize {
    match lines.last() {
        Some(&"") => lines.len() - 1,
        _ => lines.len(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncates_tail_by_lines() {
        let text: String = (0..2500).map(|i| format!("line {i}\n")).collect();
        let result = truncate_tail(&text);
        assert!(result.truncated);
        assert_eq!(result.total_lines, 2500);
        assert_eq!(result.output_lines, MAX_OUTPUT_LINES);
        // The trailing empty element after the final newline counts as a kept line, as in eve.
        assert!(result.output.starts_with("line 501\n"));
        assert!(result.output.ends_with("line 2499\n"));
    }

    #[test]
    fn truncates_head_by_bytes() {
        let text: String = (0..100)
            .map(|_| format!("{}\n", "x".repeat(1000)))
            .collect();
        let result = truncate_head(&text);
        assert!(result.truncated);
        assert!(result.output.len() <= MAX_OUTPUT_BYTES);
        assert_eq!(result.output_lines, 51);
    }

    #[test]
    fn caps_lines() {
        let line = "a".repeat(2001);
        let capped = cap_line_length(&line);
        assert!(capped.ends_with(LINE_TRUNCATION_SUFFIX));
        assert_eq!(capped.len(), 2000 + LINE_TRUNCATION_SUFFIX.len());
        assert_eq!(cap_line_length("short"), "short");
    }

    #[test]
    fn keeps_short_input() {
        let result = truncate_head("a\nb\n");
        assert!(!result.truncated);
        assert_eq!(result.total_lines, 2);
        assert_eq!(result.output, "a\nb\n");
    }
}
