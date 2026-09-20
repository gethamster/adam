//! Shared output truncation utilities (`execution/sandbox/truncate-output.ts`).
//!
//! Eve's copy of this module is used by every framework tool that can return unbounded text
//! (bash, grep, glob, read_file, web_fetch), one layer above the sandbox backend itself
//! (`public/tools/*`, out of this crate's slice). It is ported here — under the sandbox-shell
//! crate rather than duplicated per tool crate — because it is exactly the behavior decision 10
//! calls out by name ("match eve's just-bash behavior for ... its output truncation") and this
//! crate is the natural, reviewable home for it alongside the interpreter that produces the
//! output being truncated; `adam-tools`' bash tool (a different crate, out of this slice) is
//! expected to call these same helpers rather than reimplement the budget.

/// Maximum number of lines kept after truncation.
pub const MAX_OUTPUT_LINES: usize = 2000;

/// Maximum byte size of the truncated output.
pub const MAX_OUTPUT_BYTES: usize = 50 * 1024;

/// Maximum length of a single line before it is truncated.
pub const MAX_LINE_LENGTH: usize = 2000;

/// Suffix appended to lines exceeding [`MAX_LINE_LENGTH`].
pub const LINE_TRUNCATION_SUFFIX: &str = " [truncated]";

/// Result of a [`truncate_tail`] or [`truncate_head`] call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TruncationResult {
    /// The truncated output text.
    pub output: String,
    /// True when the output was shortened.
    pub truncated: bool,
    /// Total number of lines in the original input.
    pub total_lines: usize,
    /// Number of lines included in the truncated output.
    pub output_lines: usize,
}

enum Direction {
    Head,
    Tail,
}

/// Keeps the **first** lines of `text` that fit within the line and byte budgets. This is the
/// default shape of tool-result truncation — most tool output (file contents, grep results, web
/// fetches) is more informative at the beginning.
///
/// Each included line is individually capped at [`MAX_LINE_LENGTH`] characters. Iteration
/// starts from the beginning and stops when either the line count reaches [`MAX_OUTPUT_LINES`]
/// or cumulative byte size would exceed [`MAX_OUTPUT_BYTES`].
pub fn truncate_head(text: &str) -> TruncationResult {
    truncate_by_direction(text, Direction::Head)
}

/// Keeps the **last** lines of `text` that fit within the line and byte budgets. Useful for bash
/// output where errors and results appear at the end.
///
/// Each included line is individually capped at [`MAX_LINE_LENGTH`] characters. Iteration
/// starts from the end and stops when either the line count reaches [`MAX_OUTPUT_LINES`] or
/// cumulative byte size would exceed [`MAX_OUTPUT_BYTES`].
pub fn truncate_tail(text: &str) -> TruncationResult {
    truncate_by_direction(text, Direction::Tail)
}

/// Shared truncation loop used by [`truncate_head`] and [`truncate_tail`]. The only difference
/// between the two is the iteration direction; all other budgeting logic is identical.
fn truncate_by_direction(text: &str, direction: Direction) -> TruncationResult {
    let raw_lines: Vec<&str> = text.split('\n').collect();
    let total_lines = count_logical_lines(&raw_lines);
    let from_start = matches!(direction, Direction::Head);

    let mut kept: Vec<String> = Vec::new();
    let mut bytes = 0usize;

    let indices: Box<dyn Iterator<Item = usize>> = if from_start {
        Box::new(0..raw_lines.len())
    } else {
        Box::new((0..raw_lines.len()).rev())
    };

    for i in indices {
        if kept.len() >= MAX_OUTPUT_LINES {
            break;
        }
        let line = cap_line_length(raw_lines[i]);
        let line_bytes = line.len() + 1;

        if bytes + line_bytes > MAX_OUTPUT_BYTES && !kept.is_empty() {
            break;
        }

        kept.push(line);
        bytes += line_bytes;
    }

    if !from_start {
        kept.reverse();
    }

    let output_lines = kept.len();
    TruncationResult {
        output: kept.join("\n"),
        output_lines,
        total_lines,
        truncated: output_lines < total_lines,
    }
}

/// Caps a single line at [`MAX_LINE_LENGTH`] characters, appending [`LINE_TRUNCATION_SUFFIX`]
/// when truncated.
///
/// Exported for tools that build their own output line-by-line (e.g. `read_file` prepends line
/// numbers, `grep` counts matches) so they share the same per-line cap as [`truncate_head`] /
/// [`truncate_tail`] without re-implementing the slice+suffix pattern.
pub fn cap_line_length(line: &str) -> String {
    if line.chars().count() <= MAX_LINE_LENGTH {
        return line.to_string();
    }
    let capped: String = line.chars().take(MAX_LINE_LENGTH).collect();
    format!("{capped}{LINE_TRUNCATION_SUFFIX}")
}

/// Counts logical lines, treating a trailing empty element from `split('\n')` as not a separate
/// line (consistent with the read-file tool).
fn count_logical_lines(lines: &[&str]) -> usize {
    if let Some(last) = lines.last()
        && last.is_empty()
        && lines.len() > 1
    {
        return lines.len() - 1;
    }
    if lines.len() == 1 && lines[0].is_empty() {
        return 0;
    }
    lines.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    mod truncate_tail_tests {
        use super::*;

        #[test]
        fn returns_small_text_unchanged() {
            let result = truncate_tail("line 1\nline 2\nline 3");
            assert!(!result.truncated);
            assert_eq!(result.output, "line 1\nline 2\nline 3");
            assert_eq!(result.total_lines, 3);
            assert_eq!(result.output_lines, 3);
        }

        #[test]
        fn keeps_the_last_lines_when_truncating_by_line_count() {
            let lines: Vec<String> = (1..=MAX_OUTPUT_LINES + 500)
                .map(|i| format!("line {i}"))
                .collect();
            let result = truncate_tail(&lines.join("\n"));
            assert!(result.truncated);
            assert_eq!(result.output_lines, MAX_OUTPUT_LINES);
            assert!(
                result
                    .output
                    .contains(&format!("line {}", MAX_OUTPUT_LINES + 500))
            );
            assert!(!result.output.contains("line 1\n"));
        }

        #[test]
        fn keeps_the_last_lines_when_truncating_by_bytes() {
            let lines: Vec<String> = (0..200)
                .map(|i| format!("{i}: {}", "x".repeat(490)))
                .collect();
            let result = truncate_tail(&lines.join("\n"));
            assert!(result.truncated);
            assert!(result.output.contains("199:"));
            assert!(result.output.len() <= MAX_OUTPUT_BYTES);
        }

        #[test]
        fn caps_individual_lines_at_the_max_line_length() {
            let long_line = "x".repeat(MAX_LINE_LENGTH + 500);
            let result = truncate_tail(&format!("short\n{long_line}"));
            assert!(!result.truncated);
            let lines: Vec<&str> = result.output.split('\n').collect();
            assert!(lines[1].len() <= MAX_LINE_LENGTH + 20);
            assert!(lines[1].contains("[truncated]"));
        }

        #[test]
        fn returns_empty_text_unchanged() {
            let result = truncate_tail("");
            assert!(!result.truncated);
            assert_eq!(result.output, "");
            assert_eq!(result.total_lines, 0);
        }
    }

    mod truncate_head_tests {
        use super::*;

        #[test]
        fn returns_small_text_unchanged() {
            let result = truncate_head("line 1\nline 2\nline 3");
            assert!(!result.truncated);
            assert_eq!(result.output, "line 1\nline 2\nline 3");
            assert_eq!(result.total_lines, 3);
            assert_eq!(result.output_lines, 3);
        }

        #[test]
        fn keeps_the_first_lines_when_truncating_by_line_count() {
            let lines: Vec<String> = (1..=MAX_OUTPUT_LINES + 500)
                .map(|i| format!("line {i}"))
                .collect();
            let result = truncate_head(&lines.join("\n"));
            assert!(result.truncated);
            assert_eq!(result.output_lines, MAX_OUTPUT_LINES);
            assert!(result.output.contains("line 1\n"));
            assert!(
                !result
                    .output
                    .contains(&format!("line {}", MAX_OUTPUT_LINES + 500))
            );
        }

        #[test]
        fn keeps_the_first_lines_when_truncating_by_bytes() {
            let lines: Vec<String> = (0..200)
                .map(|i| format!("{i}: {}", "x".repeat(490)))
                .collect();
            let result = truncate_head(&lines.join("\n"));
            assert!(result.truncated);
            assert!(result.output.contains("0:"));
            assert!(result.output.len() <= MAX_OUTPUT_BYTES);
        }

        #[test]
        fn caps_individual_lines_at_the_max_line_length() {
            let long_line = "x".repeat(MAX_LINE_LENGTH + 500);
            let result = truncate_head(&format!("{long_line}\nshort"));
            assert!(!result.truncated);
            let lines: Vec<&str> = result.output.split('\n').collect();
            assert!(lines[0].len() <= MAX_LINE_LENGTH + 20);
            assert!(lines[0].contains("[truncated]"));
        }
    }
}
