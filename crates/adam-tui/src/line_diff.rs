//! Port of eve's `cli/dev/tui/line-diff.ts`.
//!
//! Pure line diffing for the write block's rail. The TUI computes diffs client-side from
//! content it has already seen (write inputs, full-file read results) — putting prior content
//! into the tool's output would feed it straight back into model context, paying tokens for
//! something only the terminal needs.
//!
//! `ToolDetailLine`/`ToolDetailLineKind` are consumed by [`crate::tool_presentation`], which
//! documents the exact shape it expects this module to export; the two modules are kept in sync
//! by that contract rather than by a shared crate-internal type.

/// One rail row under a tool header. `kind` is `None` for plain/context text — eve's optional
/// `kind?: "added" | "removed" | "gap"` field on `ToolDetailLine`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolDetailLine {
    /// The row's text. Empty for a `Gap` row (eve renders the gap marker itself, not this text).
    pub text: String,
    /// Which rail marker, if any, decorates this row.
    pub kind: Option<ToolDetailLineKind>,
}

/// The rail marker for one [`ToolDetailLine`] (eve's inline `"added" | "removed" | "gap"`
/// union, promoted to a named enum since Rust has no anonymous string-literal union).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolDetailLineKind {
    /// A line present only in the new content.
    Added,
    /// A line present only in the previous content.
    Removed,
    /// A collapsed stretch of unchanged lines between hunks.
    Gap,
}

/// Unchanged lines kept around each hunk so a change reads in place (eve's
/// `HUNK_CONTEXT_LINES`).
const HUNK_CONTEXT_LINES: usize = 2;

/// The LCS table is quadratic; past this many cells the diff is abandoned and the caller falls
/// back to plain content (eve's `MAX_DIFF_CELLS`).
const MAX_DIFF_CELLS: usize = 250_000;

/// Builds the write rail for `content` against what it replaced.
///
/// - `previous` known → a windowed line diff (changes with two context lines, unchanged
///   stretches collapsed behind `Gap` rows); identical content yields no rows.
/// - `previous` unknown but the file provably did not exist (`existed == Some(false)`) → every
///   line is an addition.
/// - otherwise → plain content rows, because inventing `+` markers for an overwrite would
///   misread as "everything changed".
#[must_use]
pub fn diff_write_detail(
    previous: Option<&str>,
    content: &str,
    existed: Option<bool>,
) -> Vec<ToolDetailLine> {
    let next_lines = split_content_lines(content);
    let Some(previous) = previous else {
        if existed == Some(false) {
            return next_lines
                .into_iter()
                .map(|text| ToolDetailLine {
                    text,
                    kind: Some(ToolDetailLineKind::Added),
                })
                .collect();
        }
        return next_lines
            .into_iter()
            .map(|text| ToolDetailLine { text, kind: None })
            .collect();
    };

    let previous_lines = split_content_lines(previous);
    if (previous_lines.len() + 1).saturating_mul(next_lines.len() + 1) > MAX_DIFF_CELLS {
        return next_lines
            .into_iter()
            .map(|text| ToolDetailLine { text, kind: None })
            .collect();
    }

    window_hunks(lcs_diff(&previous_lines, &next_lines))
}

/// Trailing newlines and blank lines are not rail rows: the region shows what the file says, and
/// empty tail rows only push the corner away from it.
///
/// Mirrors eve's `content.split(/\r?\n/u)`: splits at `"\n"`, treating an immediately preceding
/// `"\r"` as part of that same delimiter (a lone `"\r"` elsewhere in a line is left alone).
fn split_content_lines(content: &str) -> Vec<String> {
    let mut lines: Vec<String> = content
        .split('\n')
        .map(|line| line.strip_suffix('\r').unwrap_or(line).to_string())
        .collect();
    while lines.last().is_some_and(|line| line.trim().is_empty()) {
        lines.pop();
    }
    lines
}

/// Classic LCS backtrack producing removed-before-added hunks.
fn lcs_diff(a: &[String], b: &[String]) -> Vec<ToolDetailLine> {
    let width = b.len() + 1;
    let mut table = vec![0u32; (a.len() + 1) * width];
    for i in (0..a.len()).rev() {
        for j in (0..b.len()).rev() {
            table[i * width + j] = if a[i] == b[j] {
                table[(i + 1) * width + j + 1] + 1
            } else {
                table[(i + 1) * width + j].max(table[i * width + j + 1])
            };
        }
    }

    let mut lines = Vec::new();
    let mut i = 0usize;
    let mut j = 0usize;
    while i < a.len() && j < b.len() {
        if a[i] == b[j] {
            lines.push(ToolDetailLine {
                text: a[i].clone(),
                kind: None,
            });
            i += 1;
            j += 1;
        } else if table[(i + 1) * width + j] >= table[i * width + j + 1] {
            lines.push(ToolDetailLine {
                text: a[i].clone(),
                kind: Some(ToolDetailLineKind::Removed),
            });
            i += 1;
        } else {
            lines.push(ToolDetailLine {
                text: b[j].clone(),
                kind: Some(ToolDetailLineKind::Added),
            });
            j += 1;
        }
    }
    for line in &a[i..] {
        lines.push(ToolDetailLine {
            text: line.clone(),
            kind: Some(ToolDetailLineKind::Removed),
        });
    }
    for line in &b[j..] {
        lines.push(ToolDetailLine {
            text: line.clone(),
            kind: Some(ToolDetailLineKind::Added),
        });
    }
    lines
}

/// Keeps each change with [`HUNK_CONTEXT_LINES`] unchanged lines around it and collapses longer
/// unchanged stretches into one `Gap` row. A diff with no changes windows down to nothing.
fn window_hunks(lines: Vec<ToolDetailLine>) -> Vec<ToolDetailLine> {
    let changed: Vec<bool> = lines
        .iter()
        .map(|line| {
            matches!(
                line.kind,
                Some(ToolDetailLineKind::Added | ToolDetailLineKind::Removed)
            )
        })
        .collect();
    if !changed.contains(&true) {
        return Vec::new();
    }

    let keep: Vec<bool> = (0..lines.len())
        .map(|index| {
            let from = index.saturating_sub(HUNK_CONTEXT_LINES);
            let to = (index + HUNK_CONTEXT_LINES).min(lines.len() - 1);
            (from..=to).any(|probe| changed[probe])
        })
        .collect();

    let mut windowed = Vec::new();
    for (index, line) in lines.into_iter().enumerate() {
        if keep[index] {
            windowed.push(line);
        } else if windowed.last().map(|last: &ToolDetailLine| last.kind)
            != Some(Some(ToolDetailLineKind::Gap))
        {
            windowed.push(ToolDetailLine {
                text: String::new(),
                kind: Some(ToolDetailLineKind::Gap),
            });
        }
    }
    windowed
}

#[cfg(test)]
mod tests {
    use super::*;

    fn added(text: &str) -> ToolDetailLine {
        ToolDetailLine {
            text: text.to_string(),
            kind: Some(ToolDetailLineKind::Added),
        }
    }
    fn removed(text: &str) -> ToolDetailLine {
        ToolDetailLine {
            text: text.to_string(),
            kind: Some(ToolDetailLineKind::Removed),
        }
    }
    fn plain(text: &str) -> ToolDetailLine {
        ToolDetailLine {
            text: text.to_string(),
            kind: None,
        }
    }
    fn gap() -> ToolDetailLine {
        ToolDetailLine {
            text: String::new(),
            kind: Some(ToolDetailLineKind::Gap),
        }
    }

    #[test]
    fn marks_every_line_added_for_a_file_that_did_not_exist() {
        assert_eq!(
            diff_write_detail(None, "knicks\n", Some(false)),
            vec![added("knicks")]
        );
    }

    #[test]
    fn renders_plain_content_when_prior_state_is_unknown() {
        assert_eq!(
            diff_write_detail(None, "a\nb", None),
            vec![plain("a"), plain("b")]
        );
    }

    #[test]
    fn diffs_an_overwrite_into_context_removed_and_added_rows() {
        let previous = ["{", "  \"dev\": \"eve dev\",", "  \"zod\": \"^5.6.0\"", "}"].join("\n");
        let next = [
            "{",
            "  \"dev\": \"eve dev\",",
            "  \"zod\": \"catalog:\"",
            "}",
        ]
        .join("\n");

        assert_eq!(
            diff_write_detail(Some(&previous), &next, None),
            vec![
                plain("{"),
                plain("  \"dev\": \"eve dev\","),
                removed("  \"zod\": \"^5.6.0\""),
                added("  \"zod\": \"catalog:\""),
                plain("}"),
            ]
        );
    }

    #[test]
    fn collapses_unchanged_stretches_beyond_the_hunk_context_into_a_gap() {
        let unchanged: Vec<String> = (1..=10).map(|n| format!("line {n}")).collect();
        let previous = {
            let mut lines = unchanged.clone();
            lines.push("old tail".to_string());
            lines.join("\n")
        };
        let next = {
            let mut lines = unchanged;
            lines.push("new tail".to_string());
            lines.join("\n")
        };

        let detail = diff_write_detail(Some(&previous), &next, None);
        assert_eq!(detail[0], gap());
        assert_eq!(
            &detail[1..],
            &[
                plain("line 9"),
                plain("line 10"),
                removed("old tail"),
                added("new tail"),
            ]
        );
    }

    #[test]
    fn windows_identical_content_down_to_nothing() {
        assert_eq!(diff_write_detail(Some("same\n"), "same\n", None), vec![]);
    }

    #[test]
    fn does_not_turn_a_trailing_newline_into_a_phantom_change() {
        assert_eq!(diff_write_detail(Some("a\nb"), "a\nb\n", None), vec![]);
    }

    #[test]
    fn drops_trailing_blank_lines_from_the_rail_entirely() {
        assert_eq!(
            diff_write_detail(None, "one\ntwo\n\n\n", Some(false)),
            vec![added("one"), added("two")]
        );
    }

    #[test]
    fn falls_back_to_plain_content_when_the_diff_would_be_too_large() {
        let previous: Vec<String> = (0..600).map(|n| format!("p{n}")).collect();
        let next: Vec<String> = (0..600).map(|n| format!("n{n}")).collect();

        let detail = diff_write_detail(Some(&previous.join("\n")), &next.join("\n"), None);
        assert_eq!(detail.len(), 600);
        assert!(detail.iter().all(|line| line.kind.is_none()));
    }

    #[test]
    fn treats_crlf_line_endings_as_a_single_break() {
        assert_eq!(
            diff_write_detail(None, "a\r\nb\r\n", None),
            vec![plain("a"), plain("b")]
        );
    }
}
