//! Port of eve's `cli/dev/tui/diagnostic-presentation.ts`.
//!
//! Chooses whether process diagnostics (stderr from a dev server, an MCP connection failure's
//! stack, ...) stay inline in the transcript or collapse to a one-line summary pointing at the
//! full text on the local disk sink. Short output reads fine inline; a multi-line stack trace
//! or logger dump does not, so it collapses to its first line, the first line that plausibly
//! names the error (if any), and a pointer to where the rest went.

/// A collapsed dump keeps at most this many source lines inline (eve's
/// `INLINE_DIAGNOSTIC_MAX_LINES`).
const INLINE_DIAGNOSTIC_MAX_LINES: usize = 4;
/// A collapsed dump keeps at most this many characters inline (eve's
/// `INLINE_DIAGNOSTIC_MAX_CHARACTERS`).
const INLINE_DIAGNOSTIC_MAX_CHARACTERS: usize = 600;
/// A summary or headline line is clipped to this many characters (eve's
/// `DIAGNOSTIC_SUMMARY_MAX_CHARACTERS`).
const DIAGNOSTIC_SUMMARY_MAX_CHARACTERS: usize = 240;

/// A line that names the failure inside a collapsed dump: the pinned `message:` / `name:`
/// fields of a `formatError` object dump, or the `SomeError: …` headline of a raw stack trace
/// (eve's `ERROR_HEADLINE_PATTERN`).
fn is_error_headline(line: &str) -> bool {
    let trimmed_start = line.trim_start();
    if let Some(rest) = trimmed_start
        .strip_prefix("message:")
        .or_else(|| trimmed_start.strip_prefix("name:"))
    {
        // `\s*\S` after the colon: any amount of whitespace, then a non-whitespace character —
        // i.e. the colon isn't followed only by whitespace (or nothing).
        return !rest.trim_start().is_empty();
    }
    starts_with_error_type_name(trimmed_start)
}

/// `^\s*[A-Z][\w$]*Error\b`: an identifier starting with an uppercase letter, made of word
/// characters or `$`, ending in the literal `Error`, followed by a word boundary.
fn starts_with_error_type_name(text: &str) -> bool {
    let mut chars = text.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_uppercase() {
        return false;
    }
    let identifier_end = text
        .char_indices()
        .find(|(_, c)| !(c.is_alphanumeric() || *c == '_' || *c == '$'))
        .map_or(text.len(), |(index, _)| index);
    let identifier = &text[..identifier_end];
    if !identifier.ends_with("Error") {
        return false;
    }
    // A word boundary after "Error": either the identifier ends here, or the next character
    // isn't a word character.
    text[identifier_end..]
        .chars()
        .next()
        .is_none_or(|c| !(c.is_alphanumeric() || c == '_'))
}

/// How process diagnostics should be shown (eve's `DiagnosticPresentation` union). The `Stored`
/// case carries a dedicated [`StoredDiagnostic`] struct rather than inline fields so
/// [`format_stored_diagnostic`] can take that type directly — the same role eve's
/// `Extract<DiagnosticPresentation, { kind: "stored" }>` parameter type plays, statically
/// refusing an `Inline` value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiagnosticPresentation {
    /// Short enough to show verbatim.
    Inline {
        /// The diagnostic text, unmodified.
        text: String,
    },
    /// Collapsed to a local sink; only a summary (and maybe a headline) show inline.
    Stored(StoredDiagnostic),
}

/// The `kind: "stored"` case of eve's `DiagnosticPresentation`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredDiagnostic {
    /// The dump's first non-blank line, clipped.
    pub summary: String,
    /// The first error-naming line of the collapsed body, when one exists, clipped.
    pub headline: Option<String>,
    /// How many source lines were left out of the summary/headline.
    pub omitted_lines: usize,
    /// Where the full text was written.
    pub path: String,
}

/// Chooses whether process diagnostics stay inline or collapse to the local sink.
#[must_use]
pub fn present_diagnostic(text: &str, path: &str) -> DiagnosticPresentation {
    let lines: Vec<&str> = text.split('\n').collect();
    if lines.len() <= INLINE_DIAGNOSTIC_MAX_LINES
        && text.chars().count() <= INLINE_DIAGNOSTIC_MAX_CHARACTERS
    {
        return DiagnosticPresentation::Inline {
            text: text.to_string(),
        };
    }

    let first_index = lines.iter().position(|line| !line.trim().is_empty());
    let first = first_index.map_or("Diagnostic output", |index| lines[index].trim());
    let headline = first_index.and_then(|index| {
        lines[index + 1..]
            .iter()
            .find(|line| is_error_headline(line))
            .map(|line| line.trim())
    });

    let shown = 1 + usize::from(headline.is_some());
    DiagnosticPresentation::Stored(StoredDiagnostic {
        summary: clip(first),
        headline: headline.map(clip),
        omitted_lines: lines.len().saturating_sub(shown),
        path: path.to_string(),
    })
}

/// Renders a [`StoredDiagnostic`] as the multi-line body eve's `formatStoredDiagnostic` produces.
#[must_use]
pub fn format_stored_diagnostic(presentation: &StoredDiagnostic) -> String {
    let count = presentation.omitted_lines;
    let omitted = if count == 0 {
        "diagnostic details".to_string()
    } else {
        format!(
            "{count} diagnostic line{}",
            if count == 1 { "" } else { "s" }
        )
    };
    let mut rows = vec![presentation.summary.clone()];
    if let Some(headline) = &presentation.headline {
        rows.push(headline.clone());
    }
    rows.push(format!("… {omitted} · details: {}", presentation.path));
    rows.join("\n")
}

fn clip(line: &str) -> String {
    let char_count = line.chars().count();
    if char_count <= DIAGNOSTIC_SUMMARY_MAX_CHARACTERS {
        return line.to_string();
    }
    let truncated: String = line
        .chars()
        .take(DIAGNOSTIC_SUMMARY_MAX_CHARACTERS - 1)
        .collect();
    format!("{truncated}…")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_short_stderr_inline() {
        assert_eq!(
            present_diagnostic("one line", ".eve/logs/dev.log"),
            DiagnosticPresentation::Inline {
                text: "one line".to_string()
            }
        );
    }

    #[test]
    fn collapses_long_stacks_to_a_summary_and_path() {
        let presentation = present_diagnostic(
            "Error: request failed\n  at first\n  at second\n  at third\n  at fourth",
            ".eve/logs/dev.log",
        );

        // The first line already names the error; stack frames add no headline.
        assert_eq!(
            presentation,
            DiagnosticPresentation::Stored(StoredDiagnostic {
                summary: "Error: request failed".to_string(),
                headline: None,
                omitted_lines: 4,
                path: ".eve/logs/dev.log".to_string(),
            })
        );
        let DiagnosticPresentation::Stored(stored) = &presentation else {
            unreachable!()
        };
        assert!(format_stored_diagnostic(stored).contains("details: .eve/logs/dev.log"));
    }

    #[test]
    fn surfaces_the_error_headline_of_a_collapsed_logger_dump() {
        let text = [
            "[eve:harness.tool-loop] tool execution failed {",
            "  toolName: 'get_weather',",
            "  toolCallId: 'c1',",
            "  error: {",
            "    errorId: 'ab12',",
            "    message: 'fetch failed',",
            "    name: 'TypeError',",
            "    detail: 'TypeError: fetch failed'",
            "  }",
            "}",
        ]
        .join("\n");

        let presentation = present_diagnostic(&text, ".eve/logs/dev.log");
        assert_eq!(
            presentation,
            DiagnosticPresentation::Stored(StoredDiagnostic {
                summary: "[eve:harness.tool-loop] tool execution failed {".to_string(),
                headline: Some("message: 'fetch failed',".to_string()),
                omitted_lines: 8,
                path: ".eve/logs/dev.log".to_string(),
            })
        );
        let DiagnosticPresentation::Stored(stored) = &presentation else {
            unreachable!()
        };
        assert_eq!(
            format_stored_diagnostic(stored),
            [
                "[eve:harness.tool-loop] tool execution failed {",
                "message: 'fetch failed',",
                "… 8 diagnostic lines · details: .eve/logs/dev.log",
            ]
            .join("\n")
        );
    }

    #[test]
    fn surfaces_a_stack_headline_buried_under_prose() {
        let text = [
            "worker crashed while processing the queue",
            "",
            "RangeError: Maximum call stack size exceeded",
            "  at recurse (worker.ts:10)",
            "  at recurse (worker.ts:10)",
        ]
        .join("\n");

        let presentation = present_diagnostic(&text, ".eve/logs/dev.log");
        match presentation {
            DiagnosticPresentation::Stored(StoredDiagnostic {
                summary, headline, ..
            }) => {
                assert_eq!(summary, "worker crashed while processing the queue");
                assert_eq!(
                    headline.as_deref(),
                    Some("RangeError: Maximum call stack size exceeded")
                );
            }
            DiagnosticPresentation::Inline { .. } => unreachable!(),
        }
    }

    #[test]
    fn clips_an_overlong_summary_line() {
        let long_first_line = "x".repeat(300);
        let text = format!("{long_first_line}\nb\nc\nd\ne");
        let presentation = present_diagnostic(&text, "p.log");
        match presentation {
            DiagnosticPresentation::Stored(StoredDiagnostic { summary, .. }) => {
                assert_eq!(summary.chars().count(), DIAGNOSTIC_SUMMARY_MAX_CHARACTERS);
                assert!(summary.ends_with('…'));
            }
            DiagnosticPresentation::Inline { .. } => unreachable!(),
        }
    }

    #[test]
    fn a_lowercase_error_like_token_is_not_mistaken_for_a_headline() {
        let text =
            "first line\nsecond\nnotAnError thing here\nfourth\nfifth line to force collapse";
        let presentation = present_diagnostic(text, "p.log");
        match presentation {
            DiagnosticPresentation::Stored(StoredDiagnostic { headline, .. }) => {
                assert_eq!(headline, None)
            }
            DiagnosticPresentation::Inline { .. } => unreachable!(),
        }
    }
}
