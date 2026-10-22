//! `tr [-d] SET1 [SET2]`: translate or delete characters from stdin to stdout. Supports simple
//! `a-z`-style ranges in both sets; does not implement POSIX character classes (`[:alpha:]`) or
//! complement (`-c`).

use std::io::{Read as _, Write as _};

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::fail;

/// Translate or delete characters.
#[derive(Parser)]
pub(crate) struct TrCommand {
    #[arg(short = 'd')]
    delete: bool,

    set1: String,
    set2: Option<String>,
}

impl builtins::Command for TrCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let set1 = expand_set(&self.set1);
        let mut input = String::new();
        context.stdin().read_to_string(&mut input)?;

        if self.delete {
            let output: String = input.chars().filter(|c| !set1.contains(c)).collect();
            context.stdout().write_all(output.as_bytes())?;
            return Ok(ExecutionResult::success());
        }

        let Some(set2_raw) = &self.set2 else {
            return fail(&context, "missing SET2 (required unless -d is given)");
        };
        let set2 = expand_set(set2_raw);
        if set2.is_empty() {
            return fail(&context, "SET2 must not be empty");
        }

        let output: String = input
            .chars()
            .map(|c| match set1.iter().position(|s| *s == c) {
                Some(index) => *set2.get(index).unwrap_or_else(|| set2.last().unwrap()),
                None => c,
            })
            .collect();
        context.stdout().write_all(output.as_bytes())?;
        Ok(ExecutionResult::success())
    }
}

/// Expands a `tr` character-set argument, supporting `a-z`-style ranges.
fn expand_set(spec: &str) -> Vec<char> {
    let mut chars = Vec::new();
    let mut input = spec.chars().peekable();
    while let Some(character) = input.next() {
        if character == '\\'
            && let Some(escaped) = input.peek().copied()
            && let Some(decoded) = match escaped {
                'r' => Some('\r'),
                'n' => Some('\n'),
                't' => Some('\t'),
                '\\' => Some('\\'),
                _ => None,
            }
        {
            input.next();
            chars.push(decoded);
        } else {
            chars.push(character);
        }
    }
    let mut out = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        if i + 2 < chars.len() && chars[i + 1] == '-' && chars[i] <= chars[i + 2] {
            for c in chars[i]..=chars[i + 2] {
                out.push(c);
            }
            i += 3;
        } else {
            out.push(chars[i]);
            i += 1;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expands_ranges() {
        assert_eq!(expand_set("a-c"), vec!['a', 'b', 'c']);
        assert_eq!(expand_set("abc"), vec!['a', 'b', 'c']);
    }

    #[test]
    fn upstream_path_frame_strips_actual_line_endings_not_base64_letters() {
        assert_eq!(expand_set(r"\r\n"), vec!['\r', '\n']);
        assert_eq!(expand_set(r"\\r"), vec!['\\', 'r']);
        assert_eq!(expand_set(r"\q"), vec!['\\', 'q']);
    }
}
