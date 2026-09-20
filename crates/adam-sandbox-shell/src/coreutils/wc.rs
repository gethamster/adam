//! `wc [-l] [-w] [-c] [FILE...]`: line/word/byte counts. With no flags, prints all three (GNU
//! default order: lines, words, bytes); with any of `-l`/`-w`/`-c`, prints only those, in that
//! order. Prints a `total` row when more than one file is given.

use std::io::{Read as _, Write as _};

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{open_jail_dir, resolve_arg};

/// Print newline, word, and byte counts.
#[derive(Parser)]
pub(crate) struct WcCommand {
    #[arg(short = 'l')]
    lines: bool,
    #[arg(short = 'w')]
    words: bool,
    #[arg(short = 'c')]
    bytes: bool,

    files: Vec<String>,
}

#[derive(Clone, Copy, Default)]
struct Counts {
    lines: usize,
    words: usize,
    bytes: usize,
}

impl Counts {
    fn of(data: &[u8]) -> Self {
        let text = String::from_utf8_lossy(data);
        Self {
            lines: text.matches('\n').count(),
            words: text.split_whitespace().count(),
            bytes: data.len(),
        }
    }

    fn add(&mut self, other: Counts) {
        self.lines += other.lines;
        self.words += other.words;
        self.bytes += other.bytes;
    }
}

impl builtins::Command for WcCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let (show_lines, show_words, show_bytes) = if !self.lines && !self.words && !self.bytes {
            (true, true, true)
        } else {
            (self.lines, self.words, self.bytes)
        };

        if self.files.is_empty() {
            let mut buf = Vec::new();
            context.stdin().read_to_end(&mut buf)?;
            let counts = Counts::of(&buf);
            print_counts(&context, counts, None, show_lines, show_words, show_bytes)?;
            return Ok(ExecutionResult::success());
        }

        let jail_root = super::support::jail_root(context.shell)?;
        let dir = open_jail_dir(&jail_root)?;
        let mut total = Counts::default();
        let mut had_error = false;
        for file in &self.files {
            let (_, relative) = match resolve_arg(context.shell, file) {
                Ok(pair) => pair,
                Err(error) => {
                    let _ = writeln!(context.stderr(), "wc: {file}: {error}");
                    had_error = true;
                    continue;
                }
            };
            let bytes = match dir.read(&relative) {
                Ok(bytes) => bytes,
                Err(error) => {
                    had_error = true;
                    let _ = writeln!(context.stderr(), "wc: {file}: {error}");
                    continue;
                }
            };
            let counts = Counts::of(&bytes);
            total.add(counts);
            print_counts(
                &context,
                counts,
                Some(file.as_str()),
                show_lines,
                show_words,
                show_bytes,
            )?;
        }
        if self.files.len() > 1 {
            print_counts(
                &context,
                total,
                Some("total"),
                show_lines,
                show_words,
                show_bytes,
            )?;
        }
        Ok(ExecutionResult::new(u8::from(had_error)))
    }
}

fn print_counts<SE: brush_core::ShellExtensions>(
    context: &brush_core::ExecutionContext<'_, SE>,
    counts: Counts,
    label: Option<&str>,
    show_lines: bool,
    show_words: bool,
    show_bytes: bool,
) -> Result<(), brush_core::Error> {
    let mut out = context.stdout();
    if show_lines {
        write!(out, "{:>7} ", counts.lines)?;
    }
    if show_words {
        write!(out, "{:>7} ", counts.words)?;
    }
    if show_bytes {
        write!(out, "{:>7} ", counts.bytes)?;
    }
    match label {
        Some(label) => writeln!(out, "{label}")?,
        None => writeln!(out)?,
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_lines_words_bytes() {
        let counts = Counts::of(b"one two\nthree\n");
        assert_eq!(counts.lines, 2);
        assert_eq!(counts.words, 3);
        assert_eq!(counts.bytes, 14);
    }
}
