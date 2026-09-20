//! `uniq [-c] [FILE]`: collapse adjacent duplicate lines (like GNU `uniq`, only adjacent
//! duplicates are collapsed — pipe through `sort` first for whole-file dedup). `-c` prefixes
//! each line with its occurrence count.

use std::io::{Read as _, Write as _};

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::open_jail_dir;

/// Report or omit repeated lines.
#[derive(Parser)]
pub(crate) struct UniqCommand {
    #[arg(short = 'c')]
    count: bool,

    file: Option<String>,
}

impl builtins::Command for UniqCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let text = match &self.file {
            None => {
                let mut input = String::new();
                context.stdin().read_to_string(&mut input)?;
                input
            }
            Some(file) => {
                let jail_root = super::support::jail_root(context.shell)?;
                let dir = open_jail_dir(&jail_root)?;
                let (_, relative) = super::support::resolve_arg(context.shell, file)?;
                String::from_utf8_lossy(&dir.read(&relative)?).into_owned()
            }
        };

        let mut out = context.stdout();
        for (line, count) in collapse_adjacent(&text) {
            if self.count {
                writeln!(out, "{count:>7} {line}")?;
            } else {
                writeln!(out, "{line}")?;
            }
        }
        Ok(ExecutionResult::success())
    }
}

fn collapse_adjacent(text: &str) -> Vec<(&str, usize)> {
    let mut result: Vec<(&str, usize)> = Vec::new();
    for line in text.lines() {
        match result.last_mut() {
            Some((last, count)) if *last == line => *count += 1,
            _ => result.push((line, 1)),
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collapses_only_adjacent_duplicates() {
        let result = collapse_adjacent("a\na\nb\na\n");
        assert_eq!(result, vec![("a", 2), ("b", 1), ("a", 1)]);
    }
}
