//! `sort [-r] [-n] [-u] [FILE...]`: sort lines. `-r` reverses, `-n` sorts numerically, `-u` drops
//! duplicates; reads stdin when no files are given.

use std::io::{Read as _, Write as _};

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::open_jail_dir;

/// Sort lines of text.
#[derive(Parser)]
pub(crate) struct SortCommand {
    #[arg(short = 'r')]
    reverse: bool,
    #[arg(short = 'n')]
    numeric: bool,
    #[arg(short = 'u')]
    unique: bool,

    files: Vec<String>,
}

impl builtins::Command for SortCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let mut lines: Vec<String> = Vec::new();
        if self.files.is_empty() {
            let mut input = String::new();
            context.stdin().read_to_string(&mut input)?;
            lines.extend(input.lines().map(str::to_string));
        } else {
            let jail_root = super::support::jail_root(context.shell)?;
            let dir = open_jail_dir(&jail_root)?;
            for file in &self.files {
                let (_, relative) = match super::support::resolve_arg(context.shell, file) {
                    Ok(pair) => pair,
                    Err(error) => {
                        let _ = writeln!(context.stderr(), "sort: {file}: {error}");
                        continue;
                    }
                };
                let bytes = dir.read(&relative)?;
                lines.extend(String::from_utf8_lossy(&bytes).lines().map(str::to_string));
            }
        }

        lines.sort_by(|a, b| {
            if self.numeric {
                let a_num: f64 = a.trim().parse().unwrap_or(0.0);
                let b_num: f64 = b.trim().parse().unwrap_or(0.0);
                a_num
                    .partial_cmp(&b_num)
                    .unwrap_or(std::cmp::Ordering::Equal)
            } else {
                a.cmp(b)
            }
        });
        if self.reverse {
            lines.reverse();
        }
        if self.unique {
            lines.dedup();
        }

        let mut out = context.stdout();
        for line in lines {
            writeln!(out, "{line}")?;
        }
        Ok(ExecutionResult::success())
    }
}
