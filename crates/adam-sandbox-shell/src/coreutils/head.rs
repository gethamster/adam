//! `head [-n N] [FILE...]`: print the first `N` lines (default 10) of each file, or stdin.

use std::io::{Read as _, Write as _};

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{open_jail_dir, resolve_arg};

/// Output the first part of files.
#[derive(Parser)]
pub(crate) struct HeadCommand {
    #[arg(short = 'n', default_value_t = 10)]
    lines: usize,

    files: Vec<String>,
}

impl builtins::Command for HeadCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        run_head_or_tail(context, &self.files, self.lines, true).await
    }
}

/// Shared implementation for [`HeadCommand`] and [`super::tail::TailCommand`].
pub(super) async fn run_head_or_tail<SE: brush_core::ShellExtensions>(
    context: brush_core::ExecutionContext<'_, SE>,
    files: &[String],
    n: usize,
    from_head: bool,
) -> Result<ExecutionResult, brush_core::Error> {
    let mut had_error = false;
    let label = if from_head { "head" } else { "tail" };

    if files.is_empty() {
        let mut input = String::new();
        context.stdin().read_to_string(&mut input)?;
        write_selection(&context, &input, n, from_head)?;
        return Ok(ExecutionResult::success());
    }

    let jail_root = super::support::jail_root(context.shell)?;
    let dir = open_jail_dir(&jail_root)?;
    let show_headers = files.len() > 1;
    for (index, file) in files.iter().enumerate() {
        let (_, relative) = match resolve_arg(context.shell, file) {
            Ok(pair) => pair,
            Err(error) => {
                let _ = writeln!(context.stderr(), "{label}: {file}: {error}");
                had_error = true;
                continue;
            }
        };
        let bytes = match dir.read(&relative) {
            Ok(bytes) => bytes,
            Err(error) => {
                had_error = true;
                let _ = writeln!(context.stderr(), "{label}: {file}: {error}");
                continue;
            }
        };
        if show_headers {
            if index > 0 {
                writeln!(context.stdout())?;
            }
            writeln!(context.stdout(), "==> {file} <==")?;
        }
        write_selection(&context, &String::from_utf8_lossy(&bytes), n, from_head)?;
    }
    Ok(ExecutionResult::new(u8::from(had_error)))
}

fn write_selection<SE: brush_core::ShellExtensions>(
    context: &brush_core::ExecutionContext<'_, SE>,
    text: &str,
    n: usize,
    from_head: bool,
) -> Result<(), brush_core::Error> {
    let lines: Vec<&str> = text.lines().collect();
    let selected: &[&str] = if from_head {
        &lines[..n.min(lines.len())]
    } else {
        &lines[lines.len().saturating_sub(n)..]
    };
    let mut out = context.stdout();
    for line in selected {
        writeln!(out, "{line}")?;
    }
    Ok(())
}
