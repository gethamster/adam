//! `touch PATH...`: create each path as an empty file if it does not already exist. Does not
//! update the modification time of an existing file (no portable, dependency-free way to do so
//! through `cap_std::fs::Dir` alone) — a documented scope reduction from GNU `touch`.

use std::io::Write as _;

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{open_jail_dir, resolve_arg};

/// Create empty files, or leave existing ones untouched.
#[derive(Parser)]
pub(crate) struct TouchCommand {
    paths: Vec<String>,
}

impl builtins::Command for TouchCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        if self.paths.is_empty() {
            let _ = writeln!(context.stderr(), "touch: missing operand");
            return Ok(ExecutionResult::new(1));
        }
        let jail_root = super::support::jail_root(context.shell)?;
        let dir = open_jail_dir(&jail_root)?;
        let mut had_error = false;
        for path in &self.paths {
            let (_, relative) = match resolve_arg(context.shell, path) {
                Ok(pair) => pair,
                Err(error) => {
                    let _ = writeln!(context.stderr(), "touch: {path}: {error}");
                    had_error = true;
                    continue;
                }
            };
            if let Some(parent) = relative.parent()
                && !parent.as_os_str().is_empty()
                && dir.create_dir_all(parent).is_err()
            {
                had_error = true;
                continue;
            }
            let result = dir
                .open_with(
                    &relative,
                    cap_std::fs::OpenOptions::new().create(true).write(true),
                )
                .map(|_| ());
            if let Err(error) = result {
                had_error = true;
                let _ = writeln!(context.stderr(), "touch: {path}: {error}");
            }
        }
        Ok(ExecutionResult::new(u8::from(had_error)))
    }
}
