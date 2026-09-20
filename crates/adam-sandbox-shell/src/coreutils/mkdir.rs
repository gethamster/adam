//! `mkdir [-p] DIR...`: create directories. `-p` creates parents and does not error if the
//! target already exists.

use std::io::Write as _;

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{open_jail_dir, resolve_arg};

/// Create directories.
#[derive(Parser)]
pub(crate) struct MkdirCommand {
    #[arg(short = 'p')]
    parents: bool,

    paths: Vec<String>,
}

impl builtins::Command for MkdirCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        if self.paths.is_empty() {
            let _ = writeln!(context.stderr(), "mkdir: missing operand");
            return Ok(ExecutionResult::new(1));
        }
        let jail_root = super::support::jail_root(context.shell)?;
        let dir = open_jail_dir(&jail_root)?;
        let mut had_error = false;
        for path in &self.paths {
            let (_, relative) = match resolve_arg(context.shell, path) {
                Ok(pair) => pair,
                Err(error) => {
                    let _ = writeln!(context.stderr(), "mkdir: {path}: {error}");
                    had_error = true;
                    continue;
                }
            };
            let result = if self.parents {
                dir.create_dir_all(&relative)
            } else {
                dir.create_dir(&relative)
            };
            if let Err(error) = result {
                had_error = true;
                let _ = writeln!(context.stderr(), "mkdir: {path}: {error}");
            }
        }
        Ok(ExecutionResult::new(u8::from(had_error)))
    }
}
