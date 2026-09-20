//! `rm [-r] [-f] PATH...`: remove files or (with `-r`) directories. `-f` ignores missing paths
//! and suppresses the error.

use std::io::Write as _;

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{open_jail_dir, resolve_arg};

/// Remove files or directories.
#[derive(Parser)]
pub(crate) struct RmCommand {
    #[arg(short = 'r', long = "recursive")]
    recursive: bool,
    #[arg(short = 'f', long = "force")]
    force: bool,

    paths: Vec<String>,
}

impl builtins::Command for RmCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        if self.paths.is_empty() {
            if self.force {
                return Ok(ExecutionResult::success());
            }
            let _ = writeln!(context.stderr(), "rm: missing operand");
            return Ok(ExecutionResult::new(1));
        }
        let jail_root = super::support::jail_root(context.shell)?;
        let dir = open_jail_dir(&jail_root)?;
        let mut had_error = false;
        for path in &self.paths {
            let (_, relative) = match resolve_arg(context.shell, path) {
                Ok(pair) => pair,
                Err(error) => {
                    if !self.force {
                        let _ = writeln!(context.stderr(), "rm: {path}: {error}");
                        had_error = true;
                    }
                    continue;
                }
            };

            let metadata = dir.symlink_metadata(&relative);
            let result = match metadata {
                Ok(metadata) if metadata.is_dir() => {
                    if self.recursive {
                        dir.remove_dir_all(&relative)
                    } else {
                        Err(std::io::Error::other("is a directory"))
                    }
                }
                Ok(_) => dir.remove_file(&relative),
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                if self.force && error.kind() == std::io::ErrorKind::NotFound {
                    continue;
                }
                had_error = true;
                let _ = writeln!(context.stderr(), "rm: {path}: {error}");
            }
        }
        Ok(ExecutionResult::new(u8::from(had_error)))
    }
}
