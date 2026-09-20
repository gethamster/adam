//! `cat [-n] [FILE...]`: concatenate files (or stdin, with no files or `-`) to stdout. Supports
//! `-n` (number all output lines); does not implement `-A`/`-s`/`-b` and friends.

use std::io::{Read as _, Write as _};

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{fail_io, open_jail_dir, resolve_arg};

/// Concatenate files and print on standard output.
#[derive(Parser)]
pub(crate) struct CatCommand {
    /// Number all output lines.
    #[arg(short = 'n')]
    number: bool,

    files: Vec<String>,
}

impl builtins::Command for CatCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let files: Vec<String> = if self.files.is_empty() {
            vec!["-".to_string()]
        } else {
            self.files.clone()
        };

        let mut line_no = 0usize;
        let mut had_error = false;
        for file in &files {
            let bytes = if file == "-" {
                let mut buf = Vec::new();
                context.stdin().read_to_end(&mut buf)?;
                buf
            } else {
                let (_, relative) = match resolve_arg(context.shell, file) {
                    Ok(pair) => pair,
                    Err(error) => {
                        let _ = writeln!(context.stderr(), "cat: {file}: {error}");
                        had_error = true;
                        continue;
                    }
                };
                let jail_root = super::support::jail_root(context.shell)?;
                let dir = match open_jail_dir(&jail_root) {
                    Ok(dir) => dir,
                    Err(error) => return fail_io(&context, file, &error),
                };
                match dir.read(&relative) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        had_error = true;
                        fail_io(&context, file, &error)?;
                        continue;
                    }
                }
            };

            if self.number {
                for line in String::from_utf8_lossy(&bytes).split_inclusive('\n') {
                    line_no += 1;
                    write!(context.stdout(), "{line_no:>6}\t{line}")?;
                }
            } else {
                context.stdout().write_all(&bytes)?;
            }
        }

        Ok(ExecutionResult::new(u8::from(had_error)))
    }
}
