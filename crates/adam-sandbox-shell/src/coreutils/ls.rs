//! `ls [-a] [-l] [PATH...]`: list directory entries. Supports `-a` (include dotfiles) and `-l`
//! (long format: a `-`/`d` type flag, byte size, name); does not implement GNU `ls`'s column
//! layout, colorization, or sorting flags beyond the default lexical order.

use std::io::Write as _;

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{fail_io, open_jail_dir, resolve_arg};

/// List directory contents.
#[derive(Parser)]
pub(crate) struct LsCommand {
    /// Include entries starting with `.`.
    #[arg(short = 'a')]
    all: bool,

    /// Long listing format.
    #[arg(short = 'l')]
    long: bool,

    paths: Vec<String>,
}

impl builtins::Command for LsCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let targets: Vec<String> = if self.paths.is_empty() {
            vec![".".to_string()]
        } else {
            self.paths.clone()
        };
        let show_headers = targets.len() > 1;
        let mut had_error = false;

        for (index, target) in targets.iter().enumerate() {
            let (_, relative) = match resolve_arg(context.shell, target) {
                Ok(pair) => pair,
                Err(error) => {
                    let _ = writeln!(context.stderr(), "ls: {target}: {error}");
                    had_error = true;
                    continue;
                }
            };

            let jail_root = match super::support::jail_root(context.shell) {
                Ok(root) => root,
                Err(error) => return Err(error),
            };
            let dir = match open_jail_dir(&jail_root) {
                Ok(dir) => dir,
                Err(error) => return fail_io(&context, target, &error),
            };

            let metadata = match dir.symlink_metadata(&relative) {
                Ok(metadata) => metadata,
                Err(error) => {
                    had_error = true;
                    let _ = fail_io(&context, target, &error)?;
                    continue;
                }
            };

            if show_headers {
                if index > 0 {
                    writeln!(context.stdout())?;
                }
                writeln!(context.stdout(), "{target}:")?;
            }

            if !metadata.is_dir() {
                self.print_entry(&context, target, &metadata)?;
                continue;
            }

            let read_dir = match dir.read_dir(&relative) {
                Ok(read_dir) => read_dir,
                Err(error) => {
                    had_error = true;
                    let _ = fail_io(&context, target, &error)?;
                    continue;
                }
            };
            let mut names: Vec<std::ffi::OsString> = Vec::new();
            for entry in read_dir {
                let entry = entry?;
                names.push(entry.file_name());
            }
            names.sort();
            for name in names {
                let name = name.to_string_lossy().into_owned();
                if !self.all && name.starts_with('.') {
                    continue;
                }
                let entry_meta = dir.symlink_metadata(relative.join(&name))?;
                self.print_entry(&context, &name, &entry_meta)?;
            }
        }

        Ok(ExecutionResult::new(u8::from(had_error)))
    }
}

impl LsCommand {
    fn print_entry<SE: brush_core::ShellExtensions>(
        &self,
        context: &brush_core::ExecutionContext<'_, SE>,
        name: &str,
        metadata: &cap_std::fs::Metadata,
    ) -> Result<(), brush_core::Error> {
        if self.long {
            let kind = if metadata.is_dir() { 'd' } else { '-' };
            writeln!(context.stdout(), "{kind} {:>10} {name}", metadata.len())?;
        } else {
            writeln!(context.stdout(), "{name}")?;
        }
        Ok(())
    }
}
