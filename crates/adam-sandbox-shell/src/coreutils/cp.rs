//! `cp [-r] SOURCE DEST`: copy a file, or (with `-r`) a directory tree. Does not implement the
//! "multiple sources into an existing directory" form.

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{fail, open_jail_dir, resolve_arg};

/// Copy files and directories.
#[derive(Parser)]
pub(crate) struct CpCommand {
    #[arg(short = 'r', long = "recursive")]
    recursive: bool,

    source: String,
    dest: String,
}

impl builtins::Command for CpCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let jail_root = super::support::jail_root(context.shell)?;
        let dir = open_jail_dir(&jail_root)?;

        let (_, source_relative) = match resolve_arg(context.shell, &self.source) {
            Ok(pair) => pair,
            Err(error) => return fail(&context, error),
        };
        let (_, dest_relative) = match resolve_arg(context.shell, &self.dest) {
            Ok(pair) => pair,
            Err(error) => return fail(&context, error),
        };

        let metadata = match dir.symlink_metadata(&source_relative) {
            Ok(metadata) => metadata,
            Err(error) => return fail(&context, format_args!("{}: {error}", self.source)),
        };

        if metadata.is_dir() {
            if !self.recursive {
                return fail(
                    &context,
                    format_args!("{}: is a directory (use -r)", self.source),
                );
            }
            if let Err(error) = copy_dir(&dir, &source_relative, &dest_relative) {
                return fail(&context, format_args!("{}: {error}", self.source));
            }
        } else {
            if let Some(parent) = dest_relative.parent()
                && !parent.as_os_str().is_empty()
            {
                dir.create_dir_all(parent)?;
            }
            if let Err(error) = dir.copy(&source_relative, &dir, &dest_relative) {
                return fail(&context, format_args!("{}: {error}", self.source));
            }
        }
        Ok(ExecutionResult::success())
    }
}

fn copy_dir(
    dir: &cap_std::fs::Dir,
    source: &std::path::Path,
    dest: &std::path::Path,
) -> std::io::Result<()> {
    dir.create_dir_all(dest)?;
    for entry in dir.read_dir(source)? {
        let entry = entry?;
        let name = entry.file_name();
        let child_source = source.join(&name);
        let child_dest = dest.join(&name);
        if entry.file_type()?.is_dir() {
            copy_dir(dir, &child_source, &child_dest)?;
        } else {
            dir.copy(&child_source, dir, &child_dest)?;
        }
    }
    Ok(())
}
