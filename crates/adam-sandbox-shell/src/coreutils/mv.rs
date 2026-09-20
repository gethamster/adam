//! `mv SOURCE DEST`: rename/move a file or directory within the jail.

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{fail, open_jail_dir, resolve_arg};

/// Move (rename) files.
#[derive(Parser)]
pub(crate) struct MvCommand {
    source: String,
    dest: String,
}

impl builtins::Command for MvCommand {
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

        if let Some(parent) = dest_relative.parent()
            && !parent.as_os_str().is_empty()
        {
            dir.create_dir_all(parent)?;
        }
        if let Err(error) = dir.rename(&source_relative, &dir, &dest_relative) {
            return fail(&context, format_args!("{}: {error}", self.source));
        }
        Ok(ExecutionResult::success())
    }
}
