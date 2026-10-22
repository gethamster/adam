//! Managed `realpath PATH`: logical absolute output, bounded links, missing write suffixes.

use std::io::Write as _;

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{fail, jail_root, open_jail_dir};
use crate::jail::Jail;

#[derive(Parser)]
pub(crate) struct RealpathCommand {
    path: String,
}

impl builtins::Command for RealpathCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let root_path = jail_root(context.shell)?;
        let jail = Jail {
            dir: open_jail_dir(&root_path)?,
            root_path,
        };
        match jail.canonicalize_from(context.shell.working_dir(), &self.path) {
            Ok(path) => {
                writeln!(context.stdout(), "{path}")?;
                Ok(ExecutionResult::success())
            }
            Err(error) => fail(&context, error),
        }
    }
}
