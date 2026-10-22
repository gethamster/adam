//! Managed `readlink PATH`: preserve the raw relative target and the standard final newline.

use std::io::Write as _;

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{fail, jail_root, open_jail_dir};
use crate::jail::Jail;

#[derive(Parser)]
pub(crate) struct ReadlinkCommand {
    path: String,
}

impl builtins::Command for ReadlinkCommand {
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
        let path = match jail.link_operand_from(context.shell.working_dir(), &self.path) {
            Ok(path) => path,
            Err(error) => return fail(&context, error),
        };
        match jail.dir.read_link(path) {
            Ok(target) => {
                context
                    .stdout()
                    .write_all(target.as_os_str().as_encoded_bytes())?;
                context.stdout().write_all(b"\n")?;
                Ok(ExecutionResult::success())
            }
            Err(error) => fail(&context, error),
        }
    }
}
