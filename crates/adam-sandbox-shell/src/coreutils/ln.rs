//! Managed `ln -s TARGET LINK`: capability-safe relative targets, without target rewriting.

use std::path::Path;

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{fail, jail_root, open_jail_dir};
use crate::jail::Jail;

#[derive(Parser)]
pub(crate) struct LnCommand {
    #[arg(short = 's', long = "symbolic")]
    symbolic: bool,
    target: String,
    link: String,
}

impl builtins::Command for LnCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        if !self.symbolic {
            return fail(&context, "only symbolic links (-s) are supported");
        }
        if Path::new(&self.target).is_absolute() {
            return fail(
                &context,
                "absolute symbolic link targets are outside the capability contract",
            );
        }
        let root_path = jail_root(context.shell)?;
        let jail = Jail {
            dir: open_jail_dir(&root_path)?,
            root_path,
        };
        let path = match jail.link_operand_from(context.shell.working_dir(), &self.link) {
            Ok(path) => path,
            Err(error) => return fail(&context, error),
        };
        let parent = jail.root_path.join(path.parent().unwrap_or(Path::new("")));
        if let Err(error) = jail.canonical_relative_from(&parent, &self.target) {
            return fail(&context, error);
        }
        #[cfg(not(windows))]
        let result = jail.dir.symlink(&self.target, path);
        #[cfg(windows)]
        let result: std::io::Result<()> = Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "managed symbolic-link creation is not supported on Windows",
        ));
        match result {
            Ok(()) => Ok(ExecutionResult::success()),
            Err(error) => fail(&context, error),
        }
    }
}
