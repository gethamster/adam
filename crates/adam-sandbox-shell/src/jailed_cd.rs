//! A `cd` builtin that overrides `brush-builtins`' own (`cd.rs`, ported logic for defaults and
//! `-`/`OLDPWD` handling) with one addition: every target directory is validated through
//! [`crate::coreutils::support::resolve_arg`] before `Shell::set_working_dir` is called, so a
//! script cannot walk the interpreter's own working directory outside the session's jail root.
//! This is the one piece of jailing `brush-core` cannot provide on its own (see
//! `crate::jail`'s module doc comment for why).

use std::io::Write as _;

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use crate::coreutils::support::{jail_root, resolve_arg};

/// Change the current shell working directory (jailed).
#[derive(Parser)]
pub(crate) struct JailedCdCommand {
    target_dir: Option<String>,
}

impl builtins::Command for JailedCdCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let mut should_print = false;
        let target = match &self.target_dir {
            Some(value) if value == "-" => {
                should_print = true;
                match context.shell.env_str("OLDPWD") {
                    Some(oldpwd) => oldpwd.into_owned(),
                    None => {
                        writeln!(context.stderr(), "cd: OLDPWD not set")?;
                        return Ok(ExecutionResult::general_error());
                    }
                }
            }
            Some(value) => value.clone(),
            None => match context.shell.env_str("HOME") {
                Some(home) => home.into_owned(),
                None => jail_root(context.shell)?.to_string_lossy().into_owned(),
            },
        };

        let (real_path, _) = match resolve_arg(context.shell, &target) {
            Ok(pair) => pair,
            Err(_) => {
                writeln!(context.stderr(), "cd: {target}: Permission denied")?;
                return Ok(ExecutionResult::general_error());
            }
        };

        if let Err(error) = context.shell.set_working_dir(&real_path) {
            writeln!(context.stderr(), "cd: {target}: {error}")?;
            return Ok(ExecutionResult::general_error());
        }

        if should_print {
            writeln!(context.stdout(), "{}", real_path.display())?;
        }
        Ok(ExecutionResult::success())
    }
}
