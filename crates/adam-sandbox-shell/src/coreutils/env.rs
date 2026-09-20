//! `env`: print the shell's exported variables as `KEY=VALUE` lines, one per line, sorted by
//! name (real `env`'s output order is insertion order; sorting keeps this deterministic for
//! tests and for a model reading the output). Does not implement `env VAR=val cmd...` (running a
//! command with a modified environment) — a script that needs that can `export VAR=val` in a
//! preceding statement instead, which this backend fully supports.

use std::io::Write as _;

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::fail;

/// Print the current environment.
#[derive(Parser)]
pub(crate) struct EnvCommand {
    extra: Vec<String>,
}

impl builtins::Command for EnvCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        if !self.extra.is_empty() {
            return fail(
                &context,
                "running a command with a modified environment (`env VAR=val cmd`) is not \
                 supported; use `export VAR=val` first",
            );
        }
        let mut entries: Vec<(String, String)> = context
            .shell
            .env()
            .iter_exported()
            .map(|(name, var)| {
                (
                    name.clone(),
                    var.value().to_cow_str(context.shell).into_owned(),
                )
            })
            .collect();
        entries.sort();
        let mut out = context.stdout();
        for (name, value) in entries {
            writeln!(out, "{name}={value}")?;
        }
        Ok(ExecutionResult::success())
    }
}
