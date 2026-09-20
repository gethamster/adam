//! `tail [-n N] [FILE...]`: print the last `N` lines (default 10) of each file, or stdin. Shares
//! its implementation with [`super::head`]; does not implement `-f`.

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

/// Output the last part of files.
#[derive(Parser)]
pub(crate) struct TailCommand {
    #[arg(short = 'n', default_value_t = 10)]
    lines: usize,

    files: Vec<String>,
}

impl builtins::Command for TailCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        super::head::run_head_or_tail(context, &self.files, self.lines, false).await
    }
}
