//! Managed `base64`: encode stdin bytes, wrapping at GNU's default 76 columns.

use std::io::{Read as _, Write as _};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use brush_core::{ExecutionResult, builtins};
use clap::Parser;

#[derive(Parser)]
pub(crate) struct Base64Command {}

impl builtins::Command for Base64Command {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let mut input = Vec::new();
        context.stdin().read_to_end(&mut input)?;
        let encoded = STANDARD.encode(input);
        for line in encoded.as_bytes().chunks(76) {
            context.stdout().write_all(line)?;
            context.stdout().write_all(b"\n")?;
        }
        Ok(ExecutionResult::success())
    }
}
