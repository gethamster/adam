//! `dirname PATH`: purely lexical, touches no filesystem (matches GNU coreutils).

use brush_core::{ExecutionResult, builtins};
use clap::Parser;
use std::io::Write as _;

/// Strip the last path component from a path.
#[derive(Parser)]
pub(crate) struct DirnameCommand {
    path: String,
}

impl builtins::Command for DirnameCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        writeln!(context.stdout(), "{}", dirname_of(&self.path))?;
        Ok(ExecutionResult::success())
    }
}

fn dirname_of(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        return "/".to_string();
    }
    match trimmed.rfind('/') {
        None => ".".to_string(),
        Some(0) => "/".to_string(),
        Some(idx) => trimmed[..idx].to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_last_component() {
        assert_eq!(dirname_of("/workspace/foo/bar.txt"), "/workspace/foo");
        assert_eq!(dirname_of("bar.txt"), ".");
        assert_eq!(dirname_of("/bar.txt"), "/");
        assert_eq!(dirname_of("/workspace/foo/"), "/workspace");
    }
}
