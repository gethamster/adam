//! `basename PATH [SUFFIX]`: purely lexical, touches no filesystem (matches GNU coreutils).

use brush_core::{ExecutionResult, builtins};
use clap::Parser;
use std::io::Write as _;

/// Strip directory and, optionally, a trailing suffix from a path.
#[derive(Parser)]
pub(crate) struct BasenameCommand {
    path: String,
    suffix: Option<String>,
}

impl builtins::Command for BasenameCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let trimmed = self.path.trim_end_matches('/');
        let base = if trimmed.is_empty() {
            "/"
        } else {
            trimmed.rsplit('/').next().unwrap_or(trimmed)
        };
        let result = match &self.suffix {
            Some(suffix) if !suffix.is_empty() && base != *suffix => {
                base.strip_suffix(suffix.as_str()).unwrap_or(base)
            }
            _ => base,
        };
        writeln!(context.stdout(), "{result}")?;
        Ok(ExecutionResult::success())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn strips_directory_components() {
        assert_eq!(strip("/workspace/foo/bar.txt", None), "bar.txt");
        assert_eq!(strip("bar.txt", None), "bar.txt");
        assert_eq!(strip("/workspace/foo/", None), "foo");
        assert_eq!(strip("/", None), "/");
    }

    #[test]
    fn strips_suffix() {
        assert_eq!(strip("/workspace/foo/bar.txt", Some(".txt")), "bar");
        assert_eq!(strip("bar.txt", Some(".txt")), "bar");
    }

    fn strip(path: &str, suffix: Option<&str>) -> String {
        let trimmed = path.trim_end_matches('/');
        let base = if trimmed.is_empty() {
            "/"
        } else {
            trimmed.rsplit('/').next().unwrap_or(trimmed)
        };
        match suffix {
            Some(suffix) if !suffix.is_empty() && base != suffix => {
                base.strip_suffix(suffix).unwrap_or(base).to_string()
            }
            _ => base.to_string(),
        }
    }
}
