//! `find [PATH] [-name PATTERN] [-type f|d]`: recursive directory walk. Supports a glob-style
//! `-name` (`*`/`?`) and `-type f|d`; does not implement `-exec`, `-prune`, depth flags, or
//! logical operators.

use std::io::Write as _;
use std::path::{Path, PathBuf};

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{jail_root, open_jail_dir, resolve_arg};

/// Search for files in a directory hierarchy.
#[derive(Parser)]
pub(crate) struct FindCommand {
    path: Option<String>,

    #[arg(long = "name")]
    name: Option<String>,

    #[arg(long = "type")]
    entry_type: Option<char>,
}

impl builtins::Command for FindCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let start = self.path.clone().unwrap_or_else(|| ".".to_string());
        let (_, relative) = match resolve_arg(context.shell, &start) {
            Ok(pair) => pair,
            Err(error) => {
                let _ = writeln!(context.stderr(), "find: {start}: {error}");
                return Ok(ExecutionResult::new(1));
            }
        };
        let root = jail_root(context.shell)?;
        let dir = open_jail_dir(&root)?;

        let name_pattern = self.name.as_deref().map(glob_to_regex);
        let mut stdout_lines = Vec::new();
        self.walk(&dir, &relative, &start, &name_pattern, &mut stdout_lines)?;

        let mut out = context.stdout();
        for line in stdout_lines {
            writeln!(out, "{line}")?;
        }
        Ok(ExecutionResult::success())
    }
}

impl FindCommand {
    fn walk(
        &self,
        dir: &cap_std::fs::Dir,
        relative: &Path,
        display_path: &str,
        name_pattern: &Option<regex::Regex>,
        out: &mut Vec<String>,
    ) -> Result<(), brush_core::Error> {
        let metadata = dir.symlink_metadata(relative)?;
        self.maybe_emit(display_path, &metadata, name_pattern, out);

        if !metadata.is_dir() {
            return Ok(());
        }
        let mut entries: Vec<(std::ffi::OsString, PathBuf, String)> = Vec::new();
        for entry in dir.read_dir(relative)? {
            let entry = entry?;
            let name = entry.file_name();
            let child_relative = relative.join(&name);
            let child_display = format!("{display_path}/{}", name.to_string_lossy());
            entries.push((name, child_relative, child_display));
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        for (_, child_relative, child_display) in entries {
            self.walk(dir, &child_relative, &child_display, name_pattern, out)?;
        }
        Ok(())
    }

    fn maybe_emit(
        &self,
        display_path: &str,
        metadata: &cap_std::fs::Metadata,
        name_pattern: &Option<regex::Regex>,
        out: &mut Vec<String>,
    ) {
        if let Some(wanted) = self.entry_type {
            let matches = match wanted {
                'f' => metadata.is_file(),
                'd' => metadata.is_dir(),
                _ => true,
            };
            if !matches {
                return;
            }
        }
        if let Some(pattern) = name_pattern {
            let base = display_path.rsplit('/').next().unwrap_or(display_path);
            if !pattern.is_match(base) {
                return;
            }
        }
        out.push(display_path.to_string());
    }
}

/// Converts a shell glob (`*`, `?`) into an anchored regex.
fn glob_to_regex(glob: &str) -> regex::Regex {
    let mut pattern = String::from("^");
    for ch in glob.chars() {
        match ch {
            '*' => pattern.push_str(".*"),
            '?' => pattern.push('.'),
            other => pattern.push_str(&regex::escape(&other.to_string())),
        }
    }
    pattern.push('$');
    regex::Regex::new(&pattern).unwrap_or_else(|_| regex::Regex::new("$^").unwrap())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_matches_wildcards() {
        let re = glob_to_regex("*.txt");
        assert!(re.is_match("notes.txt"));
        assert!(!re.is_match("notes.md"));
    }
}
