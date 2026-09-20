//! `grep [-i] [-v] [-n] [-c] [-r] PATTERN [FILE...]`: line filter using a Rust `regex` pattern
//! (a pragmatic simplification of POSIX BRE/ERE, documented here rather than silently claimed as
//! exact — most patterns authored against a bash sandbox are already Rust/PCRE-flavored).
//! Supports `-i` (ignore case), `-v` (invert), `-n` (line numbers), `-c` (count only), `-r`
//! (recurse into directories); reads stdin when no files are given.

use std::io::{Read as _, Write as _};

use brush_core::{ExecutionResult, builtins};
use clap::Parser;
use regex::RegexBuilder;

use super::support::{fail, open_jail_dir, resolve_arg};

/// Print lines matching a pattern.
#[derive(Parser)]
pub(crate) struct GrepCommand {
    #[arg(short = 'i')]
    ignore_case: bool,
    #[arg(short = 'v')]
    invert: bool,
    #[arg(short = 'n')]
    line_number: bool,
    #[arg(short = 'c')]
    count: bool,
    #[arg(short = 'r')]
    recursive: bool,

    pattern: String,
    files: Vec<String>,
}

impl builtins::Command for GrepCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let regex = match RegexBuilder::new(&self.pattern)
            .case_insensitive(self.ignore_case)
            .build()
        {
            Ok(regex) => regex,
            Err(error) => return fail(&context, format_args!("invalid pattern: {error}")),
        };

        let jail_root = super::support::jail_root(context.shell)?;
        let mut any_match = false;
        let mut had_error = false;

        if self.files.is_empty() {
            let mut buf = String::new();
            context.stdin().read_to_string(&mut buf)?;
            any_match |= self.search_text(&context, &regex, None, &buf)?;
        } else {
            let dir = open_jail_dir(&jail_root)?;
            let show_filenames = self.files.len() > 1 || self.recursive;
            for file in &self.files {
                let (_, relative) = match resolve_arg(context.shell, file) {
                    Ok(pair) => pair,
                    Err(error) => {
                        let _ = writeln!(context.stderr(), "grep: {file}: {error}");
                        had_error = true;
                        continue;
                    }
                };
                let metadata = match dir.symlink_metadata(&relative) {
                    Ok(metadata) => metadata,
                    Err(error) => {
                        had_error = true;
                        let _ = writeln!(context.stderr(), "grep: {file}: {error}");
                        continue;
                    }
                };
                if metadata.is_dir() {
                    if !self.recursive {
                        let _ = writeln!(context.stderr(), "grep: {file}: Is a directory");
                        had_error = true;
                        continue;
                    }
                    any_match |= self.search_dir(&context, &regex, &dir, &relative, file)?;
                    continue;
                }
                let bytes = dir.read(&relative)?;
                let text = String::from_utf8_lossy(&bytes);
                let label = if show_filenames {
                    Some(file.as_str())
                } else {
                    None
                };
                any_match |= self.search_text(&context, &regex, label, &text)?;
            }
        }

        Ok(ExecutionResult::new(if had_error {
            2
        } else if any_match {
            0
        } else {
            1
        }))
    }
}

impl GrepCommand {
    fn search_dir<SE: brush_core::ShellExtensions>(
        &self,
        context: &brush_core::ExecutionContext<'_, SE>,
        regex: &regex::Regex,
        dir: &cap_std::fs::Dir,
        relative: &std::path::Path,
        display_prefix: &str,
    ) -> Result<bool, brush_core::Error> {
        let mut any_match = false;
        for entry in dir.read_dir(relative)? {
            let entry = entry?;
            let name = entry.file_name();
            let child_relative = relative.join(&name);
            let display = format!("{display_prefix}/{}", name.to_string_lossy());
            let metadata = entry.metadata()?;
            if metadata.is_dir() {
                any_match |= self.search_dir(context, regex, dir, &child_relative, &display)?;
            } else {
                let bytes = dir.read(&child_relative)?;
                let text = String::from_utf8_lossy(&bytes);
                any_match |= self.search_text(context, regex, Some(display.as_str()), &text)?;
            }
        }
        Ok(any_match)
    }

    fn search_text<SE: brush_core::ShellExtensions>(
        &self,
        context: &brush_core::ExecutionContext<'_, SE>,
        regex: &regex::Regex,
        label: Option<&str>,
        text: &str,
    ) -> Result<bool, brush_core::Error> {
        let mut any_match = false;
        let mut matches = 0usize;
        for (index, line) in text.lines().enumerate() {
            let is_match = regex.is_match(line) != self.invert;
            if !is_match {
                continue;
            }
            any_match = true;
            matches += 1;
            if self.count {
                continue;
            }
            let mut out = context.stdout();
            if let Some(label) = label {
                write!(out, "{label}:")?;
            }
            if self.line_number {
                write!(out, "{}:", index + 1)?;
            }
            writeln!(out, "{line}")?;
        }
        if self.count {
            let mut out = context.stdout();
            if let Some(label) = label {
                write!(out, "{label}:")?;
            }
            writeln!(out, "{matches}")?;
        }
        Ok(any_match)
    }
}
