//! Framework-private readonly search. Unlike buffered shell pipelines, its producer
//! stops across files at the global result/byte budget. Ordinary `grep` is unchanged.
use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Seek, Write};
use std::path::Path;

use brush_core::{ExecutionResult, builtins};
use clap::Parser;
use regex::{Regex, RegexBuilder};
use serde::Deserialize;

use super::support::jail_root;
use crate::jail::Jail;

const MAX_OUTPUT: usize = 50 * 1024;
const MAX_DIAGNOSTICS: usize = 8192;

#[derive(Parser)]
pub(crate) struct BoundedGrepCommand {
    request: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    pattern: String,
    path: Option<String>,
    glob: Option<String>,
    ignore_case: Option<bool>,
    literal: Option<bool>,
    limit: Option<u64>,
    context: Option<u64>,
}

impl builtins::Command for BoundedGrepCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let mut output = Output::default();
        match serde_json::from_str::<Request>(&self.request) {
            Ok(request) => {
                if let Err(error) = search(&request, &jail_root(context.shell)?, &mut output) {
                    output.diagnostic(&format!("grep: {error}"));
                }
            }
            Err(_) => output.diagnostic("grep: invalid bounded-search request"),
        }
        context.stdout().write_all(output.stdout.as_bytes())?;
        context.stderr().write_all(output.stderr.as_bytes())?;
        Ok(ExecutionResult::new(if output.fenced {
            141 // Explicit internal contract: the producer reached its output budget.
        } else if output.had_error {
            2
        } else if output.matches > 0 {
            0
        } else {
            1
        }))
    }
}

fn search(
    request: &Request,
    root: &Path,
    output: &mut Output,
) -> Result<(), Box<dyn std::error::Error>> {
    let pattern = if request.literal.unwrap_or(false) {
        regex::escape(&request.pattern)
    } else {
        request.pattern.clone()
    };
    let regex = RegexBuilder::new(&pattern)
        .case_insensitive(request.ignore_case.unwrap_or(false))
        .build()?;
    let glob = request.glob.as_deref().map(glob_regex).transpose()?;
    let jail = Jail::open(root).map_err(|error| std::io::Error::other(error.to_string()))?;
    let display = request.path.as_deref().unwrap_or("/workspace");
    // Use the backend file API's logical /workspace mapping, not host path joins.
    let relative = jail
        .relativize(display)
        .map_err(|error| std::io::Error::other(error.to_string()))?;
    let relative = if relative.as_os_str().is_empty() {
        Path::new(".")
    } else {
        &relative
    };
    let limit = request.limit.unwrap_or(100).clamp(1, 1000) as usize;
    let context = request.context.unwrap_or(0).min(limit as u64) as usize;
    walk(
        &jail.dir,
        relative,
        display,
        &regex,
        glob.as_ref(),
        limit,
        context,
        output,
    );
    Ok(())
}

#[derive(Default)]
struct Output {
    stdout: String,
    stderr: String,
    rows: usize,
    matches: usize,
    had_error: bool,
    fenced: bool,
}

impl Output {
    fn diagnostic(&mut self, text: &str) {
        self.had_error = true;
        let remaining = MAX_DIAGNOSTICS - self.stderr.len();
        let end = char_boundary(text, remaining);
        self.stderr.push_str(&text[..end]);
        if self.stderr.len() < MAX_DIAGNOSTICS {
            self.stderr.push('\n');
        }
    }

    fn line(&mut self, text: &str, limit: usize) {
        if self.fenced {
            return;
        }
        let remaining = MAX_OUTPUT - self.stdout.len();
        let end = char_boundary(text, remaining);
        self.stdout.push_str(&text[..end]);
        if self.stdout.len() < MAX_OUTPUT {
            self.stdout.push('\n');
        }
        self.rows += 1;
        self.fenced = end < text.len() || self.rows >= limit || self.stdout.len() >= MAX_OUTPUT;
    }
}

fn char_boundary(text: &str, max: usize) -> usize {
    let mut end = text.len().min(max);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    end
}

#[allow(clippy::too_many_arguments)]
fn walk(
    dir: &cap_std::fs::Dir,
    path: &Path,
    display: &str,
    regex: &Regex,
    glob: Option<&Regex>,
    limit: usize,
    context: usize,
    out: &mut Output,
) {
    if out.fenced {
        return;
    }
    let result = (|| -> std::io::Result<()> {
        let metadata = dir.symlink_metadata(path)?;
        // Never follow links into another directory or outside the capability root.
        if metadata.is_symlink() {
            return Ok(());
        }
        if metadata.is_dir() {
            for entry in dir.read_dir(path)? {
                if out.fenced {
                    break;
                }
                match entry {
                    Ok(entry) if entry.file_name() != ".git" => {
                        let name = entry.file_name();
                        walk(
                            dir,
                            &path.join(&name),
                            &format!("{display}/{}", name.to_string_lossy()),
                            regex,
                            glob,
                            limit,
                            context,
                            out,
                        );
                    }
                    Ok(_) => {}
                    Err(error) => out.diagnostic(&format!("grep: {display}: {error}")),
                }
            }
        } else if metadata.is_file()
            && glob.is_none_or(|pattern| {
                pattern.is_match(&path.file_name().unwrap_or_default().to_string_lossy())
            })
        {
            search_file(dir, path, display, regex, limit, context, out)?;
        }
        Ok(())
    })();
    if let Err(error) = result {
        out.diagnostic(&format!("grep: {display}: {error}"));
    }
}

fn binary_file(file: &mut cap_std::fs::File) -> std::io::Result<bool> {
    let mut chunk = [0; 8192];
    loop {
        let read = file.read(&mut chunk)?;
        if read == 0 {
            break;
        }
        if chunk[..read].contains(&0) {
            return Ok(true);
        }
    }
    file.rewind()?;
    Ok(false)
}

fn clipped(line: &str) -> String {
    match line.char_indices().nth(2000) {
        Some((end, _)) => format!("{} [truncated]", &line[..end]),
        None => line.to_owned(),
    }
}

#[allow(clippy::too_many_arguments)]
fn search_file(
    dir: &cap_std::fs::Dir,
    path: &Path,
    display: &str,
    regex: &Regex,
    limit: usize,
    context: usize,
    out: &mut Output,
) -> std::io::Result<()> {
    let mut file = dir.open(path)?;
    if binary_file(&mut file)? {
        return Ok(());
    }
    let mut before: VecDeque<(usize, String)> = VecDeque::new();
    let mut last_emitted = None;
    let mut after = 0;
    for (index, line) in BufReader::new(file).split(b'\n').enumerate() {
        if out.fenced {
            break;
        }
        let bytes = line?;
        let line = String::from_utf8_lossy(&bytes);
        let matches = regex.is_match(line.trim_end_matches('\r'));
        if matches {
            for (row, line) in before.drain(..) {
                emit(display, row, '-', &line, limit, out);
            }
            emit(display, index + 1, ':', &clipped(&line), limit, out);
            out.matches += 1;
            last_emitted = Some(index);
            after = context;
        } else if after > 0 {
            emit(display, index + 1, '-', &clipped(&line), limit, out);
            last_emitted = Some(index);
            after -= 1;
        } else if context > 0 {
            if before.len() == context {
                before.pop_front();
            }
            // A line already emitted as trailing context cannot be emitted twice.
            if last_emitted.is_none_or(|last| index > last) {
                before.push_back((index + 1, clipped(&line)));
            }
        }
    }
    Ok(())
}

fn emit(display: &str, row: usize, separator: char, text: &str, limit: usize, out: &mut Output) {
    out.line(
        &format!("{display}{separator}{row}{separator}{text}"),
        limit,
    );
}

fn glob_regex(glob: &str) -> Result<Regex, regex::Error> {
    let mut pattern = String::from("^");
    let mut braces = 0;
    for character in glob.chars() {
        match character {
            '*' => pattern.push_str(".*"),
            '?' => pattern.push('.'),
            '{' => {
                pattern.push_str("(?:");
                braces += 1;
            }
            '}' if braces > 0 => {
                pattern.push(')');
                braces -= 1;
            }
            ',' if braces > 0 => pattern.push('|'),
            other => pattern.push_str(&regex::escape(&other.to_string())),
        }
    }
    pattern.push('$');
    Regex::new(&pattern)
}
