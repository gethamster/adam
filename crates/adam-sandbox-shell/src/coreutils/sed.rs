//! `sed -e 's/PATTERN/REPLACEMENT/[gi]' [FILE...]` (or `sed 's/.../.../' [FILE...]`): the single
//! most common sed idiom only — a global or first-match substitution, optionally
//! case-insensitive. Does not implement addresses, ranges, `-n`/`p`, `d`, or POSIX BRE syntax;
//! the pattern is a Rust `regex` (documented simplification, matching [`super::grep`]).

use std::io::{Read as _, Write as _};

use brush_core::{ExecutionResult, builtins};
use clap::Parser;
use regex::{Regex, RegexBuilder};

use super::support::{fail, open_jail_dir, resolve_arg};

/// Stream editor: `s/pattern/replacement/[gi]` substitution only.
#[derive(Parser)]
pub(crate) struct SedCommand {
    #[arg(short = 'e')]
    script_flag: Option<String>,

    positional: Vec<String>,
}

impl builtins::Command for SedCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let mut positional = self.positional.clone();
        let script = match &self.script_flag {
            Some(script) => script.clone(),
            None if !positional.is_empty() => positional.remove(0),
            None => return fail(&context, "no script specified"),
        };

        let substitution = match parse_substitution(&script) {
            Some(substitution) => substitution,
            None => {
                return fail(
                    &context,
                    "unsupported sed script (only s/pattern/replacement/[gi] is supported)",
                );
            }
        };
        let regex = match RegexBuilder::new(&substitution.pattern)
            .case_insensitive(substitution.case_insensitive)
            .build()
        {
            Ok(regex) => regex,
            Err(error) => return fail(&context, format_args!("invalid pattern: {error}")),
        };

        let files = positional;
        if files.is_empty() {
            let mut input = String::new();
            context.stdin().read_to_string(&mut input)?;
            let output = apply(&regex, &substitution, &input);
            context.stdout().write_all(output.as_bytes())?;
            return Ok(ExecutionResult::success());
        }

        let jail_root = super::support::jail_root(context.shell)?;
        let dir = open_jail_dir(&jail_root)?;
        let mut had_error = false;
        for file in &files {
            let (_, relative) = match resolve_arg(context.shell, file) {
                Ok(pair) => pair,
                Err(error) => {
                    let _ = writeln!(context.stderr(), "sed: {file}: {error}");
                    had_error = true;
                    continue;
                }
            };
            let bytes = match dir.read(&relative) {
                Ok(bytes) => bytes,
                Err(error) => {
                    had_error = true;
                    let _ = writeln!(context.stderr(), "sed: {file}: {error}");
                    continue;
                }
            };
            let input = String::from_utf8_lossy(&bytes);
            let output = apply(&regex, &substitution, &input);
            context.stdout().write_all(output.as_bytes())?;
        }
        Ok(ExecutionResult::new(u8::from(had_error)))
    }
}

struct Substitution {
    pattern: String,
    replacement: String,
    global: bool,
    case_insensitive: bool,
}

/// Parses `s/pattern/replacement/[gi]`, treating `/` as the delimiter (the overwhelmingly common
/// case) and `\/` inside a component as an escaped literal `/`.
fn parse_substitution(script: &str) -> Option<Substitution> {
    let rest = script.strip_prefix("s")?;
    let mut chars = rest.chars();
    let delimiter = chars.next()?;
    let body: String = chars.collect();

    let parts = split_unescaped(&body, delimiter);
    if parts.len() != 3 {
        return None;
    }
    let flags = &parts[2];
    Some(Substitution {
        pattern: parts[0].replace(&format!("\\{delimiter}"), &delimiter.to_string()),
        replacement: parts[1].replace(&format!("\\{delimiter}"), &delimiter.to_string()),
        global: flags.contains('g'),
        case_insensitive: flags.contains('i'),
    })
}

fn split_unescaped(body: &str, delimiter: char) -> Vec<String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut escaped = false;
    for ch in body.chars() {
        if escaped {
            current.push('\\');
            current.push(ch);
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == delimiter {
            parts.push(std::mem::take(&mut current));
        } else {
            current.push(ch);
        }
    }
    parts.push(current);
    parts
}

fn apply(regex: &Regex, substitution: &Substitution, input: &str) -> String {
    // `regex`'s replacement syntax (`$1`) matches sed's common `\1` closely enough once translated.
    let replacement = translate_backreferences(&substitution.replacement);
    if substitution.global {
        regex.replace_all(input, replacement.as_str()).into_owned()
    } else {
        regex.replace(input, replacement.as_str()).into_owned()
    }
}

fn translate_backreferences(replacement: &str) -> String {
    let mut out = String::new();
    let mut chars = replacement.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\\'
            && let Some(&digit) = chars.peek()
            && digit.is_ascii_digit()
        {
            out.push('$');
            out.push(digit);
            chars.next();
            continue;
        }
        out.push(ch);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_basic_substitution() {
        let sub = parse_substitution("s/foo/bar/").unwrap();
        assert_eq!(sub.pattern, "foo");
        assert_eq!(sub.replacement, "bar");
        assert!(!sub.global);
    }

    #[test]
    fn parses_global_flag() {
        let sub = parse_substitution("s/foo/bar/g").unwrap();
        assert!(sub.global);
    }

    #[test]
    fn applies_global_substitution() {
        let sub = parse_substitution("s/a/b/g").unwrap();
        let regex = Regex::new(&sub.pattern).unwrap();
        assert_eq!(apply(&regex, &sub, "banana"), "bbnbnb");
    }

    #[test]
    fn applies_first_match_only_without_g() {
        let sub = parse_substitution("s/a/b/").unwrap();
        let regex = Regex::new(&sub.pattern).unwrap();
        assert_eq!(apply(&regex, &sub, "banana"), "bbnana");
    }
}
