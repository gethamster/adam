//! Optional co-author attribution without replacing existing pull-request body sources.

use std::sync::LazyLock;

use adam_definitions::BoxError;
use adam_definitions::sandbox::{SandboxReadTextFileOptions, SandboxSession};
use regex::Regex;
use serde::{Deserialize, Serialize};

/// The person this turn publishes for, resolved by the application's attribution callback.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitHubCoAuthor {
    pub name: String,
    pub email: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttributedCommand {
    Command(Vec<String>),
    MissingBodyFile { path: String },
}

/// Validates untrusted identity text before it becomes a Git trailer line.
pub fn co_author_trailer(co_author: &GitHubCoAuthor) -> Result<String, BoxError> {
    let name = co_author.name.trim();
    let email = co_author.email.trim();
    if name.is_empty()
        || name
            .chars()
            .any(|c| c.is_control() || matches!(c, '<' | '>'))
    {
        return Err("Invalid co-author name.".into());
    }
    let Some((local, domain)) = email.split_once('@') else {
        return Err("Invalid co-author email.".into());
    };
    if local.is_empty()
        || domain.is_empty()
        || email
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '<' | '>'))
        || domain.contains('@')
    {
        return Err("Invalid co-author email.".into());
    }
    Ok(format!("Co-authored-by: {name} <{email}>"))
}

pub fn is_attributable(argv: &[String]) -> bool {
    argv.first().is_some_and(|v| v == "gh-signed-commit")
        || argv.get(..3).is_some_and(|v| v == ["gh", "pr", "create"])
}

static PARAGRAPH_SEPARATOR: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\r?\n[ \t]*\r?\n").expect("static paragraph expression"));

fn trailer_line(line: &str) -> bool {
    let Some((key, value)) = line.split_once(": ") else {
        return false;
    };
    let mut chars = key.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphanumeric())
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '-')
        && value.chars().next().is_some_and(|c| !c.is_whitespace())
}

fn with_trailer(body: &str, trailer: &str) -> String {
    if body
        .lines()
        .any(|line| line.trim().to_lowercase() == trailer.to_lowercase())
    {
        return body.to_owned();
    }
    let trimmed = body.trim_end();
    if trimmed.is_empty() {
        return trailer.to_owned();
    }
    let paragraphs: Vec<_> = PARAGRAPH_SEPARATOR.split(trimmed).collect();
    let extends_trailers = paragraphs.len() > 1
        && paragraphs
            .last()
            .is_some_and(|last| last.lines().all(trailer_line));
    format!(
        "{trimmed}{}{trailer}",
        if extends_trailers { "\n" } else { "\n\n" }
    )
}

fn split_inline(value: &str) -> (&str, Option<&str>) {
    if value.starts_with("--") {
        return value
            .split_once('=')
            .map_or((value, None), |(flag, v)| (flag, Some(v)));
    }
    // Only ASCII short flags are recognized, so arbitrary Unicode argument text stays intact.
    if value.starts_with('-') && value.len() > 2 && value.is_char_boundary(2) {
        let (flag, value) = value.split_at(2);
        (flag, Some(value.strip_prefix('=').unwrap_or(value)))
    } else {
        (value, None)
    }
}

fn body_argument(argv: &[String]) -> Option<(usize, Option<&str>, bool)> {
    let mut found = None;
    let mut index = 3;
    while index < argv.len() {
        let (flag, inline) = split_inline(&argv[index]);
        let file = matches!(flag, "-F" | "--body-file");
        if file || matches!(flag, "-b" | "--body") {
            found = Some((index, inline, file));
            // A body that resembles an option is still data, not another body flag.
            index += if inline.is_some() { 1 } else { 2 };
        } else {
            index += 1;
        }
    }
    found
}

fn resolved_path(cwd: &str, path: &str) -> Result<String, BoxError> {
    if !cwd.starts_with('/') || cwd.contains('\0') || path.contains('\0') {
        return Err("Body file paths must resolve from an absolute sandbox directory.".into());
    }
    let absolute = if path.starts_with('/') {
        path.to_owned()
    } else {
        format!("{cwd}/{path}")
    };
    let mut components = Vec::new();
    for component in absolute.split('/') {
        match component {
            "" | "." => {}
            ".." => {
                components.pop();
            }
            value => components.push(value),
        }
    }
    Ok(format!("/{}", components.join("/")))
}

/// Adds attribution to an explicit body or body file, leaving fill/editor/stdin modes intact.
///
/// The original argv and body file are never modified. An attributed file is written only to
/// `body_file`, a fresh invocation-owned path supplied by the caller, after a successful read.
/// A missing source file is returned before any write or command execution.
pub async fn attribute_command(
    argv: &[String],
    co_author: &GitHubCoAuthor,
    sandbox: &dyn SandboxSession,
    working_directory: &str,
    body_file: &str,
) -> Result<AttributedCommand, BoxError> {
    let mut result = argv.to_vec();
    if !is_attributable(argv) {
        return Ok(AttributedCommand::Command(result));
    }
    let trailer = co_author_trailer(co_author)?;
    if argv[0] == "gh-signed-commit" {
        if let Some(index) = result
            .iter()
            .enumerate()
            .skip(1)
            .step_by(2)
            .filter_map(|(index, arg)| (arg == "-b").then_some(index))
            .next_back()
        {
            let body = result.get(index + 1).map(String::as_str).unwrap_or("");
            let attributed = with_trailer(body, &trailer);
            if index + 1 == result.len() {
                result.push(attributed);
            } else {
                result[index + 1] = attributed;
            }
        } else {
            result.extend(["-b".into(), trailer]);
        }
        return Ok(AttributedCommand::Command(result));
    }
    let Some((index, inline, file)) = body_argument(argv) else {
        return Ok(AttributedCommand::Command(result));
    };
    let value = inline.or_else(|| argv.get(index + 1).map(String::as_str));
    if file {
        let Some(path) = value.filter(|path| !path.is_empty() && *path != "-") else {
            return Ok(AttributedCommand::Command(result));
        };
        let path_to_read = resolved_path(working_directory, path)?;
        let Some(content) = sandbox
            .read_text_file(SandboxReadTextFileOptions {
                path: path_to_read.clone(),
                ..Default::default()
            })
            .await?
        else {
            return Ok(AttributedCommand::MissingBodyFile {
                path: path.to_owned(),
            });
        };
        if !body_file.starts_with('/') || body_file.contains('\0') {
            return Err("Attribution requires a fresh absolute body file path.".into());
        }
        let destination = resolved_path(working_directory, body_file)?;
        if destination == path_to_read
            || sandbox
                .read_text_file(SandboxReadTextFileOptions {
                    path: destination,
                    ..Default::default()
                })
                .await?
                .is_some()
        {
            return Err(
                "Attribution requires a fresh body file; existing content was preserved.".into(),
            );
        }
        sandbox
            .write_text_file(body_file, with_trailer(&content, &trailer))
            .await?;
        if inline.is_some() {
            result[index] = format!("{}={body_file}", split_inline(&argv[index]).0);
        } else if index + 1 == result.len() {
            result.push(body_file.into());
        } else {
            result[index + 1] = body_file.into();
        }
    } else {
        let body = with_trailer(value.unwrap_or(""), &trailer);
        if inline.is_some() {
            result[index] = format!("{}={body}", split_inline(&argv[index]).0);
        } else if index + 1 == result.len() {
            result.push(body);
        } else {
            result[index + 1] = body;
        }
    }
    Ok(AttributedCommand::Command(result))
}

#[cfg(test)]
#[path = "attribution_tests.rs"]
mod tests;
