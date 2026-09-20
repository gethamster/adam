//! `cut -d DELIM -f FIELDS [FILE...]`: select delimiter-separated fields. `FIELDS` is a
//! comma-separated list of 1-based indices and/or `N-M` ranges; does not implement `-c`
//! (byte/character ranges).

use std::io::{Read as _, Write as _};

use brush_core::{ExecutionResult, builtins};
use clap::Parser;

use super::support::{fail, open_jail_dir};

/// Remove sections from each line of files.
#[derive(Parser)]
pub(crate) struct CutCommand {
    #[arg(short = 'd', default_value = "\t")]
    delimiter: String,

    #[arg(short = 'f')]
    fields: String,

    files: Vec<String>,
}

impl builtins::Command for CutCommand {
    type Error = brush_core::Error;

    async fn execute<SE: brush_core::ShellExtensions>(
        &self,
        context: brush_core::ExecutionContext<'_, SE>,
    ) -> Result<ExecutionResult, Self::Error> {
        let Some(delimiter) = self.delimiter.chars().next() else {
            return fail(&context, "delimiter must be a single character");
        };
        let Some(indices) = parse_fields(&self.fields) else {
            return fail(
                &context,
                format_args!("invalid field list: {}", self.fields),
            );
        };

        let mut had_error = false;
        if self.files.is_empty() {
            let mut input = String::new();
            context.stdin().read_to_string(&mut input)?;
            emit(&context, &input, delimiter, &indices)?;
        } else {
            let jail_root = super::support::jail_root(context.shell)?;
            let dir = open_jail_dir(&jail_root)?;
            for file in &self.files {
                let (_, relative) = match super::support::resolve_arg(context.shell, file) {
                    Ok(pair) => pair,
                    Err(error) => {
                        let _ = writeln!(context.stderr(), "cut: {file}: {error}");
                        had_error = true;
                        continue;
                    }
                };
                let bytes = dir.read(&relative)?;
                emit(
                    &context,
                    &String::from_utf8_lossy(&bytes),
                    delimiter,
                    &indices,
                )?;
            }
        }
        Ok(ExecutionResult::new(u8::from(had_error)))
    }
}

fn emit<SE: brush_core::ShellExtensions>(
    context: &brush_core::ExecutionContext<'_, SE>,
    text: &str,
    delimiter: char,
    indices: &[usize],
) -> Result<(), brush_core::Error> {
    let mut out = context.stdout();
    for line in text.lines() {
        let fields: Vec<&str> = line.split(delimiter).collect();
        let selected: Vec<&str> = indices
            .iter()
            .filter_map(|index| fields.get(index.saturating_sub(1)).copied())
            .collect();
        writeln!(out, "{}", selected.join(&delimiter.to_string()))?;
    }
    Ok(())
}

/// Parses a `cut -f` field list: comma-separated `N` or `N-M`, 1-based.
fn parse_fields(spec: &str) -> Option<Vec<usize>> {
    let mut fields = Vec::new();
    for part in spec.split(',') {
        if let Some((start, end)) = part.split_once('-') {
            let start: usize = start.parse().ok()?;
            let end: usize = end.parse().ok()?;
            if start > end {
                return None;
            }
            fields.extend(start..=end);
        } else {
            fields.push(part.parse().ok()?);
        }
    }
    if fields.is_empty() {
        return None;
    }
    Some(fields)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_simple_list() {
        assert_eq!(parse_fields("1,3"), Some(vec![1, 3]));
    }

    #[test]
    fn parses_ranges() {
        assert_eq!(parse_fields("2-4"), Some(vec![2, 3, 4]));
    }

    #[test]
    fn rejects_empty_spec() {
        assert_eq!(parse_fields(""), None);
    }
}
