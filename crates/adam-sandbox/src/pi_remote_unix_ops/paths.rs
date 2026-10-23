use base64::{Engine as _, engine::general_purpose::STANDARD};

use super::{RemoteUnixError, RemoteUnixPiOps, process::Capture};

const FRAME: &str = "__PI_REALPATH_FRAME__";
const PROBE_LIMIT: usize = 32 * 1024;

pub(super) fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

pub(super) fn normalize(path: &str) -> Result<String, RemoteUnixError> {
    if !path.starts_with('/') || path.contains('\0') {
        return Err(RemoteUnixError::Admission(
            "remote path must be absolute UTF-8 without NUL".into(),
        ));
    }
    let mut parts = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            other => parts.push(other),
        }
    }
    Ok(format!("/{}", parts.join("/")))
}
pub(super) fn inside(root: &str, path: &str) -> bool {
    root == "/"
        || path == root
        || path
            .strip_prefix(root)
            .is_some_and(|suffix| suffix.starts_with('/'))
}
pub(super) fn validate_root(root: &str) -> Result<(), RemoteUnixError> {
    normalize(root)?;
    if root.split('/').any(|part| part == "..") {
        return Err(RemoteUnixError::Admission(
            "policy root contains parent components".into(),
        ));
    }
    Ok(())
}

fn absolute(workspace: &str, input: &str) -> Result<String, RemoteUnixError> {
    if input.contains('\0') {
        return Err(RemoteUnixError::Admission("path contains NUL".into()));
    }
    Ok(if input.starts_with('/') {
        input.into()
    } else {
        format!("{workspace}/{input}")
    })
}

fn realpath_lines(variable: &str) -> String {
    format!(
        "set -o pipefail; realpath_marker={}; realpath_framed=$(realpath \"${variable}\" 2>/dev/null; realpath_status=$?; printf '%s' \"$realpath_marker\"; exit \"$realpath_status\"); realpath_status=$?; if [ \"$realpath_status\" -ne 0 ]; then exit 3; fi; resolved=${{realpath_framed%$realpath_marker}}; resolved=${{resolved%$'\\n'}}",
        quote(FRAME)
    )
}
fn frame(expression: &str) -> String {
    format!(
        "if ! printf '%s' {expression} | base64 | tr -d '\\r\\n'; then exit 4; fi; printf '%s' \"$realpath_marker\""
    )
}
fn parse(bytes: &[u8]) -> Result<String, RemoteUnixError> {
    let output = std::str::from_utf8(bytes).map_err(|_| invalid_frame())?;
    let encoded = output.strip_suffix(FRAME).ok_or_else(invalid_frame)?;
    let decoded = STANDARD.decode(encoded).map_err(|_| invalid_frame())?;
    if decoded.is_empty() || STANDARD.encode(&decoded) != encoded {
        return Err(invalid_frame());
    }
    let path = String::from_utf8(decoded).map_err(|_| invalid_frame())?;
    normalize(&path)
}
fn invalid_frame() -> RemoteUnixError {
    RemoteUnixError::Admission("invalid canonical-path frame".into())
}

impl RemoteUnixPiOps {
    pub(super) async fn resolve(
        &self,
        input: &str,
        write: bool,
    ) -> Result<String, RemoteUnixError> {
        let mapped = self
            .paths
            .as_ref()
            .map(|paths| {
                if write {
                    paths.to_sandbox_path(input)
                } else {
                    paths.to_readable_sandbox_path(input)
                }
            })
            .transpose()
            .map_err(|error| RemoteUnixError::Admission(error.to_string()))?;
        let target = absolute(&self.policy.workspace, mapped.as_deref().unwrap_or(input))?;
        self.assert_allowed(&normalize(&target)?, write)?;
        let script = if write {
            format!(
                "target={}; if [ -e \"$target\" ] || [ -L \"$target\" ]; then {}; {}; exit 0; fi; dir=${{target%/*}}; base=${{target##*/}}; [ -n \"$dir\" ] || dir=/; missing=\"$base\"; while [ ! -e \"$dir\" ] && [ ! -L \"$dir\" ]; do parent=${{dir%/*}}; [ -n \"$parent\" ] || parent=/; if [ \"$parent\" = \"$dir\" ]; then exit 2; fi; missing=${{dir##*/}}/$missing; dir=$parent; done; {}; {}",
                quote(&target),
                realpath_lines("target"),
                frame("\"$resolved\""),
                realpath_lines("dir"),
                frame("\"$resolved/$missing\"")
            )
        } else {
            format!(
                "target={}; {}; if [ ! -e \"$resolved\" ]; then exit 2; fi; {}",
                quote(&target),
                realpath_lines("target"),
                frame("\"$resolved\"")
            )
        };
        let result = self
            .command(script, None, Capture::strict(PROBE_LIMIT), false)
            .await?;
        result.success()?;
        let resolved = parse(&result.stdout)?;
        self.assert_allowed(&resolved, write)?;
        Ok(resolved)
    }

    pub(super) fn assert_allowed(&self, path: &str, write: bool) -> Result<(), RemoteUnixError> {
        if inside(&self.policy.workspace, path)
            || (!write
                && self
                    .policy
                    .readable_roots
                    .iter()
                    .any(|root| inside(root, path)))
        {
            Ok(())
        } else {
            Err(RemoteUnixError::Admission(
                "canonical path is outside approved roots".into(),
            ))
        }
    }

    pub(super) fn relative(&self, path: &str) -> String {
        let from: Vec<_> = self
            .policy
            .workspace
            .split('/')
            .filter(|part| !part.is_empty())
            .collect();
        let to: Vec<_> = path.split('/').filter(|part| !part.is_empty()).collect();
        let common = from
            .iter()
            .zip(&to)
            .take_while(|(left, right)| left == right)
            .count();
        let result = std::iter::repeat_n("..", from.len() - common)
            .chain(to[common..].iter().copied())
            .collect::<Vec<_>>()
            .join("/");
        if result.is_empty() {
            ".".into()
        } else {
            result
        }
    }
}
