use super::process::{Capture, diagnostic};
use super::{
    PiGrepOptions, RemoteUnixError, RemoteUnixPiOps,
    paths::{inside, quote},
};
use crate::pi_search_glob::FileGlob;

fn entries(bytes: &[u8]) -> Result<Vec<String>, RemoteUnixError> {
    if !bytes.is_empty() && bytes.last() != Some(&0) {
        return Err(RemoteUnixError::Admission(
            "unterminated remote entry framing".into(),
        ));
    }
    bytes
        .split(|byte| *byte == 0)
        .filter(|part| !part.is_empty())
        .map(|part| {
            String::from_utf8(part.to_vec()).map_err(|_| {
                RemoteUnixError::Admission("remote entry contains invalid UTF-8".into())
            })
        })
        .collect()
}
fn sort(entries: &mut [String]) {
    entries.sort_by_key(|name| name.to_lowercase());
}
impl RemoteUnixPiOps {
    pub async fn list_directory(
        &self,
        path: &str,
        limit: usize,
    ) -> Result<Vec<String>, RemoteUnixError> {
        let resolved = self.resolve(path, false).await?;
        let script = format!(
            "[ -d {} ] || exit 3; find {} -mindepth 1 -maxdepth 1 -exec bash -c 'for entry do name=${{entry##*/}}; if [ -d \"$entry\" ] && [ ! -L \"$entry\" ]; then name=$name/; fi; printf \"%s\\0\" \"$name\"; done' bash {{}} +",
            quote(&resolved),
            quote(&resolved)
        );
        let result = self
            .command(
                script,
                None,
                Capture::strict(self.limits.listing_bytes),
                false,
            )
            .await?;
        result.success()?;
        let mut output = entries(&result.stdout)?;
        if output.iter().any(|entry| {
            let basename = entry.strip_suffix('/').unwrap_or(entry);
            basename.is_empty() || basename.contains('/') || basename == "." || basename == ".."
        }) {
            return Err(RemoteUnixError::Admission(
                "invalid remote directory entry".into(),
            ));
        }
        sort(&mut output);
        output.truncate(limit);
        Ok(output)
    }

    async fn files(&self, resolved: &str) -> Result<Vec<String>, RemoteUnixError> {
        let script = format!(
            "if [ -d {} ]; then find {} -type f -print0; else printf '%s\\0' {}; fi",
            quote(resolved),
            quote(resolved),
            quote(resolved)
        );
        let result = self
            .command(
                script,
                None,
                Capture::strict(self.limits.listing_bytes),
                false,
            )
            .await?;
        result.success()?;
        let output = entries(&result.stdout)?;
        for file in &output {
            self.assert_allowed(file, false)?;
            if !inside(resolved, file) || file.split('/').any(|part| matches!(part, "." | "..")) {
                return Err(RemoteUnixError::Admission(
                    "remote traversal returned an invalid path".into(),
                ));
            }
        }
        Ok(output)
    }

    pub async fn find_files(
        &self,
        pattern: &str,
        path: &str,
        limit: usize,
    ) -> Result<Vec<String>, RemoteUnixError> {
        let matcher =
            FileGlob::find(pattern).map_err(|e| RemoteUnixError::Admission(e.to_string()))?;
        let resolved = self.resolve(path, false).await?;
        let mut output = Vec::new();
        for file in self.files(&resolved).await? {
            let candidate = if file == resolved {
                file.rsplit('/').next().unwrap_or("")
            } else {
                file.strip_prefix(&resolved)
                    .and_then(|suffix| suffix.strip_prefix('/'))
                    .unwrap_or("")
            };
            if !candidate.is_empty()
                && matcher
                    .matches(candidate)
                    .map_err(|e| RemoteUnixError::Admission(e.to_string()))?
            {
                output.push(candidate.to_string());
            }
        }
        sort(&mut output);
        output.truncate(limit);
        Ok(output)
    }

    pub async fn grep_files(
        &self,
        pattern: &str,
        options: PiGrepOptions,
    ) -> Result<String, RemoteUnixError> {
        if pattern.contains('\0') {
            return Err(RemoteUnixError::Admission(
                "grep pattern contains NUL".into(),
            ));
        }
        let matcher = options
            .glob
            .as_deref()
            .map(FileGlob::include)
            .transpose()
            .map_err(|e| RemoteUnixError::Admission(e.to_string()))?;
        let resolved = self.resolve(&options.path, false).await?;
        let files = self.files(&resolved).await?;
        let mut output = Vec::new();
        let mut diagnostics = String::new();
        let mut diagnostic_status = 0;
        let limit = options.limit.max(1);
        for file in files {
            if output.len() >= limit {
                break;
            }
            let basename = file.rsplit('/').next().unwrap_or("");
            if let Some(matcher) = &matcher
                && !matcher
                    .matches(basename)
                    .map_err(|e| RemoteUnixError::Admission(e.to_string()))?
            {
                continue;
            }
            let flags = format!(
                "-I -n {} {} -C {} -m {}",
                if options.ignore_case { "-i" } else { "" },
                if options.literal { "-F" } else { "" },
                options.context,
                limit - output.len()
            );
            let result = self
                .command(
                    format!(
                        "exec grep {flags} -e {} -- {}",
                        quote(pattern),
                        quote(&file)
                    ),
                    None,
                    Capture::grep(self.limits.listing_bytes),
                    false,
                )
                .await?;
            let display = if inside(&self.policy.workspace, &file) {
                self.relative(&file)
            } else {
                file.clone()
            };
            for line in String::from_utf8_lossy(&result.stdout)
                .split_terminator('\n')
                .take(limit - output.len())
            {
                if line == "--" {
                    output.push(line.into());
                } else {
                    let separator = line.chars().find(|c| !c.is_ascii_digit()).unwrap_or(':');
                    let rendered = format!("{display}{separator}{line}");
                    let remaining = limit - output.len();
                    output.extend(
                        rendered
                            .split_terminator('\n')
                            .take(remaining)
                            .map(str::to_owned),
                    );
                }
            }
            let rendered = diagnostic(&result.stderr);
            if !rendered.trim().is_empty() {
                diagnostic_status = result.status;
            }
            let mut end = rendered
                .len()
                .min(8192usize.saturating_sub(diagnostics.len()));
            while !rendered.is_char_boundary(end) {
                end -= 1;
            }
            diagnostics.push_str(&rendered[..end]);
            if !matches!(result.status, 0 | 1 | 141) {
                if result.status != 2 || output.is_empty() || diagnostics.trim().is_empty() {
                    return Err(RemoteUnixError::Command {
                        status: result.status,
                        diagnostic: diagnostics,
                        may_be_partial: false,
                        termination: super::RemoteTermination::LeaderExited(result.status),
                    });
                }
                break;
            }
        }
        if !diagnostics.trim().is_empty() {
            if output.is_empty() {
                return Err(RemoteUnixError::Command {
                    status: diagnostic_status,
                    diagnostic: diagnostics,
                    may_be_partial: false,
                    termination: super::RemoteTermination::LeaderExited(diagnostic_status),
                });
            }
            output.push(diagnostics.trim().into());
        }
        if output.is_empty() {
            Ok("No matches found".into())
        } else {
            Ok(output.join("\n"))
        }
    }
}
