//! Typed, capability-scoped traversal; names never cross a lossy line-oriented shell pipe.
use std::io::Read as _;
use std::path::Path;

use adam_definitions::BoxError;
use adam_definitions::sandbox_filesystem::SandboxGrepOptions;
use cap_std::fs::{Dir, Metadata};

use super::patterns::Matcher;
use super::{ScopedFiles, nonempty};
use adam_sandbox::pi_search_glob::FileGlob;

const DIAGNOSTIC_BYTES: usize = 8_192;

impl ScopedFiles {
    pub(super) fn list(&self, path: &str, limit: usize) -> Result<Vec<String>, BoxError> {
        let resolved = self.resolve(path, false)?;
        self.check()?;
        let dir = resolved.root.dir.open_dir(nonempty(&resolved.relative))?;
        let mut names: Vec<String> = Vec::new();
        for entry in dir.entries()? {
            self.check()?;
            let entry = entry?;
            let name = entry.file_name();
            let name = name
                .to_str()
                .ok_or("directory entry path is not valid UTF-8")?;
            let kind = dir.symlink_metadata(name)?;
            names.push(if kind.is_dir() {
                format!("{name}/")
            } else {
                name.into()
            });
        }
        names.sort_by_cached_key(|name| name.to_lowercase());
        names.truncate(limit);
        Ok(names)
    }

    pub(super) fn find(
        &self,
        pattern: &str,
        path: &str,
        limit: usize,
    ) -> Result<Vec<String>, BoxError> {
        let resolved = self.resolve(path, false)?;
        let metadata = resolved.root.dir.metadata(nonempty(&resolved.relative))?;
        // Compile even with an empty directory/zero limit, so invalid patterns are errors.
        self.check()?;
        let pattern = FileGlob::find(pattern)?;
        self.check()?;
        let mut names: Vec<String> = Vec::new();
        if metadata.is_dir() {
            let dir = resolved.root.dir.open_dir(nonempty(&resolved.relative))?;
            self.walk(
                &dir,
                "",
                &mut |_, _, relative| {
                    if pattern.matches(relative)? {
                        names.push(relative.into());
                    }
                    self.check()?;
                    Ok(true)
                },
                &mut |_, error| Err(error),
            )?;
        } else if metadata.is_file() {
            let name = Path::new(&resolved.canonical)
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or("invalid UTF-8 path")?;
            if pattern.matches(name)? {
                names.push(name.into());
            }
            self.check()?;
        }
        names.sort_by_cached_key(|name| name.to_lowercase());
        names.truncate(limit);
        Ok(names)
    }

    pub(super) fn grep(
        &self,
        pattern: &str,
        options: &SandboxGrepOptions,
    ) -> Result<String, BoxError> {
        let resolved = self.resolve(&options.path, false)?;
        let matcher = Matcher::new(pattern, options.literal, options.ignore_case)?;
        let metadata = resolved.root.dir.metadata(nonempty(&resolved.relative))?;
        let label = Path::new(&resolved.canonical)
            .strip_prefix(&self.workspace.logical)
            .ok()
            .and_then(|path| path.to_str())
            .unwrap_or(&resolved.canonical);
        self.check()?;
        let included = options.glob.as_deref().map(FileGlob::include).transpose()?;
        self.check()?;
        let mut output = Vec::new();
        let mut diagnostics = String::new();
        let limit = options.limit.max(1);
        let mut visit = |dir: &Dir, name: &str, relative: &str| {
            if let Some(pattern) = &included {
                self.check()?;
                if !pattern.matches(name)? {
                    return Ok(true);
                }
            }
            let display = if relative.is_empty() {
                label.to_owned()
            } else if label.is_empty() {
                relative.to_owned()
            } else {
                format!("{label}/{relative}")
            };
            let bytes = self.regular_bytes(dir, name)?;
            if bytes.contains(&0) {
                return Ok(true);
            }
            let text = String::from_utf8_lossy(&bytes);
            append_matches(
                &matcher,
                &text,
                &display,
                options.context,
                limit,
                &mut output,
                &|| self.check(),
            )?;
            Ok(output.len() < limit)
        };
        let mut diagnostic = |path: &str, error: BoxError| {
            append_diagnostic(
                &mut diagnostics,
                &format!("grep: {label}/{path}: {error}\n"),
            );
            Ok(())
        };
        if metadata.is_dir() {
            let dir = resolved.root.dir.open_dir(nonempty(&resolved.relative))?;
            self.walk(&dir, "", &mut visit, &mut diagnostic)?;
        } else if metadata.is_file() {
            let parent = resolved.relative.parent().unwrap_or(Path::new(""));
            let dir = resolved.root.dir.open_dir(nonempty(parent))?;
            let name = resolved
                .relative
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or("invalid UTF-8 path")?;
            if let Err(error) = visit(&dir, name, "") {
                diagnostic(name, error)?;
            }
        }
        let matches = output.join("\n");
        let diagnostics = diagnostics.trim_end();
        if matches.is_empty() {
            if diagnostics.is_empty() {
                Ok("No matches found".into())
            } else {
                Err(diagnostics.into())
            }
        } else if diagnostics.is_empty() {
            Ok(matches)
        } else {
            Ok(format!("{matches}\n{diagnostics}"))
        }
    }

    fn regular_bytes(&self, dir: &Dir, name: &str) -> Result<Vec<u8>, BoxError> {
        self.check()?;
        let mut file = super::io::regular_file(dir, Path::new(name), false)?;
        let mut bytes = Vec::new();
        let mut chunk = [0; 65_536];
        loop {
            self.check()?;
            let count = file.read(&mut chunk)?;
            if count == 0 {
                return Ok(bytes);
            }
            bytes.extend_from_slice(&chunk[..count]);
        }
    }

    fn walk<F, E>(
        &self,
        dir: &Dir,
        prefix: &str,
        visit: &mut F,
        error: &mut E,
    ) -> Result<bool, BoxError>
    where
        F: FnMut(&Dir, &str, &str) -> Result<bool, BoxError>,
        E: FnMut(&str, BoxError) -> Result<(), BoxError>,
    {
        // Own a capability per active DFS frame; tree depth never consumes Rust call stack.
        // Children are acquired no-follow and retained, so a later rename/symlink swap cannot
        // redirect an already-open frame outside the selected policy-root capability.
        let mut stack = Vec::new();
        if let Some(frame) = self.frame(dir.try_clone()?, prefix.to_owned(), error)? {
            stack.push(frame);
        }
        while let Some(mut frame) = stack.pop() {
            self.check()?;
            let Some(name) = frame.names.next() else {
                continue;
            };
            let relative = if frame.prefix.is_empty() {
                name.clone()
            } else {
                format!("{}/{name}", frame.prefix)
            };
            let metadata = match frame.dir.symlink_metadata(&name) {
                Ok(metadata) => metadata,
                Err(failure) => {
                    error(&relative, failure.into())?;
                    stack.push(frame);
                    continue;
                }
            };
            if metadata.is_dir() {
                let parent = frame.dir.try_clone()?.into_std_file();
                let child = cap_primitives::fs::open_dir_nofollow(&parent, Path::new(&name));
                stack.push(frame);
                match child {
                    Ok(child) => {
                        if let Some(child) =
                            self.frame(Dir::from_std_file(child), relative, error)?
                        {
                            stack.push(child);
                        }
                    }
                    Err(failure) => error(&relative, failure.into())?,
                }
            } else {
                if regular(&metadata) {
                    match visit(&frame.dir, &name, &relative) {
                        Ok(false) => return Ok(false),
                        Ok(true) => {}
                        Err(failure) => {
                            self.check()?;
                            error(&relative, failure)?;
                        }
                    }
                }
                stack.push(frame);
            }
        }
        Ok(true)
    }

    fn frame<E>(&self, dir: Dir, prefix: String, error: &mut E) -> Result<Option<Frame>, BoxError>
    where
        E: FnMut(&str, BoxError) -> Result<(), BoxError>,
    {
        self.check()?;
        let entries = match dir.entries() {
            Ok(entries) => entries,
            Err(failure) => {
                error(&prefix, failure.into())?;
                return Ok(None);
            }
        };
        let mut names = Vec::new();
        for entry in entries {
            self.check()?;
            match entry {
                Ok(entry) => names.push(
                    entry
                        .file_name()
                        .to_str()
                        .ok_or("directory entry path is not valid UTF-8")?
                        .to_owned(),
                ),
                Err(failure) => error(&prefix, failure.into())?,
            }
        }
        names.sort();
        Ok(Some(Frame {
            dir,
            prefix,
            names: names.into_iter(),
        }))
    }
}

struct Frame {
    dir: Dir,
    prefix: String,
    names: std::vec::IntoIter<String>,
}

fn regular(metadata: &Metadata) -> bool {
    metadata.is_file() && !metadata.file_type().is_symlink()
}

fn append_diagnostic(output: &mut String, message: &str) {
    let mut end = message
        .len()
        .min(DIAGNOSTIC_BYTES.saturating_sub(output.len()));
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    output.push_str(&message[..end]);
}

fn append_matches(
    matcher: &Matcher,
    text: &str,
    display: &str,
    context: usize,
    limit: usize,
    output: &mut Vec<String>,
    check: &impl Fn() -> Result<(), BoxError>,
) -> Result<(), BoxError> {
    let lines: Vec<&str> = text.split_terminator('\n').collect();
    let mut scan = 0;
    let mut last = None;
    while scan < lines.len() && output.len() < limit {
        check()?;
        if !matcher.matches(lines[scan])? {
            check()?;
            scan += 1;
            continue;
        }
        let start = scan
            .saturating_sub(context)
            .max(last.map_or(0, |last| last + 1));
        if context > 0 && last.is_some_and(|last| start > last + 1) {
            output.push("--".into());
        }
        let mut end = scan.saturating_add(context).min(lines.len() - 1);
        let mut row = start;
        while row <= end && output.len() < limit {
            check()?;
            let hit = matcher.matches(lines[row])?;
            check()?;
            if hit {
                end = end.max(row.saturating_add(context).min(lines.len() - 1));
            }
            let separator = if hit { ':' } else { '-' };
            let rendered = format!("{display}{separator}{}{separator}{}", row + 1, lines[row]);
            output.extend(
                rendered
                    .split_terminator('\n')
                    .take(limit - output.len())
                    .map(str::to_owned),
            );
            last = Some(row);
            row += 1;
        }
        scan = row.max(scan + 1);
    }
    check()?;
    Ok(())
}
