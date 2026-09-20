//! POSIX path arithmetic over plain strings, matching Node's `node:path.posix` semantics.
//!
//! Discovery carries every path as a string: manifests, diagnostics, and source ids are all
//! string-shaped on the wire, and the in-memory project source is POSIX-rooted regardless of host.

/// `posix.normalize`.
pub fn normalize(path: &str) -> String {
    if path.is_empty() {
        return ".".to_string();
    }
    let is_absolute = path.starts_with('/');
    let trailing_separator = path.ends_with('/');
    let mut segments: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                if let Some(last) = segments.last()
                    && *last != ".."
                {
                    segments.pop();
                    continue;
                }
                if !is_absolute {
                    segments.push("..");
                }
            }
            other => segments.push(other),
        }
    }
    let mut result = segments.join("/");
    if result.is_empty() && !is_absolute {
        result.push('.');
    }
    if trailing_separator && !result.is_empty() {
        result.push('/');
    }
    if is_absolute {
        format!("/{result}")
    } else {
        result
    }
}

/// `posix.join(...)`.
pub fn join(segments: &[&str]) -> String {
    let joined: Vec<&str> = segments.iter().copied().filter(|s| !s.is_empty()).collect();
    if joined.is_empty() {
        return ".".to_string();
    }
    normalize(&joined.join("/"))
}

/// `posix.join(a, b)`.
pub fn join2(a: &str, b: &str) -> String {
    join(&[a, b])
}

/// `posix.isAbsolute`.
pub fn is_absolute(path: &str) -> bool {
    path.starts_with('/')
}

/// `posix.resolve(path)` against the process working directory.
pub fn resolve(path: &str) -> String {
    if is_absolute(path) {
        return strip_trailing(&normalize(path));
    }
    let cwd = std::env::current_dir()
        .map(|dir| dir.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "/".to_string());
    strip_trailing(&normalize(&format!("{cwd}/{path}")))
}

/// `posix.resolve(base, path)`.
pub fn resolve_from(base: &str, path: &str) -> String {
    if is_absolute(path) {
        strip_trailing(&normalize(path))
    } else {
        let base = resolve(base);
        strip_trailing(&normalize(&format!("{base}/{path}")))
    }
}

fn strip_trailing(path: &str) -> String {
    if path.len() > 1 && path.ends_with('/') {
        path[..path.len() - 1].to_string()
    } else {
        path.to_string()
    }
}

/// `posix.dirname`.
pub fn dirname(path: &str) -> String {
    if path.is_empty() {
        return ".".to_string();
    }
    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        return "/".to_string();
    }
    match trimmed.rfind('/') {
        None => ".".to_string(),
        Some(0) => "/".to_string(),
        Some(index) => {
            let head = trimmed[..index].trim_end_matches('/');
            if head.is_empty() {
                "/".to_string()
            } else {
                head.to_string()
            }
        }
    }
}

/// `posix.basename`.
pub fn basename(path: &str) -> String {
    let trimmed = path.trim_end_matches('/');
    match trimmed.rfind('/') {
        None => trimmed.to_string(),
        Some(index) => trimmed[index + 1..].to_string(),
    }
}

/// `posix.relative(from, to)`.
pub fn relative(from: &str, to: &str) -> String {
    let from = resolve(from);
    let to = resolve(to);
    if from == to {
        return String::new();
    }
    let from_segments: Vec<&str> = from.split('/').filter(|s| !s.is_empty()).collect();
    let to_segments: Vec<&str> = to.split('/').filter(|s| !s.is_empty()).collect();
    let common = from_segments
        .iter()
        .zip(to_segments.iter())
        .take_while(|(a, b)| a == b)
        .count();
    let mut parts: Vec<&str> = vec![".."; from_segments.len() - common];
    parts.extend_from_slice(&to_segments[common..]);
    parts.join("/")
}

/// `posix.extname`.
pub fn extname(path: &str) -> String {
    let base = basename(path);
    match base.rfind('.') {
        Some(index) if index > 0 => base[index..].to_string(),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_like_node() {
        assert_eq!(normalize("/a/b/../c/./d"), "/a/c/d");
        assert_eq!(normalize("a//b/"), "a/b/");
        assert_eq!(normalize(""), ".");
        assert_eq!(normalize("/"), "/");
        assert_eq!(normalize("../a"), "../a");
        assert_eq!(normalize("/../a"), "/a");
    }

    #[test]
    fn joins_like_node() {
        assert_eq!(join(&["", "x"]), "x");
        assert_eq!(join(&["/memory/app", "agent"]), "/memory/app/agent");
        assert_eq!(join(&["skills", "pkg", "SKILL.md"]), "skills/pkg/SKILL.md");
        assert_eq!(join(&["", ""]), ".");
    }

    #[test]
    fn dirname_and_basename() {
        assert_eq!(dirname("/a/b/c"), "/a/b");
        assert_eq!(dirname("/a"), "/");
        assert_eq!(dirname("/"), "/");
        assert_eq!(dirname("a"), ".");
        assert_eq!(basename("/a/b/c.ts"), "c.ts");
        assert_eq!(basename("/a/b/"), "b");
    }

    #[test]
    fn relative_paths() {
        assert_eq!(relative("/memory/app", "/memory/app/agent"), "agent");
        assert_eq!(relative("/memory/app", "/memory/app"), "");
        assert_eq!(relative("/a/b", "/a/c/d"), "../c/d");
    }
}
