//! Cargo `[workspace] members`/`exclude` glob matching (eve
//! `setup/scaffold/workspace-glob.ts`, which matches pnpm-workspace.yaml
//! globs — the same `*`/`**` grammar cargo's own `members` patterns use, so
//! the matcher ports unchanged; tests ported from
//! `setup/scaffold/workspace-glob.test.ts`).

use std::path::{Path, PathBuf};

fn escape_regex_char(buffer: &mut String, ch: char) {
    if matches!(
        ch,
        '\\' | '^' | '$' | '+' | '?' | '.' | '(' | ')' | '|' | '[' | ']' | '{' | '}'
    ) {
        buffer.push('\\');
    }
    buffer.push(ch);
}

fn workspace_pattern_to_regex(pattern: &str) -> regex::Regex {
    let normalized = pattern.replace('\\', "/");
    let normalized = normalized
        .strip_prefix("./")
        .map(str::to_string)
        .unwrap_or(normalized);
    let chars: Vec<char> = normalized.chars().collect();
    let mut source = String::from("^");
    let mut index = 0;
    while index < chars.len() {
        let ch = chars[index];
        if ch == '*' {
            if chars.get(index + 1) == Some(&'*') {
                source.push_str(".*");
                index += 1;
            } else {
                source.push_str("[^/]*");
            }
        } else {
            escape_regex_char(&mut source, ch);
        }
        index += 1;
    }
    source.push('$');
    regex::Regex::new(&source).expect("workspace glob pattern compiles to a valid regex")
}

/// `project_root`'s path relative to `workspace_root`, using `/` separators
/// regardless of platform (eve `workspaceRelativePath`).
pub fn workspace_relative_path(workspace_root: &Path, project_root: &Path) -> String {
    let workspace_root =
        std::path::absolute(workspace_root).unwrap_or_else(|_| workspace_root.to_path_buf());
    let project_root =
        std::path::absolute(project_root).unwrap_or_else(|_| project_root.to_path_buf());
    let relative = pathdiff(&project_root, &workspace_root);
    relative
        .components()
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

/// A minimal `path.relative` equivalent for two already-absolute paths
/// (no filesystem access, matches Node's `path.relative` semantics of
/// stripping the shared prefix component-by-component).
fn pathdiff(target: &Path, base: &Path) -> PathBuf {
    let target_components: Vec<_> = target.components().collect();
    let base_components: Vec<_> = base.components().collect();
    let mut shared = 0;
    while shared < target_components.len()
        && shared < base_components.len()
        && target_components[shared] == base_components[shared]
    {
        shared += 1;
    }
    let mut result = PathBuf::new();
    for _ in shared..base_components.len() {
        result.push("..");
    }
    for component in &target_components[shared..] {
        result.push(component.as_os_str());
    }
    result
}

/// True when `child_path` is `parent_path` itself or nested inside it
/// (eve `isPathInside`).
pub fn is_path_inside(parent_path: &Path, child_path: &Path) -> bool {
    let relative = pathdiff(
        &std::path::absolute(child_path).unwrap_or_else(|_| child_path.to_path_buf()),
        &std::path::absolute(parent_path).unwrap_or_else(|_| parent_path.to_path_buf()),
    );
    let relative_str = relative.to_string_lossy();
    relative_str.is_empty() || (!relative_str.starts_with("..") && !relative.is_absolute())
}

/// The `[workspace] members` glob eve would append for `project_root`, one
/// path segment up from a nested project (eve `workspacePatternForProject`).
pub fn workspace_pattern_for_project(workspace_root: &Path, project_root: &Path) -> String {
    let relative_path = workspace_relative_path(workspace_root, project_root);
    if relative_path.is_empty() {
        return ".".to_string();
    }
    let parts: Vec<&str> = relative_path.split('/').collect();
    if parts.len() == 1 {
        return relative_path;
    }
    format!("{}/*", parts[..parts.len() - 1].join("/"))
}

/// True when a single `members`/`exclude` glob claims `relative_path`
/// (eve `workspacePatternClaimsRelativePath`, corrected: eve's own
/// `normalized === "."` branch returns `true` unconditionally, so a `"."`
/// members entry there claims every relative path, not just the root it
/// names — adam requires the empty relative path too, so `"."` claims only
/// the workspace root itself).
pub fn workspace_pattern_claims_relative_path(pattern: &str, relative_path: &str) -> bool {
    let normalized = pattern.replace('\\', "/");
    let normalized = normalized.strip_prefix("./").unwrap_or(&normalized);
    if (normalized == "." && relative_path.is_empty()) || normalized == relative_path {
        return true;
    }
    workspace_pattern_to_regex(normalized).is_match(relative_path)
}

/// True when `patterns` (an ancestor workspace's `members`, with `!`-prefixed
/// entries treated as `exclude`) claims `project_root`
/// (eve `workspacePatternsClaimProject`).
pub fn workspace_patterns_claim_project(
    patterns: &[String],
    workspace_root: &Path,
    project_root: &Path,
) -> bool {
    let relative_path = workspace_relative_path(workspace_root, project_root);
    let positives: Vec<&str> = patterns
        .iter()
        .filter(|pattern| !pattern.starts_with('!'))
        .map(String::as_str)
        .collect();
    let negatives: Vec<&str> = patterns
        .iter()
        .filter(|pattern| pattern.starts_with('!'))
        .map(|pattern| &pattern[1..])
        .collect();
    let included = positives
        .iter()
        .any(|pattern| workspace_pattern_claims_relative_path(pattern, &relative_path));
    if !included {
        return false;
    }
    !negatives
        .iter()
        .any(|pattern| workspace_pattern_claims_relative_path(pattern, &relative_path))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relative_path_uses_forward_slashes() {
        let root = tempfile::tempdir().expect("tempdir");
        let project = root.path().join("crates").join("agent");
        std::fs::create_dir_all(&project).expect("mkdir");
        assert_eq!(
            workspace_relative_path(root.path(), &project),
            "crates/agent"
        );
    }

    #[test]
    fn is_path_inside_reports_nesting() {
        let root = tempfile::tempdir().expect("tempdir");
        let child = root.path().join("crates").join("agent");
        std::fs::create_dir_all(&child).expect("mkdir");
        assert!(is_path_inside(root.path(), &child));
        assert!(is_path_inside(root.path(), root.path()));
        assert!(!is_path_inside(&child, root.path()));
    }

    /// eve: "derives the sibling package pattern for a nested project path"
    /// (the one-level-deep case).
    #[test]
    fn pattern_for_project_one_level_deep() {
        let root = Path::new("/w");
        assert_eq!(
            workspace_pattern_for_project(root, Path::new("/w/agent")),
            "agent"
        );
    }

    /// eve: "derives the sibling package pattern for a nested project path"
    /// (the nested case).
    #[test]
    fn pattern_for_project_nested() {
        let root = Path::new("/w");
        assert_eq!(
            workspace_pattern_for_project(root, Path::new("/w/crates/agent")),
            "crates/*"
        );
    }

    /// eve: "derives the sibling package pattern for a nested project path"
    /// (the at-root case).
    #[test]
    fn pattern_for_project_at_root() {
        let root = Path::new("/w");
        assert_eq!(workspace_pattern_for_project(root, Path::new("/w")), ".");
    }

    #[test]
    fn single_star_does_not_cross_a_path_segment() {
        assert!(workspace_pattern_claims_relative_path(
            "crates/*",
            "crates/agent"
        ));
        assert!(!workspace_pattern_claims_relative_path(
            "crates/*",
            "crates/nested/agent"
        ));
    }

    #[test]
    fn double_star_crosses_path_segments() {
        assert!(workspace_pattern_claims_relative_path(
            "crates/**",
            "crates/nested/agent"
        ));
    }

    #[test]
    fn dot_pattern_claims_only_the_root() {
        assert!(workspace_pattern_claims_relative_path(".", ""));
        assert!(!workspace_pattern_claims_relative_path(".", "agent"));
    }

    /// eve: "checks whether pattern %j claims %j" (the `it.each` table,
    /// reproduced verbatim).
    #[test]
    fn pattern_claims_relative_path_table() {
        let cases: &[(&str, &str, bool)] = &[
            ("apps/web", "apps/web", true),
            ("./apps/*", "apps/web", true),
            ("apps/*", "apps/web/nested", false),
            ("apps/**", "apps/web/nested", true),
            ("packages/*/fixtures", "packages/eve/fixtures", true),
            ("packages/*/fixtures", "packages/eve/test/fixtures", false),
        ];
        for (pattern, relative_path, expected) in cases {
            assert_eq!(
                workspace_pattern_claims_relative_path(pattern, relative_path),
                *expected,
                "pattern {pattern:?} claims {relative_path:?}"
            );
        }
    }

    /// eve: "applies negative patterns after positive matches".
    #[test]
    fn patterns_claim_project_honours_negation() {
        let patterns = vec!["crates/*".to_string(), "!crates/excluded".to_string()];
        let root = Path::new("/w");
        assert!(workspace_patterns_claim_project(
            &patterns,
            root,
            Path::new("/w/crates/agent")
        ));
        assert!(!workspace_patterns_claim_project(
            &patterns,
            root,
            Path::new("/w/crates/excluded")
        ));
    }

    #[test]
    fn patterns_claim_project_requires_a_positive_match() {
        let patterns = vec!["examples/*".to_string()];
        let root = Path::new("/w");
        assert!(!workspace_patterns_claim_project(
            &patterns,
            root,
            Path::new("/w/crates/agent")
        ));
    }
}
