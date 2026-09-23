//! Local development environment files (`cli/dev/environment.ts`).
//!
//! `adam build` (like eve's `build`, `dev` and `eval`) reads the application's development env
//! files before it runs. Variables already present in the parent process keep precedence; among
//! the files, the first listed in [`DEVELOPMENT_ENV_FILE_NAMES`] wins.

use std::path::Path;

/// Development environment files, ordered from highest to lowest precedence
/// (eve `DEVELOPMENT_ENV_FILE_NAMES`).
pub const DEVELOPMENT_ENV_FILE_NAMES: [&str; 4] = [
    ".env.development.local",
    ".env.local",
    ".env.development",
    ".env",
];

/// Parses dotenv text the way Node's `util.parseEnv` does for the forms env files use: `KEY=VALUE`
/// lines (an optional `export ` prefix), `#` comments, and single, double or backtick quotes (a
/// double-quoted value expands `\n`). A later duplicate key replaces an earlier one.
pub fn parse_env(text: &str) -> Vec<(String, String)> {
    let mut entries: Vec<(String, String)> = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line);
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if key.is_empty() {
            continue;
        }
        let value = value.trim();
        let value = match value.chars().next() {
            Some(quote @ ('"' | '\'' | '`')) => {
                let inner = &value[1..];
                let inner = inner.rfind(quote).map_or(inner, |end| &inner[..end]);
                if quote == '"' {
                    inner.replace("\\n", "\n")
                } else {
                    inner.to_string()
                }
            }
            _ => value
                .split_once(" #")
                .map_or(value, |(value, _)| value)
                .trim_end()
                .to_string(),
        };
        match entries.iter_mut().find(|(existing, _)| existing == key) {
            Some(entry) => entry.1 = value,
            None => entries.push((key.to_string(), value)),
        }
    }
    entries
}

/// The variables `app_root`'s development env files contribute (eve
/// `loadDevelopmentEnvironmentFiles`): keys `shell_defines` already has are left to the parent
/// process; otherwise the highest-precedence file defining a key wins. Missing files are skipped.
pub fn development_environment(
    app_root: &Path,
    shell_defines: &dyn Fn(&str) -> bool,
) -> Vec<(String, String)> {
    let mut environment: Vec<(String, String)> = Vec::new();
    for name in DEVELOPMENT_ENV_FILE_NAMES {
        let Ok(text) = std::fs::read_to_string(app_root.join(name)) else {
            continue;
        };
        for (key, value) in parse_env(&text) {
            if shell_defines(&key) || environment.iter().any(|(existing, _)| *existing == key) {
                continue;
            }
            environment.push((key, value));
        }
    }
    environment.sort();
    environment
}

/// [`development_environment`] against this process's environment.
pub fn process_development_environment(app_root: &Path) -> Vec<(String, String)> {
    development_environment(app_root, &|key| std::env::var_os(key).is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_quotes_comments_and_exports() {
        assert_eq!(
            parse_env(
                "# comment\nA=1\nexport B=two\nC=\"line\\nbreak\"\nD='raw\\n'\nE=value # note\n\nA=3\n"
            ),
            vec![
                ("A".to_string(), "3".to_string()),
                ("B".to_string(), "two".to_string()),
                ("C".to_string(), "line\nbreak".to_string()),
                ("D".to_string(), "raw\\n".to_string()),
                ("E".to_string(), "value".to_string()),
            ]
        );
    }
}
