//! The environment seam model-auth reads (`process.env` in eve), plus the development env-file
//! overlay the dev broker reloads on every request (`loadDevelopmentEnvironmentFiles` in
//! `cli/dev/environment.ts`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::protocol::EVE_DEV_ENV_FLAG;

/// Environment variable naming the selected model connection (`MODEL_CONNECTION_ENV`).
pub const MODEL_CONNECTION_ENV: &str = adam_definitions::agent::MODEL_CONNECTION_ENV;
/// Where `/login` recorded the selected key's source: `secret` or `environment`.
pub const MODEL_KEY_SOURCE_ENV: &str = "EVE_MODEL_KEY_SOURCE";
/// Overrides the team of a Vercel account connection.
pub const MODEL_TEAM_ENV: &str = "EVE_MODEL_TEAM";
/// Overrides the display name of that team.
pub const MODEL_TEAM_NAME_ENV: &str = "EVE_MODEL_TEAM_NAME";
/// A Vercel OIDC token (`@vercel/oidc`'s environment source).
pub const VERCEL_OIDC_TOKEN_ENV: &str = "VERCEL_OIDC_TOKEN";

/// Development env files, highest precedence first (`DEVELOPMENT_ENV_FILE_NAMES`).
pub const DEVELOPMENT_ENV_FILE_NAMES: [&str; 4] = [
    ".env.development.local",
    ".env.local",
    ".env.development",
    ".env",
];

type Lookup = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// A read-only view of the environment.
#[derive(Clone)]
pub struct ModelAuthEnv {
    lookup: Lookup,
}

impl std::fmt::Debug for ModelAuthEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ModelAuthEnv(..)")
    }
}

impl ModelAuthEnv {
    /// The live process environment.
    pub fn process() -> Self {
        Self::from_fn(|name| std::env::var(name).ok())
    }

    /// A fixed map (tests, snapshots).
    pub fn from_map<K: Into<String>, V: Into<String>>(
        values: impl IntoIterator<Item = (K, V)>,
    ) -> Self {
        let map: BTreeMap<String, String> = values
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect();
        Self::from_fn(move |name| map.get(name).cloned())
    }

    /// Any lookup function.
    pub fn from_fn(lookup: impl Fn(&str) -> Option<String> + Send + Sync + 'static) -> Self {
        Self {
            lookup: Arc::new(lookup),
        }
    }

    /// The raw value of `name`.
    pub fn get(&self, name: &str) -> Option<String> {
        (self.lookup)(name)
    }

    /// The value of `name` when present and non-blank.
    pub fn non_blank(&self, name: &str) -> Option<String> {
        self.get(name).filter(|value| !value.trim().is_empty())
    }

    /// `isEveDevEnvironment`: this process belongs to an `adam dev` session.
    pub fn is_dev(&self) -> bool {
        self.get(EVE_DEV_ENV_FLAG).as_deref() == Some("1")
    }

    /// The user's home directory.
    pub fn home_dir(&self) -> Option<PathBuf> {
        self.non_blank("HOME")
            .or_else(|| self.non_blank("USERPROFILE"))
            .map(PathBuf::from)
    }

    /// This environment overlaid with the app's development env files, read fresh now. Values
    /// present in this environment keep precedence (eve: variables that existed before the first
    /// load keep parent-process precedence); among files the earlier name wins.
    pub fn with_development_env_files(&self, app_root: &Path) -> Self {
        let mut files = BTreeMap::new();
        for name in DEVELOPMENT_ENV_FILE_NAMES.iter().rev() {
            if let Ok(raw) = std::fs::read_to_string(app_root.join(name)) {
                files.extend(parse_dotenv(&raw));
            }
        }
        let base = self.clone();
        Self::from_fn(move |name| base.get(name).or_else(|| files.get(name).cloned()))
    }
}

/// Parses dotenv text: `KEY=VALUE` lines, optional `export `, `#` comments, single/double quotes.
pub fn parse_dotenv(raw: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for line in raw.lines() {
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
        let value = if let Some(inner) = value
            .strip_prefix('"')
            .and_then(|rest| rest.strip_suffix('"'))
        {
            inner.replace("\\n", "\n")
        } else if let Some(inner) = value
            .strip_prefix('\'')
            .and_then(|rest| rest.strip_suffix('\''))
        {
            inner.to_string()
        } else {
            value
                .split_once(" #")
                .map_or(value, |(value, _)| value)
                .trim()
                .to_string()
        };
        out.insert(key.to_string(), value);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_dotenv_lines() {
        let parsed = parse_dotenv(
            "# comment\nA=1\nexport B=\"two words\"\nC='x=y'\nD=plain # trailing\n\nbad line\n",
        );
        assert_eq!(parsed.get("A").map(String::as_str), Some("1"));
        assert_eq!(parsed.get("B").map(String::as_str), Some("two words"));
        assert_eq!(parsed.get("C").map(String::as_str), Some("x=y"));
        assert_eq!(parsed.get("D").map(String::as_str), Some("plain"));
        assert_eq!(parsed.len(), 4);
    }

    #[test]
    fn process_values_outrank_development_files() {
        let dir = std::env::temp_dir().join(format!("adam-model-auth-env-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(".env"), "A=file\nB=env\nC=env\n").unwrap();
        std::fs::write(dir.join(".env.local"), "B=local\n").unwrap();
        let env = ModelAuthEnv::from_map([("A", "process")]).with_development_env_files(&dir);
        assert_eq!(env.get("A").as_deref(), Some("process"));
        assert_eq!(env.get("B").as_deref(), Some("local"));
        assert_eq!(env.get("C").as_deref(), Some("env"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
