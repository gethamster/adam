//! Read-only access to the Vercel CLI's own login (`internal/model-auth/vercel-cli.ts`). The CLI
//! keeps ownership of its credentials and token rotation; adam never copies its refresh token.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use adam_protocol::JsonValue;
use serde_json::Map;
use sha2::{Digest, Sha256};

use super::{ModelAuthEnv, ModelAuthError, ModelAuthResult};

/// The keychain service the Vercel CLI stores its token under.
pub const VERCEL_CLI_KEYRING_SERVICE: &str = "com.vercel.vercel-cli";

/// Reads one raw keychain entry `(service, account)`; `Err(())` when the keychain is unavailable.
pub type CliKeyringReader = Arc<dyn Fn(&str, &str) -> Result<Option<String>, ()> + Send + Sync>;

/// The CLI's current team and a read-only token.
#[derive(Clone, PartialEq, Eq)]
pub struct VercelCliConnection {
    pub token: String,
    pub team_id: String,
}

impl std::fmt::Debug for VercelCliConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VercelCliConnection")
            .field("team_id", &self.team_id)
            .finish_non_exhaustive()
    }
}

fn read_object(path: &Path) -> Option<Map<String, JsonValue>> {
    let raw = std::fs::read_to_string(path).ok()?;
    if raw.len() > 65_536 {
        return None;
    }
    match serde_json::from_str(&raw).ok()? {
        JsonValue::Object(object) => Some(object),
        _ => None,
    }
}

/// The CLI's data directories, in eve's probe order.
pub fn cli_config_directories(home: &Path, env: &ModelAuthEnv) -> Vec<PathBuf> {
    let base = if cfg!(target_os = "macos") {
        home.join("Library").join("Application Support")
    } else if cfg!(windows) {
        env.non_blank("APPDATA")
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join("AppData").join("Roaming"))
    } else {
        env.non_blank("XDG_DATA_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".local").join("share"))
    };
    vec![
        base.join("com.vercel.cli"),
        home.join(".now"),
        base.join("now"),
    ]
}

fn read_cli_configuration(
    home: &Path,
    env: &ModelAuthEnv,
) -> Option<(PathBuf, Map<String, JsonValue>, String)> {
    for dir in cli_config_directories(home, env) {
        let Some(config) = read_object(&dir.join("config.json")) else {
            continue;
        };
        let team_id = config
            .get("currentTeam")
            .and_then(JsonValue::as_str)
            .filter(|team| !team.is_empty())?
            .to_string();
        return Some((dir, config, team_id));
    }
    None
}

/// `readVercelCliTeam`.
pub fn read_vercel_cli_team(home: &Path, env: &ModelAuthEnv) -> Option<String> {
    read_cli_configuration(home, env).map(|(_, _, team)| team)
}

/// `readVercelCliConnection`: `VERCEL_TOKEN`, else the CLI's file or keychain credential for its
/// current team. A CLI without a team selection yields nothing rather than a guess.
pub fn read_vercel_cli_connection(
    home: &Path,
    env: &ModelAuthEnv,
    keyring: Option<&CliKeyringReader>,
) -> Option<VercelCliConnection> {
    let (dir, config, team_id) = read_cli_configuration(home, env)?;
    if let Some(token) = env.non_blank("VERCEL_TOKEN") {
        return Some(VercelCliConnection { token, team_id });
    }
    let storage = env
        .non_blank("VERCEL_TOKEN_STORAGE")
        .or_else(|| {
            config
                .get("credStorage")
                .and_then(JsonValue::as_str)
                .map(str::to_string)
        })
        .unwrap_or_else(|| "file".to_string());
    let path = dir.join("auth.json");
    let mut auth = None;
    if storage == "file" {
        auth = read_object(&path);
    }
    if auth.is_none() && (storage == "keyring" || storage == "auto") {
        let digest = hex::encode(Sha256::digest(path.to_string_lossy().as_bytes()));
        let name = format!("cli:{}", &digest[..16]);
        match keyring.map(|reader| reader(VERCEL_CLI_KEYRING_SERVICE, &name)) {
            Some(Ok(Some(raw))) if raw.len() <= 65_536 => {
                if let Ok(JsonValue::Object(object)) = serde_json::from_str(&raw) {
                    auth = Some(object);
                }
            }
            Some(Ok(_)) => {}
            Some(Err(())) | None => {
                if storage == "keyring" {
                    return None;
                }
            }
        }
        if auth.is_none() && storage == "auto" {
            auth = read_object(&path);
        }
    }
    let token = auth?
        .get("token")
        .and_then(JsonValue::as_str)
        .filter(|token| !token.is_empty())?
        .to_string();
    Some(VercelCliConnection { token, team_id })
}

/// `refreshVercelCliConnection`: lets the CLI rotate its own token (`vercel whoami`).
pub async fn refresh_vercel_cli_connection() -> ModelAuthResult<()> {
    let expired = || ModelAuthError::message("Vercel CLI access expired. Run /login to reconnect.");
    let mut command = tokio::process::Command::new("vercel");
    command
        .arg("whoami")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let status = tokio::time::timeout(Duration::from_secs(15), command.status())
        .await
        .map_err(|_| expired())?
        .map_err(|_| expired())?;
    status.success().then_some(()).ok_or_else(expired)
}

#[cfg(test)]
mod tests {
    //! Port of `internal/model-auth/vercel-cli.test.ts`.

    use super::*;

    fn fixture(storage: &str) -> PathBuf {
        // Unique per call: two tests building the same storage mode in one millisecond must not
        // share (and remove) each other's home.
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let home = std::env::temp_dir().join(format!(
            "adam-vercel-cli-{}-{storage}-{}-{}",
            std::process::id(),
            super::super::vercel::now_ms(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        ));
        let dir =
            cli_config_directories(&home, &ModelAuthEnv::from_map::<&str, &str>([])).remove(0);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("config.json"),
            serde_json::json!({ "currentTeam": "team_a", "credStorage": storage }).to_string(),
        )
        .unwrap();
        std::fs::write(
            dir.join("auth.json"),
            r#"{"token":"file-token","refreshToken":"never-copy-me"}"#,
        )
        .unwrap();
        home
    }

    fn env() -> ModelAuthEnv {
        ModelAuthEnv::from_map([("VERCEL_TOKEN", "")])
    }

    /// "reads file credentials and returns no refresh token"
    #[test]
    fn reads_file_credentials_and_returns_no_refresh_token() {
        let home = fixture("file");
        let calls = Arc::new(parking_lot::Mutex::new(0));
        let counter = calls.clone();
        let reader: CliKeyringReader = Arc::new(move |_, _| {
            *counter.lock() += 1;
            Ok(None)
        });
        let connection = read_vercel_cli_connection(&home, &env(), Some(&reader)).unwrap();
        assert_eq!(connection.token, "file-token");
        assert_eq!(connection.team_id, "team_a");
        assert_eq!(*calls.lock(), 0);
        let _ = std::fs::remove_dir_all(home);
    }

    /// "reads raw CLI keyring entries in %s mode"
    #[test]
    fn reads_raw_cli_keyring_entries_in_auto_and_keyring_mode() {
        for storage in ["auto", "keyring"] {
            let home = fixture(storage);
            let seen = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let record = seen.clone();
            let reader: CliKeyringReader = Arc::new(move |service, name| {
                record.lock().push((service.to_string(), name.to_string()));
                Ok(Some(
                    r#"{"token":"keyring-token","refreshToken":"never-copy-me"}"#.to_string(),
                ))
            });
            let connection = read_vercel_cli_connection(&home, &env(), Some(&reader)).unwrap();
            assert_eq!(connection.token, "keyring-token");
            let seen = seen.lock();
            assert_eq!(seen[0].0, VERCEL_CLI_KEYRING_SERVICE);
            assert!(seen[0].1.starts_with("cli:") && seen[0].1.len() == 20);
            let _ = std::fs::remove_dir_all(home);
        }
    }

    /// "falls back to file credentials when automatic keyring access is unavailable"
    #[test]
    fn falls_back_to_file_credentials_when_automatic_keyring_access_is_unavailable() {
        let home = fixture("auto");
        let reader: CliKeyringReader = Arc::new(|_, _| Err(()));
        let connection = read_vercel_cli_connection(&home, &env(), Some(&reader)).unwrap();
        assert_eq!(connection.token, "file-token");
        let _ = std::fs::remove_dir_all(home);
    }

    /// "does not guess a team when the CLI has no selection"
    #[test]
    fn does_not_guess_a_team_when_the_cli_has_no_selection() {
        let home = fixture("file");
        let dir = cli_config_directories(&home, &env()).remove(0);
        std::fs::write(dir.join("config.json"), "{}").unwrap();
        assert!(read_vercel_cli_connection(&home, &env(), None).is_none());
        let _ = std::fs::remove_dir_all(home);
    }
}
