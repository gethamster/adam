//! The authenticated subset of Codex's JSONL app-server protocol
//! (`public/models/openai/chatgpt/codex-app-server.ts`): `codex app-server --stdio`, `initialize`,
//! `initialized`, `getAuthStatus { includeToken, refreshToken }`.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use adam_definitions::BoxFuture;
use adam_protocol::JsonValue;
use parking_lot::Mutex;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::oneshot;

use super::auth::{
    extract_codex_account_id_from_token, extract_codex_account_label_from_token,
    read_codex_jwt_expiration_ms,
};
use super::token::{ChatGptToken, is_chatgpt_token_fresh};
use crate::model_auth::{ModelAuthError, ModelAuthResult};

/// Where Codex-owned ChatGPT tokens come from.
pub trait CodexAppServer: Send + Sync {
    /// A fresh token, forcing a refresh when the last one was rejected.
    fn resolve_token(
        &self,
        force_refresh: bool,
        now_ms: u64,
    ) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>>;
    /// Drops the current connection so the next request starts a new app-server.
    fn restart(&self) {}
}

/// One spawned app-server's pipes.
pub struct SpawnedAppServer {
    pub stdin: Box<dyn AsyncWrite + Send + Unpin>,
    pub stdout: Box<dyn AsyncRead + Send + Unpin>,
    /// Stops the process.
    pub kill: Box<dyn FnMut() + Send>,
}

/// Starts `command args...` (`SpawnCodexAppServer`).
pub type SpawnAppServer =
    Arc<dyn Fn(&str, &[&str]) -> std::io::Result<SpawnedAppServer> + Send + Sync>;

/// Spawns a real child process.
pub fn spawn_process() -> SpawnAppServer {
    Arc::new(|command, args| {
        let mut child = tokio::process::Command::new(command)
            .args(args)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| std::io::Error::other("no stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| std::io::Error::other("no stdout"))?;
        let child = Arc::new(Mutex::new(Some(child)));
        Ok(SpawnedAppServer {
            stdin: Box::new(stdin),
            stdout: Box::new(stdout),
            kill: Box::new(move || {
                if let Some(mut child) = child.lock().take() {
                    let _ = child.start_kill();
                }
            }),
        })
    })
}

fn app_server_error(message: impl std::fmt::Display) -> ModelAuthError {
    ModelAuthError::message(format!("Codex app-server is unavailable: {message}"))
}

type Pending = Arc<Mutex<HashMap<u64, oneshot::Sender<Result<JsonValue, ModelAuthError>>>>>;

struct Connection {
    stdin: tokio::sync::Mutex<Box<dyn AsyncWrite + Send + Unpin>>,
    pending: Pending,
    next_id: AtomicU64,
    exited: Arc<AtomicBool>,
    failure: Arc<Mutex<Option<ModelAuthError>>>,
    kill: Mutex<Box<dyn FnMut() + Send>>,
}

impl Connection {
    async fn start(spawn: &SpawnAppServer, command: &str) -> ModelAuthResult<Arc<Connection>> {
        let spawned = spawn(command, &["app-server", "--stdio"]).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                ModelAuthError::CodexBinaryNotFound
            } else {
                app_server_error(error)
            }
        })?;
        let pending: Pending = Arc::default();
        let exited = Arc::new(AtomicBool::new(false));
        let failure: Arc<Mutex<Option<ModelAuthError>>> = Arc::default();
        let connection = Arc::new(Connection {
            stdin: tokio::sync::Mutex::new(spawned.stdin),
            pending: pending.clone(),
            next_id: AtomicU64::new(1),
            exited: exited.clone(),
            failure: failure.clone(),
            kill: Mutex::new(spawned.kill),
        });
        let stdout = spawned.stdout;
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let Ok(value) = serde_json::from_str::<JsonValue>(&line) else {
                    continue;
                };
                let Some(id) = value.get("id").and_then(JsonValue::as_u64) else {
                    continue;
                };
                let Some(sender) = pending.lock().remove(&id) else {
                    continue;
                };
                let outcome = match value.get("error") {
                    Some(error) if !error.is_null() => Err(ModelAuthError::message(
                        error
                            .get("message")
                            .and_then(JsonValue::as_str)
                            .map(str::to_string)
                            .unwrap_or_else(|| {
                                format!(
                                    "Codex app-server request failed ({}).",
                                    error.get("code").cloned().unwrap_or(JsonValue::Null)
                                )
                            }),
                    )),
                    _ => Ok(value.get("result").cloned().unwrap_or(JsonValue::Null)),
                };
                let _ = sender.send(outcome);
            }
            fail(
                &exited,
                &failure,
                &pending,
                app_server_error("Codex app-server exited."),
            );
        });
        let initialized = connection
            .request(
                "initialize",
                json!({
                    "capabilities": null,
                    "clientInfo": { "name": "eve", "title": "eve", "version": env!("CARGO_PKG_VERSION") },
                }),
            )
            .await;
        if let Err(error) = initialized {
            connection.close();
            return Err(error);
        }
        connection
            .write(json!({ "method": "initialized", "params": {} }))
            .await?;
        Ok(connection)
    }

    async fn write(&self, value: JsonValue) -> ModelAuthResult<()> {
        let mut stdin = self.stdin.lock().await;
        let line = format!("{value}\n");
        stdin
            .write_all(line.as_bytes())
            .await
            .map_err(app_server_error)?;
        stdin.flush().await.map_err(app_server_error)
    }

    async fn request(&self, method: &str, params: JsonValue) -> ModelAuthResult<JsonValue> {
        if self.exited.load(Ordering::SeqCst) {
            return Err(self
                .failure
                .lock()
                .clone()
                .unwrap_or_else(|| app_server_error("Codex app-server is not running.")));
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let (sender, receiver) = oneshot::channel();
        self.pending.lock().insert(id, sender);
        if let Err(error) = self
            .write(json!({ "id": id, "method": method, "params": params }))
            .await
        {
            self.pending.lock().remove(&id);
            return Err(error);
        }
        receiver
            .await
            .unwrap_or_else(|_| Err(app_server_error("Codex app-server exited.")))
    }

    fn close(&self) {
        (self.kill.lock())();
        fail(
            &self.exited,
            &self.failure,
            &self.pending,
            app_server_error("Codex app-server connection was restarted."),
        );
    }
}

fn fail(
    exited: &AtomicBool,
    failure: &Mutex<Option<ModelAuthError>>,
    pending: &Pending,
    error: ModelAuthError,
) {
    if exited.swap(true, Ordering::SeqCst) {
        return;
    }
    *failure.lock() = Some(error.clone());
    for (_, sender) in pending.lock().drain() {
        let _ = sender.send(Err(error.clone()));
    }
}

/// `CodexAuthStatus`.
#[derive(Clone, Default)]
struct CodexAuthStatus {
    auth_method: Option<String>,
    auth_token: Option<String>,
}

/// `CodexAppServerClient`.
pub struct CodexAppServerClient {
    command: String,
    spawn: SpawnAppServer,
    connection: tokio::sync::Mutex<Option<Arc<Connection>>>,
}

impl Default for CodexAppServerClient {
    fn default() -> Self {
        Self::new("codex", spawn_process())
    }
}

impl CodexAppServerClient {
    pub fn new(command: impl Into<String>, spawn: SpawnAppServer) -> Self {
        Self {
            command: command.into(),
            spawn,
            connection: tokio::sync::Mutex::new(None),
        }
    }

    async fn get_auth_status(&self, refresh_token: bool) -> ModelAuthResult<CodexAuthStatus> {
        let connection = {
            let mut slot = self.connection.lock().await;
            match slot.as_ref() {
                Some(connection) if !connection.exited.load(Ordering::SeqCst) => connection.clone(),
                _ => {
                    let connection = Connection::start(&self.spawn, &self.command).await?;
                    *slot = Some(connection.clone());
                    connection
                }
            }
        };
        let value = connection
            .request(
                "getAuthStatus",
                json!({ "includeToken": true, "refreshToken": refresh_token }),
            )
            .await?;
        let object = value.as_object().ok_or_else(|| {
            ModelAuthError::message("Codex app-server returned an invalid authentication response.")
        })?;
        let text = |name: &str| {
            object
                .get(name)
                .and_then(JsonValue::as_str)
                .map(str::to_string)
        };
        Ok(CodexAuthStatus {
            auth_method: text("authMethod"),
            auth_token: text("authToken"),
        })
    }
}

fn token_from_codex(token: String) -> ChatGptToken {
    ChatGptToken {
        account_id: extract_codex_account_id_from_token(Some(&token)),
        account_label: extract_codex_account_label_from_token(Some(&token)),
        expires_at: read_codex_jwt_expiration_ms(Some(&token)),
        token,
    }
}

impl CodexAppServer for CodexAppServerClient {
    fn resolve_token(
        &self,
        force_refresh: bool,
        now_ms: u64,
    ) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
        Box::pin(async move {
            let status = self.get_auth_status(force_refresh).await?;
            let (Some("chatgpt"), Some(token)) = (status.auth_method.as_deref(), status.auth_token)
            else {
                return Err(if force_refresh {
                    ModelAuthError::ChatGptSignInRequired
                } else {
                    ModelAuthError::ChatGptSignedOut(
                        "ChatGPT subscription is not signed in to Codex. Run `codex login` or sign in from /login."
                            .into(),
                    )
                });
            };
            let token = token_from_codex(token);
            if !force_refresh && !is_chatgpt_token_fresh(Some(&token), now_ms) {
                let status = self.get_auth_status(true).await?;
                return match (status.auth_method.as_deref(), status.auth_token) {
                    (Some("chatgpt"), Some(token)) => Ok(token_from_codex(token)),
                    _ => Err(ModelAuthError::ChatGptSignInRequired),
                };
            }
            Ok(token)
        })
    }

    fn restart(&self) {
        if let Ok(mut slot) = self.connection.try_lock()
            && let Some(connection) = slot.take()
        {
            connection.close();
        }
    }
}

#[cfg(test)]
mod tests {
    //! Port of `public/models/openai/chatgpt/codex-app-server.test.ts` over in-memory pipes.

    use super::super::auth::create_unsigned_jwt;
    use super::*;

    const NOW: u64 = 1_800_000_000_000;

    type Spawns = Arc<Mutex<Vec<(String, Vec<String>)>>>;

    /// A fake app-server answering `getAuthStatus` from `statuses` in order; records requests.
    fn fake(
        statuses: Vec<JsonValue>,
        requests: Arc<Mutex<Vec<JsonValue>>>,
        spawns: Spawns,
    ) -> SpawnAppServer {
        let statuses = Arc::new(Mutex::new(statuses));
        Arc::new(move |command, args| {
            spawns.lock().push((
                command.to_string(),
                args.iter().map(|a| a.to_string()).collect(),
            ));
            let (client_in, server_in) = tokio::io::duplex(64 * 1024);
            let (server_out, client_out) = tokio::io::duplex(64 * 1024);
            let statuses = statuses.clone();
            let requests = requests.clone();
            tokio::spawn(async move {
                let mut lines = BufReader::new(server_in).lines();
                let mut out = server_out;
                while let Ok(Some(line)) = lines.next_line().await {
                    let value: JsonValue = serde_json::from_str(&line).unwrap();
                    requests.lock().push(value.clone());
                    let Some(id) = value.get("id") else { continue };
                    let result = if value["method"] == "getAuthStatus" {
                        let mut statuses = statuses.lock();
                        if statuses.is_empty() {
                            JsonValue::Null
                        } else {
                            statuses.remove(0)
                        }
                    } else {
                        json!({})
                    };
                    let reply = format!("{}\n", json!({ "id": id, "result": result }));
                    if out.write_all(reply.as_bytes()).await.is_err() {
                        break;
                    }
                }
            });
            Ok(SpawnedAppServer {
                stdin: Box::new(client_in),
                stdout: Box::new(client_out),
                kill: Box::new(|| {}),
            })
        })
    }

    fn jwt(exp_ms: u64) -> String {
        create_unsigned_jwt(&json!({
            "exp": exp_ms / 1000,
            "email": "alice@example.com",
            "chatgpt_account_id": "acct-1",
        }))
    }

    /// "initializes once and resolves an app-server token"
    #[tokio::test]
    async fn initializes_once_and_resolves_an_app_server_token() {
        let requests = Arc::default();
        let spawns = Arc::default();
        let token = jwt(NOW + 3_600_000);
        let client = CodexAppServerClient::new(
            "codex",
            fake(
                vec![json!({ "authMethod": "chatgpt", "authToken": token })],
                Arc::clone(&requests),
                Arc::clone(&spawns),
            ),
        );
        let resolved = client.resolve_token(true, NOW).await.unwrap();
        assert_eq!(resolved.token, token);
        assert_eq!(resolved.account_id.as_deref(), Some("acct-1"));
        assert_eq!(resolved.account_label.as_deref(), Some("alice@example.com"));
        assert_eq!(
            spawns.lock().clone(),
            vec![(
                "codex".to_string(),
                vec!["app-server".to_string(), "--stdio".to_string()]
            )]
        );
        let requests = requests.lock().clone();
        let methods: Vec<&str> = requests
            .iter()
            .map(|r| r["method"].as_str().unwrap())
            .collect();
        assert_eq!(methods, ["initialize", "initialized", "getAuthStatus"]);
        assert_eq!(
            requests[2]["params"],
            json!({ "includeToken": true, "refreshToken": true })
        );
    }

    /// "refreshes an app-server token within five minutes of expiry"
    #[tokio::test]
    async fn refreshes_an_app_server_token_within_five_minutes_of_expiry() {
        let requests = Arc::default();
        let stale = jwt(NOW + 60_000);
        let fresh = jwt(NOW + 3_600_000);
        let client = CodexAppServerClient::new(
            "codex",
            fake(
                vec![
                    json!({ "authMethod": "chatgpt", "authToken": stale }),
                    json!({ "authMethod": "chatgpt", "authToken": fresh }),
                ],
                Arc::clone(&requests),
                Arc::default(),
            ),
        );
        assert_eq!(client.resolve_token(false, NOW).await.unwrap().token, fresh);
        let params: Vec<JsonValue> = requests
            .lock()
            .iter()
            .filter(|r| r["method"] == "getAuthStatus")
            .map(|r| r["params"].clone())
            .collect();
        assert_eq!(
            params,
            [
                json!({ "includeToken": true, "refreshToken": false }),
                json!({ "includeToken": true, "refreshToken": true })
            ]
        );
    }

    /// "distinguishes signed-out and rejected-token states"
    #[tokio::test]
    async fn distinguishes_signed_out_and_rejected_token_states() {
        let client = CodexAppServerClient::new(
            "codex",
            fake(
                vec![json!({ "authMethod": "apikey" }), json!({})],
                Arc::default(),
                Arc::default(),
            ),
        );
        assert!(matches!(
            client.resolve_token(false, NOW).await,
            Err(ModelAuthError::ChatGptSignedOut(_))
        ));
        assert!(matches!(
            client.resolve_token(true, NOW).await,
            Err(ModelAuthError::ChatGptSignInRequired)
        ));
    }

    /// "marks only a missing Codex binary as eligible for fallback"
    #[tokio::test]
    async fn marks_only_a_missing_codex_binary_as_eligible_for_fallback() {
        let client = CodexAppServerClient::new(
            "codex",
            Arc::new(|_, _| Err(std::io::Error::from(std::io::ErrorKind::NotFound))),
        );
        assert!(matches!(
            client.resolve_token(false, NOW).await,
            Err(ModelAuthError::CodexBinaryNotFound)
        ));
        let real = CodexAppServerClient::new("/nonexistent/adam-test-codex", spawn_process());
        assert!(matches!(
            real.resolve_token(false, NOW).await,
            Err(ModelAuthError::CodexBinaryNotFound)
        ));
    }

    /// "preserves other app-server failures as hard errors"
    #[tokio::test]
    async fn preserves_other_app_server_failures_as_hard_errors() {
        let client = CodexAppServerClient::new(
            "codex",
            Arc::new(|_, _| Err(std::io::Error::other("permission denied"))),
        );
        let error = client.resolve_token(false, NOW).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "Codex app-server is unavailable: permission denied"
        );
        assert!(!matches!(error, ModelAuthError::CodexBinaryNotFound));
    }
}
