//! The development model-auth broker `adam dev` hosts (eve's dev control handler serving
//! `handleDevelopmentModelCredentialRequest`, `internal/nitro/host/start-development-server.ts`).
//!
//! The supervisor owns every model credential: the OS keychain entries `/login` writes, the
//! ChatGPT sign-in in the encrypted vault (through the Codex token broker, which prefers the
//! `codex` app-server), and the app's development env files re-read on every request. Each worker
//! generation gets `EVE_DEV=1`, the control-plane origin and a per-session transport secret, and
//! reads the current credential over loopback per model request — so `/login` or a team switch
//! takes effect without restarting a worker. Tokens never reach the supervisor's logs.
//!
//! The same loopback origin is the worker's `EVE_DEV_CONTROL_URL` for the local-dev capability,
//! so it also answers the parent-owned runtime-artifacts suspend/resume routes
//! ([`crate::dev::runtime_artifacts`]) when the supervisor hands it a control.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use adam_model::model_auth::broker_server::{
    BrokerRequest, DevelopmentCredentialSources, HostCredentialSources,
    handle_development_model_credential_request,
};
use adam_model::model_auth::chatgpt::credential_store::{
    ChatGptSessionStorage, SecretChatGptSessionStorage,
};
use adam_model::model_auth::chatgpt::{
    codex_token_broker_over, install_default_codex_token_broker,
};
use adam_model::model_auth::gateway_credential::ModelAuthContext;
use adam_model::model_auth::store::{install_model_secret_store, model_secrets};
use adam_model::model_auth::{
    DEVELOPMENT_CONTROL_URL_ENV, DEVELOPMENT_WORKFLOW_SECRET_ENV, EVE_DEV_ENV_FLAG, ModelAuthEnv,
};
use adam_setup::credentials::{CredentialKeyring, OsKeyring};
use adam_setup::model_auth_store::{
    KeyringModelSecretStore, vault_chatgpt_session_storage, vercel_cli_keyring_reader,
};
use adam_setup::provider_settings::model_connection_environment;
use bytes::Bytes;
use http_body_util::Full;

use crate::dev::runtime_artifacts::RuntimeArtifactsControl;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;

/// A running control plane serving the model-credential route.
pub struct DevModelAuthBroker {
    addr: SocketAddr,
    secret: String,
    accept_task: tokio::task::JoinHandle<()>,
}

impl Drop for DevModelAuthBroker {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

impl DevModelAuthBroker {
    /// The control-plane origin workers read credentials from.
    pub fn control_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// The environment every worker generation needs to reach this broker.
    pub fn worker_env(&self) -> Vec<(String, String)> {
        vec![
            (EVE_DEV_ENV_FLAG.to_string(), "1".to_string()),
            (DEVELOPMENT_CONTROL_URL_ENV.to_string(), self.control_url()),
            (
                DEVELOPMENT_WORKFLOW_SECRET_ENV.to_string(),
                self.secret.clone(),
            ),
        ]
    }

    /// The per-session transport secret workers authenticate with, which also signs the client
    /// addresses the public proxy stamps.
    pub fn secret(&self) -> &str {
        &self.secret
    }

    /// Installs this process's model-auth stores for `app_root` and starts the broker on an
    /// ephemeral loopback port, answering the runtime-artifacts routes through `control`.
    pub async fn start(app_root: &Path, control: RuntimeArtifactsControl) -> anyhow::Result<Self> {
        let keyring: Arc<dyn CredentialKeyring> = Arc::new(OsKeyring);
        install_model_secret_store(Arc::new(KeyringModelSecretStore::new(
            keyring.clone(),
            app_root,
        )));
        let secrets = model_secrets();
        let storage: Arc<dyn ChatGptSessionStorage> =
            match crate::setup_tui_bridge::open_credential_vault(app_root).await {
                Ok(vault) => Arc::new(vault_chatgpt_session_storage(Arc::new(vault))),
                Err(_) => Arc::new(SecretChatGptSessionStorage::new(secrets.clone())),
            };
        let chatgpt = codex_token_broker_over(storage);
        install_default_codex_token_broker(chatgpt.clone());
        let mut base = ModelAuthContext::new(supervisor_env(app_root), secrets);
        base.cli_keyring = Some(vercel_cli_keyring_reader(keyring));
        let sources: Arc<dyn DevelopmentCredentialSources> = Arc::new(HostCredentialSources {
            app_root: PathBuf::from(app_root),
            base,
            chatgpt,
        });
        Self::serve_with_control(sources, adam_oauth::pkce::random_token(32), Some(control)).await
    }

    /// Serves `sources` behind `secret` on an ephemeral loopback port.
    pub async fn serve(
        sources: Arc<dyn DevelopmentCredentialSources>,
        secret: String,
    ) -> anyhow::Result<Self> {
        Self::serve_with_control(sources, secret, None).await
    }

    /// [`Self::serve`], also answering the runtime-artifacts routes through `control`.
    pub async fn serve_with_control(
        sources: Arc<dyn DevelopmentCredentialSources>,
        secret: String,
        control: Option<RuntimeArtifactsControl>,
    ) -> anyhow::Result<Self> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let route_secret = secret.clone();
        let accept_task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let sources = sources.clone();
                let secret = route_secret.clone();
                let control = control.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request| {
                        handle(request, sources.clone(), secret.clone(), control.clone())
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        Ok(Self {
            addr,
            secret,
            accept_task,
        })
    }
}

/// The saved `/login` connection as worker spawn environment (`EVE_MODEL_CONNECTION`, and
/// `EVE_MODEL_KEY_SOURCE` for a key connection). A variable the saved connection leaves unset is
/// not passed, so the supervisor's own environment stands; nothing here is a credential.
pub fn model_connection_worker_env(app_root: &Path) -> Vec<(String, String)> {
    model_connection_environment(app_root)
        .into_iter()
        .flatten()
        .filter_map(|(name, value)| value.map(|value| (name.to_string(), value)))
        .collect()
}

/// The environment the supervisor resolves credentials in: this process's, marked as an `adam
/// dev` host (eve's dev server sets `EVE_DEV ??= "1"` in-process), with `EVE_MODEL_CONNECTION` /
/// `EVE_MODEL_KEY_SOURCE` taken from the connection `/login` saved for the app, re-read on every
/// lookup (eve's development environment loader re-applies them on each reload), so a `/login`
/// takes effect on the next request.
fn supervisor_env(app_root: &Path) -> ModelAuthEnv {
    let process = ModelAuthEnv::process();
    let app_root = app_root.to_path_buf();
    ModelAuthEnv::from_fn(move |name| {
        if name == EVE_DEV_ENV_FLAG {
            return Some(process.get(name).unwrap_or_else(|| "1".to_string()));
        }
        if let Some(saved) = model_connection_environment(&app_root)
            && let Some((_, value)) = saved.into_iter().find(|(key, _)| *key == name)
        {
            return value;
        }
        process.get(name)
    })
}

async fn handle(
    request: hyper::Request<hyper::body::Incoming>,
    sources: Arc<dyn DevelopmentCredentialSources>,
    secret: String,
    control: Option<RuntimeArtifactsControl>,
) -> Result<hyper::Response<Full<Bytes>>, Infallible> {
    let path = request.uri().path().to_string();
    let query = request.uri().query().map(str::to_string);
    if let Some(control) = &control
        && let Some((status, body)) = control
            .handle(request.method().as_str(), &path, query.as_deref())
            .await
    {
        return Ok(json_response(status, body.to_string()));
    }
    let headers = request.headers().clone();
    let header = move |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_string)
    };
    let broker_request = BrokerRequest {
        method: request.method().as_str(),
        path: &path,
        query: query.as_deref(),
        header: &header,
    };
    let (status, body) =
        match handle_development_model_credential_request(&broker_request, &secret, &sources).await
        {
            Some(response) => (response.status, response.body.to_string()),
            None => (404, r#"{"error":"Not found"}"#.to_string()),
        };
    Ok(json_response(status, body))
}

fn json_response(status: u16, body: String) -> hyper::Response<Full<Bytes>> {
    hyper::Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .header("cache-control", "no-store")
        .body(Full::new(Bytes::from(body)))
        .unwrap_or_else(|_| hyper::Response::new(Full::new(Bytes::new())))
}

#[cfg(test)]
mod tests {
    use adam_definitions::BoxFuture;
    use adam_model::model_auth::broker_client::read_development_model_credential;
    use adam_model::model_auth::chatgpt::{ChatGptToken, TokenReason};
    use adam_model::model_auth::store::{MemoryModelSecretStore, ModelKeyProvider, ModelSecrets};
    use adam_model::model_auth::{
        CredentialKind, DevelopmentModelCredential, DevelopmentModelProvider, ModelAuthResult,
    };

    use super::*;

    struct Fixed;

    impl DevelopmentCredentialSources for Fixed {
        fn load_environment(&self) -> ModelAuthContext {
            ModelAuthContext::new(
                ModelAuthEnv::from_map::<&str, &str>([]),
                Arc::new(ModelSecrets::new(Arc::new(MemoryModelSecretStore::new()))),
            )
        }
        fn gateway<'a>(
            &'a self,
            _ctx: &'a ModelAuthContext,
            _rejected: Option<&'a str>,
        ) -> BoxFuture<'a, ModelAuthResult<DevelopmentModelCredential>> {
            Box::pin(async {
                Ok(DevelopmentModelCredential::new(
                    CredentialKind::ApiKey,
                    "gateway-key",
                ))
            })
        }
        fn api_key<'a>(
            &'a self,
            _ctx: &'a ModelAuthContext,
            _provider: ModelKeyProvider,
        ) -> BoxFuture<'a, ModelAuthResult<String>> {
            Box::pin(async { Ok("key".to_string()) })
        }
        fn chatgpt(&self, _reason: TokenReason) -> BoxFuture<'_, ModelAuthResult<ChatGptToken>> {
            Box::pin(async { Ok(ChatGptToken::new("chatgpt-token")) })
        }
    }

    /// eve's development environment loader: the supervisor is a dev host and resolves
    /// credentials against the connection `/login` saved, re-read on every lookup.
    #[tokio::test]
    async fn resolves_against_the_connection_login_saved() {
        let dir = tempfile::tempdir().unwrap();
        let env = supervisor_env(dir.path());
        assert!(env.is_dev());
        adam_setup::provider_settings::write_provider_selection(
            dir.path(),
            adam_setup::provider_settings::ProviderSelection::GatewayKey,
            Some(adam_setup::provider_settings::KeySource::Secret),
        )
        .await
        .unwrap();
        assert_eq!(
            env.get("EVE_MODEL_CONNECTION").as_deref(),
            Some("ai-gateway-key")
        );
        assert_eq!(env.get("EVE_MODEL_KEY_SOURCE").as_deref(), Some("secret"));
        adam_setup::provider_settings::write_provider_selection(
            dir.path(),
            adam_setup::provider_settings::ProviderSelection::ChatGpt,
            None,
        )
        .await
        .unwrap();
        assert_eq!(env.get("EVE_MODEL_CONNECTION").as_deref(), Some("chatgpt"));
        assert_eq!(env.get("EVE_MODEL_KEY_SOURCE"), None);
    }

    /// eve's worker spawn environment carries the connection `/login` saved.
    #[tokio::test]
    async fn passes_the_saved_connection_in_the_worker_spawn_env() {
        let dir = tempfile::tempdir().unwrap();
        assert!(model_connection_worker_env(dir.path()).is_empty());
        adam_setup::provider_settings::write_provider_selection(
            dir.path(),
            adam_setup::provider_settings::ProviderSelection::GatewayKey,
            Some(adam_setup::provider_settings::KeySource::Secret),
        )
        .await
        .unwrap();
        assert_eq!(
            model_connection_worker_env(dir.path()),
            vec![
                (
                    "EVE_MODEL_CONNECTION".to_string(),
                    "ai-gateway-key".to_string()
                ),
                ("EVE_MODEL_KEY_SOURCE".to_string(), "secret".to_string()),
            ]
        );
        adam_setup::provider_settings::write_provider_selection(
            dir.path(),
            adam_setup::provider_settings::ProviderSelection::ChatGpt,
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            model_connection_worker_env(dir.path()),
            vec![("EVE_MODEL_CONNECTION".to_string(), "chatgpt".to_string())]
        );
    }

    #[tokio::test]
    async fn workers_read_credentials_through_the_supervisor_control_plane() {
        let broker = DevModelAuthBroker::serve(Arc::new(Fixed), "secret".into())
            .await
            .unwrap();
        let env = ModelAuthEnv::from_map(broker.worker_env());
        let credential =
            read_development_model_credential(&env, DevelopmentModelProvider::Gateway, None, None)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(credential.token, "gateway-key");
        assert_eq!(credential.kind, CredentialKind::ApiKey);

        let wrong = ModelAuthEnv::from_map([
            ("EVE_DEV", "1".to_string()),
            ("EVE_DEV_CONTROL_URL", broker.control_url()),
            ("EVE_DEV_WORKFLOW_TRANSPORT_SECRET", "wrong".to_string()),
        ]);
        assert!(
            read_development_model_credential(
                &wrong,
                DevelopmentModelProvider::Gateway,
                None,
                None
            )
            .await
            .is_err()
        );
    }

    /// The worker's `EVE_DEV_CONTROL_URL` also carries the runtime-artifacts routes the
    /// local-dev capability suspends and resumes the watcher through.
    #[tokio::test]
    async fn the_control_plane_answers_runtime_artifacts_suspension() {
        use crate::dev::runtime_artifacts::ControlCommand;
        let (control, mut commands) = RuntimeArtifactsControl::channel();
        let broker =
            DevModelAuthBroker::serve_with_control(Arc::new(Fixed), "secret".into(), Some(control))
                .await
                .unwrap();
        tokio::spawn(async move {
            while let Some(command) = commands.recv().await {
                match command {
                    ControlCommand::Suspend { reply, .. } => {
                        let _ = reply.send(());
                    }
                    ControlCommand::Resume { reply, .. } => {
                        let _ = reply.send("generation-0".into());
                    }
                }
            }
        });
        let client = reqwest::Client::new();
        let post = |path: &str| {
            client
                .post(format!("{}{path}?lease=l1", broker.control_url()))
                .send()
        };
        let suspended = post(adam_protocol::routes::EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH)
            .await
            .unwrap();
        assert_eq!(suspended.status(), 200);
        let resumed = post(adam_protocol::routes::EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH)
            .await
            .unwrap();
        assert_eq!(
            resumed.json::<serde_json::Value>().await.unwrap(),
            serde_json::json!({ "revision": "generation-0" })
        );
    }
}
