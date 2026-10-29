//! Boots the connections + OAuth tier and mounts their framework routes
//! (plan decision 11, the adam-connections report's callback wiring).
//!
//! The per-session [`adam_connections::ConnectionRegistry`] and the tool-authorization factory
//! are installed by `adam-session` itself every turn step (see
//! `adam_session::connection_provider`); this module only owns what has to live at the process
//! boundary: the OAuth broker's encrypted token vault and pending-state table (opened once, under
//! `.adam/`), and the two HTTP routes the connections/OAuth tiers cannot mount themselves because
//! they sit below the session tier that resumes their hooks.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::routes::{RouteHandler, RouteHandlerArgs, route_handler};
use adam_connections::callback_route::connection_callback_route_handler;
use adam_model::model_auth::chatgpt::credential_store::{
    CHATGPT_VAULT_PRINCIPAL, CHATGPT_VAULT_SCOPE, ChatGptSessionVault, SealedChatGptSession,
    VaultChatGptSessionStorage,
};
use adam_model::model_auth::chatgpt::{
    codex_token_broker_over, install_default_codex_token_broker,
    installed_default_codex_token_broker,
};
use adam_oauth::routes::handle_oauth_callback;
use adam_oauth::{OAuthCallbackResponse, PendingStore, TokenVault, VaultKey, open_database};
use adam_session::SessionResumeAuthorizationCallback;
use adam_workflow::Engine;
use http::StatusCode;

type BoxError = adam_definitions::BoxError;

/// Environment variable carrying the OAuth vault's encryption secret. Unset generates one and
/// persists it under `.adam/oauth.secret` so restarts keep decrypting the same vault.
pub const OAUTH_SECRET_ENV: &str = "ADAM_OAUTH_SECRET";
/// Optional private state directory outside the immutable application tree.
pub const OAUTH_STATE_DIR_ENV: &str = "ADAM_OAUTH_STATE_DIR";

/// The broker's opened stores, held for the deployment's lifetime.
pub struct OAuthState {
    pub vault: Arc<TokenVault>,
    pub pending: Arc<PendingStore>,
}

/// Opens the broker's SQLite database at `<app_root>/.adam/oauth.db`, deriving the vault key from
/// [`OAUTH_SECRET_ENV`] or a generated, persisted key alongside it. Set
/// [`OAUTH_STATE_DIR_ENV`] to place both files in private installation state instead.
///
/// When [`OAUTH_VAULT_URL_ENV`] is set the host keeps the vault (ADR 0008): every operation is
/// forwarded there and no OAuth file or secret is created under the application root.
pub async fn open_oauth_store(app_root: &str) -> Result<OAuthState, BoxError> {
    if let Some(url) = std::env::var(OAUTH_VAULT_URL_ENV)
        .ok()
        .filter(|v| !v.trim().is_empty())
    {
        return open_remote_oauth_store(&url).await;
    }
    let configured = std::env::var_os(OAUTH_STATE_DIR_ENV).map(PathBuf::from);
    open_oauth_store_at(app_root, configured.as_deref()).await
}

/// The host endpoint that keeps this harness's OAuth state.
pub const OAUTH_VAULT_URL_ENV: &str = "ADAM_OAUTH_VAULT_URL";
/// Bearer credential the host authenticates the harness with.
pub const OAUTH_VAULT_TOKEN_ENV: &str = "ADAM_OAUTH_VAULT_TOKEN";
/// PEM file pinning the host's TLS authority.
pub const OAUTH_VAULT_CA_ENV: &str = "ADAM_OAUTH_VAULT_CA";
/// JSON object of extra headers identifying the harness to the host.
pub const OAUTH_VAULT_HEADERS_ENV: &str = "ADAM_OAUTH_VAULT_HEADERS_JSON";

async fn open_remote_oauth_store(url: &str) -> Result<OAuthState, BoxError> {
    let token = std::env::var(OAUTH_VAULT_TOKEN_ENV)
        .map_err(|_| format!("{OAUTH_VAULT_URL_ENV} requires {OAUTH_VAULT_TOKEN_ENV}"))?;
    let ca = match std::env::var_os(OAUTH_VAULT_CA_ENV) {
        Some(path) => Some(std::fs::read(path)?),
        None => None,
    };
    let headers: Vec<(String, String)> = match std::env::var(OAUTH_VAULT_HEADERS_ENV) {
        Ok(json) => serde_json::from_str::<std::collections::BTreeMap<String, String>>(&json)?
            .into_iter()
            .collect(),
        Err(_) => Vec::new(),
    };
    remote_oauth_state(url, token, headers, ca.as_deref()).await
}

async fn remote_oauth_state(
    url: &str,
    token: String,
    headers: Vec<(String, String)>,
    ca: Option<&[u8]>,
) -> Result<OAuthState, BoxError> {
    let store = adam_oauth::RemoteStore::new(url, token, headers, ca)?;
    Ok(OAuthState {
        vault: Arc::new(TokenVault::remote(store.clone()).await?),
        pending: Arc::new(PendingStore::remote(store).await?),
    })
}

async fn open_oauth_store_at(
    app_root: &str,
    configured: Option<&Path>,
) -> Result<OAuthState, BoxError> {
    let dir = if let Some(dir) = configured {
        private_oauth_directory(app_root, dir)?
    } else {
        let dir = Path::new(app_root).join(".adam");
        std::fs::create_dir_all(&dir)?;
        dir
    };
    let db_path = dir.join("oauth.db");
    let pool = open_database(&db_path.to_string_lossy()).await?;
    let secret = resolve_oauth_secret(&dir)?;
    let vault = Arc::new(TokenVault::new(pool.clone(), VaultKey::derive(&secret)));
    let pending = Arc::new(PendingStore::new(pool));
    Ok(OAuthState { vault, pending })
}

fn private_oauth_directory(app_root: &str, dir: &Path) -> Result<PathBuf, BoxError> {
    if !dir.is_absolute()
        || dir.parent().is_none()
        || dir
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
        || dir.starts_with(Path::new(app_root).canonicalize()?)
    {
        return Err(
            "OAuth state directory must be absolute and outside the application tree".into(),
        );
    }
    for ancestor in dir.ancestors() {
        match std::fs::symlink_metadata(ancestor) {
            Ok(meta) if meta.file_type().is_symlink() || !meta.is_dir() => {
                return Err("OAuth state directory cannot traverse a symlink or file".into());
            }
            Ok(_) => (),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
        let metadata = std::fs::metadata(dir)?;
        if metadata.permissions().mode() & 0o077 != 0
            || metadata.uid() != unsafe { libc::geteuid() }
        {
            return Err("OAuth state directory must be private to its owner".into());
        }
    }
    #[cfg(not(unix))]
    {
        return Err("external OAuth state directories require a Unix deployment".into());
    }
    for name in ["oauth.db", "oauth.secret"] {
        match std::fs::symlink_metadata(dir.join(name)) {
            Ok(meta) if !meta.is_file() => {
                return Err("OAuth state must use regular owned files".into());
            }
            Ok(_) => (),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(error.into()),
        }
    }
    Ok(dir.to_path_buf())
}

/// The ChatGPT sign-in slot of the deployment's credential vault, where `/login` records it.
struct VaultChatGptSession(Arc<TokenVault>);

impl ChatGptSessionVault for VaultChatGptSession {
    fn get(&self) -> adam_definitions::BoxFuture<'_, Result<Option<SealedChatGptSession>, ()>> {
        Box::pin(async move {
            let token = self
                .0
                .get(CHATGPT_VAULT_SCOPE, CHATGPT_VAULT_PRINCIPAL)
                .await
                .map_err(|_| ())?;
            Ok(token.map(|token| SealedChatGptSession {
                access_token: token.access_token,
                refresh_token: token.refresh_token,
                expires_at: token.expires_at,
                account_id: token.provider_subject,
            }))
        })
    }

    fn put<'a>(
        &'a self,
        session: &'a SealedChatGptSession,
    ) -> adam_definitions::BoxFuture<'a, Result<(), ()>> {
        Box::pin(async move {
            let token = adam_oauth::StoredToken {
                authorization_server: None,
                access_token: session.access_token.clone(),
                refresh_token: session.refresh_token.clone(),
                expires_at: session.expires_at,
                scope: None,
                provider_subject: session.account_id.clone(),
                token_type: Some("Bearer".to_string()),
            };
            self.0
                .put(
                    CHATGPT_VAULT_SCOPE,
                    CHATGPT_VAULT_PRINCIPAL,
                    &token,
                    adam_model::model_auth::vercel::now_ms(),
                )
                .await
                .map_err(|_| ())
        })
    }
}

/// The ChatGPT session storage over the deployment's credential vault.
pub fn vault_chatgpt_session_storage(state: &OAuthState) -> VaultChatGptSessionStorage {
    VaultChatGptSessionStorage::new(Arc::new(VaultChatGptSession(state.vault.clone())))
}

/// Installs this process's ChatGPT token broker over the credential vault, so a deployment
/// without `codex` reads (and refreshes, under the cross-process credential lock) the sign-in
/// `/login` stored, as eve's default credential store reads the stored sign-in. A broker already
/// installed in this process (the `adam dev` supervisor's) is kept.
pub fn install_chatgpt_token_broker(state: &OAuthState) {
    if installed_default_codex_token_broker().is_some() {
        return;
    }
    install_default_codex_token_broker(codex_token_broker_over(Arc::new(
        vault_chatgpt_session_storage(state),
    )));
}

fn resolve_oauth_secret(adam_dir: &Path) -> Result<String, BoxError> {
    if let Ok(secret) = std::env::var(OAUTH_SECRET_ENV) {
        let trimmed = secret.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }
    let path = adam_dir.join("oauth.secret");
    if let Ok(existing) = std::fs::read_to_string(&path) {
        let trimmed = existing.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }
    let generated = adam_oauth::pkce::random_token(32);
    std::fs::write(&path, &generated)?;
    Ok(generated)
}

fn to_channel_response(response: OAuthCallbackResponse) -> ChannelResponse {
    let status = StatusCode::from_u16(response.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut out = ChannelResponse::new(status).with_body(response.body.into_bytes());
    for (name, value) in &response.headers {
        out = out.with_header(name, value);
    }
    out
}

/// Mounts [`handle_oauth_callback`] as an `adam-channel` route handler.
pub fn oauth_callback_route_handler(pending: Arc<PendingStore>) -> RouteHandler {
    route_handler(move |request: ChannelRequest, _args: RouteHandlerArgs| {
        let pending = pending.clone();
        async move {
            let query = request.url.query().unwrap_or("").to_string();
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|elapsed| elapsed.as_millis() as u64)
                .unwrap_or_default();
            let response = handle_oauth_callback(&query, &pending, now_ms).await;
            Ok(to_channel_response(response))
        }
    })
}

/// The routing pieces the connections/OAuth tiers contribute to the host's
/// `FrameworkRouteHandlers`: the in-turn connection authorization callback (resumed through the
/// session's durable hook) and the OAuth broker's stable redirect.
pub struct ConnectionRouting {
    /// `GET|POST /eve/v1/connections/:name/callback/:attemptId/:token`.
    pub connection_callback: Option<RouteHandler>,
    /// `GET /eve/v1/oauth/callback`.
    pub oauth_callback: Option<RouteHandler>,
}

pub fn connection_framework_routing(
    engine: Arc<Engine>,
    pending: Arc<PendingStore>,
) -> ConnectionRouting {
    ConnectionRouting {
        connection_callback: Some(connection_callback_route_handler(
            SessionResumeAuthorizationCallback::new(engine),
        )),
        oauth_callback: Some(oauth_callback_route_handler(pending)),
    }
}

/// The broker stores and redirect origin [`broker_authorization`] builds its brokers over,
/// installed once per process by `serve` after [`open_oauth_store`].
struct OAuthRuntime {
    vault: Arc<TokenVault>,
    pending: Arc<PendingStore>,
    public_url: String,
}

static OAUTH_RUNTIME: std::sync::OnceLock<OAuthRuntime> = std::sync::OnceLock::new();

/// Makes the opened broker stores and the deployment's public origin available to
/// [`broker_authorization`]. The first installation wins; later calls are ignored.
pub fn install_oauth_runtime(state: &OAuthState, public_url: impl Into<String>) {
    let _ = OAUTH_RUNTIME.set(OAuthRuntime {
        vault: state.vault.clone(),
        pending: state.pending.clone(),
        public_url: public_url.into(),
    });
}

/// A connection credential held by adam's self-hosted OAuth broker under `scope` (adam's analog
/// of eve's `connect("<connector>")` from `@vercel/connect/eve`).
///
/// eve's `connect()` authorizes through a Vercel Connect connector provisioned ahead of time.
/// adam has no hosted connector directory: the broker discovers the connection server's
/// authorization server (RFC 9728/8414), registers a client dynamically (RFC 7591) and runs the
/// interactive consent flow the first time a user calls one of the connection's tools, storing
/// the grant in the encrypted vault under `scope`. The credential belongs to the end user
/// (eve's default `principalType: "user"`); see [`app_broker_authorization`] for an app-owned one.
pub fn broker_authorization(scope: impl Into<String>) -> Arc<dyn adam_definitions::Authorization> {
    Arc::new(BrokerAuthorization::new(
        scope.into(),
        adam_definitions::CredentialOwner::User,
    ))
}

/// [`broker_authorization`] for an app-owned credential (eve's `connect({ connector,
/// principalType: "app" })`): one grant shared by every caller, stored under `scope`.
pub fn app_broker_authorization(
    scope: impl Into<String>,
) -> Arc<dyn adam_definitions::Authorization> {
    Arc::new(BrokerAuthorization::new(
        scope.into(),
        adam_definitions::CredentialOwner::App,
    ))
}

/// Lazily builds one [`adam_oauth::OAuthBroker`] per connection server URL (the broker's
/// discovery resource), over the process's installed [`OAuthRuntime`].
struct BrokerAuthorization {
    scope: String,
    credential_owner: adam_definitions::CredentialOwner,
    brokers: std::sync::Mutex<std::collections::HashMap<String, Arc<adam_oauth::OAuthBroker>>>,
}

impl BrokerAuthorization {
    fn new(scope: String, credential_owner: adam_definitions::CredentialOwner) -> Self {
        Self {
            scope,
            credential_owner,
            brokers: std::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }

    fn broker_for(
        &self,
        url: &str,
    ) -> Result<Arc<adam_oauth::OAuthBroker>, adam_definitions::ConnectionAuthError> {
        let Some(runtime) = OAUTH_RUNTIME.get() else {
            return Err(adam_definitions::ConnectionAuthError::Other(format!(
                "The OAuth broker for \"{}\" is not available: this process did not open the \
                 OAuth store (it runs under `serve`).",
                self.scope
            )));
        };
        let mut brokers = self
            .brokers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let broker = brokers.entry(url.to_string()).or_insert_with(|| {
            let config =
                adam_oauth::BrokerConfig::new(self.scope.clone(), runtime.public_url.clone())
                    .with_resource(url.to_string())
                    .with_credential_owner(self.credential_owner);
            Arc::new(adam_oauth::OAuthBroker::new(
                config,
                runtime.vault.clone(),
                runtime.pending.clone(),
            ))
        });
        Ok(broker.clone())
    }
}

impl adam_definitions::Authorization for BrokerAuthorization {
    fn credential_owner(&self) -> adam_definitions::CredentialOwner {
        self.credential_owner
    }

    fn get_token(
        &self,
        request: adam_definitions::TokenRequest,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<adam_definitions::TokenResult, adam_definitions::ConnectionAuthError>,
    > {
        Box::pin(async move {
            let broker = self.broker_for(&request.connection.url)?;
            broker.get_token(request).await
        })
    }

    fn evict(
        &self,
        request: adam_definitions::TokenRequest,
    ) -> adam_definitions::BoxFuture<'_, ()> {
        Box::pin(async move {
            if let Ok(broker) = self.broker_for(&request.connection.url) {
                broker.evict(request).await;
            }
        })
    }

    fn interactive(&self) -> Option<&dyn adam_definitions::InteractiveAuthorization> {
        Some(self)
    }
}

impl adam_definitions::InteractiveAuthorization for BrokerAuthorization {
    fn start_authorization(
        &self,
        request: adam_definitions::TokenRequest,
        callback_url: String,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<adam_definitions::StartedAuthorization, adam_definitions::ConnectionAuthError>,
    > {
        Box::pin(async move {
            let broker = self.broker_for(&request.connection.url)?;
            broker.start_authorization(request, callback_url).await
        })
    }

    fn complete_authorization(
        &self,
        request: adam_definitions::CompleteAuthorizationRequest,
    ) -> adam_definitions::BoxFuture<
        '_,
        Result<adam_definitions::TokenResult, adam_definitions::ConnectionAuthError>,
    > {
        Box::pin(async move {
            let broker = self.broker_for(&request.connection.url)?;
            broker.complete_authorization(request).await
        })
    }
}

#[cfg(test)]
mod broker_authorization_tests {
    use super::*;
    use adam_definitions::CredentialOwner;

    #[test]
    fn broker_authorizations_are_interactive_and_carry_their_owner() {
        let user = broker_authorization("linear");
        assert_eq!(user.credential_owner(), CredentialOwner::User);
        assert!(user.interactive().is_some());
        let app = app_broker_authorization("neon");
        assert_eq!(app.credential_owner(), CredentialOwner::App);
    }
}

#[cfg(test)]
mod chatgpt_vault_tests {
    use adam_model::model_auth::chatgpt::credential_store::{
        ChatGptCredentialStore, SessionChatGptCredentialStore,
    };
    use adam_model::model_auth::chatgpt::oauth::ChatGptCredentials;

    use super::*;

    /// `adam serve` reads the ChatGPT sign-in `/login` stored in the credential vault, and a
    /// refresh writes the rotated session back to it.
    #[tokio::test]
    async fn reads_and_rewrites_the_sign_in_login_stored() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let app = root.join("immutable-app");
        std::fs::create_dir(&app).unwrap();
        std::fs::write(app.join("snapshot"), "immutable artifact").unwrap();
        let private = root.join("private-oauth");
        for invalid in [Path::new("relative"), Path::new("/"), app.as_path()] {
            assert!(
                open_oauth_store_at(app.to_str().unwrap(), Some(invalid))
                    .await
                    .is_err()
            );
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::{PermissionsExt, symlink};
            let shared = root.join("shared-oauth");
            std::fs::create_dir(&shared).unwrap();
            std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert!(private_oauth_directory(app.to_str().unwrap(), &shared).is_err());
            let link = root.join("linked-oauth");
            symlink(&shared, &link).unwrap();
            assert!(private_oauth_directory(app.to_str().unwrap(), &link).is_err());
            private_oauth_directory(app.to_str().unwrap(), &private).unwrap();
            let secret_link = private.join("oauth.secret");
            symlink(app.join("snapshot"), &secret_link).unwrap();
            assert!(private_oauth_directory(app.to_str().unwrap(), &private).is_err());
            std::fs::remove_file(secret_link).unwrap();
        }
        let state = open_oauth_store_at(app.to_str().unwrap(), Some(&private))
            .await
            .unwrap();
        let vault = state.vault.clone();
        let now = adam_model::model_auth::vercel::now_ms();
        vault
            .put(
                CHATGPT_VAULT_SCOPE,
                CHATGPT_VAULT_PRINCIPAL,
                &adam_oauth::StoredToken {
                    access_token: "access".into(),
                    refresh_token: Some("refresh".into()),
                    expires_at: Some(now + 3_600_000),
                    provider_subject: Some("acct-1".into()),
                    ..adam_oauth::StoredToken::default()
                },
                now,
            )
            .await
            .unwrap();
        let store =
            SessionChatGptCredentialStore::new(Arc::new(vault_chatgpt_session_storage(&state)));
        let token = store.resolve_token(false, now).await.unwrap();
        assert_eq!(token.token, "access");
        assert_eq!(token.account_id.as_deref(), Some("acct-1"));

        store
            .replace(&ChatGptCredentials {
                access_token: "next".into(),
                refresh_token: "rotated".into(),
                expires_at: now + 7_200_000,
                account_id: Some("acct-1".into()),
                account_label: None,
            })
            .await
            .unwrap();
        let stored = vault
            .get(CHATGPT_VAULT_SCOPE, CHATGPT_VAULT_PRINCIPAL)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.refresh_token.as_deref(), Some("rotated"));
        assert_eq!(stored.access_token, "next");
        let secret = std::fs::read(private.join("oauth.secret")).unwrap();
        let reopened = open_oauth_store_at(app.to_str().unwrap(), Some(&private))
            .await
            .unwrap();
        let retained = reopened
            .vault
            .get(CHATGPT_VAULT_SCOPE, CHATGPT_VAULT_PRINCIPAL)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retained.access_token, "next");
        assert_eq!(retained.refresh_token.as_deref(), Some("rotated"));
        assert_eq!(std::fs::read(private.join("oauth.secret")).unwrap(), secret);
        assert_eq!(
            std::fs::read_to_string(app.join("snapshot")).unwrap(),
            "immutable artifact"
        );
        assert_eq!(std::fs::read_dir(&app).unwrap().count(), 1);
        let legacy = root.join("legacy-app");
        std::fs::create_dir(&legacy).unwrap();
        let _legacy = open_oauth_store_at(legacy.to_str().unwrap(), None)
            .await
            .unwrap();
        assert!(legacy.join(".adam/oauth.db").is_file());
        assert!(legacy.join(".adam/oauth.secret").is_file());
    }
}

#[cfg(test)]
mod remote_vault_tests {
    use super::*;

    #[tokio::test]
    async fn a_host_kept_vault_creates_no_oauth_files_in_the_application() {
        let app = tempfile::tempdir().unwrap();
        let state = remote_oauth_state(
            "https://owner.invalid/internal/agent/oauth/vault",
            "key".into(),
            vec![],
            None,
        )
        .await
        .unwrap();
        assert!(state.vault.is_remote());
        assert!(!app.path().join(".adam").exists());
        assert_eq!(std::fs::read_dir(app.path()).unwrap().count(), 0);
    }
}
