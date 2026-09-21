//! Boots the connections + OAuth tier and mounts their framework routes
//! (plan decision 11, the adam-connections report's callback wiring).
//!
//! The per-session [`adam_connections::ConnectionRegistry`] and the tool-authorization factory
//! are installed by `adam-session` itself every turn step (see
//! `adam_session::connection_provider`); this module only owns what has to live at the process
//! boundary: the OAuth broker's encrypted token vault and pending-state table (opened once, under
//! `.adam/`), and the two HTTP routes the connections/OAuth tiers cannot mount themselves because
//! they sit below the session tier that resumes their hooks.

use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use adam_channel::http::{ChannelRequest, ChannelResponse};
use adam_channel::routes::{RouteHandler, RouteHandlerArgs, route_handler};
use adam_connections::callback_route::connection_callback_route_handler;
use adam_oauth::routes::handle_oauth_callback;
use adam_oauth::{OAuthCallbackResponse, PendingStore, TokenVault, VaultKey, open_database};
use adam_session::SessionResumeAuthorizationCallback;
use adam_workflow::Engine;
use http::StatusCode;

type BoxError = adam_definitions::BoxError;

/// Environment variable carrying the OAuth vault's encryption secret. Unset generates one and
/// persists it under `.adam/oauth.secret` so restarts keep decrypting the same vault.
pub const OAUTH_SECRET_ENV: &str = "ADAM_OAUTH_SECRET";

/// The broker's opened stores, held for the deployment's lifetime.
pub struct OAuthState {
    pub vault: Arc<TokenVault>,
    pub pending: Arc<PendingStore>,
}

/// Opens the broker's SQLite database at `<app_root>/.adam/oauth.db`, deriving the vault key from
/// [`OAUTH_SECRET_ENV`] or a generated, persisted key alongside it.
pub async fn open_oauth_store(app_root: &str) -> Result<OAuthState, BoxError> {
    let dir = Path::new(app_root).join(".adam");
    std::fs::create_dir_all(&dir)?;
    let db_path = dir.join("oauth.db");
    let pool = open_database(&db_path.to_string_lossy()).await?;
    let secret = resolve_oauth_secret(&dir)?;
    let vault = Arc::new(TokenVault::new(pool.clone(), VaultKey::derive(&secret)));
    let pending = Arc::new(PendingStore::new(pool));
    Ok(OAuthState { vault, pending })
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
