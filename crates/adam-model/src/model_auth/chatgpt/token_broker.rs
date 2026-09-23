//! The ChatGPT subscription token broker and its sign-in state
//! (`public/models/openai/chatgpt/token-broker.ts`).
//!
//! Codex app-server owns the credential whenever the `codex` binary is installed; adam-owned
//! credentials are used only when it is missing. Concurrent requests share one resolution, a
//! forced (rejected-token) refresh queues behind an ordinary one, and a resolved token is cached
//! until it nears expiry.

use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::{Mutex, RwLock};

use super::app_server::{CodexAppServer, CodexAppServerClient};
use super::credential_store::{
    ChatGptCredentialStore, ChatGptSessionStorage, SecretChatGptSessionStorage,
    SessionChatGptCredentialStore,
};
use super::token::{ChatGptToken, NowFn, is_chatgpt_token_fresh, system_now};
use crate::model_auth::store::model_secrets;
use crate::model_auth::{ModelAuthEnv, ModelAuthError, ModelAuthResult};

/// The reportable ChatGPT sign-in state (`ChatGptAuthState`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChatGptAuthState {
    Checking,
    Ready { account_label: Option<String> },
    SignedOut,
    ReauthRequired,
    Unavailable { reason: String },
}

impl ChatGptAuthState {
    /// The wire `kind` (`checking` | `ready` | `signed-out` | `reauth-required` | `unavailable`).
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Checking => "checking",
            Self::Ready { .. } => "ready",
            Self::SignedOut => "signed-out",
            Self::ReauthRequired => "reauth-required",
            Self::Unavailable { .. } => "unavailable",
        }
    }
}

/// Who owns the ChatGPT credential (`ChatGptCredentialOwner`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChatGptCredentialOwner {
    Codex,
    Adam,
}

/// Why a token is requested.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenReason {
    Request,
    Rejected,
}

type TokenFuture = Shared<BoxFuture<'static, ModelAuthResult<ChatGptToken>>>;
type StateFuture = Shared<BoxFuture<'static, ChatGptAuthState>>;

struct BrokerState {
    owner: Option<ChatGptCredentialOwner>,
    current: ChatGptAuthState,
    cached: Option<ChatGptToken>,
    resolution: Option<(bool, u64, TokenFuture)>,
    state_refresh: Option<(u64, StateFuture)>,
    next_id: u64,
}

struct Inner {
    app_server: Arc<dyn CodexAppServer>,
    store: Arc<dyn ChatGptCredentialStore>,
    now: NowFn,
    state: Mutex<BrokerState>,
}

/// `CodexTokenBroker`.
#[derive(Clone)]
pub struct CodexTokenBroker {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for CodexTokenBroker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CodexTokenBroker")
            .field("state", &self.state())
            .finish_non_exhaustive()
    }
}

impl CodexTokenBroker {
    /// `createCodexTokenBroker`.
    pub fn new(
        app_server: Arc<dyn CodexAppServer>,
        store: Arc<dyn ChatGptCredentialStore>,
        now: NowFn,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                app_server,
                store,
                now,
                state: Mutex::new(BrokerState {
                    owner: None,
                    current: ChatGptAuthState::Checking,
                    cached: None,
                    resolution: None,
                    state_refresh: None,
                    next_id: 0,
                }),
            }),
        }
    }

    /// The adam-owned store this broker falls back to when `codex` is missing (eve passes the same
    /// store to both the broker and `ensureChatGptAuth`); a completed adam-owned sign-in replaces
    /// its session.
    pub fn credential_store(&self) -> Arc<dyn ChatGptCredentialStore> {
        self.inner.store.clone()
    }

    /// The current owner, once a resolution has decided it.
    pub fn credential_owner(&self) -> Option<ChatGptCredentialOwner> {
        self.inner.state.lock().owner
    }

    /// The last observed sign-in state.
    pub fn state(&self) -> ChatGptAuthState {
        self.inner.state.lock().current.clone()
    }

    /// A fresh token (`getToken`).
    pub async fn get_token(&self, reason: TokenReason) -> ModelAuthResult<ChatGptToken> {
        Inner::get_token(&self.inner, reason).await
    }

    /// Re-probes the credential at an explicit readiness boundary and reports the state
    /// (`refreshState`). Concurrent callers share one probe.
    pub async fn refresh_state(&self) -> ChatGptAuthState {
        let future = {
            let mut state = self.inner.state.lock();
            if let Some((_, future)) = &state.state_refresh {
                future.clone()
            } else {
                state.next_id += 1;
                let id = state.next_id;
                let inner = self.inner.clone();
                let future = async move {
                    let result = Inner::refresh_auth_state(&inner).await;
                    let mut state = inner.state.lock();
                    if state
                        .state_refresh
                        .as_ref()
                        .is_some_and(|(current, _)| *current == id)
                    {
                        state.state_refresh = None;
                    }
                    result
                }
                .boxed()
                .shared();
                state.state_refresh = Some((id, future.clone()));
                future
            }
        };
        future.await
    }
}

impl Inner {
    async fn refresh_auth_state(inner: &Arc<Inner>) -> ChatGptAuthState {
        let pending = inner
            .state
            .lock()
            .resolution
            .as_ref()
            .map(|(_, _, future)| future.clone());
        if let Some(pending) = pending {
            let _ = pending.await;
        }
        let restart = {
            let mut state = inner.state.lock();
            let restart = match state.owner {
                Some(ChatGptCredentialOwner::Codex) => matches!(
                    state.current,
                    ChatGptAuthState::SignedOut | ChatGptAuthState::ReauthRequired
                ),
                Some(ChatGptCredentialOwner::Adam) => {
                    // Re-probe so a newly installed Codex becomes authoritative without changing
                    // owners in the middle of a request.
                    state.owner = None;
                    false
                }
                None => false,
            };
            state.cached = None;
            restart
        };
        if restart {
            inner.app_server.restart();
        }
        let _ = Inner::get_token(inner, TokenReason::Request).await;
        inner.state.lock().current.clone()
    }

    async fn get_token(inner: &Arc<Inner>, reason: TokenReason) -> ModelAuthResult<ChatGptToken> {
        let forced = reason == TokenReason::Rejected;
        let future = {
            let mut state = inner.state.lock();
            if !forced && is_chatgpt_token_fresh(state.cached.as_ref(), (inner.now)()) {
                return Ok(state.cached.clone().expect("a fresh token is cached"));
            }
            if let Some((resolution_forced, _, future)) = &state.resolution
                && (!forced || *resolution_forced)
            {
                future.clone()
            } else {
                let pending = state
                    .resolution
                    .as_ref()
                    .map(|(_, _, future)| future.clone());
                state.next_id += 1;
                let id = state.next_id;
                let task_inner = inner.clone();
                let future = async move {
                    if let Some(pending) = pending {
                        let _ = pending.await;
                    }
                    let result = Inner::resolve_token(&task_inner, forced).await;
                    let mut state = task_inner.state.lock();
                    if state
                        .resolution
                        .as_ref()
                        .is_some_and(|(_, current, _)| *current == id)
                    {
                        state.resolution = None;
                    }
                    result
                }
                .boxed()
                .shared();
                state.resolution = Some((forced, id, future.clone()));
                future
            }
        };
        future.await
    }

    async fn resolve_token(
        inner: &Arc<Inner>,
        force_refresh: bool,
    ) -> ModelAuthResult<ChatGptToken> {
        let now = (inner.now)();
        let owner = inner.state.lock().owner;
        let result = if owner == Some(ChatGptCredentialOwner::Adam) {
            inner.store.resolve_token(force_refresh, now).await
        } else {
            match inner.app_server.resolve_token(force_refresh, now).await {
                Ok(token) => {
                    inner.state.lock().owner = Some(ChatGptCredentialOwner::Codex);
                    Ok(token)
                }
                Err(ModelAuthError::CodexBinaryNotFound) => {
                    inner.state.lock().owner = Some(ChatGptCredentialOwner::Adam);
                    inner.store.resolve_token(force_refresh, now).await
                }
                Err(error) => {
                    inner
                        .state
                        .lock()
                        .owner
                        .get_or_insert(ChatGptCredentialOwner::Codex);
                    Err(error)
                }
            }
        };
        let mut state = inner.state.lock();
        match &result {
            Ok(token) => {
                state.cached = Some(token.clone());
                state.current = ChatGptAuthState::Ready {
                    account_label: token.account_label.clone(),
                };
            }
            Err(error) => {
                state.cached = None;
                state.current = match error {
                    ModelAuthError::ChatGptSignInRequired => ChatGptAuthState::ReauthRequired,
                    ModelAuthError::ChatGptSignedOut(_) => ChatGptAuthState::SignedOut,
                    other => ChatGptAuthState::Unavailable {
                        reason: other.to_string(),
                    },
                };
            }
        }
        result
    }
}

static DEFAULT_BROKER: LazyLock<RwLock<Option<CodexTokenBroker>>> =
    LazyLock::new(|| RwLock::new(None));

/// Installs the process-wide broker (the `adam dev` supervisor installs one over adam's vault).
pub fn install_default_codex_token_broker(broker: CodexTokenBroker) {
    *DEFAULT_BROKER.write() = Some(broker);
}

/// `getDefaultCodexTokenBroker`: the installed broker, or one over Codex app-server and eve's
/// secret layout in the installed secret store.
pub fn default_codex_token_broker() -> CodexTokenBroker {
    if let Some(broker) = DEFAULT_BROKER.read().clone() {
        return broker;
    }
    let mut slot = DEFAULT_BROKER.write();
    slot.get_or_insert_with(|| {
        codex_token_broker_over(Arc::new(SecretChatGptSessionStorage::new(model_secrets())))
    })
    .clone()
}

/// The broker a host process installed, if any (the `adam dev` supervisor and `adam serve`
/// install one over adam's credential vault).
pub fn installed_default_codex_token_broker() -> Option<CodexTokenBroker> {
    DEFAULT_BROKER.read().clone()
}

/// A production broker: Codex app-server first, else the adam-owned session in `storage`,
/// refreshed under the cross-process credential lock in this user's adam home directory.
pub fn codex_token_broker_over(storage: Arc<dyn ChatGptSessionStorage>) -> CodexTokenBroker {
    let home = ModelAuthEnv::process().home_dir();
    CodexTokenBroker::new(
        Arc::new(CodexAppServerClient::default()),
        Arc::new(SessionChatGptCredentialStore::new(storage).with_home_lock(home.as_deref())),
        system_now(),
    )
}

#[cfg(test)]
mod tests {
    //! Port of `public/models/openai/chatgpt/token-broker.test.ts`.

    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use adam_definitions::BoxFuture as DefBoxFuture;
    use tokio::sync::Notify;

    use super::super::credential_store::ChatGptStoredCredentials;
    use super::super::oauth::ChatGptCredentials;
    use super::*;

    type Resolve = Arc<
        dyn Fn(bool, usize) -> DefBoxFuture<'static, ModelAuthResult<ChatGptToken>> + Send + Sync,
    >;

    struct FakeAppServer {
        resolve: Resolve,
        calls: AtomicUsize,
        forced: Mutex<Vec<bool>>,
        restarts: AtomicUsize,
    }

    impl FakeAppServer {
        fn new(resolve: Resolve) -> Arc<Self> {
            Arc::new(Self {
                resolve,
                calls: AtomicUsize::new(0),
                forced: Mutex::new(Vec::new()),
                restarts: AtomicUsize::new(0),
            })
        }
    }

    impl CodexAppServer for FakeAppServer {
        fn resolve_token(
            &self,
            force: bool,
            _now: u64,
        ) -> DefBoxFuture<'_, ModelAuthResult<ChatGptToken>> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            self.forced.lock().push(force);
            (self.resolve)(force, call)
        }
        fn restart(&self) {
            self.restarts.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct FakeStore {
        calls: AtomicUsize,
    }

    impl ChatGptCredentialStore for FakeStore {
        fn read(&self) -> DefBoxFuture<'_, ModelAuthResult<Option<ChatGptStoredCredentials>>> {
            Box::pin(async { Ok(None) })
        }
        fn resolve_token(
            &self,
            _force: bool,
            _now: u64,
        ) -> DefBoxFuture<'_, ModelAuthResult<ChatGptToken>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(adam_token()) })
        }
        fn replace<'a>(
            &'a self,
            _: &'a ChatGptCredentials,
        ) -> DefBoxFuture<'a, ModelAuthResult<()>> {
            Box::pin(async { Err(ModelAuthError::message("Unexpected credential update.")) })
        }
    }

    fn codex_token() -> ChatGptToken {
        ChatGptToken::new("codex-token")
    }

    fn adam_token() -> ChatGptToken {
        ChatGptToken {
            token: "adam-token".into(),
            expires_at: Some(2_000_000_000_000),
            account_id: Some("acct-1".into()),
            account_label: Some("alice@example.com".into()),
        }
    }

    fn store() -> Arc<FakeStore> {
        Arc::new(FakeStore {
            calls: AtomicUsize::new(0),
        })
    }

    fn ok(token: ChatGptToken) -> Resolve {
        Arc::new(move |_, _| {
            let token = token.clone();
            Box::pin(async move { Ok(token) })
        })
    }

    fn err(error: ModelAuthError) -> Resolve {
        Arc::new(move |_, _| {
            let error = error.clone();
            Box::pin(async move { Err(error) })
        })
    }

    fn broker(app: Arc<FakeAppServer>, store: Arc<FakeStore>) -> CodexTokenBroker {
        CodexTokenBroker::new(app, store, Arc::new(|| 1_800_000_000_000))
    }

    /// "prefers Codex and leaves eve credentials untouched"
    #[tokio::test]
    async fn prefers_codex_and_leaves_eve_credentials_untouched() {
        let app = FakeAppServer::new(ok(codex_token()));
        let store = store();
        let broker = broker(app.clone(), store.clone());
        assert_eq!(
            broker.get_token(TokenReason::Request).await.unwrap(),
            codex_token()
        );
        assert_eq!(app.calls.load(Ordering::SeqCst), 1);
        assert_eq!(store.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            broker.credential_owner(),
            Some(ChatGptCredentialOwner::Codex)
        );
    }

    /// "falls back to eve only when the Codex binary is not found"
    #[tokio::test]
    async fn falls_back_to_eve_only_when_the_codex_binary_is_not_found() {
        let app = FakeAppServer::new(err(ModelAuthError::CodexBinaryNotFound));
        let store = store();
        let broker = broker(app, store.clone());
        assert_eq!(
            broker.get_token(TokenReason::Request).await.unwrap(),
            adam_token()
        );
        assert_eq!(store.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            broker.state(),
            ChatGptAuthState::Ready {
                account_label: Some("alice@example.com".into())
            }
        );
        assert_eq!(
            broker.credential_owner(),
            Some(ChatGptCredentialOwner::Adam)
        );
    }

    /// "does not hide other app-server failures behind eve credentials"
    #[tokio::test]
    async fn does_not_hide_other_app_server_failures_behind_eve_credentials() {
        let app = FakeAppServer::new(err(ModelAuthError::message("Codex protocol failed")));
        let store = store();
        let broker = broker(app, store.clone());
        let error = broker.get_token(TokenReason::Request).await.unwrap_err();
        assert_eq!(error.to_string(), "Codex protocol failed");
        assert_eq!(store.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            broker.credential_owner(),
            Some(ChatGptCredentialOwner::Codex)
        );
        assert_eq!(
            broker.state(),
            ChatGptAuthState::Unavailable {
                reason: "Codex protocol failed".into()
            }
        );
    }

    /// "keeps eve ownership until an explicit state refresh re-probes Codex"
    #[tokio::test]
    async fn keeps_eve_ownership_until_an_explicit_state_refresh_re_probes_codex() {
        let available = Arc::new(AtomicBool::new(false));
        let flag = available.clone();
        let app = FakeAppServer::new(Arc::new(move |_, _| {
            let available = flag.load(Ordering::SeqCst);
            Box::pin(async move {
                if available {
                    Ok(codex_token())
                } else {
                    Err(ModelAuthError::CodexBinaryNotFound)
                }
            })
        }));
        let store = store();
        let broker = broker(app.clone(), store.clone());
        assert_eq!(
            broker.get_token(TokenReason::Request).await.unwrap(),
            adam_token()
        );
        broker.get_token(TokenReason::Request).await.unwrap();
        assert_eq!(app.calls.load(Ordering::SeqCst), 1);

        available.store(true, Ordering::SeqCst);
        assert_eq!(
            broker.refresh_state().await,
            ChatGptAuthState::Ready {
                account_label: None
            }
        );
        assert_eq!(
            broker.get_token(TokenReason::Request).await.unwrap(),
            codex_token()
        );
        assert_eq!(app.calls.load(Ordering::SeqCst), 2);
        assert_eq!(store.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            broker.credential_owner(),
            Some(ChatGptCredentialOwner::Codex)
        );
    }

    /// "caches fresh resolved tokens"
    #[tokio::test]
    async fn caches_fresh_resolved_tokens() {
        let app = FakeAppServer::new(ok(codex_token()));
        let broker = broker(app.clone(), store());
        broker.get_token(TokenReason::Request).await.unwrap();
        broker.get_token(TokenReason::Request).await.unwrap();
        assert_eq!(app.calls.load(Ordering::SeqCst), 1);
    }

    /// "coalesces concurrent rejected-token resolutions"
    #[tokio::test]
    async fn coalesces_concurrent_rejected_token_resolutions() {
        let gate = Arc::new(Notify::new());
        let wait = gate.clone();
        let app = FakeAppServer::new(Arc::new(move |_, _| {
            let wait = wait.clone();
            Box::pin(async move {
                wait.notified().await;
                Ok(codex_token())
            })
        }));
        let broker = broker(app.clone(), store());
        let first = broker.get_token(TokenReason::Rejected);
        let second = broker.get_token(TokenReason::Rejected);
        let release = async {
            while app.calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            gate.notify_one();
        };
        let (first, second, ()) = tokio::join!(first, second, release);
        assert_eq!(first.unwrap(), codex_token());
        assert_eq!(second.unwrap(), codex_token());
        assert_eq!(app.calls.load(Ordering::SeqCst), 1);
    }

    /// "queues a forced refresh behind an ordinary resolution"
    #[tokio::test]
    async fn queues_a_forced_refresh_behind_an_ordinary_resolution() {
        let gate = Arc::new(Notify::new());
        let wait = gate.clone();
        let app = FakeAppServer::new(Arc::new(move |_, call| {
            let wait = wait.clone();
            Box::pin(async move {
                if call == 0 {
                    wait.notified().await;
                    Ok(codex_token())
                } else {
                    Ok(ChatGptToken::new("refreshed-token"))
                }
            })
        }));
        let broker = broker(app.clone(), store());
        let first = broker.get_token(TokenReason::Request);
        let second = broker.get_token(TokenReason::Rejected);
        let release = async {
            while app.calls.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            gate.notify_one();
        };
        let (first, second, ()) = tokio::join!(first, second, release);
        assert_eq!(first.unwrap(), codex_token());
        assert_eq!(second.unwrap().token, "refreshed-token");
        assert!(app.forced.lock()[1]);
    }

    /// "coalesces state refreshes before restarting a signed-out app-server"
    #[tokio::test]
    async fn coalesces_state_refreshes_before_restarting_a_signed_out_app_server() {
        let gate = Arc::new(Notify::new());
        let wait = gate.clone();
        let app = FakeAppServer::new(Arc::new(move |_, call| {
            let wait = wait.clone();
            Box::pin(async move {
                if call > 0 {
                    wait.notified().await;
                }
                Err(ModelAuthError::ChatGptSignedOut("signed out".into()))
            })
        }));
        let broker = broker(app.clone(), store());
        assert_eq!(broker.refresh_state().await, ChatGptAuthState::SignedOut);

        let first = broker.refresh_state();
        let second = broker.refresh_state();
        let release = async {
            while app.calls.load(Ordering::SeqCst) < 2 {
                tokio::task::yield_now().await;
            }
            gate.notify_one();
        };
        let (first, second, ()) = tokio::join!(first, second, release);
        assert_eq!(
            (first, second),
            (ChatGptAuthState::SignedOut, ChatGptAuthState::SignedOut)
        );
        assert_eq!(app.restarts.load(Ordering::SeqCst), 1);
        assert_eq!(app.calls.load(Ordering::SeqCst), 2);
    }

    /// "maps source reauthentication errors into broker state"
    #[tokio::test]
    async fn maps_source_reauthentication_errors_into_broker_state() {
        let app = FakeAppServer::new(err(ModelAuthError::ChatGptSignInRequired));
        let broker = broker(app, store());
        assert!(matches!(
            broker.get_token(TokenReason::Rejected).await,
            Err(ModelAuthError::ChatGptSignInRequired)
        ));
        assert_eq!(broker.state(), ChatGptAuthState::ReauthRequired);
    }
}
