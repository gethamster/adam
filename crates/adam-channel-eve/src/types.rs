//! Configuration for [`crate::eve_channel`] (`eve-channel/types.ts`).

use std::sync::Arc;

use adam_channel::adapter::{FetchFileContext, FetchFileFn, FetchFileResult};
use adam_channel::audience::AudienceContext;
use adam_channel::define_channel::ChannelEvents;
use adam_channel::forwarded_principal::TrustedForwarders;
use adam_channel::http::ChannelRequest;
use adam_channel::upload_policy::UploadPolicyInput;
use adam_channel_auth::AuthFn;
use adam_definitions::channel::ChannelMethod;
use adam_protocol::{ChannelAudience, SessionAuthContext, TurnPolicy, UserContent};
use futures::future::BoxFuture;

use crate::BoxError;

/// Event-handler channel context exposed by `eve_channel({ events })`: the default eve HTTP
/// channel has no platform-specific state, so handlers receive only continuation routing.
pub type EveEventContext = ();

/// Runtime stream-event handlers supported by `eve_channel({ events })`.
pub type EveChannelEvents = ChannelEvents<EveEventContext>;

/// Allowed origin for [`EveChannelCorsOptions`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EveCorsOrigin {
    Any,
    Null,
    One(String),
    List(Vec<String>),
}

/// `"*"` or a list.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EveCorsList<T> {
    Any,
    List(Vec<T>),
}

/// Higher-level CORS options for the default eve HTTP channel.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EveChannelCorsOptions {
    pub origin: Option<EveCorsOrigin>,
    pub methods: Option<EveCorsList<ChannelMethod>>,
    pub allowed_headers: Option<EveCorsList<String>>,
    pub exposed_headers: Option<EveCorsList<String>>,
    pub credentials: Option<bool>,
    /// Max age in seconds, or `Some(None)` for `false`.
    pub max_age: Option<Option<u64>>,
    /// Preflight response status code. Defaults to 204.
    pub preflight_status: Option<u16>,
}

/// CORS policy for the eve HTTP routes: `Enabled(true)` is fully permissive, `Enabled(false)`
/// leaves CORS untouched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EveChannelCors {
    Enabled(bool),
    Options(EveChannelCorsOptions),
}

/// Low-level eve HTTP handle exposed to `on_message`.
#[derive(Clone, Debug)]
pub struct EveHandle {
    /// Route-auth result for the request; `on_message` chooses session auth by returning `auth`.
    pub caller: Option<SessionAuthContext>,
    pub request: ChannelRequest,
    /// Existing runtime session id for follow-up requests.
    pub session_id: Option<String>,
}

/// Pre-dispatch context passed to `on_message`.
#[derive(Clone, Debug)]
pub struct EveMessageContext {
    pub eve: EveHandle,
}

/// Result of `on_message`: dispatches the inbound message, optionally prepending `context`
/// strings as user messages.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EveMessageResult {
    pub auth: Option<SessionAuthContext>,
    pub context: Option<Vec<String>>,
    /// Server-resolved prior conversation, authorized by the on_message hook.
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    /// Sets the title when creating a workflow or sending its first message after prewarming.
    pub title: Option<String>,
}

/// The `on_message` hook.
pub type OnMessageFn = Arc<
    dyn Fn(EveMessageContext, UserContent) -> BoxFuture<'static, Result<EveMessageResult, BoxError>>
        + Send
        + Sync,
>;

/// Default `on_message` auth projection: returns the caller unchanged.
pub fn default_eve_auth(ctx: &EveMessageContext) -> Option<SessionAuthContext> {
    ctx.eve.caller.clone()
}

/// Conversation audience classification for the eve channel.
#[derive(Clone)]
pub enum EveAudience {
    Constant(ChannelAudience),
    Classifier(Arc<dyn Fn(&AudienceContext) -> ChannelAudience + Send + Sync>),
}

/// Configuration for [`crate::eve_channel`]. Only `auth` is required.
#[derive(Clone)]
pub struct EveChannelInput {
    /// Route auth policy walked in order by `route_auth`. Exhaustion (including the empty list)
    /// rejects with 401; include `none()` last for anonymous traffic.
    pub auth: Vec<AuthFn>,
    /// Require the verified route caller to own the addressed durable session.
    /// Requires the host-provided RouteInvocationRuns extension; defaults to false.
    pub enforce_session_ownership: bool,
    /// Conversation audience classification, fixed when the session is created. Defaults to
    /// `private` for user / service / runtime principals and `unknown` otherwise.
    pub audience: Option<EveAudience>,
    /// Which transport-authenticated callers may assert a forwarded principal, public trace
    /// audience, or remote parent lineage. Omit to reject forwarded principals with 403.
    pub trusted_forwarders: Option<TrustedForwarders>,
    /// Inbound file policy: inline violations reject with 413/415; final resolved violations
    /// become a model-safe note before sandbox staging.
    pub upload_policy: UploadPolicyInput,
    /// Optional native resolver for private file URLs; final bytes still obey upload policy.
    pub fetch_file: Option<FetchFileFn>,
    pub cors: Option<EveChannelCors>,
    /// Policy for follow-up messages that arrive while a turn is active.
    pub turn_policy: Option<TurnPolicy>,
    /// Pre-dispatch hook for inbound messages, after route auth and body parsing.
    pub on_message: Option<OnMessageFn>,
    pub events: EveChannelEvents,
}

impl EveChannelInput {
    pub fn new(auth: Vec<AuthFn>) -> Self {
        Self {
            auth,
            enforce_session_ownership: false,
            audience: None,
            trusted_forwarders: None,
            upload_policy: UploadPolicyInput::Default,
            fetch_file: None,
            cors: None,
            turn_policy: None,
            on_message: None,
            events: EveChannelEvents::default(),
        }
    }
    pub fn enforce_session_ownership(mut self, enforce: bool) -> Self {
        self.enforce_session_ownership = enforce;
        self
    }
    pub fn audience(mut self, audience: ChannelAudience) -> Self {
        self.audience = Some(EveAudience::Constant(audience));
        self
    }
    pub fn audience_classifier<F>(mut self, f: F) -> Self
    where
        F: Fn(&AudienceContext) -> ChannelAudience + Send + Sync + 'static,
    {
        self.audience = Some(EveAudience::Classifier(Arc::new(f)));
        self
    }
    pub fn trusted_forwarders(mut self, forwarders: TrustedForwarders) -> Self {
        self.trusted_forwarders = Some(forwarders);
        self
    }
    pub fn upload_policy(mut self, policy: UploadPolicyInput) -> Self {
        self.upload_policy = policy;
        self
    }
    pub fn fetch_file<F, Fut>(mut self, fetch: F) -> Self
    where
        F: Fn(String, Option<FetchFileContext>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<Option<FetchFileResult>, BoxError>>
            + Send
            + 'static,
    {
        self.fetch_file = Some(Arc::new(move |url, context| Box::pin(fetch(url, context))));
        self
    }
    pub fn cors(mut self, cors: EveChannelCors) -> Self {
        self.cors = Some(cors);
        self
    }
    pub fn turn_policy(mut self, policy: TurnPolicy) -> Self {
        self.turn_policy = Some(policy);
        self
    }
    pub fn on_message<F, Fut>(mut self, f: F) -> Self
    where
        F: Fn(EveMessageContext, UserContent) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<EveMessageResult, BoxError>> + Send + 'static,
    {
        self.on_message = Some(Arc::new(move |ctx, message| Box::pin(f(ctx, message))));
        self
    }
    pub fn events(mut self, events: EveChannelEvents) -> Self {
        self.events = events;
        self
    }
}
