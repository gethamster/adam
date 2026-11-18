//! Ordinary dynamic definitions, rebuilt before each model call from an immutable session frame.

use std::ops::Deref;
use std::sync::Arc;

use adam_protocol::{ConversationContext, JsonValue, ModelMessage, SessionParent};
use serde::{Deserialize, Serialize};

use crate::context::{CancelToken, SessionAuth};
use crate::sandbox::RuntimeSandboxSession;
use crate::{BoxError, BoxFuture};

pub use crate::dynamic_memo::{DynamicMemo, DynamicMemoAccess, MemoOccurrence, MemoProducer};

// Internal lifecycle coordinates are retained for memory/hook dispatch, not authored resolvers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum DynamicEvent {
    #[serde(rename = "session.started")]
    SessionStarted,
    #[serde(rename = "turn.started")]
    TurnStarted,
    #[serde(rename = "step.started")]
    StepStarted,
}
impl DynamicEvent {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SessionStarted => "session.started",
            Self::TurnStarted => "turn.started",
            Self::StepStarted => "step.started",
        }
    }
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "session.started" => Some(Self::SessionStarted),
            "turn.started" => Some(Self::TurnStarted),
            "step.started" => Some(Self::StepStarted),
            _ => None,
        }
    }
}

pub const DYNAMIC_SENTINEL_KIND: &str = "eve:dynamic";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolveModelRef {
    pub id: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ResolveChannelInfo {
    pub kind: Option<String>,
    pub continuation_token: Option<String>,
    pub metadata: Option<serde_json::Map<String, JsonValue>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolveSessionInfo {
    pub id: String,
    pub auth: SessionAuth,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<SessionParent>,
}

/// The opening turn is stable through tool calls, steering, and pauses.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DynamicTurnFrame {
    pub id: String,
    pub sequence: u64,
    pub status: String,
    pub input: Vec<adam_protocol::MessageReceivedPart>,
}

/// Serializable observations of one committed session position; no callbacks or sandbox handles.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DynamicFrame {
    pub model: Option<ResolveModelRef>,
    pub session: ResolveSessionInfo,
    pub channel: ResolveChannelInfo,
    pub conversation: Option<ConversationContext>,
    pub turn: Option<DynamicTurnFrame>,
    pub now: String,
    pub position: u64,
}

/// Read capabilities supplied by the runtime. Restoration deliberately supplies neither.
pub trait DynamicContextAccess: Send + Sync {
    fn messages(&self) -> BoxFuture<'_, Result<Vec<ModelMessage>, BoxError>>;
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>>;
}

/// One evaluation's immutable frame and scoped memo capability.
#[derive(Clone)]
pub struct DynamicResolveContext {
    pub abort: Option<CancelToken>,
    pub frame: DynamicFrame,
    pub memo: DynamicMemo,
    access: Arc<dyn DynamicContextAccess>,
}
impl DynamicResolveContext {
    pub fn new(
        frame: DynamicFrame,
        memo: DynamicMemo,
        access: Arc<dyn DynamicContextAccess>,
        abort: Option<CancelToken>,
    ) -> Self {
        Self {
            frame,
            memo,
            access,
            abort,
        }
    }
    pub fn messages(&self) -> BoxFuture<'_, Result<Vec<ModelMessage>, BoxError>> {
        self.access.messages()
    }
    pub fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        self.access.get_sandbox()
    }
}
impl Deref for DynamicResolveContext {
    type Target = DynamicFrame;
    fn deref(&self) -> &Self::Target {
        &self.frame
    }
}
impl std::fmt::Debug for DynamicResolveContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicResolveContext")
            .field("session_id", &self.session.id)
            .finish_non_exhaustive()
    }
}

pub type DynamicResolver<R> =
    Arc<dyn Fn(DynamicResolveContext) -> BoxFuture<'static, Result<R, BoxError>> + Send + Sync>;

/// An ordinary function of the current session, evaluated before every model call.
#[derive(Clone)]
pub struct DynamicDefinition<R> {
    pub evaluate: DynamicResolver<R>,
    pub definition_key: crate::DefinitionKey,
    pub rebind_missing_callbacks: bool,
    // Stateless native code classification, never part of a durable capture or wire value.
    pub(crate) native_code_identity: Option<std::any::TypeId>,
    pub(crate) native_result_wrapper: Option<Arc<dyn Fn(R) -> R + Send + Sync>>,
}
impl<R> DynamicDefinition<R> {
    pub fn new(evaluate: DynamicResolver<R>) -> Self {
        Self {
            evaluate,
            definition_key: crate::DefinitionKey::dynamic("dynamic"),
            rebind_missing_callbacks: false,
            native_code_identity: None,
            native_result_wrapper: None,
        }
    }
    /// Classifies a built-in factory's native code without storing callbacks or caller data.
    #[doc(hidden)]
    pub fn with_native_code_identity<T: 'static>(mut self) -> Self {
        self.native_code_identity = Some(std::any::TypeId::of::<T>());
        self
    }
    #[doc(hidden)]
    pub fn has_native_code_identity<T: 'static>(&self) -> bool {
        self.native_code_identity == Some(std::any::TypeId::of::<T>())
    }
    /// Applies the immutable source-owned result wrappers to a native reconstruction.
    #[doc(hidden)]
    pub fn wrap_native_result(&self, result: R) -> R {
        match &self.native_result_wrapper {
            Some(wrap) => wrap(result),
            None => result,
        }
    }
    pub fn with_callback_rebind(mut self) -> Self {
        self.rebind_missing_callbacks = true;
        self
    }
    pub fn with_key_prefix(mut self, prefix: &str) -> Self {
        self.definition_key = crate::DefinitionKey::dynamic(prefix);
        self
    }
}
impl<R> std::fmt::Debug for DynamicDefinition<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicDefinition")
            .field("definition_key", &self.definition_key)
            .finish_non_exhaustive()
    }
}
