//! The runtime ingress (`channel/types.ts` `Runtime`, `RunInput`, `RunHandle`).
//!
//! Routes and the subagent tool wrapper only ever talk to the runtime through this trait.
//! `adam-session` implements it on top of the durable workflow engine.

use std::sync::Arc;

use adam_protocol::{
    ActivityObserverConfig, CancelTurnResult, ChannelDeliveryMetadata, ClearSessionResult,
    CompactSessionResult, ConversationContext, GetEventStreamOptions, JsonObject,
    ResetSessionResult, RunMode, RunSessionLimits, SendCommand, SessionAuthContext,
    SessionCallback, SessionCapabilities, SessionCommand, SessionCommandResult, SessionParent,
    SessionSendCommandResult, SessionTraceContext, StreamEvent, UserContent,
};
use async_trait::async_trait;
use futures::stream::BoxStream;

use crate::BoxError;
use crate::adapter::ChannelAdapter;
use crate::instrumentation::ChannelInstrumentationProjection;

/// Live event stream of one session.
pub type EventStream = BoxStream<'static, Result<StreamEvent, BoxError>>;

/// Finite current-fact history with a cursor in original decoded stored-record positions.
/// This observation neither establishes receipt identity nor authorizes session access.
pub struct CurrentHistorySnapshot {
    pub tail_index: i64,
    pub lines: crate::delivery::SessionLineStream,
}

/// The `input` block of a [`RunInput`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RunInputMessage {
    /// Private raw typed answer, separate from the model-facing message.
    pub input_text: Option<String>,
    /// Omitted only when creating a conversation session before its first turn.
    pub message: Option<UserContent>,
    pub context: Option<Vec<String>>,
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    pub output_schema: Option<JsonObject>,
    /// Adapter-owned patch delivered through the first turn hook.
    pub state: Option<JsonObject>,
    /// Client-supplied context strings (`__eveClientContext`).
    pub client_context: Option<Vec<String>>,
}

/// Framework-owned metadata for a protocol-neutral external invocation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalInvocation {
    /// Canonical request digest for optional durable submission deduplication.
    pub request_fingerprint: Option<String>,
    pub continuation_token: String,
    pub owner_key: String,
}

/// Single input shape consumed by [`Runtime::create_session`] for both root runs (started by
/// routes) and delegated child runs (started by the subagent tool wrapper).
#[derive(Clone, Debug)]
pub struct RunInput {
    /// Stable identity of the initial delivery within this logical session.
    pub idempotency_key: Option<String>,
    /// Background task wake timing for this session; absent resolves to `cohort` for schedule
    /// and child sessions and `auto` otherwise.
    pub task_delivery_policy: Option<adam_protocol::TaskDeliveryPolicy>,
    pub adapter: ChannelAdapter,
    /// Framework task that owns this run, when the run is a task executor.
    pub task_id: Option<String>,
    /// Registered channel name for root sessions started from an authored channel route.
    /// Framework runs omit this and use their framework adapter kind directly.
    pub channel_name: Option<String>,
    pub channel_metadata: Option<ChannelInstrumentationProjection>,
    /// Parent conversation classification inherited by a local subagent.
    pub inherited_conversation: Option<ConversationContext>,
    /// Inbound channel operation that created this session.
    pub delivery: Option<ChannelDeliveryMetadata>,
    /// Authenticated caller principal. `None` means the request was accepted with no
    /// credentials.
    pub auth: Option<SessionAuthContext>,
    /// Route-authenticated principal used to classify the conversation. `Some(None)` means the
    /// route ran with no credentials; `None` means no route auth was recorded.
    pub audience_auth: Option<Option<SessionAuthContext>>,
    /// Session-level capabilities. Omitted: every flag is `false`.
    pub capabilities: Option<SessionCapabilities>,
    /// Inbound channel request id used to correlate workflow attributes.
    pub request_id: Option<String>,
    /// Human-readable workflow title for top-level sessions.
    pub title: Option<String>,
    /// Optional caller callback.
    pub callback: Option<SessionCallback>,
    /// Private collector capability and current work lineage.
    pub activity_observer: Option<ActivityObserverConfig>,
    /// Session continuation token for delivery and hook creation. ID-only transports omit it.
    pub continuation_token: Option<String>,
    /// Framework-owned delivery to forward when another run wins the initial continuation-token
    /// claim.
    pub continuation_conflict_command: Option<SendCommand>,
    /// The original (top-level) caller's auth. `None` defaults to `auth`.
    pub initiator_auth: Option<Option<SessionAuthContext>>,
    pub input: RunInputMessage,
    pub mode: RunMode,
    /// Observability correlation only; never grants delegated-session privileges.
    pub conversation_id: Option<String>,
    pub parent: Option<SessionParent>,
    /// Dispatching parent's open trace window.
    pub parent_trace_context: Option<SessionTraceContext>,
    /// Runtime-supplied session limits.
    pub limits: Option<RunSessionLimits>,
    pub external_invocation: Option<ExternalInvocation>,
}

impl RunInput {
    /// A minimal run input: adapter, auth, message, mode. Every other field is unset.
    pub fn new(
        adapter: ChannelAdapter,
        auth: Option<SessionAuthContext>,
        input: RunInputMessage,
        mode: RunMode,
    ) -> Self {
        Self {
            idempotency_key: None,
            task_delivery_policy: None,
            adapter,
            task_id: None,
            channel_name: None,
            channel_metadata: None,
            inherited_conversation: None,
            delivery: None,
            auth,
            audience_auth: None,
            capabilities: None,
            request_id: None,
            title: None,
            callback: None,
            activity_observer: None,
            continuation_token: None,
            continuation_conflict_command: None,
            initiator_auth: None,
            input,
            mode,
            conversation_id: None,
            parent: None,
            parent_trace_context: None,
            limits: None,
            external_invocation: None,
        }
    }

    /// The effective initiator auth (`initiatorAuth ?? auth`).
    pub fn effective_initiator_auth(&self) -> Option<SessionAuthContext> {
        match &self.initiator_auth {
            Some(initiator) => initiator.clone(),
            None => self.auth.clone(),
        }
    }
}

/// Handle returned by [`Runtime::create_session`] once the durable run is accepted.
pub struct RunHandle {
    /// Runtime-owned identifier for this session (the workflow run id).
    pub session_id: String,
    pub events: EventStream,
}

impl std::fmt::Debug for RunHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunHandle")
            .field("session_id", &self.session_id)
            .finish_non_exhaustive()
    }
}

/// The session that currently owns a continuation token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedContinuation {
    pub session_id: String,
}

/// Runtime interface consumed by routes and the subagent tool wrapper.
#[async_trait]
pub trait Runtime: Send + Sync {
    /// Describes eligible static authored tools bound to the actual compiled route.
    async fn describe_authored_tools(
        &self,
        _owner: crate::invoke_tool::AuthoredToolRouteOwner,
    ) -> Result<Vec<crate::invoke_tool::AuthoredToolDescription>, BoxError> {
        Err("This runtime does not support standalone authored tools.".into())
    }
    /// Executes one eligible tool without a conversational model, workflow dispatch or park.
    async fn invoke_authored_tool(
        &self,
        _owner: crate::invoke_tool::AuthoredToolRouteOwner,
        _name: String,
        _input: adam_protocol::JsonValue,
        _options: crate::invoke_tool::InvokeToolOptions,
    ) -> Result<crate::invoke_tool::InvokeToolResult, BoxError> {
        Err("This runtime does not support standalone authored tools.".into())
    }

    /// Reports native atomic publication support; it does not authorize a caller or session.
    fn supports_delivery_publication(&self) -> bool {
        false
    }

    /// Tests the exact pinned session's registered baseline before modern admission.
    async fn has_session_publication_baseline(&self, _session_id: &str) -> Result<bool, BoxError> {
        Ok(false)
    }

    /// Creates accepted work with a mandatory public identity, without fabricating an outcome.
    async fn create_delivery(
        &self,
        _input: RunInput,
    ) -> Result<crate::delivery::AcceptedCommand, BoxError> {
        Err(crate::delivery::DeliveryRuntimeError::UnsupportedProfile.into())
    }

    /// Dispatches to one exact modern session without following a replacement.
    async fn dispatch_delivery_session(
        &self,
        _session_id: &str,
        _command: crate::delivery::DeliveryCommand,
    ) -> Result<crate::delivery::AcceptedCommand, BoxError> {
        Err(crate::delivery::DeliveryRuntimeError::UnsupportedProfile.into())
    }

    /// Dispatches to the actual owner of a channel-local continuation token.
    async fn dispatch_delivery_continuation(
        &self,
        _token: &str,
        _command: crate::delivery::DeliveryCommand,
    ) -> Result<crate::delivery::AcceptedCommand, BoxError> {
        Err(crate::delivery::DeliveryRuntimeError::UnsupportedProfile.into())
    }

    /// Reads complete physical modern lines; legacy offsets are never reinterpreted.
    async fn get_session_lines(
        &self,
        _session_id: &str,
        _options: crate::delivery::SessionLineReadOptions,
    ) -> Result<crate::delivery::SessionLineStream, BoxError> {
        Err(crate::delivery::DeliveryRuntimeError::UnsupportedProfile.into())
    }

    /// Returns the modern line tail, or minus one before its first committed line.
    async fn get_session_line_tail(&self, _session_id: &str) -> Result<i64, BoxError> {
        Err(crate::delivery::DeliveryRuntimeError::UnsupportedProfile.into())
    }

    /// Reads a finite current-fact projection of retained pre-upgrade history from its prefix.
    /// Offsets are decoded stored-record positions, independent of physical byte chunks.
    async fn get_current_history_snapshot(
        &self,
        _session_id: &str,
        _start_index: Option<i64>,
    ) -> Result<CurrentHistorySnapshot, BoxError> {
        Err(crate::delivery::DeliveryRuntimeError::UnsupportedSession.into())
    }

    /// Follows retained history as current facts in original decoded-record positions.
    /// This read path never establishes a modern delivery publication baseline.
    async fn get_current_history_follow(
        &self,
        _session_id: &str,
        _start_index: Option<i64>,
    ) -> Result<crate::delivery::SessionLineStream, BoxError> {
        Err(crate::delivery::DeliveryRuntimeError::UnsupportedSession.into())
    }

    /// Reads one exact committed observation slot without following the tail or selecting a
    /// later record. The namespace is the session's native current or retained-history stream.
    async fn get_session_history_record(
        &self,
        _session_id: &str,
        _position: u64,
    ) -> Result<Option<adam_protocol::JsonValue>, BoxError> {
        Err(crate::delivery::DeliveryRuntimeError::UnsupportedSession.into())
    }

    /// Starts a new run from a flat platform-shape input.
    async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError>;

    /// Dispatches a command to the session owning `continuation_token`.
    async fn dispatch_continuation(
        &self,
        continuation_token: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError>;

    /// Dispatches a command to one exact session id.
    async fn dispatch_session(
        &self,
        session_id: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError>;

    /// Resolves the session that currently owns a continuation token without delivering input or
    /// starting a run.
    async fn resolve_continuation(
        &self,
        continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError>;

    /// Returns a readable stream of lifecycle events for an existing session.
    async fn get_event_stream(
        &self,
        session_id: &str,
        options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError>;

    /// Zero-based index of the last recorded event, or `-1` before the first.
    async fn get_stream_tail_index(&self, session_id: &str) -> Result<i64, BoxError>;

    /// Returns decoded events from a bounded snapshot of durable history. Implementations
    /// capture the raw byte/chunk boundary before decoding; a live stream's chunk index cannot
    /// be used as an event count because NDJSON can span chunks or contain several events.
    /// `start_index` is a raw chunk offset; negative values select recent chunks relative to
    /// that captured boundary. Recent reads may reject malformed framing or excessive content.
    async fn get_event_snapshot(
        &self,
        _session_id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        Err("This runtime does not support bounded event snapshots.".into())
    }
}

/// Error raised when the runtime answers a command with a result of another kind.
#[derive(Debug, thiserror::Error)]
#[error("runtime returned a {actual} result for a {expected} command")]
pub struct CommandResultMismatch {
    pub expected: &'static str,
    pub actual: &'static str,
}

/// Command kind that produced a [`SessionCommandResult`].
pub fn command_result_kind(result: &SessionCommandResult) -> &'static str {
    match result {
        SessionCommandResult::Send(_) => "send",
        SessionCommandResult::Cancel(_) => "cancel",
        SessionCommandResult::Compact(_) => "compact",
        SessionCommandResult::Clear(_) => "clear",
        SessionCommandResult::Reset(_) => "reset",
    }
}

fn expect_send(result: SessionCommandResult) -> Result<SessionSendCommandResult, BoxError> {
    match result {
        SessionCommandResult::Send(r) => Ok(r),
        other => Err(Box::new(CommandResultMismatch {
            expected: "send",
            actual: command_result_kind(&other),
        })),
    }
}

fn expect_cancel(result: SessionCommandResult) -> Result<CancelTurnResult, BoxError> {
    match result {
        SessionCommandResult::Cancel(r) => Ok(r),
        other => Err(Box::new(CommandResultMismatch {
            expected: "cancel",
            actual: command_result_kind(&other),
        })),
    }
}

fn expect_compact(result: SessionCommandResult) -> Result<CompactSessionResult, BoxError> {
    match result {
        SessionCommandResult::Compact(r) => Ok(r),
        other => Err(Box::new(CommandResultMismatch {
            expected: "compact",
            actual: command_result_kind(&other),
        })),
    }
}

fn expect_clear(result: SessionCommandResult) -> Result<ClearSessionResult, BoxError> {
    match result {
        SessionCommandResult::Clear(r) => Ok(r),
        other => Err(Box::new(CommandResultMismatch {
            expected: "clear",
            actual: command_result_kind(&other),
        })),
    }
}

fn expect_reset(result: SessionCommandResult) -> Result<ResetSessionResult, BoxError> {
    match result {
        SessionCommandResult::Reset(r) => Ok(r),
        other => Err(Box::new(CommandResultMismatch {
            expected: "reset",
            actual: command_result_kind(&other),
        })),
    }
}

/// Typed dispatch helpers (`SessionCommandResult<TCommand>` in eve).
#[async_trait]
pub trait RuntimeExt: Runtime {
    async fn send_to_session(
        &self,
        session_id: &str,
        command: SendCommand,
    ) -> Result<SessionSendCommandResult, BoxError> {
        expect_send(
            self.dispatch_session(session_id, SessionCommand::Send(command))
                .await?,
        )
    }
    async fn cancel_session(
        &self,
        session_id: &str,
        command: adam_protocol::CancelCommand,
    ) -> Result<CancelTurnResult, BoxError> {
        expect_cancel(
            self.dispatch_session(session_id, SessionCommand::Cancel(command))
                .await?,
        )
    }
    async fn compact_session(&self, session_id: &str) -> Result<CompactSessionResult, BoxError> {
        expect_compact(
            self.dispatch_session(session_id, SessionCommand::Compact)
                .await?,
        )
    }
    async fn clear_session(&self, session_id: &str) -> Result<ClearSessionResult, BoxError> {
        expect_clear(
            self.dispatch_session(session_id, SessionCommand::Clear)
                .await?,
        )
    }
    async fn reset_session(
        &self,
        session_id: &str,
        reason: Option<String>,
    ) -> Result<ResetSessionResult, BoxError> {
        expect_reset(
            self.dispatch_session(
                session_id,
                SessionCommand::Reset(adam_protocol::ResetCommand { reason }),
            )
            .await?,
        )
    }
    async fn send_to_continuation(
        &self,
        continuation_token: &str,
        command: SendCommand,
    ) -> Result<SessionSendCommandResult, BoxError> {
        expect_send(
            self.dispatch_continuation(continuation_token, SessionCommand::Send(command))
                .await?,
        )
    }
    async fn cancel_continuation(
        &self,
        continuation_token: &str,
        command: adam_protocol::CancelCommand,
    ) -> Result<CancelTurnResult, BoxError> {
        expect_cancel(
            self.dispatch_continuation(continuation_token, SessionCommand::Cancel(command))
                .await?,
        )
    }
    async fn compact_continuation(
        &self,
        continuation_token: &str,
    ) -> Result<CompactSessionResult, BoxError> {
        expect_compact(
            self.dispatch_continuation(continuation_token, SessionCommand::Compact)
                .await?,
        )
    }
    async fn clear_continuation(
        &self,
        continuation_token: &str,
    ) -> Result<ClearSessionResult, BoxError> {
        expect_clear(
            self.dispatch_continuation(continuation_token, SessionCommand::Clear)
                .await?,
        )
    }
    async fn reset_continuation(
        &self,
        continuation_token: &str,
        reason: Option<String>,
    ) -> Result<ResetSessionResult, BoxError> {
        expect_reset(
            self.dispatch_continuation(
                continuation_token,
                SessionCommand::Reset(adam_protocol::ResetCommand { reason }),
            )
            .await?,
        )
    }
}

impl<R: Runtime + ?Sized> RuntimeExt for R {}

/// Shared runtime handle.
pub type SharedRuntime = Arc<dyn Runtime>;
