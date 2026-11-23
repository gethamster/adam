//! UIMessage-compatible eve message projection types (`client/message-reducer-types.ts`).

#[path = "message_call_work.rs"]
mod call_work;
pub(crate) use call_work::CallWork;

use adam_protocol::connection::ConnectionAuthorizationChallenge;
use adam_protocol::input::{InputRequestKind, InputResponse};
use adam_protocol::message::AuthorizationOutcome;

/// UIMessage-compatible eve message projection for chat and agent UIs.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct EveMessageData {
    pub messages: Vec<EveMessage>,
    pub(crate) call_work: CallWork,
}

impl EveMessageData {
    /// Restores a rendered snapshot without inferring live call ownership from its contents.
    /// Use `Default` or the reducer's `initial()` for a new view. Preserve the complete
    /// reducer value or replay typed server events when resuming live call lifecycle state.
    /// This replaces external `EveMessageData { messages }` struct literals now that the
    /// reducer keeps private lifecycle facts alongside the public message projection.
    pub fn from_messages(messages: Vec<EveMessage>) -> Self {
        Self {
            messages,
            ..Self::default()
        }
    }
}

/// eve-owned message shape that follows the AI SDK `UIMessage` convention.
#[derive(Clone, Debug, PartialEq)]
pub struct EveMessage {
    pub id: String,
    pub metadata: EveMessageMetadata,
    pub parts: Vec<EveMessagePart>,
    pub role: MessageRole,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageRole {
    Assistant,
    User,
}

/// This message's own lifecycle status, distinct from session-level status.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageStatus {
    Complete,
    Failed,
    Streaming,
    Submitted,
}

/// Per-message metadata attached by the default projection.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct EveMessageMetadata {
    pub optimistic: bool,
    pub result: Option<serde_json::Value>,
    pub status: Option<MessageStatus>,
    pub turn_id: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunState {
    Done,
    Streaming,
}

/// One renderable part of an [`EveMessage`], discriminated by kind.
#[derive(Clone, Debug, PartialEq)]
pub enum EveMessagePart {
    Text {
        text: String,
        state: Option<RunState>,
        step_index: Option<u64>,
    },
    Reasoning {
        text: String,
        state: Option<RunState>,
        step_index: Option<u64>,
    },
    File {
        filename: Option<String>,
        media_type: String,
        size: Option<u64>,
        url: Option<String>,
        step_index: Option<u64>,
    },
    StepStart,
    Authorization(EveAuthorizationPart),
    DynamicTool(EveDynamicToolPart),
}

/// User-facing authorization challenge projected from an `authorization.required` stream event.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct EveAuthorizationChallenge {
    pub display_name: Option<String>,
    pub expires_at: Option<String>,
    pub instructions: Option<String>,
    pub url: Option<String>,
    pub user_code: Option<String>,
}

impl From<ConnectionAuthorizationChallenge> for EveAuthorizationChallenge {
    fn from(value: ConnectionAuthorizationChallenge) -> Self {
        Self {
            display_name: value.display_name,
            expires_at: value.expires_at,
            instructions: value.instructions,
            url: value.url,
            user_code: value.user_code,
        }
    }
}

/// Outcome of a completed user authorization flow.
pub type EveAuthorizationOutcome = AuthorizationOutcome;

/// An authorization prompt or result.
#[derive(Clone, Debug, PartialEq)]
pub struct EveAuthorizationPart {
    /// Exact native attempt, absent only for unidentified event history.
    pub attempt_id: Option<String>,
    /// Original publication sequence, retained with turn_id for settlement matching.
    pub sequence: u64,
    pub authorization: Option<EveAuthorizationChallenge>,
    pub description: String,
    pub display_name: String,
    pub name: String,
    pub step_index: u64,
    pub turn_id: String,
    pub state: AuthorizationPartState,
}

#[derive(Clone, Debug, PartialEq)]
pub enum AuthorizationPartState {
    Required,
    Completed {
        outcome: EveAuthorizationOutcome,
        reason: Option<String>,
    },
}

/// Approval sub-state carried on a [`EveDynamicToolPart`].
#[derive(Clone, Debug, PartialEq)]
pub struct ToolApproval {
    pub id: String,
    pub approved: Option<bool>,
    pub reason: Option<String>,
    pub is_automatic: Option<bool>,
}

/// A tool-call part of an assistant message, following the AI SDK `dynamic-tool` convention.
#[derive(Clone, Debug, PartialEq)]
pub struct EveDynamicToolPart {
    /// Child observations are keyed by this parent plus the unmodified call ID.
    pub parent_call_id: Option<String>,
    pub step_index: Option<u64>,
    pub tool_call_id: String,
    pub tool_metadata: Option<EveMessageToolMetadata>,
    pub tool_name: String,
    pub state: ToolPartState,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ToolPartState {
    /// Accumulated raw tool input, which may be incomplete JSON.
    InputStreaming {
        input_text: String,
    },
    InputAvailable {
        input: serde_json::Value,
    },
    ApprovalRequested {
        input: serde_json::Value,
        approval: ToolApproval,
    },
    ApprovalResponded {
        input: serde_json::Value,
        approval: ToolApproval,
    },
    /// Preliminary generator output sets `partial: true`; the terminal result clears it.
    OutputAvailable {
        input: Option<serde_json::Value>,
        output: serde_json::Value,
        approval: Option<ToolApproval>,
        partial: bool,
    },
    OutputError {
        input: Option<serde_json::Value>,
        error_text: String,
        approval: Option<ToolApproval>,
    },
    OutputDenied {
        input: serde_json::Value,
        approval: ToolApproval,
    },
}

impl EveDynamicToolPart {
    pub fn input(&self) -> Option<&serde_json::Value> {
        match &self.state {
            ToolPartState::InputStreaming { .. } => None,
            ToolPartState::InputAvailable { input }
            | ToolPartState::ApprovalRequested { input, .. }
            | ToolPartState::ApprovalResponded { input, .. }
            | ToolPartState::OutputDenied { input, .. } => Some(input),
            ToolPartState::OutputAvailable { input, .. }
            | ToolPartState::OutputError { input, .. } => input.as_ref(),
        }
    }

    pub fn approval(&self) -> Option<&ToolApproval> {
        match &self.state {
            ToolPartState::ApprovalRequested { approval, .. }
            | ToolPartState::ApprovalResponded { approval, .. }
            | ToolPartState::OutputDenied { approval, .. } => Some(approval),
            ToolPartState::OutputAvailable { approval, .. }
            | ToolPartState::OutputError { approval, .. } => approval.as_ref(),
            _ => None,
        }
    }

    pub fn is_settled(&self) -> bool {
        matches!(
            self.state,
            ToolPartState::OutputDenied { .. } | ToolPartState::OutputError { .. }
        ) || matches!(
            self.state,
            ToolPartState::OutputAvailable { partial: false, .. }
        )
    }
}

/// eve-specific metadata attached to an [`EveDynamicToolPart`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct EveMessageToolMetadata {
    pub eve: Option<EveToolMetadataInner>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EveToolMetadataInner {
    pub task_id: Option<String>,
    pub input_request: Option<EveMessageInputRequest>,
    pub input_response: Option<InputResponse>,
    pub kind: ToolMetadataKind,
    pub name: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolMetadataKind {
    LoadSkill,
    SubagentCall,
    ToolCall,
    Unknown,
}

/// UI-facing projection of a pending HITL input request on a tool part.
#[derive(Clone, Debug, PartialEq)]
pub struct EveMessageInputRequest {
    pub allow_freeform: Option<bool>,
    pub display: Option<String>,
    pub kind: InputRequestKind,
    pub options: Option<Vec<EveInputOption>>,
    pub prompt: String,
    pub request_id: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct EveInputOption {
    pub description: Option<String>,
    pub id: String,
    pub label: String,
    pub style: Option<String>,
}
