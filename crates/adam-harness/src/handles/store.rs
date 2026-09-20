//! `subagents/handles/store.ts`.

use adam_protocol::JsonValue;
use serde::{Deserialize, Serialize};

use crate::error::{HarnessError, HarnessResult};
use crate::types::{HarnessSession, SessionStateMap, state_entry, write_state_entry};

/// Session-state key for delegated agent handles.
pub const AGENT_HANDLES_STATE_KEY: &str = "eve.agent.handles";
const MAX_STATUS_LENGTH: usize = 120;

/// Stable identity of one delegated child, minted before its start side effect runs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentIdentity {
    /// Model-visible identifier: `ag_<name>:<operation-hash>`.
    pub id: String,
    /// Subagent tool name.
    pub name: String,
    /// Agent-graph node used to re-resolve delivery configuration.
    pub node_id: String,
}

/// One dispatch the parent intends to perform or has performed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum AgentOperation {
    Start {
        id: String,
        #[serde(rename = "callId")]
        call_id: String,
        #[serde(rename = "parentTurnId")]
        parent_turn_id: String,
    },
    Continue {
        id: String,
        #[serde(rename = "callId")]
        call_id: String,
        #[serde(rename = "parentTurnId")]
        parent_turn_id: String,
        /// Status the handle showed before this delivery.
        #[serde(rename = "previousStatus")]
        previous_status: String,
    },
}

impl AgentOperation {
    pub fn id(&self) -> &str {
        match self {
            AgentOperation::Start { id, .. } | AgentOperation::Continue { id, .. } => id,
        }
    }
    pub fn call_id(&self) -> &str {
        match self {
            AgentOperation::Start { call_id, .. } | AgentOperation::Continue { call_id, .. } => {
                call_id
            }
        }
    }
    pub fn parent_turn_id(&self) -> &str {
        match self {
            AgentOperation::Start { parent_turn_id, .. }
            | AgentOperation::Continue { parent_turn_id, .. } => parent_turn_id,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialResolverRef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolver_id: Option<String>,
}

/// Where a fresh child will be started. No session exists yet.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum AgentStartTarget {
    #[serde(rename = "agent/local")]
    Local {
        #[serde(rename = "continuationToken")]
        continuation_token: String,
    },
    #[serde(rename = "agent/self")]
    SelfAgent {
        #[serde(rename = "continuationToken")]
        continuation_token: String,
    },
    #[serde(rename = "agent/remote")]
    Remote {
        url: String,
        #[serde(rename = "callbackBaseUrl")]
        callback_base_url: String,
        #[serde(
            rename = "credentialResolver",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        credential_resolver: Option<CredentialResolverRef>,
    },
}

/// Confirmed delivery coordinates of a started child.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind")]
pub enum AgentAddress {
    #[serde(rename = "agent/local")]
    Local {
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(rename = "continuationToken")]
        continuation_token: String,
    },
    #[serde(rename = "agent/self")]
    SelfAgent {
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(rename = "continuationToken")]
        continuation_token: String,
    },
    #[serde(rename = "agent/remote")]
    Remote {
        #[serde(rename = "sessionId")]
        session_id: String,
        url: String,
        #[serde(rename = "callbackBaseUrl")]
        callback_base_url: String,
        #[serde(
            rename = "credentialResolver",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        credential_resolver: Option<CredentialResolverRef>,
    },
}

impl AgentAddress {
    pub fn session_id(&self) -> &str {
        match self {
            AgentAddress::Local { session_id, .. }
            | AgentAddress::SelfAgent { session_id, .. }
            | AgentAddress::Remote { session_id, .. } => session_id,
        }
    }
    pub fn continuation_token(&self) -> Option<&str> {
        match self {
            AgentAddress::Local {
                continuation_token, ..
            }
            | AgentAddress::SelfAgent {
                continuation_token, ..
            } => Some(continuation_token),
            AgentAddress::Remote { .. } => None,
        }
    }
    pub fn is_remote(&self) -> bool {
        matches!(self, AgentAddress::Remote { .. })
    }
}

/// Durable ownership record for one delegated child. Turn-owned phases: `starting → running →
/// parked ↔ running`; task-owned phases: `reserved → claimed → available ↔ claimed`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "lowercase")]
pub enum AgentHandle {
    Starting {
        identity: AgentIdentity,
        operation: AgentOperation,
        target: AgentStartTarget,
    },
    Running {
        identity: AgentIdentity,
        operation: AgentOperation,
        address: AgentAddress,
    },
    Parked {
        identity: AgentIdentity,
        address: AgentAddress,
        #[serde(rename = "lastStatus")]
        last_status: String,
    },
    Reserved {
        identity: AgentIdentity,
        #[serde(rename = "operationId")]
        operation_id: String,
        #[serde(rename = "callId", default, skip_serializing_if = "Option::is_none")]
        call_id: Option<String>,
        #[serde(rename = "ownerId")]
        owner_id: String,
    },
    Claimed {
        identity: AgentIdentity,
        #[serde(rename = "operationId")]
        operation_id: String,
        #[serde(rename = "callId", default, skip_serializing_if = "Option::is_none")]
        call_id: Option<String>,
        address: AgentAddress,
        #[serde(rename = "ownerId")]
        owner_id: String,
    },
    Available {
        identity: AgentIdentity,
        address: AgentAddress,
    },
}

impl AgentHandle {
    pub fn identity(&self) -> &AgentIdentity {
        match self {
            AgentHandle::Starting { identity, .. }
            | AgentHandle::Running { identity, .. }
            | AgentHandle::Parked { identity, .. }
            | AgentHandle::Reserved { identity, .. }
            | AgentHandle::Claimed { identity, .. }
            | AgentHandle::Available { identity, .. } => identity,
        }
    }
    pub fn phase(&self) -> &'static str {
        match self {
            AgentHandle::Starting { .. } => "starting",
            AgentHandle::Running { .. } => "running",
            AgentHandle::Parked { .. } => "parked",
            AgentHandle::Reserved { .. } => "reserved",
            AgentHandle::Claimed { .. } => "claimed",
            AgentHandle::Available { .. } => "available",
        }
    }
    pub fn address(&self) -> Option<&AgentAddress> {
        match self {
            AgentHandle::Running { address, .. }
            | AgentHandle::Parked { address, .. }
            | AgentHandle::Claimed { address, .. }
            | AgentHandle::Available { address, .. } => Some(address),
            _ => None,
        }
    }
    pub fn is_turn_owned(&self) -> bool {
        matches!(
            self,
            AgentHandle::Starting { .. } | AgentHandle::Running { .. } | AgentHandle::Parked { .. }
        )
    }
}

/// Session-state collection of delegated agent handles.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentHandleStore {
    pub handles: Vec<AgentHandle>,
    #[serde(flatten)]
    pub extra: adam_protocol::JsonObject,
}

/// One serialized owner-lease mutation against the shared agent handle store.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum AgentHandleStoreCommand {
    Read,
    Reserve {
        identity: AgentIdentity,
        #[serde(rename = "operationId")]
        operation_id: String,
        #[serde(rename = "callId", default, skip_serializing_if = "Option::is_none")]
        call_id: Option<String>,
        #[serde(rename = "ownerId")]
        owner_id: String,
    },
    Confirm {
        address: AgentAddress,
        #[serde(rename = "operationId")]
        operation_id: String,
        #[serde(rename = "ownerId")]
        owner_id: String,
    },
    Claim {
        #[serde(rename = "agentId")]
        agent_id: String,
        #[serde(rename = "expectedTarget")]
        expected_target: ExpectedTarget,
        #[serde(rename = "callId", default, skip_serializing_if = "Option::is_none")]
        call_id: Option<String>,
        #[serde(rename = "invokedName")]
        invoked_name: String,
        #[serde(rename = "operationId")]
        operation_id: String,
        #[serde(rename = "ownerId")]
        owner_id: String,
    },
    Remove {
        #[serde(rename = "agentId")]
        agent_id: String,
        #[serde(rename = "ownerId")]
        owner_id: String,
    },
    ReleaseOwner {
        #[serde(rename = "ownerId")]
        owner_id: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExpectedTarget {
    Local,
    Remote,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AgentHandleStoreCommandResult {
    Ready { handle: Option<AgentHandle> },
    Busy { handle: AgentHandle },
    Mismatch { handle: AgentHandle },
    Unknown,
}

/// Derives the model-visible agent id from the first start operation.
pub fn derive_agent_id(name: &str, start_operation_id: &str) -> String {
    let prefix: String = start_operation_id.chars().take(12).collect();
    format!("ag_{name}:{prefix}")
}

/// Collapses whitespace and truncates output into a handle status line.
pub fn format_agent_status(output: &JsonValue) -> String {
    let text = match output {
        JsonValue::String(text) => text.clone(),
        other => serde_json::to_string(other).unwrap_or_default(),
    };
    let collapsed = text.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.chars().take(MAX_STATUS_LENGTH).collect()
}

fn validate_handle(handle: &AgentHandle) -> Result<(), String> {
    let identity = handle.identity();
    if identity.id.is_empty() || identity.name.is_empty() || identity.node_id.is_empty() {
        return Err("identity fields must be non-empty".into());
    }
    let check_status = |status: &str| {
        if status.chars().count() > MAX_STATUS_LENGTH {
            Err(format!("status exceeds {MAX_STATUS_LENGTH} characters"))
        } else {
            Ok(())
        }
    };
    match handle {
        AgentHandle::Starting { operation, .. } | AgentHandle::Running { operation, .. } => {
            if operation.id().is_empty()
                || operation.call_id().is_empty()
                || operation.parent_turn_id().is_empty()
            {
                return Err("operation fields must be non-empty".into());
            }
            if let AgentOperation::Continue {
                previous_status, ..
            } = operation
            {
                check_status(previous_status)?;
            }
            if let AgentHandle::Starting {
                operation: AgentOperation::Continue { .. },
                ..
            } = handle
            {
                return Err("a starting handle must carry a start operation".into());
            }
        }
        AgentHandle::Parked { last_status, .. } => check_status(last_status)?,
        AgentHandle::Reserved {
            operation_id,
            owner_id,
            call_id,
            ..
        }
        | AgentHandle::Claimed {
            operation_id,
            owner_id,
            call_id,
            ..
        } => {
            if operation_id.is_empty() || owner_id.is_empty() || call_id.as_deref() == Some("") {
                return Err("lease fields must be non-empty".into());
            }
        }
        AgentHandle::Available { .. } => {}
    }
    Ok(())
}

/// Validates one agent handle store about to be persisted.
pub fn assert_persistable_agent_handle_store(store: &AgentHandleStore) -> HarnessResult<()> {
    for handle in &store.handles {
        validate_handle(handle).map_err(|message| {
            HarnessError::message(format!(
                "Refusing to persist a corrupt agent handle store: {message}"
            ))
        })?;
    }
    let mut ids = std::collections::HashSet::new();
    for handle in &store.handles {
        if !ids.insert(&handle.identity().id) {
            return Err(HarnessError::message(
                "Refusing to persist a corrupt agent handle store: Agent handle ids must be unique.",
            ));
        }
    }
    Ok(())
}

/// Parses one complete command before the session inbox routes it to the handle store.
pub fn parse_agent_handle_store_command(value: &JsonValue) -> Option<AgentHandleStoreCommand> {
    serde_json::from_value(value.clone()).ok()
}

/// Reads and validates the agent handle store; `None` only when no store has been written. A
/// present but invalid store errors.
pub fn get_agent_handle_store(
    state: Option<&SessionStateMap>,
) -> HarnessResult<Option<AgentHandleStore>> {
    let Some(raw) = state_entry(state, AGENT_HANDLES_STATE_KEY) else {
        return Ok(None);
    };
    let store: AgentHandleStore = serde_json::from_value(raw.clone()).map_err(|error| {
        HarnessError::message(format!(
            "Corrupt agent handle store under session state key \"{AGENT_HANDLES_STATE_KEY}\": {error}"
        ))
    })?;
    assert_persistable_agent_handle_store(&store).map_err(|error| {
        HarnessError::message(format!(
            "Corrupt agent handle store under session state key \"{AGENT_HANDLES_STATE_KEY}\": {error}"
        ))
    })?;
    Ok(Some(store))
}

/// Writes the validated agent handle store under its single session-state key.
pub fn set_agent_handle_store(
    state: Option<&SessionStateMap>,
    store: &AgentHandleStore,
) -> HarnessResult<SessionStateMap> {
    assert_persistable_agent_handle_store(store)?;
    Ok(write_state_entry(
        state,
        AGENT_HANDLES_STATE_KEY,
        serde_json::to_value(store).expect("serializes"),
    ))
}

/// Writes a validated handle list to a session.
pub fn write_handles(
    session: &HarnessSession,
    handles: Vec<AgentHandle>,
) -> HarnessResult<HarnessSession> {
    let store = AgentHandleStore {
        handles,
        extra: Default::default(),
    };
    Ok(HarnessSession {
        state: Some(set_agent_handle_store(session.state.as_ref(), &store)?),
        ..session.clone()
    })
}
