//! Durable entities and the event log vocabulary (`@workflow/world` runs/steps/hooks/waits/events).

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::error::StructuredError;

pub type JsonValue = serde_json::Value;

/// The workflow protocol spec version this engine speaks (slot identity + sealed log).
pub const SPEC_VERSION: u32 = 7;

pub const RESERVED_ATTRIBUTE_KEY_PREFIX: &str = "$";
pub const ATTRIBUTE_KEY_MAX_LENGTH: usize = 256;
pub const ATTRIBUTE_VALUE_MAX_BYTES: usize = 256;
pub const ATTRIBUTE_MAX_PER_RUN: usize = 64;
pub const ROOT_RUN_ID_ATTRIBUTE: &str = "$rootRunId";
pub const PARENT_RUN_ID_ATTRIBUTE: &str = "$parentRunId";
pub const RETENTION_ATTRIBUTE: &str = "$retention";

/// How long a terminal, non-[`RunRetention::Zero`] run's data survives before the retention
/// sweep may purge it. eve's default session timeout is 30 days; the engine uses the same
/// default (stores may override it via their `with_retention_ttl` builder).
pub const DEFAULT_RETENTION_TTL: chrono::Duration = chrono::Duration::days(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl RunStatus {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            RunStatus::Completed | RunStatus::Failed | RunStatus::Cancelled
        )
    }
    pub fn as_str(self) -> &'static str {
        match self {
            RunStatus::Pending => "pending",
            RunStatus::Running => "running",
            RunStatus::Completed => "completed",
            RunStatus::Failed => "failed",
            RunStatus::Cancelled => "cancelled",
        }
    }
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(Self::Pending),
            "running" => Some(Self::Running),
            "completed" => Some(Self::Completed),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

/// How long a run's data outlives its terminal state. `Zero` purges the run at completion
/// (eve's `experimental_retention: 0` for private sessions).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum RunRetention {
    #[default]
    Default,
    Zero,
}

impl RunRetention {
    pub fn attribute_value(self) -> &'static str {
        match self {
            RunRetention::Default => "default",
            RunRetention::Zero => "0",
        }
    }
    pub fn from_attribute(value: Option<&str>) -> Self {
        match value {
            Some("0") => RunRetention::Zero,
            _ => RunRetention::Default,
        }
    }
}

impl Serialize for RunRetention {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            RunRetention::Default => serializer.serialize_str("default"),
            RunRetention::Zero => serializer.serialize_u64(0),
        }
    }
}

impl<'de> Deserialize<'de> for RunRetention {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = JsonValue::deserialize(deserializer)?;
        match value {
            JsonValue::String(s) if s == "default" => Ok(RunRetention::Default),
            JsonValue::Number(n) if n.as_u64() == Some(0) => Ok(RunRetention::Zero),
            other => Err(serde::de::Error::custom(format!(
                "invalid run retention {other}"
            ))),
        }
    }
}

/// Payload-free ownership and expiry metadata, including an expired run's tombstone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowRunMetadata {
    pub run_id: String,
    pub status: RunStatus,
    /// Ownership bindings only; titles and other content-bearing attributes are excluded.
    pub attributes: BTreeMap<String, String>,
    pub created_at: DateTime<Utc>,
    pub expired_at: Option<DateTime<Utc>>,
}

impl WorkflowRunMetadata {
    pub(crate) fn ownership_attributes(
        attributes: BTreeMap<String, String>,
    ) -> BTreeMap<String, String> {
        attributes
            .into_iter()
            .filter(|(key, _)| {
                matches!(key.as_str(), "$eve.session_owner" | "$eve.invocation_owner")
            })
            .collect()
    }
}

impl From<WorkflowRun> for WorkflowRunMetadata {
    fn from(run: WorkflowRun) -> Self {
        Self {
            run_id: run.run_id,
            status: run.status,
            attributes: Self::ownership_attributes(run.attributes),
            created_at: run.created_at,
            expired_at: run.expired_at,
        }
    }
}

/// A workflow run entity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowRun {
    pub run_id: String,
    pub deployment_id: String,
    pub workflow_name: String,
    pub status: RunStatus,
    pub input: JsonValue,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<StructuredError>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_reason: Option<String>,
    #[serde(default)]
    pub attributes: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_context: Option<JsonValue>,
    pub spec_version: u32,
    pub retention: RunRetention,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expired_at: Option<DateTime<Utc>>,
    /// Number of events in the run's log (the next slot minus one).
    pub event_count: u64,
    /// When the run's journal/streams/blobs become eligible for the retention sweep. Set once
    /// the run goes terminal with non-[`RunRetention::Zero`] retention (zero-retention runs are
    /// purged synchronously at completion instead). `None` for a run still in flight, or one a
    /// store predating this field never back-filled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_expires_at: Option<DateTime<Utc>>,
}

impl WorkflowRun {
    pub fn is_terminal(&self) -> bool {
        self.status.is_terminal()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StepStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
}

impl StepStatus {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            StepStatus::Completed | StepStatus::Failed | StepStatus::Cancelled
        )
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Step {
    pub run_id: String,
    pub step_id: String,
    pub step_name: String,
    pub status: StepStatus,
    pub input: JsonValue,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<StructuredError>,
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
}

/// The framework operation a public callback may resume. Missing purpose grants no callback access.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HookPurpose {
    RemoteReply,
    SessionInbox,
    ConnectionAuthorization,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Hook {
    pub run_id: String,
    pub hook_id: String,
    pub token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<JsonValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub purpose: Option<HookPurpose>,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub is_webhook: bool,
    #[serde(default)]
    pub is_system: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token_retention_until: Option<DateTime<Utc>>,
    #[serde(default)]
    pub disposed: bool,
    pub spec_version: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WaitStatus {
    Waiting,
    Completed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Wait {
    pub wait_id: String,
    pub run_id: String,
    pub status: WaitStatus,
    pub resume_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

/// One attribute upsert (`value: Some`) or removal (`value: None`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributeChange {
    pub key: String,
    pub value: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum AttributeWriter {
    Workflow,
    Step {
        #[serde(rename = "stepId")]
        step_id: String,
        attempt: u32,
    },
}

// ---------------------------------------------------------------------------------------------
// Events
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventType {
    RunCreated,
    RunStarted,
    RunCompleted,
    RunFailed,
    RunCancelled,
    AttrSet,
    StepCreated,
    StepCompleted,
    StepFailed,
    StepRetrying,
    StepStarted,
    HookCreated,
    HookReceived,
    HookDisposed,
    HookConflict,
    WaitCreated,
    WaitCompleted,
    Noop,
}

impl EventType {
    pub fn as_str(self) -> &'static str {
        match self {
            EventType::RunCreated => "run_created",
            EventType::RunStarted => "run_started",
            EventType::RunCompleted => "run_completed",
            EventType::RunFailed => "run_failed",
            EventType::RunCancelled => "run_cancelled",
            EventType::AttrSet => "attr_set",
            EventType::StepCreated => "step_created",
            EventType::StepCompleted => "step_completed",
            EventType::StepFailed => "step_failed",
            EventType::StepRetrying => "step_retrying",
            EventType::StepStarted => "step_started",
            EventType::HookCreated => "hook_created",
            EventType::HookReceived => "hook_received",
            EventType::HookDisposed => "hook_disposed",
            EventType::HookConflict => "hook_conflict",
            EventType::WaitCreated => "wait_created",
            EventType::WaitCompleted => "wait_completed",
            EventType::Noop => "noop",
        }
    }
    pub fn is_terminal_run_event(self) -> bool {
        matches!(
            self,
            EventType::RunCompleted | EventType::RunFailed | EventType::RunCancelled
        )
    }
}

/// Event payloads, discriminated by event type.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "eventType", rename_all = "snake_case")]
pub enum EventData {
    RunCreated {
        #[serde(rename = "deploymentId")]
        deployment_id: String,
        #[serde(rename = "workflowName")]
        workflow_name: String,
        input: JsonValue,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attributes: Option<BTreeMap<String, String>>,
        #[serde(
            default,
            rename = "allowReservedAttributes",
            skip_serializing_if = "std::ops::Not::not"
        )]
        allow_reserved_attributes: bool,
        #[serde(
            default,
            rename = "executionContext",
            skip_serializing_if = "Option::is_none"
        )]
        execution_context: Option<JsonValue>,
    },
    RunStarted {},
    RunCompleted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output: Option<JsonValue>,
    },
    RunFailed {
        error: StructuredError,
        #[serde(default, rename = "errorCode", skip_serializing_if = "Option::is_none")]
        error_code: Option<String>,
    },
    RunCancelled {
        #[serde(
            default,
            rename = "cancelReason",
            skip_serializing_if = "Option::is_none"
        )]
        cancel_reason: Option<String>,
    },
    AttrSet {
        changes: Vec<AttributeChange>,
        writer: AttributeWriter,
        #[serde(
            default,
            rename = "allowReservedAttributes",
            skip_serializing_if = "std::ops::Not::not"
        )]
        allow_reserved_attributes: bool,
    },
    StepCreated {
        #[serde(rename = "stepName")]
        step_name: String,
        input: JsonValue,
    },
    StepStarted {
        #[serde(default, rename = "stepName", skip_serializing_if = "Option::is_none")]
        step_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attempt: Option<u32>,
        #[serde(
            default,
            rename = "ownerMessageId",
            skip_serializing_if = "Option::is_none"
        )]
        owner_message_id: Option<String>,
    },
    StepRetrying {
        #[serde(default, rename = "stepName", skip_serializing_if = "Option::is_none")]
        step_name: Option<String>,
        error: StructuredError,
        #[serde(
            default,
            rename = "retryAfter",
            skip_serializing_if = "Option::is_none"
        )]
        retry_after: Option<DateTime<Utc>>,
    },
    StepCompleted {
        #[serde(default, rename = "stepName", skip_serializing_if = "Option::is_none")]
        step_name: Option<String>,
        result: JsonValue,
    },
    StepFailed {
        #[serde(default, rename = "stepName", skip_serializing_if = "Option::is_none")]
        step_name: Option<String>,
        error: StructuredError,
    },
    HookCreated {
        token: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        purpose: Option<HookPurpose>,
        #[serde(
            default,
            rename = "tokenRetentionUntil",
            skip_serializing_if = "Option::is_none"
        )]
        token_retention_until: Option<DateTime<Utc>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        metadata: Option<JsonValue>,
        #[serde(
            default,
            rename = "isWebhook",
            skip_serializing_if = "std::ops::Not::not"
        )]
        is_webhook: bool,
        #[serde(
            default,
            rename = "isSystem",
            skip_serializing_if = "std::ops::Not::not"
        )]
        is_system: bool,
    },
    HookReceived {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token: Option<String>,
        #[serde(
            default,
            rename = "expectedPurpose",
            skip_serializing_if = "Option::is_none"
        )]
        expected_purpose: Option<HookPurpose>,
        payload: JsonValue,
    },
    HookDisposed {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        token: Option<String>,
    },
    HookConflict {
        token: String,
        #[serde(
            default,
            rename = "conflictingRunId",
            skip_serializing_if = "Option::is_none"
        )]
        conflicting_run_id: Option<String>,
    },
    WaitCreated {
        #[serde(rename = "resumeAt")]
        resume_at: DateTime<Utc>,
    },
    WaitCompleted {
        #[serde(default, rename = "resumeAt", skip_serializing_if = "Option::is_none")]
        resume_at: Option<DateTime<Utc>>,
    },
    Noop {},
}

impl EventData {
    pub fn event_type(&self) -> EventType {
        match self {
            EventData::RunCreated { .. } => EventType::RunCreated,
            EventData::RunStarted {} => EventType::RunStarted,
            EventData::RunCompleted { .. } => EventType::RunCompleted,
            EventData::RunFailed { .. } => EventType::RunFailed,
            EventData::RunCancelled { .. } => EventType::RunCancelled,
            EventData::AttrSet { .. } => EventType::AttrSet,
            EventData::StepCreated { .. } => EventType::StepCreated,
            EventData::StepStarted { .. } => EventType::StepStarted,
            EventData::StepRetrying { .. } => EventType::StepRetrying,
            EventData::StepCompleted { .. } => EventType::StepCompleted,
            EventData::StepFailed { .. } => EventType::StepFailed,
            EventData::HookCreated { .. } => EventType::HookCreated,
            EventData::HookReceived { .. } => EventType::HookReceived,
            EventData::HookDisposed { .. } => EventType::HookDisposed,
            EventData::HookConflict { .. } => EventType::HookConflict,
            EventData::WaitCreated { .. } => EventType::WaitCreated,
            EventData::WaitCompleted { .. } => EventType::WaitCompleted,
            EventData::Noop {} => EventType::Noop,
        }
    }
}

/// One committed event in a run's log.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Event {
    pub event_id: String,
    /// 1-based dense position in the run's log.
    pub slot: u64,
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    pub created_at: DateTime<Utc>,
    #[serde(flatten)]
    pub data: EventData,
    /// Per-resume identity for `hook_received` dedup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_id: Option<String>,
    pub spec_version: u32,
}

impl Event {
    pub fn event_type(&self) -> EventType {
        self.data.event_type()
    }
}

/// A request to append one event.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateEvent {
    pub correlation_id: Option<String>,
    pub data: EventData,
    /// Set on `hook_received` writes to converge retries onto one committed event.
    pub resume_id: Option<String>,
}

impl CreateEvent {
    pub fn new(correlation_id: Option<&str>, data: EventData) -> Self {
        Self {
            correlation_id: correlation_id.map(str::to_string),
            data,
            resume_id: None,
        }
    }
    pub fn with_resume_id(mut self, resume_id: impl Into<String>) -> Self {
        self.resume_id = Some(resume_id.into());
        self
    }
}

/// An address committed atomically with a new run, consumed by its workflow body.
#[derive(Clone, Debug, PartialEq)]
pub struct StartHook {
    pub token: String,
    pub purpose: HookPurpose,
    pub metadata: Option<JsonValue>,
}

/// Parameters for one append.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CreateEventParams {
    /// The writer's view of the log length; the store reports the events it skipped over when
    /// the write lands above it (bump-and-report, never a rejection).
    pub event_count: Option<u64>,
    /// Run id to mint for `run_created` when the caller has none (the store generates one).
    pub run_id: Option<String>,
    /// Only valid for run creation, on stores advertising atomic start-hook support.
    pub start_hook: Option<StartHook>,
}

/// Result of an append: the committed event, the events the writer's snapshot missed, and the
/// entity the event touched.
#[derive(Clone, Debug, PartialEq)]
pub struct EventResult {
    pub event: Event,
    pub skipped: Vec<Event>,
    pub run: WorkflowRun,
    pub step: Option<Step>,
    pub hook: Option<Hook>,
    pub wait: Option<Wait>,
}

/// Metadata about a named stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamInfo {
    /// Index of the last known chunk, 0-based; `-1` for an empty stream.
    pub tail_index: i64,
    pub done: bool,
}

/// A page of stream chunks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamChunks {
    pub chunks: Vec<bytes::Bytes>,
    /// Absolute index of the first chunk in `chunks`.
    pub start_index: u64,
    pub done: bool,
}

/// Validates attribute changes as `@workflow/world` does.
pub fn validate_attribute_changes(
    changes: &[AttributeChange],
    allow_reserved: bool,
    post_merge_count: usize,
) -> Result<(), String> {
    for change in changes {
        if change.key.is_empty() {
            return Err("Attribute key must be a non-empty string".into());
        }
        if change.key.len() > ATTRIBUTE_KEY_MAX_LENGTH {
            return Err(format!(
                "Attribute key length {} exceeds limit {ATTRIBUTE_KEY_MAX_LENGTH}: {}…",
                change.key.len(),
                serde_json::to_string(&change.key.chars().take(32).collect::<String>())
                    .unwrap_or_default()
            ));
        }
        if change.key.starts_with(RESERVED_ATTRIBUTE_KEY_PREFIX) && !allow_reserved {
            return Err(format!(
                "Attribute key {} uses the reserved \"{RESERVED_ATTRIBUTE_KEY_PREFIX}\" prefix",
                serde_json::to_string(&change.key).unwrap_or_default()
            ));
        }
        if let Some(value) = &change.value
            && value.len() > ATTRIBUTE_VALUE_MAX_BYTES
        {
            return Err(format!(
                "Attribute value byte length {} exceeds limit {ATTRIBUTE_VALUE_MAX_BYTES}",
                value.len()
            ));
        }
    }
    if post_merge_count > ATTRIBUTE_MAX_PER_RUN {
        return Err(format!(
            "Run attribute count would exceed limit {ATTRIBUTE_MAX_PER_RUN} (post-merge {post_merge_count})"
        ));
    }
    Ok(())
}

/// Applies changes to an attribute map (upsert on `Some`, remove on `None`).
pub fn apply_attribute_changes(
    attributes: &mut BTreeMap<String, String>,
    changes: &[AttributeChange],
) {
    for change in changes {
        match &change.value {
            Some(value) => {
                attributes.insert(change.key.clone(), value.clone());
            }
            None => {
                attributes.remove(&change.key);
            }
        }
    }
}

/// Native source data for Session publication. This is deliberately not deserializable:
/// a value in an incoming command is not permission to register an accepted delivery.
#[derive(Clone, Debug, PartialEq)]
pub enum NativeSessionEventProjection {
    Start(SessionPublicationStart),
    Ingress(SessionIngressProjection),
}

/// Installed in the same transaction as the actual Session RunCreated and start hook.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionPublicationStart {
    pub original_input: JsonValue,
    pub initial: Vec<SessionProjectionItem>,
}

/// Registered in the same transaction as the actual guarded SessionInbox HookReceived.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionIngressProjection {
    pub original_payload: JsonValue,
    pub deliveries: Vec<SessionProjectionItem>,
}

/// One actual command's projected identity. Native source records retain its full auth;
/// this public principal projection never replaces authorization or alias-source checks.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionProjectionItem {
    pub payload_ordinal: usize,
    pub delivery_id: Option<String>,
    pub kind: SessionProjectionKind,
    pub principal: Option<SessionProjectionPrincipal>,
    pub channel: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SessionProjectionKind {
    Send,
    Respond,
    Cancel,
    Clear,
    Compact,
    End,
    /// A recognizable control that strict decoding rejects; its actual kind stays in its source.
    UnsupportedControl,
}

/// Presentation fields only; the immutable source's full auth remains the caller binding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SessionProjectionPrincipal {
    pub id: String,
    pub principal_type: String,
    pub issuer: Option<String>,
}

#[cfg(test)]
mod retention_drift_tests {
    use super::*;

    /// (`shared/agent-definition.drift.test.ts`) "matches the values @workflow/world accepts".
    ///
    /// eve declares `AGENT_WORKFLOW_RETENTION_VALUES` independently of `@workflow/world`'s
    /// `RunRetention` so the authored surface stays eve-owned; a runtime guard catches drift
    /// between the two. adam has the same duplication: [`adam_definitions::WorkflowRetention`]
    /// (the authored agent definition type) and [`RunRetention`] (this engine's wire type) are
    /// declared independently and could drift the same way.
    #[test]
    fn matches_the_values_workflow_definitions_accept() {
        // eve's guard sorts both value lists (JS `Array.sort()` stringifies non-strings), so the
        // comparison is order-independent here too.
        let mut engine_wire_values: Vec<String> = [
            serde_json::to_value(RunRetention::Zero).unwrap(),
            serde_json::to_value(RunRetention::Default).unwrap(),
        ]
        .into_iter()
        .map(|value| value.to_string())
        .collect();
        engine_wire_values.sort();

        let mut definition_wire_values: Vec<String> = [
            serde_json::to_value(adam_definitions::WorkflowRetention::Zero).unwrap(),
            serde_json::to_value(adam_definitions::WorkflowRetention::Default).unwrap(),
        ]
        .into_iter()
        .map(|value| value.to_string())
        .collect();
        definition_wire_values.sort();

        assert_eq!(engine_wire_values, definition_wire_values);
    }
}
