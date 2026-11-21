//! `harness/workflow-tool-runs.ts`: the shared workflow tool run registry kept in the durable
//! session state map under `eve.workflowTool` (version 3).
//!
//! These readers run inside workflow bodies in eve, so they validate by hand instead of through
//! a schema runtime; the port keeps the same hand-written checks and error strings.

use std::collections::HashSet;

use adam_protocol::activity::{ActivityWorkIdentityV1, parse_activity_work_identity_v1};
use adam_protocol::{
    JsonObject, JsonValue, SessionAuth, TaskErrorOutput, TaskMetadata, TaskResultOutput,
    TaskStatus, TaskUsage, TaskView, TaskViewState, ToolResultActionResult, same_task_metadata,
};
use serde::{Deserialize, Serialize};

use crate::error::{TaskError, TaskResult};

/// Version 3 replaces the task-only index with the shared workflow tool run registry.
pub const WORKFLOW_TOOL_RUNS_STATE_KEY: &str = "eve.workflowTool";
const WORKFLOW_TOOL_RUNS_VERSION: u64 = 3;

const CORRUPT_REGISTRY: &str = "Corrupt workflow tool run registry: invalid version or run.";

/// The durable session state map (`SessionStateMap`): an opaque JSON object keyed by owner.
pub type SessionStateMap = JsonObject;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowToolRunOrigin {
    pub turn_id: String,
    pub step_index: u64,
    /// Additive origin fields (`futureOrigin`, ...) eve's registry keeps verbatim.
    #[serde(flatten)]
    pub extra: JsonObject,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowToolRunAddress {
    pub run_id: String,
    pub hook_token: String,
    /// Additive address fields (`futureAddress`, ...) eve's registry keeps verbatim.
    #[serde(flatten)]
    pub extra: JsonObject,
}

/// Auth and dynamic subagent selections captured when a task was dispatched.
///
/// The selection maps are opaque here (the subagents layer decodes them); the kernel only
/// verifies they are JSON objects.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TaskAgentDispatchContext {
    pub auth: SessionAuth,
    /// Private creator observations for ordinary dynamic evaluation; never a public task fact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dynamic_evaluation_state: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_dynamic_subagent_selections: Option<JsonObject>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_dynamic_subagent_selections: Option<JsonObject>,
}

impl TaskAgentDispatchContext {
    pub fn anonymous() -> Self {
        Self {
            auth: SessionAuth::default(),
            dynamic_evaluation_state: None,
            session_dynamic_subagent_selections: None,
            turn_dynamic_subagent_selections: None,
        }
    }
}

/// Task facts retained by the parent for a session-lifetime (background) run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowTaskPayload {
    /// Native message calls that reached this canonical invocation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub references: Vec<adam_protocol::ActionResultData>,
    /// Source event retained with its original call coordinates. Not read from tool output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<adam_protocol::ActionResultData>,
    pub task_id: String,
    pub metadata: TaskMetadata,
    pub dispatch_context: TaskAgentDispatchContext,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub activity_work_identity: Option<ActivityWorkIdentityV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cohort_id: Option<String>,
    /// Parent-owned outcome. Read through [`read_workflow_task_view`] before consuming it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<JsonValue>,
    /// Additive fields carried verbatim.
    #[serde(flatten)]
    pub extra: JsonObject,
}

impl WorkflowTaskPayload {
    pub fn new(
        task_id: impl Into<String>,
        metadata: TaskMetadata,
        dispatch_context: TaskAgentDispatchContext,
    ) -> Self {
        Self {
            references: Vec::new(),
            receipt: None,
            task_id: task_id.into(),
            metadata,
            dispatch_context,
            activity_work_identity: None,
            cohort_id: None,
            outcome: None,
            extra: JsonObject::new(),
        }
    }
}

/// A turn-lifetime (blocking) workflow tool run.
#[derive(Clone, Debug, PartialEq)]
pub struct BlockingWorkflowToolRun {
    pub call_id: String,
    pub tool_name: String,
    pub origin: WorkflowToolRunOrigin,
    pub address: WorkflowToolRunAddress,
    pub extra: JsonObject,
}

/// A session-lifetime (background) workflow tool run that owns a task.
#[derive(Clone, Debug, PartialEq)]
pub struct BackgroundWorkflowToolRun {
    pub call_id: String,
    pub tool_name: String,
    pub origin: WorkflowToolRunOrigin,
    pub address: WorkflowToolRunAddress,
    pub task: WorkflowTaskPayload,
    pub extra: JsonObject,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WorkflowToolRunLifetime {
    Turn,
    Session,
}

// Registry entries mirror eve's discriminated union verbatim; boxing would only obscure them.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq)]
pub enum WorkflowToolRun {
    Blocking(BlockingWorkflowToolRun),
    Background(BackgroundWorkflowToolRun),
}

impl From<BlockingWorkflowToolRun> for WorkflowToolRun {
    fn from(run: BlockingWorkflowToolRun) -> Self {
        WorkflowToolRun::Blocking(run)
    }
}

impl From<BackgroundWorkflowToolRun> for WorkflowToolRun {
    fn from(run: BackgroundWorkflowToolRun) -> Self {
        WorkflowToolRun::Background(run)
    }
}

impl WorkflowToolRun {
    pub fn lifetime(&self) -> WorkflowToolRunLifetime {
        match self {
            WorkflowToolRun::Blocking(_) => WorkflowToolRunLifetime::Turn,
            WorkflowToolRun::Background(_) => WorkflowToolRunLifetime::Session,
        }
    }
    pub fn call_id(&self) -> &str {
        match self {
            WorkflowToolRun::Blocking(run) => &run.call_id,
            WorkflowToolRun::Background(run) => &run.call_id,
        }
    }
    pub fn tool_name(&self) -> &str {
        match self {
            WorkflowToolRun::Blocking(run) => &run.tool_name,
            WorkflowToolRun::Background(run) => &run.tool_name,
        }
    }
    pub fn origin(&self) -> &WorkflowToolRunOrigin {
        match self {
            WorkflowToolRun::Blocking(run) => &run.origin,
            WorkflowToolRun::Background(run) => &run.origin,
        }
    }
    pub fn address(&self) -> &WorkflowToolRunAddress {
        match self {
            WorkflowToolRun::Blocking(run) => &run.address,
            WorkflowToolRun::Background(run) => &run.address,
        }
    }
    pub fn task(&self) -> Option<&WorkflowTaskPayload> {
        match self {
            WorkflowToolRun::Blocking(_) => None,
            WorkflowToolRun::Background(run) => Some(&run.task),
        }
    }

    fn to_json(&self) -> JsonValue {
        let mut object = JsonObject::new();
        object.insert("callId".into(), JsonValue::String(self.call_id().into()));
        object.insert(
            "toolName".into(),
            JsonValue::String(self.tool_name().into()),
        );
        object.insert(
            "lifetime".into(),
            serde_json::to_value(self.lifetime()).expect("serializes"),
        );
        object.insert(
            "origin".into(),
            serde_json::to_value(self.origin()).expect("serializes"),
        );
        object.insert(
            "address".into(),
            serde_json::to_value(self.address()).expect("serializes"),
        );
        let extra = match self {
            WorkflowToolRun::Blocking(run) => &run.extra,
            WorkflowToolRun::Background(run) => {
                object.insert(
                    "task".into(),
                    serde_json::to_value(&run.task).expect("serializes"),
                );
                &run.extra
            }
        };
        for (key, value) in extra {
            object.entry(key.clone()).or_insert_with(|| value.clone());
        }
        JsonValue::Object(object)
    }

    fn from_json(value: &JsonValue) -> Option<Self> {
        let object = value.as_object()?;
        let call_id = non_empty_string(object.get("callId"))?;
        let tool_name = non_empty_string(object.get("toolName"))?;
        let origin = object.get("origin")?.as_object()?;
        let origin = WorkflowToolRunOrigin {
            turn_id: non_empty_string(origin.get("turnId"))?,
            step_index: safe_non_negative_integer(origin.get("stepIndex"))?,
            extra: extra_keys(origin, &["turnId", "stepIndex"]),
        };
        let address = object.get("address")?.as_object()?;
        let address = WorkflowToolRunAddress {
            run_id: non_empty_string(address.get("runId"))?,
            hook_token: non_empty_string(address.get("hookToken"))?,
            extra: extra_keys(address, &["runId", "hookToken"]),
        };
        let known = [
            "callId", "toolName", "lifetime", "origin", "address", "task",
        ];
        let extra: JsonObject = object
            .iter()
            .filter(|(key, _)| !known.contains(&key.as_str()))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        match object.get("lifetime").and_then(JsonValue::as_str)? {
            "turn" => {
                if object.contains_key("task") && !object["task"].is_null() {
                    return None;
                }
                Some(WorkflowToolRun::Blocking(BlockingWorkflowToolRun {
                    call_id,
                    tool_name,
                    origin,
                    address,
                    extra,
                }))
            }
            "session" => {
                let task = parse_task_payload(object.get("task")?)?;
                Some(WorkflowToolRun::Background(BackgroundWorkflowToolRun {
                    call_id,
                    tool_name,
                    origin,
                    address,
                    task,
                    extra,
                }))
            }
            _ => None,
        }
    }
}

impl Serialize for WorkflowToolRun {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_json().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for WorkflowToolRun {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = JsonValue::deserialize(deserializer)?;
        WorkflowToolRun::from_json(&value).ok_or_else(|| serde::de::Error::custom(CORRUPT_REGISTRY))
    }
}

fn non_empty_string(value: Option<&JsonValue>) -> Option<String> {
    value
        .and_then(JsonValue::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn safe_non_negative_integer(value: Option<&JsonValue>) -> Option<u64> {
    let number = value?.as_f64()?;
    if !number.is_finite()
        || number < 0.0
        || number.fract() != 0.0
        || number > 9_007_199_254_740_991.0
    {
        return None;
    }
    Some(number as u64)
}

fn is_task_metadata(value: &JsonValue) -> bool {
    value.as_object().is_some_and(|object| {
        non_empty_string(object.get("kind")).is_some()
            && non_empty_string(object.get("name")).is_some()
    })
}

fn is_session_auth_context(value: &JsonValue) -> bool {
    if value.is_null() {
        return true;
    }
    let Some(object) = value.as_object() else {
        return false;
    };
    const KEYS: [&str; 6] = [
        "attributes",
        "authenticator",
        "issuer",
        "principalId",
        "principalType",
        "subject",
    ];
    object.keys().all(|key| KEYS.contains(&key.as_str()))
        && object.get("attributes").is_some_and(|attributes| {
            attributes.as_object().is_some_and(|attributes| {
                attributes.values().all(|attribute| {
                    attribute.is_string()
                        || attribute
                            .as_array()
                            .is_some_and(|items| items.iter().all(JsonValue::is_string))
                })
            })
        })
        && object
            .get("authenticator")
            .is_some_and(JsonValue::is_string)
        && object.get("principalId").is_some_and(JsonValue::is_string)
        && object
            .get("principalType")
            .is_some_and(JsonValue::is_string)
        && object.get("issuer").is_none_or(JsonValue::is_string)
        && object.get("subject").is_none_or(JsonValue::is_string)
}

fn is_task_agent_dispatch_context(value: &JsonValue) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    const KEYS: [&str; 4] = [
        "auth",
        "dynamicEvaluationState",
        "sessionDynamicSubagentSelections",
        "turnDynamicSubagentSelections",
    ];
    object.keys().all(|key| KEYS.contains(&key.as_str()))
        && object.get("auth").is_some_and(|auth| {
            auth.as_object().is_some_and(|auth| {
                auth.keys()
                    .all(|key| key == "current" || key == "initiator")
                    // eve's `isSessionAuthContext(undefined)` is false: both keys are required.
                    && auth.get("current").is_some_and(is_session_auth_context)
                    && auth.get("initiator").is_some_and(is_session_auth_context)
            })
        })
        && object
            .get("sessionDynamicSubagentSelections")
            .is_none_or(JsonValue::is_object)
        && object
            .get("turnDynamicSubagentSelections")
            .is_none_or(JsonValue::is_object)
        && object
            .get("dynamicEvaluationState")
            .is_none_or(JsonValue::is_object)
}

fn parse_task_payload(value: &JsonValue) -> Option<WorkflowTaskPayload> {
    let object = value.as_object()?;
    if non_empty_string(object.get("taskId")).is_none()
        || !object.get("metadata").is_some_and(is_task_metadata)
        || !object
            .get("dispatchContext")
            .is_some_and(is_task_agent_dispatch_context)
        || !object
            .get("cohortId")
            .is_none_or(|cohort| non_empty_string(Some(cohort)).is_some())
        || !object
            .get("activityWorkIdentity")
            .is_none_or(|identity| parse_activity_work_identity_v1(identity).is_some())
    {
        return None;
    }
    // `auth.current` / `auth.initiator` may be absent in JS; the typed context wants them explicit.
    let mut normalized = object.clone();
    if let Some(dispatch) = normalized
        .get_mut("dispatchContext")
        .and_then(JsonValue::as_object_mut)
        && let Some(auth) = dispatch.get_mut("auth").and_then(JsonValue::as_object_mut)
    {
        auth.entry("current").or_insert(JsonValue::Null);
        auth.entry("initiator").or_insert(JsonValue::Null);
    }
    serde_json::from_value(JsonValue::Object(normalized)).ok()
}

/// Settled task data; identity and metadata belong to the owning task.
#[derive(Clone, Debug, PartialEq)]
pub struct TaskOutcome {
    pub status: TaskStatus,
    pub last_output: Option<JsonValue>,
    pub usage: Option<TaskUsage>,
    /// Additive fields carried verbatim, including the decoded lifecycle fields.
    pub raw: JsonObject,
}

fn is_valid_usage_axis(value: &JsonValue) -> bool {
    value.as_f64().is_some_and(|n| n.is_finite() && n >= 0.0)
}

fn parse_task_outcome(value: &JsonValue) -> Option<TaskOutcome> {
    let object = value.as_object()?;
    if object
        .get("inputRequests")
        .is_some_and(|requests| !requests.is_null())
    {
        return None;
    }
    let usage = match object.get("usage") {
        None | Some(JsonValue::Null) => None,
        Some(usage) => {
            let usage_object = usage.as_object()?;
            let axes = [
                "cacheReadTokens",
                "cacheWriteTokens",
                "inputTokens",
                "outputTokens",
            ];
            if !axes
                .iter()
                .all(|axis| usage_object.get(*axis).is_some_and(is_valid_usage_axis))
                || !usage_object.get("costUsd").is_none_or(is_valid_usage_axis)
            {
                return None;
            }
            Some(TaskUsage {
                cache_read_tokens: usage_object["cacheReadTokens"].as_f64()? as u64,
                cache_write_tokens: usage_object["cacheWriteTokens"].as_f64()? as u64,
                input_tokens: usage_object["inputTokens"].as_f64()? as u64,
                output_tokens: usage_object["outputTokens"].as_f64()? as u64,
                cost_usd: usage_object.get("costUsd").and_then(JsonValue::as_f64),
            })
        }
    };
    let status = object.get("status").and_then(JsonValue::as_str)?;
    let last_output = object.get("lastOutput").filter(|output| !output.is_null());
    let status = match status {
        "cancelled" => {
            if last_output.is_some() {
                return None;
            }
            TaskStatus::Cancelled
        }
        "completed" | "failed" => {
            let expected = if status == "completed" {
                "result"
            } else {
                "error"
            };
            let output = last_output?.as_object()?;
            if output.get("type").and_then(JsonValue::as_str) != Some(expected) {
                return None;
            }
            if status == "completed" {
                TaskStatus::Completed
            } else {
                TaskStatus::Failed
            }
        }
        _ => return None,
    };
    Some(TaskOutcome {
        status,
        last_output: last_output.cloned(),
        usage,
        raw: object.clone(),
    })
}

/// Decode retained output only when it is consumed, independently of ownership reads.
pub fn read_workflow_task_view(task: &WorkflowTaskPayload) -> TaskResult<Option<TaskView>> {
    let Some(outcome) = &task.outcome else {
        return Ok(None);
    };
    let Some(outcome) = parse_task_outcome(outcome) else {
        return Err(TaskError::new(format!(
            "Corrupt workflow task result \"{}\": invalid outcome.",
            task.task_id
        )));
    };
    let data = |output: &Option<JsonValue>| {
        output
            .as_ref()
            .and_then(|output| output.get("data"))
            .cloned()
            .unwrap_or(JsonValue::Null)
    };
    let state = match outcome.status {
        TaskStatus::Completed => TaskViewState::Completed {
            last_output: TaskResultOutput {
                output_type: Default::default(),
                data: data(&outcome.last_output),
            },
        },
        TaskStatus::Failed => TaskViewState::Failed {
            last_output: TaskErrorOutput {
                output_type: Default::default(),
                data: data(&outcome.last_output),
            },
        },
        _ => TaskViewState::Cancelled,
    };
    Ok(Some(TaskView {
        task_id: task.task_id.clone(),
        metadata: task.metadata.clone(),
        usage: outcome.usage,
        state,
    }))
}

#[derive(Clone, Debug, PartialEq)]
struct WorkflowToolRunRegistry {
    runs: Vec<WorkflowToolRun>,
    extra: JsonObject,
}

fn parse_registry(value: &JsonValue) -> TaskResult<WorkflowToolRunRegistry> {
    let corrupt = || TaskError::new(CORRUPT_REGISTRY);
    let object = value.as_object().ok_or_else(corrupt)?;
    if object.get("version").and_then(JsonValue::as_u64) != Some(WORKFLOW_TOOL_RUNS_VERSION) {
        return Err(corrupt());
    }
    let runs = object
        .get("runs")
        .and_then(JsonValue::as_array)
        .ok_or_else(corrupt)?;
    let runs = runs
        .iter()
        .map(|run| WorkflowToolRun::from_json(run).ok_or_else(corrupt))
        .collect::<TaskResult<Vec<_>>>()?;
    validate_registry_runs(&runs)?;
    let extra = object
        .iter()
        .filter(|(key, _)| key.as_str() != "version" && key.as_str() != "runs")
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    Ok(WorkflowToolRunRegistry { runs, extra })
}

fn validate_registry_runs(runs: &[WorkflowToolRun]) -> TaskResult<()> {
    let mut identities = HashSet::new();
    let mut tasks = HashSet::new();
    for entry in runs {
        if !identities.insert((entry.origin().turn_id.clone(), entry.call_id().to_string())) {
            return Err(TaskError::new(
                "Corrupt workflow tool run registry: Run identities must be unique.",
            ));
        }
        if let WorkflowToolRun::Background(run) = entry {
            for receipt in run.task.receipt.iter().chain(run.task.references.iter()) {
                let Some(owner) = receipt.task.as_ref() else {
                    return Err(TaskError::new("Task receipt has no native owner."));
                };
                if !owner.matches_result(receipt)
                    || owner.task_id != run.task.task_id
                    || owner.owner_turn_id != run.origin.turn_id
                    || owner.owner_call_id != run.call_id
                    || owner.kind != run.task.metadata.kind
                    || owner.phase != adam_protocol::TaskCallPhase::Receipt
                    || !matches!(
                        receipt.result,
                        adam_protocol::RuntimeActionResult::ToolResult(_)
                    )
                {
                    return Err(TaskError::new(
                        "Task receipt differs from its canonical invocation.",
                    ));
                }
            }
            for reference in &run.task.references {
                if !identities
                    .insert((reference.turn_id.clone(), reference.result.call_id().into()))
                {
                    return Err(TaskError::new(
                        "Task reference call identities must be unique.",
                    ));
                }
            }
        }
        if let Some(task) = entry.task()
            && !tasks.insert(task.task_id.clone())
        {
            return Err(TaskError::new(
                "Corrupt workflow tool run registry: Task ids must be unique.",
            ));
        }
    }
    Ok(())
}

fn read_registry(state: Option<&SessionStateMap>) -> TaskResult<WorkflowToolRunRegistry> {
    if let Some(state) = state
        && (state.contains_key("eve.tasks") || state.contains_key("eve.runtime.workflowToolRuns"))
    {
        return Err(TaskError::new(
            "Unsupported workflow tool run state: start a new session or import its conversation.",
        ));
    }
    match state.and_then(|state| state.get(WORKFLOW_TOOL_RUNS_STATE_KEY)) {
        None => Ok(WorkflowToolRunRegistry {
            runs: Vec::new(),
            extra: JsonObject::new(),
        }),
        Some(raw) => parse_registry(raw),
    }
}

fn registry_to_json(registry: &WorkflowToolRunRegistry) -> JsonValue {
    let mut object = JsonObject::new();
    for (key, value) in &registry.extra {
        object.insert(key.clone(), value.clone());
    }
    object.insert(
        "version".into(),
        JsonValue::from(WORKFLOW_TOOL_RUNS_VERSION),
    );
    object.insert(
        "runs".into(),
        JsonValue::Array(registry.runs.iter().map(WorkflowToolRun::to_json).collect()),
    );
    JsonValue::Object(object)
}

fn write_registry(
    state: Option<&SessionStateMap>,
    registry: WorkflowToolRunRegistry,
) -> TaskResult<Option<SessionStateMap>> {
    let mut next = state.cloned().unwrap_or_default();
    if registry.runs.is_empty() {
        next.remove(WORKFLOW_TOOL_RUNS_STATE_KEY);
        return Ok(if next.is_empty() { None } else { Some(next) });
    }
    validate_registry_runs(&registry.runs)?;
    next.insert(
        WORKFLOW_TOOL_RUNS_STATE_KEY.into(),
        registry_to_json(&registry),
    );
    Ok(Some(next))
}

// Private automatic-delivery state. Task identity, terminal output and usage remain truthful.
const CLEAR_RESULT_DISCARDED_KEY: &str = "resultDiscardedByClear";

pub fn task_results_discarded(task: &WorkflowTaskPayload) -> TaskResult<bool> {
    match task.extra.get(CLEAR_RESULT_DISCARDED_KEY) {
        None => Ok(false),
        Some(JsonValue::Bool(value)) => Ok(*value),
        Some(_) => Err(TaskError::new("Corrupt cleared task delivery state.")),
    }
}

/// A clear consumes automatic results, never the task's status, output or ownership record.
pub fn discard_task_results_for_clear(
    state: Option<&SessionStateMap>,
) -> TaskResult<Option<SessionStateMap>> {
    let mut registry = read_registry(state)?;
    let mut changed = false;
    for run in &mut registry.runs {
        if let WorkflowToolRun::Background(run) = run
            && !task_results_discarded(&run.task)?
        {
            run.task
                .extra
                .insert(CLEAR_RESULT_DISCARDED_KEY.into(), JsonValue::Bool(true));
            changed = true;
        }
    }
    if !changed {
        return Ok(state.cloned());
    }
    write_registry(state, registry)
}

pub fn get_workflow_tool_runs(state: Option<&SessionStateMap>) -> TaskResult<Vec<WorkflowToolRun>> {
    Ok(read_registry(state)?.runs)
}

pub fn get_background_workflow_tool_runs(
    state: Option<&SessionStateMap>,
) -> TaskResult<Vec<BackgroundWorkflowToolRun>> {
    Ok(get_workflow_tool_runs(state)?
        .into_iter()
        .filter_map(|entry| match entry {
            WorkflowToolRun::Background(run) => Some(run),
            WorkflowToolRun::Blocking(_) => None,
        })
        .collect())
}

/// Whether an applicable session-lifetime task has not produced a terminal outcome.
/// All applicable outcomes are validated, including entries after the first working task.
pub fn has_pending_background_workflow_tool_runs(
    state: Option<&SessionStateMap>,
    origin_turn_id: Option<&str>,
) -> TaskResult<bool> {
    let mut pending = false;
    for run in get_background_workflow_tool_runs(state)? {
        if origin_turn_id.is_none_or(|turn_id| run.origin.turn_id == turn_id) {
            pending |= read_workflow_task_view(&run.task)?.is_none();
        }
    }
    Ok(pending)
}

pub fn get_blocking_workflow_tool_runs(
    state: Option<&SessionStateMap>,
    turn_id: Option<&str>,
) -> TaskResult<Vec<BlockingWorkflowToolRun>> {
    Ok(get_workflow_tool_runs(state)?
        .into_iter()
        .filter_map(|entry| match entry {
            WorkflowToolRun::Blocking(run)
                if turn_id.is_none_or(|turn_id| run.origin.turn_id == turn_id) =>
            {
                Some(run)
            }
            _ => None,
        })
        .collect())
}

/// The original turn when every recorded blocking run has the same native owner.
/// No owner is inferred from public history, a later turn, or a background task.
pub fn get_unique_blocking_workflow_turn(
    state: Option<&SessionStateMap>,
) -> TaskResult<Option<String>> {
    let mut runs = get_blocking_workflow_tool_runs(state, None)?.into_iter();
    let Some(first) = runs.next() else {
        return Ok(None);
    };
    let turn = first.origin.turn_id;
    Ok((!turn.is_empty() && runs.all(|run| run.origin.turn_id == turn)).then_some(turn))
}

pub fn find_background_workflow_tool_run(
    state: Option<&SessionStateMap>,
    task_id: &str,
) -> TaskResult<Option<BackgroundWorkflowToolRun>> {
    Ok(get_background_workflow_tool_runs(state)?
        .into_iter()
        .find(|entry| entry.task.task_id == task_id))
}

fn merge_objects(previous: &JsonObject, next: &JsonObject) -> JsonObject {
    let mut merged = previous.clone();
    for (key, value) in next {
        merged.insert(key.clone(), value.clone());
    }
    merged
}

/// The keys of `object` outside `known`, kept verbatim.
fn extra_keys(object: &JsonObject, known: &[&str]) -> JsonObject {
    object
        .iter()
        .filter(|(key, _)| !known.contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

fn merge_json<T: Serialize + serde::de::DeserializeOwned>(previous: &T, next: &T) -> T {
    let previous = serde_json::to_value(previous).expect("serializes");
    let next = serde_json::to_value(next).expect("serializes");
    let merged = merge_objects(
        previous.as_object().expect("object"),
        next.as_object().expect("object"),
    );
    serde_json::from_value(JsonValue::Object(merged)).expect("merged value round-trips")
}

/// Registration is idempotent by originating turn and call; retained task facts survive replay.
pub fn register_workflow_tool_run(
    state: Option<&SessionStateMap>,
    mut entry: WorkflowToolRun,
) -> TaskResult<Option<SessionStateMap>> {
    let mut registry = read_registry(state)?;
    let index = registry.runs.iter().position(|candidate| {
        candidate.origin().turn_id == entry.origin().turn_id
            && candidate.call_id() == entry.call_id()
    });
    let previous = index.map(|index| registry.runs[index].clone());
    if let Some(previous) = &previous
        && (previous.lifetime() != entry.lifetime() || previous.tool_name() != entry.tool_name())
    {
        return Err(TaskError::new(
            "Replayed invocation changed its ownership or tool identity.",
        ));
    }
    if let WorkflowToolRun::Background(run) = &mut entry {
        match previous.as_ref().and_then(WorkflowToolRun::task) {
            Some(previous_task) => {
                if run.task.task_id != previous_task.task_id {
                    return Err(TaskError::new(
                        "Replayed invocation changed its task identity.",
                    ));
                }
                let mut metadata = merge_json(&previous_task.metadata, &run.task.metadata);
                metadata.extra =
                    merge_objects(&previous_task.metadata.extra, &run.task.metadata.extra);
                if previous_task
                    .receipt
                    .as_ref()
                    .zip(run.task.receipt.as_ref())
                    .is_some_and(|(previous, next)| previous != next)
                {
                    return Err(TaskError::new(
                        "Replayed invocation changed its task receipt.",
                    ));
                }
                let mut references = previous_task.references.clone();
                for receipt in &run.task.references {
                    if let Some(previous) = references.iter().find(|previous| {
                        previous.turn_id == receipt.turn_id
                            && previous.result.call_id() == receipt.result.call_id()
                    }) {
                        if previous != receipt {
                            return Err(TaskError::new(
                                "Replayed task reference changed its receipt.",
                            ));
                        }
                    } else {
                        references.push(receipt.clone());
                    }
                }
                run.task = WorkflowTaskPayload {
                    references,
                    receipt: previous_task
                        .receipt
                        .clone()
                        .or_else(|| run.task.receipt.clone()),
                    task_id: run.task.task_id.clone(),
                    metadata,
                    dispatch_context: previous_task.dispatch_context.clone(),
                    activity_work_identity: match (
                        &previous_task.activity_work_identity,
                        &run.task.activity_work_identity,
                    ) {
                        (_, None) => previous_task.activity_work_identity.clone(),
                        (None, Some(next)) => Some(next.clone()),
                        (Some(previous), Some(next)) => Some(merge_json(previous, next)),
                    },
                    cohort_id: previous_task.cohort_id.clone(),
                    outcome: previous_task
                        .outcome
                        .clone()
                        .or_else(|| run.task.outcome.clone()),
                    extra: merge_objects(&previous_task.extra, &run.task.extra),
                };
            }
            None => {
                let pending = registry
                    .runs
                    .iter()
                    .filter_map(WorkflowToolRun::task)
                    .find(|task| task.outcome.is_none());
                run.task.cohort_id = pending.map(|pending| {
                    pending
                        .cohort_id
                        .clone()
                        .unwrap_or_else(|| pending.task_id.clone())
                });
            }
        }
        read_workflow_task_view(&run.task)?;
    }
    match (index, previous) {
        (Some(index), Some(previous)) => {
            let merged = match (&previous, &entry) {
                (WorkflowToolRun::Blocking(previous), WorkflowToolRun::Blocking(next)) => {
                    WorkflowToolRun::Blocking(BlockingWorkflowToolRun {
                        call_id: next.call_id.clone(),
                        tool_name: next.tool_name.clone(),
                        origin: previous.origin.clone(),
                        address: merge_json(&previous.address, &next.address),
                        extra: merge_objects(&previous.extra, &next.extra),
                    })
                }
                (WorkflowToolRun::Background(previous), WorkflowToolRun::Background(next)) => {
                    WorkflowToolRun::Background(BackgroundWorkflowToolRun {
                        call_id: next.call_id.clone(),
                        tool_name: next.tool_name.clone(),
                        origin: previous.origin.clone(),
                        address: merge_json(&previous.address, &next.address),
                        task: next.task.clone(),
                        extra: merge_objects(&previous.extra, &next.extra),
                    })
                }
                _ => unreachable!("lifetime mismatch rejected above"),
            };
            registry.runs[index] = merged;
        }
        _ => registry.runs.push(entry),
    }
    write_registry(state, registry)
}

/// Task payloads remain available for the session lifetime, including after report delivery.
pub fn record_workflow_task_view(
    state: Option<&SessionStateMap>,
    view: &TaskView,
) -> TaskResult<Option<SessionStateMap>> {
    let mut result = serde_json::to_value(view).expect("serializes");
    let result_object = result.as_object_mut().expect("object");
    result_object.remove("taskId");
    result_object.remove("metadata");
    let outcome = parse_task_outcome(&result);
    if view.task_id.is_empty()
        || view.metadata.kind.is_empty()
        || view.metadata.name.is_empty()
        || outcome.is_none()
    {
        return Err(TaskError::new("Invalid terminal workflow task view."));
    }
    let mut registry = read_registry(state)?;
    let Some(index) = registry.runs.iter().position(|entry| {
        entry
            .task()
            .is_some_and(|task| task.task_id == view.task_id)
    }) else {
        return Ok(state.cloned());
    };
    let WorkflowToolRun::Background(entry) = &mut registry.runs[index] else {
        return Ok(state.cloned());
    };
    if !same_task_metadata(&entry.task.metadata, &view.metadata) {
        return Err(TaskError::new(format!(
            "Task view metadata does not match invocation \"{}\".",
            view.task_id
        )));
    }
    // Parent delivery order decides settlement. Replays and late outcomes cannot replace it.
    if read_workflow_task_view(&entry.task)?.is_some() {
        return Ok(state.cloned());
    }
    entry.task.outcome = Some(result);
    write_registry(state, registry)
}

/// Removes only this turn's waiting calls. Session-owned task payloads are never pruned here.
pub fn remove_blocking_workflow_tool_runs(
    state: Option<&SessionStateMap>,
    turn_id: &str,
    call_id: Option<&str>,
) -> TaskResult<Option<SessionStateMap>> {
    let registry = read_registry(state)?;
    let total = registry.runs.len();
    let remaining: Vec<WorkflowToolRun> = registry
        .runs
        .into_iter()
        .filter(|entry| match entry {
            WorkflowToolRun::Blocking(run) => {
                run.origin.turn_id != turn_id
                    || call_id.is_some_and(|call_id| run.call_id != call_id)
            }
            WorkflowToolRun::Background(_) => true,
        })
        .collect();
    if remaining.len() == total {
        return Ok(state.cloned());
    }
    write_registry(
        state,
        WorkflowToolRunRegistry {
            runs: remaining,
            extra: registry.extra,
        },
    )
}

/// Results without an originating turn may bind only when exactly one recorded turn owns the call.
pub fn find_blocking_workflow_tool_run(
    state: Option<&SessionStateMap>,
    call_id: &str,
    turn_id: Option<&str>,
) -> TaskResult<Option<BlockingWorkflowToolRun>> {
    let mut candidates: Vec<BlockingWorkflowToolRun> =
        get_blocking_workflow_tool_runs(state, turn_id)?
            .into_iter()
            .filter(|entry| entry.call_id == call_id)
            .collect();
    Ok(if candidates.len() == 1 {
        candidates.pop()
    } else {
        None
    })
}

/// The turn inbox is shared; a result settles a call only if the turn recorded that run.
pub fn is_inbox_tool_result_from_recorded_workflow_tool_run(
    state: Option<&SessionStateMap>,
    result: &ToolResultActionResult,
) -> TaskResult<bool> {
    Ok(
        find_blocking_workflow_tool_run(state, &result.call_id, None)?
            .is_some_and(|record| record.tool_name == result.tool_name),
    )
}
