//! Allocation-only tool-call identities shared by one Session's provider attempts.
//!
//! Retained IDs reserve names; they never authorize approval, execution, or replay. Only fresh
//! provider stream introductions are renamed. Accepted work and recorded history keep their IDs.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use adam_model::{ModelError, ModelResult, ModelStream, ModelStreamPart};
use adam_protocol::{
    AssistantContentPart, AssistantMessageContent, ModelMessage, RemoteInteractionSubject,
    ToolContentPart,
};
use futures::StreamExt;
use parking_lot::Mutex;

use crate::coordination::{PENDING_COORDINATION_BATCH_KEY, PendingCoordinationBatch};
use crate::error::{HarnessError, HarnessResult};
use crate::handles::store::{AGENT_HANDLES_STATE_KEY, AgentHandle, AgentHandleStore};
use crate::pending_input_batches::{
    LEGACY_PENDING_INPUT_BATCH_KEY, PENDING_INPUT_BATCHES_KEY, PendingInputBatch,
    try_get_pending_input_batches,
};
use crate::proxy_input_requests::{
    PROXY_INPUT_REQUESTS_KEY, ProxyInputRequest, get_proxy_input_requests,
};
use crate::types::HarnessSession;

/// Private allocation state captured before provider callbacks or detached drivers run.
pub type ProviderCallNameReservation = Arc<
    dyn Fn(String, Vec<String>) -> futures::future::BoxFuture<'static, ModelResult<String>>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub struct ProviderCallIds {
    session_id: String,
    taken: Arc<Mutex<HashSet<String>>>,
    reservation: Option<ProviderCallNameReservation>,
}

impl std::fmt::Debug for ProviderCallIds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderCallIds")
            .field("session_id", &self.session_id)
            .field("reserved", &self.taken.lock().len())
            .finish_non_exhaustive()
    }
}

tokio::task_local! {
    static CURRENT: ProviderCallIds;
}

fn invalid_seed() -> HarnessError {
    HarnessError::type_error("The retained provider tool-call identities could not be verified.")
}

impl ProviderCallIds {
    /// An empty session ID is an ephemeral standalone model/Harness allocation scope.
    /// Native Session installation separately verifies its actual nonempty fixed-run identity.
    pub fn new(session_id: &str, taken: impl IntoIterator<Item = String>) -> HarnessResult<Self> {
        let ids = Self {
            session_id: session_id.into(),
            taken: Arc::default(),
            reservation: None,
        };
        ids.include_ids(taken)?;
        Ok(ids)
    }

    /// Native Sessions reserve names in their indexed current store, not a replayed transcript.
    pub fn with_reservation(mut self, reservation: ProviderCallNameReservation) -> Self {
        self.reservation = Some(reservation);
        self
    }

    /// Used once when importing a verified legacy Session into indexed allocation.
    pub fn reserved_ids(&self) -> Vec<String> {
        self.taken.lock().iter().cloned().collect()
    }

    pub fn for_session(session: &HarnessSession) -> HarnessResult<Self> {
        let ids = Self::new(&session.session_id, [])?;
        ids.include_session(session)?;
        Ok(ids)
    }

    /// Reserves exact native/public IDs without treating them as an operation registry.
    pub fn include_ids(&self, ids: impl IntoIterator<Item = String>) -> HarnessResult<()> {
        let ids: Vec<_> = ids.into_iter().collect();
        if ids.iter().any(String::is_empty) {
            return Err(invalid_seed());
        }
        self.taken.lock().extend(ids);
        Ok(())
    }

    /// Reads typed raw messages, including calls omitted by a projected provider prompt.
    pub fn include_messages(&self, messages: &[ModelMessage]) -> HarnessResult<()> {
        let mut ids = Vec::new();
        for message in messages {
            match message {
                ModelMessage::Assistant {
                    content: AssistantMessageContent::Parts(parts),
                    ..
                } => {
                    ids.extend(parts.iter().filter_map(|part| match part {
                        AssistantContentPart::ToolCall { tool_call_id, .. }
                        | AssistantContentPart::ToolResult { tool_call_id, .. }
                        | AssistantContentPart::ToolApprovalRequest { tool_call_id, .. } => {
                            Some(tool_call_id.clone())
                        }
                        _ => None,
                    }));
                }
                ModelMessage::Tool { content, .. } => {
                    ids.extend(content.iter().filter_map(|part| match part {
                        ToolContentPart::ToolResult { tool_call_id, .. } => {
                            Some(tool_call_id.clone())
                        }
                        _ => None,
                    }));
                }
                _ => {}
            }
        }
        self.include_ids(ids)
    }

    pub fn include_session(&self, session: &HarnessSession) -> HarnessResult<()> {
        if self.session_id != session.session_id {
            return Err(invalid_seed());
        }
        self.include_messages(&session.history)?;
        let Some(state) = session.state.as_ref() else {
            return Ok(());
        };
        // This accessor checks request ownership invariants. Also decode every present row:
        // its legacy coercion intentionally drops malformed rows, which cannot mean no IDs here.
        try_get_pending_input_batches(Some(state))?;
        for key in [PENDING_INPUT_BATCHES_KEY, LEGACY_PENDING_INPUT_BATCH_KEY] {
            let Some(value) = state.get(key) else {
                continue;
            };
            let batches: Vec<PendingInputBatch> = if key == PENDING_INPUT_BATCHES_KEY {
                serde_json::from_value(value.clone()).map_err(|_| invalid_seed())?
            } else {
                vec![serde_json::from_value(value.clone()).map_err(|_| invalid_seed())?]
            };
            for batch in batches {
                self.include_messages(&batch.response_messages)?;
                self.include_ids(
                    batch
                        .requests
                        .into_iter()
                        .flat_map(|request| [request.request_id, request.action.call_id]),
                )?;
                self.include_ids(batch.turn_tools.into_keys())?;
                self.include_ids(
                    batch
                        .workflow_calls
                        .into_iter()
                        .flat_map(|(id, draft)| [id, draft.task.call_id]),
                )?;
            }
        }
        if let Some(value) = state.get(PENDING_COORDINATION_BATCH_KEY) {
            let batch: PendingCoordinationBatch =
                serde_json::from_value(value.clone()).map_err(|_| invalid_seed())?;
            self.include_messages(&batch.response_messages)?;
            self.include_ids(
                batch
                    .runtime_actions
                    .into_iter()
                    .map(|action| action.call_id),
            )?;
            self.include_ids(batch.tasks.into_iter().map(|task| task.call_id))?;
        }
        if let Some(value) = state.get(PROXY_INPUT_REQUESTS_KEY) {
            let raw = value.as_object().ok_or_else(invalid_seed)?;
            let declared: HashMap<String, ProxyInputRequest> =
                serde_json::from_value(value.clone()).map_err(|_| invalid_seed())?;
            let routes = get_proxy_input_requests(Some(state));
            if routes.len() != raw.len()
                || routes.iter().any(|(id, route)| {
                    declared.get(id).is_some_and(|raw| raw.batch.is_some()) && route.batch.is_none()
                })
            {
                return Err(invalid_seed());
            }
            self.include_ids(routes.keys().cloned())?;
            for route in routes.into_values() {
                let mut ids = Vec::new();
                if let Some(owner) = route.request_owner {
                    ids.push(owner.call_id);
                }
                if let Some(owner) = route.remote_interaction {
                    ids.push(owner.call_id);
                    if let RemoteInteractionSubject::Call { call_id } = owner.subject {
                        ids.push(call_id);
                    }
                    if let Some(call) = owner.origin.and_then(|origin| origin.call) {
                        ids.push(call.call_id);
                    }
                }
                if let Some(batch) = route.batch {
                    ids.extend(batch.request_ids);
                    ids.extend(batch.approval_request_ids);
                }
                self.include_ids(ids)?;
            }
        }
        if let Some(value) = state.get(AGENT_HANDLES_STATE_KEY) {
            let store: AgentHandleStore =
                serde_json::from_value(value.clone()).map_err(|_| invalid_seed())?;
            let ids = store.handles.into_iter().filter_map(|handle| match handle {
                AgentHandle::Starting { operation, .. }
                | AgentHandle::Running { operation, .. } => Some(operation.call_id().to_string()),
                AgentHandle::Reserved { call_id, .. } | AgentHandle::Claimed { call_id, .. } => {
                    call_id
                }
                AgentHandle::Parked { .. } | AgentHandle::Available { .. } => None,
            });
            self.include_ids(ids)?;
        }
        Ok(())
    }

    pub fn current(session_id: &str) -> HarnessResult<Option<Self>> {
        CURRENT
            .try_with(|ids| {
                if ids.session_id != session_id {
                    Err(invalid_seed())
                } else {
                    Ok(Some(ids.clone()))
                }
            })
            .unwrap_or(Ok(None))
    }

    /// The driver captures this before spawning; it does not infer identity from model metadata.
    pub fn captured() -> Option<Self> {
        CURRENT.try_with(Clone::clone).ok()
    }

    pub fn scope<F: Future>(&self, future: F) -> impl Future<Output = F::Output> {
        CURRENT.scope(self.clone(), future)
    }

    pub fn sync_scope<T>(&self, call: impl FnOnce() -> T) -> T {
        CURRENT.sync_scope(self.clone(), call)
    }

    /// Transforms the returned stream, leaving the actual model/transport and usage owner intact.
    pub fn normalize(&self, stream: ModelStream) -> ModelStream {
        self.normalize_with_history(stream, &[])
    }

    pub(crate) fn normalize_with_history(
        &self,
        stream: ModelStream,
        messages: &[ModelMessage],
    ) -> ModelStream {
        self.normalize_with_native_history(
            stream,
            messages,
            crate::usage_handoff::current_session_delivery_sink(),
        )
    }

    pub(crate) fn normalize_with_native_history(
        &self,
        stream: ModelStream,
        messages: &[ModelMessage],
        native: Option<Arc<dyn crate::usage_handoff::SessionDeliveryDecisionSink>>,
    ) -> ModelStream {
        futures::stream::unfold(
            (
                stream,
                RenamedCalls::new(self.clone(), messages).with_native(native),
                false,
            ),
            |(mut stream, mut calls, stopped)| async move {
                if stopped {
                    return None;
                }
                let part = stream.next().await?;
                let (part, stopped) = match part {
                    Ok(part) => {
                        let reference = match &part {
                            ModelStreamPart::ToolResult { tool_call_id, .. } => {
                                Some(tool_call_id.clone())
                            }
                            _ => None,
                        };
                        let result = match calls.native_reference(&part) {
                            Some((id, name)) => calls.resolve_native(part, id, name).await,
                            None => calls.apply(part).await,
                        };
                        match result {
                            Ok(part) => {
                                if let Some(id) = reference {
                                    calls.referenced.insert(id);
                                }
                                (Ok(part), false)
                            }
                            Err(error) => (Err(error), true),
                        }
                    }
                    Err(error) => (Err(error), false),
                };
                Some((part, (stream, calls, stopped)))
            },
        )
        .boxed()
    }

    async fn introduce(&self, raw: &str) -> ModelResult<String> {
        if raw.is_empty() {
            return Err(invalid_reference());
        }
        if let Some(reservation) = &self.reservation {
            let known = self.reserved_ids();
            let next = reservation(raw.into(), known).await?;
            if next.is_empty() {
                return Err(invalid_reference());
            }
            self.taken.lock().insert(next.clone());
            return Ok(next);
        }
        let mut taken = self.taken.lock();
        let mut next = raw.to_string();
        let mut suffix = 2usize;
        while taken.contains(&next) {
            next = format!("{raw}_{suffix}");
            suffix = suffix.checked_add(1).ok_or_else(invalid_reference)?;
        }
        taken.insert(next.clone());
        Ok(next)
    }
}

fn invalid_reference() -> ModelError {
    ModelError::other("A provider tool-call reference is unknown or ambiguous in this response.")
}

struct CurrentCall {
    id: String,
    tool_name: String,
    phase: CallPhase,
    // A result is a reference, not another introduction. More than one unresolved raw
    // introduction leaves it unbound even when the provider did not mark either call executed.
    result_ambiguous: bool,
}

enum CallPhase {
    Input {
        ended: bool,
    },
    Called {
        provider_executed: bool,
        provider_result_pending: bool,
    },
}

struct RenamedCalls {
    ids: ProviderCallIds,
    current: HashMap<String, CurrentCall>,
    deferred: HashMap<String, String>,
    // Retained messages can deny an ambiguous/mismatched reference, never authorize one.
    history_names: HashMap<String, Option<String>>,
    referenced: HashSet<String>,
    native: Option<Arc<dyn crate::usage_handoff::SessionDeliveryDecisionSink>>,
}

impl RenamedCalls {
    fn new(ids: ProviderCallIds, messages: &[ModelMessage]) -> Self {
        // Only a unique unresolved provider introduction in this invocation's typed messages
        // permits an unchanged data reference. The allocation set carries no such authority.
        let mut introduced = HashMap::new();
        let mut answered = HashSet::new();
        for message in messages {
            match message {
                ModelMessage::Assistant {
                    content: AssistantMessageContent::Parts(parts),
                    ..
                } => {
                    for part in parts {
                        match part {
                            AssistantContentPart::ToolCall {
                                tool_call_id,
                                tool_name,
                                provider_executed,
                                ..
                            } => {
                                let name =
                                    (*provider_executed == Some(true)).then(|| tool_name.clone());
                                introduced
                                    .entry(tool_call_id.clone())
                                    .and_modify(|prior| *prior = None)
                                    .or_insert(name);
                            }
                            AssistantContentPart::ToolResult { tool_call_id, .. }
                            | AssistantContentPart::ToolApprovalRequest { tool_call_id, .. } => {
                                answered.insert(tool_call_id.clone());
                            }
                            _ => {}
                        }
                    }
                }
                ModelMessage::Tool { content, .. } => {
                    for part in content {
                        if let ToolContentPart::ToolResult { tool_call_id, .. } = part {
                            answered.insert(tool_call_id.clone());
                        }
                    }
                }
                _ => {}
            }
        }
        let deferred = introduced
            .iter()
            .filter_map(|(id, name)| {
                name.as_ref()
                    .filter(|_| !answered.contains(id))
                    .map(|name| (id.clone(), name.clone()))
            })
            .collect();
        Self {
            ids,
            current: HashMap::new(),
            deferred,
            history_names: introduced,
            referenced: HashSet::new(),
            native: None,
        }
    }

    fn with_native(
        self,
        native: Option<Arc<dyn crate::usage_handoff::SessionDeliveryDecisionSink>>,
    ) -> Self {
        let native = native.filter(|sink| {
            !self.ids.session_id.is_empty()
                && sink
                    .provider_call_owner()
                    .is_some_and(|owner| owner.run_id == self.ids.session_id)
        });
        Self { native, ..self }
    }

    fn native_reference(&self, part: &ModelStreamPart) -> Option<(String, String)> {
        let ModelStreamPart::ToolResult {
            tool_call_id,
            tool_name,
            ..
        } = part
        else {
            return None;
        };
        if self.native.is_none()
            || tool_call_id.is_empty()
            || tool_name.is_empty()
            || self.current.contains_key(tool_call_id)
            || self.deferred.contains_key(tool_call_id)
            || self.referenced.contains(tool_call_id)
            || self
                .history_names
                .get(tool_call_id)
                .is_some_and(|name| name.as_deref() != Some(tool_name.as_str()))
        {
            return None;
        }
        Some((tool_call_id.clone(), tool_name.clone()))
    }

    fn resolve_native<'a>(
        &'a self,
        part: ModelStreamPart,
        id: String,
        name: String,
    ) -> futures::future::BoxFuture<'a, ModelResult<ModelStreamPart>> {
        Box::pin(async move {
            use crate::usage_handoff::ProviderCallLookup;
            let sink = self.native.as_ref().ok_or_else(invalid_reference)?;
            let descriptor = match sink.lookup_provider_call(&id, None, &name).await.map_err(
                |error| match error {
                    HarnessError::TurnCancelled { .. } | HarnessError::GenerationSteered => {
                        ModelError::Aborted
                    }
                    other => ModelError::other(other.to_string()),
                },
            )? {
                ProviderCallLookup::Pending(descriptor)
                | ProviderCallLookup::Settled(descriptor) => descriptor,
                ProviderCallLookup::Unavailable | ProviderCallLookup::Absent => {
                    return Err(invalid_reference());
                }
            };
            let source = descriptor.source();
            let original_name = match &source.request {
                adam_protocol::RuntimeActionRequest::LoadSkill { .. } => "load_skill",
                adam_protocol::RuntimeActionRequest::ToolCall { tool_name, .. }
                | adam_protocol::RuntimeActionRequest::WorkflowToolCall { tool_name, .. } => {
                    tool_name
                }
                adam_protocol::RuntimeActionRequest::SubagentCall { name, .. }
                | adam_protocol::RuntimeActionRequest::RemoteAgentCall { name, .. } => name,
            };
            if descriptor.owner().run_id != self.ids.session_id
                || descriptor.owner().step_id.is_empty()
                || descriptor.owner().attempt == 0
                || source.request.call_id() != id
                || source.request.parent_call_id().is_some()
                || original_name != name
            {
                return Err(invalid_reference());
            }
            // Native lookup validates the complete private source. This is only the same
            // recorded reference; it allocates no ID and grants no replay or execution.
            Ok(part)
        })
    }

    async fn introduce(
        &mut self,
        raw: &str,
        tool_name: &str,
        phase: CallPhase,
    ) -> ModelResult<String> {
        if self.current.get(raw).is_some_and(|call| {
            matches!(
                call.phase,
                CallPhase::Input { .. }
                    | CallPhase::Called {
                        provider_executed: true,
                        provider_result_pending: true,
                    }
            )
        }) {
            return Err(invalid_reference());
        }
        let result_ambiguous = self.deferred.contains_key(raw)
            || self.current.get(raw).is_some_and(|call| {
                call.result_ambiguous
                    || matches!(
                        call.phase,
                        CallPhase::Called {
                            provider_result_pending: true,
                            ..
                        }
                    )
            });
        let id = self.ids.introduce(raw).await?;
        self.current.insert(
            raw.into(),
            CurrentCall {
                id: id.clone(),
                tool_name: tool_name.into(),
                phase,
                result_ambiguous,
            },
        );
        Ok(id)
    }

    async fn apply(&mut self, mut part: ModelStreamPart) -> ModelResult<ModelStreamPart> {
        match &mut part {
            ModelStreamPart::ToolInputStart { id, tool_name, .. } => {
                *id = self
                    .introduce(id, tool_name, CallPhase::Input { ended: false })
                    .await?;
            }
            ModelStreamPart::ToolInputDelta { id, .. } => {
                let call = self.current.get(id).ok_or_else(invalid_reference)?;
                if !matches!(call.phase, CallPhase::Input { ended: false }) {
                    return Err(invalid_reference());
                }
                *id = call.id.clone();
            }
            ModelStreamPart::ToolInputEnd { id } => {
                let call = self.current.get_mut(id).ok_or_else(invalid_reference)?;
                if !matches!(call.phase, CallPhase::Input { ended: false }) {
                    return Err(invalid_reference());
                }
                call.phase = CallPhase::Input { ended: true };
                *id = call.id.clone();
            }
            ModelStreamPart::ToolCall {
                tool_call_id,
                provider_executed,
                tool_name,
                ..
            } => {
                let phase = CallPhase::Called {
                    provider_executed: *provider_executed,
                    // The owning stream accepts a known ToolResult regardless of this flag.
                    // Track unresolved references separately from provider execution metadata.
                    provider_result_pending: true,
                };
                if let Some(call) = self.current.get_mut(tool_call_id)
                    && matches!(call.phase, CallPhase::Input { .. })
                {
                    if call.tool_name != *tool_name {
                        return Err(invalid_reference());
                    }
                    call.phase = phase;
                    *tool_call_id = call.id.clone();
                } else {
                    *tool_call_id = self.introduce(tool_call_id, tool_name, phase).await?;
                }
            }
            ModelStreamPart::ToolResult {
                tool_call_id,
                tool_name,
                ..
            } => {
                let Some(call) = self.current.get_mut(tool_call_id) else {
                    let name = self
                        .deferred
                        .remove(tool_call_id)
                        .ok_or_else(invalid_reference)?;
                    if name != *tool_name {
                        return Err(invalid_reference());
                    }
                    return Ok(part);
                };
                if call.result_ambiguous || call.tool_name != *tool_name {
                    return Err(invalid_reference());
                }
                match &mut call.phase {
                    CallPhase::Called {
                        provider_result_pending,
                        ..
                    } if *provider_result_pending => {
                        *provider_result_pending = false;
                    }
                    _ => return Err(invalid_reference()),
                }
                *tool_call_id = call.id.clone();
            }
            _ => {}
        }
        Ok(part)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_model::{FinishReason, ModelUsage, ResponseMetadata};
    use serde_json::json;

    fn call(id: &str, value: u64, provider_executed: bool) -> ModelStreamPart {
        ModelStreamPart::ToolCall {
            tool_call_id: id.into(),
            tool_name: "tool".into(),
            input: json!({"value": value}),
            raw_input: format!(" {{\"value\": {value}}} "),
            provider_executed,
            invalid: None,
            provider_metadata: Some(json!({"signed": "unchanged"}).as_object().unwrap().clone()),
        }
    }

    async fn transform(
        ids: &ProviderCallIds,
        parts: Vec<ModelStreamPart>,
    ) -> Vec<ModelResult<ModelStreamPart>> {
        ids.normalize(futures::stream::iter(parts.into_iter().map(Ok)).boxed())
            .collect()
            .await
    }

    #[tokio::test]
    async fn bare_calls_are_unique_and_all_other_fields_are_unchanged() {
        let ids = ProviderCallIds::new("session", ["same_2".into()]).unwrap();
        let first = call("same", 1, false);
        let mut second = call("same", 2, false);
        let output = transform(&ids, vec![first.clone(), second.clone()]).await;
        assert_eq!(output[0].as_ref().unwrap(), &first);
        if let ModelStreamPart::ToolCall { tool_call_id, .. } = &mut second {
            *tool_call_id = "same_3".into();
        }
        assert_eq!(output[1].as_ref().unwrap(), &second);
        let third = transform(&ids, vec![call("same", 3, false)]).await;
        assert!(
            matches!(&third[0], Ok(ModelStreamPart::ToolCall {tool_call_id,..}) if tool_call_id=="same_4")
        );
    }

    #[tokio::test]
    async fn a_unique_known_result_does_not_require_a_provider_executed_call_flag() {
        for reserved in [false, true] {
            for is_error in [false, true] {
                let ids = ProviderCallIds::new(
                    "session",
                    if reserved { vec!["raw".into()] } else { vec![] },
                )
                .unwrap();
                let introduced = call("raw", 17, false);
                let result = ModelStreamPart::ToolResult {
                    tool_call_id: "raw".into(),
                    tool_name: "tool".into(),
                    result: json!({"original":"result", "isError":is_error}),
                    is_error,
                };
                let output = transform(&ids, vec![introduced.clone(), result.clone()]).await;
                let normalized = if reserved { "raw_2" } else { "raw" };
                let mut expected_call = introduced;
                if let ModelStreamPart::ToolCall { tool_call_id, .. } = &mut expected_call {
                    *tool_call_id = normalized.into();
                }
                let mut expected_result = result;
                if let ModelStreamPart::ToolResult { tool_call_id, .. } = &mut expected_result {
                    *tool_call_id = normalized.into();
                }
                assert_eq!(output.len(), 2);
                assert_eq!(output[0].as_ref().unwrap(), &expected_call);
                assert_eq!(output[1].as_ref().unwrap(), &expected_result);
            }
        }
    }

    #[tokio::test]
    async fn sequential_streams_and_provider_error_results_follow_the_introduction() {
        let ids = ProviderCallIds::new("session", ["raw".into()]).unwrap();
        let mut parts = Vec::new();
        for index in 0..2 {
            parts.extend([
                ModelStreamPart::ToolInputStart {
                    id: "raw".into(),
                    tool_name: "tool".into(),
                    provider_executed: true,
                },
                ModelStreamPart::ToolInputDelta {
                    id: "raw".into(),
                    delta: "{}".into(),
                },
                ModelStreamPart::ToolInputEnd { id: "raw".into() },
                call("raw", index, true),
                ModelStreamPart::ToolResult {
                    tool_call_id: "raw".into(),
                    tool_name: "tool".into(),
                    result: json!({"result":index}),
                    is_error: index == 1,
                },
            ]);
        }
        let output = transform(&ids, parts).await;
        assert_eq!(output.len(), 10);
        for (index, part) in output.iter().enumerate() {
            let expected = if index < 5 { "raw_2" } else { "raw_3" };
            let id = match part.as_ref().unwrap() {
                ModelStreamPart::ToolInputStart { id, .. }
                | ModelStreamPart::ToolInputDelta { id, .. }
                | ModelStreamPart::ToolInputEnd { id } => id,
                ModelStreamPart::ToolCall { tool_call_id, .. }
                | ModelStreamPart::ToolResult { tool_call_id, .. } => tool_call_id,
                _ => panic!("a tool reference"),
            };
            assert_eq!(id, expected);
        }
        assert!(matches!(
            &output[9],
            Ok(ModelStreamPart::ToolResult { is_error: true, .. })
        ));
    }

    #[tokio::test]
    async fn metadata_finish_and_opaque_parts_pass_through_verbatim() {
        let ids = ProviderCallIds::new("session", []).unwrap();
        let parts = vec![
            ModelStreamPart::ResponseMetadata(ResponseMetadata {
                id: Some("provider-original".into()),
                model_id: Some("original-model".into()),
                timestamp: None,
            }),
            ModelStreamPart::Custom {
                kind: "provider.signature".into(),
                provider_metadata: Some(json!({"bytes":"opaque"}).as_object().unwrap().clone()),
            },
            ModelStreamPart::Finish {
                finish_reason: FinishReason::Stop,
                usage: ModelUsage {
                    input_tokens: 7,
                    output_tokens: 3,
                    ..Default::default()
                },
                provider_metadata: None,
            },
        ];
        let output = transform(&ids, parts.clone()).await;
        assert_eq!(
            output.into_iter().map(Result::unwrap).collect::<Vec<_>>(),
            parts
        );
    }

    #[tokio::test]
    async fn unknown_and_overlapping_references_refuse_and_stop_the_stream() {
        let start = || ModelStreamPart::ToolInputStart {
            id: "raw".into(),
            tool_name: "tool".into(),
            provider_executed: false,
        };
        for parts in [
            vec![
                ModelStreamPart::ToolInputDelta {
                    id: "raw".into(),
                    delta: "{}".into(),
                },
                call("after", 0, false),
            ],
            vec![start(), start(), call("after", 0, false)],
            vec![
                call("raw", 0, true),
                call("raw", 1, true),
                call("after", 0, false),
            ],
            vec![
                call("raw", 0, false),
                call("raw", 1, false),
                ModelStreamPart::ToolResult {
                    tool_call_id: "raw".into(),
                    tool_name: "tool".into(),
                    result: json!({"late": true}),
                    is_error: false,
                },
                call("after", 0, false),
            ],
            vec![
                ModelStreamPart::ToolResult {
                    tool_call_id: "old".into(),
                    tool_name: "tool".into(),
                    result: json!(0),
                    is_error: false,
                },
                call("after", 0, false),
            ],
        ] {
            let ids = ProviderCallIds::new("session", ["old".into()]).unwrap();
            let output = transform(&ids, parts).await;
            assert!(output.last().unwrap().is_err());
            assert!(output.len() <= 3);
            assert!(!output.iter().any(|part| matches!(part,Ok(ModelStreamPart::ToolCall{tool_call_id,..}) if tool_call_id=="after")));
        }
    }

    #[tokio::test]
    async fn deferred_results_require_one_matching_unanswered_provider_introduction() {
        let introduction = serde_json::json!({"role":"assistant","content":[{
            "type":"tool-call","toolCallId":"old","toolName":"tool",
            "providerExecuted":true,"input":{"original":17}
        }]});
        let later_user = serde_json::json!({"role":"user","content":"Later input"});
        let result = ModelStreamPart::ToolResult {
            tool_call_id: "old".into(),
            tool_name: "tool".into(),
            result: json!({"actual":"unchanged"}),
            is_error: false,
        };
        let messages: Vec<ModelMessage> =
            serde_json::from_value(json!([introduction.clone(), later_user.clone()])).unwrap();
        let ids = ProviderCallIds::new("session", ["old".into()]).unwrap();
        let mut calls = RenamedCalls::new(ids.clone(), &messages);
        assert_eq!(calls.apply(result.clone()).await.unwrap(), result);
        assert!(
            calls.apply(result.clone()).await.is_err(),
            "one result reference only"
        );
        let mut wrong_name = result.clone();
        if let ModelStreamPart::ToolResult { tool_name, .. } = &mut wrong_name {
            *tool_name = "different".into();
        }
        assert!(
            RenamedCalls::new(ids.clone(), &messages)
                .apply(wrong_name)
                .await
                .is_err()
        );
        let answered = json!({"role":"tool","content":[{
            "type":"tool-result","toolCallId":"old","toolName":"tool",
            "output":{"type":"text","value":"already recorded"}
        }]});
        let mut local = introduction.clone();
        local["content"][0]["providerExecuted"] = json!(false);
        for raw in [
            json!([
                introduction.clone(),
                introduction.clone(),
                later_user.clone()
            ]),
            json!([introduction.clone(), answered, later_user.clone()]),
            json!([local, later_user]),
        ] {
            let messages: Vec<ModelMessage> = serde_json::from_value(raw).unwrap();
            assert!(
                RenamedCalls::new(ids.clone(), &messages)
                    .apply(result.clone())
                    .await
                    .is_err()
            );
        }
        let mut calls = RenamedCalls::new(ids, &messages);
        let renamed = calls.apply(call("old", 0, false)).await.unwrap();
        assert!(
            matches!(renamed,ModelStreamPart::ToolCall{tool_call_id,..} if tool_call_id=="old_2")
        );
        assert!(
            calls.apply(result).await.is_err(),
            "a new introduction makes the raw reference ambiguous"
        );
    }

    #[tokio::test]
    async fn scopes_are_session_bound_and_the_capture_shares_allocations() {
        let ids = ProviderCallIds::new("one", []).unwrap();
        ids.scope(async {
            assert!(ProviderCallIds::current("other").is_err());
            let captured = ProviderCallIds::captured().unwrap();
            let first = transform(&captured, vec![call("same", 1, false)]).await;
            assert!(first[0].is_ok());
        })
        .await;
        assert!(ProviderCallIds::current("one").unwrap().is_none());
        let next = ids.sync_scope(ProviderCallIds::captured).unwrap();
        assert!(
            matches!(&transform(&next,vec![call("same",2,false)]).await[0],Ok(ModelStreamPart::ToolCall{tool_call_id,..}) if tool_call_id=="same_2")
        );
    }

    #[tokio::test]
    async fn raw_history_and_typed_held_calls_reserve_names_without_rewriting_owners() {
        let history: Vec<ModelMessage> = serde_json::from_value(json!([
            {"role":"assistant","content":[
                {"type":"tool-call","toolCallId":"raw-history","toolName":"tool","input":{"callId":"payload-only"}},
                {"type":"tool-approval-request","approvalId":"approval","toolCallId":"approval-call"}
            ]},
            {"role":"tool","content":[{"type":"tool-result","toolCallId":"result-call","toolName":"tool","output":{"type":"text","value":"done"}}]}
        ])).unwrap();
        let session = HarnessSession {session_id:"session".into(),history: history.into(),..Default::default()}
            .with_state_entry(PENDING_INPUT_BATCHES_KEY,json!([{
                "requests":[{"requestId":"pending-request","kind":"tool-approval","prompt":"Approve","action":{"callId":"pending-call","toolName":"tool","input":{}}}],
                "responseMessages":[]
            }]))
            .with_state_entry(PENDING_COORDINATION_BATCH_KEY,json!({
                "runtimeActions":[{"callId":"coord-call","toolName":"tool","input":{}}],
                "tasks":[],"responseMessages":[],"event":{"turnId":"turn","sequence":1,"stepIndex":0}
            }))
            .with_state_entry(PROXY_INPUT_REQUESTS_KEY,json!({"proxy-request":{
                "childContinuationToken":"child","kind":"tool-approval",
                "requestOwner":{"callId":"proxy-call","childSessionId":"child","turnId":"child-turn"}
            }}))
            .with_state_entry(AGENT_HANDLES_STATE_KEY,json!({"handles":[{
                "phase":"reserved","identity":{"id":"agent","name":"child","nodeId":"node"},
                "operationId":"operation","callId":"handle-call","ownerId":"owner"
            }]}));
        let before = session.clone();
        let ids = ProviderCallIds::for_session(&session).unwrap();
        let reserved = [
            "raw-history",
            "approval-call",
            "result-call",
            "pending-request",
            "pending-call",
            "coord-call",
            "proxy-request",
            "proxy-call",
            "handle-call",
        ];
        let parts = reserved
            .iter()
            .map(|id| call(id, 0, false))
            .chain([call("payload-only", 0, false)])
            .collect();
        let result = transform(&ids, parts).await;
        for (raw, part) in reserved.iter().zip(&result) {
            assert!(
                matches!(part,Ok(ModelStreamPart::ToolCall{tool_call_id,..}) if tool_call_id==&format!("{raw}_2"))
            );
        }
        assert!(
            matches!(result.last().unwrap(),Ok(ModelStreamPart::ToolCall{tool_call_id,..}) if tool_call_id=="payload-only")
        );
        assert_eq!(
            session, before,
            "allocation does not mutate held execution ownership"
        );
    }

    #[test]
    fn present_malformed_held_ids_are_not_an_empty_seed() {
        for key in [
            PENDING_INPUT_BATCHES_KEY,
            PENDING_COORDINATION_BATCH_KEY,
            PROXY_INPUT_REQUESTS_KEY,
            AGENT_HANDLES_STATE_KEY,
        ] {
            let session = HarnessSession {
                session_id: "session".into(),
                ..Default::default()
            }
            .with_state_entry(key, json!({"malformed":true}));
            assert!(ProviderCallIds::for_session(&session).is_err(), "{key}");
        }
        let nested = HarnessSession {session_id:"session".into(),..Default::default()}
            .with_state_entry(PROXY_INPUT_REQUESTS_KEY,json!({"held":{
                "childContinuationToken":"child", "kind":"question",
                "batch":{"requestIds":["child-request"],"approvalRequestIds":["unknown-child-request"]}
            }}));
        assert!(ProviderCallIds::for_session(&nested).is_err());
        assert!(
            ProviderCallIds::new("one", [])
                .unwrap()
                .include_session(&HarnessSession {
                    session_id: "two".into(),
                    ..Default::default()
                })
                .is_err()
        );
    }
}
