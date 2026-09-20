//! Proxy routes for descendant-owned input requests (`harness/proxy-input-requests.ts`).

use adam_protocol::inbox::SessionInboxAddress;
use adam_protocol::network_address::is_loopback_hostname;
use adam_protocol::{InputRequestKind, JsonValue, SubagentInputRequestHookPayload};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::types::{HarnessSession, SessionStateMap, normalize_state, state_entry};

pub const PROXY_INPUT_REQUESTS_KEY: &str = "eve.runtime.proxyInputRequests";

/// Marks a continuation token as a bare hook a workflow tool run created for one request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnswerHookRoute {
    pub run_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyInputRequestBatch {
    pub approval_request_ids: Vec<String>,
    pub request_ids: Vec<String>,
}

/// Routing and control metadata for one descendant-owned input request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProxyInputRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answer_hook: Option<AnswerHookRoute>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch: Option<ProxyInputRequestBatch>,
    pub child_continuation_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_session_inbox: Option<SessionInboxAddress>,
    /// Child-local id restored before forwarding a namespaced task response.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_request_id: Option<String>,
    /// Trusted parent-derived capability URL for a remote task child.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_response_url: Option<String>,
    pub kind: InputRequestKind,
    /// Present when the route is authorized by a parent-owned durable task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
}

/// Parent-visible id for one task-owned child-local input request.
pub fn create_task_input_request_id(task_id: &str, child_request_id: &str) -> String {
    format!("{task_id}:{child_request_id}")
}

/// The proxy-routing map as a fresh map.
pub fn get_proxy_input_requests(
    state: Option<&SessionStateMap>,
) -> IndexMap<String, ProxyInputRequest> {
    read_map(state)
}

pub fn has_proxy_input_requests(state: Option<&SessionStateMap>) -> bool {
    !read_map(state).is_empty()
}

/// Replaces prior entries for `for_child_continuation_token` with the provided ones.
pub fn upsert_proxy_input_requests(
    session: &HarnessSession,
    entries: &[(String, ProxyInputRequest)],
    for_child_continuation_token: &str,
) -> HarnessSession {
    session.with_state(upsert_proxy_input_request_state(
        entries,
        for_child_continuation_token,
        session.state.as_ref(),
    ))
}

/// State-only variant for control-plane steps that already hold a durable projection.
pub fn upsert_proxy_input_request_state(
    entries: &[(String, ProxyInputRequest)],
    for_child_continuation_token: &str,
    state: Option<&SessionStateMap>,
) -> Option<SessionStateMap> {
    let mut next: IndexMap<String, ProxyInputRequest> = IndexMap::new();
    for (request_id, route) in read_map(state) {
        if route.child_continuation_token != for_child_continuation_token {
            next.insert(request_id, route);
        }
    }
    for (request_id, route) in entries {
        next.insert(request_id.clone(), route.clone());
    }
    let mut state = state.cloned().unwrap_or_default();
    if next.is_empty() {
        state.remove(PROXY_INPUT_REQUESTS_KEY);
    } else {
        state.insert(
            PROXY_INPUT_REQUESTS_KEY.into(),
            serde_json::to_value(next).expect("serializes"),
        );
    }
    normalize_state(Some(state))
}

/// Removes every entry for `child_continuation_token`.
pub fn clear_proxy_input_requests_for_child(
    session: &HarnessSession,
    child_continuation_token: &str,
) -> HarnessSession {
    clear_proxy_input_requests_where(session, |route| {
        route.child_continuation_token == child_continuation_token
    })
}

/// Removes every proxy route the predicate selects.
pub fn clear_proxy_input_requests_where(
    session: &HarnessSession,
    select: impl Fn(&ProxyInputRequest) -> bool,
) -> HarnessSession {
    let current = read_map(session.state.as_ref());
    let mut next = IndexMap::new();
    let mut changed = false;
    for (request_id, route) in current {
        if select(&route) {
            changed = true;
            continue;
        }
        next.insert(request_id, route);
    }
    if changed {
        write_map(session, next)
    } else {
        session.clone()
    }
}

/// Removes only the request ids whose responses were successfully forwarded.
pub fn retire_proxy_input_requests(
    session: &HarnessSession,
    request_ids: &[String],
) -> HarnessSession {
    let mut next = read_map(session.state.as_ref());
    let mut changed = false;
    for request_id in request_ids {
        if next.shift_remove(request_id).is_some() {
            changed = true;
        }
    }
    if changed {
        write_map(session, next)
    } else {
        session.clone()
    }
}

/// Removes every proxy route owned by one durable task.
pub fn clear_proxy_input_requests_for_task(
    session: &HarnessSession,
    task_id: &str,
) -> HarnessSession {
    clear_proxy_input_requests_where(session, |route| route.task_id.as_deref() == Some(task_id))
}

/// Removes every proxy entry.
pub fn clear_all_proxy_input_requests(session: &HarnessSession) -> HarnessSession {
    if !has_proxy_input_requests(session.state.as_ref()) {
        return session.clone();
    }
    write_map(session, IndexMap::new())
}

/// Projects a child input-request payload into the `(request_id, route)` tuples the session stores.
pub fn to_proxy_input_request_entries(
    payload: &SubagentInputRequestHookPayload,
    task_id: Option<&str>,
) -> Vec<(String, ProxyInputRequest)> {
    let batch = ProxyInputRequestBatch {
        approval_request_ids: payload
            .event
            .requests
            .iter()
            .filter(|r| r.kind == InputRequestKind::ToolApproval)
            .map(|r| r.request_id.clone())
            .collect(),
        request_ids: payload
            .event
            .requests
            .iter()
            .map(|r| r.request_id.clone())
            .collect(),
    };
    payload
        .event
        .requests
        .iter()
        .map(|request| {
            let child_session_inbox = payload
                .child_session_inbox
                .as_ref()
                .filter(|inbox| inbox.session_id == payload.child_session_id)
                .cloned();
            (
                request.request_id.clone(),
                ProxyInputRequest {
                    answer_hook: None,
                    batch: Some(batch.clone()),
                    child_continuation_token: payload.child_continuation_token.clone(),
                    child_session_inbox,
                    child_request_id: None,
                    child_response_url: None,
                    kind: request.kind,
                    task_id: task_id.map(str::to_string),
                },
            )
        })
        .collect()
}

fn read_map(state: Option<&SessionStateMap>) -> IndexMap<String, ProxyInputRequest> {
    let Some(JsonValue::Object(raw)) = state_entry(state, PROXY_INPUT_REQUESTS_KEY) else {
        return IndexMap::new();
    };
    raw.iter()
        .filter_map(|(key, value)| {
            parse_proxy_input_request(value, key).map(|request| (key.clone(), request))
        })
        .collect()
}

fn write_map(
    session: &HarnessSession,
    entries: IndexMap<String, ProxyInputRequest>,
) -> HarnessSession {
    if entries.is_empty() {
        return session.without_state_entry(PROXY_INPUT_REQUESTS_KEY);
    }
    session.with_state_entry(
        PROXY_INPUT_REQUESTS_KEY,
        serde_json::to_value(entries).expect("serializes"),
    )
}

fn parse_proxy_input_request(value: &JsonValue, request_id: &str) -> Option<ProxyInputRequest> {
    let object = value.as_object()?;
    let child_continuation_token = object.get("childContinuationToken")?.as_str()?.to_string();
    let kind: InputRequestKind = serde_json::from_value(object.get("kind")?.clone()).ok()?;
    let task_id = match object.get("taskId") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => return None,
    };
    let child_request_id = match object.get("childRequestId") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => return None,
    };
    if task_id.is_some() != child_request_id.is_some() {
        return None;
    }
    let child_response_url = match object.get("childResponseUrl") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::String(s)) if is_allowed_child_response_url(s) => Some(s.clone()),
        _ => return None,
    };
    let batch = object
        .get("batch")
        .and_then(parse_proxy_input_request_batch);
    let answer_hook = match object.get("answerHook") {
        None => None,
        Some(value) => Some(parse_answer_hook_route(value)?),
    };
    let child_session_inbox = match object.get("childSessionInbox") {
        None | Some(JsonValue::Null) => None,
        Some(value) => {
            if !adam_protocol::inbox::is_session_inbox_address(value) {
                return None;
            }
            serde_json::from_value(value.clone()).ok()
        }
    };
    Some(ProxyInputRequest {
        answer_hook,
        batch: batch.filter(|batch| batch.request_ids.iter().any(|id| id == request_id)),
        child_continuation_token,
        child_session_inbox,
        child_request_id,
        child_response_url,
        kind,
        task_id,
    })
}

fn parse_answer_hook_route(value: &JsonValue) -> Option<AnswerHookRoute> {
    let run_id = value.as_object()?.get("runId")?.as_str()?;
    (!run_id.is_empty()).then(|| AnswerHookRoute {
        run_id: run_id.to_string(),
    })
}

fn parse_proxy_input_request_batch(value: &JsonValue) -> Option<ProxyInputRequestBatch> {
    let object = value.as_object()?;
    let approval_request_ids = string_array(object.get("approvalRequestIds")?)?;
    let request_ids = string_array(object.get("requestIds")?)?;
    let unique: std::collections::HashSet<&String> = request_ids.iter().collect();
    if unique.len() != request_ids.len()
        || approval_request_ids.iter().any(|id| !unique.contains(id))
    {
        return None;
    }
    Some(ProxyInputRequestBatch {
        approval_request_ids,
        request_ids,
    })
}

fn string_array(value: &JsonValue) -> Option<Vec<String>> {
    value
        .as_array()?
        .iter()
        .map(|entry| entry.as_str().map(str::to_string))
        .collect()
}

fn is_allowed_child_response_url(value: &str) -> bool {
    let Ok(url) = url::Url::parse(value) else {
        return false;
    };
    if url.scheme() == "https" {
        return true;
    }
    url.scheme() == "http" && url.host_str().is_some_and(is_loopback_hostname)
}
