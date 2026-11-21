//! Proxy routes for descendant-owned input requests (`harness/proxy-input-requests.ts`).

use adam_protocol::inbox::SessionInboxAddress;
use adam_protocol::network_address::is_loopback_hostname;
use adam_protocol::{InputOption, InputRequestKind, JsonValue, SubagentInputRequestHookPayload};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::types::{HarnessSession, SessionStateMap, normalize_state, state_entry};

pub const PROXY_INPUT_REQUESTS_KEY: &str = "eve.runtime.proxyInputRequests";

/// Marks a continuation token as a bare hook a workflow tool run created for one request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnswerHookRoute {
    pub run_id: String,
    /// Present for a `ctx.ask()` question: what a plain-text message may answer or dismiss.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub question: Option<AnswerHookQuestion>,
}

/// The parts of a `ctx.ask()` request a plain-text message is resolved against.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnswerHookQuestion {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_freeform: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dismissible: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<Vec<InputOption>>,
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
    /// Stable source within the owning child invocation; never an authorization capability.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_source: Option<String>,
    /// Original current-remote interaction, separate from the native parent mirror position.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_interaction: Option<adam_protocol::RemoteInteractionOwner>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_owner: Option<adam_protocol::SubagentInputRequestOwner>,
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
    /// Question metadata lets the human-facing parent resolve plain text before proxying by ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub question: Option<AnswerHookQuestion>,
    /// Present when the route is authorized by a parent-owned durable task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
}

/// Parent-visible id for one task-owned child-local input request.
pub fn create_task_input_request_id(task_id: &str, child_request_id: &str) -> String {
    format!("{task_id}:{child_request_id}")
}

/// Parent namespace for a current child's original interaction; separators cannot collide.
pub fn create_remote_input_request_id(
    call_id: &str,
    child_session_id: &str,
    interaction_id: &str,
) -> String {
    serde_json::to_string(&[
        "remote-interaction",
        call_id,
        child_session_id,
        interaction_id,
    ])
    .expect("string coordinates serialize")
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
    let mut next = match state_entry(state, PROXY_INPUT_REQUESTS_KEY) {
        None => adam_protocol::JsonObject::new(),
        Some(JsonValue::Object(raw)) => raw.clone(),
        // An unrecognized persisted slot cannot be safely replaced by an inferred owner.
        Some(_) => return state.cloned(),
    };
    next.retain(|request_id, value| {
        parse_proxy_input_request(value, request_id)
            .is_none_or(|route| route.child_continuation_token != for_child_continuation_token)
    });
    for (request_id, route) in entries {
        // Preserve current known-route replacement behavior. An undecodable persisted
        // entry cannot be inferred to be the target of this update.
        if next
            .get(request_id)
            .is_none_or(|value| parse_proxy_input_request(value, request_id).is_some())
        {
            next.insert(
                request_id.clone(),
                serde_json::to_value(route).expect("serializes"),
            );
        }
    }
    let mut state = state.cloned().unwrap_or_default();
    if next.is_empty() {
        state.remove(PROXY_INPUT_REQUESTS_KEY);
    } else {
        state.insert(PROXY_INPUT_REQUESTS_KEY.into(), JsonValue::Object(next));
    }
    crate::clear_context::prune_proxy_coordinates(normalize_state(Some(state)))
}

/// Exact native owner and publication source for one replaceable relay batch.
/// The caller validates invocation/task ownership before constructing this correlation scope.
pub struct ProxyInputRequestScope<'a> {
    pub child_continuation_token: &'a str,
    pub request_owner: Option<&'a adam_protocol::SubagentInputRequestOwner>,
    pub task_id: Option<&'a str>,
    pub input_source: Option<&'a str>,
}

impl ProxyInputRequestScope<'_> {
    fn matches(&self, route: &ProxyInputRequest) -> bool {
        route.remote_interaction.is_none()
            && route.child_continuation_token == self.child_continuation_token
            && route.request_owner.as_ref() == self.request_owner
            && route.task_id.as_deref() == self.task_id
            && route.input_source.as_deref() == self.input_source
    }
}

/// Replaces only this native source's batch and returns the exact superseded request IDs.
/// Unknown persisted owners and another source's occupied IDs cannot be silently adopted.
pub fn upsert_scoped_proxy_input_requests(
    session: &HarnessSession,
    entries: &[(String, ProxyInputRequest)],
    scope: ProxyInputRequestScope<'_>,
) -> crate::HarnessResult<(HarnessSession, Vec<String>)> {
    let refused =
        || crate::HarnessError::type_error("The relay batch does not match its native source.");
    if scope.child_continuation_token.is_empty()
        || scope.input_source.is_some_and(str::is_empty)
        || scope.task_id.is_some_and(str::is_empty)
        || (scope.request_owner.is_none() && scope.task_id.is_none())
        || scope.request_owner.is_some_and(|owner| {
            owner.call_id.is_empty()
                || owner.child_session_id.is_empty()
                || owner.turn_id.is_empty()
        })
    {
        return Err(refused());
    }
    let mut next = match state_entry(session.state.as_ref(), PROXY_INPUT_REQUESTS_KEY) {
        None => adam_protocol::JsonObject::new(),
        Some(JsonValue::Object(raw)) => raw.clone(),
        Some(_) => return Err(refused()),
    };
    let mut incoming = std::collections::BTreeSet::new();
    for (id, route) in entries {
        if id.is_empty() || !incoming.insert(id) || !scope.matches(route) {
            return Err(refused());
        }
        if !next.contains_key(id) && is_proxy_input_request_retired(session, id)? {
            return Err(refused());
        }
        if let Some(old) = next.get(id) {
            let old = parse_proxy_input_request(old, id).ok_or_else(refused)?;
            if !scope.matches(&old) || old != *route {
                return Err(refused());
            }
        }
    }
    let replaced = next
        .iter()
        .filter_map(|(id, raw)| {
            parse_proxy_input_request(raw, id)
                .filter(|route| scope.matches(route) && !incoming.contains(id))
                .map(|_| id.clone())
        })
        .collect::<Vec<_>>();
    for id in &replaced {
        next.remove(id);
    }
    for (id, route) in entries {
        next.insert(
            id.clone(),
            serde_json::to_value(route).map_err(crate::HarnessError::from)?,
        );
    }
    Ok((write_raw_map(session, next), replaced))
}

/// A source-bound closure computed from the retained native route before replacement.
#[derive(Clone, Debug, PartialEq)]
pub struct ProxyInputRequestReplacement {
    pub event: adam_protocol::StreamEventBody,
    pub input_source: String,
}

/// Projects only superseded native routes using their retained parent display coordinates.
pub fn proxy_input_request_replacement_events(
    session: &HarnessSession,
    replaced: &[String],
) -> crate::HarnessResult<Vec<ProxyInputRequestReplacement>> {
    let routes = get_proxy_input_requests(session.state.as_ref());
    let mut closed = std::collections::BTreeMap::new();
    for id in replaced {
        let event = crate::clear_context::verified_proxy_event(session.state.as_ref(), id)?;
        let route = routes.get(id).ok_or_else(|| {
            crate::HarnessError::type_error("The replaced relay owner is unavailable.")
        })?;
        let input_source = serde_json::to_string(&(
            "relay",
            &route.child_continuation_token,
            &route.input_source,
        ))?;
        closed
            .entry((
                event.sequence,
                event.step_index,
                event.turn_id,
                input_source,
            ))
            .or_insert_with(Vec::new)
            .push(adam_protocol::InputResolution {
                request_id: id.clone(),
                kind: route.kind,
                outcome: adam_protocol::InputResolutionOutcome::Ignored,
                response: None,
            });
    }
    Ok(closed
        .into_iter()
        .map(
            |((sequence, step_index, turn_id, input_source), resolutions)| {
                ProxyInputRequestReplacement {
                    input_source,
                    event: adam_protocol::StreamEventBody::InputResolved(
                        adam_protocol::InputResolvedData {
                            resolutions,
                            sequence,
                            step_index,
                            turn_id,
                        },
                    ),
                }
            },
        )
        .collect())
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
    let Some(JsonValue::Object(current)) =
        state_entry(session.state.as_ref(), PROXY_INPUT_REQUESTS_KEY)
    else {
        return session.clone();
    };
    let mut next = current.clone();
    let mut changed = false;
    next.retain(|request_id, value| {
        if parse_proxy_input_request(value, request_id).is_some_and(|route| select(&route)) {
            changed = true;
            false
        } else {
            true
        }
    });
    if changed {
        write_raw_map(session, next)
    } else {
        session.clone()
    }
}

/// Removes only the request ids whose responses were successfully forwarded.
pub fn retire_proxy_input_requests(
    session: &HarnessSession,
    request_ids: &[String],
) -> HarnessSession {
    let Some(JsonValue::Object(current)) =
        state_entry(session.state.as_ref(), PROXY_INPUT_REQUESTS_KEY)
    else {
        return session.clone();
    };
    let mut next = current.clone();
    let mut changed = false;
    for request_id in request_ids {
        if next
            .get(request_id)
            .and_then(|value| parse_proxy_input_request(value, request_id))
            .is_some()
        {
            next.remove(request_id);
            changed = true;
        }
    }
    if changed {
        write_raw_map(session, next)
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
            let question = (request.kind == InputRequestKind::Question
                && (request.allow_freeform.is_some() || request.options.is_some()))
            .then(|| AnswerHookQuestion {
                allow_freeform: request.allow_freeform,
                dismissible: None,
                options: request.options.clone(),
            });
            (
                request.request_id.clone(),
                ProxyInputRequest {
                    input_source: payload.input_source.clone(),
                    remote_interaction: None,
                    request_owner: Some(adam_protocol::SubagentInputRequestOwner {
                        call_id: payload.call_id.clone(),
                        child_session_id: payload.child_session_id.clone(),
                        turn_id: payload.event.turn_id.clone(),
                    }),
                    answer_hook: None,
                    batch: Some(batch.clone()),
                    child_continuation_token: payload.child_continuation_token.clone(),
                    child_session_inbox,
                    child_request_id: None,
                    child_response_url: None,
                    kind: request.kind,
                    question,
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
    let next = if entries.is_empty() {
        session.without_state_entry(PROXY_INPUT_REQUESTS_KEY)
    } else {
        session.with_state_entry(
            PROXY_INPUT_REQUESTS_KEY,
            serde_json::to_value(entries).expect("serializes"),
        )
    };
    next.with_state(crate::clear_context::prune_proxy_coordinates(
        next.state.clone(),
    ))
}

fn write_raw_map(session: &HarnessSession, entries: adam_protocol::JsonObject) -> HarnessSession {
    let removed = get_proxy_input_requests(session.state.as_ref())
        .keys()
        .filter(|id| !entries.contains_key(*id))
        .cloned()
        .collect::<Vec<_>>();
    let retired = crate::prompt_origins::retire_proxy_rows(session, &removed);
    let session = &retired;
    let next = if entries.is_empty() {
        session.without_state_entry(PROXY_INPUT_REQUESTS_KEY)
    } else {
        session.with_state_entry(PROXY_INPUT_REQUESTS_KEY, JsonValue::Object(entries))
    };
    next.with_state(crate::clear_context::prune_proxy_coordinates(
        next.state.clone(),
    ))
}

fn parse_proxy_input_request(value: &JsonValue, request_id: &str) -> Option<ProxyInputRequest> {
    let object = value.as_object()?;
    let child_continuation_token = object.get("childContinuationToken")?.as_str()?.to_string();
    let kind: InputRequestKind = serde_json::from_value(object.get("kind")?.clone()).ok()?;
    let input_source = match object.get("inputSource") {
        None | Some(JsonValue::Null) => None,
        Some(JsonValue::String(source)) if !source.is_empty() => Some(source.clone()),
        _ => return None,
    };
    let request_owner = match object.get("requestOwner") {
        None | Some(JsonValue::Null) => None,
        Some(value) => {
            let owner: adam_protocol::SubagentInputRequestOwner =
                serde_json::from_value(value.clone()).ok()?;
            if owner.call_id.is_empty()
                || owner.child_session_id.is_empty()
                || owner.turn_id.is_empty()
            {
                return None;
            }
            Some(owner)
        }
    };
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
    let remote_interaction = match object.get("remoteInteraction") {
        None | Some(JsonValue::Null) => None,
        Some(value) => {
            let owner: adam_protocol::RemoteInteractionOwner =
                serde_json::from_value(value.clone()).ok()?;
            if owner
                .child_continuation_token
                .as_ref()
                .is_some_and(String::is_empty)
                || owner.call_id.is_empty()
                || owner.child_session_id.is_empty()
                || owner.subagent_name.is_empty()
                || owner.interaction_id.is_empty()
                || owner.parent_position.turn_id.is_empty()
                || owner.request.kind.is_empty()
                || match owner.request.kind.as_str() {
                    "approval" => kind != InputRequestKind::ToolApproval,
                    "budget" => kind != InputRequestKind::SessionLimit,
                    _ => kind != InputRequestKind::Question,
                }
                || !owner.subject.is_valid()
                || owner.input_source.as_ref().is_some_and(String::is_empty)
                || child_request_id.as_deref() != Some(owner.interaction_id.as_str())
                || request_owner.is_some()
                || child_continuation_token != owner.child_session_id
                || request_id
                    != create_remote_input_request_id(
                        &owner.call_id,
                        &owner.child_session_id,
                        &owner.interaction_id,
                    )
            {
                return None;
            }
            Some(owner)
        }
    };
    if remote_interaction.is_none() && task_id.is_some() != child_request_id.is_some() {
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
    let question = match object.get("question") {
        None => None,
        Some(value) => Some(parse_answer_hook_question(value)?),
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
    if remote_interaction.is_some()
        && (child_response_url.is_some() || child_session_inbox.is_some())
    {
        return None;
    }
    Some(ProxyInputRequest {
        input_source,
        remote_interaction,
        request_owner,
        answer_hook,
        batch: batch.filter(|batch| batch.request_ids.iter().any(|id| id == request_id)),
        child_continuation_token,
        child_session_inbox,
        child_request_id,
        child_response_url,
        kind,
        question,
        task_id,
    })
}

fn parse_answer_hook_route(value: &JsonValue) -> Option<AnswerHookRoute> {
    let object = value.as_object()?;
    let run_id = object.get("runId")?.as_str()?;
    if run_id.is_empty() {
        return None;
    }
    let question = match object.get("question") {
        None => None,
        Some(value) => Some(parse_answer_hook_question(value)?),
    };
    Some(AnswerHookRoute {
        run_id: run_id.to_string(),
        question,
    })
}

fn parse_answer_hook_question(value: &JsonValue) -> Option<AnswerHookQuestion> {
    let object = value.as_object()?;
    let allow_freeform = match object.get("allowFreeform") {
        None => None,
        Some(JsonValue::Bool(flag)) => Some(*flag),
        _ => return None,
    };
    let dismissible = match object.get("dismissible") {
        None => None,
        Some(JsonValue::Bool(flag)) => Some(*flag),
        _ => return None,
    };
    let options = match object.get("options") {
        None => None,
        Some(value) => Some(serde_json::from_value::<Vec<InputOption>>(value.clone()).ok()?),
    };
    Some(AnswerHookQuestion {
        allow_freeform,
        dismissible,
        options,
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

/// Whether an exact parent request id already has an authoritative closed proxy publication.
pub fn is_proxy_input_request_retired(
    session: &HarnessSession,
    request_id: &str,
) -> crate::HarnessResult<bool> {
    crate::prompt_origins::is_proxy_request_retired(session, request_id)
}

/// Retires only one verified current remote invocation's prompts.
pub fn clear_remote_interaction_requests_for_call(
    session: &HarnessSession,
    child_session_id: &str,
    call_id: &str,
) -> HarnessSession {
    clear_proxy_input_requests_where(session, |route| {
        route.remote_interaction.as_ref().is_some_and(|owner| {
            owner.child_session_id == child_session_id && owner.call_id == call_id
        })
    })
}

#[cfg(test)]
mod tests {
    //! Port of `harness/proxy-input-requests.test.ts`.

    use super::*;
    use adam_protocol::{
        InputRequest, SubagentInputRequestEvent, SubagentInputRequestHookPayload,
        ToolCallActionRequest,
    };
    use serde_json::json;

    fn create_session(state: Option<JsonValue>) -> HarnessSession {
        HarnessSession {
            continuation_token: "parent-token".into(),
            session_id: "parent-session".into(),
            state: state.map(|value| value.as_object().cloned().expect("object")),
            ..Default::default()
        }
    }

    fn receipt_route_fixture() -> HarnessSession {
        create_session(Some(json!({
            "unrelatedState":{"keep":true},
            "eve.runtime.proxyInputRequests": {
                "task-1:approval": {
                    "childContinuationToken":"owned-child", "kind":"tool-approval",
                    "taskId":"task-1", "childRequestId":"approval"
                },
                "neighbor": {
                    "childContinuationToken":"other-child", "kind":"question",
                    "unknownFutureField":{"receiptId":false,"opaque":[1,2,3]}
                },
                "malformed":{"childContinuationToken":42,"kind":"future-kind"},
                "unknownRaw":["preserve",{"bytes":"unchanged"}]
            }
        })))
    }

    fn assert_receipt_route_neighbors(before: &HarnessSession, after: &HarnessSession) {
        let before = before.state.as_ref().unwrap();
        let after = after.state.as_ref().unwrap();
        assert_eq!(after["unrelatedState"], before["unrelatedState"]);
        for key in ["neighbor", "malformed", "unknownRaw"] {
            assert_eq!(
                after[PROXY_INPUT_REQUESTS_KEY].get(key),
                before[PROXY_INPUT_REQUESTS_KEY].get(key),
                "raw neighbor {key}"
            );
        }
    }

    #[test]
    fn receipt_route_refresh_preserves_unknown_and_malformed_neighbors() {
        let before = receipt_route_fixture();
        let after = upsert_proxy_input_requests(
            &before,
            &[(
                "new".into(),
                route("owned-child", InputRequestKind::ToolApproval),
            )],
            "owned-child",
        );
        assert_receipt_route_neighbors(&before, &after);
    }

    #[test]
    fn receipt_route_retirement_preserves_unknown_and_malformed_neighbors() {
        let before = receipt_route_fixture();
        let after = retire_proxy_input_requests(&before, &["task-1:approval".into()]);
        assert_receipt_route_neighbors(&before, &after);
    }

    #[test]
    fn receipt_route_child_cleanup_preserves_unknown_and_malformed_neighbors() {
        let before = receipt_route_fixture();
        let after = clear_proxy_input_requests_for_child(&before, "owned-child");
        assert_receipt_route_neighbors(&before, &after);
    }

    #[test]
    fn receipt_route_task_cleanup_preserves_unknown_and_malformed_neighbors() {
        let before = receipt_route_fixture();
        let after = clear_proxy_input_requests_for_task(&before, "task-1");
        assert_receipt_route_neighbors(&before, &after);
    }

    fn state_of(value: JsonValue) -> SessionStateMap {
        value.as_object().cloned().expect("object")
    }

    fn create_request(request_id: &str, kind: InputRequestKind) -> InputRequest {
        InputRequest {
            action: ToolCallActionRequest {
                parent_call_id: None,
                call_id: request_id.into(),
                input: Default::default(),
                kind: Default::default(),
                tool_name: "test".into(),
            },
            allow_freeform: None,
            display: None,
            kind,
            options: None,
            prompt: "Respond".into(),
            request_id: request_id.into(),
        }
    }

    fn route(child_continuation_token: &str, kind: InputRequestKind) -> ProxyInputRequest {
        ProxyInputRequest {
            input_source: None,
            remote_interaction: None,
            request_owner: None,
            answer_hook: None,
            batch: None,
            child_continuation_token: child_continuation_token.into(),
            child_session_inbox: None,
            child_request_id: None,
            child_response_url: None,
            kind,
            question: None,
            task_id: None,
        }
    }

    fn payload(
        child_continuation_token: &str,
        child_session_id: &str,
        child_session_inbox: Option<SessionInboxAddress>,
        requests: Vec<InputRequest>,
        sequence: u64,
        step_index: u64,
        turn_id: &str,
    ) -> SubagentInputRequestHookPayload {
        SubagentInputRequestHookPayload {
            input_source: None,
            call_id: "call-1".into(),
            child_continuation_token: child_continuation_token.into(),
            child_session_id: child_session_id.into(),
            child_session_inbox,
            event: SubagentInputRequestEvent {
                requests,
                sequence,
                step_index,
                turn_id: turn_id.into(),
            },
            kind: Default::default(),
            subagent_name: "delegate".into(),
        }
    }

    #[test]
    fn records_a_fresh_batch_of_proxy_entries() {
        let session = create_session(None);
        let next = upsert_proxy_input_requests(
            &session,
            &[("req-1".into(), route("child-a", InputRequestKind::Question))],
            "child-a",
        );

        assert!(has_proxy_input_requests(next.state.as_ref()));
        assert_eq!(
            get_proxy_input_requests(next.state.as_ref()).get("req-1"),
            Some(&route("child-a", InputRequestKind::Question))
        );
    }

    #[test]
    fn round_trips_task_ownership_without_exposing_malformed_ownership_as_an_unscoped_route() {
        let mut owned = route("child-a", InputRequestKind::Question);
        owned.child_request_id = Some("req-1".into());
        owned.task_id = Some("task-1".into());
        let next = upsert_proxy_input_requests(
            &create_session(None),
            &[("task-1:req-1".into(), owned.clone())],
            "child-a",
        );

        assert_eq!(
            get_proxy_input_requests(next.state.as_ref()).get("task-1:req-1"),
            Some(&owned)
        );
        assert_eq!(
            get_proxy_input_requests(Some(&state_of(json!({
                PROXY_INPUT_REQUESTS_KEY: {
                    "req-1": { "childContinuationToken": "child-a", "kind": "question", "taskId": 42 },
                },
            }))))
            .len(),
            0
        );
    }

    #[test]
    fn replaces_prior_entries_for_the_same_child_continuation_token() {
        let mut session = upsert_proxy_input_requests(
            &create_session(None),
            &[("req-1".into(), route("child-a", InputRequestKind::Question))],
            "child-a",
        );
        session = upsert_proxy_input_requests(
            &session,
            &[("req-2".into(), route("child-a", InputRequestKind::Question))],
            "child-a",
        );

        let entries = get_proxy_input_requests(session.state.as_ref());
        assert_eq!(entries.len(), 1);
        assert_eq!(entries.get("req-1"), None);
        assert_eq!(
            entries.get("req-2"),
            Some(&route("child-a", InputRequestKind::Question))
        );
    }

    #[test]
    fn drops_a_prior_childs_batch_when_its_request_id_is_claimed_by_another_child() {
        let mut session = upsert_proxy_input_requests(
            &create_session(None),
            &[
                ("req-1".into(), route("child-a", InputRequestKind::Question)),
                ("req-2".into(), route("child-a", InputRequestKind::Question)),
            ],
            "child-a",
        );
        session = upsert_proxy_input_requests(
            &session,
            &[(
                "req-1".into(),
                route("child-b", InputRequestKind::ToolApproval),
            )],
            "child-b",
        );

        let entries = get_proxy_input_requests(session.state.as_ref());
        assert_eq!(entries.len(), 2);
        assert_eq!(
            entries.get("req-1"),
            Some(&route("child-b", InputRequestKind::ToolApproval))
        );
        assert_eq!(
            entries.get("req-2"),
            Some(&route("child-a", InputRequestKind::Question))
        );
    }

    #[test]
    fn keeps_entries_from_other_children_when_upserting() {
        let mut session = upsert_proxy_input_requests(
            &create_session(None),
            &[("req-a".into(), route("child-a", InputRequestKind::Question))],
            "child-a",
        );
        session = upsert_proxy_input_requests(
            &session,
            &[(
                "req-b".into(),
                route("child-b", InputRequestKind::ToolApproval),
            )],
            "child-b",
        );

        let entries = get_proxy_input_requests(session.state.as_ref());
        assert_eq!(entries.len(), 2);
        assert_eq!(
            entries.get("req-a"),
            Some(&route("child-a", InputRequestKind::Question))
        );
        assert_eq!(
            entries.get("req-b"),
            Some(&route("child-b", InputRequestKind::ToolApproval))
        );
    }

    #[test]
    fn persists_the_original_childs_inbox_through_a_session_snapshot_round_trip() {
        let inbox = SessionInboxAddress {
            session_id: "original-child".into(),
        };
        let entries = to_proxy_input_request_entries(
            &payload(
                "reusable-alias",
                "original-child",
                Some(inbox.clone()),
                vec![create_request("req-1", InputRequestKind::Question)],
                0,
                0,
                "t",
            ),
            None,
        );
        let session =
            upsert_proxy_input_requests(&create_session(None), &entries, "reusable-alias");

        let round_tripped = state_of(
            serde_json::to_value(session.state.as_ref().expect("state")).expect("serializes"),
        );
        assert_eq!(
            get_proxy_input_requests(Some(&round_tripped))
                .get("req-1")
                .and_then(|route| route.child_session_inbox.clone()),
            Some(inbox)
        );
    }

    #[test]
    fn records_shared_batch_and_approval_metadata_on_every_route() {
        let requests = vec![
            create_request("question-1", InputRequestKind::Question),
            create_request("approval-1", InputRequestKind::ToolApproval),
        ];
        let batch = ProxyInputRequestBatch {
            approval_request_ids: vec!["approval-1".into()],
            request_ids: vec!["question-1".into(), "approval-1".into()],
        };

        let entries = to_proxy_input_request_entries(
            &payload("child-a", "child-session", None, requests, 3, 2, "turn-1"),
            None,
        );

        assert_eq!(
            entries,
            vec![
                (
                    "question-1".to_string(),
                    ProxyInputRequest {
                        remote_interaction: None,
                        request_owner: Some(adam_protocol::SubagentInputRequestOwner {
                            call_id: "call-1".into(),
                            child_session_id: "child-session".into(),
                            turn_id: "turn-1".into(),
                        }),
                        batch: Some(batch.clone()),
                        ..route("child-a", InputRequestKind::Question)
                    }
                ),
                (
                    "approval-1".to_string(),
                    ProxyInputRequest {
                        remote_interaction: None,
                        request_owner: Some(adam_protocol::SubagentInputRequestOwner {
                            call_id: "call-1".into(),
                            child_session_id: "child-session".into(),
                            turn_id: "turn-1".into(),
                        }),
                        batch: Some(batch),
                        ..route("child-a", InputRequestKind::ToolApproval)
                    }
                ),
            ]
        );
    }

    #[test]
    fn removes_only_the_target_childs_entries() {
        let mut session = upsert_proxy_input_requests(
            &create_session(None),
            &[("req-a".into(), route("child-a", InputRequestKind::Question))],
            "child-a",
        );
        session = upsert_proxy_input_requests(
            &session,
            &[(
                "req-b".into(),
                route("child-b", InputRequestKind::ToolApproval),
            )],
            "child-b",
        );
        session = clear_proxy_input_requests_for_child(&session, "child-a");

        let entries = get_proxy_input_requests(session.state.as_ref());
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries.get("req-b"),
            Some(&route("child-b", InputRequestKind::ToolApproval))
        );
    }

    #[test]
    fn returns_the_same_session_when_there_is_nothing_to_clear() {
        let session = create_session(None);
        assert_eq!(
            clear_proxy_input_requests_for_child(&session, "missing"),
            session
        );
    }

    #[test]
    fn returns_an_empty_map_when_the_session_carries_no_proxy_state() {
        assert_eq!(
            get_proxy_input_requests(create_session(None).state.as_ref()).len(),
            0
        );
    }

    #[test]
    fn ignores_malformed_values_in_the_state_map() {
        let session = create_session(Some(json!({
            PROXY_INPUT_REQUESTS_KEY: {
                "req-1": 42,
                "req-2": { "childContinuationToken": 42, "kind": "question" },
                "req-3": { "childContinuationToken": "child-c", "kind": "other" },
                "req-4": { "childContinuationToken": "child-d", "kind": "question" },
            },
        })));

        let entries = get_proxy_input_requests(session.state.as_ref());
        assert_eq!(entries.len(), 1);
        assert_eq!(
            entries.get("req-4"),
            Some(&route("child-d", InputRequestKind::Question))
        );
    }

    #[test]
    fn ignores_a_legacy_array_shaped_value() {
        let session = create_session(Some(json!({
            PROXY_INPUT_REQUESTS_KEY: [{ "requestId": "req-1" }],
        })));

        assert_eq!(get_proxy_input_requests(session.state.as_ref()).len(), 0);
    }

    #[test]
    fn keeps_legacy_routes_and_ignores_malformed_optional_batch_metadata() {
        let session = create_session(Some(json!({
            PROXY_INPUT_REQUESTS_KEY: {
                "legacy": { "childContinuationToken": "child-a", "kind": "question" },
                "malformed": {
                    "batch": { "approvalRequestIds": ["other"], "requestIds": ["malformed"] },
                    "childContinuationToken": "child-a",
                    "kind": "tool-approval",
                },
            },
        })));

        assert_eq!(
            get_proxy_input_requests(session.state.as_ref())
                .into_iter()
                .collect::<Vec<_>>(),
            vec![
                (
                    "legacy".to_string(),
                    route("child-a", InputRequestKind::Question)
                ),
                (
                    "malformed".to_string(),
                    route("child-a", InputRequestKind::ToolApproval)
                ),
            ]
        );
    }

    fn read_child_response_url(child_response_url: &str) -> Option<String> {
        get_proxy_input_requests(Some(&state_of(json!({
            PROXY_INPUT_REQUESTS_KEY: {
                "task-1:req-1": {
                    "childContinuationToken": "child-a",
                    "childRequestId": "req-1",
                    "childResponseUrl": child_response_url,
                    "kind": "question",
                    "taskId": "task-1",
                },
            },
        }))))
        .get("task-1:req-1")
        .and_then(|route| route.child_response_url.clone())
    }

    #[test]
    fn accepts_https_child_response_urls() {
        assert_eq!(
            read_child_response_url("https://remote.example/eve/v1/task-input/token").as_deref(),
            Some("https://remote.example/eve/v1/task-input/token")
        );
    }

    #[test]
    fn accepts_http_loopback_child_response_urls() {
        for url in [
            "http://localhost:3000/eve/v1/task-input/token",
            "http://worker.localhost:3000/eve/v1/task-input/token",
            "http://127.0.0.1:3000/eve/v1/task-input/token",
            "http://127.0.0.2:3000/eve/v1/task-input/token",
            "http://[::1]:3000/eve/v1/task-input/token",
            "http://[::ffff:7f00:1]:3000/eve/v1/task-input/token",
        ] {
            assert_eq!(
                read_child_response_url(url).as_deref(),
                Some(url),
                "expected {url} to be accepted"
            );
        }
    }

    #[test]
    fn rejects_non_https_non_loopback_or_malformed_child_response_urls() {
        for url in [
            "http://remote.example/eve/v1/task-input/token",
            "http://10.0.0.1/eve/v1/task-input/token",
            "http://localhost.example/eve/v1/task-input/token",
            "ftp://localhost/eve/v1/task-input/token",
            "not a URL",
        ] {
            assert_eq!(
                read_child_response_url(url),
                None,
                "expected {url} to be rejected"
            );
        }
    }
}

#[cfg(test)]
mod independent_sources {
    use super::*;
    use serde_json::json;

    fn payload(source: &str, id: &str) -> SubagentInputRequestHookPayload {
        serde_json::from_value(json!({
            "callId":"delegate", "childSessionId":"child", "childContinuationToken":"shared",
            "inputSource":source,"subagentName":"worker","kind":"subagent-input-request",
            "event":{"sequence":3,"stepIndex":2,"turnId":"child-turn","requests":[{
                "requestId":id,"kind":"question","prompt":"Continue?",
                "action":{"callId":"tool","toolName":"ask","kind":"tool-call","input":{}}
            }]}
        }))
        .unwrap()
    }

    fn apply(
        session: &HarnessSession,
        payload: &SubagentInputRequestHookPayload,
    ) -> crate::HarnessResult<(HarnessSession, Vec<String>)> {
        let entries = to_proxy_input_request_entries(payload, None);
        let owner = entries[0].1.request_owner.as_ref();
        upsert_scoped_proxy_input_requests(
            session,
            &entries,
            ProxyInputRequestScope {
                child_continuation_token: &payload.child_continuation_token,
                request_owner: owner,
                task_id: None,
                input_source: payload.input_source.as_deref(),
            },
        )
    }

    #[test]
    fn replaces_only_the_exact_source_after_restore_and_refuses_cross_owner_collisions() {
        let session = HarnessSession {
            session_id: "parent".into(),
            ..Default::default()
        };
        let (alice, _) = apply(&session, &payload("alice", "a")).unwrap();
        let (both, _) = apply(&alice, &payload("bob", "b")).unwrap();
        let restored = HarnessSession {
            state: serde_json::from_value(serde_json::to_value(&both.state).unwrap()).unwrap(),
            ..both.clone()
        };
        assert_eq!(get_proxy_input_requests(restored.state.as_ref()).len(), 2);
        let (next, replaced) = apply(&restored, &payload("alice", "a2")).unwrap();
        assert_eq!(replaced, vec!["a"]);
        let routes = get_proxy_input_requests(next.state.as_ref());
        assert_eq!(routes.len(), 2);
        assert!(routes.contains_key("b"));
        assert!(routes.contains_key("a2"));
        assert_eq!(
            routes["b"],
            get_proxy_input_requests(both.state.as_ref())["b"]
        );
        assert!(apply(&next, &payload("alice", "b")).is_err());
        let mut foreign = payload("bob", "b");
        foreign.child_session_id = "other-child".into();
        assert!(apply(&next, &foreign).is_err());
        assert_eq!(get_proxy_input_requests(next.state.as_ref()), routes);
        let (replayed, replaced) = apply(&next, &payload("alice", "a2")).unwrap();
        assert!(replaced.is_empty());
        assert_eq!(replayed.state, next.state);
    }
}
