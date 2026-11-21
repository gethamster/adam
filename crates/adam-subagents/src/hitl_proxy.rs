//! The parent side of a proxied child HITL batch (`subagents/hitl-proxy.ts`).
//!
//! Upward: a child's `input.requested` batch is re-emitted verbatim on the parent stream and the
//! routes that will carry the answer back down are recorded. Downward: one deliver payload is
//! split into the parent-local remainder and one bucket per descendant.

use adam_channel::resolve_text::resolve_text_to_response;
use adam_harness::prompt_selection::PromptHead;
use adam_harness::proxy_input_requests::{
    AnswerHookRoute, ProxyInputRequest, ProxyInputRequestBatch, get_proxy_input_requests,
    to_proxy_input_request_entries,
};
use adam_harness::session_limit_continuation::SESSION_LIMIT_STOP_OPTION_ID;
use adam_harness::types::SessionStateMap;
use adam_protocol::inbox::SessionInboxAddress;
use adam_protocol::{
    DeliverPayload, InputRequestKind, InputResponse, JsonValue, StreamEventBody,
    SubagentInputRequestHookPayload, UserContent,
};
use indexmap::IndexMap;

/// Reads the carrier under the existing text-only precedence rule. Explicit empty or
/// malformed carriers suppress display-text fallback and confer no routing authority.
pub(crate) fn typed_message_text(payload: &DeliverPayload) -> Option<&str> {
    let UserContent::Text(message) = payload.message.as_ref()? else {
        return None;
    };
    match payload.extra.get(adam_protocol::INPUT_TEXT_KEY) {
        Some(value) => value.as_str(),
        None => Some(message.as_str()),
    }
}

/// The `input.requested` event a proxied child batch re-emits on the parent stream.
pub fn create_proxied_input_requested_event(
    payload: &SubagentInputRequestHookPayload,
) -> StreamEventBody {
    StreamEventBody::InputRequested(adam_protocol::InputRequestedData {
        requests: payload.event.requests.clone(),
        sequence: payload.event.sequence,
        step_index: payload.event.step_index,
        turn_id: payload.event.turn_id.clone(),
    })
}

/// The proxy routes one child batch installs on the parent session, optionally stamped with the
/// answer hook of the workflow-tool run that owns them.
pub fn proxied_input_request_entries(
    payload: &SubagentInputRequestHookPayload,
    task_id: Option<&str>,
    answer_hook: Option<&AnswerHookRoute>,
) -> Vec<(String, ProxyInputRequest)> {
    let mut entries = to_proxy_input_request_entries(payload, task_id);
    if let Some(answer_hook) = answer_hook {
        for (_, route) in entries.iter_mut() {
            route.answer_hook = Some(answer_hook.clone());
        }
    }
    entries
}

// -------------------------------------------------------------------------------------------
// Downward deliver routing
// -------------------------------------------------------------------------------------------

/// One proxied-child bucket of a routed deliver payload.
#[derive(Clone, Debug, PartialEq)]
pub struct RoutedChildDelivery {
    pub input_source: Option<String>,
    pub request_owner: Option<adam_protocol::SubagentInputRequestOwner>,
    pub source_response_indices: Vec<Option<usize>>,
    pub answer_hook: Option<AnswerHookRoute>,
    /// Parent-visible requests forwarded in this share, including unsettled approvals.
    pub answered_request_ids: Vec<String>,
    pub child_continuation_token: String,
    pub child_session_inbox: Option<SessionInboxAddress>,
    pub child_response_url: Option<String>,
    /// Answer-hook requests a steering message passed over; each hook resumes as `dismissed`.
    pub dismissed_request_ids: Vec<String>,
    pub payload: Vec<InputResponse>,
    /// Parent-visible request IDs safe to retire once this bucket is forwarded.
    pub retire_request_ids: Vec<String>,
    /// Present when the child is owned by a task run, which delivers on the parent's behalf.
    pub task_id: Option<String>,
}

/// What the parent must do to its own turn because of a routed response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoutedParentAction {
    CancelTurn,
}

/// Outcome of splitting one deliver payload by the session's proxy map.
///
/// `for_self` is the parent-local remainder (or `None` when fully routed); `for_children` carries
/// one entry per descendant token.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RoutedDeliverPayload {
    pub parent_response_indices: Vec<Option<usize>>,
    pub for_children: Vec<RoutedChildDelivery>,
    pub for_self: Option<DeliverPayload>,
    pub parent_action: Option<RoutedParentAction>,
}

/// In-progress accumulation for one `for_children` bucket.
#[derive(Clone, Debug)]
struct ChildResponseBucket {
    input_source: Option<String>,
    request_owner: Option<adam_protocol::SubagentInputRequestOwner>,
    source_response_indices: Vec<Option<usize>>,
    answer_hook: Option<AnswerHookRoute>,
    child_continuation_token: String,
    child_session_inbox: Option<SessionInboxAddress>,
    child_response_url: Option<String>,
    dismissed_request_ids: Vec<String>,
    /// Parent-visible request IDs answered in this bucket.
    parent_request_ids: Vec<String>,
    responses: Vec<InputResponse>,
    routes: Vec<ProxyInputRequest>,
    task_id: Option<String>,
}

/// Splits a deliver payload into parent-local and proxied-child buckets.
///
/// `allow_route` vetoes individual routes (the task tier refuses routes it does not own); a
/// vetoed response falls back into the parent-local remainder. A native `head` enables raw
/// typed matching only for the globally next proxied request. A local head or unmatched text
/// stays with the parent; neither can skip to or dismiss another pending request.
pub fn route_deliver_payload(
    payload: &DeliverPayload,
    state: Option<&SessionStateMap>,
    allow_route: Option<&dyn Fn(&str, &ProxyInputRequest) -> bool>,
    head: Option<&PromptHead>,
) -> RoutedDeliverPayload {
    let entries = get_proxy_input_requests(state);
    let routable = |request_id: &str, route: &ProxyInputRequest| {
        allow_route.is_none_or(|allow_route| allow_route(request_id, route))
    };
    let message = resolve_message_against_head(head, &entries, payload, routable);
    let mut input_responses = payload.input_responses.clone().unwrap_or_default();
    let native_response_count = input_responses.len();
    input_responses.extend(message.responses);

    let mut responses_by_child: IndexMap<String, ChildResponseBucket> = IndexMap::new();
    let mut unrouted_responses: Vec<InputResponse> = Vec::new();
    let mut parent_response_indices = Vec::new();
    let mut parent_action: Option<RoutedParentAction> = None;

    for (response_index, response) in input_responses.into_iter().enumerate() {
        let source_index = (response_index < native_response_count).then_some(response_index);
        let Some(route) = entries.get(&response.request_id) else {
            parent_response_indices.push(source_index);
            unrouted_responses.push(response);
            continue;
        };
        if let Some(allow_route) = allow_route
            && !allow_route(&response.request_id, route)
        {
            parent_response_indices.push(source_index);
            unrouted_responses.push(response);
            continue;
        }

        if route.kind == InputRequestKind::SessionLimit
            && route.remote_interaction.is_none()
            && response.option_id.as_deref() == Some(SESSION_LIMIT_STOP_OPTION_ID)
        {
            parent_action = Some(RoutedParentAction::CancelTurn);
        }

        let bucket_key = bucket_key_for(route);
        let child_response = to_child_input_response(&response, route);
        match responses_by_child.get_mut(&bucket_key) {
            Some(existing) => {
                existing
                    .parent_request_ids
                    .push(response.request_id.clone());
                existing.responses.push(child_response);
                existing.source_response_indices.push(source_index);
                existing.routes.push(route.clone());
            }
            None => {
                responses_by_child.insert(
                    bucket_key,
                    ChildResponseBucket {
                        input_source: route.input_source.clone(),
                        request_owner: route.request_owner.clone(),
                        source_response_indices: vec![source_index],
                        answer_hook: route.answer_hook.clone(),
                        child_continuation_token: route.child_continuation_token.clone(),
                        child_session_inbox: route.child_session_inbox.clone(),
                        child_response_url: route.child_response_url.clone(),
                        dismissed_request_ids: Vec::new(),
                        parent_request_ids: vec![response.request_id.clone()],
                        responses: vec![child_response],
                        routes: vec![route.clone()],
                        task_id: route.task_id.clone(),
                    },
                );
            }
        }
    }

    for request_id in &message.dismissed_request_ids {
        let Some(route) = entries.get(request_id) else {
            continue;
        };
        let bucket = responses_by_child
            .entry(bucket_key_for(route))
            .or_insert_with(|| ChildResponseBucket {
                input_source: route.input_source.clone(),
                request_owner: route.request_owner.clone(),
                source_response_indices: Vec::new(),
                answer_hook: route.answer_hook.clone(),
                child_continuation_token: route.child_continuation_token.clone(),
                child_session_inbox: route.child_session_inbox.clone(),
                child_response_url: route.child_response_url.clone(),
                dismissed_request_ids: Vec::new(),
                parent_request_ids: Vec::new(),
                responses: Vec::new(),
                routes: Vec::new(),
                task_id: route.task_id.clone(),
            });
        bucket.dismissed_request_ids.push(request_id.clone());
    }

    let for_children = responses_by_child
        .into_values()
        .map(|bucket| {
            let response_ids: Vec<String> = bucket.parent_request_ids.clone();
            // Forwarding an approval answer is not a child decision: authorization may
            // refuse this responder and leave the same request open for another person.
            let mut retire_request_ids: Vec<String> = response_ids
                .iter()
                .filter(|request_id| {
                    entries.get(*request_id).is_some_and(|route| {
                        route.kind != InputRequestKind::ToolApproval
                            && route.remote_interaction.is_none()
                    })
                })
                .cloned()
                .collect();
            for request_id in &bucket.dismissed_request_ids {
                if !retire_request_ids.contains(request_id) {
                    retire_request_ids.push(request_id.clone());
                }
            }

            // Only a completed non-approval batch can retire its remaining questions.
            // Approval routes are retired by the child's approval.settled event.
            for route in &bucket.routes {
                if route.kind != InputRequestKind::ToolApproval
                    && route.remote_interaction.is_none()
                    && let Some(batch) = &route.batch
                    && batch_resolves(batch, route, &entries, &response_ids)
                {
                    for request_id in &batch.request_ids {
                        if entries.get(request_id).is_some_and(|candidate| {
                            candidate.kind != InputRequestKind::ToolApproval
                                && candidate.remote_interaction.is_none()
                                && same_batch(candidate, batch, route)
                        }) && !retire_request_ids.contains(request_id)
                        {
                            retire_request_ids.push(request_id.clone());
                        }
                    }
                }
            }

            RoutedChildDelivery {
                input_source: bucket.input_source,
                request_owner: bucket.request_owner,
                source_response_indices: bucket.source_response_indices,
                answer_hook: bucket.answer_hook,
                answered_request_ids: bucket.parent_request_ids,
                child_continuation_token: bucket.child_continuation_token,
                child_session_inbox: bucket.child_session_inbox,
                child_response_url: bucket.child_response_url,
                dismissed_request_ids: bucket.dismissed_request_ids,
                payload: bucket.responses,
                retire_request_ids,
                task_id: bucket.task_id,
            }
        })
        .collect();

    // Preserve every non-`inputResponses` field on the original payload and restore un-routed
    // responses. `None` when the resulting payload has no actionable signal. A message resolved
    // against a pending question is consumed and does not also reach the parent as plain text.
    let mut remainder = DeliverPayload {
        input_responses: None,
        ..payload.clone()
    };
    if message.consumed {
        remainder.message = None;
        remainder.extra.remove(adam_protocol::INPUT_TEXT_KEY);
    }
    if !unrouted_responses.is_empty() {
        remainder.input_responses = Some(unrouted_responses);
    }
    let for_self = (!is_empty_deliver_payload(&remainder)).then_some(remainder);

    RoutedDeliverPayload {
        parent_response_indices,
        for_children,
        for_self,
        parent_action,
    }
}

fn bucket_key_for(route: &ProxyInputRequest) -> String {
    serde_json::to_string(&(
        &route.child_continuation_token,
        &route.child_session_inbox,
        &route.child_response_url,
        &route.task_id,
        &route.request_owner,
        &route.input_source,
    ))
    .expect("route coordinates serialize")
}

/// A typed match against the sealed native global head, without changing any other request.
struct ResolvedMessage {
    consumed: bool,
    dismissed_request_ids: Vec<String>,
    responses: Vec<InputResponse>,
}

fn resolve_message_against_head(
    head: Option<&PromptHead>,
    entries: &IndexMap<String, ProxyInputRequest>,
    payload: &DeliverPayload,
    routable: impl Fn(&str, &ProxyInputRequest) -> bool,
) -> ResolvedMessage {
    let none = || ResolvedMessage {
        consumed: false,
        dismissed_request_ids: Vec::new(),
        responses: Vec::new(),
    };
    if payload
        .input_responses
        .as_ref()
        .is_some_and(|r| !r.is_empty())
    {
        return none();
    }
    let Some(head) = head.filter(|head| head.is_proxy()) else {
        return none();
    };
    let request = head.request();
    let Some(route) = entries.get(&request.request_id) else {
        return none();
    };
    if !routable(&request.request_id, route) {
        return none();
    }
    let Some(text) = typed_message_text(payload) else {
        return none();
    };
    let Some(response) = resolve_text_to_response(text, request) else {
        return none();
    };
    ResolvedMessage {
        consumed: true,
        dismissed_request_ids: Vec::new(),
        responses: vec![response],
    }
}

fn is_empty_deliver_payload(payload: &DeliverPayload) -> bool {
    payload.input_responses.is_none()
        && payload.message.is_none()
        && payload.context.is_none()
        && payload.output_schema.is_none()
        && payload.task.is_none()
        && payload.state.is_none()
        && payload
            .extra
            .values()
            .all(|value| matches!(value, JsonValue::Null))
}

fn batch_resolves(
    batch: &ProxyInputRequestBatch,
    source: &ProxyInputRequest,
    entries: &IndexMap<String, ProxyInputRequest>,
    response_ids: &[String],
) -> bool {
    if batch.approval_request_ids.is_empty() {
        return true;
    }
    batch.approval_request_ids.iter().all(|request_id| {
        let Some(route) = entries.get(request_id) else {
            return true;
        };
        if !same_batch(route, batch, source) {
            return true;
        }
        response_ids.iter().any(|id| id == request_id)
    })
}

fn same_batch(
    route: &ProxyInputRequest,
    batch: &ProxyInputRequestBatch,
    source: &ProxyInputRequest,
) -> bool {
    route.child_continuation_token == source.child_continuation_token
        && route.request_owner == source.request_owner
        && route.input_source == source.input_source
        && route.task_id == source.task_id
        && route
            .batch
            .as_ref()
            .is_some_and(|candidate| candidate.request_ids == batch.request_ids)
}

fn to_child_input_response(response: &InputResponse, route: &ProxyInputRequest) -> InputResponse {
    match &route.child_request_id {
        None => response.clone(),
        Some(child_request_id) => InputResponse {
            request_id: child_request_id.clone(),
            ..response.clone()
        },
    }
}

#[cfg(test)]
mod tests {
    //! Port of `subagents/hitl-proxy.test.ts`.

    use super::*;
    use adam_harness::proxy_input_requests::PROXY_INPUT_REQUESTS_KEY;
    use serde_json::json;

    fn state(routes: JsonValue) -> SessionStateMap {
        json!({ PROXY_INPUT_REQUESTS_KEY: routes })
            .as_object()
            .cloned()
            .expect("object")
    }

    fn response(request_id: &str) -> InputResponse {
        InputResponse {
            option_id: None,
            request_id: request_id.into(),
            text: None,
        }
    }

    fn payload(responses: Vec<InputResponse>) -> DeliverPayload {
        DeliverPayload {
            input_responses: Some(responses),
            ..Default::default()
        }
    }

    #[test]
    fn returns_the_payload_unchanged_when_no_route_matches() {
        let delivery = payload(vec![response("req-1")]);
        let routed = route_deliver_payload(&delivery, None, None, None);
        assert!(routed.for_children.is_empty());
        assert_eq!(routed.for_self, Some(delivery));
        assert_eq!(routed.parent_action, None);
    }

    #[test]
    fn routes_a_matching_response_to_its_child() {
        let state = state(json!({
            "req-1": {"childContinuationToken": "child-a", "kind": "question"},
        }));
        let routed =
            route_deliver_payload(&payload(vec![response("req-1")]), Some(&state), None, None);
        assert_eq!(routed.for_self, None);
        assert_eq!(routed.for_children.len(), 1);
        let bucket = &routed.for_children[0];
        assert_eq!(bucket.child_continuation_token, "child-a");
        assert_eq!(bucket.payload, vec![response("req-1")]);
        assert_eq!(bucket.retire_request_ids, vec!["req-1".to_string()]);
    }

    #[test]
    fn groups_responses_by_child_and_keeps_the_unrouted_remainder() {
        let state = state(json!({
            "req-1": {"childContinuationToken": "child-a", "kind": "question"},
            "req-2": {"childContinuationToken": "child-a", "kind": "question"},
            "req-3": {"childContinuationToken": "child-b", "kind": "question"},
        }));
        let routed = route_deliver_payload(
            &payload(vec![
                response("req-1"),
                response("req-3"),
                response("req-2"),
                response("req-4"),
            ]),
            Some(&state),
            None,
            None,
        );
        assert_eq!(routed.for_children.len(), 2);
        assert_eq!(routed.for_children[0].child_continuation_token, "child-a");
        assert_eq!(
            routed.for_children[0].payload,
            vec![response("req-1"), response("req-2")]
        );
        assert_eq!(routed.for_children[1].child_continuation_token, "child-b");
        assert_eq!(routed.for_self, Some(payload(vec![response("req-4")])));
    }

    #[test]
    fn preserves_other_payload_fields_on_the_remainder() {
        let state = state(json!({
            "req-1": {"childContinuationToken": "child-a", "kind": "question"},
        }));
        let delivery = DeliverPayload {
            input_responses: Some(vec![response("req-1")]),
            message: Some(adam_protocol::UserContent::Text("hello".into())),
            ..Default::default()
        };
        let routed = route_deliver_payload(&delivery, Some(&state), None, None);
        let remainder = routed.for_self.expect("remainder");
        assert_eq!(remainder.input_responses, None);
        assert_eq!(
            remainder.message,
            Some(adam_protocol::UserContent::Text("hello".into()))
        );
    }

    #[test]
    fn restores_a_namespaced_task_response_to_its_child_local_id() {
        let state = state(json!({
            "task-1:req-1": {
                "childContinuationToken": "child-a",
                "childRequestId": "req-1",
                "kind": "question",
                "taskId": "task-1",
            },
        }));
        let routed = route_deliver_payload(
            &payload(vec![response("task-1:req-1")]),
            Some(&state),
            None,
            None,
        );
        let bucket = &routed.for_children[0];
        assert_eq!(bucket.payload, vec![response("req-1")]);
        assert_eq!(bucket.task_id.as_deref(), Some("task-1"));
        assert_eq!(bucket.retire_request_ids, vec!["task-1:req-1".to_string()]);
    }

    #[test]
    fn asks_the_parent_to_cancel_its_turn_on_a_session_limit_stop() {
        let state = state(json!({
            "req-1": {"childContinuationToken": "child-a", "kind": "session-limit"},
        }));
        let routed = route_deliver_payload(
            &payload(vec![InputResponse {
                option_id: Some(SESSION_LIMIT_STOP_OPTION_ID.into()),
                request_id: "req-1".into(),
                text: None,
            }]),
            Some(&state),
            None,
            None,
        );
        assert_eq!(routed.parent_action, Some(RoutedParentAction::CancelTurn));
    }

    #[test]
    fn keeps_approval_routes_until_child_settlement_even_when_the_batch_was_answered() {
        let batch = json!({
            "approvalRequestIds": ["approval-1", "approval-2"],
            "requestIds": ["approval-1", "approval-2"],
        });
        let state = state(json!({
            "approval-1": {
                "batch": batch,
                "childContinuationToken": "child-a",
                "kind": "tool-approval",
            },
            "approval-2": {
                "batch": batch,
                "childContinuationToken": "child-a",
                "kind": "tool-approval",
            },
        }));
        let routed = route_deliver_payload(
            &payload(vec![response("approval-1"), response("approval-2")]),
            Some(&state),
            None,
            None,
        );
        assert!(routed.for_children[0].retire_request_ids.is_empty());
    }

    #[test]
    fn keeps_unanswered_siblings_of_a_partially_answered_batch() {
        let batch = json!({
            "approvalRequestIds": ["approval-1", "approval-2"],
            "requestIds": ["approval-1", "approval-2"],
        });
        let state = state(json!({
            "approval-1": {
                "batch": batch,
                "childContinuationToken": "child-a",
                "kind": "tool-approval",
            },
            "approval-2": {
                "batch": batch,
                "childContinuationToken": "child-a",
                "kind": "tool-approval",
            },
        }));
        let routed = route_deliver_payload(
            &payload(vec![response("approval-1")]),
            Some(&state),
            None,
            None,
        );
        assert!(routed.for_children[0].retire_request_ids.is_empty());
    }

    #[test]
    fn a_vetoed_route_falls_back_to_the_parent_remainder() {
        let state = state(json!({
            "req-1": {"childContinuationToken": "child-a", "kind": "question"},
        }));
        let veto = |_: &str, _: &ProxyInputRequest| false;
        let routed = route_deliver_payload(
            &payload(vec![response("req-1")]),
            Some(&state),
            Some(&veto),
            None,
        );
        assert!(routed.for_children.is_empty());
        assert_eq!(routed.for_self, Some(payload(vec![response("req-1")])));
    }

    #[test]
    fn splits_one_child_token_across_distinct_task_owners() {
        let state = state(json!({
            "task-1:req-1": {
                "childContinuationToken": "child-a",
                "childRequestId": "req-1",
                "kind": "question",
                "taskId": "task-1",
            },
            "task-2:req-1": {
                "childContinuationToken": "child-a",
                "childRequestId": "req-1",
                "kind": "question",
                "taskId": "task-2",
            },
        }));
        let routed = route_deliver_payload(
            &payload(vec![response("task-1:req-1"), response("task-2:req-1")]),
            Some(&state),
            None,
            None,
        );
        assert_eq!(routed.for_children.len(), 2);
        assert_eq!(routed.for_children[0].task_id.as_deref(), Some("task-1"));
        assert_eq!(routed.for_children[1].task_id.as_deref(), Some("task-2"));
    }

    fn answer(request_id: &str, option_id: Option<&str>, text: Option<&str>) -> InputResponse {
        InputResponse {
            option_id: option_id.map(str::to_string),
            request_id: request_id.into(),
            text: text.map(str::to_string),
        }
    }

    /// eve: "keeps original child inboxes separate when they share a continuation alias".
    #[test]
    fn keeps_original_child_inboxes_separate_when_they_share_a_continuation_alias() {
        let state = state(json!({
            "req-a": {
                "childContinuationToken": "child-alias",
                "childSessionInbox": { "sessionId": "child-a" },
                "kind": "question",
            },
            "req-b": {
                "childContinuationToken": "child-alias",
                "childSessionInbox": { "sessionId": "child-b" },
                "kind": "question",
            },
        }));
        let routed = route_deliver_payload(
            &payload(vec![
                answer("req-a", None, Some("A")),
                answer("req-b", None, Some("B")),
            ]),
            Some(&state),
            None,
            None,
        );
        assert_eq!(routed.for_children.len(), 2);
        let [child_a, child_b] = [&routed.for_children[0], &routed.for_children[1]];
        assert_eq!(child_a.child_continuation_token, "child-alias");
        assert_eq!(
            child_a
                .child_session_inbox
                .as_ref()
                .map(|inbox| inbox.session_id.as_str()),
            Some("child-a")
        );
        assert_eq!(child_a.payload, vec![answer("req-a", None, Some("A"))]);
        assert_eq!(
            child_b
                .child_session_inbox
                .as_ref()
                .map(|inbox| inbox.session_id.as_str()),
            Some("child-b")
        );
        assert_eq!(child_b.payload, vec![answer("req-b", None, Some("B"))]);
    }

    /// eve: "routes responses to matching descendants and keeps unknown ones on forSelf".
    #[test]
    fn routes_responses_to_matching_descendants_and_keeps_unknown_ones_on_forself() {
        let state = state(json!({
            "req-a": { "childContinuationToken": "child-a", "kind": "tool-approval" },
            "req-b": { "childContinuationToken": "child-b", "kind": "tool-approval" },
        }));
        let routed = route_deliver_payload(
            &payload(vec![
                answer("req-a", Some("approve"), None),
                answer("req-b", Some("cancel"), None),
                answer("req-parent", Some("ignore"), None),
            ]),
            Some(&state),
            None,
            None,
        );
        assert_eq!(routed.for_children.len(), 2);
        let child = |token: &str| {
            routed
                .for_children
                .iter()
                .find(|child| child.child_continuation_token == token)
                .map(|child| child.payload.clone())
        };
        assert_eq!(
            child("child-a"),
            Some(vec![answer("req-a", Some("approve"), None)])
        );
        assert_eq!(
            child("child-b"),
            Some(vec![answer("req-b", Some("cancel"), None)])
        );
        assert_eq!(
            routed.for_self.and_then(|payload| payload.input_responses),
            Some(vec![answer("req-parent", Some("ignore"), None)])
        );
    }

    /// eve: "preserves non-inputResponses fields on forSelf".
    #[test]
    fn preserves_non_inputresponses_fields_on_forself() {
        let delivery: DeliverPayload =
            serde_json::from_value(json!({ "message": "hello", "customField": { "foo": 1 } }))
                .expect("payload");
        let routed = route_deliver_payload(&delivery, None, None, None);
        assert!(routed.for_children.is_empty());
        assert_eq!(
            serde_json::to_value(routed.for_self).unwrap(),
            json!({ "message": "hello", "customField": { "foo": 1 } })
        );
    }

    /// eve: "returns forSelf as undefined when every response routes to a descendant".
    #[test]
    fn returns_forself_as_undefined_when_every_response_routes_to_a_descendant() {
        let state = state(json!({
            "req-a": { "childContinuationToken": "child-a", "kind": "tool-approval" },
        }));
        let routed = route_deliver_payload(
            &payload(vec![answer("req-a", Some("approve"), None)]),
            Some(&state),
            None,
            None,
        );
        assert_eq!(routed.for_children.len(), 1);
        assert_eq!(routed.for_self, None);
    }

    /// eve: "keeps one task response batch atomic and marks it for its task run".
    #[test]
    fn keeps_one_task_response_batch_atomic_and_marks_it_for_its_task_run() {
        let state = state(json!({
            "task-1:req-a": {
                "childContinuationToken": "child-a",
                "childRequestId": "req-a",
                "kind": "tool-approval",
                "taskId": "task-1",
            },
            "task-1:req-b": {
                "childContinuationToken": "child-a",
                "childRequestId": "req-b",
                "kind": "question",
                "taskId": "task-1",
            },
        }));
        let routed = route_deliver_payload(
            &payload(vec![
                answer("task-1:req-a", Some("approve"), None),
                answer("task-1:req-b", None, Some("west")),
            ]),
            Some(&state),
            None,
            None,
        );
        assert_eq!(
            routed.for_children,
            vec![RoutedChildDelivery {
                input_source: None,
                request_owner: None,
                source_response_indices: vec![Some(0), Some(1)],
                answer_hook: None,
                answered_request_ids: vec!["task-1:req-a".into(), "task-1:req-b".into()],
                child_continuation_token: "child-a".into(),
                child_session_inbox: None,
                child_response_url: None,
                dismissed_request_ids: Vec::new(),
                payload: vec![
                    answer("req-a", Some("approve"), None),
                    answer("req-b", None, Some("west")),
                ],
                retire_request_ids: vec!["task-1:req-b".into()],
                task_id: Some("task-1".into()),
            }]
        );
    }

    /// eve: "keeps identical child-local ids isolated across tasks".
    #[test]
    fn keeps_identical_child_local_ids_isolated_across_tasks() {
        let state = state(json!({
            "task-1:req-shared": {
                "childContinuationToken": "child-a",
                "childRequestId": "req-shared",
                "kind": "tool-approval",
                "taskId": "task-1",
            },
            "task-2:req-shared": {
                "childContinuationToken": "child-b",
                "childRequestId": "req-shared",
                "kind": "tool-approval",
                "taskId": "task-2",
            },
        }));
        let routed = route_deliver_payload(
            &payload(vec![answer("task-1:req-shared", Some("approve"), None)]),
            Some(&state),
            None,
            None,
        );
        assert_eq!(
            routed.for_children,
            vec![RoutedChildDelivery {
                input_source: None,
                request_owner: None,
                source_response_indices: vec![Some(0)],
                answer_hook: None,
                answered_request_ids: vec!["task-1:req-shared".into()],
                child_continuation_token: "child-a".into(),
                child_session_inbox: None,
                child_response_url: None,
                dismissed_request_ids: Vec::new(),
                payload: vec![answer("req-shared", Some("approve"), None)],
                retire_request_ids: vec![],
                task_id: Some("task-1".into()),
            }]
        );
    }

    /// eve: "asks the parent to cancel after routing Stop to a descendant session-limit request".
    #[test]
    fn asks_the_parent_to_cancel_after_routing_stop_to_a_descendant_session_limit_request() {
        let state = state(json!({
            "req-limit": { "childContinuationToken": "child-a", "kind": "session-limit" },
        }));
        let routed = route_deliver_payload(
            &payload(vec![answer("req-limit", Some("stop"), None)]),
            Some(&state),
            None,
            None,
        );
        assert_eq!(
            routed.for_children,
            vec![RoutedChildDelivery {
                input_source: None,
                request_owner: None,
                source_response_indices: vec![Some(0)],
                answer_hook: None,
                answered_request_ids: vec!["req-limit".into()],
                child_continuation_token: "child-a".into(),
                child_session_inbox: None,
                child_response_url: None,
                dismissed_request_ids: Vec::new(),
                payload: vec![answer("req-limit", Some("stop"), None)],
                retire_request_ids: vec!["req-limit".into()],
                task_id: None,
            }]
        );
        assert_eq!(routed.parent_action, Some(RoutedParentAction::CancelTurn));
    }
}

#[cfg(test)]
#[path = "hitl_proxy_raw_tests.rs"]
mod raw_tests;
