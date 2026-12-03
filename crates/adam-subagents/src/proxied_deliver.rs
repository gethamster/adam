//! Splitting one delivery between the parent and its proxied descendants
//! (`execution/proxied-deliver-step.ts`, `routeProxiedDeliverStep`).
//!
//! Every answer whose request id the session proxied for a descendant leaves the parent's
//! delivery. Answers are grouped per child across every payload of the envelope, then:
//!
//! - a task-owned child is answered through its task controller (the task run forwards the
//!   answer and clears `input_required` as one durable decision); a task that is gone or no
//!   longer reachable hands its answers back to the parent under their namespaced ids;
//! - a workflow tool run's own `ask()` hook is resumed with answers and accepted public responder;
//! - any other child receives the full envelope (auth, caller, request and task-delivery ids,
//!   turn policy) with its payloads and their delivery metadata reindexed.
//!
//! Successfully forwarded question and limit routes retire; approval routes remain until the
//! child's definitive settlement. A forwarding failure retries with the routes still in place.
//! The parent's remainder keeps the envelope and its delivery metadata, reindexed onto the
//! surviving payloads.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use adam_definitions::BoxFuture;
use adam_harness::proxy_input_requests::{
    AnswerHookRoute, ProxyInputRequest, create_task_input_request_id, get_proxy_input_requests,
    retire_proxy_input_requests,
};
use adam_harness::types::HarnessSession;
use adam_protocol::inbox::SessionInboxAddress;
use adam_protocol::{
    ChannelDeliveryMetadataEntry, DeliverHookPayload, DeliverPayload, InputResponse, JsonObject,
    JsonValue, TaskInboundAnswerInput,
};
use adam_session::child_session_runtime::{
    RoutedDelivery, SessionEventPublicationInput, SessionEventPublicationResult,
    SessionStateTransition,
};
use adam_session::deliver_payloads::coalesce_deliver_payloads;
use adam_session::durable_session_store::{
    DurableSessionState, read_durable_session, replace_durable_session_snapshot,
};
use adam_session::error::{SessionError, SessionResult};
use adam_tasks::workflow_tool_runs::find_background_workflow_tool_run;
use indexmap::IndexMap;
use sha2::{Digest, Sha256};

use crate::hitl_proxy::{RoutedParentAction, route_deliver_payload};

mod remote_interaction;
pub use remote_interaction::RemoteInteractionAnswer;

/// The owning Session supplies this callback inside its existing fenced routing step.
/// Routing may not substitute a transport-local publication or an unbound engine writer.
pub type ConsumedDeliveryPublisher = Arc<
    dyn Fn(
            SessionEventPublicationInput,
        ) -> BoxFuture<'static, SessionResult<SessionEventPublicationResult>>
        + Send
        + Sync,
>;

/// Whether a task controller took an answer (`sendTaskInboundPayload`'s result).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskAnswerDelivery {
    Delivered,
    /// The task run already finished and disposed its inbox.
    Unreachable,
}

/// The side effects routing performs; the subagent tier implements them against the engine.
pub trait ProxiedDeliverTransport: Send + Sync {
    /// Hands an answer to the task run that owns the blocked child (`sendTaskInboundPayload`).
    fn send_task_answer<'a>(
        &'a self,
        task_inbox_token: &'a str,
        answer: TaskInboundAnswerInput,
    ) -> BoxFuture<'a, SessionResult<TaskAnswerDelivery>>;

    /// Resumes a workflow tool run's own `ask()` hook with its answers
    /// (`resumeWorkflowToolRunAnswers`).
    fn resume_answer_hook<'a>(
        &'a self,
        token: &'a str,
        responses: Vec<InputResponse>,
    ) -> BoxFuture<'a, SessionResult<()>>;

    /// Forwards public attribution derived from the accepted delivery, separate from run auth.
    /// Legacy custom transports keep their previous answer-only behavior.
    fn resume_answer_hook_with_responder<'a>(
        &'a self,
        token: &'a str,
        responses: Vec<InputResponse>,
        _responder: Option<adam_protocol::ResponderIdentity>,
    ) -> BoxFuture<'a, SessionResult<()>> {
        self.resume_answer_hook(token, responses)
    }

    /// Delivers the child's share of the envelope to its session inbox (`resumeSessionInbox`),
    /// addressed by the persisted session when the route recorded one.
    fn resume_child_inbox<'a>(
        &'a self,
        child_continuation_token: &'a str,
        child_session_inbox: Option<&'a SessionInboxAddress>,
        delivery: DeliverHookPayload,
    ) -> BoxFuture<'a, SessionResult<Option<adam_protocol::AcceptedDeliveryReceipt>>>;

    /// Posts current answers using the retained child and original accepted source auth.
    fn post_remote_interaction_answers<'a>(
        &'a self,
        _input: RemoteInteractionAnswer,
    ) -> BoxFuture<'a, SessionResult<Option<String>>> {
        Box::pin(async {
            Err(SessionError::message(
                "Current remote answers require their owning runtime transport.",
            ))
        })
    }

    /// Posts answers to a remote child's parent-derived capability URL.
    fn post_remote_answers<'a>(
        &'a self,
        url: &'a str,
        responses: Vec<InputResponse>,
    ) -> BoxFuture<'a, SessionResult<Option<adam_protocol::AcceptedDeliveryReceipt>>>;
    /// Authenticates a retained static remote destination before forwarding attribution.
    fn post_remote_answers_with_responder<'a>(
        &'a self,
        _parent_session_id: &'a str,
        url: &'a str,
        responses: Vec<InputResponse>,
        _responder: Option<adam_protocol::ResponderIdentity>,
        _child_token: &'a str,
        _target: Option<adam_protocol::RemoteWorkflowAnswerTarget>,
    ) -> BoxFuture<'a, SessionResult<Option<adam_protocol::AcceptedDeliveryReceipt>>> {
        self.post_remote_answers(url, responses)
    }
}

fn joined_delivery_context(
    context: &JsonObject,
    previous_ids: &[String],
    delivery: &DeliverHookPayload,
    payload_indexes: &BTreeSet<usize>,
    same_turn_principal: bool,
) -> SessionResult<JsonObject> {
    let mut next = context.clone();
    let mut ids = previous_ids.to_vec();
    for metadata in delivery.delivery_metadata.iter().flatten() {
        if payload_indexes
            .iter()
            .any(|index| metadata.payload_index == *index as u64)
            && !ids.contains(&metadata.metadata.delivery_id)
        {
            ids.push(metadata.metadata.delivery_id.clone());
        }
    }
    if ids != previous_ids {
        next.insert(
            adam_context::keys::TURN_DELIVERY_IDS_KEY.name().into(),
            serde_json::json!(ids),
        );
    }
    if same_turn_principal && let Some(incoming) = delivery.auth.clone() {
        let auth_key = adam_context::keys::AUTH_KEY.name();
        let previous = context
            .get(auth_key)
            .cloned()
            .map(serde_json::from_value::<Option<adam_protocol::SessionAuthContext>>)
            .transpose()?
            .flatten();
        let refreshed = adam_session::session::turn_principal::refreshed_turn_auth(
            previous.as_ref(),
            incoming,
        )?;
        next.insert(auth_key.into(), serde_json::to_value(refreshed)?);
    }
    Ok(next)
}

// Keep the same verified service-actor projection used for ordinary native message.received.
fn service_message_author(auth: &adam_protocol::SessionAuthContext) -> Option<String> {
    let namespace = auth.authenticator.strip_suffix("-service")?;
    let actor = auth.attributes.get(&format!("{namespace}_actor_id"))?;
    if auth
        .attributes
        .keys()
        .filter(|key| key.ends_with("_actor_id") && !key.ends_with("_initiating_actor_id"))
        .count()
        != 1
    {
        return None;
    }
    match actor {
        adam_protocol::AuthAttributeValue::One(actor) => Some(actor.clone()),
        _ => None,
    }
}

fn delivery_responder(delivery: &DeliverHookPayload) -> Option<adam_protocol::ResponderIdentity> {
    match &delivery.auth {
        Some(auth) => auth
            .as_ref()
            .filter(|auth| auth.principal_type != "anonymous")
            .map(Into::into),
        None => delivery.workflow_responder.clone(),
    }
}

async fn remote_answer_target(
    serialized_context: &JsonObject,
    session: &HarnessSession,
    child: &ChildBucket,
) -> SessionResult<Option<adam_protocol::RemoteWorkflowAnswerTarget>> {
    let Some(response_url) = &child.child_response_url else {
        return Ok(None);
    };
    let token = adam_session::task_input_capability::create_task_input_capability_token(
        &child.child_continuation_token,
    )
    .map_err(SessionError::message)?;
    let routes =
        adam_harness::proxy_input_requests::get_proxy_input_requests(session.state.as_ref());
    let owner_ids: BTreeSet<&str> = routes
        .values()
        .filter(|route| {
            route.child_continuation_token == child.child_continuation_token
                && route.task_id == child.task_id
        })
        .filter_map(|route| {
            route
                .request_owner
                .as_ref()
                .map(|owner| owner.child_session_id.as_str())
        })
        .collect();
    if child.task_id.is_none() && owner_ids.is_empty() {
        // A legacy URL alone does not bind this answer to a retained parent-owned handle.
        return Ok(None);
    }
    let handles = adam_harness::handles::store::get_agent_handle_store(session.state.as_ref())
        .map_err(SessionError::from)?
        .map(|store| store.handles)
        .unwrap_or_default();
    let mut target = None;
    for handle in handles {
        let adam_harness::handles::store::AgentHandle::Claimed {
            identity,
            address:
                adam_harness::handles::store::AgentAddress::Remote {
                    session_id,
                    url,
                    credential_resolver,
                    ..
                },
            owner_id,
            call_id,
            ..
        } = handle
        else {
            continue;
        };
        if child.task_id.as_ref().is_some_and(|task| task != &owner_id)
            || (!owner_ids.is_empty() && !owner_ids.contains(session_id.as_str()))
        {
            continue;
        }
        let expected = crate::remote_route_url::create_remote_agent_route_url(
            &url,
            &adam_protocol::routes::create_eve_task_input_route_path(&token),
        )
        .map_err(|_| SessionError::message("Invalid retained remote answer destination."))?;
        if &expected != response_url {
            continue;
        }
        let Some(resolver_id) = credential_resolver.and_then(|resolver| resolver.resolver_id)
        else {
            continue;
        };
        let candidate = adam_protocol::RemoteWorkflowAnswerTarget {
            parent_session_id: Some(session.session_id.clone()),
            child_session_id: Some(session_id.clone()),
            call_id,
            owner_node_id: None,
            name: identity.name,
            url,
            resolver_id,
        };
        if target.as_ref().is_some_and(|prior| prior != &candidate) {
            return Err(SessionError::message(
                "Ambiguous retained remote answer destination.",
            ));
        }
        target = Some(candidate);
    }
    if let Some(target) = target.as_mut()
        && serialized_context.contains_key(adam_runtime::runtime_context_keys::BUNDLE_KEY.name())
    {
        // This is the parent's retained runtime context, never a field supplied by an answer.
        // Use the existing bundle codec to validate its artifact source and active node together.
        use adam_context::ContextReaderExt;
        let context = adam_context::deserialize_context(serialized_context.clone())
            .await
            .map_err(SessionError::from)?;
        let bundle = context
            .get(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
            .ok_or_else(|| {
                SessionError::message("Remote answer owner requires its retained runtime bundle.")
            })?;
        target.owner_node_id = Some(bundle.node.node_id.clone());
    }
    Ok(target)
}

/// One child's share of the envelope (`ChildBucket`).
struct ChildBucket {
    source_response_indices: Vec<Vec<Option<usize>>>,
    answer_hook: Option<AnswerHookRoute>,
    child_continuation_token: String,
    child_session_inbox: Option<SessionInboxAddress>,
    child_response_url: Option<String>,
    metadata: Vec<ChannelDeliveryMetadataEntry>,
    payloads: Vec<DeliverPayload>,
    retire_request_ids: Vec<String>,
    source_payload_indexes: Vec<usize>,
    task_id: Option<String>,
}

/// A delivery share is an identity for deduplication and tracing, never responder authority.
fn forwarded_delivery_id(parent_session_id: &str, delivery_id: &str, child: &str) -> String {
    let encoded = serde_json::to_vec(&[
        "eve.forwarded-delivery/v1",
        parent_session_id,
        delivery_id,
        child,
    ])
    .expect("string tuple serializes");
    format!("forwarded:{}", hex::encode(Sha256::digest(encoded)))
}

fn child_delivery_identity(
    child_token: &str,
    inbox: Option<&SessionInboxAddress>,
    routes: &IndexMap<String, ProxyInputRequest>,
) -> String {
    if let Some(inbox) = inbox {
        return format!("session:{}", inbox.session_id);
    }
    let session_ids: BTreeSet<&str> = routes
        .values()
        .filter(|route| route.child_continuation_token == child_token)
        .filter_map(|route| {
            route
                .request_owner
                .as_ref()
                .map(|owner| owner.child_session_id.as_str())
                .or_else(|| {
                    route
                        .remote_interaction
                        .as_ref()
                        .map(|owner| owner.child_session_id.as_str())
                })
        })
        .collect();
    if session_ids.len() == 1 {
        return format!("session:{}", session_ids.first().expect("one session"));
    }
    // Old captured routes may only have their original token. Hash it, never expose it.
    format!("token:{child_token}")
}

fn answer_scopes(
    parent: &str,
    routes: &IndexMap<String, ProxyInputRequest>,
    child: &ChildBucket,
    delivery: &DeliverHookPayload,
    evidence: &[adam_session::session::delivery_receipts::DeliveryReceiptEvidence],
) -> Vec<(
    crate::answer_receipts::ApprovalInteraction,
    Vec<adam_session::session::delivery_receipts::NativeAnswerSource>,
)> {
    routes
        .iter()
        .filter_map(|(id, route)| {
            if route.child_continuation_token != child.child_continuation_token
                || route.task_id != child.task_id
                || route.child_response_url != child.child_response_url
            {
                return None;
            }
            let scope = crate::answer_receipts::ApprovalInteraction::for_route(parent, id, route)?;
            let mut selected = delivery.clone();
            for payload in &mut selected.payloads {
                if let Some(responses) = payload.input_responses.as_mut() {
                    responses.retain(|response| &response.request_id == id);
                }
            }
            let sources = adam_session::session::delivery_receipts::native_sources_for_payloads(
                evidence,
                parent,
                &selected,
                &child.source_payload_indexes,
            );
            // A route without a response in this share must not acquire a receipt association.
            if !child.source_payload_indexes.iter().any(|i| {
                selected.payloads.get(*i).is_some_and(|payload| {
                    payload
                        .input_responses
                        .as_ref()
                        .is_some_and(|responses| !responses.is_empty())
                })
            }) {
                return None;
            }
            Some((scope, sources))
        })
        .collect()
}

/// Prepare descriptors before transport, then retain them only for its successful result.
fn native_relay_answers(
    child: &ChildBucket,
    session: &HarnessSession,
    delivery: &DeliverHookPayload,
    evidence: &[adam_session::session::delivery_receipts::DeliveryReceiptEvidence],
) -> SessionResult<Vec<adam_session::child_session_runtime::NativeRelayedAnswer>> {
    let mut answers = Vec::new();
    for id in &child.retire_request_ids {
        if !get_proxy_input_requests(session.state.as_ref())
            .get(id)
            .is_some_and(|route| {
                route.request_owner.is_some() && route.remote_interaction.is_none()
            })
        {
            continue;
        }
        if adam_harness::clear_context::verified_proxy_event_if_recorded(
            session.state.as_ref(),
            id,
        )?
        .is_none()
        {
            continue;
        }
        let mut selected = delivery.clone();
        for payload in &mut selected.payloads {
            if let Some(responses) = &mut payload.input_responses {
                responses.retain(|response| response.request_id == *id);
            }
        }
        let Some(response) = child
            .source_payload_indexes
            .iter()
            .filter_map(|index| selected.payloads.get(*index))
            .flat_map(|payload| payload.input_responses.iter().flatten())
            .next()
            .cloned()
        else {
            continue;
        };
        let request =
            adam_session::child_session_runtime::NativeRelayRequest::retained(session, id)?;
        if request.request.kind != adam_protocol::InputRequestKind::Question {
            continue;
        }
        let sources = adam_session::session::delivery_receipts::native_sources_for_payloads(
            evidence,
            &session.session_id,
            &selected,
            &child.source_payload_indexes,
        );
        answers.push(adam_session::child_session_runtime::NativeRelayedAnswer {
            disposition: if child.answer_hook.is_some() && child.task_id.is_none() {
                adam_session::child_session_runtime::NativeRelayAnswerDisposition::Answered
            } else {
                adam_session::child_session_runtime::NativeRelayAnswerDisposition::Forwarded
            },
            request,
            response,
            sources,
        });
    }
    Ok(answers)
}

/// Splits `delivery` and forwards every descendant's share (`routeProxiedDeliverStep`).
pub async fn route_proxied_deliver(
    transport: &dyn ProxiedDeliverTransport,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    delivery: DeliverHookPayload,
    receipt_evidence: &[adam_session::session::delivery_receipts::DeliveryReceiptEvidence],
    publication: ConsumedDeliveryPublisher,
) -> SessionResult<RoutedDelivery> {
    route_proxied_deliver_with_coordinates(
        transport,
        serialized_context,
        session_state,
        delivery,
        receipt_evidence,
        publication,
        None,
    )
    .await
}

pub(crate) async fn route_proxied_deliver_with_coordinates(
    transport: &dyn ProxiedDeliverTransport,
    serialized_context: &JsonObject,
    session_state: &DurableSessionState,
    delivery: DeliverHookPayload,
    receipt_evidence: &[adam_session::session::delivery_receipts::DeliveryReceiptEvidence],
    publication: ConsumedDeliveryPublisher,
    source_coordinates: Option<adam_session::child_session_runtime::SessionEventPublication>,
) -> SessionResult<RoutedDelivery> {
    delivery
        .validate_original_delivery_auth()
        .map_err(SessionError::message)?;
    let durable = read_durable_session(session_state)?;
    // Validate the typed context slot before any child forwarding can have effects.
    let delivery_key = adam_context::keys::TURN_DELIVERY_IDS_KEY.name();
    let parent_delivery_ids: Vec<String> = if delivery
        .delivery_metadata
        .as_ref()
        .is_some_and(|metadata| !metadata.is_empty())
    {
        serde_json::from_value(
            serialized_context
                .get(delivery_key)
                .cloned()
                .unwrap_or_else(|| serde_json::json!([])),
        )
        .map_err(|error| SessionError::message(format!("Invalid parent delivery IDs: {error}")))?
    } else {
        Vec::new()
    };
    let mut session = HarnessSession {
        session_id: durable.session_id.clone(),
        continuation_token: durable.continuation_token.clone(),
        state: durable.state.clone(),
        ..Default::default()
    };
    let owned_state = durable.state.clone();
    let proxy_routes = get_proxy_input_requests(owned_state.as_ref());
    let same_turn_principal =
        adam_session::session::turn_principal::delivery_matches_serialized_turn_principal(
            serialized_context,
            &delivery,
        )?;
    let pending_request_ids =
        adam_harness::input_requests::get_pending_input_request_ids(owned_state.as_ref());
    let has_native_explicit_response = delivery
        .payloads
        .iter()
        .flat_map(|payload| payload.input_responses.iter().flatten())
        .any(|response| {
            proxy_routes.contains_key(&response.request_id)
                || pending_request_ids.contains(&response.request_id)
        });
    // One envelope cannot answer the same native head twice. Later payloads may advance to
    // the next global head, while approval routes stay live until actual child settlement.
    let mut taken = BTreeSet::new();
    let resolved_questions: parking_lot::Mutex<BTreeSet<String>> = Default::default();
    let allow_route = |request_id: &str, route: &ProxyInputRequest| {
        if resolved_questions.lock().contains(request_id) {
            return false;
        }
        match &route.task_id {
            None => true,
            Some(task_id) => find_background_workflow_tool_run(owned_state.as_ref(), task_id)
                .ok()
                .flatten()
                .is_some(),
        }
    };
    // Only a person's own message may answer or skip a pending question: a delegated child (its
    // own `eve.channel` or `eve.sessionCallback` context), a caller-relayed delivery, or a
    // task-completion delivery are never proxying a human's own steering text.
    let resolve_message = same_turn_principal
        && !has_delegated_session_context(serialized_context)
        && delivery.caller.is_none()
        && delivery.task_delivery_id.is_none();

    // Only exact native raw conversion contributes derived response evidence. The original
    // delivery remains intact for requester/auth/metadata and the parent remainder.
    let mut answer_delivery = delivery.clone();
    let mut answer_evidence = receipt_evidence.to_vec();
    let mut parent_payloads: BTreeMap<usize, DeliverPayload> = BTreeMap::new();
    let mut parent_indices: BTreeMap<usize, Vec<Option<usize>>> = BTreeMap::new();
    let mut children: IndexMap<String, ChildBucket> = IndexMap::new();
    let mut cancel_turn = false;
    let mut consumed_payload_indexes = BTreeSet::new();
    for (source_payload_index, payload) in delivery.payloads.iter().enumerate() {
        let head = if resolve_message
            && payload.input_responses.as_ref().is_none_or(Vec::is_empty)
            && crate::hitl_proxy::typed_message_text(payload)
                .is_some_and(|text| !text.trim().is_empty())
        {
            match adam_harness::prompt_selection::next_prompt_head(&session, &taken) {
                Ok(head) => head,
                Err(_) if has_native_explicit_response => {
                    // This payload cannot be interpreted without a native typed owner. Keep
                    // it untouched for the parent while independently owned explicit shares
                    // still traverse their existing child policy/receipt path.
                    parent_indices.insert(
                        source_payload_index,
                        (0..payload.input_responses.as_ref().map_or(0, Vec::len))
                            .map(Some)
                            .collect(),
                    );
                    parent_payloads.insert(source_payload_index, payload.clone());
                    continue;
                }
                Err(error) => return Err(error.into()),
            }
        } else {
            None
        };
        let routed = route_deliver_payload(
            payload,
            owned_state.as_ref(),
            Some(&allow_route),
            head.as_ref(),
        );
        if let Some(head) = head.as_ref().filter(|h| h.is_proxy()) {
            let mut responses = routed
                .for_children
                .iter()
                .flat_map(|child| child.payload.iter())
                .filter(|response| response.request_id == head.request().request_id)
                .cloned()
                .collect::<Vec<_>>();
            if let Some(route) = proxy_routes
                .get(&head.request().request_id)
                .filter(|route| route.remote_interaction.is_some())
            {
                for child in &routed.for_children {
                    if !child
                        .answered_request_ids
                        .contains(&head.request().request_id)
                    {
                        continue;
                    }
                    for response in &child.payload {
                        if route.child_request_id.as_deref() == Some(response.request_id.as_str()) {
                            let mut parent_response = response.clone();
                            parent_response.request_id = head.request().request_id.clone();
                            if !responses.contains(&parent_response) {
                                responses.push(parent_response);
                            }
                        }
                    }
                }
            }
            for response in &responses {
                answer_evidence.extend(
                    adam_session::session::delivery_receipts::bind_typed_proxy_response(
                        receipt_evidence,
                        &session,
                        &delivery,
                        source_payload_index,
                        head,
                        response,
                        serialized_context.get(adam_context::keys::AUTH_KEY.name()),
                    ),
                );
                answer_delivery.payloads[source_payload_index].input_responses =
                    Some(vec![response.clone()]);
            }
        }
        if routed.parent_action == Some(RoutedParentAction::CancelTurn) {
            cancel_turn = true;
        }
        if resolve_message
            && payload.message.is_some()
            && routed.for_self.is_none()
            && !routed.for_children.is_empty()
        {
            consumed_payload_indexes.insert(source_payload_index);
        }
        if let Some(for_self) = routed.for_self {
            parent_indices.insert(source_payload_index, routed.parent_response_indices);
            parent_payloads.insert(source_payload_index, for_self);
        }
        for for_child in routed.for_children {
            taken.extend(for_child.answered_request_ids.iter().cloned());
            if for_child.answer_hook.is_some() {
                resolved_questions
                    .lock()
                    .extend(for_child.answered_request_ids.iter().cloned());
            }
            let key = serde_json::to_string(&(
                &for_child.child_continuation_token,
                &for_child.child_session_inbox,
                &for_child.child_response_url,
                &for_child.task_id,
                &for_child.request_owner,
                &for_child.input_source,
            ))?;
            let destination = child_delivery_identity(
                &for_child.child_continuation_token,
                for_child.child_session_inbox.as_ref(),
                &proxy_routes,
            );
            // Distinct sources at one destination are distinct accepted shares. Existing
            // no-source histories retain their original destination-based dedup identity.
            let child_identity = match &for_child.input_source {
                Some(source) => serde_json::to_string(&(
                    "relay-source",
                    destination,
                    &for_child.request_owner,
                    source,
                ))?,
                None => destination,
            };
            let child = children.entry(key).or_insert_with(|| ChildBucket {
                source_response_indices: Vec::new(),
                answer_hook: for_child.answer_hook.clone(),
                child_continuation_token: for_child.child_continuation_token.clone(),
                child_session_inbox: for_child.child_session_inbox.clone(),
                child_response_url: for_child.child_response_url.clone(),
                metadata: Vec::new(),
                payloads: Vec::new(),
                retire_request_ids: Vec::new(),
                source_payload_indexes: Vec::new(),
                task_id: for_child.task_id.clone(),
            });
            let child_payload_index = child.payloads.len() as u64;
            child
                .source_response_indices
                .push(for_child.source_response_indices);
            child.payloads.push(DeliverPayload {
                input_responses: Some(for_child.payload),
                ..Default::default()
            });
            child
                .retire_request_ids
                .extend(for_child.retire_request_ids);
            child.source_payload_indexes.push(source_payload_index);
            for metadata in delivery.delivery_metadata.iter().flatten() {
                if metadata.payload_index == source_payload_index as u64 {
                    let mut metadata = metadata.clone();
                    metadata.payload_index = child_payload_index;
                    metadata.metadata.delivery_id = forwarded_delivery_id(
                        &session.session_id,
                        &metadata.metadata.delivery_id,
                        &child_identity,
                    );
                    child.metadata.push(metadata);
                }
            }
        }
    }

    // Validate retained remote ownership before authored hooks can observe an admission.
    // These checks prepare no answer receipt and perform no transport effect.
    for child in children.values() {
        if remote_interaction::target(serialized_context, &session, child, &proxy_routes)
            .await?
            .is_some()
        {
            remote_interaction::source_auth(&delivery, &child.source_payload_indexes)?;
        } else if child.child_response_url.is_some() {
            remote_answer_target(serialized_context, &session, child).await?;
        }
    }

    let mut publication_transition = SessionStateTransition::default();
    let mut publication_context = serialized_context.clone();
    if !consumed_payload_indexes.is_empty() {
        publication_context = joined_delivery_context(
            serialized_context,
            &parent_delivery_ids,
            &delivery,
            &consumed_payload_indexes,
            same_turn_principal,
        )?;
        let emission =
            adam_harness::emission_state::get_harness_emission_state(session.state.as_ref());
        let author = publication_context
            .get(adam_context::keys::AUTH_KEY.name())
            .cloned()
            .map(serde_json::from_value::<Option<adam_protocol::SessionAuthContext>>)
            .transpose()?
            .flatten()
            .as_ref()
            .and_then(service_message_author);
        let events = if emission.turn_id.is_empty() {
            // Existing ended-Conversation answers still route, without inventing an event
            // or borrowing the old turn's cancellation authority. The publisher still probes
            // the real bound routing attempt before any answer effect.
            Vec::new()
        } else {
            consumed_payload_indexes
                .iter()
                .filter_map(|index| delivery.payloads[*index].message.as_ref())
                .map(|message| {
                    let mut event = adam_protocol::create_message_received_event(
                        None,
                        message,
                        emission.sequence,
                        emission.turn_id.clone(),
                    );
                    if let adam_protocol::StreamEventBody::MessageReceived(data) = &mut event {
                        data.author_id = author.clone();
                    }
                    event
                })
                .collect()
        };
        let published = publication(SessionEventPublicationInput {
            serialized_context: publication_context.clone(),
            session_state: session_state.clone(),
            events,
            turn_id: emission.turn_id,
        })
        .await?;
        publication_transition = published.transition;
        if let Some(context) = &publication_transition.serialized_context {
            publication_context = context.clone();
        }
        // Joining the original accepted identities is itself part of the transition, even
        // when the channel/hook publisher has no additional context changes to return.
        publication_transition.serialized_context =
            (publication_context != *serialized_context).then(|| publication_context.clone());
        if published.cancelled {
            return Ok(RoutedDelivery::CancelTurn {
                transition: publication_transition,
            });
        }
        if let Some(state) = &publication_transition.session_state {
            session.state = read_durable_session(state)?.state;
        }
    }

    let native_relay_origin = session.clone();
    let mut completed_relay_answers = Vec::new();
    let mut retired = false;
    let mut forwarded_payload_indexes = BTreeSet::new();
    for child in children.into_values() {
        let relay_answers = native_relay_answers(
            &child,
            &native_relay_origin,
            &answer_delivery,
            &answer_evidence,
        )?;
        let answer_scopes = answer_scopes(
            &session.session_id,
            &proxy_routes,
            &child,
            &answer_delivery,
            &answer_evidence,
        );
        let forwarding_id = format!(
            "answer:{}",
            hex::encode(Sha256::digest(
                serde_json::to_vec(&serde_json::json!([
                    session.session_id,
                    child.child_continuation_token,
                    child.task_id,
                    child.payloads,
                    adam_session::session::delivery_receipts::native_sources_for_payloads(
                        &answer_evidence,
                        &session.session_id,
                        &answer_delivery,
                        &child.source_payload_indexes,
                    ),
                ]))
                .expect("native forwarding data serializes")
            ))
        );
        // Current remote answers keep their authenticated Session route even for a
        // background-owned invoking run; task ownership only governs lifecycle cleanup.
        if let Some(target) =
            remote_interaction::target(serialized_context, &session, &child, &proxy_routes).await?
        {
            let responses = coalesce_deliver_payloads(&child.payloads)
                .input_responses
                .unwrap_or_default();
            let remote_delivery_id = transport
                .post_remote_interaction_answers(RemoteInteractionAnswer {
                    target,
                    responses,
                    auth: remote_interaction::source_auth(
                        &delivery,
                        &child.source_payload_indexes,
                    )?,
                    idempotency_key: forwarding_id.clone(),
                })
                .await?;
            for (scope, sources) in &answer_scopes {
                session.state = crate::answer_receipts::acknowledge_remote_answer(
                    session.state.as_ref(),
                    scope,
                    remote_delivery_id.as_deref(),
                    sources,
                );
            }
            forwarded_payload_indexes.extend(child.source_payload_indexes.iter().copied());
            retired = true;
            continue;
        }
        // A task-owned executor is addressed through its task controller. The controller
        // forwards the answer and clears `input_required` as one durable decision, so its view
        // cannot claim the child resumed first.
        if let Some(task_id) = child.task_id.clone() {
            let entry = find_background_workflow_tool_run(session.state.as_ref(), &task_id)
                .map_err(|error| SessionError::message(error.to_string()))?;
            let Some(entry) = entry else {
                merge_stranded_responses(
                    &mut parent_payloads,
                    &mut parent_indices,
                    &child,
                    Some(&task_id),
                );
                continue;
            };
            let answer = TaskInboundAnswerInput {
                forwarding_id: Some(forwarding_id.clone()),
                workflow_responder: delivery
                    .auth
                    .is_none()
                    .then(|| delivery.workflow_responder.clone())
                    .flatten(),
                remote_target: remote_answer_target(serialized_context, &session, &child).await?,
                auth: delivery
                    .auth
                    .as_ref()
                    .map(|auth| serde_json::to_value(auth).unwrap_or(JsonValue::Null)),
                child_continuation_token: child.child_continuation_token.clone(),
                child_session_inbox: child.child_session_inbox.clone(),
                child_response_url: child.child_response_url.clone(),
                input_responses: coalesce_deliver_payloads(&child.payloads)
                    .input_responses
                    .unwrap_or_default(),
                kind: Default::default(),
                task_id: task_id.clone(),
            };
            match transport
                .send_task_answer(&entry.address.hook_token, answer)
                .await?
            {
                TaskAnswerDelivery::Unreachable => {
                    merge_stranded_responses(
                        &mut parent_payloads,
                        &mut parent_indices,
                        &child,
                        Some(&task_id),
                    );
                }
                TaskAnswerDelivery::Delivered => {
                    completed_relay_answers.extend(relay_answers);
                    for (scope, sources) in &answer_scopes {
                        session.state = crate::answer_receipts::remember_task_answer(
                            session.state.as_ref(),
                            scope,
                            &forwarding_id,
                            sources,
                        );
                    }
                    forwarded_payload_indexes.extend(child.source_payload_indexes.iter().copied());
                    session = retire_proxy_input_requests(&session, &child.retire_request_ids);
                    retired = true;
                }
            }
            continue;
        }

        let responses = coalesce_deliver_payloads(&child.payloads)
            .input_responses
            .unwrap_or_default();
        let receipt = if child.answer_hook.is_some() {
            transport
                .resume_answer_hook_with_responder(
                    &child.child_continuation_token,
                    responses,
                    delivery_responder(&delivery),
                )
                .await?;
            None
        } else if let Some(url) = &child.child_response_url {
            transport
                .post_remote_answers_with_responder(
                    &session.session_id,
                    url,
                    responses,
                    delivery_responder(&delivery),
                    &child.child_continuation_token,
                    remote_answer_target(serialized_context, &session, &child).await?,
                )
                .await?
        } else {
            let child_delivery = DeliverHookPayload {
                original_delivery_auth: delivery
                    .select_original_delivery_auth(&child.source_payload_indexes),
                delivery_metadata: (!child.metadata.is_empty()).then(|| child.metadata.clone()),
                payloads: child.payloads.clone(),
                ..delivery.clone()
            };
            match transport
                .resume_child_inbox(
                    &child.child_continuation_token,
                    child.child_session_inbox.as_ref(),
                    child_delivery,
                )
                .await
            {
                Ok(receipt) => receipt,
                // A child whose inbox is gone cannot take the answer. Withdraw only its forwarded
                // questions and keep the answer with this session, instead of failing the session.
                Err(error) if error.is_inactive_command_target() => {
                    tracing::warn!(
                        child = %child.child_continuation_token,
                        "A child session's inbox is gone; its forwarded question is withdrawn and the answer stays with this session."
                    );
                    merge_stranded_responses(
                        &mut parent_payloads,
                        &mut parent_indices,
                        &child,
                        None,
                    );
                    session = retire_proxy_input_requests(&session, &child.retire_request_ids);
                    retired = true;
                    continue;
                }
                Err(error) => return Err(error),
            }
        };
        for (scope, sources) in &answer_scopes {
            session.state = crate::answer_receipts::acknowledge_answer(
                session.state.as_ref(),
                scope,
                receipt.as_ref(),
                sources,
            );
        }
        completed_relay_answers.extend(relay_answers);
        // Forwarded questions and limits retire here. Approval answers keep their route until
        // the child emits approval.settled, since it may refuse the responder.
        forwarded_payload_indexes.extend(child.source_payload_indexes.iter().copied());
        session = retire_proxy_input_requests(&session, &child.retire_request_ids);
        retired = true;
    }

    if !same_turn_principal {
        parent_payloads.retain(|payload_index, payload| {
            let old_indices = parent_indices.remove(payload_index).unwrap_or_default();
            if let Some(responses) = payload.input_responses.take() {
                let kept = responses
                    .into_iter()
                    .enumerate()
                    .filter(|(_, response)| pending_request_ids.contains(&response.request_id))
                    .collect::<Vec<_>>();
                parent_indices.insert(
                    *payload_index,
                    kept.iter()
                        .map(|(index, _)| old_indices.get(*index).copied().unwrap_or(None))
                        .collect(),
                );
                payload.input_responses = (!kept.is_empty())
                    .then(|| kept.into_iter().map(|(_, response)| response).collect());
            }
            payload.message.is_some()
                || payload.input_responses.is_some()
                || payload.context.is_some()
                || payload.output_schema.is_some()
                || payload.task.is_some()
                || payload.extra.values().any(|value| !value.is_null())
        });
    }

    // Keep both consumed and successfully forwarded shares under the original parent identity.
    let published_delivery_ids = if delivery
        .delivery_metadata
        .as_ref()
        .is_some_and(|metadata| !metadata.is_empty())
    {
        publication_context
            .get(delivery_key)
            .cloned()
            .map(serde_json::from_value::<Vec<String>>)
            .transpose()?
            .unwrap_or(parent_delivery_ids)
    } else {
        parent_delivery_ids
    };
    let next_context = joined_delivery_context(
        &publication_context,
        &published_delivery_ids,
        &delivery,
        &forwarded_payload_indexes,
        same_turn_principal,
    )?;
    let transition = SessionStateTransition {
        serialized_context: (next_context != *serialized_context).then_some(next_context),
        session_state: if retired && session.state != durable.state {
            let mut next = publication_transition
                .session_state
                .as_ref()
                .map(read_durable_session)
                .transpose()?
                .unwrap_or_else(|| durable.clone());
            next.state = session.state.clone();
            Some(replace_durable_session_snapshot(
                publication_transition
                    .session_state
                    .as_ref()
                    .unwrap_or(session_state),
                &next,
            ))
        } else {
            publication_transition.session_state
        },
    };
    if let Some(coordinates) = &source_coordinates {
        let remaining = get_proxy_input_requests(session.state.as_ref())
            .iter()
            .filter(|(_, route)| {
                route.request_owner.is_some() && route.remote_interaction.is_none()
            })
            .filter_map(|(id, _)| {
                match adam_harness::clear_context::verified_proxy_event_if_recorded(
                    session.state.as_ref(),
                    id,
                ) {
                    Ok(None) => None,
                    Ok(Some(_)) => Some(
                        adam_session::child_session_runtime::NativeRelayRequest::retained(
                            &session, id,
                        ),
                    ),
                    Err(error) => Some(Err(error.into())),
                }
            })
            .collect::<SessionResult<Vec<_>>>()?;
        coordinates.record_relay_answers(
            completed_relay_answers,
            remaining,
            !parent_payloads.is_empty(),
            cancel_turn,
        )?;
    }
    if cancel_turn {
        return Ok(RoutedDelivery::CancelTurn { transition });
    }
    let parent_metadata: Vec<ChannelDeliveryMetadataEntry> = parent_payloads
        .keys()
        .enumerate()
        .flat_map(|(payload_index, source_payload_index)| {
            delivery
                .delivery_metadata
                .iter()
                .flatten()
                .filter(move |metadata| metadata.payload_index == *source_payload_index as u64)
                .map(move |metadata| ChannelDeliveryMetadataEntry {
                    payload_index: payload_index as u64,
                    ..metadata.clone()
                })
        })
        .collect();
    let parent_original_auth = delivery
        .select_original_delivery_auth(&parent_payloads.keys().copied().collect::<Vec<_>>());
    if let Some(coordinates) = source_coordinates {
        coordinates.record_remainder_indices(
            parent_payloads
                .keys()
                .map(
                    |index| adam_session::child_session_runtime::RoutedPayloadIndices {
                        payload_index: *index,
                        response_indices: parent_indices.remove(index).unwrap_or_default(),
                    },
                )
                .collect(),
        );
    }
    let remainder = (!parent_payloads.is_empty()).then(|| DeliverHookPayload {
        original_delivery_auth: parent_original_auth,
        delivery_metadata: (!parent_metadata.is_empty()).then_some(parent_metadata),
        payloads: parent_payloads.into_values().collect(),
        ..delivery
    });
    Ok(RoutedDelivery::Remainder {
        transition,
        remainder,
    })
}

/// Answers to a task or child that finished mid-flight rejoin the parent-local remainder, where
/// the model sees them as stale rather than silently vanishing (`mergeStrandedResponses`).
fn merge_stranded_responses(
    parent_payloads: &mut BTreeMap<usize, DeliverPayload>,
    parent_indices: &mut BTreeMap<usize, Vec<Option<usize>>>,
    child: &ChildBucket,
    task_id: Option<&str>,
) {
    for (child_payload_index, payload) in child.payloads.iter().enumerate() {
        let Some(source_payload_index) = child.source_payload_indexes.get(child_payload_index)
        else {
            continue;
        };
        let stranded: Vec<InputResponse> = payload
            .input_responses
            .iter()
            .flatten()
            .map(|response| InputResponse {
                request_id: task_id.map_or_else(
                    || response.request_id.clone(),
                    |task_id| create_task_input_request_id(task_id, &response.request_id),
                ),
                ..response.clone()
            })
            .collect();
        if stranded.is_empty() {
            continue;
        }
        parent_indices
            .entry(*source_payload_index)
            .or_default()
            .extend(
                child
                    .source_response_indices
                    .get(child_payload_index)
                    .cloned()
                    .unwrap_or_default(),
            );
        let for_self = parent_payloads.entry(*source_payload_index).or_default();
        for_self
            .input_responses
            .get_or_insert_with(Vec::new)
            .extend(stranded);
    }
}

/// Whether this session was created as a delegated child behind a parent input proxy
/// (`hasDelegatedSessionContext`).
fn has_delegated_session_context(serialized_context: &JsonObject) -> bool {
    if serialized_context.contains_key(adam_context::key_names::SESSION_CALLBACK_CONTEXT_KEY_NAME)
        || serialized_context.contains_key(adam_context::keys::PARENT_SESSION_KEY.name())
    {
        return true;
    }
    serialized_context
        .get(adam_context::key_names::CHANNEL_CONTEXT_KEY_NAME)
        .and_then(|value| value.as_object())
        .and_then(|channel| channel.get("kind"))
        .and_then(|kind| kind.as_str())
        == Some("subagent")
}

#[cfg(test)]
mod tests {
    //! `execution/session/turn-step.test.ts` (`describe("routeProxiedDeliverStep")`). eve mocks
    //! `resumeHook` and `sendTaskInboundPayload`; here a recording transport stands in for both.

    use std::collections::VecDeque;
    use std::sync::Mutex;

    use adam_harness::proxy_input_requests::{
        get_proxy_input_requests, upsert_proxy_input_requests,
    };
    use adam_session::durable_session_store::create_durable_session_state;
    use serde_json::json;

    use super::*;

    #[derive(Debug, PartialEq)]
    enum Call {
        TaskAnswer {
            token: String,
            answer: JsonValue,
        },
        AnswerHook {
            token: String,
            responses: Vec<InputResponse>,
        },
        ChildInbox {
            address: String,
            delivery: JsonValue,
        },
        Remote {
            url: String,
        },
    }

    #[derive(Default)]
    struct Recorder {
        calls: Mutex<Vec<Call>>,
        task_results: Mutex<VecDeque<SessionResult<TaskAnswerDelivery>>>,
        child_inbox_missing: bool,
    }

    impl Recorder {
        fn calls(&self) -> Vec<Call> {
            std::mem::take(&mut *self.calls.lock().unwrap())
        }
    }

    impl ProxiedDeliverTransport for Recorder {
        fn send_task_answer<'a>(
            &'a self,
            task_inbox_token: &'a str,
            answer: TaskInboundAnswerInput,
        ) -> BoxFuture<'a, SessionResult<TaskAnswerDelivery>> {
            self.calls.lock().unwrap().push(Call::TaskAnswer {
                token: task_inbox_token.into(),
                answer: serde_json::to_value(answer).unwrap(),
            });
            let result = self
                .task_results
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(Ok(TaskAnswerDelivery::Delivered));
            Box::pin(async move { result })
        }
        fn resume_answer_hook<'a>(
            &'a self,
            token: &'a str,
            responses: Vec<InputResponse>,
        ) -> BoxFuture<'a, SessionResult<()>> {
            self.calls.lock().unwrap().push(Call::AnswerHook {
                token: token.into(),
                responses,
            });
            Box::pin(async { Ok(()) })
        }
        fn resume_child_inbox<'a>(
            &'a self,
            child_continuation_token: &'a str,
            child_session_inbox: Option<&'a SessionInboxAddress>,
            delivery: DeliverHookPayload,
        ) -> BoxFuture<'a, SessionResult<Option<adam_protocol::AcceptedDeliveryReceipt>>> {
            let address = match child_session_inbox {
                Some(inbox) => format!("session:{}", inbox.session_id),
                None => child_continuation_token.to_string(),
            };
            self.calls.lock().unwrap().push(Call::ChildInbox {
                address: address.clone(),
                delivery: serde_json::to_value(delivery).unwrap(),
            });
            let missing = self.child_inbox_missing;
            Box::pin(async move {
                if missing {
                    Err(SessionError::HookNotFound(address))
                } else {
                    Ok(None)
                }
            })
        }
        fn post_remote_answers<'a>(
            &'a self,
            url: &'a str,
            _responses: Vec<InputResponse>,
        ) -> BoxFuture<'a, SessionResult<Option<adam_protocol::AcceptedDeliveryReceipt>>> {
            self.calls
                .lock()
                .unwrap()
                .push(Call::Remote { url: url.into() });
            Box::pin(async { Ok(None) })
        }
    }

    // These transport-only fixtures do not install authored hooks. The native runtime must
    // instead supply the Session-owned, step-bound publisher.
    fn ineligible_fixture_publication() -> ConsumedDeliveryPublisher {
        Arc::new(|_input| {
            Box::pin(async {
                Ok(SessionEventPublicationResult {
                    transition: SessionStateTransition::default(),
                    cancelled: false,
                })
            })
        })
    }

    fn route(value: JsonValue) -> ProxyInputRequest {
        serde_json::from_value(value).expect("route")
    }

    #[tokio::test]
    async fn remote_answer_target_requires_retained_owner_and_exact_destination() {
        use adam_harness::handles::store::{
            AgentAddress, AgentHandle, AgentIdentity, CredentialResolverRef, write_handles,
        };
        let token = "eve:eve:op:0123456789abcdef0123456789abcdef";
        let capability =
            adam_session::task_input_capability::create_task_input_capability_token(token).unwrap();
        let url = crate::remote_route_url::create_remote_agent_route_url(
            "https://remote.test",
            &adam_protocol::routes::create_eve_task_input_route_path(&capability),
        )
        .unwrap();
        let handle = AgentHandle::Claimed {
            identity: AgentIdentity {
                id: "ag_child:1".into(),
                name: "child".into(),
                node_id: "child".into(),
            },
            operation_id: "operation-1".into(),
            call_id: Some("call-1".into()),
            owner_id: "task-1".into(),
            address: AgentAddress::Remote {
                session_id: "child-session".into(),
                url: "https://remote.test".into(),
                callback_base_url: "https://parent.test".into(),
                credential_resolver: Some(CredentialResolverRef {
                    resolver_id: Some("child".into()),
                }),
            },
        };
        let session = write_handles(
            &HarnessSession {
                session_id: "parent-session".into(),
                ..Default::default()
            },
            vec![handle],
        )
        .unwrap();
        let mut child = ChildBucket {
            source_response_indices: Vec::new(),
            answer_hook: None,
            child_continuation_token: token.into(),
            child_session_inbox: None,
            child_response_url: Some(url),
            metadata: Vec::new(),
            payloads: Vec::new(),
            retire_request_ids: Vec::new(),
            source_payload_indexes: Vec::new(),
            task_id: None,
        };
        assert!(
            remote_answer_target(&JsonObject::new(), &session, &child)
                .await
                .unwrap()
                .is_none(),
            "URL alone grants no parent-owned binding"
        );
        child.task_id = Some("other-task".into());
        assert!(
            remote_answer_target(&JsonObject::new(), &session, &child)
                .await
                .unwrap()
                .is_none()
        );
        child.task_id = Some("task-1".into());
        let target = remote_answer_target(&JsonObject::new(), &session, &child)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            target,
            adam_protocol::RemoteWorkflowAnswerTarget {
                parent_session_id: Some("parent-session".into()),
                child_session_id: Some("child-session".into()),
                call_id: Some("call-1".into()),
                owner_node_id: None,
                name: "child".into(),
                url: "https://remote.test".into(),
                resolver_id: "child".into()
            }
        );
        assert!(
            !serde_json::to_string(&target)
                .unwrap()
                .contains("authorization")
        );
        child.child_response_url = Some("https://foreign.test/eve/v1/task-input/x".into());
        assert!(
            remote_answer_target(&JsonObject::new(), &session, &child)
                .await
                .unwrap()
                .is_none()
        );
    }

    fn session(state: Option<JsonValue>) -> HarnessSession {
        HarnessSession {
            continuation_token: "parent-token".into(),
            session_id: "parent-session".into(),
            state: state.map(|state| state.as_object().cloned().unwrap()),
            ..Default::default()
        }
    }

    fn with_routes(
        session: HarnessSession,
        token: &str,
        entries: Vec<(&str, JsonValue)>,
    ) -> HarnessSession {
        let entries: Vec<(String, ProxyInputRequest)> = entries
            .into_iter()
            .map(|(id, value)| (id.to_string(), route(value)))
            .collect();
        upsert_proxy_input_requests(&session, &entries, token)
    }

    fn publish_question(mut session: HarnessSession, id: &str) -> HarnessSession {
        let mut route = get_proxy_input_requests(session.state.as_ref())
            .get(id)
            .expect("native route")
            .clone();
        route.request_owner = Some(adam_protocol::SubagentInputRequestOwner {
            call_id: format!("call-{id}"),
            child_session_id: format!("session-{id}"),
            turn_id: "child-turn".into(),
        });
        let token = route.child_continuation_token.clone();
        session = upsert_proxy_input_requests(&session, &[(id.into(), route.clone())], &token);
        let question = route
            .answer_hook
            .as_ref()
            .and_then(|hook| hook.question.as_ref())
            .or(route.question.as_ref())
            .expect("question metadata");
        let request = serde_json::from_value(json!({
            "requestId":id, "kind":route.kind, "prompt":"Question", "allowFreeform":question.allow_freeform,
            "options":question.options,
            "action":{"kind":"tool-call", "callId":format!("call-{id}"), "toolName":"ask", "input":{}}
        })).unwrap();
        let event = adam_harness::pending_input_batches::PendingInputBatchEvent {
            sequence: 1,
            step_index: 0,
            turn_id: "child-turn".into(),
        };
        session.state = adam_harness::clear_context::remember_proxy_coordinates(
            session.state.as_ref(),
            &[id.into()],
            event.clone(),
        )
        .unwrap();
        adam_harness::prompt_selection::record_proxy_requests(&session, &[request], event).unwrap()
    }

    fn cancellable_question_state() -> DurableSessionState {
        let session = publish_question(
            with_routes(
                session(None),
                "answer-token",
                vec![(
                    "ask-1",
                    json!({
                        "answerHook": {
                            "question": { "allowFreeform": true, "dismissible": true },
                            "runId": "run-1"
                        },
                        "childContinuationToken": "answer-token", "kind": "question"
                    }),
                )],
            ),
            "ask-1",
        );
        let session = adam_harness::emission_state::set_harness_emission_state(
            &session,
            &adam_context::emission_state::HarnessEmissionState {
                sequence: 7,
                turn_id: "parent-turn".into(),
                ..Default::default()
            },
        );
        create_durable_session_state(&session)
    }

    fn service_answer() -> DeliverHookPayload {
        deliver(json!({
            "auth": { "authenticator":"test-service", "principalId":"service", "principalType":"service",
                "attributes": { "test_actor_id":"verified-human" } },
            "deliveryMetadata": [source_metadata(0, "accepted-answer")],
            "payloads": [{ "message":"Use the canary pool." }]
        }))
    }

    // Transport boundary proof; the actual authored-hook/SQLite producer journey belongs to
    // the integration fixture. This callback observes routing's real consumed message.
    #[tokio::test]
    async fn consumed_message_publication_precedes_answer_and_preserves_original_identity() {
        for cancelled in [true, false] {
            let state = cancellable_question_state();
            let recorder = Arc::new(Recorder::default());
            let observed = Arc::new(Mutex::new(Vec::new()));
            let publication: ConsumedDeliveryPublisher = Arc::new({
                let recorder = recorder.clone();
                let observed = observed.clone();
                move |input| {
                    assert!(
                        recorder.calls.lock().unwrap().is_empty(),
                        "publication precedes every transport"
                    );
                    observed.lock().unwrap().push(input.clone());
                    Box::pin(async move {
                        let mut context = input.serialized_context;
                        context.insert("hook-adopted".into(), json!(true));
                        Ok(SessionEventPublicationResult {
                            transition: SessionStateTransition {
                                serialized_context: Some(context),
                                session_state: Some(input.session_state),
                            },
                            cancelled,
                        })
                    })
                }
            });
            let context = json!({
                "eve.turnDeliveryIds":["prior"],
                "eve.auth": service_answer().auth.flatten(),
            })
            .as_object()
            .unwrap()
            .clone();
            let mut answer = service_answer();
            if !cancelled {
                answer.auth = None; // An omitted auth retains the verified owning service actor.
            }
            let routed = route_proxied_deliver(
                recorder.as_ref(),
                &context,
                &state,
                answer,
                &[],
                publication,
            )
            .await
            .unwrap();
            let observed = observed.lock().unwrap();
            assert_eq!(observed.len(), 1);
            let input = &observed[0];
            assert_eq!(input.turn_id, "parent-turn");
            assert_eq!(
                input.serialized_context["eve.turnDeliveryIds"],
                json!(["prior", "accepted-answer"])
            );
            assert_eq!(
                input.serialized_context["eve.auth"]["principalId"],
                "service"
            );
            let [adam_protocol::StreamEventBody::MessageReceived(message)] =
                input.events.as_slice()
            else {
                panic!("real consumed input message")
            };
            assert_eq!(message.message, "Use the canary pool.");
            assert_eq!(message.author_id.as_deref(), Some("verified-human"));
            assert_eq!(message.sequence, 7);
            assert_eq!(message.turn_id, "parent-turn");
            assert!(
                message
                    .parts
                    .as_ref()
                    .is_some_and(|parts| !parts.is_empty())
            );
            let adopted = routed.transition().serialized_context.as_ref().unwrap();
            assert_eq!(adopted["hook-adopted"], true);
            assert_eq!(
                adopted["eve.turnDeliveryIds"],
                json!(["prior", "accepted-answer"])
            );
            if cancelled {
                assert!(matches!(routed, RoutedDelivery::CancelTurn { .. }));
                assert!(recorder.calls().is_empty());
                assert_eq!(
                    routed_state(&routed, &state),
                    state,
                    "no answer receipt or route retirement"
                );
            } else {
                assert!(matches!(
                    routed,
                    RoutedDelivery::Remainder {
                        remainder: None,
                        ..
                    }
                ));
                assert_eq!(
                    recorder.calls().len(),
                    1,
                    "uncancelled answer forwards once"
                );
            }
        }
    }

    #[tokio::test]
    async fn failed_consumed_message_publication_cannot_forward_or_retire_a_question() {
        let state = cancellable_question_state();
        let original = state.clone();
        let recorder = Recorder::default();
        let publication: ConsumedDeliveryPublisher = Arc::new(|_input| {
            Box::pin(async { Err(SessionError::message("authored publication failed")) })
        });
        let context = json!({"eve.auth": service_answer().auth.flatten()})
            .as_object()
            .unwrap()
            .clone();
        let error = route_proxied_deliver(
            &recorder,
            &context,
            &state,
            service_answer(),
            &[],
            publication,
        )
        .await
        .expect_err("publication must settle before transport");
        assert!(error.to_string().contains("authored publication failed"));
        assert!(recorder.calls().is_empty());
        assert_eq!(state, original);
        assert!(get_proxy_input_requests(state.session_state()).contains_key("ask-1"));
    }

    #[tokio::test]
    async fn foreign_or_delegated_text_cannot_enter_cancellable_consumed_publication() {
        for context in [
            json!({"eve.channel":{"kind":"subagent"}}),
            json!({"eve.auth":{"authenticator":"test", "principalId":"different", "principalType":"user", "attributes":{}}}),
        ] {
            let state = cancellable_question_state();
            let recorder = Recorder::default();
            let publication: ConsumedDeliveryPublisher =
                Arc::new(|_input| panic!("ineligible text must not acquire owning-hook admission"));
            let routed = route_proxied_deliver(
                &recorder,
                context.as_object().unwrap(),
                &state,
                service_answer(),
                &[],
                publication,
            )
            .await
            .unwrap();
            assert!(matches!(
                routed,
                RoutedDelivery::Remainder {
                    remainder: Some(_),
                    ..
                }
            ));
            assert!(recorder.calls().is_empty());
        }
    }

    #[test]
    fn consumed_service_author_rejects_ambiguous_actor_attribution() {
        let mut auth = service_answer().auth.flatten().unwrap();
        assert_eq!(
            service_message_author(&auth).as_deref(),
            Some("verified-human")
        );
        auth.attributes.insert(
            "other_actor_id".into(),
            adam_protocol::AuthAttributeValue::One("other".into()),
        );
        assert_eq!(service_message_author(&auth), None);
    }

    fn deliver(value: JsonValue) -> DeliverHookPayload {
        let mut value = value;
        value["kind"] = json!("deliver");
        serde_json::from_value(value).expect("delivery")
    }

    fn remainder(routed: &RoutedDelivery) -> Option<JsonValue> {
        match routed {
            RoutedDelivery::Remainder { remainder, .. } => {
                remainder.as_ref().map(|r| serde_json::to_value(r).unwrap())
            }
            RoutedDelivery::CancelTurn { .. } => panic!("unexpected cancel"),
        }
    }

    fn routed_state(routed: &RoutedDelivery, before: &DurableSessionState) -> DurableSessionState {
        let transition = match routed {
            RoutedDelivery::Remainder { transition, .. }
            | RoutedDelivery::CancelTurn { transition } => transition,
        };
        transition
            .session_state
            .clone()
            .unwrap_or_else(|| before.clone())
    }

    /// eve: "replies to the saved child inbox after its continuation alias changes".
    #[tokio::test]
    async fn replies_to_the_saved_child_inbox_after_its_continuation_alias_changes() {
        let state = create_durable_session_state(&with_routes(
            session(None),
            "stale-alias",
            vec![(
                "request-1",
                json!({
                    "childContinuationToken": "stale-alias",
                    "childSessionInbox": { "sessionId": "original-child" },
                    "kind": "question",
                }),
            )],
        ));
        let recorder = Recorder::default();
        route_proxied_deliver(
            &recorder,
            &JsonObject::new(),
            &state,
            deliver(json!({ "payloads": [{ "inputResponses": [{ "requestId": "request-1", "text": "yes" }] }] })),
         &[], ineligible_fixture_publication())
        .await
        .expect("routed");
        assert_eq!(
            recorder.calls(),
            vec![Call::ChildInbox {
                address: "session:original-child".into(),
                delivery: json!({
                    "kind": "deliver",
                    "payloads": [{ "inputResponses": [{ "requestId": "request-1", "text": "yes" }] }],
                }),
            }]
        );
    }

    /// A child whose inbox is gone neither fails the parent nor loses the answer: only its
    /// forwarded question is withdrawn and the answer stays in the parent's remainder.
    #[tokio::test]
    async fn a_missing_child_inbox_withdraws_only_that_childs_question() {
        let state = create_durable_session_state(&with_routes(
            session(None),
            "gone-child",
            vec![(
                "request-1",
                json!({ "childContinuationToken": "gone-child", "kind": "question" }),
            )],
        ));
        let recorder = Recorder {
            child_inbox_missing: true,
            ..Default::default()
        };
        let routed = route_proxied_deliver(
            &recorder,
            &JsonObject::new(),
            &state,
            deliver(json!({ "payloads": [{ "inputResponses": [{ "requestId": "request-1", "text": "yes" }] }] })),
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect("a missing child inbox does not fail the parent");
        assert_eq!(recorder.calls().len(), 1, "the child was tried once");
        assert_eq!(
            remainder(&routed).expect("the answer stays with the parent")["payloads"][0]["inputResponses"],
            json!([{ "requestId": "request-1", "text": "yes" }])
        );
        assert!(
            !get_proxy_input_requests(routed_state(&routed, &state).session_state())
                .contains_key("request-1"),
            "the gone child's question is withdrawn"
        );
    }

    /// eve: "forwards descendant input responses as session send commands".
    #[tokio::test]
    async fn forwards_descendant_input_responses_as_session_send_commands() {
        let auth = json!({
            "attributes": {},
            "authenticator": "test",
            "principalId": "user-1",
            "principalType": "user",
        });
        let state = create_durable_session_state(&with_routes(
            session(None),
            "child-token",
            vec![
                (
                    "request-1",
                    json!({ "childContinuationToken": "child-token", "kind": "tool-approval" }),
                ),
                (
                    "request-2",
                    json!({ "childContinuationToken": "child-token", "kind": "tool-approval" }),
                ),
            ],
        ));
        let recorder = Recorder::default();
        let routed = route_proxied_deliver(
            &recorder,
            &JsonObject::new(),
            &state,
            deliver(json!({
                "auth": auth,
                "payloads": [{ "inputResponses": [{ "optionId": "approve", "requestId": "request-1" }] }],
            })),
         &[], ineligible_fixture_publication())
        .await
        .expect("routed");
        assert_eq!(remainder(&routed), None);
        assert_eq!(
            recorder.calls(),
            vec![Call::ChildInbox {
                address: "child-token".into(),
                delivery: json!({
                    "auth": auth,
                    "kind": "deliver",
                    "payloads": [{ "inputResponses": [{ "optionId": "approve", "requestId": "request-1" }] }],
                }),
            }]
        );
    }

    /// eve: "preserves envelope fields and reindexes metadata across routed payloads".
    #[tokio::test]
    async fn preserves_envelope_fields_and_reindexes_metadata_across_routed_payloads() {
        let auth = json!({
            "attributes": {},
            "authenticator": "test",
            "principalId": "user-1",
            "principalType": "user",
        });
        let caller = json!({
            "callId": "call-parent",
            "replyTo": { "kind": "hook", "token": "parent-turn" },
            "subagentName": "research",
        });
        let routes = with_routes(
            with_routes(
                session(None),
                "child-token-b",
                vec![(
                    "child-b",
                    json!({ "childContinuationToken": "child-token-b", "kind": "question" }),
                )],
            ),
            "child-token-a",
            vec![
                (
                    "child-a",
                    json!({ "childContinuationToken": "child-token-a", "kind": "question" }),
                ),
                (
                    "child-b",
                    json!({ "childContinuationToken": "child-token-b", "kind": "question" }),
                ),
            ],
        );
        let state = create_durable_session_state(&routes);
        let metadata = |index: u64| {
            json!({
                "channelKind": "test",
                "channelName": "main",
                "deliveryId": format!("delivery-{index}"),
                "payloadIndex": index,
            })
        };
        let recorder = Recorder::default();
        let owner_context = JsonObject::from_iter([("eve.auth".into(), auth.clone())]);
        let routed = route_proxied_deliver(
            &recorder,
            &owner_context,
            &state,
            deliver(json!({
                "auth": auth,
                "caller": caller,
                "deliveryMetadata": [metadata(0), metadata(1), metadata(2)],
                "payloads": [
                    { "inputResponses": [{ "text": "a", "requestId": "child-a" }] },
                    { "inputResponses": [
                        { "text": "b", "requestId": "child-b" },
                        { "text": "parent", "requestId": "parent-response" },
                    ] },
                    { "message": "parent message" },
                ],
                "requestId": "request-1",
                "taskDeliveryId": "task-delivery-1",
                "turnPolicy": "queue",
            })),
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect("routed");
        let calls = recorder.calls();
        let inbox = |address: &str| {
            calls
                .iter()
                .find_map(|call| match call {
                    Call::ChildInbox {
                        address: a,
                        delivery,
                    } if a == address => Some(delivery.clone()),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("no delivery to {address}: {calls:?}"))
        };
        let to_a = inbox("child-token-a");
        assert_eq!(to_a["auth"], auth);
        assert_eq!(to_a["caller"], caller);
        assert_eq!(to_a["requestId"], "request-1");
        assert_eq!(to_a["taskDeliveryId"], "task-delivery-1");
        assert_eq!(to_a["turnPolicy"], "queue");
        let mut a_metadata = metadata(0);
        a_metadata["deliveryId"] = json!(forwarded_delivery_id(
            "parent-session",
            "delivery-0",
            "token:child-token-a"
        ));
        assert_eq!(to_a["deliveryMetadata"], json!([a_metadata]));
        assert_eq!(
            to_a["payloads"],
            json!([{ "inputResponses": [{ "requestId": "child-a", "text": "a" }] }])
        );
        let to_b = inbox("child-token-b");
        assert_eq!(to_b["auth"], auth);
        assert_eq!(to_b["caller"], caller);
        let mut b_metadata = metadata(1);
        b_metadata["payloadIndex"] = json!(0);
        b_metadata["deliveryId"] = json!(forwarded_delivery_id(
            "parent-session",
            "delivery-1",
            "token:child-token-b"
        ));
        assert_eq!(to_b["deliveryMetadata"], json!([b_metadata]));
        assert_eq!(to_b["requestId"], "request-1");
        assert_eq!(to_b["taskDeliveryId"], "task-delivery-1");
        assert_eq!(to_b["turnPolicy"], "queue");

        let remainder = remainder(&routed).expect("a parent remainder");
        assert_eq!(remainder["auth"], auth);
        assert_eq!(remainder["caller"], caller);
        let mut first = metadata(1);
        first["payloadIndex"] = json!(0);
        let mut second = metadata(2);
        second["payloadIndex"] = json!(1);
        assert_eq!(remainder["deliveryMetadata"], json!([first, second]));
        assert_eq!(
            remainder["payloads"],
            json!([
                { "inputResponses": [{ "requestId": "parent-response", "text": "parent" }] },
                { "message": "parent message" },
            ])
        );
        assert_eq!(remainder["requestId"], "request-1");
        assert_eq!(remainder["taskDeliveryId"], "task-delivery-1");
        assert_eq!(remainder["turnPolicy"], "queue");
    }

    /// eve's `createTaskRouteSession`.
    fn task_route_state(
        child_continuation_token: &str,
        child_response_url: Option<&str>,
        owned: bool,
    ) -> DurableSessionState {
        let mut entry = json!({
            "childContinuationToken": child_continuation_token,
            "childRequestId": "request-1",
            "kind": "tool-approval",
            "taskId": "task-1",
        });
        if let Some(url) = child_response_url {
            entry["childResponseUrl"] = json!(url);
        }
        let state = owned.then(|| {
            json!({
                "eve.workflowTool": {
                    "version": 3,
                    "runs": [{
                        "callId": "task-1",
                        "toolName": "research",
                        "lifetime": "session",
                        "origin": { "turnId": "turn-parent", "stepIndex": 0 },
                        "address": { "runId": "run-1", "hookToken": "task-token" },
                        "task": {
                            "dispatchContext": { "auth": { "current": null, "initiator": null } },
                            "metadata": { "kind": "tool", "name": "research" },
                            "taskId": "task-1",
                        },
                    }],
                },
            })
        });
        create_durable_session_state(&with_routes(
            session(state),
            child_continuation_token,
            vec![("task-1:request-1", entry)],
        ))
    }

    fn task_delivery() -> DeliverHookPayload {
        deliver(json!({
            "payloads": [{ "inputResponses": [{ "optionId": "approve", "requestId": "task-1:request-1" }] }],
        }))
    }

    fn unanswered_remainder() -> JsonValue {
        json!({
            "kind": "deliver",
            "payloads": [{ "inputResponses": [{ "optionId": "approve", "requestId": "task-1:request-1" }] }],
        })
    }

    /// eve: "hands a task-owned answer to its task controller".
    #[tokio::test]
    async fn hands_a_task_owned_answer_to_its_task_controller() {
        let state = task_route_state("child-token", None, true);
        let recorder = Recorder::default();
        let routed = route_proxied_deliver(
            &recorder,
            &JsonObject::new(),
            &state,
            task_delivery(),
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect("routed");
        assert_eq!(remainder(&routed), None);
        let mut calls = recorder.calls();
        let Call::TaskAnswer { answer, .. } = &mut calls[0] else {
            panic!("task answer")
        };
        let forwarding = answer
            .as_object_mut()
            .unwrap()
            .remove("forwardingId")
            .unwrap();
        assert!(forwarding.as_str().is_some_and(
            |id| id.starts_with("answer:") && adam_protocol::is_receipt_identifier(id)
        ));
        route_proxied_deliver(
            &recorder,
            &JsonObject::new(),
            &state,
            task_delivery(),
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect("same native forwarding identity");
        let Call::TaskAnswer {
            answer: repeated, ..
        } = &recorder.calls()[0]
        else {
            panic!("repeated task answer")
        };
        assert_eq!(repeated["forwardingId"], forwarding);
        assert_eq!(
            calls,
            vec![Call::TaskAnswer {
                token: "task-token".into(),
                answer: json!({
                    "childContinuationToken": "child-token",
                    "inputResponses": [{ "optionId": "approve", "requestId": "request-1" }],
                    "kind": "input-response",
                    "taskId": "task-1",
                }),
            }]
        );
        let next = routed_state(&routed, &state);
        assert!(get_proxy_input_requests(next.session_state()).contains_key("task-1:request-1"));
    }

    #[tokio::test]
    async fn keeps_approval_answerable_by_a_second_person_until_child_settlement() {
        for task_owned in [false, true] {
            let mut state = if task_owned {
                task_route_state("child-token", None, true)
            } else {
                create_durable_session_state(&with_routes(
                    session(None),
                    "child-token",
                    vec![(
                        "request-1",
                        json!({
                            "childContinuationToken": "child-token", "kind": "tool-approval"
                        }),
                    )],
                ))
            };
            let request_id = if task_owned {
                "task-1:request-1"
            } else {
                "request-1"
            };
            let recorder = Recorder::default();
            // The first forwarded answer may be refused by child authorization. Transport
            // success alone must leave the route available to the next authenticated person.
            for person in ["refused-user", "permitted-user"] {
                let routed = route_proxied_deliver(
                    &recorder,
                    &JsonObject::new(),
                    &state,
                    deliver(json!({
                        "auth": { "attributes": {}, "authenticator": "test",
                            "principalId": person, "principalType": "user" },
                        "payloads": [{ "inputResponses": [{
                            "requestId": request_id, "optionId": "approve"
                        }] }],
                    })),
                    &[],
                    ineligible_fixture_publication(),
                )
                .await
                .expect("answer forwarded");
                assert_eq!(remainder(&routed), None);
                state = routed_state(&routed, &state);
                assert!(get_proxy_input_requests(state.session_state()).contains_key(request_id));
                let calls = recorder.calls();
                assert_eq!(calls.len(), 1);
                let forwarded_auth = match &calls[0] {
                    Call::TaskAnswer { answer, .. } => &answer["auth"],
                    Call::ChildInbox { delivery, .. } => &delivery["auth"],
                    other => panic!("unexpected forwarding: {other:?}"),
                };
                assert_eq!(forwarded_auth["principalId"], person);
            }
        }
    }

    /// eve: "preserves the task-owned workflow-tool answer route for its controller".
    #[tokio::test]
    async fn preserves_the_task_owned_workflow_tool_answer_route_for_its_controller() {
        let state = task_route_state("eve:workflow-tool-run-answer:run-1:0", None, true);
        let recorder = Recorder::default();
        route_proxied_deliver(
            &recorder,
            &JsonObject::new(),
            &state,
            task_delivery(),
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect("routed");
        let calls = recorder.calls();
        assert_eq!(calls.len(), 1, "{calls:?}");
        let Call::TaskAnswer { token, answer } = &calls[0] else {
            panic!("expected a task answer: {calls:?}");
        };
        assert_eq!(token, "task-token");
        assert_eq!(
            answer["childContinuationToken"],
            "eve:workflow-tool-run-answer:run-1:0"
        );
        assert_eq!(answer["kind"], "input-response");
    }

    /// eve: "preserves a task-owned remote answer route for its controller".
    #[tokio::test]
    async fn preserves_a_task_owned_remote_answer_route_for_its_controller() {
        let child_token = "eve:eve:op:0123456789abcdef0123456789abcdef";
        let capability =
            adam_session::task_input_capability::create_task_input_capability_token(child_token)
                .unwrap();
        let url = format!("https://child.example/eve/v1/task-input/{capability}");
        let state = task_route_state(child_token, Some(&url), true);
        let recorder = Recorder::default();
        route_proxied_deliver(
            &recorder,
            &JsonObject::new(),
            &state,
            task_delivery(),
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect("routed");
        let calls = recorder.calls();
        let Call::TaskAnswer { token, answer } = &calls[0] else {
            panic!("expected a task answer: {calls:?}");
        };
        assert_eq!(token, "task-token");
        assert_eq!(answer["childResponseUrl"], url);
        assert_eq!(answer["childContinuationToken"], child_token);
        assert_eq!(answer["kind"], "input-response");
    }

    /// eve: "keeps a response for a task this session does not own on the parent".
    #[tokio::test]
    async fn keeps_a_response_for_a_task_this_session_does_not_own_on_the_parent() {
        let state = task_route_state("child-token", None, false);
        let recorder = Recorder::default();
        let routed = route_proxied_deliver(
            &recorder,
            &JsonObject::new(),
            &state,
            task_delivery(),
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect("routed");
        assert_eq!(remainder(&routed), Some(unanswered_remainder()));
        assert_eq!(recorder.calls(), Vec::new());
    }

    /// eve: "returns answers to the parent when the task run already finished".
    #[tokio::test]
    async fn returns_answers_to_the_parent_when_the_task_run_already_finished() {
        let state = task_route_state("child-token", None, true);
        let recorder = Recorder::default();
        recorder
            .task_results
            .lock()
            .unwrap()
            .push_back(Ok(TaskAnswerDelivery::Unreachable));
        let routed = route_proxied_deliver(
            &recorder,
            &JsonObject::new(),
            &state,
            task_delivery(),
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect("routed");
        assert_eq!(remainder(&routed), Some(unanswered_remainder()));
    }

    /// eve: "keeps a task answer retryable after delivery fails".
    #[tokio::test]
    async fn keeps_a_task_answer_retryable_after_delivery_fails() {
        let state = task_route_state("child-token", None, true);
        let recorder = Recorder::default();
        recorder.task_results.lock().unwrap().extend([
            Err(SessionError::message("transient")),
            Ok(TaskAnswerDelivery::Delivered),
        ]);
        let error = route_proxied_deliver(
            &recorder,
            &JsonObject::new(),
            &state,
            task_delivery(),
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect_err("the first delivery fails");
        assert!(error.to_string().contains("transient"), "{error}");
        let routed = route_proxied_deliver(
            &recorder,
            &JsonObject::new(),
            &state,
            task_delivery(),
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect("the retry delivers");
        assert_eq!(remainder(&routed), None);
        assert_eq!(recorder.calls().len(), 2);
    }

    /// eve: "answers a root question once when one delivery carries several messages".
    #[tokio::test]
    async fn answers_a_root_question_once_when_one_delivery_carries_several_messages() {
        let state = create_durable_session_state(&publish_question(
            with_routes(
                session(None),
                "answer-token",
                vec![(
                    "ask-1",
                    json!({
                        "answerHook": {
                            "question": { "allowFreeform": true, "dismissible": true },
                            "runId": "run-1",
                        },
                        "childContinuationToken": "answer-token",
                        "kind": "question",
                    }),
                )],
            ),
            "ask-1",
        ));
        let recorder = Recorder::default();
        let routed = route_proxied_deliver(
            &recorder,
            &JsonObject::new(),
            &state,
            deliver(json!({
                "payloads": [
                    { "message": "Use the canary pool." },
                    { "message": "Also check the logs." },
                ],
            })),
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect("routed");

        assert_eq!(
            recorder.calls(),
            vec![Call::AnswerHook {
                token: "answer-token".into(),
                responses: vec![InputResponse {
                    request_id: "ask-1".into(),
                    option_id: None,
                    text: Some("Use the canary pool.".into()),
                }],
            }]
        );
        assert_eq!(
            remainder(&routed),
            Some(json!({
                "kind": "deliver",
                "payloads": [{ "message": "Also check the logs." }],
            }))
        );
    }

    /// eve: "does not answer a delegated %s question from steering text" (local/remote).
    #[tokio::test]
    async fn does_not_answer_a_delegated_question_from_steering_text() {
        for (label, serialized_context) in [
            ("local", json!({ "eve.channel": { "kind": "subagent" } })),
            (
                "parent-owned",
                json!({"eve.parentSession":{"sessionId":"parent"}}),
            ),
            (
                "remote",
                json!({
                    "eve.sessionCallback": {
                        "callId": "parent-call",
                        "subagentName": "research",
                        "token": "parent-token",
                        "url": "https://parent.example/eve/v1/callback/parent-token",
                    },
                }),
            ),
        ] {
            let state = create_durable_session_state(&with_routes(
                session(None),
                "answer-token",
                vec![(
                    "ask-1",
                    json!({
                        "answerHook": {
                            "question": {
                                "allowFreeform": false,
                                "dismissible": false,
                                "options": [{ "id": "approve", "label": "Approve" }],
                            },
                            "runId": "run-1",
                        },
                        "childContinuationToken": "answer-token",
                        "kind": "question",
                    }),
                )],
            ));
            let recorder = Recorder::default();
            let routed = route_proxied_deliver(
                &recorder,
                serialized_context.as_object().expect("object"),
                &state,
                deliver(json!({ "payloads": [{ "message": "Approve" }] })),
                &[],
                ineligible_fixture_publication(),
            )
            .await
            .expect("routed");

            assert_eq!(recorder.calls(), Vec::new(), "{label}");
            assert_eq!(
                remainder(&routed),
                Some(json!({ "kind": "deliver", "payloads": [{ "message": "Approve" }] })),
                "{label}"
            );
        }
    }

    fn source_metadata(index: u64, delivery_id: &str) -> JsonValue {
        json!({
            "channelKind": "test", "channelName": "main",
            "deliveryId": delivery_id, "payloadIndex": index,
        })
    }

    #[tokio::test]
    async fn successful_proxy_answers_join_parent_delivery_ids_stably_once() {
        let state = task_route_state("child-token", None, true);
        let context = json!({
            "eve.turnDeliveryIds": ["prior", "shared"],
            "eve.auth": { "current": "unchanged" }, "unrelated": { "keep": true },
        })
        .as_object()
        .unwrap()
        .clone();
        let before = context.clone();
        let mut delivery = task_delivery();
        delivery.delivery_metadata = Some(
            serde_json::from_value(json!([
                source_metadata(0, "shared"),
                source_metadata(0, "accepted-answer"),
                source_metadata(0, "accepted-answer"),
            ]))
            .unwrap(),
        );
        let recorder = Recorder::default();
        let routed = route_proxied_deliver(
            &recorder,
            &context,
            &state,
            delivery,
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect("forwarded");
        let mut expected = before.clone();
        expected.insert(
            "eve.turnDeliveryIds".into(),
            json!(["prior", "shared", "accepted-answer"]),
        );
        assert_eq!(routed.transition().serialized_context, Some(expected));
        assert_eq!(context, before);
        assert_eq!(remainder(&routed), None);
        assert_eq!(
            get_proxy_input_requests(routed_state(&routed, &state).session_state()).len(),
            1,
            "forwarding an approval answer does not settle its request"
        );
        assert_eq!(recorder.calls().len(), 1);
    }

    #[tokio::test]
    async fn successful_proxy_answers_without_new_ownership_leave_context_unchanged() {
        for metadata in [None, Some(json!([source_metadata(0, "owned")]))] {
            let state = task_route_state("child-token", None, true);
            let context = json!({ "eve.turnDeliveryIds": ["owned"], "unrelated": 7 })
                .as_object()
                .unwrap()
                .clone();
            let mut delivery = task_delivery();
            delivery.delivery_metadata =
                metadata.map(|value| serde_json::from_value(value).unwrap());
            let recorder = Recorder::default();
            let routed = route_proxied_deliver(
                &recorder,
                &context,
                &state,
                delivery,
                &[],
                ineligible_fixture_publication(),
            )
            .await
            .expect("forwarded");
            assert_eq!(routed.transition().serialized_context, None);
            assert_eq!(context["eve.turnDeliveryIds"], json!(["owned"]));
            assert_eq!(context["unrelated"], 7);
            assert_eq!(remainder(&routed), None);
            assert_eq!(recorder.calls().len(), 1);
        }
    }

    #[tokio::test]
    async fn unreachable_or_unowned_task_answers_do_not_credit_parent_delivery_ids() {
        for owned in [true, false] {
            let state = task_route_state("child-token", None, owned);
            let context = json!({ "eve.turnDeliveryIds": ["prior"] })
                .as_object()
                .unwrap()
                .clone();
            let recorder = Recorder::default();
            recorder
                .task_results
                .lock()
                .unwrap()
                .push_back(Ok(TaskAnswerDelivery::Unreachable));
            let mut delivery = task_delivery();
            delivery.delivery_metadata =
                Some(serde_json::from_value(json!([source_metadata(0, "unforwarded")])).unwrap());
            let expected = serde_json::to_value(&delivery).unwrap();
            let routed = route_proxied_deliver(
                &recorder,
                &context,
                &state,
                delivery,
                &[],
                ineligible_fixture_publication(),
            )
            .await
            .expect("unreachable remains retryable");
            assert_eq!(routed.transition().serialized_context, None);
            assert_eq!(remainder(&routed), Some(expected));
            assert_eq!(routed_state(&routed, &state), state);
            assert_eq!(recorder.calls().len(), usize::from(owned));
            assert_eq!(context["eve.turnDeliveryIds"], json!(["prior"]));
        }
    }

    #[tokio::test]
    async fn failed_task_forwarding_does_not_adopt_ownership_until_successful_retry() {
        let state = task_route_state("child-token", None, true);
        let context = json!({ "eve.turnDeliveryIds": ["prior"] })
            .as_object()
            .unwrap()
            .clone();
        let state_before = serde_json::to_value(&state).unwrap();
        let recorder = Recorder::default();
        recorder.task_results.lock().unwrap().extend([
            Err(SessionError::message("transient")),
            Ok(TaskAnswerDelivery::Delivered),
        ]);
        let mut delivery = task_delivery();
        delivery.delivery_metadata =
            Some(serde_json::from_value(json!([source_metadata(0, "retry-answer")])).unwrap());
        let error = route_proxied_deliver(
            &recorder,
            &context,
            &state,
            delivery.clone(),
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect_err("failed forwarding");
        assert!(error.to_string().contains("transient"));
        assert_eq!(context["eve.turnDeliveryIds"], json!(["prior"]));
        assert_eq!(serde_json::to_value(&state).unwrap(), state_before);
        let routed = route_proxied_deliver(
            &recorder,
            &context,
            &state,
            delivery,
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect("successful retry");
        assert_eq!(
            routed.transition().serialized_context.as_ref().unwrap()["eve.turnDeliveryIds"],
            json!(["prior", "retry-answer"])
        );
        assert_eq!(recorder.calls().len(), 2);
    }

    #[tokio::test]
    async fn partial_and_multiple_payload_answers_credit_only_forwarded_source_indexes() {
        let state = create_durable_session_state(&with_routes(
            session(None),
            "child-token",
            vec![
                (
                    "child-a",
                    json!({"childContinuationToken":"child-token", "kind":"tool-approval"}),
                ),
                (
                    "child-b",
                    json!({"childContinuationToken":"child-token", "kind":"tool-approval"}),
                ),
            ],
        ));
        let recorder = Recorder::default();
        let routed = route_proxied_deliver(&recorder, &JsonObject::new(), &state,
            deliver(json!({
                "deliveryMetadata": [source_metadata(0, "full"), source_metadata(1, "partial"), source_metadata(2, "parent-only")],
                "payloads": [
                    {"inputResponses":[{"requestId":"child-a", "optionId":"approve"}]},
                    {"inputResponses":[{"requestId":"child-b", "optionId":"approve"}, {"requestId":"local", "text":"keep"}]},
                    {"message":"parent-only message"},
                ],
            })),
         &[], ineligible_fixture_publication()).await.expect("both child shares forwarded");
        assert_eq!(
            routed.transition().serialized_context.as_ref().unwrap()["eve.turnDeliveryIds"],
            json!(["full", "partial"])
        );
        let calls = recorder.calls();
        assert_eq!(calls.len(), 1, "same child's source payloads are grouped");
        let Call::ChildInbox { delivery, .. } = &calls[0] else {
            panic!("expected child inbox")
        };
        let forwarded = |index, source| {
            source_metadata(
                index,
                &forwarded_delivery_id("parent-session", source, "token:child-token"),
            )
        };
        assert_eq!(
            delivery["deliveryMetadata"],
            json!([forwarded(0, "full"), forwarded(1, "partial")])
        );
        assert_eq!(delivery["payloads"].as_array().unwrap().len(), 2);
        let parent = remainder(&routed).unwrap();
        assert_eq!(
            parent["payloads"],
            json!([
                {"inputResponses":[{"requestId":"local", "text":"keep"}]},
                {"message":"parent-only message"},
            ])
        );
        assert_eq!(
            parent["deliveryMetadata"],
            json!([
                source_metadata(0, "partial"),
                source_metadata(1, "parent-only")
            ])
        );
        assert_eq!(
            get_proxy_input_requests(routed_state(&routed, &state).session_state()).len(),
            2,
            "both approval routes wait for child settlement"
        );
    }

    #[tokio::test]
    async fn invalid_parent_delivery_ids_fail_before_forwarding_effects() {
        let state = task_route_state("child-token", None, true);
        let context = json!({ "eve.turnDeliveryIds": "invalid" })
            .as_object()
            .unwrap()
            .clone();
        let recorder = Recorder::default();
        let mut delivery = task_delivery();
        delivery.delivery_metadata =
            Some(serde_json::from_value(json!([source_metadata(0, "answer")])).unwrap());
        let error = route_proxied_deliver(
            &recorder,
            &context,
            &state,
            delivery,
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .expect_err("typed context rejected before forwarding");
        assert!(error.to_string().contains("Invalid parent delivery IDs"));
        assert!(recorder.calls().is_empty());
        assert_eq!(context["eve.turnDeliveryIds"], "invalid");
    }

    #[tokio::test]
    async fn child_shares_are_stable_across_replay_sibling_order_and_token_rotation() {
        let make_state = |token_a: &str, token_b: &str| {
            let mut current = session(Some(json!({"parentState": "untouched"})));
            for (request_id, token, child_id) in
                [("a", token_a, "child-a"), ("b", token_b, "child-b")]
            {
                current = with_routes(
                    current,
                    token,
                    vec![(
                        request_id,
                        json!({
                            "childContinuationToken": token, "kind": "tool-approval",
                            "requestOwner": {"callId": request_id, "childSessionId": child_id, "turnId": "turn-1"}
                        }),
                    )],
                );
            }
            create_durable_session_state(&current)
        };
        let auth = json!({"attributes":{}, "authenticator":"test", "principalId":"responder", "principalType":"user"});
        let context = JsonObject::from_iter([("eve.auth".into(), auth.clone())]);
        let original =
            json!({"payloadIndex":0,"auth":auth,"sourceDeliveryId":"original-native-source"});
        let mut observed = None;
        for (token_a, token_b, ids) in [
            ("private-old-a", "private-old-b", ["a", "b"]),
            ("private-old-a", "private-old-b", ["a", "b"]),
            ("private-new-a", "private-new-b", ["b", "a"]),
        ] {
            let state = make_state(token_a, token_b);
            let before = serde_json::to_value(&state).unwrap();
            let recorder = Recorder::default();
            let routed = route_proxied_deliver(&recorder, &context, &state, deliver(json!({
                "auth": auth, "__eveOriginalDeliveryAuth": [original],
                "deliveryMetadata": [source_metadata(0, "native-original")],
                "payloads": [{"state":{"parentOnly":true}, "inputResponses": ids.map(|id| json!({"requestId":id,"optionId":"approve"}))}],
            })), &[], ineligible_fixture_publication()).await.unwrap();
            let mut shares = BTreeMap::new();
            for call in recorder.calls() {
                let Call::ChildInbox { delivery, .. } = call else {
                    panic!("child inbox")
                };
                assert_eq!(delivery["auth"], auth);
                assert_eq!(delivery["__eveOriginalDeliveryAuth"], json!([original]));
                assert!(delivery["payloads"][0].get("state").is_none());
                assert_eq!(delivery["deliveryMetadata"][0]["payloadIndex"], 0);
                let id = delivery["deliveryMetadata"][0]["deliveryId"]
                    .as_str()
                    .unwrap();
                assert_eq!(id.len(), 74);
                assert!(!id.contains("private-"));
                let request_id = delivery["payloads"][0]["inputResponses"][0]["requestId"]
                    .as_str()
                    .unwrap();
                shares.insert(request_id.to_string(), id.to_string());
            }
            assert_eq!(shares.len(), 2);
            assert_ne!(shares["a"], shares["b"]);
            if let Some(previous) = &observed {
                assert_eq!(&shares, previous);
            } else {
                observed = Some(shares);
            }
            let parent = remainder(&routed).unwrap();
            assert_eq!(parent["payloads"], json!([{"state":{"parentOnly":true}}]));
            assert_eq!(
                parent["deliveryMetadata"],
                json!([source_metadata(0, "native-original")])
            );
            assert_eq!(parent["__eveOriginalDeliveryAuth"], json!([original]));
            assert_eq!(serde_json::to_value(&state).unwrap(), before);
        }
    }
    fn auth(id: &str) -> JsonValue {
        json!({ "attributes": {}, "authenticator": "test", "principalId": id, "principalType": "user" })
    }

    #[tokio::test]
    async fn foreign_text_neither_answers_nor_dismisses_a_child_question() {
        let request = serde_json::from_value(json!({
            "childContinuationToken": "child", "kind": "question",
            "question": { "allowFreeform": true, "dismissible": true },
        }))
        .unwrap();
        let session = adam_harness::proxy_input_requests::upsert_proxy_input_requests(
            &HarnessSession::default(),
            &[("question".into(), request)],
            "child",
        );
        let state = adam_session::durable_session_store::create_durable_session_state(&session);
        let context = json!({ "eve.auth": auth("alice") })
            .as_object()
            .unwrap()
            .clone();
        let recorder = Recorder::default();
        let delivery: DeliverHookPayload = serde_json::from_value(json!({ "kind": "deliver", "auth": auth("bob"), "payloads": [{ "message": "Bob later" }, { "inputResponses": [{ "requestId": "stale", "text": "stale" }] }] })).unwrap();
        let result = route_proxied_deliver(
            &recorder,
            &context,
            &state,
            delivery,
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .unwrap();
        assert!(recorder.calls().is_empty());
        let RoutedDelivery::Remainder {
            remainder: Some(remainder),
            ..
        } = result
        else {
            panic!("foreign text retained")
        };
        assert_eq!(remainder.payloads.len(), 1);
        assert_eq!(
            remainder.payloads[0].message,
            Some(adam_protocol::UserContent::text("Bob later"))
        );
    }
    #[tokio::test]
    async fn a_consumed_same_owner_answer_refreshes_claims_without_changing_other_context() {
        let request = serde_json::from_value(json!({
            "childContinuationToken": "child", "kind": "question", "question": { "allowFreeform": true },
        })).unwrap();
        let session = adam_harness::proxy_input_requests::upsert_proxy_input_requests(
            &HarnessSession::default(),
            &[("question".into(), request)],
            "child",
        );
        let session = publish_question(session, "question");
        let state = adam_session::durable_session_store::create_durable_session_state(&session);
        let context = json!({ "eve.auth": auth("alice"), "reply": "alice-destination" })
            .as_object()
            .unwrap()
            .clone();
        let mut refreshed = auth("alice");
        refreshed["attributes"] = json!({ "scope": "new" });
        let recorder = Recorder::default();
        let delivery: DeliverHookPayload = serde_json::from_value(
            json!({ "kind": "deliver", "auth": refreshed, "payloads": [{ "message": "answer" }] }),
        )
        .unwrap();
        let result = route_proxied_deliver(
            &recorder,
            &context,
            &state,
            delivery,
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .unwrap();
        let next = result
            .transition()
            .serialized_context
            .as_ref()
            .expect("claims refreshed even after consumed answer");
        assert_eq!(next["eve.auth"], refreshed);
        assert_eq!(next["reply"], "alice-destination");
        assert_eq!(recorder.calls().len(), 1);
    }

    #[tokio::test]
    async fn raw_proxy_heads_advance_per_payload_without_losing_parent_auth_or_metadata() {
        let mut current = session(Some(json!({"parentState":"unchanged"})));
        for id in ["first", "second"] {
            current = with_routes(
                current,
                &format!("token-{id}"),
                vec![(
                    id,
                    json!({
                        "childContinuationToken":format!("token-{id}"), "kind":"question",
                        "question":{"allowFreeform":false, "options":[{"id":"yes", "label":"Yes"}]},
                    }),
                )],
            );
            current = publish_question(current, id);
        }
        let current: HarnessSession =
            serde_json::from_value(serde_json::to_value(current).unwrap()).unwrap();
        let state = create_durable_session_state(&current);
        let owner = auth("alice");
        let context = json!({"eve.auth":owner}).as_object().unwrap().clone();
        let delivery = deliver(json!({
            "auth":owner, "requestId":"original-envelope",
            "deliveryMetadata":[source_metadata(0,"typed-first"),source_metadata(1,"typed-second"),source_metadata(2,"parent-state")],
            "payloads":[
                {"message":"speaker: decorated first", "__eveInputText":"Yes"},
                {"message":"speaker: decorated second", "__eveInputText":"yes"},
                {"state":{"parentOnly":true}},
            ],
        }));
        let recorder = Recorder::default();
        let routed = route_proxied_deliver(
            &recorder,
            &context,
            &state,
            delivery,
            &[],
            ineligible_fixture_publication(),
        )
        .await
        .unwrap();
        let calls = recorder.calls();
        assert_eq!(calls.len(), 2);
        for (index, id) in ["first", "second"].into_iter().enumerate() {
            let Call::ChildInbox { address, delivery } = &calls[index] else {
                panic!("child inbox expected")
            };
            assert_eq!(address, &format!("token-{id}"));
            assert_eq!(delivery["auth"], owner);
            assert_eq!(delivery["requestId"], "original-envelope");
            assert_eq!(
                delivery["payloads"],
                json!([{"inputResponses":[{"requestId":id,"optionId":"yes"}]}])
            );
            let metadata = &delivery["deliveryMetadata"][0];
            assert_eq!(metadata["payloadIndex"], 0);
            assert_eq!(
                metadata["deliveryId"],
                forwarded_delivery_id(
                    "parent-session",
                    &format!("typed-{id}"),
                    &format!("session:session-{id}")
                )
            );
        }
        let parent = remainder(&routed).unwrap();
        assert_eq!(parent["payloads"], json!([{"state":{"parentOnly":true}}]));
        assert_eq!(
            parent["deliveryMetadata"],
            json!([source_metadata(0, "parent-state")])
        );
        assert_eq!(parent["auth"], owner);
        assert_eq!(
            routed_state(&routed, &state).session_state().unwrap()["parentState"],
            "unchanged"
        );
    }

    #[tokio::test]
    async fn raw_proxy_lookup_is_unavailable_for_unrecorded_routes_but_structured_routes_still_work()
     {
        let current = with_routes(
            session(None),
            "child",
            vec![(
                "question",
                json!({
                    "childContinuationToken":"child", "kind":"question", "question":{"allowFreeform":true},
                }),
            )],
        );
        let state = create_durable_session_state(&current);
        let recorder = Recorder::default();
        assert!(
            route_proxied_deliver(
                &recorder,
                &JsonObject::new(),
                &state,
                deliver(json!({"payloads":[{"message":"answer"}]})),
                &[],
                ineligible_fixture_publication()
            )
            .await
            .is_err()
        );
        assert!(recorder.calls().is_empty());
        for raw in [json!(""), JsonValue::Null, json!(17)] {
            let mut suppressed = deliver(json!({"payloads":[{"message":"answer"}]}));
            suppressed.payloads[0]
                .extra
                .insert(adam_protocol::INPUT_TEXT_KEY.into(), raw);
            let original = serde_json::to_value(&suppressed.payloads).unwrap();
            let routed = route_proxied_deliver(
                &recorder,
                &JsonObject::new(),
                &state,
                suppressed,
                &[],
                ineligible_fixture_publication(),
            )
            .await
            .unwrap();
            assert_eq!(remainder(&routed).unwrap()["payloads"], original);
            assert!(
                recorder.calls().is_empty(),
                "a suppressed carrier is not typed input"
            );
        }
        for foreign_id in ["unowned", "foreign-child-request"] {
            let public_view = json!({
                "eve.internal.channelPromptView":{"requests":[{"requestId":foreign_id}]}
            })
            .as_object()
            .unwrap()
            .clone();
            assert!(route_proxied_deliver(
                &recorder,
                &public_view,
                &state,
                deliver(json!({"payloads":[
                    {"inputResponses":[{"requestId":foreign_id,"text":"claimed explicit answer"}]},
                    {"message":"answer"}
                ]})),
                &[],
             ineligible_fixture_publication()).await.is_err());
            assert!(
                recorder.calls().is_empty(),
                "unowned JSON must not open a route"
            );
        }
        let routed = route_proxied_deliver(&recorder,&JsonObject::new(),&state,
            deliver(json!({"payloads":[{"inputResponses":[{"requestId":"question","text":"explicit"}]}]})),&[], ineligible_fixture_publication()).await.unwrap();
        assert!(remainder(&routed).is_none());
        assert_eq!(recorder.calls().len(), 1);
    }

    #[tokio::test]
    async fn independent_source_answers_at_one_destination_keep_separate_dedup_shares() {
        let state = create_durable_session_state(&with_routes(
            session(None),
            "shared-child",
            vec![
                (
                    "a",
                    json!({"inputSource":"alice","childContinuationToken":"shared-child","kind":"question"}),
                ),
                (
                    "b",
                    json!({"inputSource":"bob","childContinuationToken":"shared-child","kind":"question"}),
                ),
            ],
        ));
        let recorder = Recorder::default();
        let routed = route_proxied_deliver(&recorder,&JsonObject::new(),&state,deliver(json!({
            "deliveryMetadata":[source_metadata(0,"one-original-delivery")],
            "payloads":[{"inputResponses":[{"requestId":"a","text":"yes"},{"requestId":"b","text":"yes"}]}]
        })),&[],ineligible_fixture_publication()).await.unwrap();
        let calls = recorder.calls();
        assert_eq!(calls.len(), 2);
        let deliveries = calls
            .iter()
            .map(|call| {
                let Call::ChildInbox { delivery, .. } = call else {
                    panic!("child inbox")
                };
                delivery
            })
            .collect::<Vec<_>>();
        assert_ne!(
            deliveries[0]["deliveryMetadata"][0]["deliveryId"],
            deliveries[1]["deliveryMetadata"][0]["deliveryId"]
        );
        for delivery in deliveries {
            assert_eq!(
                delivery["payloads"][0]["inputResponses"]
                    .as_array()
                    .unwrap()
                    .len(),
                1
            );
        }
        let next = routed.transition().session_state.as_ref().unwrap();
        assert!(get_proxy_input_requests(next.session_state()).is_empty());
    }
}
