//! Routing current answers from exact retained mirrors, not callback destinations.
use super::*;

/// One current remote submission; accepted source auth is independent of public attribution.
pub struct RemoteInteractionAnswer {
    pub target: adam_protocol::RemoteWorkflowAnswerTarget,
    pub responses: Vec<InputResponse>,
    pub auth: Option<adam_protocol::SessionAuthContext>,
    pub idempotency_key: String,
}

pub(super) async fn target(
    serialized_context: &JsonObject,
    session: &HarnessSession,
    child: &ChildBucket,
    routes: &IndexMap<String, ProxyInputRequest>,
) -> SessionResult<Option<adam_protocol::RemoteWorkflowAnswerTarget>> {
    let owners = routes
        .values()
        .filter(|route| {
            route.child_continuation_token == child.child_continuation_token
                && route.task_id == child.task_id
        })
        .filter_map(|route| route.remote_interaction.as_ref())
        .collect::<Vec<_>>();
    if owners.is_empty() {
        return Ok(None);
    }
    let first = owners[0];
    if owners.iter().any(|owner| {
        owner.call_id != first.call_id
            || owner.child_session_id != first.child_session_id
            || owner.subagent_name != first.subagent_name
    }) {
        return Err(SessionError::message(
            "Current remote answer has ambiguous retained ownership.",
        ));
    }
    let handles = adam_harness::handles::query::read_agent_handles(session.state.as_ref());
    let mut matched = handles.into_iter().filter_map(|handle| {
        let (identity, call, address, owner_id) = match handle {
            adam_harness::handles::store::AgentHandle::Claimed {
                identity,
                call_id: Some(call),
                address,
                owner_id,
                ..
            } => (identity, call, address, Some(owner_id)),
            adam_harness::handles::store::AgentHandle::Running {
                identity,
                operation,
                address,
            } => (identity, operation.call_id().to_string(), address, None),
            _ => return None,
        };
        if call != first.call_id
            || identity.name != first.subagent_name
            || child
                .task_id
                .as_ref()
                .is_some_and(|task| Some(task) != owner_id.as_ref())
        {
            return None;
        }
        let adam_harness::handles::store::AgentAddress::Remote {
            session_id,
            url,
            credential_resolver: Some(resolver),
            ..
        } = address
        else {
            return None;
        };
        if session_id != first.child_session_id {
            return None;
        }
        Some(adam_protocol::RemoteWorkflowAnswerTarget {
            parent_session_id: Some(session.session_id.clone()),
            child_session_id: Some(session_id),
            call_id: Some(call),
            owner_node_id: None,
            name: identity.name,
            url,
            resolver_id: resolver.resolver_id?,
        })
    });
    let mut target = matched.next().ok_or_else(|| {
        SessionError::message("Current remote answer has no active retained child.")
    })?;
    if matched.next().is_some() {
        return Err(SessionError::message(
            "Current remote answer has multiple retained children.",
        ));
    }
    use adam_context::ContextReaderExt;
    let context = adam_context::deserialize_context(serialized_context.clone())
        .await
        .map_err(SessionError::from)?;
    let bundle = context
        .get(&adam_runtime::runtime_context_keys::BUNDLE_KEY)
        .ok_or_else(|| {
            SessionError::message("Current remote answer has no retained runtime owner.")
        })?;
    target.owner_node_id = Some(bundle.node.node_id.clone());
    Ok(Some(target))
}

pub(super) fn source_auth(
    delivery: &DeliverHookPayload,
    indexes: &[usize],
) -> SessionResult<Option<adam_protocol::SessionAuthContext>> {
    let Some(original) = delivery.select_original_delivery_auth(indexes) else {
        return Ok(delivery.auth.clone().flatten());
    };
    let mut auth = None;
    for source in original {
        let accepted = source.auth.flatten();
        if let Some(prior) = &auth {
            if prior != &accepted {
                return Err(SessionError::message(
                    "Current remote answer combines distinct accepted principals.",
                ));
            }
        } else {
            auth = Some(accepted);
        }
    }
    Ok(auth.flatten())
}
