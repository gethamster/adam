//! Recording task-owned HITL requests and terminal task views on the parent
//! (`execution/tasks/parent/hitl-proxy-steps.ts`).

use adam_context::{ContextReaderExt, deserialize_context, serialize_context, share};
use adam_harness::handles::store::{AgentAddress, AgentHandle, get_agent_handle_store};
use adam_harness::proxy_input_requests::{
    ProxyInputRequest, ProxyInputRequestScope, clear_proxy_input_requests_for_task,
    create_task_input_request_id, proxy_input_request_replacement_events,
    upsert_scoped_proxy_input_requests,
};
use adam_protocol::{
    ActivityObserverConfig, InputRequest, JsonObject, TaskInputRequestDelivery, TaskView,
};
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_tasks::workflow_tool_runs::{find_background_workflow_tool_run, read_workflow_task_view};

use crate::child_session_runtime::{ChildSessionRuntime, SessionStateTransition};
use crate::durable_session_store::{
    DurableSessionState, read_durable_session, replace_durable_session_snapshot,
};
use crate::error::{SessionError, SessionResult};
use crate::session::instrumentation::PublishBackgroundTaskSettlementsInput;
use crate::session::state_cursor::SessionStateCursor;
use crate::task_input_capability::create_task_input_capability_token;
use crate::workflow_callback_url::create_remote_task_input_callback_url;

/// What [`record_task_input_request`] decided.
#[derive(Clone, Debug, PartialEq)]
pub enum RecordedTaskInputRequest {
    /// The delivery is stale or malformed; nothing was recorded.
    Rejected,
    /// The request was recorded; `request` carries the parent-namespaced request ids to emit.
    Accepted {
        request: TaskInputRequestDelivery,
        /// Native superseded display facts; publish before adopting this transition.
        replaced_events: Vec<adam_harness::proxy_input_requests::ProxyInputRequestReplacement>,
        session_state: DurableSessionState,
    },
}

/// Validates and records one task-owned workflow request (`recordTaskInputRequestStep`).
///
/// The parent records a proxy route per child-local request under a namespaced parent id, so an
/// answer given on the parent's stream can be routed back down to the blocked child.
pub fn record_task_input_request(
    request: &TaskInputRequestDelivery,
    session_state: &DurableSessionState,
) -> SessionResult<RecordedTaskInputRequest> {
    let durable = read_durable_session(session_state)
        .map_err(|error| SessionError::message(error.to_string()))?;
    let entry = find_background_workflow_tool_run(durable.state.as_ref(), &request.task_id)
        .map_err(|error| SessionError::message(error.to_string()))?;
    let raw = request.requests();
    let parsed: Vec<InputRequest> = raw
        .iter()
        .filter_map(|value| serde_json::from_value((*value).clone()).ok())
        .collect();
    let Some(entry) = entry else {
        return Ok(RecordedTaskInputRequest::Rejected);
    };
    if adam_tasks::workflow_tool_runs::task_results_discarded(&entry.task)
        .map_err(|error| SessionError::message(error.to_string()))?
    {
        return Ok(RecordedTaskInputRequest::Rejected);
    }
    if parsed.len() != raw.len()
        || (parsed.is_empty() && (request.input_source.is_none() || request.requests.is_none()))
    {
        return Ok(RecordedTaskInputRequest::Rejected);
    }
    if read_workflow_task_view(&entry.task)
        .map_err(|error| SessionError::message(error.to_string()))?
        .is_some()
    {
        return Ok(RecordedTaskInputRequest::Rejected);
    }

    let handles = get_agent_handle_store(durable.state.as_ref())
        .map_err(|error| SessionError::message(error.to_string()))?
        .map(|store| store.handles)
        .unwrap_or_default();
    if let Some(owner) = &request.request_owner {
        if owner.call_id.is_empty()
            || owner.child_session_id.is_empty()
            || owner.turn_id != request.turn_id
        {
            return Ok(RecordedTaskInputRequest::Rejected);
        }
        // The private invocation reply channel supplied this source; bind it back to the
        // parent's actual task-owned handle before trusting it as a prompt owner.
        let owns_child = handles.iter().any(|handle| match handle {
            AgentHandle::Claimed {
                owner_id,
                call_id,
                address,
                ..
            } => {
                owner_id == &request.task_id
                    && call_id.as_deref() == Some(owner.call_id.as_str())
                    && address.session_id() == owner.child_session_id
            }
            AgentHandle::Reserved {
                owner_id, call_id, ..
            } => owner_id == &request.task_id && call_id.as_deref() == Some(owner.call_id.as_str()),
            _ => false,
        });
        if !owns_child {
            return Ok(RecordedTaskInputRequest::Rejected);
        }
    }
    // Select the actual requesting child when several remote children belong to this task.
    let remote_response_url = handles
        .into_iter()
        .find(|handle| {
            matches!(handle, AgentHandle::Claimed { owner_id, call_id, address, .. }
            if owner_id == &request.task_id && request.request_owner.as_ref().is_none_or(|owner| {
                call_id.as_deref() == Some(owner.call_id.as_str())
                    && address.session_id() == owner.child_session_id
            }))
        })
        .and_then(|handle| match handle {
            AgentHandle::Claimed {
                address: AgentAddress::Remote { url, .. },
                ..
            } => Some(url),
            _ => None,
        })
        .and_then(|url| {
            let token = create_task_input_capability_token(&request.reply_to).ok()?;
            Some(create_remote_task_input_callback_url(
                &url,
                &adam_protocol::routes::create_eve_task_input_route_path(&token),
            ))
        });

    let mut entries: Vec<(String, ProxyInputRequest)> = Vec::with_capacity(parsed.len());
    let mut parent_requests = Vec::with_capacity(parsed.len());
    for request_value in &parsed {
        let child_request_id = request_value.request_id.to_string();
        let parent_request_id = create_task_input_request_id(&request.task_id, &child_request_id);
        let question = (request_value.kind == adam_protocol::InputRequestKind::Question
            && (request_value.allow_freeform.is_some() || request_value.options.is_some()))
        .then(|| adam_harness::proxy_input_requests::AnswerHookQuestion {
            allow_freeform: request_value.allow_freeform,
            dismissible: None,
            options: request_value.options.clone(),
        });
        entries.push((
            parent_request_id.clone(),
            ProxyInputRequest {
                input_source: request.input_source.clone(),
                remote_interaction: None,
                request_owner: request.request_owner.clone(),
                answer_hook: None,
                batch: None,
                child_continuation_token: request.reply_to.clone(),
                child_session_inbox: None,
                child_request_id: Some(child_request_id),
                child_response_url: remote_response_url.clone(),
                kind: request_value.kind,
                question,
                task_id: Some(request.task_id.clone()),
            },
        ));
        let mut renamed = serde_json::to_value(request_value)
            .map_err(|error| SessionError::message(error.to_string()))?;
        if let Some(object) = renamed.as_object_mut() {
            object.insert(
                "requestId".into(),
                adam_protocol::JsonValue::String(parent_request_id),
            );
        }
        parent_requests.push(renamed);
    }

    let previous = adam_harness::types::HarnessSession {
        session_id: durable.session_id.clone(),
        state: durable.state.clone(),
        ..Default::default()
    };
    let (updated, replaced) = upsert_scoped_proxy_input_requests(
        &previous,
        &entries,
        ProxyInputRequestScope {
            child_continuation_token: &request.reply_to,
            request_owner: request.request_owner.as_ref(),
            task_id: Some(&request.task_id),
            input_source: request.input_source.as_deref(),
        },
    )
    .map_err(|error| SessionError::message(error.to_string()))?;
    let replaced_events = proxy_input_request_replacement_events(&previous, &replaced)
        .map_err(|error| SessionError::message(error.to_string()))?;
    let mut next_durable = durable;
    next_durable.state = adam_harness::clear_context::remember_proxy_coordinates(
        updated.state.as_ref(),
        &entries.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(),
        adam_harness::pending_input_batches::PendingInputBatchEvent {
            sequence: request.sequence,
            step_index: request.step_index,
            turn_id: request.turn_id.clone(),
        },
    )
    .map_err(SessionError::from)?;
    let public_requests = parent_requests
        .iter()
        .cloned()
        .map(serde_json::from_value)
        .collect::<Result<Vec<adam_protocol::InputRequest>, _>>()?;
    let native = adam_harness::types::HarnessSession {
        session_id: next_durable.session_id.clone(),
        state: next_durable.state.clone(),
        ..Default::default()
    };
    next_durable.state = adam_harness::prompt_selection::record_proxy_requests(
        &native,
        &public_requests,
        adam_harness::pending_input_batches::PendingInputBatchEvent {
            sequence: request.sequence,
            step_index: request.step_index,
            turn_id: request.turn_id.clone(),
        },
    )
    .map_err(|error| SessionError::message(error.to_string()))?
    .state;
    let next_state = replace_durable_session_snapshot(session_state, &next_durable);

    let recorded = if request.requests.is_none() {
        TaskInputRequestDelivery {
            request: parent_requests.first().cloned(),
            requests: None,
            ..request.clone()
        }
    } else {
        TaskInputRequestDelivery {
            request: None,
            requests: Some(parent_requests),
            ..request.clone()
        }
    };
    Ok(RecordedTaskInputRequest::Accepted {
        replaced_events,
        request: recorded,
        session_state: next_state,
    })
}

/// Records child outcomes in the parent; its first terminal decision wins
/// (`recordTerminalTaskViewsStep`).
///
/// Every accepted view releases the task's child lease and its proxy input routes, records the
/// view on the task registry, and emits `subagent.completed` for a completed subagent task. The
/// accepted views then settle their tasks' activity on the parent's observer and the
/// instrumentation of the actions that admitted them.
pub async fn record_terminal_task_views(
    cursor: &mut SessionStateCursor,
    children: &dyn ChildSessionRuntime,
    views: &[TaskView],
) -> SessionResult<Vec<TaskView>> {
    let mut accepted = Vec::new();
    for view in views {
        if let Some(view) = crate::session_workflow_tool_run::record_terminal_task_view(
            cursor,
            children,
            view.clone(),
        )
        .await?
        {
            clear_task_proxy_input_requests(cursor, &view.task_id).await?;
            accepted.push(view);
        }
    }
    settle_background_task_actions(cursor, &accepted).await?;
    Ok(accepted)
}

/// Settles the instrumentation of the actions whose model-facing result was one of these tasks'
/// receipts (`settleBackgroundTaskActions`).
///
/// Instrumentation is best-effort: a failure is logged and the step carries on with its context
/// unchanged. When the runtime bound to the session, the context it may have written to is
/// re-serialized onto the cursor.
async fn settle_background_task_actions(
    cursor: &mut SessionStateCursor,
    views: &[TaskView],
) -> SessionResult<()> {
    if views.is_empty() {
        return Ok(());
    }
    submit_background_task_activity(cursor, views).await;
    // A deployment with no instrumentation installed pays one `Option` read.
    let Some(installer) = crate::session::instrumentation::session_instrumentation_installer()
    else {
        return Ok(());
    };
    let session = cursor.session_state().session().clone();
    let settled = publish_background_task_settlements(
        installer.as_ref(),
        cursor.serialized_context(),
        &session,
        views,
    )
    .await;
    match settled {
        Ok(None) => Ok(()),
        Ok(Some(serialized_context)) => {
            cursor
                .apply(&SessionStateTransition {
                    serialized_context: Some(serialized_context),
                    session_state: None,
                })
                .await
        }
        Err(error) => {
            tracing::warn!(
                %error,
                session_id = %session.session_id,
                task_ids = ?views.iter().map(|view| view.task_id.as_str()).collect::<Vec<_>>(),
                "failed to settle background task instrumentation"
            );
            Ok(())
        }
    }
}

/// Reports each accepted terminal view as its task's `work.settled` to the parent's activity
/// observer, addressed by the work identity the task recorded at dispatch (the activity half of
/// `settleBackgroundTaskActions`). Best-effort: without an installed submitter, an observer, or a
/// recorded identity, nothing is submitted.
async fn submit_background_task_activity(cursor: &SessionStateCursor, views: &[TaskView]) {
    let Some(submitter) = crate::tasks::child::notify::task_activity_submitter() else {
        return;
    };
    let Some(observer) = cursor
        .serialized_context()
        .get(adam_context::keys::ACTIVITY_OBSERVER_KEY.name())
        .cloned()
        .and_then(|value| serde_json::from_value::<ActivityObserverConfig>(value).ok())
    else {
        return;
    };
    let state = read_durable_session(cursor.session_state())
        .ok()
        .and_then(|durable| durable.state);
    let settled_at = crate::tasks::child::notify::activity_timestamp(submitter.now());
    let events = views
        .iter()
        .flat_map(|view| {
            let work_identity = find_background_workflow_tool_run(state.as_ref(), &view.task_id)
                .ok()
                .flatten()
                .and_then(|entry| entry.task.activity_work_identity);
            let task_observer = ActivityObserverConfig {
                sink: observer.sink.clone(),
                work_identity,
            };
            crate::tasks::child::notify::project_task_activity(
                Some(&task_observer),
                &settled_at,
                view,
            )
        })
        .collect();
    crate::tasks::child::notify::submit_activity(
        Some(&observer.sink),
        events,
        Some(submitter.as_ref()),
    )
    .await;
}

/// Binds the installed runtime to the parent session and publishes the settlements. Resolves the
/// re-serialized context when the runtime bound, `None` when there was nothing to bind to.
async fn publish_background_task_settlements(
    installer: &dyn crate::session::instrumentation::SessionInstrumentationInstaller,
    serialized_context: &JsonObject,
    session: &crate::durable_session_store::DurableSession,
    views: &[TaskView],
) -> Result<Option<JsonObject>, adam_context::ContextError> {
    let container = deserialize_context(serialized_context.clone()).await?;
    let Some(bundle) = container.get(&BUNDLE_KEY).cloned() else {
        return Ok(None);
    };
    let ctx = share(container);
    let agent_name = bundle.turn_agent().id;
    let bound = installer
        .publish_background_task_settlements(PublishBackgroundTaskSettlementsInput {
            ctx: &ctx,
            agent_name: &agent_name,
            root_session_id: session
                .root_session_id
                .as_deref()
                .unwrap_or(&session.session_id),
            session_id: &session.session_id,
            accepted_at_ms: None,
            views,
        })
        .await;
    if !bound {
        return Ok(None);
    }
    let serialized = serialize_context(&ctx.lock())?;
    Ok(Some(serialized))
}

/// Drops every proxy input route a settled task owned (`clearProxyInputRequestsForTask`).
async fn clear_task_proxy_input_requests(
    cursor: &mut SessionStateCursor,
    task_id: &str,
) -> SessionResult<()> {
    let session = cursor.session_state().session().clone();
    let harness = adam_harness::types::HarnessSession {
        session_id: session.session_id.clone(),
        continuation_token: session.continuation_token.clone(),
        state: session.state.clone(),
        ..Default::default()
    };
    let cleared = clear_proxy_input_requests_for_task(&harness, task_id);
    if cleared.state == session.state {
        return Ok(());
    }
    let next_session = crate::durable_session_store::DurableSession {
        state: cleared.state,
        ..session
    };
    let next = replace_durable_session_snapshot(cursor.session_state(), &next_session);
    cursor
        .apply(&SessionStateTransition {
            serialized_context: None,
            session_state: Some(next),
        })
        .await
}

/// Withdraws current native interactions before cancellation retires their routes. Stream
/// facts are journaled before adopting the resulting state; an uncertain write never clears it.
pub async fn withdraw_clear_interactions(
    ctx: &adam_workflow::WorkflowCtx,
    cursor: &mut SessionStateCursor,
) -> SessionResult<()> {
    let session = cursor.session_state().session();
    let state = session.state.as_ref();
    if !adam_harness::clear_context::has_interaction_state(state) {
        return Ok(());
    }
    let writable = cursor.session_writable().clone();
    let failure = std::sync::Arc::new(std::sync::Mutex::new(None));
    let native_failure = failure.clone();
    let recorded=ctx.step("withdrawClearInteractions",serde_json::json!({
        "context":cursor.serialized_context(),"session":cursor.session_state(),"at":ctx.now().timestamp_millis().max(0) as u64,
    }),move |_,input| {
        let writable=writable.clone();let native_failure=native_failure.clone();
        async move {
            Ok(match withdraw_clear_interactions_step(input,writable).await {
                Ok(value)=>serde_json::json!({"ok":value}),
                Err(error)=>{
                    let message=error.to_string();
                    *native_failure.lock().expect("native clear failure mutex")=Some(error);
                    serde_json::json!({"error":message})
                }
            })
        }
    }).await?;
    if let Some(error) = failure.lock().expect("native clear failure mutex").take() {
        return Err(error);
    }
    if let Some(message) = recorded
        .get("error")
        .and_then(adam_protocol::JsonValue::as_str)
    {
        // Replay retains refusal, not newly minted native writer/cancellation authority.
        return Err(SessionError::message(message));
    }
    let value = &recorded["ok"];
    cursor
        .apply(&SessionStateTransition {
            serialized_context: Some(serde_json::from_value(value["context"].clone())?),
            session_state: Some(serde_json::from_value(value["session"].clone())?),
        })
        .await
}

async fn withdraw_clear_interactions_step(
    input: adam_protocol::JsonValue,
    writable: adam_workflow::RunWritable,
) -> SessionResult<adam_protocol::JsonValue> {
    let serialized: JsonObject = serde_json::from_value(input["context"].clone())?;
    let state: DurableSessionState = serde_json::from_value(input["session"].clone())?;
    let container = deserialize_context(serialized).await?;
    let adapter = container
        .get(&adam_runtime::runtime_context_keys::CHANNEL_KEY)
        .cloned()
        .ok_or_else(|| SessionError::message("The session context is missing its channel."))?;
    let bundle = container
        .get(&BUNDLE_KEY)
        .cloned()
        .ok_or_else(|| SessionError::message("The session context is missing its bundle."))?;
    let effective =
        crate::effective_agent_config::resolve_effective_agent_runtime(&bundle, &container)?;
    let durable = read_durable_session(&state)?;
    let session = crate::session::hydrate_durable_session(
        &durable,
        &effective.turn_agent,
        effective.threshold_percent,
    )?;
    let context = share(container);
    let projection =
        adam_context::session_provider::derive_session(&context, session.state.as_ref())
            .map_err(SessionError::Other)?;
    context
        .lock()
        .set_virtual_context(&adam_context::keys::SESSION_KEY, projection);
    let sink = crate::session::event_sink::create_session_event_sink_with_cancellation(
        crate::session::event_sink::SessionEventSinkInput {
            adapter,
            ctx: context.clone(),
            agent_id: effective.turn_agent.id,
            agent_name: bundle
                .resolved_agent()
                .config
                .as_ref()
                .map(|c| c.name.clone()),
            hook_registry: std::sync::Arc::new(bundle.hook_registry().clone()),
            session_writable: writable,
            session_id: session.session_id.clone(),
            is_first_turn: false,
            extensions: std::sync::Arc::new(
                crate::session::event_sink::NoSessionEventSinkExtensions,
            ),
        },
        crate::session::event_sink::HookTurnCancellation::Ineligible,
    );
    let withdrawn = adam_harness::clear_context::withdraw_interactions(
        &session,
        Some(&sink.handle_event),
        input["at"].as_u64().unwrap_or_default(),
    )
    .await?;
    let serialized = serialize_context(&context.lock())?;
    Ok(
        serde_json::json!({"context":serialized,"session":replace_durable_session_snapshot(&state,&crate::durable_session_store::DurableSession {state:withdrawn.state,..durable})}),
    )
}
