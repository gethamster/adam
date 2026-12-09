//! The session entry workflow (`execution/session/entry.ts`).
//!
//! One long-lived durable run per session: `session_id == run_id`. Boot claims the session's
//! hooks (its stable command inbox plus any continuation alias), creates the session checkpoint,
//! and hands both to the session loop, which executes every turn inline.

use std::sync::Arc;

use adam_context::ContextKey;
use adam_context::keys::{CAPABILITIES_KEY, MODE_KEY};
use adam_protocol::inbox::{SESSION_INBOX_CONTEXT_KEY, session_command_hook_token};
use adam_protocol::{
    ChannelDeliveryMetadataEntry, DeliverHookPayload, DeliverPayload, JsonObject, JsonValue,
    RunMode,
};
use adam_workflow::{JsonValue as WorkflowJson, WorkflowCtx, WorkflowError};

use crate::child_session_runtime::{ChildSessionRuntime, process_child_session_runtime};
use crate::child_session_steps::StepChildSessionRuntime;
use crate::create_session_step::{CreateSessionStepInput, create_session_step};
use crate::error::SessionResult;
use crate::eve_workflow_attributes::{read_channel_request_id, read_root_session_id};
use crate::session::entry_input::{
    ActivityCollectorStart, SessionStartClaim, WorkflowEntryInput, WorkflowEntryResult,
};
use crate::session::hook_tokens::session_hook_tokens;
use crate::session::program::{SessionBoot, fail_session, run_prepared_session};
use crate::session::timeout::session_timeout_deadline;
use crate::session::turn_step::TurnStepDependencies;
use crate::session_inbox::SessionInbox;

/// The long-lived workflow entrypoint of one session.
pub async fn workflow_entry(
    ctx: WorkflowCtx,
    input: WorkflowJson,
) -> Result<WorkflowJson, WorkflowError> {
    let input: WorkflowEntryInput = serde_json::from_value(input)
        .map_err(|error| WorkflowError::failed(format!("invalid session entry input: {error}")))?;
    let result = run_session_entry(ctx, input)
        .await
        .map_err(crate::error::SessionError::into_workflow_error)?;
    serde_json::to_value(result)
        .map_err(|error| WorkflowError::failed(format!("invalid session result: {error}")))
}

async fn run_session_entry(
    ctx: WorkflowCtx,
    input: WorkflowEntryInput,
) -> SessionResult<WorkflowEntryResult> {
    let session_id = ctx.run_id();
    if let Some(saved) = ctx.session_resume::<super::continuation::PreparedSession>() {
        let serialized_context = saved.continuation.serialized_context.clone();
        let mode =
            read_serialized_key(&serialized_context, &MODE_KEY).unwrap_or(RunMode::Conversation);
        let capabilities = read_serialized_key(&serialized_context, &CAPABILITIES_KEY);
        let session_writable = ctx.writable(None);
        let inbox = SessionInbox::from_checkpoint(
            ctx.clone(),
            &session_id,
            saved.continuation.inbox.clone(),
        )?;
        let children: Arc<dyn ChildSessionRuntime> =
            StepChildSessionRuntime::new(ctx.clone(), process_child_session_runtime());
        let boot = SessionBoot {
            caller: saved.continuation.program.caller.clone(),
            capabilities,
            initial_input: None,
            await_first_message: false,
            mode,
            serialized_context,
            session_id,
            session_state: saved.state.clone(),
            session_timeout_deadline: None,
            session_writable: session_writable.clone(),
            children,
            deps: TurnStepDependencies {
                model_calls_per_step: input.model_calls_per_step,
                ..TurnStepDependencies::new(session_writable)
            },
        };
        return run_prepared_session(&ctx, boot, inbox).await;
    }
    let serialized_context = stamp_session_identity(&input.serialized_context, &session_id);
    let session_writable = ctx.writable(None);
    let inbox = SessionInbox::new(ctx.clone(), &session_id);

    // The body reads the handful of plain fields it needs straight off the serialized context,
    // exactly like eve's `bootInitialOwner` (`serializedContext["eve.mode"]`, ...). Deserializing
    // the whole context here would rehydrate `eve.bundle` — a lazy, process-wide compiled-bundle
    // load — inside the workflow body: a body that finds another caller's load in flight
    // suspends on a non-durable future, which the executor reports as a replay divergence and
    // fails the session before it records a single event. The bundle is loaded by the steps that
    // need it (`createSession`, the turn step), never by the body.
    let mode = read_serialized_key(&serialized_context, &MODE_KEY).unwrap_or(RunMode::Conversation);
    let capabilities = read_serialized_key(&serialized_context, &CAPABILITIES_KEY);
    let continuation_token = read_serialized_key(
        &serialized_context,
        &adam_context::keys::CONTINUATION_TOKEN_KEY,
    )
    .unwrap_or_default();
    // The child-session runtime key is transient: it never survives serialization, so the
    // rehydrated container could only ever fall back to the process-wide runtime. Every
    // child-facing operation the body performs runs as a durable step, as in eve: the body itself
    // never awaits store I/O (see `crate::child_session_steps`).
    let children: Arc<dyn ChildSessionRuntime> =
        StepChildSessionRuntime::new(ctx.clone(), process_child_session_runtime());

    if input.input.message.is_none() && mode != RunMode::Conversation {
        inbox.dispose();
        return Err(fail_session(
            &ctx,
            &serialized_context,
            None,
            &session_writable,
            mode,
            children.as_ref(),
            "A message-free session must use conversation mode.".to_string(),
        )
        .await);
    }

    // The stable inbox is claimed first: a continuation-token conflict must not leave the
    // session unaddressable.
    let stable_token = session_command_hook_token(&session_id);
    let stable_claim = if input.start_claim == Some(SessionStartClaim::Inbox) {
        inbox.adopt_start_hook(&stable_token).await
    } else {
        inbox.claim_session_hook(&stable_token).await
    };
    if let Err(error) = stable_claim {
        inbox.dispose();
        return Err(fail_session(
            &ctx,
            &serialized_context,
            None,
            &session_writable,
            mode,
            children.as_ref(),
            error.to_string(),
        )
        .await);
    }
    let alias_claim = if continuation_token.is_empty() {
        Ok(())
    } else if input.start_claim == Some(SessionStartClaim::Continuation) {
        inbox.adopt_start_hook(&continuation_token).await
    } else {
        inbox.claim_session_hook(&continuation_token).await
    };
    if let Err(error) = alias_claim {
        inbox.dispose();
        if error.is_hook_conflict() {
            // Another run already owns this address; that run is the session.
            crate::continuation_conflict_step::settle_continuation_conflict(
                &ctx,
                &continuation_token,
                input.continuation_conflict_command.as_ref(),
                input.activity_collector_run_id.as_deref(),
            )
            .await?;
            // eve's `if (boot === undefined) return { output: "" }`.
            return Ok(WorkflowEntryResult {
                output: JsonValue::String(String::new()),
                ..Default::default()
            });
        }
        return Err(fail_session(
            &ctx,
            &serialized_context,
            None,
            &session_writable,
            mode,
            children.as_ref(),
            error.to_string(),
        )
        .await);
    }

    let serialized_context = if let Some(launch) = &input.activity_collector_start {
        if start_admitted_collector(&ctx, launch).await? {
            serialized_context
        } else {
            let mut without_activity = serialized_context;
            without_activity.remove(adam_context::keys::ACTIVITY_OBSERVER_KEY.name());
            without_activity
        }
    } else {
        serialized_context
    };
    let created = match create_session_step(
        &ctx,
        CreateSessionStepInput {
            continuation_token: continuation_token.clone(),
            limits: input.limits,
            root_session_id: read_root_session_id(&serialized_context),
            serialized_context: serialized_context.clone(),
            session_id: session_id.clone(),
            output_schema: input.input.output_schema.clone(),
            task_id: input.task_id.clone(),
            pending_history: input
                .input
                .message
                .is_none()
                .then(|| input.input.history.clone())
                .flatten(),
        },
    )
    .await
    {
        Ok(created) => created,
        Err(error) => {
            inbox.dispose();
            return Err(fail_session(
                &ctx,
                &serialized_context,
                None,
                &session_writable,
                mode,
                children.as_ref(),
                error.to_string(),
            )
            .await);
        }
    };

    // Every address the created state names must be claimed before the first step runs.
    if let Err(error) = inbox
        .claim_session_hooks(&session_hook_tokens(&serialized_context, &created))
        .await
    {
        inbox.dispose();
        return Err(fail_session(
            &ctx,
            &serialized_context,
            Some(&created),
            &session_writable,
            mode,
            children.as_ref(),
            error.to_string(),
        )
        .await);
    }

    let caller = children
        .resolve_initial_turn_caller(&serialized_context)
        .await?;
    let timeout_ms = input.session_timeout_ms;
    if super::delivery_publication::enabled(&serialized_context) {
        inbox.enable_publication_source_validation();
    }
    let boot = SessionBoot {
        caller,
        capabilities,
        initial_input: create_initial_delivery(&input, &serialized_context),
        await_first_message: input.input.message.is_none(),
        mode,
        serialized_context,
        session_id,
        session_state: created,
        session_timeout_deadline: session_timeout_deadline(timeout_ms, ctx.metadata().started_at),
        session_writable: session_writable.clone(),
        children,
        deps: TurnStepDependencies {
            model_calls_per_step: input.model_calls_per_step,
            ..TurnStepDependencies::new(session_writable)
        },
    };
    run_prepared_session(&ctx, boot, inbox).await
}

async fn start_admitted_collector(
    ctx: &WorkflowCtx,
    launch: &ActivityCollectorStart,
) -> SessionResult<bool> {
    let payload = serde_json::to_value(launch)?;
    let started = ctx
        .step(
            "startActivityCollector",
            payload,
            |step, payload| async move {
                let launch: ActivityCollectorStart = serde_json::from_value(payload)
                    .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                let input = serde_json::to_value(launch.input)
                    .map_err(|error| adam_workflow::StepError::fatal(error.to_string()))?;
                let workflow =
                    adam_protocol::stable_workflow_names::activity_collector_workflow_id();
                let started = step
                    .engine()
                    .start(
                        &workflow,
                        input.clone(),
                        adam_workflow::StartOptions {
                            run_id: Some(launch.run_id.clone()),
                            deployment_id: Some(launch.deployment_id.clone()),
                            ..Default::default()
                        },
                    )
                    .await;
                if started.is_ok() {
                    return Ok(JsonValue::Bool(true));
                }
                match step.engine().store().get_run(&launch.run_id).await {
                    Ok(run)
                        if run.workflow_name == workflow
                            && run.input == input
                            && run.deployment_id == launch.deployment_id =>
                    {
                        Ok(JsonValue::Bool(true))
                    }
                    Ok(_) => Err(adam_workflow::StepError::fatal(
                        "Activity collector identity conflict.",
                    )),
                    Err(adam_workflow::WorldError::RunNotFound(_)) => {
                        tracing::warn!("failed to start admitted session's activity collector");
                        Ok(JsonValue::Bool(false))
                    }
                    Err(error) => Err(adam_workflow::StepError::failed(error.to_string())),
                }
            },
        )
        .await?;
    Ok(started == JsonValue::Bool(true))
}

/// Reads one plain (codec-free) context value straight off the serialized context.
fn read_serialized_key<T: serde::de::DeserializeOwned + Send + Sync + 'static>(
    serialized_context: &JsonObject,
    key: &ContextKey<T>,
) -> Option<T> {
    serialized_context
        .get(key.name())
        .filter(|value| !value.is_null())
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

/// Stamps the session's own identity onto the serialized context.
fn stamp_session_identity(serialized_context: &JsonObject, session_id: &str) -> JsonObject {
    let mut next = serialized_context.clone();
    next.insert(
        "eve.sessionId".into(),
        JsonValue::String(session_id.to_string()),
    );
    next.insert(
        SESSION_INBOX_CONTEXT_KEY.into(),
        serde_json::json!({ "sessionId": session_id }),
    );
    next
}

/// The first turn's delivery, built from the run input.
fn create_initial_delivery(
    input: &WorkflowEntryInput,
    serialized_context: &JsonObject,
) -> Option<DeliverHookPayload> {
    let message = input.input.message.clone()?;
    let mut payload = DeliverPayload {
        message: Some(message),
        context: input.input.context.clone(),
        history: input.input.history.clone(),
        output_schema: input.input.output_schema.clone(),
        state: input.input.state.clone(),
        ..Default::default()
    };
    adam_protocol::attach_client_context(&mut payload.extra, input.input.client_context.as_deref());
    adam_protocol::attach_input_text(&mut payload.extra, input.input.input_text.as_deref());
    let delivery_metadata = serialized_context
        .get("eve.channelDelivery")
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .map(|metadata| {
            vec![ChannelDeliveryMetadataEntry {
                metadata,
                payload_index: 0,
            }]
        });
    Some(DeliverHookPayload {
        idempotency_key: input.idempotency_key.clone(),
        delivery_metadata,
        kind: Default::default(),
        payloads: vec![payload],
        request_id: read_channel_request_id(serialized_context),
        ..Default::default()
    })
}
