//! Event materialization shared by every store: given the entities an append touches, decide the
//! committed event and the entity updates. Pure, so both stores behave identically.

use chrono::{DateTime, Utc};

use crate::error::WorldError;
use crate::ids::slot_to_event_id;
use crate::model::*;

/// The retention sweep deadline to stamp on a run that just went terminal. `Zero`-retention runs
/// are purged atomically with a terminal append by the native stores instead, so they
/// never need a sweep deadline.
pub fn retention_expiry(
    retention: RunRetention,
    now: DateTime<Utc>,
    ttl: chrono::Duration,
) -> Option<DateTime<Utc>> {
    match retention {
        RunRetention::Zero => None,
        RunRetention::Default => Some(now + ttl),
    }
}

/// Whether a hook still owns its token.
pub fn hook_is_active(hook: &Hook, run: Option<&WorkflowRun>, now: DateTime<Utc>) -> bool {
    if hook.disposed {
        return false;
    }
    match run {
        Some(run) if !run.is_terminal() && run.expired_at.is_none() => true,
        _ => hook.token_retention_until.is_some_and(|until| until > now),
    }
}

/// The slice of state an append reads.
pub struct EntityView {
    pub run: WorkflowRun,
    /// The step the correlation id names, when it exists.
    pub step: Option<Step>,
    /// The hook the correlation id names, when it exists.
    pub hook: Option<Hook>,
    /// An active hook (any run) that already owns the requested token.
    pub token_owner: Option<Hook>,
    pub wait: Option<Wait>,
    /// An earlier event with the same `resume_id`.
    pub existing_resume_event: Option<Event>,
}

/// Entity writes an append produced.
#[derive(Clone, Debug, PartialEq)]
pub struct Materialized {
    pub event: Event,
    pub run: WorkflowRun,
    pub step: Option<Step>,
    pub hook: Option<Hook>,
    pub wait: Option<Wait>,
    /// Earliest time the run should be woken, if the event changes it.
    pub wake_at: Option<DateTime<Utc>>,
    /// True when the returned event already existed (resume dedup) and nothing was written.
    pub deduplicated: bool,
}

/// Applies one append to the view.
pub fn materialize_append(
    view: EntityView,
    request: CreateEvent,
    now: DateTime<Utc>,
    retention_ttl: chrono::Duration,
) -> Result<Materialized, WorldError> {
    let mut run = view.run;
    let run_id = run.run_id.clone();
    if run.expired_at.is_some() {
        return Err(WorldError::RunExpired(run_id));
    }
    let event_type = request.data.event_type();
    if run.is_terminal() {
        return Err(match event_type {
            EventType::HookReceived => WorldError::RunExpired(run_id),
            _ => WorldError::EntityConflict(format!(
                "Workflow run \"{run_id}\" is {}; cannot append {}",
                run.status.as_str(),
                event_type.as_str()
            )),
        });
    }
    if request.resume_id.is_some()
        && let Some(existing) = view.existing_resume_event
    {
        if let EventData::HookReceived {
            token,
            expected_purpose: Some(purpose),
            ..
        } = &request.data
        {
            let hook_id = request.correlation_id.as_deref().ok_or_else(|| {
                WorldError::InvalidRequest("hook_received requires a correlationId".into())
            })?;
            validate_received_hook(
                &view.hook,
                &run_id,
                hook_id,
                token.as_deref(),
                Some(*purpose),
            )?;
            // Generic first-write-wins records have no guarded purpose binding and cannot
            // acknowledge this route. Compare the complete payload, including the caller.
            if existing.run_id != run_id
                || existing.correlation_id != request.correlation_id
                || existing.resume_id != request.resume_id
                || existing.data != request.data
            {
                return Err(WorldError::InvalidRequest(
                    "resume id is already bound to a different guarded hook delivery".into(),
                ));
            }
        }
        return Ok(Materialized {
            event: existing,
            run,
            step: None,
            hook: None,
            wait: None,
            wake_at: None,
            deduplicated: true,
        });
    }
    let correlation_id = request.correlation_id.clone();
    let require_correlation = || {
        correlation_id.clone().ok_or_else(|| {
            WorldError::InvalidRequest(format!("{} requires a correlationId", event_type.as_str()))
        })
    };
    let step_not_found = |step_id: &str| WorldError::StepNotFound {
        run_id: run_id.clone(),
        step_id: step_id.to_string(),
    };

    let mut data = request.data.clone();
    let mut step = None;
    let mut hook = None;
    let mut wait = None;
    let mut wake_at = None;
    match &data {
        EventData::RunCreated { .. } => {
            return Err(WorldError::InvalidRequest(
                "run_created cannot be appended to an existing run".into(),
            ));
        }
        EventData::RunStarted {} => {
            if run.status == RunStatus::Pending {
                run.status = RunStatus::Running;
                run.started_at = Some(now);
            }
        }
        EventData::RunCompleted { output } => {
            run.status = RunStatus::Completed;
            run.output = output.clone();
            run.completed_at = Some(now);
            run.retention_expires_at = retention_expiry(run.retention, now, retention_ttl);
        }
        EventData::RunFailed { error, error_code } => {
            run.status = RunStatus::Failed;
            run.error = Some(error.clone());
            run.error_code = error_code.clone().or_else(|| error.code.clone());
            run.completed_at = Some(now);
            run.retention_expires_at = retention_expiry(run.retention, now, retention_ttl);
        }
        EventData::RunCancelled { cancel_reason } => {
            run.status = RunStatus::Cancelled;
            run.cancel_reason = cancel_reason.clone();
            run.completed_at = Some(now);
            run.retention_expires_at = retention_expiry(run.retention, now, retention_ttl);
            wake_at = Some(now);
        }
        EventData::AttrSet {
            changes,
            allow_reserved_attributes,
            ..
        } => {
            let mut merged = run.attributes.clone();
            apply_attribute_changes(&mut merged, changes);
            validate_attribute_changes(changes, *allow_reserved_attributes, merged.len())
                .map_err(WorldError::InvalidRequest)?;
            run.attributes = merged;
        }
        EventData::StepCreated { step_name, input } => {
            let step_id = require_correlation()?;
            if view.step.is_some() {
                return Err(WorldError::EntityConflict(format!(
                    "Step \"{step_id}\" already exists"
                )));
            }
            step = Some(Step {
                run_id: run_id.clone(),
                step_id,
                step_name: step_name.clone(),
                status: StepStatus::Pending,
                input: input.clone(),
                output: None,
                error: None,
                attempt: 0,
                retry_after: None,
                created_at: now,
                updated_at: now,
                started_at: None,
                completed_at: None,
            });
        }
        EventData::StepStarted {
            attempt, step_name, ..
        } => {
            let step_id = require_correlation()?;
            let mut existing = view.step.clone().ok_or_else(|| step_not_found(&step_id))?;
            if existing.status.is_terminal() {
                return Err(WorldError::EntityConflict(format!(
                    "Step \"{step_id}\" is already {:?}",
                    existing.status
                )));
            }
            if let Some(name) = step_name
                && name != &existing.step_name
            {
                return Err(WorldError::EntityConflict(format!(
                    "Step \"{step_id}\" is named \"{}\", not \"{name}\"",
                    existing.step_name
                )));
            }
            existing.status = StepStatus::Running;
            existing.attempt = attempt.unwrap_or(existing.attempt + 1);
            existing.started_at = Some(now);
            existing.updated_at = now;
            if let EventData::StepStarted {
                attempt: attempt_out,
                ..
            } = &mut data
            {
                *attempt_out = Some(existing.attempt);
            }
            step = Some(existing);
        }
        EventData::StepRetrying {
            error, retry_after, ..
        } => {
            let step_id = require_correlation()?;
            let mut existing = view.step.clone().ok_or_else(|| step_not_found(&step_id))?;
            if existing.status.is_terminal() {
                return Err(WorldError::EntityConflict(format!(
                    "Step \"{step_id}\" is already {:?}",
                    existing.status
                )));
            }
            existing.status = StepStatus::Pending;
            existing.error = Some(error.clone());
            existing.retry_after = *retry_after;
            existing.updated_at = now;
            step = Some(existing);
        }
        EventData::StepCompleted { result, .. } => {
            let step_id = require_correlation()?;
            let mut existing = view.step.clone().ok_or_else(|| step_not_found(&step_id))?;
            if existing.status.is_terminal() {
                return Err(WorldError::EntityConflict(format!(
                    "Step \"{step_id}\" is already {:?}",
                    existing.status
                )));
            }
            existing.status = StepStatus::Completed;
            existing.output = Some(result.clone());
            existing.completed_at = Some(now);
            existing.updated_at = now;
            step = Some(existing);
        }
        EventData::StepFailed { error, .. } => {
            let step_id = require_correlation()?;
            let mut existing = view.step.clone().ok_or_else(|| step_not_found(&step_id))?;
            if existing.status.is_terminal() {
                return Err(WorldError::EntityConflict(format!(
                    "Step \"{step_id}\" is already {:?}",
                    existing.status
                )));
            }
            existing.status = StepStatus::Failed;
            existing.error = Some(error.clone());
            existing.completed_at = Some(now);
            existing.updated_at = now;
            step = Some(existing);
        }
        EventData::HookCreated {
            token,
            purpose,
            token_retention_until,
            metadata,
            is_webhook,
            is_system,
        } => {
            let hook_id = require_correlation()?;
            if view.hook.is_some() {
                return Err(WorldError::EntityConflict(format!(
                    "Hook \"{hook_id}\" already exists"
                )));
            }
            match &view.token_owner {
                Some(owner) => {
                    // The store commits a hook_conflict event in place of the requested hook_created.
                    data = EventData::HookConflict {
                        token: token.clone(),
                        conflicting_run_id: Some(owner.run_id.clone()),
                    };
                }
                None => {
                    hook = Some(Hook {
                        run_id: run_id.clone(),
                        hook_id,
                        token: token.clone(),
                        purpose: *purpose,
                        metadata: metadata.clone(),
                        created_at: now,
                        is_webhook: *is_webhook,
                        is_system: *is_system,
                        token_retention_until: *token_retention_until,
                        disposed: false,
                        spec_version: SPEC_VERSION,
                    });
                }
            }
        }
        EventData::HookReceived {
            token,
            expected_purpose,
            ..
        } => {
            let hook_id = require_correlation()?;
            validate_received_hook(
                &view.hook,
                &run_id,
                &hook_id,
                token.as_deref(),
                *expected_purpose,
            )?;
            wake_at = Some(now);
        }
        EventData::HookDisposed { .. } => {
            let hook_id = require_correlation()?;
            let mut existing = view
                .hook
                .clone()
                .ok_or_else(|| WorldError::HookNotFound(hook_id.clone()))?;
            existing.disposed = true;
            hook = Some(existing);
        }
        EventData::HookConflict { .. } => {
            return Err(WorldError::InvalidRequest(
                "hook_conflict is written by the store, never by a client".into(),
            ));
        }
        EventData::WaitCreated { resume_at } => {
            let wait_id = require_correlation()?;
            if view.wait.is_some() {
                return Err(WorldError::EntityConflict(format!(
                    "Wait \"{wait_id}\" already exists"
                )));
            }
            wait = Some(Wait {
                wait_id,
                run_id: run_id.clone(),
                status: WaitStatus::Waiting,
                resume_at: *resume_at,
                completed_at: None,
                created_at: now,
            });
            wake_at = Some(*resume_at);
        }
        EventData::WaitCompleted { .. } => {
            let wait_id = require_correlation()?;
            let mut existing = view.wait.clone().ok_or_else(|| {
                WorldError::InvalidRequest(format!("Wait \"{wait_id}\" not found"))
            })?;
            if existing.status == WaitStatus::Completed {
                return Err(WorldError::EntityConflict(format!(
                    "Wait \"{wait_id}\" is already completed"
                )));
            }
            existing.status = WaitStatus::Completed;
            existing.completed_at = Some(now);
            wait = Some(existing);
        }
        EventData::Noop {} => {}
    }

    let slot = run.event_count + 1;
    let event = Event {
        event_id: slot_to_event_id(slot),
        slot,
        run_id: run_id.clone(),
        correlation_id,
        created_at: now,
        data,
        resume_id: request.resume_id,
        spec_version: SPEC_VERSION,
    };
    run.event_count = slot;
    run.updated_at = now;
    Ok(Materialized {
        event,
        run,
        step,
        hook,
        wait,
        wake_at,
        deduplicated: false,
    })
}

/// Validates the actual current hook before accepting or acknowledging a guarded repeat.
fn validate_received_hook(
    hook: &Option<Hook>,
    run_id: &str,
    hook_id: &str,
    token: Option<&str>,
    expected_purpose: Option<HookPurpose>,
) -> Result<(), WorldError> {
    let hook = hook
        .as_ref()
        .ok_or_else(|| WorldError::HookNotFound(hook_id.into()))?;
    if hook.disposed
        || hook.hook_id != hook_id
        || hook.run_id != run_id
        || token.is_some_and(|token| token != hook.token)
        || expected_purpose.is_some_and(|purpose| {
            hook.purpose != Some(purpose)
                || hook.is_webhook
                || hook.is_system != (purpose == HookPurpose::SessionInbox)
        })
    {
        return Err(WorldError::HookNotFound(hook.token.clone()));
    }
    Ok(())
}

/// Builds the run and its `run_created` event.
pub fn materialize_run_created(
    request: &CreateEvent,
    run_id: String,
    now: DateTime<Utc>,
) -> Result<(Event, WorkflowRun), WorldError> {
    let EventData::RunCreated {
        deployment_id,
        workflow_name,
        input,
        attributes,
        allow_reserved_attributes,
        execution_context,
    } = &request.data
    else {
        return Err(WorldError::InvalidRequest(
            "a run must be created with run_created".into(),
        ));
    };
    let attributes = attributes.clone().unwrap_or_default();
    let changes: Vec<AttributeChange> = attributes
        .iter()
        .map(|(key, value)| AttributeChange {
            key: key.clone(),
            value: Some(value.clone()),
        })
        .collect();
    validate_attribute_changes(&changes, *allow_reserved_attributes, attributes.len())
        .map_err(WorldError::InvalidRequest)?;
    let retention =
        RunRetention::from_attribute(attributes.get(RETENTION_ATTRIBUTE).map(String::as_str));
    let run = WorkflowRun {
        run_id: run_id.clone(),
        deployment_id: deployment_id.clone(),
        workflow_name: workflow_name.clone(),
        status: RunStatus::Pending,
        input: input.clone(),
        output: None,
        error: None,
        error_code: None,
        cancel_reason: None,
        attributes,
        execution_context: execution_context.clone(),
        spec_version: SPEC_VERSION,
        retention,
        created_at: now,
        updated_at: now,
        started_at: None,
        completed_at: None,
        expired_at: None,
        event_count: 1,
        retention_expires_at: None,
    };
    let event = Event {
        event_id: slot_to_event_id(1),
        slot: 1,
        run_id,
        correlation_id: request.correlation_id.clone(),
        created_at: now,
        data: request.data.clone(),
        resume_id: None,
        spec_version: SPEC_VERSION,
    };
    Ok((event, run))
}

/// Prepares the initial hook and journal append without changing any store state.
pub(crate) fn materialize_start_hook(
    run: WorkflowRun,
    claim: &StartHook,
    now: DateTime<Utc>,
    retention_ttl: chrono::Duration,
) -> Result<Materialized, WorldError> {
    if claim.token.is_empty() {
        return Err(WorldError::InvalidRequest(
            "A start hook requires a nonempty token.".into(),
        ));
    }
    let hook_id = crate::ids::start_hook_id(&run.run_id);
    materialize_append(
        EntityView {
            run,
            step: None,
            hook: None,
            token_owner: None,
            wait: None,
            existing_resume_event: None,
        },
        CreateEvent::new(
            Some(&hook_id),
            EventData::HookCreated {
                token: claim.token.clone(),
                purpose: Some(claim.purpose),
                metadata: claim.metadata.clone(),
                token_retention_until: None,
                is_webhook: false,
                is_system: claim.purpose == HookPurpose::SessionInbox,
            },
        ),
        now,
        retention_ttl,
    )
}
