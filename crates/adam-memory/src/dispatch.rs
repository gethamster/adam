//! Memory lifecycle dispatchers operating on [`ContextContainer`] (the resolver/provider-driven
//! slice of `context/memory-lifecycle.ts` and `context/memory-event-lifecycle.ts`).
//!
//! The container plumbing (`prepare_memory_preamble`, `drain_memory_commit`,
//! `prepare_memory_compaction`, and the `TURN_MEMORY_LOCKS_KEY` / `PREPARED_MEMORY_PREAMBLE_KEY` /
//! `PENDING_MEMORY_COMMIT_KEY` / `PREPARED_MEMORY_COMPACTION_KEY` keys) already lives in
//! `adam_context::lifecycles`/`adam_context::keys`; these dispatchers are the resolver-driven logic
//! that eve's harness/session layer calls at each of the four memory lifecycle events.
//!
//! Every memory slot is processed in `logical_path` order, matching eve. Every slot's operation
//! runs concurrently via [`futures::future::join_all`] (`Promise.allSettled` in eve): a failure in
//! one slot never skips or cancels another, every slot is always attempted, and the first failure
//! in `logical_path` order — not completion order — is what the dispatcher ultimately returns
//! (`settle_all` below).

use std::sync::Arc;
use std::time::Duration;

use adam_context::ContextContainer;
use adam_context::callback_context::build_callback_context_from;
use adam_context::dynamic_resolve_context::build_resolve_context;
use adam_context::key::ContextReaderExt;
use adam_context::keys::{
    HistoryViewProjectionInput, LockedMemorySlot, MemoryCompactionIdentity, MemoryCompactionPhase,
    MemoryCompactionTarget, PENDING_MEMORY_COMMIT_KEY, PREPARED_MEMORY_PREAMBLE_KEY,
    PendingMemoryCommit, TURN_MEMORY_LOCKS_KEY,
};
use adam_context::memory_state::{
    InternalMemoryLock, MemoryRecallBatch, apply_memory_recall_batches, create_memory_lock,
    project_memory_history, rehydrate_memory_lock, validate_memory_recall_result,
};
use adam_definitions::BoxError;
use adam_definitions::context::{CancelToken, SessionContext};
use adam_definitions::memory::{
    MemoryCompactionCompletedContext, MemoryCompactionRequestedContext, MemoryNamespaceContext,
    MemoryNamespaceDefinition, MemoryOperationContext, MemoryRecallMessage, MemoryRecallResult,
    MemoryScopeChannel, MemoryScopeContext, MemoryScopeDefinition, MemoryScopeValue,
    MemoryTurnCompletedContext, MemoryTurnContext, MemoryTurnStartedContext, default_namespace,
};
use adam_protocol::{
    CompactionCompletedData, CompactionRequestedData, ModelMessage, TurnCompletedData,
    TurnStartedData,
};
use indexmap::IndexMap;

use crate::instrumentation::{
    InstrumentationMemoryOperation, InstrumentationMemoryOperationName,
    InstrumentationMemoryRecord, MemoryInstrumentation, MemoryInstrumentationOutcome,
    MemoryInstrumentationResult, instrument_memory_operation,
};
use crate::resolved::ResolvedMemoryDefinition;

/// Every failure a memory lifecycle dispatcher can raise.
#[derive(Debug, thiserror::Error)]
pub enum MemoryDispatchError {
    #[error(transparent)]
    Context(#[from] adam_context::ContextError),
    #[error(transparent)]
    Provider(#[from] BoxError),
    #[error("memory compaction callback requires a verified live native opening")]
    CompactionOpening(#[source] adam_context::keys::MemoryCompactionOpeningError),
}

/// An error the authored provider returned, told apart from a result adam refused.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct ProviderRecallError(BoxError);

/// A recall that failed within this time is tried once more. One that took longer already waited
/// for an owner that does not answer, and a second try would only add to that wait.
const RECALL_RETRY_WITHIN: Duration = Duration::from_secs(1);
const RECALL_RETRY_PAUSE: Duration = Duration::from_millis(100);
/// The longest the second try may take.
const RECALL_RETRY_LIMIT: Duration = Duration::from_secs(2);

/// Builds `eve-memory-operation-v1:<sessionId>:<sequence>:<turnId|"standalone">:<phase>:<slot>`
/// (`memoryOperationId` in eve).
pub fn memory_operation_id(
    phase: &str,
    sequence: u64,
    session_id: &str,
    slot: &str,
    turn_id: Option<&str>,
) -> String {
    format!(
        "eve-memory-operation-v1:{session_id}:{sequence}:{}:{phase}:{slot}",
        turn_id.unwrap_or("standalone")
    )
}

async fn compaction_operation_id(
    opening: Option<&MemoryCompactionIdentity>,
    phase: MemoryCompactionPhase,
    node_id: &str,
    memory: &ResolvedMemoryDefinition,
    lock: &InternalMemoryLock,
    session: &dyn SessionContext,
) -> Result<String, MemoryDispatchError> {
    let opening = opening.ok_or_else(|| {
        MemoryDispatchError::CompactionOpening(
            adam_context::keys::MemoryCompactionOpeningError::from_native(
                "memory compaction callback requires a live accepted native opening".into(),
            ),
        )
    })?;
    opening
        .operation_id(MemoryCompactionTarget {
            phase,
            node_id: node_id.to_owned(),
            slot: memory.slot.clone(),
            logical_path: memory.logical_path.clone(),
            namespace_key: lock.namespace_key.clone(),
            scope_key: lock.scope_key.clone(),
            scope: lock.slot.scope.clone(),
            principal: session.session().auth.current.clone(),
        })
        .await
        .map_err(|error| {
            MemoryDispatchError::CompactionOpening(
                adam_context::keys::MemoryCompactionOpeningError::from_native(error),
            )
        })
}

fn sorted_by_logical_path(memories: &[ResolvedMemoryDefinition]) -> Vec<&ResolvedMemoryDefinition> {
    let mut sorted: Vec<&ResolvedMemoryDefinition> = memories.iter().collect();
    sorted.sort_by(|a, b| a.logical_path.cmp(&b.logical_path));
    sorted
}

fn report_disabled_memory_slot(slot: &str, resolver: &str) {
    tracing::debug!(slot, resolver, "memory slot is disabled for this operation");
}

/// Runs `attempt` for every item concurrently, never short-circuiting; returns every `Ok` (in
/// input order — [`futures::future::join_all`] preserves order regardless of completion order) or
/// the first `Err` in that same order (`settleMemoryOperations` / `Promise.allSettled` in eve).
///
/// Every call to `attempt` produces the same opaque `Fut` type (it's one closure), so every
/// future is built up front — via a plain `map`, no boxing needed — and driven together by one
/// `join_all`, exactly like eve awaiting an array of promises built by `Array.prototype.map`.
async fn settle_all<T, I, F, Fut>(items: I, attempt: F) -> Result<Vec<T>, MemoryDispatchError>
where
    I: IntoIterator,
    F: Fn(I::Item) -> Fut,
    Fut: std::future::Future<Output = Result<Option<T>, MemoryDispatchError>>,
{
    let futures: Vec<Fut> = items.into_iter().map(attempt).collect();
    let results = futures::future::join_all(futures).await;

    let mut values = Vec::with_capacity(results.len());
    let mut first_error = None;
    for result in results {
        match result {
            Ok(Some(value)) => values.push(value),
            Ok(None) => {}
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(values),
    }
}

/// Resolves the scope, then the namespace, for one memory slot (`resolveMemoryLock` in eve).
/// Returns `None` when a resolver disables the slot for this operation.
async fn resolve_memory_lock(
    ctx: &ContextContainer,
    memory: &ResolvedMemoryDefinition,
    app_root: &str,
    node_id: &str,
    turn: MemoryTurnContext,
    abort: CancelToken,
    channel_kind: Option<String>,
) -> Result<Option<InternalMemoryLock>, MemoryDispatchError> {
    let resolved = build_resolve_context(ctx, Vec::new(), channel_kind)?;
    let scope_context = MemoryScopeContext {
        abort: abort.clone(),
        session_id: resolved.session.id.clone(),
        auth: resolved.session.auth.clone(),
        channel: MemoryScopeChannel {
            kind: resolved.channel.kind.clone(),
            continuation_token: resolved.channel.continuation_token.clone(),
            metadata: resolved.channel.metadata.clone(),
        },
    };
    let scope_value = match &memory.definition.scope {
        MemoryScopeDefinition::Static(value) => Some(MemoryScopeValue::One(value.clone())),
        MemoryScopeDefinition::None => None,
        MemoryScopeDefinition::Resolver(resolve) => resolve(scope_context).await?,
    };
    let Some(scope_value) = scope_value else {
        report_disabled_memory_slot(&memory.slot, "scope");
        return Ok(None);
    };

    let namespace_context = MemoryNamespaceContext {
        app_root: app_root.to_string(),
        node: node_id.to_string(),
        slot: memory.slot.clone(),
    };
    let namespace_value = match &memory.definition.namespace {
        None => Some(default_namespace(&namespace_context)),
        Some(MemoryNamespaceDefinition::Static(value)) => Some(value.clone()),
        Some(MemoryNamespaceDefinition::None) => None,
        Some(MemoryNamespaceDefinition::Resolver(resolve)) => resolve(namespace_context).await?,
    };
    let Some(namespace_value) = namespace_value else {
        report_disabled_memory_slot(&memory.slot, "namespace");
        return Ok(None);
    };

    Ok(Some(create_memory_lock(
        &namespace_value,
        &scope_value,
        &memory.slot,
        turn,
        memory.visibility,
    )?))
}

async fn resolve_locks(
    ctx: &ContextContainer,
    memories: &[&ResolvedMemoryDefinition],
    app_root: &str,
    node_id: &str,
    turn: MemoryTurnContext,
    abort: CancelToken,
    channel_kind: Option<String>,
) -> Result<IndexMap<String, InternalMemoryLock>, MemoryDispatchError> {
    let pairs = settle_all(memories.iter().copied(), |memory| {
        let turn = turn.clone();
        let abort = abort.clone();
        let channel_kind = channel_kind.clone();
        async move {
            let lock =
                resolve_memory_lock(ctx, memory, app_root, node_id, turn, abort, channel_kind)
                    .await?;
            Ok(lock.map(|lock| (memory.slot.clone(), lock)))
        }
    })
    .await?;
    Ok(pairs.into_iter().collect())
}

fn store_turn_memory_locks(
    ctx: &mut ContextContainer,
    locks: &IndexMap<String, InternalMemoryLock>,
) {
    let lean: IndexMap<String, LockedMemorySlot> = locks
        .iter()
        .map(|(slot, lock)| (slot.clone(), lock.slot.clone()))
        .collect();
    ctx.set(&TURN_MEMORY_LOCKS_KEY, lean);
}

/// Rehydrates every slot on [`TURN_MEMORY_LOCKS_KEY`] into an [`InternalMemoryLock`]. Pure and
/// side-effect-free (see [`rehydrate_memory_lock`]), so this is safe to call from dispatchers that
/// only saw the lean projection eve's `ctx.get(TurnMemoryLocksKey) as InternalMemoryLock` cast
/// smuggled through in the same process.
fn read_turn_memory_locks(
    ctx: &ContextContainer,
) -> Result<IndexMap<String, InternalMemoryLock>, MemoryDispatchError> {
    let Some(lean) = ctx.get(&TURN_MEMORY_LOCKS_KEY) else {
        return Ok(IndexMap::new());
    };
    lean.iter()
        .map(|(slot, locked)| Ok((slot.clone(), rehydrate_memory_lock(locked)?)))
        .collect()
}

fn first_locked_turn(locks: &IndexMap<String, InternalMemoryLock>) -> Option<MemoryTurnContext> {
    locks.values().next().map(|lock| lock.slot.turn.clone())
}

fn instrumentation_operation(
    operation_id: String,
    operation_name: InstrumentationMemoryOperationName,
    phase: &'static str,
    slot: &str,
    store_id: &str,
    turn_id: Option<&str>,
) -> InstrumentationMemoryOperation {
    InstrumentationMemoryOperation {
        idempotency_key: operation_id,
        operation_name,
        phase,
        slot: slot.to_string(),
        store_id: store_id.to_string(),
        turn_id: turn_id.map(str::to_string),
    }
}

fn memory_records(messages: &Option<Vec<MemoryRecallMessage>>) -> Vec<InstrumentationMemoryRecord> {
    messages
        .iter()
        .flatten()
        .map(|message| InstrumentationMemoryRecord {
            content: message.content.clone(),
            id: message.id.clone(),
        })
        .collect()
}

/// Asks the provider, and once more when it failed quickly. A recall only reads.
#[allow(clippy::disallowed_methods)] // Runs inside the turn step, not in a workflow body.
async fn recall_with_retry<Fut>(
    abort: &CancelToken,
    recall: impl Fn() -> Fut,
) -> Result<MemoryRecallResult, BoxError>
where
    Fut: std::future::Future<Output = Result<MemoryRecallResult, BoxError>>,
{
    let started = tokio::time::Instant::now();
    let error = match recall().await {
        Ok(recalled) => return Ok(recalled),
        Err(error) => error,
    };
    if abort.is_cancelled() || started.elapsed() > RECALL_RETRY_WITHIN {
        return Err(error);
    }
    tokio::select! {
        biased;
        () = abort.cancelled() => return Err(error),
        () = tokio::time::sleep(RECALL_RETRY_PAUSE) => {}
    }
    tokio::time::timeout(RECALL_RETRY_LIMIT, recall())
        .await
        .unwrap_or(Err(error))
}

/// Runs one `recall` call under instrumentation and validates its result
/// (shared by turn.started and compaction.completed).
///
/// A provider error that a second try does not clear recalls nothing. It does not fail the turn: a
/// failed turn step is not repeated, so the error would end the session. The caller still commits
/// the empty batch, which puts the current scope's lock in place of the previous turn's. An error
/// after the turn was aborted propagates, so a stop stays a stop.
async fn recall_one<Fut>(
    instrumentation: Option<&dyn MemoryInstrumentation>,
    abort: &CancelToken,
    operation: InstrumentationMemoryOperation,
    recall: impl Fn() -> Fut,
) -> Result<Vec<adam_context::memory_state::NormalizedMemoryRecallMessage>, MemoryDispatchError>
where
    Fut: std::future::Future<Output = Result<MemoryRecallResult, BoxError>>,
{
    let (phase, slot) = (operation.phase, &*operation.slot.clone());
    let outcome = instrument_memory_operation(instrumentation, operation, || async move {
        let result = recall_with_retry(abort, recall)
            .await
            .map_err(ProviderRecallError)?;
        let normalized = validate_memory_recall_result(result.as_deref(), slot)?;
        Ok(MemoryInstrumentationResult {
            outcome: MemoryInstrumentationOutcome {
                record_count: Some(normalized.len()),
                output_records: Some(memory_records(&result)),
            },
            value: normalized,
        })
    })
    .await;
    let error = match outcome {
        Ok(normalized) => return Ok(normalized),
        Err(error) => error,
    };
    match error.downcast::<ProviderRecallError>() {
        Ok(failed) if abort.is_cancelled() => Err(failed.0.into()),
        Ok(failed) => {
            tracing::error!(error = %failed, slot, phase, "Memory recall failed; the turn continues without it.");
            Ok(Vec::new())
        }
        Err(error) => Err(error.into()),
    }
}

/// Runs one `capture` call under instrumentation (shared by compaction.requested and
/// turn.completed).
async fn capture_one(
    instrumentation: Option<&dyn MemoryInstrumentation>,
    operation_id: String,
    phase: &'static str,
    slot: &str,
    store_id: &str,
    turn_id: Option<&str>,
    capture: impl std::future::Future<Output = Result<(), BoxError>>,
) -> Result<(), MemoryDispatchError> {
    let operation = instrumentation_operation(
        operation_id,
        InstrumentationMemoryOperationName::UpsertMemory,
        phase,
        slot,
        store_id,
        turn_id,
    );
    instrument_memory_operation(instrumentation, operation, move || async move {
        capture.await?;
        Ok(MemoryInstrumentationResult {
            outcome: MemoryInstrumentationOutcome::default(),
            value: (),
        })
    })
    .await?;
    Ok(())
}

// -------------------------------------------------------------------------------------------
// turn.started
// -------------------------------------------------------------------------------------------

/// Inputs to [`dispatch_memory_turn_started`].
pub struct TurnStartedInput<'a> {
    pub abort: CancelToken,
    pub app_root: &'a str,
    pub ctx: &'a mut ContextContainer,
    pub event: &'a TurnStartedData,
    pub memories: &'a [ResolvedMemoryDefinition],
    pub node_id: &'a str,
    pub channel_kind: Option<String>,
    pub instrumentation: Option<&'a dyn MemoryInstrumentation>,
}

/// `dispatchMemoryTurnStarted`: locks every memory scope against one pre-recall view, recalls each
/// slot, and stages only newly recalled messages and state for
/// [`adam_context::lifecycles::drain_memory_commit`].
/// Returns the empty vector when no preamble was prepared for this turn (a non-authored turn
/// event).
pub async fn dispatch_memory_turn_started(
    input: TurnStartedInput<'_>,
) -> Result<Vec<ModelMessage>, MemoryDispatchError> {
    let TurnStartedInput {
        abort,
        app_root,
        ctx,
        event,
        memories,
        node_id,
        channel_kind,
        instrumentation,
    } = input;

    let Some(prepared) = ctx.get(&PREPARED_MEMORY_PREAMBLE_KEY).cloned() else {
        return Ok(Vec::new());
    };
    let turn = MemoryTurnContext {
        id: event.turn_id.clone(),
        input: prepared.input.clone(),
        sequence: event.sequence,
    };
    let sorted = sorted_by_logical_path(memories);
    let locks = resolve_locks(
        ctx,
        &sorted,
        app_root,
        node_id,
        turn.clone(),
        abort.clone(),
        channel_kind,
    )
    .await?;
    store_turn_memory_locks(ctx, &locks);

    let pre_recall_messages = project_memory_history(&locks, &prepared.history)?;
    let session: Arc<dyn SessionContext> = Arc::new(build_callback_context_from(&*ctx)?);
    let session_id = session.session().id.clone();

    let batches = settle_all(sorted.iter().copied(), |memory| {
        let locks = &locks;
        let session = Arc::clone(&session);
        let session_id = session_id.clone();
        let abort = abort.clone();
        let turn = turn.clone();
        let messages = pre_recall_messages.clone();
        async move {
            let Some(lock) = locks.get(&memory.slot) else {
                return Ok(None);
            };
            let operation_id = memory_operation_id(
                "turn.started",
                event.sequence,
                &session_id,
                &memory.slot,
                Some(&turn.id),
            );
            let recall_abort = abort.clone();
            let context = MemoryTurnStartedContext {
                operation: MemoryOperationContext {
                    session,
                    abort,
                    messages,
                    operation_id: operation_id.clone(),
                    scope: lock.slot.scope.clone(),
                    slot: memory.slot.clone(),
                },
                turn: turn.clone(),
            };
            let provider = Arc::clone(&memory.definition.provider);
            // On the heap: a turn already runs deep in the stack here.
            let messages = Box::pin(recall_one(
                instrumentation,
                &recall_abort,
                instrumentation_operation(
                    operation_id.clone(),
                    InstrumentationMemoryOperationName::SearchMemory,
                    "turn.started",
                    &memory.slot,
                    &lock.slot.scope.key,
                    Some(&turn.id),
                ),
                || {
                    let (provider, context) = (Arc::clone(&provider), context.clone());
                    async move { provider.recall_turn_started(context).await }
                },
            ))
            .await?;
            Ok(Some(MemoryRecallBatch {
                lock: lock.clone(),
                messages,
                operation_id,
            }))
        }
    })
    .await?;

    let committed =
        apply_memory_recall_batches(&batches, &prepared.history, prepared.state.as_ref())?;
    let mut recalled_messages = project_memory_history(&locks, &committed.history)?;
    recalled_messages.extend(prepared.input.iter().cloned());
    let projected_messages = match &prepared.projector {
        Some(projector) => projector(&HistoryViewProjectionInput {
            messages: recalled_messages.clone(),
            state: Some(committed.state.clone()),
        }),
        None => recalled_messages.clone(),
    };
    ctx.set_virtual_context(
        &PENDING_MEMORY_COMMIT_KEY,
        PendingMemoryCommit {
            recalled_messages: committed.recalled_messages,
            state: committed.state,
        },
    );
    Ok(projected_messages)
}

// -------------------------------------------------------------------------------------------
// compaction.requested
// -------------------------------------------------------------------------------------------

/// Inputs to [`dispatch_memory_compaction_requested`].
pub struct CompactionRequestedInput<'a> {
    pub abort: CancelToken,
    pub app_root: &'a str,
    pub ctx: &'a mut ContextContainer,
    pub event: &'a CompactionRequestedData,
    pub memories: &'a [ResolvedMemoryDefinition],
    pub messages: &'a [ModelMessage],
    pub node_id: &'a str,
    pub channel_kind: Option<String>,
    pub instrumentation: Option<&'a dyn MemoryInstrumentation>,
}

async fn resolve_compaction_locks(
    ctx: &mut ContextContainer,
    memories: &[&ResolvedMemoryDefinition],
    app_root: &str,
    node_id: &str,
    event: &CompactionRequestedData,
    abort: CancelToken,
    channel_kind: Option<String>,
) -> Result<IndexMap<String, InternalMemoryLock>, MemoryDispatchError> {
    let existing = read_turn_memory_locks(ctx)?;
    if !event.turn_id.is_empty() && !existing.is_empty() {
        return Ok(existing);
    }
    let synthetic_turn = MemoryTurnContext {
        id: String::new(),
        input: Vec::new(),
        sequence: event.sequence,
    };
    resolve_locks(
        ctx,
        memories,
        app_root,
        node_id,
        synthetic_turn,
        abort,
        channel_kind,
    )
    .await
}

/// `dispatchMemoryCompactionRequested`: gives every memory slot with a `compaction.requested`
/// capture handler a chance to persist before the model call that compacts history runs.
pub async fn dispatch_memory_compaction_requested(
    input: CompactionRequestedInput<'_>,
) -> Result<(), MemoryDispatchError> {
    let CompactionRequestedInput {
        abort,
        app_root,
        ctx,
        event,
        memories,
        messages,
        node_id,
        channel_kind,
        instrumentation,
    } = input;

    let sorted = sorted_by_logical_path(memories);
    let locks = resolve_compaction_locks(
        ctx,
        &sorted,
        app_root,
        node_id,
        event,
        abort.clone(),
        channel_kind,
    )
    .await?;
    store_turn_memory_locks(ctx, &locks);
    let turn = if event.turn_id.is_empty() {
        None
    } else {
        first_locked_turn(&locks)
    };
    let session: Arc<dyn SessionContext> = Arc::new(build_callback_context_from(&*ctx)?);
    let opening = ctx
        .get(&adam_context::keys::PREPARED_MEMORY_COMPACTION_KEY)
        .and_then(|prepared| prepared.opening.clone());

    settle_all(sorted.iter().copied(), |memory| {
        let locks = &locks;
        let session = Arc::clone(&session);
        let opening = opening.clone();
        let abort = abort.clone();
        let turn = turn.clone();
        async move {
            let Some(lock) = locks.get(&memory.slot) else {
                return Ok(None);
            };
            if !memory.definition.provider.has_capture() {
                return Ok(None);
            }
            let operation_id = compaction_operation_id(
                opening.as_ref(),
                MemoryCompactionPhase::Requested,
                node_id,
                memory,
                lock,
                session.as_ref(),
            )
            .await?;
            let context = MemoryCompactionRequestedContext {
                operation: MemoryOperationContext {
                    session,
                    abort,
                    messages: messages.to_vec(),
                    operation_id: operation_id.clone(),
                    scope: lock.slot.scope.clone(),
                    slot: memory.slot.clone(),
                },
                turn: turn.clone(),
                compaction_model_id: event.model_id.clone(),
                usage_input_tokens: event.usage_input_tokens,
            };
            let provider = Arc::clone(&memory.definition.provider);
            capture_one(
                instrumentation,
                operation_id,
                "compaction.requested",
                &memory.slot,
                &lock.slot.scope.key,
                turn.as_ref().map(|t| t.id.as_str()),
                async move { provider.capture_compaction_requested(context).await },
            )
            .await?;
            Ok(Some(()))
        }
    })
    .await?;
    Ok(())
}

// -------------------------------------------------------------------------------------------
// compaction.completed
// -------------------------------------------------------------------------------------------

/// Inputs to [`dispatch_memory_compaction_completed`].
pub struct CompactionCompletedInput<'a> {
    pub node_id: &'a str,
    pub abort: CancelToken,
    pub ctx: &'a mut ContextContainer,
    pub event: &'a CompactionCompletedData,
    pub memories: &'a [ResolvedMemoryDefinition],
    pub messages: &'a [ModelMessage],
    pub instrumentation: Option<&'a dyn MemoryInstrumentation>,
}

/// `dispatchMemoryCompactionCompleted`: recalls every slot with a `compaction.completed` recall
/// handler against the freshly compacted history, and stages the committed history.
pub async fn dispatch_memory_compaction_completed(
    input: CompactionCompletedInput<'_>,
) -> Result<Vec<ModelMessage>, MemoryDispatchError> {
    let CompactionCompletedInput {
        node_id,
        abort,
        ctx,
        event,
        memories,
        messages,
        instrumentation,
    } = input;

    let prepared = ctx
        .get(&adam_context::keys::PREPARED_MEMORY_COMPACTION_KEY)
        .cloned();
    let raw_history = prepared
        .as_ref()
        .map(|p| p.history.clone())
        .unwrap_or_else(|| messages.to_vec());
    let active_locks = read_turn_memory_locks(ctx)?;
    let projected = project_memory_history(&active_locks, &raw_history)?;
    let session: Arc<dyn SessionContext> = Arc::new(build_callback_context_from(&*ctx)?);
    let opening = prepared
        .as_ref()
        .and_then(|prepared| prepared.opening.clone());
    let turn = if event.turn_id.is_empty() {
        None
    } else {
        first_locked_turn(&active_locks)
    };
    let sorted = sorted_by_logical_path(memories);

    let batches = settle_all(sorted.iter().copied(), |memory| {
        let active_locks = &active_locks;
        let session = Arc::clone(&session);
        let opening = opening.clone();
        let abort = abort.clone();
        let turn = turn.clone();
        let messages = projected.clone();
        async move {
            let Some(lock) = active_locks.get(&memory.slot) else {
                return Ok(None);
            };
            if !memory.definition.provider.has_compaction_recall() {
                return Ok(None);
            }
            let operation_id = compaction_operation_id(
                opening.as_ref(),
                MemoryCompactionPhase::Completed,
                node_id,
                memory,
                lock,
                session.as_ref(),
            )
            .await?;
            let recall_abort = abort.clone();
            let context = MemoryCompactionCompletedContext {
                operation: MemoryOperationContext {
                    session,
                    abort,
                    messages,
                    operation_id: operation_id.clone(),
                    scope: lock.slot.scope.clone(),
                    slot: memory.slot.clone(),
                },
                turn: turn.clone(),
                compaction_model_id: event.model_id.clone(),
            };
            let provider = Arc::clone(&memory.definition.provider);
            // On the heap: a turn already runs deep in the stack here.
            let recalled = Box::pin(recall_one(
                instrumentation,
                &recall_abort,
                instrumentation_operation(
                    operation_id.clone(),
                    InstrumentationMemoryOperationName::SearchMemory,
                    "compaction.completed",
                    &memory.slot,
                    &lock.slot.scope.key,
                    turn.as_ref().map(|t| t.id.as_str()),
                ),
                || {
                    let (provider, context) = (Arc::clone(&provider), context.clone());
                    async move { provider.recall_compaction_completed(context).await }
                },
            ))
            .await?;
            Ok(Some(MemoryRecallBatch {
                lock: lock.clone(),
                messages: recalled,
                operation_id,
            }))
        }
    })
    .await?;

    let committed = apply_memory_recall_batches(
        &batches,
        &raw_history,
        prepared.and_then(|p| p.state).as_ref(),
    )?;
    let projected_messages = project_memory_history(&active_locks, &committed.history)?;
    ctx.set_virtual_context(
        &PENDING_MEMORY_COMMIT_KEY,
        PendingMemoryCommit {
            recalled_messages: committed.recalled_messages,
            state: committed.state,
        },
    );
    ctx.delete(&adam_context::keys::PREPARED_MEMORY_COMPACTION_KEY);
    Ok(projected_messages)
}

// -------------------------------------------------------------------------------------------
// turn.completed
// -------------------------------------------------------------------------------------------

/// Inputs to [`dispatch_memory_turn_completed`].
pub struct TurnCompletedInput<'a> {
    pub abort: CancelToken,
    pub ctx: &'a mut ContextContainer,
    pub event: &'a TurnCompletedData,
    pub memories: &'a [ResolvedMemoryDefinition],
    pub messages: &'a [ModelMessage],
    pub instrumentation: Option<&'a dyn MemoryInstrumentation>,
}

/// `dispatchMemoryTurnCompleted`: gives every memory slot with a `turn.completed` capture handler
/// the settled, projected history of the turn that just finished.
pub async fn dispatch_memory_turn_completed(
    input: TurnCompletedInput<'_>,
) -> Result<(), MemoryDispatchError> {
    let TurnCompletedInput {
        abort,
        ctx,
        event,
        memories,
        messages,
        instrumentation,
    } = input;

    let locks = read_turn_memory_locks(ctx)?;
    let projected = project_memory_history(&locks, messages)?;
    let session: Arc<dyn SessionContext> = Arc::new(build_callback_context_from(&*ctx)?);
    let session_id = session.session().id.clone();
    let sorted = sorted_by_logical_path(memories);

    settle_all(sorted.iter().copied(), |memory| {
        let locks = &locks;
        let session = Arc::clone(&session);
        let session_id = session_id.clone();
        let abort = abort.clone();
        let messages = projected.clone();
        async move {
            let Some(lock) = locks.get(&memory.slot) else {
                return Ok(None);
            };
            if !memory.definition.provider.has_capture() {
                return Ok(None);
            }
            let operation_id = memory_operation_id(
                "turn.completed",
                event.sequence,
                &session_id,
                &memory.slot,
                Some(&event.turn_id),
            );
            let context = MemoryTurnCompletedContext {
                operation: MemoryOperationContext {
                    session,
                    abort,
                    messages,
                    operation_id: operation_id.clone(),
                    scope: lock.slot.scope.clone(),
                    slot: memory.slot.clone(),
                },
                turn: lock.slot.turn.clone(),
            };
            let provider = Arc::clone(&memory.definition.provider);
            capture_one(
                instrumentation,
                operation_id,
                "turn.completed",
                &memory.slot,
                &lock.slot.scope.key,
                Some(&lock.slot.turn.id),
                async move { provider.capture_turn_completed(context).await },
            )
            .await?;
            Ok(Some(()))
        }
    })
    .await?;
    Ok(())
}

// -------------------------------------------------------------------------------------------
// memory-event-lifecycle.ts: single dispatch point keyed on the stream event kind
// -------------------------------------------------------------------------------------------

/// The stream event kinds the memory lifecycle observes (`UnstampedMessageStreamEvent` narrowed
/// to the four eve calls out in `dispatchMemoryLifecycleEvent`).
pub enum MemoryLifecycleEvent<'a> {
    TurnStarted(&'a TurnStartedData),
    CompactionRequested(&'a CompactionRequestedData),
    CompactionCompleted(&'a CompactionCompletedData),
    TurnCompleted(&'a TurnCompletedData),
}

/// Inputs to [`dispatch_memory_lifecycle_event`].
pub struct MemoryLifecycleEventInput<'a> {
    pub abort: CancelToken,
    pub app_root: &'a str,
    pub ctx: &'a mut ContextContainer,
    pub event: MemoryLifecycleEvent<'a>,
    pub memories: &'a [ResolvedMemoryDefinition],
    pub messages: Option<&'a [ModelMessage]>,
    pub node_id: &'a str,
    pub channel_kind: Option<String>,
    pub instrumentation: Option<&'a dyn MemoryInstrumentation>,
}

/// `dispatchMemoryLifecycleEvent`: routes one stream event to the matching dispatcher and returns
/// the (possibly unchanged) message history. A `compaction.requested`/`turn.completed` capture
/// failure is logged rather than propagated for `turn.completed` (eve: `log.error(...)`, turn
/// completion must not fail the turn). A provider error during a recall is logged and recalls
/// nothing; every other error propagates.
pub async fn dispatch_memory_lifecycle_event(
    input: MemoryLifecycleEventInput<'_>,
) -> Result<Vec<ModelMessage>, MemoryDispatchError> {
    let messages = input
        .messages
        .map(<[ModelMessage]>::to_vec)
        .unwrap_or_default();
    if input.memories.is_empty() {
        return Ok(messages);
    }

    match input.event {
        MemoryLifecycleEvent::TurnStarted(event) => {
            dispatch_memory_turn_started(TurnStartedInput {
                abort: input.abort,
                app_root: input.app_root,
                ctx: input.ctx,
                event,
                memories: input.memories,
                node_id: input.node_id,
                channel_kind: input.channel_kind,
                instrumentation: input.instrumentation,
            })
            .await
        }
        MemoryLifecycleEvent::CompactionRequested(event) => {
            dispatch_memory_compaction_requested(CompactionRequestedInput {
                abort: input.abort,
                app_root: input.app_root,
                ctx: input.ctx,
                event,
                memories: input.memories,
                messages: &messages,
                node_id: input.node_id,
                channel_kind: input.channel_kind,
                instrumentation: input.instrumentation,
            })
            .await?;
            Ok(messages)
        }
        MemoryLifecycleEvent::CompactionCompleted(event) => {
            dispatch_memory_compaction_completed(CompactionCompletedInput {
                node_id: input.node_id,
                abort: input.abort,
                ctx: input.ctx,
                event,
                memories: input.memories,
                messages: &messages,
                instrumentation: input.instrumentation,
            })
            .await
        }
        MemoryLifecycleEvent::TurnCompleted(event) => {
            if input.messages.is_none() {
                return Ok(messages);
            }
            if let Err(error) = dispatch_memory_turn_completed(TurnCompletedInput {
                abort: input.abort,
                ctx: input.ctx,
                event,
                memories: input.memories,
                messages: &messages,
                instrumentation: input.instrumentation,
            })
            .await
            {
                tracing::error!(%error, "Completed-turn memory capture failed.");
            }
            Ok(messages)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::keys::PreparedMemoryPreamble;
    use adam_context::keys::{AUTH_KEY, STATIC_MODEL_REFERENCE_KEY};
    use adam_context::keys::{SESSION_ID_KEY, SESSION_KEY, Session};
    use adam_context::lifecycles::{
        drain_memory_commit, prepare_memory_compaction, prepare_memory_compaction_with_opening,
        prepare_memory_preamble,
    };
    use adam_definitions::BoxFuture;
    use adam_definitions::memory::{
        MemoryDefinition, MemoryNamespaceDefinition, MemoryScopeDefinition,
    };
    use adam_protocol::{SessionAuth, SessionTurn, UserMessageContent, UserMessageKind};

    fn context() -> ContextContainer {
        let mut ctx = ContextContainer::default();
        ctx.set(&STATIC_MODEL_REFERENCE_KEY, None);
        ctx.set(&AUTH_KEY, None);
        ctx.set(&SESSION_ID_KEY, "session_1".to_string());
        ctx.set(
            &SESSION_KEY,
            Session {
                auth: SessionAuth {
                    current: None,
                    initiator: None,
                },
                parent: None,
                session_id: "session_1".to_string(),
                turn: SessionTurn {
                    id: "turn_0".to_string(),
                    sequence: 0,
                },
            },
        );
        ctx
    }

    fn turn_started_event(sequence: u64) -> TurnStartedData {
        TurnStartedData {
            sequence,
            turn_id: "turn_0".to_string(),
            trace: None,
        }
    }

    /// A `MemoryProvider` whose recall/capture are simple async closures, for exercising the
    /// dispatchers without a real backend (mirrors eve's inline `vi.fn()` test providers).
    struct TestMemoryProvider {
        recall: Arc<dyn Fn() -> MemoryRecallResult + Send + Sync>,
        recall_calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl TestMemoryProvider {
        fn new(recall: impl Fn() -> MemoryRecallResult + Send + Sync + 'static) -> Self {
            Self {
                recall: Arc::new(recall),
                recall_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            }
        }
    }

    impl adam_definitions::memory::MemoryProvider for TestMemoryProvider {
        fn recall_turn_started(
            &self,
            _context: MemoryTurnStartedContext,
        ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
            self.recall_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let result = (self.recall)();
            Box::pin(async move { Ok(result) })
        }
    }

    fn memory(
        slot: &str,
        scope: MemoryScopeDefinition,
        provider: TestMemoryProvider,
    ) -> ResolvedMemoryDefinition {
        ResolvedMemoryDefinition::new(
            format!("memory/{slot}.rs"),
            slot,
            MemoryDefinition {
                description: None,
                namespace: None,
                provider: Arc::new(provider),
                scope,
                visibility: None,
            },
        )
    }

    #[tokio::test]
    async fn ignores_turn_events_that_are_not_an_authored_turn_preamble() {
        let mut ctx = context();
        let event = turn_started_event(0);
        let recall_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls = Arc::clone(&recall_calls);
        let provider = TestMemoryProvider::new(move || {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            None
        });
        let memories = vec![memory(
            "profile",
            MemoryScopeDefinition::Static("user_1".to_string()),
            provider,
        )];

        let projected = dispatch_memory_turn_started(TurnStartedInput {
            abort: CancelToken::new(),
            app_root: "/app",
            ctx: &mut ctx,
            event: &event,
            memories: &memories,
            node_id: "__root__",
            channel_kind: None,
            instrumentation: None,
        })
        .await
        .unwrap();

        assert!(projected.is_empty());
        assert_eq!(recall_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert!(!ctx.has(&TURN_MEMORY_LOCKS_KEY));
    }

    #[tokio::test]
    async fn resolves_scope_before_namespace_and_skips_the_entire_disabled_slot() {
        let mut ctx = context();
        prepare_memory_preamble(
            &mut ctx,
            PreparedMemoryPreamble {
                projector: None,
                history: Vec::new(),
                input: Vec::new(),
                state: None,
            },
        );
        let event = turn_started_event(0);
        let namespace_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let called = Arc::clone(&namespace_called);
        let provider = TestMemoryProvider::new(|| None);
        let mut definition = MemoryDefinition {
            description: None,
            namespace: Some(MemoryNamespaceDefinition::Resolver(Arc::new(move |_ctx| {
                called.store(true, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async { Ok(Some("app".to_string())) })
            }))),
            provider: Arc::new(provider),
            scope: MemoryScopeDefinition::None,
            visibility: None,
        };
        // Disabled scope must short-circuit before the namespace resolver ever runs.
        definition.scope = MemoryScopeDefinition::None;
        let memories = vec![ResolvedMemoryDefinition::new(
            "memory/profile.rs",
            "profile",
            definition,
        )];

        let projected = dispatch_memory_turn_started(TurnStartedInput {
            abort: CancelToken::new(),
            app_root: "/app",
            ctx: &mut ctx,
            event: &event,
            memories: &memories,
            node_id: "__root__",
            channel_kind: None,
            instrumentation: None,
        })
        .await
        .unwrap();

        assert!(!namespace_called.load(std::sync::atomic::Ordering::SeqCst));
        assert!(projected.is_empty());
    }

    #[tokio::test]
    async fn recalls_a_scoped_memory_and_stages_only_new_messages() {
        let mut ctx = context();
        prepare_memory_preamble(
            &mut ctx,
            PreparedMemoryPreamble {
                projector: None,
                history: Vec::new(),
                input: vec![ModelMessage::user_text("hello")],
                state: None,
            },
        );
        let event = turn_started_event(0);
        let provider = TestMemoryProvider::new(|| {
            Some(vec![adam_definitions::memory::MemoryRecallMessage {
                content: "The user prefers dark mode.".to_string(),
                id: Some("preference".to_string()),
            }])
        });
        let memories = vec![memory(
            "profile",
            MemoryScopeDefinition::Static("user_1".to_string()),
            provider,
        )];

        let projected = dispatch_memory_turn_started(TurnStartedInput {
            abort: CancelToken::new(),
            app_root: "/app",
            ctx: &mut ctx,
            event: &event,
            memories: &memories,
            node_id: "__root__",
            channel_kind: None,
            instrumentation: None,
        })
        .await
        .unwrap();

        // recalled memory, then the turn's own input message
        assert_eq!(projected.len(), 2);
        let ModelMessage::User {
            content: UserMessageContent::Text(text),
            kind,
            metadata,
            ..
        } = &projected[0]
        else {
            panic!("expected a recalled user message");
        };
        assert_eq!(text, "The user prefers dark mode.");
        assert_eq!(*kind, Some(UserMessageKind::MemoryLoad));
        assert!(
            metadata.is_none(),
            "private recall provenance must not enter the provider prompt"
        );

        let commit = ctx.get(&PENDING_MEMORY_COMMIT_KEY).cloned().unwrap();
        let [
            ModelMessage::User {
                content,
                kind,
                metadata: Some(metadata),
                ..
            },
        ] = commit.recalled_messages.as_slice()
        else {
            panic!("the commit must contain only the new recall, with its private provenance");
        };
        assert_eq!(
            *content,
            UserMessageContent::Text("The user prefers dark mode.".into())
        );
        assert_eq!(*kind, Some(UserMessageKind::MemoryLoad));
        assert_eq!(metadata["eve.memory"]["slot"], serde_json::json!("profile"));
        assert_eq!(
            metadata["eve.memory"]["operationId"],
            serde_json::json!("eve-memory-operation-v1:session_1:0:turn_0:turn.started:profile")
        );
        assert!(ctx.has(&TURN_MEMORY_LOCKS_KEY));
    }

    #[tokio::test]
    async fn compaction_completed_recalls_against_the_prepared_history_and_clears_it() {
        let mut ctx = context();
        prepare_memory_compaction(&mut ctx, Vec::new(), None);
        let provider = TestMemoryProvider::new(|| None);
        let memories = vec![memory(
            "profile",
            MemoryScopeDefinition::Static("user_1".to_string()),
            provider,
        )];
        // An active slot with neither optional callback needs no native capability.
        let requested = CompactionRequestedData {
            model_id: "mock/model".to_string(),
            sequence: 0,
            session_id: "session_1".to_string(),
            turn_id: String::new(),
            usage_input_tokens: None,
        };
        dispatch_memory_compaction_requested(CompactionRequestedInput {
            abort: CancelToken::new(),
            app_root: "/app",
            ctx: &mut ctx,
            event: &requested,
            memories: &memories,
            messages: &[],
            node_id: "__root__",
            channel_kind: None,
            instrumentation: None,
        })
        .await
        .unwrap();
        assert!(ctx.has(&TURN_MEMORY_LOCKS_KEY));
        let event = CompactionCompletedData {
            model_id: "mock/model".to_string(),
            sequence: 0,
            session_id: "session_1".to_string(),
            turn_id: String::new(),
        };

        let projected = dispatch_memory_compaction_completed(CompactionCompletedInput {
            node_id: "__root__",
            abort: CancelToken::new(),
            ctx: &mut ctx,
            event: &event,
            memories: &memories,
            messages: &[],
            instrumentation: None,
        })
        .await
        .unwrap();

        assert!(projected.is_empty());
        assert!(!ctx.has(&adam_context::keys::PREPARED_MEMORY_COMPACTION_KEY));
    }

    // Dispatcher-only capability: real native acceptance/lease fencing is covered by Session
    // fixtures. This records the exact targets forwarded by the dispatcher, not fake receipts.
    struct DispatchOpening {
        targets: Arc<parking_lot::Mutex<Vec<MemoryCompactionTarget>>>,
    }

    impl adam_context::keys::MemoryCompactionOpening for DispatchOpening {
        fn id(&self) -> &str {
            "dispatcher-test-opening"
        }

        fn operation_id(
            &self,
            target: MemoryCompactionTarget,
        ) -> BoxFuture<'_, Result<String, BoxError>> {
            let id = format!("{}:{}:{}", self.id(), target.phase.as_str(), target.slot);
            self.targets.lock().push(target);
            Box::pin(async move { Ok(id) })
        }
    }

    /// A `MemoryProvider` recording `compaction.requested`/`compaction.completed` phase order
    /// and the compaction fields each phase receives, for
    /// `captures_before_compaction_and_recalls_again_after_the_checkpoint` below.
    struct CompactionProvider {
        phases: Arc<parking_lot::Mutex<Vec<String>>>,
    }

    impl adam_definitions::memory::MemoryProvider for CompactionProvider {
        fn recall_turn_started(
            &self,
            _context: MemoryTurnStartedContext,
        ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
            Box::pin(async {
                Ok(Some(vec![adam_definitions::memory::MemoryRecallMessage {
                    content: "old profile".to_string(),
                    id: Some("profile".to_string()),
                }]))
            })
        }

        fn capture_compaction_requested(
            &self,
            context: MemoryCompactionRequestedContext,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            self.phases.lock().push("compaction.requested".to_string());
            assert_eq!(context.compaction_model_id, "openai/test");
            assert_eq!(context.usage_input_tokens, Some(100));
            assert_eq!(
                context.operation.operation_id,
                "dispatcher-test-opening:compaction.requested:profile"
            );
            Box::pin(async { Ok(()) })
        }

        fn recall_compaction_completed(
            &self,
            context: MemoryCompactionCompletedContext,
        ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
            self.phases.lock().push("compaction.completed".to_string());
            assert_eq!(context.compaction_model_id, "openai/test");
            assert_eq!(
                context.operation.operation_id,
                "dispatcher-test-opening:compaction.completed:profile"
            );
            Box::pin(async {
                Ok(Some(vec![adam_definitions::memory::MemoryRecallMessage {
                    content: "new profile".to_string(),
                    id: Some("profile".to_string()),
                }]))
            })
        }

        fn has_capture(&self) -> bool {
            true
        }

        fn has_compaction_recall(&self) -> bool {
            true
        }
    }

    #[tokio::test]
    async fn unbound_or_serialized_compaction_cannot_invoke_memory_callbacks() {
        use adam_context::keys::{PREPARED_MEMORY_COMPACTION_KEY, PreparedMemoryCompaction};

        for serialized in [
            None,
            Some(serde_json::json!({
                "history": [],
                "opening": {"id": "forged-native-opening", "ordinal": 0}
            })),
        ] {
            let mut ctx = context();
            if let Some(value) = serialized {
                let prepared: PreparedMemoryCompaction = serde_json::from_value(value).unwrap();
                assert!(prepared.opening.is_none());
                ctx.set_virtual_context(&PREPARED_MEMORY_COMPACTION_KEY, prepared);
            }
            let phases = Arc::new(parking_lot::Mutex::new(Vec::new()));
            let memories = vec![ResolvedMemoryDefinition::new(
                "memory/profile.rs",
                "profile",
                MemoryDefinition {
                    description: None,
                    namespace: None,
                    provider: Arc::new(CompactionProvider {
                        phases: Arc::clone(&phases),
                    }),
                    scope: MemoryScopeDefinition::Static("user_1".into()),
                    visibility: None,
                },
            )];
            let requested = CompactionRequestedData {
                model_id: "openai/test".into(),
                sequence: 0,
                session_id: "session_1".into(),
                turn_id: String::new(),
                usage_input_tokens: Some(100),
            };
            let error = dispatch_memory_compaction_requested(CompactionRequestedInput {
                abort: CancelToken::new(),
                app_root: "/app",
                ctx: &mut ctx,
                event: &requested,
                memories: &memories,
                messages: &[],
                node_id: "__root__",
                channel_kind: None,
                instrumentation: None,
            })
            .await
            .unwrap_err();
            assert!(matches!(error, MemoryDispatchError::CompactionOpening(_)));
            let completed = CompactionCompletedData {
                model_id: "openai/test".into(),
                sequence: 0,
                session_id: "session_1".into(),
                turn_id: String::new(),
            };
            let error = dispatch_memory_compaction_completed(CompactionCompletedInput {
                node_id: "__root__",
                abort: CancelToken::new(),
                ctx: &mut ctx,
                event: &completed,
                memories: &memories,
                messages: &[],
                instrumentation: None,
            })
            .await
            .unwrap_err();
            assert!(matches!(error, MemoryDispatchError::CompactionOpening(_)));
            assert!(phases.lock().is_empty());
        }
    }

    #[test]
    fn prepared_compaction_serialization_drops_live_authority() {
        let prepared = adam_context::keys::PreparedMemoryCompaction {
            history: vec![ModelMessage::user_text("history")],
            state: None,
            opening: Some(MemoryCompactionIdentity::new(Arc::new(DispatchOpening {
                targets: Arc::new(parking_lot::Mutex::new(Vec::new())),
            }))),
        };
        let encoded = serde_json::to_value(&prepared).unwrap();
        assert!(encoded.get("opening").is_none());
        let decoded: adam_context::keys::PreparedMemoryCompaction =
            serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded.history, prepared.history);
        assert!(decoded.opening.is_none());
    }

    /// eve's `context/memory-lifecycle.test.ts`, "captures before compaction and recalls again
    /// after the checkpoint": the `compaction.requested` capture and `compaction.completed`
    /// recall run in order, each sees the compaction's model id and (for the request) its input
    /// token usage, and the new recall replaces the prior record in the model-visible
    /// projection while the owner's committed history remains append-only.
    #[tokio::test]
    async fn captures_before_compaction_and_recalls_again_after_the_checkpoint() {
        let mut ctx = context();
        let principal: adam_protocol::SessionAuthContext =
            serde_json::from_value(serde_json::json!({
                "authenticator": "test", "principalId": "alice", "principalType": "user",
                "attributes": {}
            }))
            .unwrap();
        ctx.update(&SESSION_KEY, |session| {
            let mut session = session.unwrap().clone();
            session.auth.current = Some(principal.clone());
            session
        });
        prepare_memory_preamble(
            &mut ctx,
            PreparedMemoryPreamble {
                projector: None,
                history: vec![ModelMessage::user_text("ordinary")],
                input: Vec::new(),
                state: None,
            },
        );
        let phases = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let memories = vec![ResolvedMemoryDefinition::new(
            "memory/profile.rs".to_string(),
            "profile",
            MemoryDefinition {
                description: None,
                namespace: None,
                provider: Arc::new(CompactionProvider {
                    phases: Arc::clone(&phases),
                }),
                scope: MemoryScopeDefinition::Static("user_1".to_string()),
                visibility: None,
            },
        )];

        dispatch_memory_turn_started(TurnStartedInput {
            abort: CancelToken::new(),
            app_root: "/app",
            ctx: &mut ctx,
            event: &turn_started_event(0),
            memories: &memories,
            node_id: "__root__",
            channel_kind: None,
            instrumentation: None,
        })
        .await
        .unwrap();
        let after_turn_started = drain_memory_commit(&mut ctx).unwrap();
        assert!(
            after_turn_started
                .recalled_messages
                .iter()
                .filter_map(memory_text)
                .any(|text| text == "old profile")
        );

        let mut recalled_history = vec![ModelMessage::user_text("ordinary")];
        recalled_history.extend(after_turn_started.recalled_messages.iter().cloned());
        let targets = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let opening = MemoryCompactionIdentity::new(Arc::new(DispatchOpening {
            targets: Arc::clone(&targets),
        }));
        prepare_memory_compaction_with_opening(
            &mut ctx,
            recalled_history.clone(),
            Some(after_turn_started.state.clone()),
            Some(opening.clone()),
        );
        let requested = CompactionRequestedData {
            model_id: "openai/test".to_string(),
            sequence: 0,
            session_id: "session_1".to_string(),
            turn_id: "turn_0".to_string(),
            usage_input_tokens: Some(100),
        };
        dispatch_memory_compaction_requested(CompactionRequestedInput {
            abort: CancelToken::new(),
            app_root: "/app",
            ctx: &mut ctx,
            event: &requested,
            memories: &memories,
            messages: &[ModelMessage::user_text("ordinary")],
            node_id: "__root__",
            channel_kind: None,
            instrumentation: None,
        })
        .await
        .unwrap();

        prepare_memory_compaction_with_opening(
            &mut ctx,
            recalled_history,
            Some(after_turn_started.state),
            Some(opening),
        );
        let completed = CompactionCompletedData {
            model_id: "openai/test".to_string(),
            sequence: 0,
            session_id: "session_1".to_string(),
            turn_id: "turn_0".to_string(),
        };
        let projected = dispatch_memory_compaction_completed(CompactionCompletedInput {
            node_id: "__root__",
            abort: CancelToken::new(),
            ctx: &mut ctx,
            event: &completed,
            memories: &memories,
            messages: &[],
            instrumentation: None,
        })
        .await
        .unwrap();

        assert_eq!(
            *phases.lock(),
            vec![
                "compaction.requested".to_string(),
                "compaction.completed".to_string()
            ]
        );
        let targets = targets.lock();
        assert_eq!(targets.len(), 2);
        assert_eq!(targets[0].phase, MemoryCompactionPhase::Requested);
        assert_eq!(targets[1].phase, MemoryCompactionPhase::Completed);
        for target in targets.iter() {
            assert_eq!(target.node_id, "__root__");
            assert_eq!(target.logical_path, "memory/profile.rs");
            assert_eq!(target.slot, "profile");
            assert_eq!(target.principal.as_ref(), Some(&principal));
        }
        assert_eq!(targets[0].namespace_key, targets[1].namespace_key);
        assert_eq!(targets[0].scope_key, targets[1].scope_key);
        assert_eq!(targets[0].scope, targets[1].scope);
        drop(targets);
        // The compaction-completed recall supersedes the turn-started recall's keyed record in
        // the projected (rendered) output: "old profile" is gone, only "new profile" shows.
        assert!(
            projected
                .iter()
                .filter_map(memory_text)
                .any(|text| text == "new profile")
        );
        assert!(
            !projected
                .iter()
                .filter_map(memory_text)
                .any(|text| text == "old profile")
        );
        assert!(!ctx.has(&adam_context::keys::PREPARED_MEMORY_COMPACTION_KEY));

        // This commit owns only the new compaction recall. Its consumer appends it to
        // the prepared history; prior turn recalls are never re-staged as new messages.
        let after_compaction = drain_memory_commit(&mut ctx).unwrap();
        assert_eq!(after_compaction.recalled_messages.len(), 1);
        assert!(
            after_compaction
                .recalled_messages
                .iter()
                .filter_map(memory_text)
                .any(|text| text == "new profile")
        );
        assert!(
            !after_compaction
                .recalled_messages
                .iter()
                .filter_map(memory_text)
                .any(|text| text == "old profile")
        );
    }

    /// A `MemoryProvider` whose `capture` either records a call or fails, for exercising
    /// concurrent, non-short-circuiting settlement (`settle_all`).
    struct CaptureMemoryProvider {
        calls: Arc<std::sync::atomic::AtomicUsize>,
        fail: bool,
    }

    impl adam_definitions::memory::MemoryProvider for CaptureMemoryProvider {
        fn recall_turn_started(
            &self,
            _context: MemoryTurnStartedContext,
        ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
            Box::pin(async { Ok(None) })
        }

        fn capture_turn_completed(
            &self,
            _context: MemoryTurnCompletedContext,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let fail = self.fail;
            Box::pin(async move {
                if fail {
                    Err("capture failed".into())
                } else {
                    Ok(())
                }
            })
        }

        fn has_capture(&self) -> bool {
            true
        }
    }

    fn capture_memory(
        slot: &str,
        calls: Arc<std::sync::atomic::AtomicUsize>,
        fail: bool,
    ) -> ResolvedMemoryDefinition {
        ResolvedMemoryDefinition::new(
            format!("memory/{slot}.rs"),
            slot,
            MemoryDefinition {
                description: None,
                namespace: None,
                provider: Arc::new(CaptureMemoryProvider { calls, fail }),
                scope: MemoryScopeDefinition::Static("user_1".to_string()),
                visibility: None,
            },
        )
    }

    #[tokio::test]
    async fn turn_completed_settles_every_capture_concurrently_when_one_fails() {
        let mut ctx = context();
        prepare_memory_preamble(
            &mut ctx,
            PreparedMemoryPreamble {
                projector: None,
                history: Vec::new(),
                input: Vec::new(),
                state: None,
            },
        );
        let alpha_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let bravo_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        // "alpha" sorts before "bravo" in logical_path order and fails; "bravo" must still be
        // captured even though it comes after the failure in that order (eve: Promise.allSettled
        // never lets one rejection skip another operation).
        let memories = vec![
            capture_memory("alpha", Arc::clone(&alpha_calls), true),
            capture_memory("bravo", Arc::clone(&bravo_calls), false),
        ];

        // Populate TURN_MEMORY_LOCKS_KEY via a turn.started pass first (turn.completed reads it).
        dispatch_memory_turn_started(TurnStartedInput {
            abort: CancelToken::new(),
            app_root: "/app",
            ctx: &mut ctx,
            event: &turn_started_event(0),
            memories: &memories,
            node_id: "__root__",
            channel_kind: None,
            instrumentation: None,
        })
        .await
        .unwrap();

        let event = TurnCompletedData {
            sequence: 0,
            turn_id: "turn_0".to_string(),
        };
        let result = dispatch_memory_turn_completed(TurnCompletedInput {
            abort: CancelToken::new(),
            ctx: &mut ctx,
            event: &event,
            memories: &memories,
            messages: &[],
            instrumentation: None,
        })
        .await;

        assert!(result.is_err(), "alpha's capture failure must surface");
        assert_eq!(alpha_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(
            bravo_calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "bravo must still be captured even though alpha (earlier in logical_path order) failed"
        );
    }

    // ---- eve `context/memory-lifecycle.test.ts`, remaining cases ----

    /// Records `scope` / `namespace` / `recall` calls per slot into one shared event log.
    struct OrderedProvider {
        slot: &'static str,
        events: Arc<parking_lot::Mutex<Vec<String>>>,
    }

    impl adam_definitions::memory::MemoryProvider for OrderedProvider {
        fn recall_turn_started(
            &self,
            _context: MemoryTurnStartedContext,
        ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
            self.events.lock().push(format!("{}:recall", self.slot));
            let slot = self.slot;
            Box::pin(async move {
                Ok(Some(vec![adam_definitions::memory::MemoryRecallMessage {
                    content: format!("{slot} memory"),
                    id: Some("item".to_string()),
                }]))
            })
        }
    }

    fn ordered_memory(
        slot: &'static str,
        events: &Arc<parking_lot::Mutex<Vec<String>>>,
    ) -> ResolvedMemoryDefinition {
        let scope_events = Arc::clone(events);
        let namespace_events = Arc::clone(events);
        ResolvedMemoryDefinition::new(
            format!("memory/{slot}.rs"),
            slot,
            MemoryDefinition {
                description: None,
                namespace: Some(MemoryNamespaceDefinition::Resolver(Arc::new(move |_ctx| {
                    namespace_events.lock().push(format!("{slot}:namespace"));
                    Box::pin(async { Ok(Some("app".to_string())) })
                }))),
                provider: Arc::new(OrderedProvider {
                    slot,
                    events: Arc::clone(events),
                }),
                scope: MemoryScopeDefinition::Resolver(Arc::new(move |_ctx| {
                    scope_events.lock().push(format!("{slot}:scope"));
                    Box::pin(async {
                        Ok(Some(adam_definitions::memory::MemoryScopeValue::One(
                            "user_1".to_string(),
                        )))
                    })
                })),
                visibility: None,
            },
        )
    }

    fn memory_text(message: &ModelMessage) -> Option<&str> {
        match message {
            ModelMessage::User {
                content: UserMessageContent::Text(text),
                kind: Some(UserMessageKind::MemoryLoad),
                ..
            } => Some(text.as_str()),
            _ => None,
        }
    }

    #[tokio::test]
    async fn locks_every_scope_before_recalling_slots_against_one_pre_recall_view() {
        let mut ctx = context();
        let events = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let memories = vec![
            ordered_memory("bravo", &events),
            ordered_memory("alpha", &events),
        ];
        prepare_memory_preamble(
            &mut ctx,
            PreparedMemoryPreamble {
                projector: None,
                history: Vec::new(),
                input: vec![ModelMessage::user_text("current")],
                state: None,
            },
        );
        let event = turn_started_event(0);
        let projected = dispatch_memory_turn_started(TurnStartedInput {
            abort: CancelToken::new(),
            app_root: "/app",
            ctx: &mut ctx,
            event: &event,
            memories: &memories,
            node_id: "__root__",
            channel_kind: None,
            instrumentation: None,
        })
        .await
        .unwrap();

        let events = events.lock().clone();
        let index = |name: &str| events.iter().position(|event| event == name).unwrap();
        assert!(
            index("alpha:recall") > index("bravo:namespace"),
            "{events:?}"
        );
        assert!(
            index("bravo:recall") > index("alpha:namespace"),
            "{events:?}"
        );
        let recalled: Vec<&str> = projected.iter().filter_map(memory_text).collect();
        assert_eq!(recalled, vec!["alpha memory", "bravo memory"]);
        assert!(ctx.get(&PENDING_MEMORY_COMMIT_KEY).is_some());
    }

    #[tokio::test]
    async fn commits_no_slot_when_one_turn_wide_recall_batch_is_invalid() {
        let mut ctx = context();
        prepare_memory_preamble(
            &mut ctx,
            PreparedMemoryPreamble {
                projector: None,
                history: Vec::new(),
                input: Vec::new(),
                state: None,
            },
        );
        let valid_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let invalid_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (valid, invalid) = (Arc::clone(&valid_calls), Arc::clone(&invalid_calls));
        let memories = vec![
            memory(
                "alpha",
                MemoryScopeDefinition::Static("user_1".to_string()),
                TestMemoryProvider::new(move || {
                    valid.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Some(vec![adam_definitions::memory::MemoryRecallMessage {
                        content: "valid".to_string(),
                        id: None,
                    }])
                }),
            ),
            memory(
                "bravo",
                MemoryScopeDefinition::Static("user_1".to_string()),
                TestMemoryProvider::new(move || {
                    invalid.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Some(vec![adam_definitions::memory::MemoryRecallMessage {
                        content: "   ".to_string(),
                        id: None,
                    }])
                }),
            ),
        ];
        let event = turn_started_event(0);
        let error = dispatch_memory_turn_started(TurnStartedInput {
            abort: CancelToken::new(),
            app_root: "/app",
            ctx: &mut ctx,
            event: &event,
            memories: &memories,
            node_id: "__root__",
            channel_kind: None,
            instrumentation: None,
        })
        .await
        .unwrap_err();

        assert!(
            error.to_string().contains("content must be non-blank"),
            "{error}"
        );
        assert_eq!(valid_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(invalid_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(ctx.get(&PENDING_MEMORY_COMMIT_KEY).is_none());
    }

    /// Records every `started`/`completed` call; `failed` is unused by these cases.
    #[derive(Default)]
    struct RecordingInstrumentation {
        operations: parking_lot::Mutex<Vec<InstrumentationMemoryOperation>>,
        outcomes: parking_lot::Mutex<Vec<MemoryInstrumentationOutcome>>,
    }

    #[async_trait::async_trait]
    impl MemoryInstrumentation for RecordingInstrumentation {
        async fn started(&self, operation: &InstrumentationMemoryOperation) {
            self.operations.lock().push(operation.clone());
        }
        async fn completed(
            &self,
            _operation: &InstrumentationMemoryOperation,
            outcome: &MemoryInstrumentationOutcome,
        ) {
            self.outcomes.lock().push(outcome.clone());
        }
        async fn failed(&self, _operation: &InstrumentationMemoryOperation, _error: &str) {}
    }

    /// "instruments recalls as memory searches with validated result records"
    #[tokio::test]
    async fn instruments_recalls_as_memory_searches_with_validated_result_records() {
        let mut ctx = context();
        prepare_memory_preamble(
            &mut ctx,
            PreparedMemoryPreamble {
                projector: None,
                history: Vec::new(),
                input: Vec::new(),
                state: None,
            },
        );
        let instrumentation = RecordingInstrumentation::default();
        let provider = TestMemoryProvider::new(|| {
            Some(vec![adam_definitions::memory::MemoryRecallMessage {
                content: "The user prefers dark mode.".to_string(),
                id: Some("preference".to_string()),
            }])
        });
        let memories = vec![memory(
            "profile",
            MemoryScopeDefinition::Static("user_1".to_string()),
            provider,
        )];
        let event = turn_started_event(0);

        dispatch_memory_turn_started(TurnStartedInput {
            abort: CancelToken::new(),
            app_root: "/app",
            ctx: &mut ctx,
            event: &event,
            memories: &memories,
            node_id: "__root__",
            channel_kind: None,
            instrumentation: Some(&instrumentation),
        })
        .await
        .unwrap();

        let operations = instrumentation.operations.lock();
        assert_eq!(operations.len(), 1);
        assert_eq!(
            operations[0],
            InstrumentationMemoryOperation {
                idempotency_key: "eve-memory-operation-v1:session_1:0:turn_0:turn.started:profile"
                    .to_string(),
                operation_name: InstrumentationMemoryOperationName::SearchMemory,
                phase: "turn.started",
                slot: "profile".to_string(),
                store_id: operations[0].store_id.clone(),
                turn_id: Some("turn_0".to_string()),
            }
        );
        assert!(
            operations[0].store_id.starts_with("memscope1_"),
            "{}",
            operations[0].store_id
        );

        let outcomes = instrumentation.outcomes.lock();
        assert_eq!(
            *outcomes,
            vec![MemoryInstrumentationOutcome {
                record_count: Some(1),
                output_records: Some(vec![InstrumentationMemoryRecord {
                    content: "The user prefers dark mode.".to_string(),
                    id: Some("preference".to_string()),
                }]),
            }]
        );
    }

    type CapturedTurnCompletion = (Vec<ModelMessage>, String);

    /// A provider that recalls one fixed record and captures every `turn.completed` call's
    /// projected messages and operation id.
    struct RecallThenCaptureProvider {
        captured: Arc<parking_lot::Mutex<Vec<CapturedTurnCompletion>>>,
    }

    impl adam_definitions::memory::MemoryProvider for RecallThenCaptureProvider {
        fn recall_turn_started(
            &self,
            _context: MemoryTurnStartedContext,
        ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
            Box::pin(async {
                Ok(Some(vec![adam_definitions::memory::MemoryRecallMessage {
                    content: "remembered".to_string(),
                    id: Some("profile".to_string()),
                }]))
            })
        }
        fn capture_turn_completed(
            &self,
            context: MemoryTurnCompletedContext,
        ) -> BoxFuture<'_, Result<(), BoxError>> {
            self.captured
                .lock()
                .push((context.operation.messages, context.operation.operation_id));
            Box::pin(async { Ok(()) })
        }
        fn has_capture(&self) -> bool {
            true
        }
    }

    /// "captures only the settled projected history for a successful turn"
    #[tokio::test]
    async fn captures_only_the_settled_projected_history_for_a_successful_turn() {
        let mut ctx = context();
        let captured = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let memories = vec![ResolvedMemoryDefinition::new(
            "memory/profile.rs",
            "profile",
            MemoryDefinition {
                description: None,
                namespace: None,
                provider: Arc::new(RecallThenCaptureProvider {
                    captured: Arc::clone(&captured),
                }),
                scope: MemoryScopeDefinition::Static("user_1".to_string()),
                visibility: None,
            },
        )];
        prepare_memory_preamble(
            &mut ctx,
            PreparedMemoryPreamble {
                projector: None,
                history: Vec::new(),
                input: vec![ModelMessage::user_text("hello")],
                state: None,
            },
        );
        let started = turn_started_event(0);
        dispatch_memory_turn_started(TurnStartedInput {
            abort: CancelToken::new(),
            app_root: "/app",
            ctx: &mut ctx,
            event: &started,
            memories: &memories,
            node_id: "__root__",
            channel_kind: None,
            instrumentation: None,
        })
        .await
        .unwrap();

        let commit = adam_context::lifecycles::drain_memory_commit(&mut ctx).unwrap();
        let mut settled = commit.recalled_messages;
        settled.push(ModelMessage::user_text("hello"));
        settled.push(ModelMessage::assistant_text("hi"));

        let completed = TurnCompletedData {
            sequence: 0,
            turn_id: "turn_0".to_string(),
        };
        dispatch_memory_turn_completed(TurnCompletedInput {
            abort: CancelToken::new(),
            ctx: &mut ctx,
            event: &completed,
            memories: &memories,
            messages: &settled,
            instrumentation: None,
        })
        .await
        .unwrap();

        // `MemoryTurnCompletedContext`/`MemoryOperationContext` have no `phase` or `compaction`
        // field to begin with, unlike eve's plain capture-context object.
        let captured = captured.lock();
        assert_eq!(captured.len(), 1);
        let (messages, operation_id) = &captured[0];
        assert_eq!(
            *operation_id,
            "eve-memory-operation-v1:session_1:0:turn_0:turn.completed:profile"
        );
        assert_eq!(
            *messages,
            vec![
                ModelMessage::user_with_kind(
                    UserMessageKind::MemoryLoad,
                    UserMessageContent::Text("remembered".to_string()),
                    None,
                ),
                ModelMessage::user_text("hello"),
                ModelMessage::assistant_text("hi"),
            ]
        );
        let serialized = serde_json::to_string(messages).unwrap();
        assert!(!serialized.contains("eve.memory"), "{serialized}");
    }
}
