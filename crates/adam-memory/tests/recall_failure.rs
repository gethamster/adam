//! A memory provider that fails must not end the session: the recall is tried once more when it
//! failed quickly, and then the turn goes on without recalled memory. The clock is paused, so
//! every expected wait is exact.
// The scripted delays run on the paused test clock.
#![allow(clippy::disallowed_methods)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use adam_context::ContextContainer;
use adam_context::keys::{
    AUTH_KEY, MemoryCompactionIdentity, MemoryCompactionOpening, MemoryCompactionTarget,
    PendingMemoryCommit, PreparedMemoryPreamble, SESSION_ID_KEY, SESSION_KEY,
    STATIC_MODEL_REFERENCE_KEY, Session,
};
use adam_context::lifecycles::{
    drain_memory_commit, prepare_memory_compaction_with_opening, prepare_memory_preamble,
};
use adam_context::memory_state::project_memory_history_from_session_state;
use adam_definitions::context::CancelToken;
use adam_definitions::memory::{
    MemoryCompactionCompletedContext, MemoryDefinition, MemoryProvider, MemoryRecallMessage,
    MemoryRecallResult, MemoryScopeDefinition, MemoryTurnStartedContext, MemoryVisibility,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_memory::ResolvedMemoryDefinition;
use adam_memory::dispatch::{
    CompactionCompletedInput, MemoryDispatchError, TurnStartedInput,
    dispatch_memory_compaction_completed, dispatch_memory_turn_started,
};
use adam_protocol::{
    CompactionCompletedData, ModelMessage, SessionAuth, SessionTurn, TurnStartedData,
};

/// One answer of the provider: how long it takes, then a recalled line or an error.
type Answer = (Duration, Result<&'static str, &'static str>);

const AT_ONCE: Duration = Duration::ZERO;
/// Longer than any provider here is given: it stands for an owner that never answers.
const NEVER: Duration = Duration::from_secs(3600);

struct ScriptedProvider {
    answers: Vec<Answer>,
    calls: AtomicUsize,
}

impl ScriptedProvider {
    fn new(answers: &[Answer]) -> Arc<Self> {
        Arc::new(Self {
            answers: answers.to_vec(),
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn answer(&self) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let (delay, answer) = self.answers[call];
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            let content = answer.map_err(BoxError::from)?.to_string();
            Ok(Some(vec![MemoryRecallMessage { id: None, content }]))
        })
    }
}

impl MemoryProvider for ScriptedProvider {
    fn recall_turn_started(
        &self,
        _context: MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        self.answer()
    }

    fn recall_compaction_completed(
        &self,
        _context: MemoryCompactionCompletedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        self.answer()
    }

    fn has_compaction_recall(&self) -> bool {
        true
    }
}

struct Opening;

impl MemoryCompactionOpening for Opening {
    fn id(&self) -> &str {
        "recall-failure-opening"
    }

    fn operation_id(
        &self,
        target: MemoryCompactionTarget,
    ) -> BoxFuture<'_, Result<String, BoxError>> {
        Box::pin(async move { Ok(format!("{}:{}", target.phase.as_str(), target.slot)) })
    }
}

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

fn memory(provider: Arc<ScriptedProvider>, scope: &str) -> ResolvedMemoryDefinition {
    ResolvedMemoryDefinition::new(
        "memory/profile.rs",
        "profile",
        MemoryDefinition {
            description: None,
            namespace: None,
            provider,
            scope: MemoryScopeDefinition::Static(scope.to_string()),
            visibility: Some(MemoryVisibility::Scope),
        },
    )
}

/// Starts one turn and returns what the recall committed, and how long the turn waited for it.
async fn start_turn(
    ctx: &mut ContextContainer,
    memory: ResolvedMemoryDefinition,
    sequence: u64,
    before: Option<&PendingMemoryCommit>,
    abort: CancelToken,
) -> (Result<PendingMemoryCommit, MemoryDispatchError>, Duration) {
    prepare_memory_preamble(
        ctx,
        PreparedMemoryPreamble {
            projector: None,
            history: before
                .map(|c| c.recalled_messages.clone())
                .unwrap_or_default(),
            input: vec![ModelMessage::user_text("hello")],
            state: before.map(|c| c.state.clone()),
        },
    );
    let started = tokio::time::Instant::now();
    let outcome = dispatch_memory_turn_started(TurnStartedInput {
        abort,
        app_root: "/app",
        ctx,
        event: &TurnStartedData {
            sequence,
            turn_id: format!("turn_{sequence}"),
            trace: None,
        },
        memories: &[memory],
        node_id: "__root__",
        channel_kind: None,
        instrumentation: None,
    })
    .await;
    let waited = started.elapsed();
    let committed = outcome.map(|_| drain_memory_commit(ctx).expect("a recall commits"));
    (committed, waited)
}

async fn recall(provider: &Arc<ScriptedProvider>) -> (PendingMemoryCommit, Duration) {
    let memory = memory(provider.clone(), "user_1");
    let (committed, waited) = start_turn(&mut context(), memory, 0, None, CancelToken::new()).await;
    (committed.expect("the turn goes on"), waited)
}

#[tokio::test(start_paused = true)]
async fn a_short_failure_does_not_cost_the_recall() {
    let provider = ScriptedProvider::new(&[(AT_ONCE, Err("reset")), (AT_ONCE, Ok("likes tea"))]);
    let (committed, waited) = recall(&provider).await;
    assert_eq!(provider.calls(), 2);
    assert_eq!(committed.recalled_messages.len(), 1);
    assert_eq!(waited, Duration::from_millis(100));
}

#[tokio::test(start_paused = true)]
async fn a_recall_that_fails_twice_leaves_the_turn_without_memory() {
    let provider = ScriptedProvider::new(&[(AT_ONCE, Err("down")), (AT_ONCE, Err("down"))]);
    let (committed, waited) = recall(&provider).await;
    assert_eq!(provider.calls(), 2);
    assert!(committed.recalled_messages.is_empty());
    assert_eq!(waited, Duration::from_millis(100));
}

#[tokio::test(start_paused = true)]
async fn an_owner_that_never_answers_adds_no_wait_of_its_own() {
    let timeout = Duration::from_secs(40);
    let provider = ScriptedProvider::new(&[(timeout, Err("timed out"))]);
    let (committed, waited) = recall(&provider).await;
    assert_eq!(provider.calls(), 1, "a slow failure is not tried again");
    assert!(committed.recalled_messages.is_empty());
    assert_eq!(waited, timeout);
}

#[tokio::test(start_paused = true)]
async fn the_second_try_ends_after_two_seconds() {
    let provider = ScriptedProvider::new(&[(AT_ONCE, Err("reset")), (NEVER, Ok("too late"))]);
    let (committed, waited) = recall(&provider).await;
    assert_eq!(provider.calls(), 2);
    assert!(committed.recalled_messages.is_empty());
    assert_eq!(waited, Duration::from_millis(2100));
}

#[tokio::test(start_paused = true)]
async fn a_stop_during_a_failing_recall_stays_a_stop() {
    let provider = ScriptedProvider::new(&[(AT_ONCE, Err("aborted"))]);
    let abort = CancelToken::new();
    abort.cancel();
    let memory = memory(provider.clone(), "user_1");
    let (outcome, waited) = start_turn(&mut context(), memory, 0, None, abort).await;
    assert_eq!(outcome.err().unwrap().to_string(), "aborted");
    assert_eq!((provider.calls(), waited), (1, Duration::ZERO));
}

#[tokio::test(start_paused = true)]
async fn a_failed_recall_does_not_show_the_previous_persons_memory() {
    let mut ctx = context();
    let first = ScriptedProvider::new(&[(AT_ONCE, Ok("secret of user_1"))]);
    let (before, _) = start_turn(
        &mut ctx,
        memory(first, "user_1"),
        0,
        None,
        CancelToken::new(),
    )
    .await;
    let before = before.unwrap();
    let visible = |state| {
        project_memory_history_from_session_state(&before.recalled_messages, Some(state)).unwrap()
    };
    assert_eq!(visible(&before.state).len(), 1);

    let down = ScriptedProvider::new(&[(AT_ONCE, Err("down")), (AT_ONCE, Err("down"))]);
    let (after, _) = start_turn(
        &mut ctx,
        memory(down, "user_2"),
        1,
        Some(&before),
        CancelToken::new(),
    )
    .await;
    assert!(visible(&after.unwrap().state).is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_failed_recall_after_compaction_keeps_the_turn() {
    let mut ctx = context();
    let provider = ScriptedProvider::new(&[
        (AT_ONCE, Ok("likes tea")),
        (AT_ONCE, Err("down")),
        (AT_ONCE, Err("down")),
    ]);
    let memory = memory(provider.clone(), "user_1");
    let (before, _) = start_turn(&mut ctx, memory.clone(), 0, None, CancelToken::new()).await;
    prepare_memory_compaction_with_opening(
        &mut ctx,
        vec![ModelMessage::user_text("summary")],
        Some(before.unwrap().state),
        Some(MemoryCompactionIdentity::new(Arc::new(Opening))),
    );
    let projected = dispatch_memory_compaction_completed(CompactionCompletedInput {
        node_id: "__root__",
        abort: CancelToken::new(),
        ctx: &mut ctx,
        event: &CompactionCompletedData {
            model_id: "mock/model".to_string(),
            sequence: 0,
            session_id: "session_1".to_string(),
            turn_id: "turn_0".to_string(),
        },
        memories: &[memory],
        messages: &[],
        instrumentation: None,
    })
    .await
    .expect("the turn goes on");
    assert_eq!(projected, [ModelMessage::user_text("summary")]);
    assert_eq!(provider.calls(), 3);
    assert!(
        drain_memory_commit(&mut ctx)
            .unwrap()
            .recalled_messages
            .is_empty()
    );
}
