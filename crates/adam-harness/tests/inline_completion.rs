//! Native opt-in completion must hold cancellation without holding ordinary tools.
#![allow(clippy::result_large_err)]

use adam_context::{ContextContainer, scoped, share};
use adam_definitions::{BoxError, BoxFuture, context::CancelToken, tool::ToolCompletionLease};
use adam_harness::inline_completion::{
    INLINE_COMPLETION_JOURNAL_KEY, InlineCompletionCall, InlineCompletionJournal,
};
use adam_harness::model_call::{
    ModelCallSettings, ModelTool, ModelToolSet, NormalizedToolOutcome, run_model_step,
};
use adam_harness::{HarnessError, HarnessResult};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_protocol::ModelMessage;
use futures::StreamExt;
use parking_lot::Mutex;
use serde_json::json;
use std::collections::{BTreeMap, HashSet};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::Notify;

#[derive(Debug, Default)]
struct State {
    pending: Mutex<HashSet<String>>,
    begins: AtomicUsize,
    acknowledgements: AtomicUsize,
    ack: Notify,
}
#[derive(Debug)]
struct Lease {
    id: String,
    state: Arc<State>,
}
impl ToolCompletionLease for Lease {
    fn id(&self) -> &str {
        &self.id
    }
    fn acknowledge(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            if self.state.pending.lock().remove(&self.id) {
                self.state.acknowledgements.fetch_add(1, Ordering::SeqCst);
                self.state.ack.notify_one();
            }
            Ok(())
        })
    }
}
struct Journal(Arc<State>);
impl InlineCompletionJournal for Journal {
    fn begin(
        &self,
        _call: InlineCompletionCall,
    ) -> BoxFuture<'_, HarnessResult<Arc<dyn ToolCompletionLease>>> {
        Box::pin(async move {
            let id = format!("lease-{}", self.0.begins.fetch_add(1, Ordering::SeqCst));
            self.0.pending.lock().insert(id.clone());
            Ok(Arc::new(Lease {
                id,
                state: self.0.clone(),
            }) as Arc<dyn ToolCompletionLease>)
        })
    }
    fn check_admission(&self) -> BoxFuture<'_, HarnessResult<()>> {
        Box::pin(async move {
            if !self.0.pending.lock().is_empty() {
                return Err(boundary());
            }
            Ok(())
        })
    }
}
fn boundary() -> HarnessError {
    HarnessError::boundary_hook(HarnessError::message(
        "Credential cleanup could not be confirmed.",
    ))
}
fn settings(tools: ModelToolSet, abort: CancelToken, calls: Arc<AtomicUsize>) -> ModelCallSettings {
    let names = tools.keys().cloned().collect::<Vec<_>>();
    ModelCallSettings {
        usage_observation: None,
        approval_resume_tools: Default::default(),
        approval_resume_contexts: Default::default(),
        inline_completion_journal: adam_harness::inline_completion::current_journal(),
        model: Arc::new(MockModel::respond(move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            MockModelResponse {
                text: None,
                tool_calls: names
                    .iter()
                    .map(|name| MockModelToolCall {
                        name: name.clone(),
                        input: Some(json!({})),
                        id: Some(format!("call-{name}")),
                    })
                    .collect(),
                usage: None,
            }
        })),
        instructions: vec![],
        tools,
        headers: BTreeMap::new(),
        reasoning: None,
        provider_options: None,
        max_output_tokens: None,
        abort,
        approvals_enabled: false,
    }
}
fn tool(
    name: &str,
    budget: Option<u32>,
    started: Arc<Notify>,
    release: Arc<Notify>,
    critical: bool,
) -> ModelTool {
    let mut tool = ModelTool::client_side(
        name,
        None,
        json!({"type":"object"}).as_object().unwrap().clone(),
    );
    tool.completion_on_abort_ms = budget;
    tool.execute = Some(Arc::new(move |_, options| {
        let (started, release) = (started.clone(), release.clone());
        Box::pin(async move {
            assert_eq!(options.completion_lease.is_some(), budget.is_some());
            started.notify_one();
            release.notified().await;
            if critical {
                return Err(adam_definitions::tool::ToolError::Other(Box::new(
                    boundary(),
                )));
            }
            Ok(NormalizedToolOutcome::Value(json!({"done":true})))
        })
    }));
    tool
}
#[expect(
    clippy::disallowed_methods,
    reason = "bounded native harness tests outside durable workflow bodies"
)]
async fn bounded<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(2), future)
        .await
        .expect("native completion test must settle")
}

async fn cancellation_case(selected: bool, critical: bool, expires: bool) {
    let state = Arc::new(State::default());
    let mut context = ContextContainer::new();
    context.set(
        &INLINE_COMPLETION_JOURNAL_KEY,
        Arc::new(Journal(state.clone())) as Arc<dyn InlineCompletionJournal>,
    );
    let context = share(context);
    let abort = CancelToken::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let ordinary_started = Arc::new(Notify::new());
    let ordinary_release = Arc::new(Notify::new());
    let mut tools = ModelToolSet::new();
    tools.insert(
        "ordinary".into(),
        tool(
            "ordinary",
            None,
            ordinary_started.clone(),
            ordinary_release.clone(),
            false,
        ),
    );
    tools.insert(
        "protected".into(),
        tool(
            "protected",
            selected.then_some(if expires { 10 } else { 500 }),
            started.clone(),
            release.clone(),
            critical,
        ),
    );
    let run = scoped(context.clone(), async {
        run_model_step(
            settings(tools, abort.clone(), calls.clone()),
            vec![ModelMessage::user_text("run")],
        )
    })
    .await;
    let (stream, result) = run.into_parts();
    let waiter = tokio::spawn(async move {
        let _ = stream.collect::<Vec<_>>().await;
        result.wait().await
    });
    bounded(ordinary_started.notified()).await;
    bounded(started.notified()).await;
    abort.cancel();
    if selected && !expires {
        tokio::task::yield_now().await;
        assert!(
            !waiter.is_finished(),
            "selected completion must precede cancellation settlement"
        );
        release.notify_one();
    }
    let error = bounded(waiter)
        .await
        .expect("driver task")
        .expect_err("abort or cleanup stops the model step");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(error.is_boundary_hook(), selected && (critical || expires));
    if selected && (critical || expires) {
        assert_eq!(
            state.pending.lock().len(),
            1,
            "unknown cleanup must not acknowledge the journal"
        );
        let mut tools = ModelToolSet::new();
        tools.insert(
            "later".into(),
            ModelTool::client_side("later", None, Default::default()),
        );
        let run = scoped(context, async {
            run_model_step(settings(tools, CancelToken::new(), calls.clone()), vec![])
        })
        .await;
        let (stream, result) = run.into_parts();
        let _ = bounded(stream.collect::<Vec<_>>()).await;
        assert!(bounded(result.wait()).await.unwrap_err().is_boundary_hook());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "pending completion denies the next actual model call"
        );
    } else {
        assert!(state.pending.lock().is_empty());
        assert_eq!(
            state.acknowledgements.load(Ordering::SeqCst),
            usize::from(selected)
        );
    }
    // Finish the intentionally uncooperative test tasks after proving they did not hold cancellation.
    ordinary_release.notify_one();
    release.notify_one();
    if selected && expires {
        bounded(state.ack.notified()).await;
    }
}

#[tokio::test]
async fn ordinary_uncooperative_tools_do_not_hold_cancellation() {
    cancellation_case(false, false, false).await;
}
#[tokio::test]
async fn selected_cleanup_completes_before_cancellation_while_ordinary_tool_stays_open() {
    cancellation_case(true, false, false).await;
}
#[tokio::test]
async fn late_selected_cleanup_failure_wins_and_keeps_future_admission_closed() {
    cancellation_case(true, true, false).await;
}
#[tokio::test]
async fn selected_completion_timeout_keeps_journal_pending_until_exact_late_ack() {
    cancellation_case(true, false, true).await;
}

#[tokio::test]
async fn selected_tool_without_journal_never_calls_model_or_executor() {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut tools = ModelToolSet::new();
    tools.insert(
        "protected".into(),
        tool(
            "protected",
            Some(20),
            Arc::new(Notify::new()),
            Arc::new(Notify::new()),
            false,
        ),
    );
    let (stream, result) =
        run_model_step(settings(tools, CancelToken::new(), calls.clone()), vec![]).into_parts();
    let _ = bounded(stream.collect::<Vec<_>>()).await;
    assert!(bounded(result.wait()).await.unwrap_err().is_boundary_hook());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn pending_private_operation_denies_approved_executor_and_model() {
    let state = Arc::new(State::default());
    state.pending.lock().insert("old-private-operation".into());
    let mut ctx = ContextContainer::new();
    ctx.set(
        &INLINE_COMPLETION_JOURNAL_KEY,
        Arc::new(Journal(state.clone())) as Arc<dyn InlineCompletionJournal>,
    );
    let effects = Arc::new(AtomicUsize::new(0));
    let counter = effects.clone();
    let mut protected = ModelTool::client_side(
        "protected",
        None,
        json!({"type":"object"}).as_object().unwrap().clone(),
    );
    protected.completion_on_abort_ms = Some(20);
    protected.execute = Some(Arc::new(move |_, _| {
        counter.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(NormalizedToolOutcome::Value(json!("must not execute"))) })
    }));
    let tools = ModelToolSet::from([("protected".into(), protected)]);
    let messages = serde_json::from_value(json!([
        {"role":"assistant","content":[
            {"type":"tool-call","toolCallId":"call-protected","toolName":"protected","input":{}},
            {"type":"tool-approval-request","approvalId":"approval-protected","toolCallId":"call-protected"}
        ]},
        {"role":"tool","content":[{"type":"tool-approval-response","approvalId":"approval-protected","approved":true}]}
    ])).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let run = scoped(share(ctx), async {
        run_model_step(settings(tools, CancelToken::new(), calls.clone()), messages)
    })
    .await;
    let (stream, outcome) = run.into_parts();
    let _ = bounded(stream.collect::<Vec<_>>()).await;
    assert!(
        bounded(outcome.wait())
            .await
            .unwrap_err()
            .is_boundary_hook()
    );
    assert_eq!(effects.load(Ordering::SeqCst), 0);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(state.begins.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn captured_pending_journal_denies_model_after_context_reset_without_selected_tools() {
    let state = Arc::new(State::default());
    state.pending.lock().insert("old-operation".into());
    let mut context = ContextContainer::new();
    context.set_virtual_context(
        &INLINE_COMPLETION_JOURNAL_KEY,
        Arc::new(Journal(state)) as Arc<dyn InlineCompletionJournal>,
    );
    let context = share(context);
    let calls = Arc::new(AtomicUsize::new(0));
    let run = scoped(context.clone(), async {
        let captured = settings(ModelToolSet::new(), CancelToken::new(), calls.clone());
        context.lock().clear_virtual_context();
        assert!(adam_harness::inline_completion::current_journal().is_none());
        run_model_step(captured, vec![ModelMessage::user_text("safe new turn")])
    })
    .await;
    let (stream, outcome) = run.into_parts();
    let _ = bounded(stream.collect::<Vec<_>>()).await;
    assert!(
        bounded(outcome.wait())
            .await
            .unwrap_err()
            .is_boundary_hook()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn captured_journal_begins_and_acknowledges_selected_tool_after_context_reset() {
    let state = Arc::new(State::default());
    let mut context = ContextContainer::new();
    context.set_virtual_context(
        &INLINE_COMPLETION_JOURNAL_KEY,
        Arc::new(Journal(state.clone())) as Arc<dyn InlineCompletionJournal>,
    );
    let context = share(context);
    let release = Arc::new(Notify::new());
    release.notify_one();
    let tools = ModelToolSet::from([(
        "protected".into(),
        tool(
            "protected",
            Some(20),
            Arc::new(Notify::new()),
            release,
            false,
        ),
    )]);
    let calls = Arc::new(AtomicUsize::new(0));
    let run = scoped(context.clone(), async {
        let captured = settings(tools, CancelToken::new(), calls.clone());
        context.lock().clear_virtual_context();
        run_model_step(captured, vec![ModelMessage::user_text("run")])
    })
    .await;
    let (stream, outcome) = run.into_parts();
    let _ = bounded(stream.collect::<Vec<_>>()).await;
    bounded(outcome.wait()).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.begins.load(Ordering::SeqCst), 1);
    assert_eq!(state.acknowledgements.load(Ordering::SeqCst), 1);
    assert!(state.pending.lock().is_empty());
}

#[test]
fn malformed_or_missing_dynamic_inline_policy_is_rejected_before_callbacks_replay() {
    use adam_context::durable_callbacks::DynamicToolCallbackScope;
    use adam_context::dynamic_tool_metadata::CurrentDynamicToolMetadata;
    use adam_harness::dynamic_tools::replay_dynamic_tools;
    let base = json!({"name":"protected","description":"protected tool","inputSchema":{},"resolverSlug":"mount.git","entryKey":"gh","callbacks":{"execute":{"closure":{}}}});
    for (execution, handling) in [
        (json!("inline"), json!(null)),
        (
            json!(null),
            json!({"kind":"inline","completionOnAbortMs":20}),
        ),
        (
            json!("inline"),
            json!({"kind":"request-input","request":"question"}),
        ),
        (
            json!("inline"),
            json!({"kind":"inline","completionOnAbortMs":0}),
        ),
        (
            json!("inline"),
            json!({"kind":"inline","completionOnAbortMs":60001}),
        ),
    ] {
        let mut value = base.clone();
        value["execution"] = execution;
        if !handling.is_null() {
            value["behavior"] = json!({"availability":[],"handling":handling});
        }
        let entry: CurrentDynamicToolMetadata = serde_json::from_value(value).unwrap();
        let error = replay_dynamic_tools(&[entry], "session", DynamicToolCallbackScope::Session)
            .unwrap_err();
        assert!(
            matches!(error, HarnessError::Type(_)),
            "malformed policy must fail validation before missing-callback admission: {error}"
        );
    }
    let mut valid = base;
    valid["execution"] = json!("inline");
    valid["behavior"] =
        json!({"availability":[],"handling":{"kind":"inline","completionOnAbortMs":20}});
    for shape in [
        json!({"lifetime":"task","suspend":"none"}),
        json!({"lifetime":"step","suspend":"workflow"}),
    ] {
        let mut invalid = valid.clone();
        invalid["behavior"]["shape"] = shape;
        let entry: CurrentDynamicToolMetadata = serde_json::from_value(invalid).unwrap();
        let error = replay_dynamic_tools(&[entry], "session", DynamicToolCallbackScope::Session)
            .unwrap_err();
        assert!(
            matches!(error, HarnessError::Type(_)),
            "malformed policy must fail validation before missing-callback admission: {error}"
        );
    }
    let entry: CurrentDynamicToolMetadata = serde_json::from_value(valid).unwrap();
    let error =
        replay_dynamic_tools(&[entry], "session", DynamicToolCallbackScope::Session).unwrap_err();
    assert!(
        error.is_boundary_hook(),
        "cold replay needs its exact native execute binding before model admission"
    );
}
