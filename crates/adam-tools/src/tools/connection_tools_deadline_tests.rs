//! Connection execution deadlines preserve uncertainty about already-started remote effects.
use super::*;
use std::time::Duration;

fn input() -> JsonValue {
    json!({"connection":"issues","tool":"list_issues","input":{}})
}

async fn execute_with_context(
    context: Arc<dyn adam_definitions::tool::ToolContext>,
) -> Result<ToolOutcome, ToolError> {
    let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
        panic!("native tools expected")
    };
    let adam_definitions::tool::ToolExecution::Inline(run) = &tools["connection_execute"].execution
    else {
        panic!("native executor expected")
    };
    run(input(), context).await
}

#[tokio::test(start_paused = true)]
async fn deadline_reports_potentially_committed_work_once_and_aborts_only_the_remote_call() {
    let mut registry = Registry::new(&["issues"], false);
    Arc::get_mut(&mut registry).unwrap().execution_delay = Some(Duration::from_secs(600));
    within(registry.clone(), async {
        let context = call_context();
        let turn = context.abort().clone();
        let execution = execute_with_context(context);
        tokio::pin!(execution);
        assert!(futures::poll!(execution.as_mut()).is_pending());
        assert_eq!(registry.executed.lock().len(), 1, "remote work started once");
        let call_abort = registry.execution_abort.lock().clone().unwrap();
        assert!(!call_abort.is_cancelled());
        tokio::time::advance(Duration::from_secs(299)).await;
        assert!(futures::poll!(execution.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        let error = execution.await.err().expect("deadline must fail");
        assert_eq!(error.to_string(), "\"issues\" did not answer list_issues within 5 minutes. It may still have run, so check before you retry.");
        assert!(call_abort.is_cancelled());
        assert!(!turn.is_cancelled(), "the turn remains usable after a remote timeout");
        assert_eq!(registry.executed.lock().len(), 1, "no automatic retry");
        let nested = adam_context::nested_actions::take_nested_tool_actions("parent-call");
        assert_eq!(nested.len(), 1);
        assert!(nested[0].is_error);
        assert_eq!(nested[0].output, json!(error.to_string()));
    }).await;
}

#[tokio::test(start_paused = true)]
async fn turn_cancellation_reaches_the_remote_signal_without_becoming_a_deadline_error() {
    let mut registry = Registry::new(&["issues"], false);
    Arc::get_mut(&mut registry).unwrap().execution_delay = Some(Duration::from_secs(600));
    within(registry.clone(), async {
        let context = call_context();
        let turn = context.abort().clone();
        let execution = execute_with_context(context);
        tokio::pin!(execution);
        assert!(futures::poll!(execution.as_mut()).is_pending());
        let call_abort = registry.execution_abort.lock().clone().unwrap();
        // Cancellation still owns the result when the deadline is also ready.
        tokio::time::advance(Duration::from_secs(300)).await;
        turn.cancel();
        assert!(matches!(execution.await, Err(ToolError::Cancelled)));
        assert!(call_abort.is_cancelled());
        assert_eq!(registry.executed.lock().len(), 1);
        assert!(adam_context::nested_actions::take_nested_tool_actions("parent-call").is_empty());
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn pre_cancelled_turn_never_starts_a_remote_effect() {
    let registry = Registry::new(&["issues"], false);
    within(registry.clone(), async {
        let context = call_context();
        context.abort().cancel();
        assert!(matches!(
            execute_with_context(context).await,
            Err(ToolError::Cancelled)
        ));
        assert!(registry.executed.lock().is_empty());
        assert!(registry.execution_abort.lock().is_none());
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn deadline_starts_after_catalog_listing_and_preserves_ordinary_remote_results() {
    let mut registry = Registry::new(&["issues"], false);
    let fixture = Arc::get_mut(&mut registry).unwrap();
    fixture.metadata_delay = Some(Duration::from_secs(600));
    fixture.execution_delay = Some(Duration::from_secs(1));
    within(registry.clone(), async {
        let started = tokio::time::Instant::now();
        let output = value(execute(input()).await.unwrap());
        assert_eq!(output, json!({"rows":[1]}));
        assert!(started.elapsed() >= Duration::from_secs(600));
        assert_eq!(registry.executed.lock().len(), 1);
        assert!(
            !registry
                .execution_abort
                .lock()
                .as_ref()
                .unwrap()
                .is_cancelled()
        );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn ordinary_remote_errors_are_not_rewritten_as_deadline_warnings() {
    let mut registry = Registry::new(&["issues"], false);
    Arc::get_mut(&mut registry).unwrap().failure = Some("remote operation failed");
    within(registry.clone(), async {
        let error = execute(input())
            .await
            .err()
            .expect("remote operation failed");
        assert_eq!(error.to_string(), "remote operation failed");
        assert_eq!(registry.executed.lock().len(), 1);
        assert!(
            !registry
                .execution_abort
                .lock()
                .as_ref()
                .unwrap()
                .is_cancelled()
        );
    })
    .await;
}
