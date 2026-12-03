//! A real root Session workflow delegates to a child Session that signs in and asks twice.
use super::*;
use adam_definitions::tool::AgentInput;
const NESTED: &str = "workflow//session-channel//nested-person";
pub(crate) fn compiled_nested_tool() -> adam_compiler::manifest::CompiledToolDefinition {
    adam_compiler::manifest::CompiledToolDefinition {
        name: "nested_person".into(),
        source_id: "nested_person".into(),
        logical_path: "tools/nested_person.rs".into(),
        available_in_subagents: Some(false),
        behavior: Some(CompiledToolBehavior {
            handling: Some(CompiledToolHandling::WorkflowTool {
                workflow_id: NESTED.into(),
            }),
            ..Default::default()
        }),
        ..super::compiled_tool()
    }
}
pub(crate) fn nested_tool() -> ToolDefinition {
    let body: WorkflowToolExecuteFn = Arc::new(|_, ctx| {
        Box::pin(async move {
            let child = ctx
                .agent(
                    "agent",
                    AgentInput {
                        agent_id: None,
                        message: UserContent::text("Nested sign-in fixture"),
                        output_schema: None,
                    },
                )
                .await?;
            Ok(ToolOutcome::Value(json!({"child":child})))
        })
    });
    adam_session::tools::registry::register_workflow(NESTED, body.clone());
    let mut tool = super::tool();
    tool.execution = ToolExecution::Workflow {
        workflow_id: NESTED.into(),
        execute: body,
    };
    tool.behavior = compiled_nested_tool().behavior;
    tool
}
fn held(events: &[JsonValue]) {
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "turn.started")
            .count(),
        1
    );
    assert!(
        !events.iter().any(|event| matches!(
            event["type"].as_str(),
            Some(
                "turn.completed"
                    | "turn.cancelled"
                    | "turn.failed"
                    | "session.waiting"
                    | "session.completed"
                    | "session.failed"
            )
        )),
        "parent receiving work must remain open: {events:?}"
    );
    let summary = client_summary(events);
    assert_eq!(
        summary.work.waiting,
        Some(adam_client::session_utils::WaitingOn::Interaction)
    );
    assert_eq!(
        summary.work.runtime_calls.len(),
        1,
        "only the root receiving call owns current runtime work"
    );
}
#[tokio::test]
async fn nested_child_signins_and_partial_questions_hold_the_original_parent_call() {
    if crate::run_isolated(
        module_path!(),
        "nested_child_signins_and_partial_questions_hold_the_original_parent_call",
    )
    .await
    {
        return;
    }
    let _serial = SERIAL.lock().await;
    adam_session::workflow_callback_url::install_deployment_origin("https://fixture.example");
    let (engine, runtime, prompts, session) = setup_named(Some(true), true, "nested_person").await;
    let initial = events(&runtime, &session).await;
    held(&initial);
    let first = workflow_signin::required(&initial, "workflow-first");
    workflow_signin::callback(&engine, &first).await;
    quiesce(&engine).await;
    let partial = events(&runtime, &session).await;
    held(&partial);
    let second = workflow_signin::required(&partial, "workflow-second");
    workflow_signin::callback(&engine, &second).await;
    quiesce(&engine).await;
    let asking = events(&runtime, &session).await;
    held(&asking);
    let a = question(&asking, "Workflow first question");
    let b = question(&asking, "Workflow second question");
    answer(&runtime, &session, &a, "nested first answer").await;
    quiesce(&engine).await;
    let remaining = events(&runtime, &session).await;
    held(&remaining);
    let summary = client_summary(&remaining);
    assert_eq!(summary.input_requests.len(), 1);
    assert_eq!(summary.input_requests[0].request_id, b);
    answer(&runtime, &session, &b, "nested second answer").await;
    quiesce(&engine).await;
    let settled = events(&runtime, &session).await;
    assert_eq!(
        settled
            .iter()
            .filter(|event| event["type"] == "turn.completed")
            .count(),
        1
    );
    assert!(client_summary(&settled).work.runtime_calls.is_empty());
    assert_eq!(
        prompts.lock().unwrap().len(),
        4,
        "two child and two parent model phases"
    );
    let public = serde_json::to_string(&settled).unwrap();
    assert!(
        !public.contains("private-workflow-fixture-token")
            && !public.contains("private-workflow-callback")
    );
}
