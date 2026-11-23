//! Markdown schedules run real unattended turns in a reusable native session.
use super::*;
use adam_channel::schedule::{ScheduleDispatchInput, ScheduleDispatcher, schedule_adapter};
use adam_channel::schedule_auth::SCHEDULE_APP_AUTH;
use adam_channel::session::SessionSendOptions;

async fn scheduled_turns() {
    let h = harness().await;
    let dispatcher = ScheduleDispatcher::new(h.runtime.clone(), Vec::new());
    let result = dispatcher
        .trigger(ScheduleDispatchInput {
            schedule_id: "scheduled-lifetime".into(),
            run: None,
            markdown: Some("scheduled first".into()),
        })
        .await
        .unwrap();
    let sessions = result.sessions();
    assert_eq!(sessions.len(), 1);
    let session = &sessions[0];
    let input = h.engine.store().get_run(&session.id).await.unwrap().input;
    let context = &input["serializedContext"];
    assert_eq!(
        context[adam_context::keys::AUTH_KEY.name()],
        serde_json::to_value(SCHEDULE_APP_AUTH.clone()).unwrap()
    );
    assert_ne!(
        context[adam_context::keys::CAPABILITIES_KEY.name()]["requestInput"],
        json!(true)
    );
    drive(&h.engine, &session.id).await;
    assert!(said(
        &recorded_events(&h.runtime, &session.id).await,
        "scheduled first"
    ));
    assert!(
        !h.engine
            .store()
            .get_run_metadata(&session.id)
            .await
            .unwrap()
            .status
            .is_terminal(),
        "a scheduled turn ended its session"
    );
    let delivery = session
        .send_delivery(
            "scheduled second",
            SessionSendOptions::with_auth(Some(SCHEDULE_APP_AUTH.clone())),
        )
        .await
        .unwrap();
    assert_eq!(delivery.receipt().session_id, session.id);
    drive(&h.engine, &session.id).await;
    assert!(said(
        &recorded_events(&h.runtime, &session.id).await,
        "scheduled second"
    ));
    assert!(
        !h.engine
            .store()
            .get_run_metadata(&session.id)
            .await
            .unwrap()
            .status
            .is_terminal()
    );
}

#[tokio::test]
async fn a_markdown_schedule_settles_its_turn_and_preserves_the_unattended_session() {
    adam_runtime::compiled_agent_cache::register_framework_adapter(schedule_adapter());
    install_bundle().await;
    let mut artifacts = adam_runtime::runtime_session::read_bundled_compiled_artifacts().unwrap();
    Arc::make_mut(&mut artifacts.manifest)
        .node
        .config
        .experimental = Some(
        adam_compiler::manifest::CompiledAgentExperimentalDefinition {
            workflow: Some(adam_compiler::manifest::CompiledAgentWorkflowDefinition {
                retention: Some(adam_definitions::agent::WorkflowRetention::Default),
                ..Default::default()
            }),
        },
    );
    adam_runtime::runtime_session::with_bundled_compiled_artifacts(
        artifacts,
        Some("retained-scheduled-lifetime"),
        Box::pin(scheduled_turns()),
    )
    .await;
}
