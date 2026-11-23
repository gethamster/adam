//! Markdown schedules run real unattended turns in a reusable native session.
use super::*;
use adam_channel::schedule::{ScheduleDispatchInput, ScheduleDispatcher, schedule_adapter};
use adam_channel::schedule_auth::SCHEDULE_APP_AUTH;
use adam_channel::session::SessionSendOptions;

#[expect(
    clippy::disallowed_methods,
    reason = "bounded test-driver observation outside a workflow body"
)]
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
    let first = &sessions[0];
    let session = adam_channel::session::create_session(
        first.receipt().session_id.clone(),
        h.runtime.clone(),
        Default::default(),
    );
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
    let original = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        first.result::<Value>(Default::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(original.reply.as_deref(), Some("You said: scheduled first"));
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
    assert_eq!(
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            first.result::<Value>(Default::default())
        )
        .await
        .unwrap()
        .unwrap(),
        original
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

#[expect(
    clippy::disallowed_methods,
    reason = "bounded test-driver observation outside a workflow body"
)]
async fn authored_schedule_schema_turns() {
    use adam_channel::channel_operations::ChannelSendOptions;
    use adam_channel::define_channel::{ChannelDefinition, define_channel};
    use adam_channel::resolved::ResolvedChannelDefinition;
    use adam_channel::routes::route_handler;
    use adam_definitions::schedule::{ProactiveSendOptions, ScheduleRunFn};

    let h = harness().await;
    let channel = define_channel(
        ChannelDefinition::<()>::new(Vec::new())
            .kind_hint("http")
            .receive(|input, ctx| async move {
                ctx.from("report")?
                    .send_delivery(
                        input.message,
                        ChannelSendOptions {
                            context: input.context,
                            history: input.history,
                            title: input.title,
                            auth: input.auth,
                            idempotency_key: input.idempotency_key,
                            output_schema: input.output_schema,
                            ..Default::default()
                        },
                    )
                    .await
            }),
    );
    let resolved = ResolvedChannelDefinition {
        name: "reports".into(),
        method: adam_definitions::channel::ChannelRouteMethod::Post,
        url_path: "/reports".into(),
        cors: None,
        fetch: route_handler(|_, _| async {
            Ok(adam_channel::http::ChannelResponse::new(
                http::StatusCode::NOT_FOUND,
            ))
        }),
        handler: None,
        websocket: None,
        receive: channel.receive.clone(),
        definition: Some(channel.clone()),
        adapter: Some(channel.adapter.clone()),
        turn_policy: None,
        logical_path: "channels/reports.rs".into(),
        source_id: "scheduled-reports".into(),
        export_name: None,
    };
    let run: ScheduleRunFn = Arc::new(move |args| {
        let channel = channel.clone();
        Box::pin(async move {
            args.to(&*channel, json!({})).send(UserContent::text("report"), ProactiveSendOptions {
                        auth: Some(args.app_auth()),
                context: Some(vec!["scheduled caller context".into()]),
 history: Some(scheduled_imported_history()),
                title: Some("Caller-owned report".into()),
                idempotency_key: Some("report-1".into()),
                output_schema: Some(json!({"type":"object","properties":{"count":{"type":"number"},"title":{"type":"string"}},"required":["count","title"]}).as_object().unwrap().clone()),
                ..Default::default()
            }).await?;
            Ok(())
        })
    });
    let result = ScheduleDispatcher::new(h.runtime.clone(), vec![resolved])
        .trigger(ScheduleDispatchInput {
            schedule_id: "report".into(),
            run: Some(run),
            markdown: None,
        })
        .await
        .unwrap();
    let sessions = result.sessions();
    assert_eq!(sessions.len(), 1);
    let first = &sessions[0];
    let session = adam_channel::session::create_session(
        first.receipt().session_id.clone(),
        h.runtime.clone(),
        Default::default(),
    );
    let stored = h.engine.store().get_run(&session.id).await.unwrap();
    assert_eq!(
        stored.input["input"]["history"],
        serde_json::to_value(scheduled_imported_history()).unwrap()
    );
    assert_eq!(
        stored.input["input"]["context"],
        json!(["scheduled caller context"])
    );
    assert_eq!(
        stored.input["serializedContext"][adam_context::keys::SESSION_TITLE_KEY.name()],
        "Caller-owned report"
    );
    drive(&h.engine, &session.id).await;
    let metadata = h
        .engine
        .store()
        .get_run_metadata(&session.id)
        .await
        .unwrap();
    if metadata.status.is_terminal() {
        panic!(
            "first scheduled turn terminated: {:?}; events: {:?}",
            h.engine.get_run(&session.id).return_value().await,
            recorded_events(&h.runtime, &session.id).await
        );
    }
    let events = recorded_events(&h.runtime, &session.id).await;
    let results: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "result.completed")
        .collect();
    assert_eq!(results.len(), 1, "{events:?}");
    assert_eq!(
        results[0]["data"]["result"],
        json!({"count":1,"title":"context-verified-output"})
    );
    assert!(
        !h.engine
            .store()
            .get_run_metadata(&session.id)
            .await
            .unwrap()
            .status
            .is_terminal()
    );
    let original = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        first.result::<Value>(Default::default()),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        original.data,
        adam_protocol::OutputPresence::Value(json!({"count":1,"title":"context-verified-output"}))
    );
    session
        .send_delivery(
            "ordinary follow-up",
            SessionSendOptions::with_auth(Some(SCHEDULE_APP_AUTH.clone())),
        )
        .await
        .unwrap();
    drive(&h.engine, &session.id).await;
    assert!(said(
        &recorded_events(&h.runtime, &session.id).await,
        "ordinary follow-up"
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
    assert_eq!(
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            first.result::<Value>(Default::default())
        )
        .await
        .unwrap()
        .unwrap(),
        original
    );
}

#[tokio::test]
async fn an_authored_schedule_schema_reaches_a_real_native_turn_and_clears_on_next_send() {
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
        Some("retained-scheduled-schema"),
        Box::pin(authored_schedule_schema_turns()),
    )
    .await;
}

fn scheduled_imported_history() -> Vec<adam_protocol::SessionHistoryMessage> {
    vec![
        adam_protocol::SessionHistoryMessage {
            id: Some("scheduled-app-user".into()),
            role: adam_protocol::SessionHistoryRole::User,
            text: "scheduled prior user".into(),
        },
        adam_protocol::SessionHistoryMessage {
            id: None,
            role: adam_protocol::SessionHistoryRole::Assistant,
            text: "scheduled prior assistant".into(),
        },
    ]
}
