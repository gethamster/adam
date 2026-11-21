//! The real Adam workflow worker and deterministic model, against a disposable Engage service.
use std::collections::BTreeSet;
use std::sync::Arc;

use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::create_channel_operations;
use adam_channel::http::ChannelRequest;
use adam_channel::routes::RouteHandlerArgs;
use adam_channel::session::{SessionHandleMetadata, create_attach_session_fn};
use adam_channel_engage::{
    BoardClient, DeliveryLedger, EngageChannelConfig, EngageThread, engage_channel,
};
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::tool::{ToolDefinition, ToolError, ToolOutcome};
use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};
use adam_protocol::{SessionAuthContext, TurnPolicy};
use adam_test_runtime::{TestApp, TestRuntime};
use serde_json::json;

#[test]
#[ignore = "requires ENGAGE_E2E_URL pointing at a disposable running Engage service"]
fn real_worker_and_model_complete_shared_task_and_continue_thread() {
    std::thread::Builder::new()
        .name("engage-real-worker".into())
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(16 * 1024 * 1024)
                .enable_all()
                .build()
                .unwrap()
                .block_on(service_journey())
        })
        .unwrap()
        .join()
        .expect("real-runtime service journey");
}

#[expect(
    clippy::disallowed_methods,
    reason = "bounded real-runtime integration fixture, not a durable workflow body"
)]
async fn service_journey() {
    let base = std::env::var("ENGAGE_E2E_URL").expect("ENGAGE_E2E_URL");
    let token = std::env::var("ENGAGE_E2E_TOKEN").unwrap_or_default();
    let source: adam_channel_engage::TokenSource = Arc::new(move || {
        let token = token.clone();
        Box::pin(async move { Ok(token) })
    });
    let human = BoardClient::new(&base, source.clone()).unwrap();
    let agent = BoardClient::new(&base, source.clone())
        .unwrap()
        .with_profile("adam")
        .unwrap();
    let rival = BoardClient::new(&base, source)
        .unwrap()
        .with_profile("rival")
        .unwrap();
    let actor = human.me().await.unwrap()["actor"]
        .as_str()
        .unwrap()
        .to_owned();
    let channel_name = format!("adam-runtime-{}", uuid::Uuid::new_v4().simple());
    let channels = BTreeSet::from([channel_name.clone()]);
    agent
        .register_watcher(&json!({"url":null,"watch":{"adam":{"tail":channel_name}}}))
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ledger_url = format!("sqlite://{}", dir.path().join("ledger.db").display());
    let ledger = DeliveryLedger::open(&ledger_url).await.unwrap();
    let identity = SessionAuthContext {
        attributes: Default::default(),
        authenticator: "engage".into(),
        issuer: Some(base.clone()),
        principal_id: "fixture-human".into(),
        principal_type: "user".into(),
        subject: Some(actor.clone()),
    };
    let config = EngageChannelConfig {
        client: agent.clone(),
        ledger: ledger.clone(),
        tenant: "runtime-fixture".into(),
        board: "scratch".into(),
        channels: channels.clone(),
        watcher: "adam".into(),
        route: "/channels/engage".into(),
        principal_for_actor: Arc::new(move |candidate| {
            if candidate == actor {
                Some(identity.clone())
            } else {
                None
            }
        }),
    };
    let channel = engage_channel(config.clone()).unwrap();
    let tools =
        adam_channel_engage::tools::EngageTools::new(agent.clone(), ledger, channels).unwrap();
    let finish = ToolDefinition::new(
        "Claim shared work, verify it, post proof, and complete it.",
        json!({"type":"object","properties":{"task":{"type":"string"}},"required":["task"],"additionalProperties":false})
            .as_object()
            .unwrap()
            .clone(),
        Arc::new(move |input, ctx| {
            let tools = tools.clone();
            let task = input["task"].as_str().unwrap_or_default().to_owned();
            let rival = rival.clone();
            Box::pin(async move {
                tools
                    .claim(&task, 900, ctx.as_ref())
                    .await
                    .map_err(|e| ToolError::message(e.to_string()))?;
                if rival.claim_task(&task, &json!({"lease":900})).await.is_ok() {
                    return Err(ToolError::message("rival acquired an active claim"));
                }
                tools.reply(&task,"Proof: the real Adam workflow worker invoked a deterministic model and native Engage tools.",ctx.as_ref()).await.map_err(|e|ToolError::message(e.to_string()))?;
                tools
                    .task_action(&task, "renew", None, Some(900), ctx.as_ref())
                    .await
                    .map_err(|e| ToolError::message(e.to_string()))?;
                tools
                    .task_action(
                        &task,
                        "complete",
                        Some("Real Adam worker and native tools verified"),
                        None,
                        ctx.as_ref(),
                    )
                    .await
                    .map_err(|e| ToolError::message(e.to_string()))?;
                Ok(ToolOutcome::Value(json!({"verified":true})))
            })
        }),
    );
    let compiled_channel = channel.clone();
    let module = ProgrammaticAgentModule::default_export("channels/engage.rs", move || {
        Ok(compiled_channel.clone().into_export())
    });
    let model = MockModel::respond(|request| {
        if request.tool_results.is_empty() {
            MockModelResponse {
                tool_calls: vec![MockModelToolCall::new(
                    "finish_task",
                    json!({"task":request.messages.iter().find_map(|message| message.text.split("Engage thread ").nth(1).and_then(|text| text.split_whitespace().next())).unwrap_or_default()}),
                )],
                ..Default::default()
            }
        } else {
            MockModelResponse::from("The shared work is complete and its proof is in this thread.")
        }
    });
    let mut definition =
        adam_definitions::agent::AgentDefinition::new(adam_test_runtime::TEST_DEFAULT_MODEL_ID);
    definition.experimental = Some(adam_definitions::agent::Experimental {
        workflow: Some(adam_definitions::agent::WorkflowConfig {
            retention: Some(adam_definitions::agent::WorkflowRetention::Default),
            ..Default::default()
        }),
    });
    let runtime = TestRuntime::start(
        TestApp::named("engage-runtime")
            .with_agent(definition)
            .with_module(module)
            .with_tool("finish_task", finish)
            .with_model(Arc::new(model)),
    )
    .await;
    let resolved_bundle = runtime.bundle().await;
    let resolved_channel = resolved_bundle
        .node
        .channels
        .iter()
        .find(|channel| channel.name == "engage")
        .expect("resolved Engage channel");
    let operations = create_channel_operations(ChannelAddressInput {
        adapter: resolved_channel.adapter.clone().expect("channel adapter"),
        channel_name: "engage".into(),
        metadata: None,
        runtime: runtime.runtime.clone(),
        turn_policy: Some(TurnPolicy::Queue),
        task_delivery_policy: None,
    });
    let args = RouteHandlerArgs {
        from: operations.from,
        resolve_session: operations.resolve_session.clone(),
        attach_session: create_attach_session_fn(
            runtime.runtime.clone(),
            SessionHandleMetadata::default(),
        ),
        to: Arc::new(|_, _| Err("no cross-channel authority".into())),
        params: Default::default(),
        wait_until: Arc::new(|_| {}),
        request_ip: None,
        extensions: Default::default(),
    };
    let handler = channel.routes[0].as_http().unwrap().handler.clone();
    let request = || {
        ChannelRequest::new(
            http::Method::POST,
            url::Url::parse("http://localhost/channels/engage/wake").unwrap(),
        )
    };
    let push = std::env::var("ENGAGE_E2E_PUSH").as_deref() == Ok("1");
    let callbacks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let callback_count = callbacks.clone();
    let callback_handler = handler.clone();
    let callback_args = args.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let callback_url = format!("http://{}/channels/engage", listener.local_addr().unwrap());
    let app = axum::Router::new().route(
        "/channels/engage/wake",
        axum::routing::post(move || {
            let handler = callback_handler.clone();
            let args = callback_args.clone();
            let callbacks = callback_count.clone();
            async move {
                callbacks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let request = ChannelRequest::new(
                    http::Method::POST,
                    url::Url::parse("http://localhost/channels/engage/wake").unwrap(),
                );
                match handler(request, args).await {
                    Ok(response) => (
                        response.status,
                        axum::Json(response.body_json::<serde_json::Value>().unwrap()),
                    ),
                    Err(_) => (
                        http::StatusCode::INTERNAL_SERVER_ERROR,
                        axum::Json(json!({"error":"delivery failed"})),
                    ),
                }
            }
        }),
    );
    let callback_server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    if push {
        agent
            .register_watcher(&json!({"url":callback_url,"watch":{"adam":{"tail":channel_name}}}))
            .await
            .unwrap();
    }
    let created=human.create_task(&json!({"channel":channel_name,"text":"Complete this task through the deterministic Adam tool and post proof"})).await.unwrap();
    let task = created["task"]["id"]
        .as_str()
        .or_else(|| created["message"]["id"].as_str())
        .or_else(|| created["id"].as_str())
        .expect("task ID")
        .to_owned();
    if !push {
        for _ in 0..12 {
            handler(request(), args.clone()).await.unwrap();
        }
    }

    let address = EngageThread {
        tenant: "runtime-fixture".into(),
        board: "scratch".into(),
        channel: channel_name,
        root: task.clone(),
    }
    .continuation();
    let mut resolved = None;
    for _ in 0..100 {
        resolved = (operations.resolve_session)(&address).await.unwrap();
        if resolved.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    if resolved.is_none() {
        let runs = runtime
            .engine
            .store()
            .list_runs(adam_workflow::store::ListRunsParams {
                limit: 1000,
                ..Default::default()
            })
            .await
            .unwrap();
        eprintln!(
            "runtime runs: {:?}",
            runs.data
                .iter()
                .map(|run| (&run.run_id, &run.status, &run.error))
                .collect::<Vec<_>>()
        );
    }
    let session = resolved.expect("channel owns a real session");
    let mut completed = false;
    for _ in 0..300 {
        let read = human.read_thread(&task).await.unwrap();
        if read["message"]["task"]["state"] == "completed"
            && read["replies"]
                .as_array()
                .is_some_and(|replies| replies.len() >= 2)
        {
            completed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(
        completed,
        "real worker must complete task and publish tool proof plus assistant reply"
    );
    human
        .reply(
            &task,
            "Continue the same conversation after reopening the receipt ledger.",
            &format!("human-{task}"),
        )
        .await
        .unwrap();
    let mut reopened = config;
    reopened.ledger = DeliveryLedger::open(&ledger_url).await.unwrap();
    let new_channel = engage_channel(reopened).unwrap();
    let handler = new_channel.routes[0].as_http().unwrap().handler.clone();
    if !push {
        for _ in 0..20 {
            handler(request(), args.clone()).await.unwrap();
        }
    }
    let followup = (operations.resolve_session)(&address)
        .await
        .unwrap()
        .expect("thread retains owner");
    assert_eq!(
        session.id, followup.id,
        "human followup must retain the actual durable Adam session"
    );
    let mut answered = false;
    for _ in 0..300 {
        let read = human.read_thread(&task).await.unwrap();
        if read["replies"]
            .as_array()
            .is_some_and(|replies| replies.len() >= 4)
        {
            answered = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(
        answered,
        "followup should receive an assistant response from the same session"
    );
    if push {
        assert!(
            callbacks.load(std::sync::atomic::Ordering::SeqCst) >= 2,
            "real HTTP wake callbacks must deliver task and followup"
        );
    }
    callback_server.abort();
    let _ = callback_server.await;
    runtime.shutdown().await;
}
