use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authored_inline_and_workflow_tools_reach_a_fresh_native_recipient_with_explicit_identity()
{
    use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
    let observed = Arc::new(HandoffObserved::default());
    let target = handoff_channel(observed.clone());
    let directory = handoff_directory();
    let store = Arc::new(
        adam_workflow::SqliteStore::open(directory.path().join("identity.sqlite"))
            .await
            .unwrap(),
    );
    let app = handoff_app(target.clone(), observed.clone()).with_store({
        let store = store.clone();
        move |_| store
    });
    let runtime = TestRuntime::start(app).await;
    let bundle = adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &adam_runtime::RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap();
    assert!(
        bundle
            .adapter_registry
            .adapters_by_kind
            .contains_key("channel:handoff")
    );
    let router = native_router(&runtime);
    let mut recipients = Vec::new();
    for (ordinal, command) in [
        "inline",
        "workflow",
        "background",
        "inline anonymous",
        "approved",
    ]
    .into_iter()
    .enumerate()
    {
        let mut input = RunInput::new(
            handoff_adapter().await.with_state(
                json!({"channelId":"origin-channel","threadTs":"origin-thread"})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
            Some(handoff_actor("alice")),
            RunInputMessage {
                message: Some(command.into()),
                state: Some(
                    json!({"channelId":"origin-channel","threadTs":"origin-thread"})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
                ..Default::default()
            },
            adam_protocol::RunMode::Task,
        );
        input.channel_name = Some("handoff".into());
        if command == "approved" {
            input.capabilities = Some(adam_protocol::SessionCapabilities {
                request_input: Some(true),
            });
        }
        input.continuation_token = Some(format!("sender-{ordinal}"));
        input.initiator_auth = Some(Some(handoff_actor("charlie")));
        let source = runtime
            .runtime
            .create_session(input)
            .await
            .unwrap()
            .session_id;
        if command == "approved" {
            let request = wait_native_approval(&runtime, &source).await;
            runtime
                .runtime
                .dispatch_session(
                    &source,
                    adam_protocol::SessionCommand::Send(adam_protocol::SendCommand {
                        auth: Some(Some(handoff_actor("bob"))),
                        payload: adam_protocol::DeliverPayload {
                            input_responses: Some(vec![adam_protocol::InputResponse {
                                request_id: request,
                                option_id: Some("approve".into()),
                                text: None,
                            }]),
                            ..Default::default()
                        },
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
        }
        let events = read_turn_events(&router, &source).await;
        assert!(
            events
                .iter()
                .any(|event| event["type"] == "message.completed"),
            "source {source} command {command}: {events:?}"
        );
        let recipient = wait_handoff_recipient(&runtime, &source).await;
        let received = read_turn_events(&router, &recipient).await;
        assert!(
            received
                .iter()
                .any(|event| event["type"] == "message.completed")
        );
        assert!(
            !recipients.contains(&recipient),
            "same provider call ID in a different sender session is a distinct operation"
        );
        recipients.push(recipient.clone());
        let senders = observed.senders.lock().unwrap().clone();
        let sender = senders
            .iter()
            .find(|sender| sender["session"] == source)
            .unwrap();
        assert_eq!(sender["auth"]["current"]["principalId"], "alice");
        assert_eq!(sender["auth"]["initiator"]["principalId"], "charlie");
        if command == "approved" {
            assert_eq!(
                sender["approvedBy"], "bob",
                "real authenticated approval grants only the original sending call"
            );
        }
        assert_eq!(sender["kind"], "channel:handoff");
        assert_eq!(sender["metadata"]["channelId"], "origin-channel");
        assert!(sender["token"].is_string());
        let targets = observed.recipients.lock().unwrap().clone();
        let target = targets
            .iter()
            .filter(|target| target["session"] == recipient)
            .collect::<Vec<_>>();
        assert_eq!(
            target.len(),
            1,
            "duplicate key is not a second native recipient model effect"
        );
        if command.contains("anonymous") {
            assert!(target[0]["auth"].is_null());
            assert!(target[0]["initiator"].is_null());
        } else {
            let recipient_principal = if command == "approved" { "dana" } else { "bob" };
            assert_eq!(target[0]["auth"]["principalId"], recipient_principal);
            assert_eq!(target[0]["initiator"]["principalId"], recipient_principal);
        }
        assert_eq!(
            target[0]["metadata"]["metadata"]["channelId"],
            "recipient-channel"
        );
        let admission = runtime.engine.store().get_run(&recipient).await.unwrap();
        assert_eq!(
            admission.input["input"]["context"],
            json!(["tool caller context"]),
            "{command}: actual admitted context"
        );
        assert_eq!(target[0]["title"], "Caller-owned recipient");
        assert_eq!(
            admission.input["input"]["history"],
            serde_json::to_value(tool_imported_history()).unwrap()
        );
        let imported: Vec<_> = target[0]["modelHistory"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|entry| {
                [
                    "tool prior user",
                    "tool prior assistant",
                    "tool caller context",
                    "recipient native handoff",
                ]
                .contains(&entry["text"].as_str().unwrap_or_default())
            })
            .cloned()
            .collect();
        assert_eq!(imported,json!([{"role":"user","text":"tool prior user"},{"role":"assistant","text":"tool prior assistant"},{"role":"user","text":"tool caller context"},{"role":"user","text":"recipient native handoff"}]).as_array().unwrap().clone(),"{command}: actual recipient history");

        assert!(
            target[0]["modelContext"]
                .as_array()
                .unwrap()
                .iter()
                .any(|text| text
                    .as_str()
                    .is_some_and(|value| value.contains("tool caller context"))),
            "{command}: actual model context {:?}; receives {:?}",
            target[0]["modelContext"],
            observed.receives.lock().unwrap()
        );
        assert!(target[0]["parent"].is_null());
        assert!(target[0]["schedule"].is_null());
        assert_eq!(target[0]["approved"], false);
    }
    let before = observed.receives.lock().unwrap().len();
    for kind in ["inline", "workflow", "background"] {
        let sender_before = observed.senders.lock().unwrap().len();
        let source = runtime
            .runtime
            .create_session(RunInput::new(
                handoff_adapter().await,
                Some(handoff_actor("alice")),
                RunInputMessage {
                    message: Some(format!("root-copy {kind}").into()),
                    ..Default::default()
                },
                adam_protocol::RunMode::Task,
            ))
            .await
            .unwrap()
            .session_id;
        read_turn_events(&router, &source).await;
        let child_id = observed.senders.lock().unwrap()[sender_before..]
            .iter()
            .find(|sender| sender["session"] != source)
            .unwrap()["session"]
            .as_str()
            .unwrap()
            .to_string();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if observed
                    .refused_sessions
                    .lock()
                    .unwrap()
                    .contains(&child_id)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual root copy reaches native delegation refusal");
    }
    assert_eq!(
        observed.receives.lock().unwrap().len(),
        before,
        "root-copy tools cannot enter receiver"
    );
    assert!(
        observed
            .refused
            .lock()
            .unwrap()
            .iter()
            .all(|error| error.contains("delegated"))
    );
    let receives = observed.receives.lock().unwrap().clone();
    assert_eq!(
        receives.len(),
        10,
        "each actual sender calls receive twice with the same explicit address key"
    );
    assert!(receives.iter().all(|receive| receive["fresh"] == true));
    runtime.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn typed_workflow_channel_step_cold_replay_adopts_the_original_recipient() {
    use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
    let directory = handoff_directory();
    let path = directory.path().join("tool-channel.sqlite");
    let observed = Arc::new(HandoffObserved::default());
    let target = handoff_channel(observed.clone());
    let store = Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap());
    let app = handoff_app(target.clone(), observed.clone()).with_store({
        let store = store.clone();
        move |_| store
    });
    let runtime = TestRuntime::start(app).await;
    let mut input = RunInput::new(
        handoff_adapter().await,
        Some(handoff_actor("alice")),
        RunInputMessage {
            message: Some("workflow cold".into()),
            state: Some(
                json!({"channelId":"cold-source","threadTs":"original"})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
            ..Default::default()
        },
        adam_protocol::RunMode::Task,
    );
    input.channel_name = Some("handoff".into());
    input.continuation_token = Some("cold-sender".into());
    input.initiator_auth = Some(Some(handoff_actor("charlie")));
    let source = runtime
        .runtime
        .create_session(input)
        .await
        .unwrap()
        .session_id;
    let token = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(token) = observed.cold_hook.lock().unwrap().clone() {
                return token;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("workflow completed the real channel step before parking at its webhook");
    assert_eq!(observed.receives.lock().unwrap().len(), 2);
    let source_steps = runtime
        .engine
        .store()
        .list_runs(adam_workflow::ListRunsParams {
            limit: 1000,
            ..Default::default()
        })
        .await
        .unwrap();
    let workflow = source_steps
        .data
        .iter()
        .find(|run| {
            run.input["session"]["id"] == source && run.input["toolName"] == "handoff_workflow"
        })
        .unwrap()
        .run_id
        .clone();
    let completed = runtime
        .engine
        .store()
        .list_steps(&workflow)
        .await
        .unwrap()
        .into_iter()
        .find(|step| step.step_name == "nativeChannelHandoff")
        .unwrap();
    assert_eq!(completed.status, adam_workflow::StepStatus::Completed);
    runtime.shutdown().await;
    drop(store);
    let store = Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap());
    let app = handoff_app(handoff_channel(observed.clone()), observed.clone()).with_store({
        let store = store.clone();
        move |_| store
    });
    let reopened = TestRuntime::start(app).await;
    reopened
        .engine
        .resume_hook(
            &token,
            json!({"method":"POST","url":"https://fixture.invalid/cold-release","body":"null"}),
        )
        .await
        .unwrap();
    let recipient = wait_handoff_recipient(&reopened, &source).await;
    let router = native_router(&reopened);
    read_turn_events(&router, &source).await;
    read_turn_events(&router, &recipient).await;
    assert_eq!(
        observed.receives.lock().unwrap().len(),
        2,
        "body replay adopts the committed step, so no receiver or send is reentered"
    );
    let native = reopened.engine.store().list_steps(&workflow).await.unwrap();
    let retained = native
        .iter()
        .find(|step| step.step_id == completed.step_id)
        .unwrap();
    assert_eq!(retained.output, completed.output);
    assert_eq!(retained.attempt, completed.attempt);
    let recipients = observed.recipients.lock().unwrap().clone();
    assert_eq!(
        recipients
            .iter()
            .filter(|row| row["session"] == recipient)
            .count(),
        1
    );
    reopened.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_channel_send_recovers_completion_faults_without_duplicate_recipient_effects() {
    use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
    use adam_workflow::testing::{ChaosMode, ChaosStore};
    for mode in [ChaosMode::BeforeCommit, ChaosMode::AfterCommit] {
        let directory = handoff_directory();
        let path = directory.path().join("completion-fault.sqlite");
        let observed = Arc::new(HandoffObserved::default());
        let pause = Arc::new(tokio::sync::Semaphore::new(0));
        *observed.pause_after_accept.lock().unwrap() = Some(pause.clone());
        let target = handoff_channel(observed.clone());
        let sqlite = Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap());
        let fault = Arc::new(ChaosStore::new(sqlite.clone(), usize::MAX, mode));
        let app = handoff_app(target.clone(), observed.clone()).with_store({
            let fault = fault.clone();
            move |_| fault
        });
        let runtime = TestRuntime::start(app).await;
        let mut input = RunInput::new(
            handoff_adapter().await,
            Some(handoff_actor("alice")),
            RunInputMessage {
                message: Some("workflow".into()),
                ..Default::default()
            },
            adam_protocol::RunMode::Task,
        );
        input.channel_name = Some("handoff".into());
        input.initiator_auth = Some(Some(handoff_actor("charlie")));
        let source = runtime
            .runtime
            .create_session(input)
            .await
            .unwrap()
            .session_id;
        let accepted = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(id) = observed.accepted_before_ack.lock().unwrap().clone() {
                    return id;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual recipient is accepted while its sending workflow step is still running");
        let runs = runtime
            .engine
            .store()
            .list_runs(adam_workflow::ListRunsParams {
                limit: 1000,
                ..Default::default()
            })
            .await
            .unwrap();
        let workflow = runs
            .data
            .iter()
            .find(|run| {
                run.input["session"]["id"] == source && run.input["toolName"] == "handoff_workflow"
            })
            .unwrap()
            .run_id
            .clone();
        let steps = runtime.engine.store().list_steps(&workflow).await.unwrap();
        assert!(
            steps
                .iter()
                .any(|step| step.step_name == "nativeChannelHandoff"
                    && step.status == adam_workflow::StepStatus::Running)
        );
        // Only this workflow run's next completion is selected; recipient/session writes
        // have different native run IDs. No guessed append ordinal is used.
        fault.arm_event_failure(&workflow, adam_workflow::EventType::StepCompleted, 1);
        pause.add_permits(1);
        tokio::time::timeout(Duration::from_secs(20), async {
            while fault.failures() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("exact native step completion fault is exercised");
        runtime.shutdown().await;
        fault.disarm();
        drop(fault);
        drop(sqlite);
        let sqlite = Arc::new(adam_workflow::SqliteStore::open(&path).await.unwrap());
        let app = handoff_app(handoff_channel(observed.clone()), observed.clone()).with_store({
            let sqlite = sqlite.clone();
            move |_| sqlite
        });
        let reopened = TestRuntime::start(app).await;
        let recipient = wait_handoff_recipient(&reopened, &source).await;
        assert_eq!(
            recipient, accepted,
            "recovery returns the independently accepted destination, not a replacement"
        );
        let router = native_router(&reopened);
        read_turn_events(&router, &source).await;
        read_turn_events(&router, &recipient).await;
        let effects = observed.recipients.lock().unwrap().clone();
        assert_eq!(
            effects
                .iter()
                .filter(|effect| effect["session"] == recipient)
                .count(),
            1
        );
        let receives = observed.receives.lock().unwrap().clone();
        assert!(
            receives
                .iter()
                .all(|receive| receive["key"] == receives[0]["key"]
                    && receive["target"] == receives[0]["target"])
        );
        let native = reopened.engine.store().list_steps(&workflow).await.unwrap();
        assert_eq!(
            native
                .iter()
                .filter(|step| step.step_name == "nativeChannelHandoff"
                    && step.status == adam_workflow::StepStatus::Completed)
                .count(),
            1
        );
        reopened.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelling_the_original_sender_does_not_withdraw_an_accepted_recipient() {
    use adam_channel::runtime::{RunInput, RunInputMessage, Runtime};
    use futures::StreamExt;
    let observed = Arc::new(HandoffObserved::default());
    let pause = Arc::new(tokio::sync::Semaphore::new(0));
    *observed.pause_after_accept.lock().unwrap() = Some(pause.clone());
    let target = handoff_channel(observed.clone());
    let runtime = TestRuntime::start(handoff_app(target.clone(), observed.clone())).await;
    let source = runtime
        .runtime
        .create_session(RunInput::new(
            handoff_adapter().await,
            Some(handoff_actor("alice")),
            RunInputMessage {
                message: Some("inline".into()),
                ..Default::default()
            },
            adam_protocol::RunMode::Task,
        ))
        .await
        .unwrap()
        .session_id;
    let recipient = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(id) = observed.accepted_before_ack.lock().unwrap().clone() {
                return id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("recipient was accepted before the sending tool received acknowledgement");
    let source_events = runtime
        .runtime
        .get_event_snapshot(&source, Default::default())
        .await
        .unwrap()
        .map(|event| serde_json::to_value(event.unwrap()).unwrap())
        .collect::<Vec<_>>()
        .await;
    let turn = source_events
        .iter()
        .find(|event| event["type"] == "turn.started")
        .unwrap()["data"]["turnId"]
        .as_str()
        .unwrap()
        .to_string();
    runtime
        .runtime
        .dispatch_session(
            &source,
            adam_protocol::SessionCommand::Cancel(adam_protocol::CancelCommand {
                turn_id: Some(turn.clone()),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    pause.add_permits(1);
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let events = runtime
                .runtime
                .get_event_snapshot(&source, Default::default())
                .await
                .unwrap()
                .map(|event| serde_json::to_value(event.unwrap()).unwrap())
                .collect::<Vec<_>>()
                .await;
            if events
                .iter()
                .any(|event| event["type"] == "turn.cancelled" && event["data"]["turnId"] == turn)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("only the original sender turn is cancelled");
    let router = native_router(&runtime);
    let destination = read_turn_events(&router, &recipient).await;
    assert!(
        destination
            .iter()
            .any(|event| event["type"] == "message.completed")
    );
    assert!(
        !destination
            .iter()
            .any(|event| event["type"] == "turn.cancelled")
    );
    assert_eq!(
        observed
            .recipients
            .lock()
            .unwrap()
            .iter()
            .filter(|row| row["session"] == recipient)
            .count(),
        1
    );
    runtime.shutdown().await;
}
