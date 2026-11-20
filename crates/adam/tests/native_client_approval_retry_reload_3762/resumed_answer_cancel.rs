//! Real answer POST/InputResolved/client cancellation while the resumed approved tool is live.

use super::*;
use std::sync::atomic::AtomicBool;

#[path = "resumed_answer_cancel/task.rs"]
mod task;

#[derive(Default)]
struct Gate {
    entered: tokio::sync::Notify,
    started: AtomicUsize,
    active: AtomicUsize,
    retired: AtomicUsize,
    saw_cancel: AtomicBool,
}

struct ActiveTool {
    gate: Arc<Gate>,
    abort: adam_definitions::context::CancelToken,
}

impl Drop for ActiveTool {
    fn drop(&mut self) {
        self.gate
            .saw_cancel
            .store(self.abort.is_cancelled(), Ordering::SeqCst);
        self.gate.active.fetch_sub(1, Ordering::SeqCst);
        self.gate.retired.fetch_add(1, Ordering::SeqCst);
    }
}

fn gated_tool(observed: Arc<Observations>, gate: Arc<Gate>) -> ToolDefinition {
    let original = tool(observed);
    let mut gated = ToolDefinition::new(
        original.description,
        original.input_schema,
        Arc::new(move |input, ctx| {
            let gate = gate.clone();
            Box::pin(async move {
                assert_eq!(input, json!({"service":"api"}));
                assert_eq!(ctx.call_id(), CALL);
                assert_eq!(
                    ctx.session()
                        .auth
                        .current
                        .as_ref()
                        .map(|p| p.principal_id.as_str()),
                    Some("alice")
                );
                assert_eq!(
                    ctx.session()
                        .auth
                        .initiator
                        .as_ref()
                        .map(|p| p.principal_id.as_str()),
                    Some("alice")
                );
                let _active = ActiveTool {
                    gate: gate.clone(),
                    abort: ctx.abort().clone(),
                };
                gate.active.fetch_add(1, Ordering::SeqCst);
                gate.started.fetch_add(1, Ordering::SeqCst);
                gate.entered.notify_one();
                ctx.abort().cancelled().await;
                Err(adam_definitions::tool::ToolError::message(
                    "Local fixture tool cancelled.",
                ))
            })
        }),
    );
    gated.approval = original.approval;
    gated
}

fn client(fixture: &Fixture) -> Client {
    let mut options = ClientOptions::new(&fixture.host);
    options.headers = Some(HeadersValue::Static(vec![(HEADER.into(), "alice".into())]));
    options.redirect = Some(RedirectPolicy::Follow);
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    Client::with_transport(
        options,
        Arc::new(ReqwestTransport::new(http)),
        Arc::new(TokioSleeper),
    )
}

async fn stage<F: Future>(label: &str, future: F) -> F::Output {
    eprintln!("native resumed-cancel stage={label} start");
    let value = bounded(future).await;
    eprintln!("native resumed-cancel stage={label} completed");
    value
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn answer_response_cancels_its_genuinely_resumed_approval_turn_and_retires_the_tool_once() {
    let gate = Arc::new(Gate::default());
    let configured_gate = gate.clone();
    let followup_seen = Arc::new(AtomicUsize::new(0));
    let model_followup_seen = followup_seen.clone();
    let drained_results = Arc::new(AtomicUsize::new(0));
    let model_drained_results = drained_results.clone();
    let mut fixture = Fixture::start_with(move |app, observed| {
        let models = observed.clone();
        let model = MockModel::respond(move |request| {
            models.models.fetch_add(1, Ordering::SeqCst);
            if request.last_user_message.as_deref() == Some("AFTER-CANCEL") {
                assert!(
                    request
                        .user_messages
                        .iter()
                        .any(|text| text == "AFTER-CANCEL")
                );
                model_followup_seen.fetch_add(1, Ordering::SeqCst);
                MockModelResponse::from("SESSION-STILL-USABLE")
            } else if let Some(result) = request
                .tool_results
                .iter()
                .find(|result| result.name == TOOL)
            {
                assert_eq!(result.id, CALL);
                assert!(result.is_error);
                assert_eq!(result.output, json!("Local fixture tool cancelled."));
                model_drained_results.fetch_add(1, Ordering::SeqCst);
                MockModelResponse::from("CANCELLED-RESULT-ACKNOWLEDGED")
            } else {
                MockModelResponse {
                    tool_calls: vec![MockModelToolCall {
                        name: TOOL.into(),
                        input: Some(json!({"service":"api"})),
                        id: Some(CALL.into()),
                    }],
                    ..Default::default()
                }
            }
        });
        TestApp {
            tools: vec![(TOOL.into(), Arc::new(gated_tool(observed, configured_gate)))],
            ..app
        }
        .with_model(Arc::new(model) as SharedModel)
    })
    .await;
    let checked = AssertUnwindSafe(async {
        let client = client(&fixture);
        let created = stage(
            "create",
            client.sessions.create(
                UserContent::text("Prepare an authorized change."),
                SendTurnOptions::default(),
            ),
        )
        .await
        .unwrap();
        let session = created.session;
        let session_id = session.state().session_id;
        let first = stage("initial_waiting", created.response.result::<Value>())
            .await
            .unwrap();
        assert_eq!(
            first.status,
            adam_client::session_utils::TurnStatus::Waiting
        );
        let before = fixture.history(&session_id).await;
        let starts = matching(&before, "turn.started");
        assert_eq!(starts.len(), 1);
        let original_turn = starts[0]["data"]["turnId"].as_str().unwrap().to_string();
        let asks = matching(&before, "input.requested");
        assert_eq!(asks.len(), 1);
        let request = asks[0]["data"]["requests"][0]["requestId"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(gate.started.load(Ordering::SeqCst), 0);
        let answer = stage(
            "respond",
            session.respond(
                response(&request, "approve"),
                RespondTurnOptions {
                    headers: Some(vec![(HEADER.into(), "bob".into())]),
                    ..Default::default()
                },
            ),
        )
        .await
        .unwrap();
        let delivery = answer
            .delivery_id
            .clone()
            .expect("actual accepted answer delivery ID");
        let mut stream = answer.events();
        let mut seen = Vec::new();
        stage("resumed_turn_started", async {
            while let Some(event) = stream.next().await {
                let event = event.unwrap();
                let event = serde_json::to_value(event).unwrap();
                let started = event["type"] == "turn.started";
                seen.push(event);
                if started {
                    break;
                }
            }
        })
        .await;
        let resolved = matching(&seen, "input.resolved");
        assert_eq!(
            resolved.len(),
            1,
            "actual approval resolution must identify the response"
        );
        assert_eq!(resolved[0]["data"]["turnId"], original_turn);
        assert_eq!(resolved[0]["data"]["resolutions"][0]["requestId"], request);
        assert_eq!(resolved[0]["data"]["resolutions"][0]["outcome"], "approved");
        assert!(
            resolved[0]["meta"]["deliveryIds"]
                .as_array()
                .unwrap()
                .contains(&json!(delivery))
        );
        let resumed_starts = matching(&seen, "turn.started");
        assert_eq!(
            resumed_starts.len(),
            1,
            "native Conversation opens the real execution turn after resolving the old approval"
        );
        let resumed_turn = resumed_starts[0]["data"]["turnId"]
            .as_str()
            .unwrap()
            .to_string();
        assert_ne!(
            resumed_turn, original_turn,
            "historical resolution must not identify the new execution turn"
        );
        stage("tool_entered", gate.entered.notified()).await;
        assert_eq!(gate.active.load(Ordering::SeqCst), 1);
        assert_eq!(
            stage("cancel_ack", answer.cancel()).await.unwrap(),
            CancelTurnResult::Accepted {
                session_id: session_id.clone()
            }
        );
        // An accepted command alone is insufficient: keep consuming through actual settlement.
        let tail = stage("stream_boundary", stream.collect::<Vec<_>>()).await;
        for event in tail {
            seen.push(serde_json::to_value(event.unwrap()).unwrap());
        }
        let ended = stage("owner_retired", async {
            loop {
                let all = fixture.history(&session_id).await;
                if gate.retired.load(Ordering::SeqCst) == 1
                    && all.last().is_some_and(|e| e["type"] == "session.waiting")
                {
                    break all;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(gate.started.load(Ordering::SeqCst), 1);
        assert_eq!(gate.active.load(Ordering::SeqCst), 0);
        assert_eq!(gate.retired.load(Ordering::SeqCst), 1);
        assert!(gate.saw_cancel.load(Ordering::SeqCst));
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
        assert_eq!(matching(&ended, "turn.started").len(), 2);
        let cancelled = matching(&ended, "turn.cancelled");
        assert_eq!(cancelled.len(), 1);
        assert_eq!(cancelled[0]["data"]["turnId"], resumed_turn);
        assert!(matching(&ended, "turn.failed").is_empty());
        assert!(matching(&ended, "session.failed").is_empty());
        assert_eq!(matching(&ended, "input.resolved").len(), 1);
        assert_eq!(matching(&ended, "approval.settled").len(), 1);
        assert!(
            matching(&ended, "action.result")
                .iter()
                .filter(|event| event["data"]["result"]["callId"] == CALL)
                .count()
                <= 1
        );
        assert_eq!(
            stage("cancel_after_boundary", answer.cancel())
                .await
                .unwrap(),
            CancelTurnResult::NoActiveTurn
        );
        let policies = fixture.observed.policies.lock().unwrap().clone();
        assert_eq!(policies.len(), 1);
        assert_eq!(policies[0].request, request);
        assert_eq!(policies[0].requester.as_deref(), Some("alice"));
        assert_eq!(policies[0].responder, "bob");
        assert_eq!(policies[0].decision, ApprovalResponseKind::Approve);
        let followup = stage(
            "followup_send",
            session.send(
                UserContent::text("AFTER-CANCEL"),
                SendTurnOptions::default(),
            ),
        )
        .await
        .unwrap();
        let followup_delivery = followup
            .delivery_id
            .clone()
            .expect("follow-up accepted delivery");
        let result = stage("followup_result", followup.result::<Value>())
            .await
            .unwrap();
        assert_eq!(result.message.as_deref(), Some("SESSION-STILL-USABLE"));
        assert_eq!(followup_seen.load(Ordering::SeqCst), 1);
        assert_eq!(drained_results.load(Ordering::SeqCst), 1);
        let final_history = fixture.history(&session_id).await;
        assert_eq!(matching(&final_history, "turn.started").len(), 3);
        let received = matching(&final_history, "message.received");
        let followup_received = received
            .into_iter()
            .filter(|event| {
                event["data"]["kind"].is_null()
                    && event["data"]["message"] == "AFTER-CANCEL"
                    && event["meta"]["deliveryIds"]
                        .as_array()
                        .is_some_and(|ids| ids.contains(&json!(followup_delivery)))
            })
            .collect::<Vec<_>>();
        assert_eq!(
            followup_received.len(),
            1,
            "one accepted ordinary follow-up publishes one received event"
        );
        let followup_turn = followup_received[0]["data"]["turnId"].as_str().unwrap();
        assert_eq!(followup_turn, "turn_2");
        let drain = final_history
            .iter()
            .position(|event| {
                event["type"] == "message.completed"
                    && event["data"]["message"] == "CANCELLED-RESULT-ACKNOWLEDGED"
            })
            .unwrap();
        let publication = final_history
            .iter()
            .position(|event| event == followup_received[0])
            .unwrap();
        assert!(
            drain < publication,
            "queued input is published after the cancelled-result drain"
        );
        assert_eq!(matching(&final_history, "input.requested").len(), 1);
        assert_eq!(gate.started.load(Ordering::SeqCst), 1);
        assert_eq!(gate.retired.load(Ordering::SeqCst), 1);
        (
            session_id,
            final_history,
            fixture
                .database
                .pool()
                .connect_options()
                .get_filename()
                .to_path_buf(),
        )
    })
    .catch_unwind()
    .await;
    if checked.is_err() {
        eprintln!(
            "native resumed-cancel PRE-CLOSE gate started={} active={} retired={} saw_cancel={}",
            gate.started.load(Ordering::SeqCst),
            gate.active.load(Ordering::SeqCst),
            gate.retired.load(Ordering::SeqCst),
            gate.saw_cancel.load(Ordering::SeqCst)
        );
    }
    let observed = fixture.observed.clone();
    // Preserve the task-owned database across Fixture::close, which otherwise drops its
    // temporary directory. Diagnostic mode already retains its directory externally.
    let directory = fixture._directory.take();
    fixture.close().await;
    let (session_id, history, path) = match checked {
        Ok(proof) => proof,
        Err(panic) => std::panic::resume_unwind(panic),
    };
    // Keep the large direct-engine replay orchestration off the native test stack.
    Box::pin(replay_completed_followup(
        session_id,
        history,
        path,
        observed,
        gate,
        followup_seen,
        drained_results,
    ))
    .await;
    drop(directory);
}

async fn replay_completed_followup(
    session_id: String,
    history: Vec<Value>,
    path: std::path::PathBuf,
    observed: Arc<Observations>,
    gate: Arc<Gate>,
    followup_seen: Arc<AtomicUsize>,
    drained_results: Arc<AtomicUsize>,
) {
    let models = observed.models.load(Ordering::SeqCst);
    let policies = observed.policies.lock().unwrap().clone();
    let database = Arc::new(SqliteStore::open(&path).await.unwrap());
    let store = database.clone();
    let replay_models = observed.clone();
    let model = MockModel::respond(move |_| {
        replay_models.models.fetch_add(1, Ordering::SeqCst);
        MockModelResponse::from("UNEXPECTED-REPLAY-MODEL-CALL")
    });
    let runtime = TestRuntime::start(
        TestApp::named("native-client-3762")
            .with_tool(TOOL, gated_tool(observed.clone(), gate.clone()))
            .with_model(Arc::new(model) as SharedModel)
            .with_store(move |_| store),
    )
    .await;
    let checked = AssertUnwindSafe(async {
        stage("sqlite_replay_park", async {
            loop {
                match Box::pin(runtime.engine.drive(&session_id)).await.unwrap() {
                    adam_workflow::ExecutionOutcome::LeaseLost => tokio::task::yield_now().await,
                    adam_workflow::ExecutionOutcome::Parked { .. } => break,
                    other => panic!(
                        "completed conversational follow-up must replay to its existing park: {other:?}"
                    ),
                }
            }
        })
        .await;
        let snapshot = runtime
            .runtime
            .get_event_snapshot(&session_id, Default::default())
            .await
            .unwrap();
        let replayed = bounded(
            snapshot
                .map(|event| serde_json::to_value(event.unwrap()).unwrap())
                .collect::<Vec<_>>(),
        )
        .await;
        assert_eq!(
            replayed, history,
            "SQLite reopen preserves exact event IDs, ordering, and delivery identities"
        );
        assert_eq!(observed.models.load(Ordering::SeqCst), models);
        assert_eq!(observed.effects.load(Ordering::SeqCst), 0);
        assert_eq!(*observed.policies.lock().unwrap(), policies);
        assert_eq!(gate.started.load(Ordering::SeqCst), 1);
        assert_eq!(gate.retired.load(Ordering::SeqCst), 1);
        assert_eq!(gate.active.load(Ordering::SeqCst), 0);
        assert_eq!(followup_seen.load(Ordering::SeqCst), 1);
        assert_eq!(drained_results.load(Ordering::SeqCst), 1);
        let step = runtime
            .steps(&session_id)
            .await
            .into_iter()
            .rfind(|step| {
                step.step_name == "turnStep" && step.status == adam_workflow::StepStatus::Completed
            })
            .expect("actual replayed durable follow-up checkpoint");
        let state = serde_json::from_value::<
            adam_session::session::turn_step_types::DurableStepResult,
        >(step.output.expect("completed turnStep output"))
        .unwrap();
        let history = serde_json::to_value(&state.fields.session_state.session().history).unwrap();
        let user_count = history
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["role"] == "user" && message["content"] == "AFTER-CANCEL")
            .count();
        assert_eq!(user_count, 1, "replay retains one actual model-history insertion");
    })
    .catch_unwind()
    .await;
    runtime.shutdown().await;
    database.pool().close().await;
    if let Err(panic) = checked {
        std::panic::resume_unwind(panic);
    }
}
