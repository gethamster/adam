//! Task-mode approval resumes the still-open native turn, including a client restored past it.

use super::*;
use adam_channel::runtime::{RunInput, RunInputMessage};
use adam_client::transport::{
    HttpTransport, Method, TransportError, TransportRequest, TransportResponse,
};

#[derive(Clone)]
struct RequestObservation {
    method: Method,
    url: String,
    body: Option<Value>,
}

struct ObservedTransport {
    native: ReqwestTransport,
    requests: Arc<Mutex<Vec<RequestObservation>>>,
}

impl HttpTransport for ObservedTransport {
    // HttpTransport uses async_trait's boxed Send future. Spell that signature here to keep
    // this fixture on the facade's existing dependencies; every request still uses reqwest.
    fn send<'life0, 'async_trait>(
        &'life0 self,
        request: TransportRequest,
    ) -> adam_definitions::BoxFuture<'async_trait, Result<TransportResponse, TransportError>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.requests.lock().unwrap().push(RequestObservation {
                method: request.method,
                url: request.url.clone(),
                body: request
                    .body
                    .as_ref()
                    .map(|body| serde_json::from_slice(body).unwrap()),
            });
            self.native.send(request).await
        })
    }
}

fn observed_client(fixture: &Fixture, requests: Arc<Mutex<Vec<RequestObservation>>>) -> Client {
    let mut options = ClientOptions::new(&fixture.host);
    options.headers = Some(HeadersValue::Static(vec![(HEADER.into(), "alice".into())]));
    options.redirect = Some(RedirectPolicy::Follow);
    let native = ReqwestTransport::new(
        reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap(),
    );
    Client::with_transport(
        options,
        Arc::new(ObservedTransport { native, requests }),
        Arc::new(TokioSleeper),
    )
}

fn query(url: &str, name: &str) -> Option<String> {
    url.split_once('?')?.1.split('&').find_map(|part| {
        let (key, value) = part.split_once('=')?;
        (key == name).then(|| value.to_string())
    })
}

async fn task_case(cold_attach: bool) {
    let gate = Arc::new(Gate::default());
    let configured_gate = gate.clone();
    let fixture = Fixture::start_with(move |app, observed| {
        let models = observed.clone();
        let model = MockModel::respond(move |request| {
            models.models.fetch_add(1, Ordering::SeqCst);
            if request
                .tool_results
                .iter()
                .any(|result| result.name == TOOL)
            {
                MockModelResponse::from("TASK-SETTLED")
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
        let runtime = fixture.runtime.as_ref().unwrap();
        let mut input = RunInput::new(
            adam_channel::ChannelAdapter::bare("http"), Some(actor("alice")),
            RunInputMessage { message: Some(UserContent::text("Prepare an authorized Task change.")), ..Default::default() },
            adam_protocol::RunMode::Task,
        );
        input.capabilities = Some(adam_protocol::SessionCapabilities { request_input: Some(true) });
        let mut task = bounded(runtime.create_session(input)).await;
        let session_id = task.session_id.clone();
        let initial = bounded(task.next_until("the actual Task approval request", |event| event["type"] == "input.requested")).await;
        assert_eq!(matching(&initial, "input.requested").len(), 1);

        // Wait for the actual opening turnStep result, rather than treating public request
        // emission as proof that the worker has committed its pending approval checkpoint.
        let opening = bounded(async {
            'found: loop {
                for step in runtime.steps(&session_id).await {
                    if step.step_name == "turnStep" && step.status == adam_workflow::StepStatus::Completed
                        && let Some(output) = step.output
                        && let Ok(result) = serde_json::from_value::<adam_session::session::turn_step_types::DurableStepResult>(output)
                        && result.is_park()
                    { break 'found result; }
                }
                tokio::task::yield_now().await;
            }
        }).await;
        assert_eq!(opening.fields.serialized_context["eve.mode"], "task");
        assert_eq!(opening.fields.serialized_context["eve.auth"]["principalId"], "alice");
        let owner = runtime.engine.store().get_run(&session_id).await.unwrap();
        assert_eq!(owner.run_id, session_id);
        assert_eq!(owner.input["serializedContext"]["eve.mode"], "task");
        assert!(!owner.status.is_terminal(), "native Task must still await the answer");
        let before = fixture.history(&session_id).await;
        let starts = matching(&before, "turn.started");
        assert_eq!(starts.len(), 1);
        let original_turn = starts[0]["data"]["turnId"].as_str().unwrap().to_string();
        assert_eq!(original_turn, "turn_0");
        assert_eq!(opening.fields.session_state.emission_state.turn_id, original_turn);
        assert!(matching(&before, "turn.completed").is_empty(), "Task approval keeps its opening turn active");
        assert!(matching(&before, "turn.cancelled").is_empty());
        assert!(matching(&before, "session.completed").is_empty());
        let asks = matching(&before, "input.requested");
        assert_eq!(asks.len(), 1);
        let request = asks[0]["data"]["requests"][0]["requestId"].as_str().unwrap().to_string();
        assert_eq!(gate.started.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
        drop(task);

        let requests = Arc::new(Mutex::new(Vec::new()));
        let client = observed_client(&fixture, requests.clone());
        let index = if cold_attach { before.len() as i64 } else { 0 };
        if cold_attach { assert!(index > 0); }
        let session = client.sessions.attach(&session_id, Some(index)).unwrap();
        assert_eq!(session.state().stream_index, index);
        let answer = bounded(session.respond(response(&request, "approve"), RespondTurnOptions {
            headers: Some(vec![(HEADER.into(), "bob".into())]), ..Default::default()
        })).await.unwrap();
        let delivery = answer.delivery_id.clone().expect("native accepted approval delivery");
        let mut stream = answer.events();
        let mut seen = Vec::new();
        bounded(async {
            while let Some(event) = stream.next().await {
                let value = serde_json::to_value(event.unwrap()).unwrap();
                let resolved = value["type"] == "input.resolved";
                seen.push(value);
                if resolved { return; }
            }
            panic!("native Task answer ended before its actual input.resolved");
        }).await;
        let resolved = matching(&seen, "input.resolved");
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0]["data"]["turnId"], original_turn);
        assert_eq!(resolved[0]["data"]["resolutions"][0]["requestId"], request);
        assert_eq!(resolved[0]["data"]["resolutions"][0]["outcome"], "approved");
        assert!(resolved[0]["meta"]["deliveryIds"].as_array().unwrap().contains(&json!(delivery)));
        assert!(matching(&seen, "turn.started").is_empty(), "no new Task turn is required to execute the approved call");
        bounded(gate.entered.notified()).await;
        assert_eq!(gate.active.load(Ordering::SeqCst), 1);
        assert_eq!(gate.started.load(Ordering::SeqCst), 1);
        let live = fixture.history(&session_id).await;
        assert_eq!(matching(&live, "turn.started").len(), 1);
        assert!(matching(&live, "turn.completed").is_empty());


        assert_eq!(bounded(answer.cancel()).await.unwrap(), CancelTurnResult::Accepted { session_id: session_id.clone() });
        for event in bounded(stream.collect::<Vec<_>>()).await {
            seen.push(serde_json::to_value(event.unwrap()).unwrap());
        }
        bounded(async {
            while gate.retired.load(Ordering::SeqCst) != 1 { tokio::task::yield_now().await; }
        }).await;
        // All retirement assertions precede Fixture::close; shutdown cannot satisfy this proof.
        assert_eq!(gate.active.load(Ordering::SeqCst), 0);
        assert_eq!(gate.started.load(Ordering::SeqCst), 1);
        assert_eq!(gate.retired.load(Ordering::SeqCst), 1);
        assert!(gate.saw_cancel.load(Ordering::SeqCst));
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 1);
        assert!(matching(&seen, "turn.started").is_empty());
        let cancelled = matching(&seen, "turn.cancelled");
        assert_eq!(cancelled.len(), 1);
        assert_eq!(cancelled[0]["data"]["turnId"], original_turn);
        assert_eq!(matching(&seen, "input.resolved").len(), 1);
        assert_eq!(bounded(answer.cancel()).await.unwrap(), CancelTurnResult::NoActiveTurn);
        if cold_attach {
            assert!(requests.lock().unwrap().iter().any(|request| {
                request.method == Method::Get && request.url.split('?').next().unwrap().ends_with("/stream")
                    && query(&request.url, "includeTailIndex").as_deref() == Some("1")
                    && query(&request.url, "startIndex").is_none_or(|index| index == "0")
            }), "restored positive-cursor client must reconstruct the finite lifecycle prefix from index0");
        }
        let cancels = requests.lock().unwrap().iter().filter(|request| request.method == Method::Post && request.url.ends_with("/cancel")).cloned().collect::<Vec<_>>();
        assert_eq!(cancels.len(), 1);
        assert_eq!(cancels[0].body.as_ref().unwrap()["turnId"], original_turn);
        let policies = fixture.observed.policies.lock().unwrap().clone();
        assert_eq!(policies.len(), 1);
        assert_eq!(policies[0].request, request);
        assert_eq!(policies[0].requester.as_deref(), Some("alice"));
        assert_eq!(policies[0].responder, "bob");
        assert_eq!(policies[0].decision, ApprovalResponseKind::Approve);
    }).catch_unwind().await;
    fixture.close().await;
    if let Err(panic) = checked {
        std::panic::resume_unwind(panic);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn task_answer_cancel_uses_the_still_active_turn_for_fresh_and_restored_clients() {
    for cold_attach in [false, true] {
        task_case(cold_attach).await;
    }
}
