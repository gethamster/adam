//! Real owned HTTP/native delivery publication, independent observation, and cold SQLite reads.

use super::end_control::{client, owner_is_alice, ready, session_ids, terminal};
use super::*;
use adam_client::{
    Delivery, DeliveryAnswer, DeliveryCancelTarget, DeliveryCommandOptions, DeliveryReadOptions,
    DeliveryRespondOptions, DeliverySendOptions, DeliveryStore, DeliveryStoreInit,
};
use adam_protocol::{
    DeliveryOutcome, DeliveryReceipt, DeliveryResult, DeliverySessionState, RequestStatus,
    SessionStreamFact, SessionStreamVersion27,
};
use adam_workflow::testing::{ChaosMode, ChaosStore};
use adam_workflow::{
    Event, EventData, EventType, PUBLICATION_RECEIPTS_STREAM, SESSION_LINES_STREAM,
    SessionJournalRecord, SessionNativeSource, WorldStore,
};

type FaultHandle = Arc<Mutex<Option<Arc<ChaosStore>>>>;

impl Fixture {
    /// This mode alone authorizes Alice's actual tool approval and retains the native journal.
    pub(super) async fn start_delivery(
        directory: tempfile::TempDir,
        fault: Option<(ChaosMode, FaultHandle)>,
    ) -> Self {
        Self::start_with_routes(
            move |app, observed| configure_delivery_app(app, observed, fault),
            true,
            Some(directory),
        )
        .await
    }
}

fn configure_delivery_app(
    app: TestApp,
    observed: Arc<Observations>,
    fault: Option<(ChaosMode, FaultHandle)>,
) -> TestApp {
    use adam_definitions::agent::{
        AgentDefinition, Experimental, WorkflowConfig, WorkflowRetention,
    };
    let mut definition = tool(observed.clone());
    let Some(Approval::Configured { response, .. }) = &mut definition.approval else {
        unreachable!()
    };
    *response = Some(Arc::new(move |ctx| {
        let observed = observed.clone();
        Box::pin(async move {
            assert_eq!(ctx.request.tool_name, TOOL);
            assert_eq!(ctx.request.tool_input, Some(json!({"service":"api"})));
            assert_eq!(
                ctx.session
                    .initiator
                    .as_ref()
                    .map(|auth| auth.principal_id.as_str()),
                Some("alice")
            );
            observed.policies.lock().unwrap().push(PolicyObservation {
                request: ctx.request.request_id.clone(),
                call: ctx.request.call_id.clone(),
                requester: ctx
                    .request
                    .principal
                    .as_ref()
                    .map(|auth| auth.principal_id.clone()),
                responder: ctx.responder.principal_id.clone(),
                decision: ctx.response.decision,
            });
            Ok(
                if ctx.responder.principal_id == "alice"
                    && ctx.response.decision == ApprovalResponseKind::Approve
                {
                    ApprovalResponseDecision::Allowed
                } else {
                    ApprovalResponseDecision::Rejected {
                        reason: "Only Alice approves this delivery fixture.".into(),
                    }
                },
            )
        })
    }));
    let tools = app
        .tools
        .iter()
        .filter(|(name, _)| name != TOOL)
        .cloned()
        .collect();
    let mut app = TestApp { tools, ..app }.with_tool(TOOL, definition);
    let agent = AgentDefinition {
        experimental: Some(Experimental {
            workflow: Some(WorkflowConfig {
                retention: Some(WorkflowRetention::Default),
                ..Default::default()
            }),
        }),
        ..AgentDefinition::new(app.model.clone())
    };
    if let Some((mode, output)) = fault {
        // Compose the fixture's actual file store; replacing this wrapper with the
        // TestRuntime default would stop testing fixture.database altogether.
        let original = app
            .store_wrapper
            .take()
            .expect("existing SQLite fixture wrapper");
        app = app.with_store(move |inner| {
            let wrapped = Arc::new(ChaosStore::new(original(inner), usize::MAX, mode));
            *output.lock().unwrap() = Some(wrapped.clone());
            wrapped
        });
    }
    app.with_agent(agent)
}

pub(super) fn command(key: &str) -> DeliveryCommandOptions {
    DeliveryCommandOptions {
        idempotency_key: Some(key.into()),
        ..Default::default()
    }
}
fn send_options(key: &str) -> DeliverySendOptions {
    DeliverySendOptions {
        idempotency_key: Some(key.into()),
        ..Default::default()
    }
}
pub(super) fn answer(interaction: &str, option: &str) -> Vec<DeliveryAnswer> {
    vec![DeliveryAnswer {
        interaction_id: interaction.into(),
        option_id: Some(option.into()),
        text: None,
    }]
}
pub(super) async fn result(delivery: &Delivery) -> DeliveryResult<Value> {
    bounded(delivery.result(DeliveryReadOptions::default()))
        .await
        .unwrap()
}
async fn facts(delivery: &Delivery) -> Vec<SessionStreamFact> {
    bounded(
        delivery
            .stream(DeliveryReadOptions::default())
            .collect::<Vec<_>>(),
    )
    .await
    .into_iter()
    .collect::<Result<_, _>>()
    .unwrap()
}
pub(super) async fn native_ingress_ids(fixture: &Fixture, id: &str) -> Vec<String> {
    chunks(fixture, id, PUBLICATION_RECEIPTS_STREAM)
        .await
        .iter()
        .enumerate()
        .filter_map(|(index, bytes)| {
            match SessionJournalRecord::decode(bytes, index as u64).unwrap() {
                SessionJournalRecord::NativeIngress(record) => Some(record.event_id),
                _ => None,
            }
        })
        .collect()
}

/// A previous authenticated acceptance warms this Runtime's advisory owner descriptor. Every
/// later HTTP command still authenticates against the actual pinned Session owner.
async fn denied_after_owned_acceptance(fixture: &Fixture, id: &str, interaction: &str) {
    let source_ids = |events: &[Event]| {
        events
            .iter()
            .filter(|event| matches!(event.data, EventData::HookReceived { .. }))
            .map(|event| event.event_id.clone())
            .collect::<Vec<_>>()
    };
    let before = source_ids(&native(fixture, id).await);
    let admissions = native_ingress_ids(fixture, id).await;
    let sessions = session_ids(fixture).await;
    let models = fixture.observed.models.load(Ordering::SeqCst);
    let effects = fixture.observed.effects.load(Ordering::SeqCst);
    let policies = fixture.observed.policies.lock().unwrap().len();
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap();
    let commands = [
        (
            "send",
            "",
            json!({"message":"A foreign cache hit must not enter."}),
        ),
        (
            "respond",
            "",
            json!({"answers":[{"interactionId":interaction,"optionId":"approve"}]}),
        ),
        ("cancel", "/cancel", json!({})),
        ("clear", "/clear", json!({})),
        ("compact", "/compact", json!({})),
        ("end", "/end", json!({})),
    ];
    for (caller, status) in [(Some("bob"), 403), (None, 401)] {
        for (operation, suffix, body) in &commands {
            let mut request = http
                .post(format!("{}/eve/v1/session/{id}{suffix}", fixture.host))
                .header("x-eve-stream-version", "27")
                .json(body);
            if let Some(caller) = caller {
                request = request.header(HEADER, caller);
            }
            let response = bounded(request.send()).await.unwrap();
            assert_eq!(
                response.status().as_u16(),
                status,
                "{operation} must check the current authenticated owner after Alice warmed routing"
            );
            assert_eq!(
                source_ids(&native(fixture, id).await),
                before,
                "denied {operation} must not commit HookReceived/native admission"
            );
            assert_eq!(
                native_ingress_ids(fixture, id).await,
                admissions,
                "denied {operation} cannot register native delivery admission"
            );
            assert_eq!(
                session_ids(fixture).await,
                sessions,
                "denied {operation} cannot create a replacement"
            );
            assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models);
            assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), effects);
            assert_eq!(fixture.observed.policies.lock().unwrap().len(), policies);
        }
    }
}

fn count(facts: &[SessionStreamFact], kind: &str, receipt: &DeliveryReceipt) -> usize {
    facts
        .iter()
        .filter(|fact| {
            fact.record.record_type == kind && fact.record.data["deliveryId"] == receipt.delivery_id
        })
        .count()
}
pub(super) async fn native(fixture: &Fixture, id: &str) -> Vec<Event> {
    adam_workflow::load_all_events(fixture.database.as_ref(), id)
        .await
        .unwrap()
}
pub(super) async fn chunks(
    fixture: &Fixture,
    id: &str,
    name: &str,
) -> Vec<tokio_util::bytes::Bytes> {
    let tail = fixture
        .database
        .stream_info(id, name)
        .await
        .unwrap()
        .tail_index;
    let mut offset = 0;
    let mut chunks = Vec::new();
    while offset <= tail {
        let page = fixture
            .database
            .stream_chunks(id, name, offset as u64, 256)
            .await
            .unwrap();
        assert_eq!(page.start_index, offset as u64);
        assert!(!page.chunks.is_empty());
        offset += page.chunks.len() as i64;
        chunks.extend(page.chunks);
    }
    assert_eq!(chunks.len() as i64, tail + 1);
    chunks
}

fn native_source_principal(
    events: &[Event],
    source: &SessionNativeSource,
) -> Option<adam_workflow::SessionProjectionPrincipal> {
    let event_id = match source {
        SessionNativeSource::Initial { event_id, .. }
        | SessionNativeSource::Inbox { event_id, .. } => event_id,
    };
    let event = events
        .iter()
        .find(|event| &event.event_id == event_id)
        .expect("exact original native principal source");
    let auth = match (source, &event.data) {
        (SessionNativeSource::Initial { .. }, EventData::RunCreated { input, .. }) => input
            .get("serializedContext")
            .and_then(|context| context.get("eve.auth")),
        (SessionNativeSource::Inbox { .. }, EventData::HookReceived { payload, .. }) => {
            payload.get("auth")
        }
        _ => panic!("native principal source kind differs"),
    };
    auth.filter(|auth| !auth.is_null()).map(|auth| {
        let auth: adam_protocol::SessionAuthContext =
            serde_json::from_value(auth.clone()).expect("original native caller");
        adam_workflow::SessionProjectionPrincipal {
            id: auth.principal_id,
            principal_type: auth.principal_type,
            issuer: auth.issuer,
        }
    })
}

/// Strict receipt framing and exact native source positions are the proof, not client labels.
pub(super) async fn evidence(fixture: &Fixture, id: &str, label: &str) -> Value {
    let events = native(fixture, id).await;
    let raw = chunks(fixture, id, PUBLICATION_RECEIPTS_STREAM).await;
    let mut journal = Vec::new();
    for (position, bytes) in raw.iter().enumerate() {
        let record = SessionJournalRecord::decode(bytes, position as u64).unwrap();
        match &record {
            SessionJournalRecord::NativeStart(record)
            | SessionJournalRecord::NativeIngress(record)
            | SessionJournalRecord::NativeTerminal(record) => {
                let event = events
                    .iter()
                    .find(|event| event.event_id == record.event_id)
                    .expect("actual native publication source");
                assert_eq!(event.slot, record.event_slot);
                for registered in &record.registered {
                    assert_eq!(
                        registered.principal,
                        native_source_principal(&events, &registered.source),
                        "private principal must match the exact original native caller"
                    );
                    let event_id = match &registered.source {
                        SessionNativeSource::Initial { event_id, .. } => event_id,
                        SessionNativeSource::Inbox {
                            event_id, hook_id, ..
                        } => {
                            assert!(events.iter().any(|source| source.event_id == *event_id
                                && source.correlation_id.as_ref() == Some(hook_id)
                                && matches!(
                                    source.data,
                                    EventData::HookReceived {
                                        expected_purpose: Some(
                                            adam_workflow::HookPurpose::SessionInbox
                                        ),
                                        ..
                                    }
                                )));
                            event_id
                        }
                    };
                    assert!(events.iter().any(|source| source.event_id == *event_id));
                }
            }
            SessionJournalRecord::Publication(record) => {
                assert!(events.iter().any(|event| event.correlation_id.as_ref()
                    == Some(&record.key.step_id)
                    && matches!(event.data, EventData::StepStarted { .. })));
                let transition: adam_workflow::SessionPublicationTransition =
                    serde_json::from_slice(&record.transition).unwrap();
                if let Some(ready) = transition.terminal.ready {
                    for source in ready.sources {
                        assert!(events.iter().any(|event| event.correlation_id.as_ref() == Some(&source.step_id)
                            && matches!(&event.data,EventData::StepCreated { input,.. } if input == &source.input)));
                        assert!(events.iter().any(|event| event.correlation_id.as_ref() == Some(&source.step_id)
                            && matches!(&event.data,EventData::StepCompleted { result,.. } if result == &source.output)));
                    }
                }
            }
        }
        for (append, range) in record.appends().iter().zip(record.ranges()) {
            assert_eq!(append.name, range.name);
            assert_eq!(append.chunks.len() as u64, range.chunk_count);
            if range.chunk_count > 0 {
                let actual = fixture
                    .database
                    .stream_chunks(
                        id,
                        &range.name,
                        range.first_index,
                        range.chunk_count as usize,
                    )
                    .await
                    .unwrap();
                assert_eq!(actual.start_index, range.first_index);
                assert_eq!(
                    actual
                        .chunks
                        .iter()
                        .map(|bytes| bytes.to_vec())
                        .collect::<Vec<_>>(),
                    append.chunks
                );
            }
        }
        journal.push(json!({"position":position,"record":record}));
    }
    assert!(
        !journal.is_empty(),
        "real owned Session has a protected publication baseline"
    );
    let info = fixture
        .database
        .stream_info(id, SESSION_LINES_STREAM)
        .await
        .unwrap();
    let output = json!({"label":label,"sessionId":id,"nativeEvents":events,"journal":journal,
        "modernInfo":{"tailIndex":info.tail_index,"done":info.done},
        "modernChunks":chunks(fixture,id,SESSION_LINES_STREAM).await.iter().map(|bytes| std::str::from_utf8(bytes).unwrap()).collect::<Vec<_>>()});
    eprintln!("native_delivery_evidence={output}");
    output
}
/// Qualifies the alias journey after actual terminal publication and a joined-worker cold reopen.
pub(super) async fn assert_alias_terminal_and_cold(
    mut fixture: Fixture,
    deliveries: Vec<(DeliveryReceipt, DeliveryResult<Value>)>,
    models: usize,
) {
    let id = deliveries[0].0.session_id.clone();
    terminal(&fixture, &id).await;
    let proof = assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
    let observed = fixture.observed.clone();
    assert_eq!(observed.models.load(Ordering::SeqCst), models);
    assert_eq!(observed.effects.load(Ordering::SeqCst), 1);
    assert_eq!(observed.policies.lock().unwrap().len(), 1);
    let directory = fixture._directory.take().unwrap();
    fixture.close().await;
    let fixture = Fixture::start_delivery(directory, None).await;
    let alice = client(&fixture, Some("alice"));
    let session = alice
        .delivery_sessions()
        .attach(DeliverySessionState {
            stream_version: SessionStreamVersion27,
            session_id: id.clone(),
            next_line: 0,
        })
        .unwrap();
    for (receipt, expected) in deliveries {
        assert_eq!(result(&session.delivery(receipt).unwrap()).await, expected);
    }
    let cold = assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
    assert_eq!(cold["nativeEvents"], proof["nativeEvents"]);
    assert_eq!(cold["journal"], proof["journal"]);
    assert_eq!(observed.models.load(Ordering::SeqCst), models);
    assert_eq!(observed.effects.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    assert!(fixture.observed.policies.lock().unwrap().is_empty());
    drop((session, alice));
    fixture.close().await;
}

async fn assert_terminal_source(fixture: &Fixture, id: &str, kind: EventType) -> Value {
    let proof = evidence(fixture, id, "terminal").await;
    let events = native(fixture, id).await;
    let terminal = events
        .iter()
        .filter(|event| event.event_type() == kind)
        .collect::<Vec<_>>();
    assert_eq!(terminal.len(), 1, "one actual native terminal source");
    let raw = chunks(fixture, id, PUBLICATION_RECEIPTS_STREAM).await;
    let last = SessionJournalRecord::decode(raw.last().unwrap(), (raw.len() - 1) as u64).unwrap();
    let SessionJournalRecord::NativeTerminal(record) = last else {
        panic!("last private receipt must be native terminal")
    };
    assert_eq!(record.event_id, terminal[0].event_id);
    assert_eq!(record.event_slot, terminal[0].slot);
    assert!(record.close.iter().any(|name| name == SESSION_LINES_STREAM));
    assert!(
        fixture
            .database
            .stream_info(id, SESSION_LINES_STREAM)
            .await
            .unwrap()
            .done
    );
    proof
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_http_delivery_retry_answers_and_independent_reads_survive_cold_reopen() {
    let mut fixture = Fixture::start_delivery(tempfile::tempdir().unwrap(), None).await;
    let alice = client(&fixture, Some("alice"));
    let session = bounded(
        alice
            .delivery_sessions()
            .prewarm(DeliveryCommandOptions::default()),
    )
    .await
    .unwrap();
    let id = session.id().to_string();
    ready(&fixture, &id).await;
    owner_is_alice(&fixture, &id).await;
    let before = native(&fixture, &id).await;
    let before_hooks: Vec<_> = before
        .iter()
        .filter(|event| matches!(event.data, EventData::HookReceived { .. }))
        .map(|event| &event.event_id)
        .collect();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    for (caller, status) in [(Some("bob"), 403), (None, 401)] {
        let mut request = http
            .post(format!("{}/eve/v1/session/{id}", fixture.host))
            .header("x-eve-stream-version", "27")
            .json(&json!({"message":"Must not enter Alice's Session."}));
        if let Some(caller) = caller {
            request = request.header(HEADER, caller);
        }
        let denied = bounded(request.send()).await.unwrap();
        assert_eq!(denied.status().as_u16(), status);
        let after = native(&fixture, &id).await;
        assert_eq!(
            after
                .iter()
                .filter(|event| matches!(event.data, EventData::HookReceived { .. }))
                .map(|event| &event.event_id)
                .collect::<Vec<_>>(),
            before_hooks
        );
        for (index, bytes) in chunks(&fixture, &id, PUBLICATION_RECEIPTS_STREAM)
            .await
            .iter()
            .enumerate()
        {
            assert!(
                !matches!(
                    SessionJournalRecord::decode(bytes, index as u64).unwrap(),
                    SessionJournalRecord::NativeIngress(_)
                ),
                "denied HTTP command has no committed native ingress registration"
            );
        }
        assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    }
    let delivery = bounded(session.send(
        "Prepare the authorized change.".into(),
        send_options("message-operation"),
    ))
    .await
    .unwrap();
    assert_eq!(delivery.session_id(), id);
    let abort = adam_client::cancel::CancelSignal::new();
    let mut abandoned = delivery.stream(DeliveryReadOptions {
        signal: Some(abort.clone()),
    });
    assert!(bounded(abandoned.next()).await.unwrap().is_ok());
    abort.cancel();
    drop(abandoned);
    let (left, right, stream) = bounded(async {
        tokio::join!(
            delivery.result::<Value>(DeliveryReadOptions::default()),
            delivery.result::<Value>(DeliveryReadOptions::default()),
            facts(&delivery)
        )
    })
    .await;
    let waiting = left.unwrap();
    assert_eq!(waiting, right.unwrap());
    assert_eq!(waiting.status, RequestStatus::AwaitingInput);
    assert_eq!(waiting.outcome, DeliveryOutcome::AwaitingInput);
    denied_after_owned_acceptance(&fixture, &id, &waiting.interactions[0].interaction_id).await;
    assert!(!waiting.session_ended);
    assert_eq!(count(&stream, "delivery.admitted", delivery.receipt()), 1);
    assert_eq!(count(&stream, "delivery.settled", delivery.receipt()), 1);
    assert!(stream.last().unwrap().meta.end_of_line);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    let models = fixture.observed.models.load(Ordering::SeqCst);
    let retry = bounded(session.send(
        "Prepare the authorized change.".into(),
        send_options("message-operation"),
    ))
    .await
    .unwrap();
    assert_eq!(retry.receipt(), delivery.receipt());
    assert_eq!(result(&retry).await, waiting);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models);
    let interaction = stream
        .iter()
        .find(|fact| {
            fact.record.record_type == "interaction.opened"
                && fact.record.data["subject"]["callId"] == CALL
        })
        .expect("published approval retains the actual native tool-call identity")
        .record
        .data["interactionId"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        waiting
            .interactions
            .iter()
            .any(|entry| entry.interaction_id == interaction && entry.turn_id.is_some())
    );
    let refused = bounded(session.respond(
        answer(&interaction, "cancel"),
        DeliveryRespondOptions {
            command: command("refused-answer"),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    assert_ne!(refused.delivery_id(), delivery.delivery_id());
    assert_eq!(result(&refused).await.outcome, DeliveryOutcome::Refused);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    let accepted = bounded(session.respond(
        answer(&interaction, "approve"),
        DeliveryRespondOptions {
            command: command("approved-answer"),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    let settled = result(&accepted).await;
    assert_eq!(settled.status, RequestStatus::Completed);
    assert_eq!(settled.outcome, DeliveryOutcome::Handled);
    assert_eq!(settled.reply.as_deref(), Some("CHANGE-SETTLED"));
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
    let models = fixture.observed.models.load(Ordering::SeqCst);
    let policy_count = fixture.observed.policies.lock().unwrap().len();
    let repeated = bounded(session.respond(
        answer(&interaction, "approve"),
        DeliveryRespondOptions {
            command: command("approved-answer"),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    assert_eq!(repeated.receipt(), accepted.receipt());
    assert_eq!(result(&repeated).await, settled);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models);
    assert_eq!(
        fixture.observed.policies.lock().unwrap().len(),
        policy_count
    );
    let stale = bounded(session.respond(
        answer(&interaction, "approve"),
        DeliveryRespondOptions {
            command: command("different-stale-carrier"),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    assert_ne!(stale.receipt(), accepted.receipt());
    assert_eq!(result(&stale).await.outcome, DeliveryOutcome::Ignored);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
    let ended = bounded(session.end(
        Some("Delivery fixture complete.".into()),
        command("end-operation"),
    ))
    .await
    .unwrap();
    let end_result = result(&ended).await;
    assert_eq!(end_result.outcome, DeliveryOutcome::Applied);
    assert!(end_result.session_ended);
    terminal(&fixture, &id).await;
    let proof = assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
    let all = native(&fixture, &id).await;
    assert!(
        all.iter()
            .any(|event| matches!(event.data, EventData::StepCompleted { .. }))
    );
    let original_receipt = accepted.receipt().clone();
    let end_receipt = ended.receipt().clone();
    let observed = fixture.observed.clone();
    let directory = fixture._directory.take().unwrap();
    drop((
        delivery, retry, refused, accepted, repeated, stale, ended, session, alice, http,
    ));
    fixture.close().await; // Joins the worker/ProcessLock and closes the real pool before reopen.
    let fixture = Fixture::start_delivery(directory, None).await;
    let alice = client(&fixture, Some("alice"));
    let store = DeliveryStore::new(
        alice.sessions.context(),
        DeliveryStoreInit {
            session: Some(DeliverySessionState {
                stream_version: SessionStreamVersion27,
                session_id: id.clone(),
                next_line: 0,
            }),
            ..Default::default()
        },
    )
    .unwrap();
    let followed = store.follow(original_receipt).unwrap();
    assert_eq!(
        result(&followed).await,
        settled,
        "later Session end does not rewrite an earlier delivery result"
    );
    assert_eq!(
        result(&store.follow(end_receipt).unwrap()).await,
        end_result
    );
    bounded(store.resume()).await.unwrap();
    let view = store.snapshot();
    assert_eq!(view.session.unwrap().session_id, id);
    assert!(
        view.facts
            .iter()
            .any(|fact| fact.record.record_type == "session.ended")
    );
    assert!(
        view.facts
            .iter()
            .any(|fact| fact.record.data.get("value") == Some(&json!("CHANGE-SETTLED")))
    );
    assert_eq!(session_ids(&fixture).await, vec![id.clone()]);
    let cold = assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
    assert_eq!(cold["nativeEvents"], proof["nativeEvents"]);
    assert_eq!(cold["journal"], proof["journal"]);
    assert_eq!(observed.effects.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    store.detach();
    drop((followed, store, alice));
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_process_reads_and_owned_http_null_cancel_withdraw_and_maintenance_share_sources() {
    let fixture = Fixture::start_delivery(tempfile::tempdir().unwrap(), None).await;
    let alice = client(&fixture, Some("alice"));
    let session = bounded(
        alice
            .delivery_sessions()
            .prewarm(DeliveryCommandOptions::default()),
    )
    .await
    .unwrap();
    let id = session.id().to_string();
    ready(&fixture, &id).await;
    owner_is_alice(&fixture, &id).await;
    let attached = create_attach_session_fn(
        fixture.runtime.as_ref().unwrap().runtime.clone(),
        SessionHandleMetadata::default(),
    )(&id);
    let delivery = bounded(attached.send_delivery(
        UserContent::text("Prepare in-process owned work."),
        adam_channel::session::SessionSendOptions::with_auth(Some(actor("alice"))),
    ))
    .await
    .unwrap();
    let abort = adam_definitions::CancelToken::new();
    let mut one = delivery.stream(adam_channel::delivery::DeliveryReadOptions {
        signal: Some(abort.clone()),
    });
    assert!(bounded(one.next()).await.unwrap().is_ok());
    abort.cancel();
    drop(one);
    let followed = attached
        .follow_delivery(delivery.receipt().clone())
        .unwrap();
    let waiting = bounded(followed.result::<Value>(Default::default()))
        .await
        .unwrap();
    assert_eq!(waiting.outcome, DeliveryOutcome::AwaitingInput);
    denied_after_owned_acceptance(&fixture, &id, &waiting.interactions[0].interaction_id).await;
    assert_eq!(
        bounded(delivery.result::<Value>(Default::default()))
            .await
            .unwrap(),
        waiting
    );
    let models = fixture.observed.models.load(Ordering::SeqCst);
    let no_turn = bounded(session.cancel(DeliveryCancelTarget::NoTurn, command("explicit-null")))
        .await
        .unwrap();
    assert_eq!(result(&no_turn).await.outcome, DeliveryOutcome::Ignored);
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models);
    let pending = fixture.history(&id).await;
    assert!(
        matching(&pending, "input.resolved").is_empty(),
        "explicit null does not answer or cancel the held interaction"
    );
    let queued = bounded(session.send(
        "Withdraw this queued carrier.".into(),
        DeliverySendOptions {
            options: SendTurnOptions {
                turn_policy: Some(adam_client::types::TurnPolicy::Queue),
                ..Default::default()
            },
            idempotency_key: Some("queued-carrier".into()),
        },
    ))
    .await
    .unwrap();
    let queued_step = bounded(async {
        loop {
            if let Some(step) = fixture
                .database
                .list_steps(&id)
                .await
                .unwrap()
                .into_iter()
                .find(|step| {
                    step.step_name == "turnStep"
                        && step.status == adam_workflow::StepStatus::Running
                        && step.input["input"]["delivery"]["payloads"]
                            .as_array()
                            .is_some_and(|payloads| {
                                payloads.iter().any(|payload| {
                                    payload["message"] == "Withdraw this queued carrier."
                                })
                            })
                })
            {
                return step.step_id;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let cancelled =
        bounded(session.cancel(DeliveryCancelTarget::Current, command("cancel-current")))
            .await
            .unwrap();
    assert_eq!(result(&cancelled).await.outcome, DeliveryOutcome::Applied);
    let consumed = result(&queued).await;
    assert_eq!(consumed.outcome, DeliveryOutcome::Handled);
    assert_eq!(consumed.status, RequestStatus::Cancelled);
    assert!(consumed.reply.is_none());
    assert!(matches!(
        consumed.data,
        adam_protocol::OutputPresence::Absent
    ));
    assert!(consumed.error.is_none());
    assert_eq!(
        fixture.observed.models.load(Ordering::SeqCst),
        models,
        "identity-seed cancellation admits no additional provider"
    );
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    let checkpoint = fixture.database.get_step(&id, &queued_step).await.unwrap();
    assert_eq!(checkpoint.status, adam_workflow::StepStatus::Completed);
    let original: adam_session::durable_session_store::DurableSessionState =
        serde_json::from_value(checkpoint.input["sessionState"].clone()).unwrap();
    let original_usage =
        adam_harness::turn_tag_state::try_get_turn_usage_state(original.session_state()).unwrap();
    assert!(original_usage.session.input_tokens > 0);
    let checkpoint: adam_session::session::turn_step_types::DurableStepResult =
        serde_json::from_value(checkpoint.output.unwrap()).unwrap();
    assert_eq!(
        adam_harness::turn_tag_state::try_get_turn_usage_state(
            checkpoint.fields.session_state.session_state()
        )
        .unwrap(),
        original_usage
    );
    assert_eq!(
        checkpoint.fields.serialized_context["eve.auth"]["principalId"],
        "alice"
    );
    assert!(
        checkpoint.fields.serialized_context["eve.turnDeliveryIds"]
            .as_array()
            .unwrap()
            .contains(&json!(queued.receipt().delivery_id))
    );
    assert!(matches!(
        checkpoint.action,
        adam_session::session::turn_step_types::DurableStepAction::Cancelled
    ));
    assert_eq!(checkpoint.fields.session_state.session().history.iter().filter(|message| {
        matches!(message, adam_protocol::ModelMessage::User { content: adam_protocol::UserMessageContent::Text(text), .. }
            if text == "Withdraw this queued carrier.")
    }).count(), 1, "a consumed message survives pre-model cancellation exactly once");
    let legacy = alice.sessions.attach(id.clone(), None).unwrap();
    let before_legacy: Vec<_> = native(&fixture, &id)
        .await
        .into_iter()
        .filter(|event| matches!(event.data, EventData::HookReceived { .. }))
        .map(|event| event.event_id)
        .collect();
    for _ in 0..2 {
        assert!(matches!(bounded(legacy.cancel(None)).await.unwrap(),
            CancelTurnResult::Accepted { session_id } if session_id == id));
    }
    let legacy_sources: Vec<_> = native(&fixture, &id)
        .await
        .into_iter()
        .filter(|event| {
            matches!(&event.data, EventData::HookReceived { payload, .. }
            if payload["kind"] == "cancel")
                && !before_legacy.contains(&event.event_id)
        })
        .collect();
    assert_eq!(
        legacy_sources.len(),
        2,
        "no-ID legacy controls are separate native operations"
    );
    assert_ne!(legacy_sources[0].event_id, legacy_sources[1].event_id);
    assert!(legacy_sources.iter().all(|event| event.resume_id.is_none()));
    assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models);
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    let clear = bounded(session.clear(command("clear-current")))
        .await
        .unwrap();
    assert_eq!(result(&clear).await.outcome, DeliveryOutcome::Applied);
    let compact = bounded(session.compact(command("compact-empty-history")))
        .await
        .unwrap();
    assert_eq!(result(&compact).await.outcome, DeliveryOutcome::Applied);
    let native_events = native(&fixture, &id).await;
    let cancel_payloads: Vec<_> = native_events
        .iter()
        .filter_map(|event| match &event.data {
            EventData::HookReceived { payload, .. } if payload["kind"] == "cancel" => Some(payload),
            _ => None,
        })
        .collect();
    assert!(
        cancel_payloads
            .iter()
            .any(|payload| payload.get("turnId").is_some_and(Value::is_null)),
        "actual ingress retains explicit null"
    );
    assert!(
        cancel_payloads
            .iter()
            .any(|payload| payload.get("turnId").is_none()),
        "current-target command preserves omission"
    );
    let ended = bounded(session.end(None, command("end-maintained")))
        .await
        .unwrap();
    assert!(result(&ended).await.session_ended);
    terminal(&fixture, &id).await;
    assert_terminal_source(&fixture, &id, EventType::RunCompleted).await;
    assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 0);
    fixture.close().await;
    delivery_cancel_controls::unconsumed_remainder_ignores_at_real_session_end().await;
}

#[path = "delivery_cancel_controls.rs"]
mod delivery_cancel_controls;

#[path = "delivery_terminal.rs"]
mod delivery_terminal;

#[path = "delivery_adapter.rs"]
mod delivery_adapter;

#[path = "delivery_prewarm.rs"]
mod delivery_prewarm;

#[path = "unsupported_controls.rs"]
mod unsupported_controls;

/// Modern ownership is the verified native turnStep source, not an equal harness counter.
async fn native_modern_relay_owner(fixture: &Fixture, id: &str, harness_owner: &str) -> String {
    bounded(async {
        loop {
            for (index, bytes) in chunks(fixture, id, PUBLICATION_RECEIPTS_STREAM)
                .await
                .iter()
                .enumerate()
            {
                let SessionJournalRecord::Publication(record) =
                    SessionJournalRecord::decode(bytes, index as u64).unwrap()
                else {
                    continue;
                };
                let binding: Value = serde_json::from_slice(&record.binding).unwrap();
                let event = &binding["detail"]["event"];
                if binding["detail"]["kind"] != "normalized"
                    || event["type"] != "turn.started"
                    || event["data"]["turnId"] != harness_owner
                {
                    continue;
                }
                let owner = binding["detail"]["owner_turn"]
                    .as_str()
                    .expect("actual modern owner")
                    .to_owned();
                let native = fixture
                    .database
                    .get_step(id, &record.key.step_id)
                    .await
                    .unwrap();
                assert_eq!(native.step_name, "turnStep");
                assert_eq!(native.step_id, owner);
                assert_eq!(binding["run_id"], id);
                assert_eq!(binding["publisher_step_id"], native.step_id);
                assert_eq!(binding["original_input"], native.input);
                let actual: adam_protocol::StreamEvent =
                    serde_json::from_value(event.clone()).unwrap();
                assert!(record.appends.iter().any(|append| append.name == "default"
                    && append.chunks.iter().any(|bytes| bytes.as_slice()
                        == adam_protocol::encode_message_stream_event(&actual).as_ref())));
                return owner;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RelayFault {
    None,
    ConfirmedRollback,
    ReconciledAppendAck,
    UnknownCompletion,
}

fn relay_fault_app(app: TestApp, id: String, fault: RelayFault, output: FaultHandle) -> TestApp {
    if fault == RelayFault::None {
        return app;
    }
    let mut app = app;
    let original = app.store_wrapper.take().expect("actual SQLite wrapper");
    app.with_store(move |inner| {
        let mode = if fault == RelayFault::ReconciledAppendAck {
            ChaosMode::AfterCommit
        } else {
            ChaosMode::BeforeCommit
        };
        let store = ChaosStore::new(original(inner), usize::MAX, mode);
        let store = if fault == RelayFault::UnknownCompletion {
            store
        } else {
            store
                .with_stream_event_failures(SESSION_LINES_STREAM, "response.admitted", 1)
                .with_stream_fault_run(id.clone())
        };
        let store = Arc::new(store);
        if fault == RelayFault::UnknownCompletion {
            store.arm_step_completion_failure(&id, "publishRelayedAnswers", 1);
        }
        *output.lock().unwrap() = Some(store.clone());
        store
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_relay_response_result_settles_before_the_other_owned_question_after_cold_reopen() {
    use super::proxy_response_delivery::{
        Ownership, PARENT_DONE, child_question_sources, independent_source_app,
        retained_source_checkpoint,
    };
    for fault in [
        RelayFault::None,
        RelayFault::ConfirmedRollback,
        RelayFault::ReconciledAppendAck,
        RelayFault::UnknownCompletion,
    ] {
        let ownership = Ownership::GeneratedProgram;
        let fault_handle: FaultHandle = Arc::new(Mutex::new(None));
        eprintln!("partial_relay_fault={fault:?}");
        let mut active = Some(
            Fixture::start_with_routes(
                move |app, observed| independent_source_app(app, observed, ownership),
                true,
                Some(tempfile::tempdir().unwrap()),
            )
            .await,
        );
        let checked = AssertUnwindSafe(async {
            let fixture = active.as_mut().expect("active modern relay fixture");
            let alice = client(fixture, Some("alice"));
            let (initial, session) = bounded(alice.delivery_sessions().create(
                UserContent::text("Delegate two independently owned questions."),
                DeliverySendOptions::default(),
            ))
            .await
            .unwrap();
            let id = session.id().to_owned();
            let initial_receipt = initial.receipt().clone();
            let (_child, first, second) = child_question_sources(fixture, &id).await;
            let checkpoint = retained_source_checkpoint(fixture, &id, &first, &second).await;
            let harness_owner = checkpoint.emission_state.turn_id.clone();
            assert!(
                !harness_owner.is_empty(),
                "AwaitingInput requires the actual live parent turn"
            );
            let owner = native_modern_relay_owner(fixture, &id, &harness_owner).await;
            let routes = adam_harness::proxy_input_requests::get_proxy_input_requests(
                checkpoint.session_state(),
            );
            let opened = bounded(async {
                loop {
                    let snapshot = session
                        .snapshot(DeliveryReadOptions::default())
                        .await
                        .unwrap();
                    let actual = snapshot
                        .facts
                        .iter()
                        .filter(|fact| {
                            fact.record.record_type == "interaction.opened"
                                && [&first, &second]
                                    .iter()
                                    .any(|id| fact.record.data["interactionId"] == id.as_str())
                        })
                        .collect::<Vec<_>>();
                    if actual.len() == 2 {
                        for fact in actual {
                            let scoped = fact
                                .record
                                .scope
                                .as_ref()
                                .and_then(|scope| scope.turn_id.as_deref());
                            let subject = fact.record.data["subject"]["turnId"].as_str();
                            assert_eq!(
                                scoped.or(subject),
                                Some(owner.as_str()),
                                "published admission retains the actual parent owner"
                            );
                            assert!(subject.is_none_or(|turn| turn == owner));
                        }
                        return snapshot.facts;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await;
            assert!(
                opened
                    .iter()
                    .all(|fact| !(fact.record.record_type == "turn.settled"
                        && fact.record.data["turnId"] == owner))
            );
            let prefix = chunks(fixture, &id, SESSION_LINES_STREAM).await;
            let saved = session.state();
            let directory = fixture
                ._directory
                .take()
                .expect("retained SQLite relay source");
            active
                .take()
                .expect("active modern relay fixture")
                .close()
                .await;
            active = Some(
                Fixture::start_with_routes(
                    {
                        let id = id.clone();
                        let fault_handle = fault_handle.clone();
                        move |app, observed| {
                            relay_fault_app(
                                independent_source_app(app, observed, ownership),
                                id,
                                fault,
                                fault_handle,
                            )
                        }
                    },
                    true,
                    Some(directory),
                )
                .await,
            );
            let fixture = active.as_ref().expect("cold modern relay fixture");
            let alice = client(fixture, Some("alice"));
            let session = alice.delivery_sessions().attach(saved).unwrap();
            let restored = retained_source_checkpoint(fixture, &id, &first, &second).await;
            assert_eq!(restored.emission_state.turn_id, harness_owner);
            assert_eq!(
                adam_harness::proxy_input_requests::get_proxy_input_requests(
                    restored.session_state()
                ),
                routes
            );
            assert!(
                chunks(fixture, &id, SESSION_LINES_STREAM)
                    .await
                    .starts_with(&prefix)
            );
            let intake = result(&session.delivery(initial_receipt).unwrap()).await;
            assert_eq!(intake.status, RequestStatus::AwaitingInput);
            assert_eq!(intake.outcome, DeliveryOutcome::AwaitingInput);
            assert!(intake.interactions.iter().any(|interaction| {
                [&first, &second].contains(&&interaction.interaction_id)
                    && interaction.turn_id.as_deref() == Some(owner.as_str())
                    && interaction.status == "open"
            }));
            let before = fixture
                .database
                .list_steps(&id)
                .await
                .unwrap()
                .into_iter()
                .filter(|step| step.status == adam_workflow::StepStatus::Completed)
                .map(|step| step.step_id)
                .collect::<std::collections::BTreeSet<_>>();
            let accepted = bounded(session.respond(
                answer(&first, "continue"),
                DeliveryRespondOptions {
                    command: command("partial-owned-answer"),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
            // An uncertain completion of the relay publication refuses its replay, so that
            // answer never settles; what this case protects is that nothing is replayed.
            if fault == RelayFault::UnknownCompletion {
                bounded(async {
                    while fixture.observed.effects.load(Ordering::SeqCst) != 1 {
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                assert_eq!(fault_handle.lock().unwrap().as_ref().unwrap().failures(), 1);
                let failed = bounded(async {
                    loop {
                        if let Some(step) = fixture
                            .database
                            .list_steps(&id)
                            .await
                            .unwrap()
                            .into_iter()
                            .find(|step| {
                                step.step_name == "publishRelayedAnswers"
                                    && step.attempt == 2
                                    && step.status == adam_workflow::StepStatus::Completed
                            })
                        {
                            return step;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await;
                assert!(
                    failed.output.as_ref().unwrap().get("error").is_some(),
                    "an unacknowledged callback completion refuses replay"
                );
                let actual = native(fixture, &id).await;
                let attempts = actual
                    .iter()
                    .filter(|event| {
                        event.correlation_id.as_deref() == Some(failed.step_id.as_str())
                    })
                    .filter_map(|event| match event.data {
                        EventData::StepStarted { attempt, .. } => Some(attempt),
                        _ => None,
                    })
                    .collect::<Vec<_>>();
                assert_eq!(attempts, vec![Some(1), Some(2)]);
                assert_eq!(
                    actual
                        .iter()
                        .filter(|event| event.correlation_id.as_deref()
                            == Some(failed.step_id.as_str())
                            && event.event_type() == EventType::StepCompleted)
                        .count(),
                    1,
                    "only the refusal has a native completion ACK"
                );
                let routes = fixture
                    .database
                    .list_steps(&id)
                    .await
                    .unwrap()
                    .into_iter()
                    .filter(|step| step.step_name == "routeProxiedDeliver")
                    .filter(|step| {
                        step.output.as_ref().is_some_and(|output| {
                            output["relayRouting"]["answers"]
                                .as_array()
                                .is_some_and(|answers| {
                                    answers.iter().any(|answer| {
                                        answer["request"]["request"]["requestId"] == first
                                    })
                                })
                        })
                    })
                    .collect::<Vec<_>>();
                assert_eq!(routes.len(), 1, "no forwarding callback replay");
                assert_eq!(routes[0].attempt, 1);
                assert_eq!(failed.input["source"]["step_id"], routes[0].step_id);
                assert_eq!(
                    failed.input["source"]["output"],
                    *routes[0].output.as_ref().unwrap()
                );
                assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
                let history = fixture.history(&id).await;
                let resolutions = history
                    .iter()
                    .filter(|event| event["type"] == "input.resolved")
                    .flat_map(|event| {
                        event["data"]["resolutions"]
                            .as_array()
                            .into_iter()
                            .flatten()
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    resolutions
                        .iter()
                        .filter(|resolution| resolution["requestId"] == first)
                        .count(),
                    1,
                    "the first callback is physically emitted once, not replayed"
                );
                assert!(
                    !resolutions
                        .iter()
                        .any(|resolution| resolution["requestId"] == second
                            && resolution["outcome"] == "answered")
                );
                return;
            }
            let settled = result(&accepted).await;
            assert_eq!(settled.outcome, DeliveryOutcome::AwaitingInput);
            assert_eq!(settled.status, RequestStatus::AwaitingInput);
            assert!(!settled.session_ended);
            assert_eq!(settled.delivery_id, accepted.delivery_id());
            assert!(
                settled
                    .interactions
                    .iter()
                    .any(|interaction| interaction.interaction_id == second
                        && interaction.turn_id.as_deref() == Some(owner.as_str())
                        && interaction.status == "open")
            );
            // The child's actual acknowledgment settles the answered question; only the
            // other question stays open.
            assert!(
                !settled
                    .interactions
                    .iter()
                    .any(|interaction| interaction.interaction_id == first
                        && interaction.status == "open")
            );
            let answer_facts = facts(&accepted).await;
            assert!(
                answer_facts
                    .iter()
                    .any(|fact| fact.record.record_type == "interaction.settled"
                        && fact.record.data["interactionId"] == first
                        && fact.record.data["outcome"] == "answered"),
                "the child acknowledgment settles the answered question"
            );
            assert!(
                answer_facts
                    .iter()
                    .any(|fact| fact.record.record_type == "turn.paused"
                        && fact.record.data["awaiting"] == json!([{"interactionId":second}])),
                "the owning turn stays paused on the other question"
            );
            assert_eq!(
                count(&answer_facts, "delivery.settled", accepted.receipt()),
                1
            );
            assert!(
                answer_facts
                    .iter()
                    .any(|fact| fact.record.record_type == "response.submitted"
                        && fact.record.data["deliveryId"] == accepted.delivery_id()
                        && fact.record.data["interactionId"] == first)
            );
            assert!(
                !answer_facts
                    .iter()
                    .any(|fact| fact.record.record_type == "turn.settled"
                        && fact.record.data["turnId"] == owner)
            );
            bounded(async {
                loop {
                    if fixture.observed.effects.load(Ordering::SeqCst) == 1 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await;
            bounded(async {
                loop {
                    for step in fixture.database.list_steps(&id).await.unwrap() {
                        if step.status != adam_workflow::StepStatus::Completed
                            || before.contains(&step.step_id)
                        {
                            continue;
                        }
                        let Some(output) = step.output else {
                            continue;
                        };
                        for candidate in
                            super::proxy_response_delivery::route_checkpoint_states(&output)
                                .into_iter()
                                .flatten()
                        {
                            let Ok(state) = serde_json::from_value::<
                                adam_session::durable_session_store::DurableSessionState,
                            >(candidate.clone()) else {
                                continue;
                            };
                            let remaining =
                                adam_harness::proxy_input_requests::get_proxy_input_requests(
                                    state.session_state(),
                                );
                            if state.session_id == id
                                && !remaining.contains_key(&first)
                                && remaining.get(&second) == routes.get(&second)
                            {
                                assert_eq!(state.emission_state.turn_id, harness_owner);
                                return;
                            }
                        }
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await;
            assert!(
                !fixture
                    .history(&id)
                    .await
                    .iter()
                    .any(|event| event["type"] == "turn.completed"
                        && event["data"]["turnId"] == owner),
                "a partial answer cannot complete the actual native parent turn"
            );
            if fault != RelayFault::None {
                assert_eq!(fault_handle.lock().unwrap().as_ref().unwrap().failures(), 1);
            }
            let models = fixture.observed.models.load(Ordering::SeqCst);
            let reread = session.delivery(accepted.receipt().clone()).unwrap();
            assert_eq!(result(&reread).await, settled);
            let repeated = bounded(session.respond(
                answer(&first, "continue"),
                DeliveryRespondOptions {
                    command: command("partial-owned-answer"),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
            assert_eq!(repeated.receipt(), accepted.receipt());
            assert_eq!(result(&repeated).await, settled);
            assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 1);
            assert_eq!(fixture.observed.models.load(Ordering::SeqCst), models);
            let final_answer = bounded(session.respond(
                answer(&second, "continue"),
                DeliveryRespondOptions {
                    command: command("remaining-owned-answer"),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
            let finished = result(&final_answer).await;
            assert_eq!(finished.status, RequestStatus::Completed);
            assert_eq!(finished.outcome, DeliveryOutcome::Handled);
            assert_eq!(fixture.observed.effects.load(Ordering::SeqCst), 2);
            bounded(async {
                loop {
                    if matching(&fixture.history(&id).await, "message.completed")
                        .iter()
                        .any(|event| event["data"]["message"] == PARENT_DONE)
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await;
            assert!(
                chunks(fixture, &id, SESSION_LINES_STREAM)
                    .await
                    .starts_with(&prefix)
            );
        })
        .catch_unwind()
        .await;
        if let Some(fixture) = active.take() {
            fixture.close().await;
        }
        if let Err(panic) = checked {
            std::panic::resume_unwind(panic);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proven_ended_background_parent_applies_answer_without_inventing_a_turn_or_rest() {
    use super::proxy_response_delivery::{
        Ownership, child_question_sources, independent_source_app_with_gate,
        retained_source_checkpoint,
    };
    let gate = Arc::new(tokio::sync::Notify::new());
    let fixture = Fixture::start_with_routes(
        {
            let gate = gate.clone();
            move |app, observed| {
                independent_source_app_with_gate(
                    app,
                    observed,
                    Ownership::Background,
                    Some(gate.clone()),
                )
            }
        },
        true,
        Some(tempfile::tempdir().unwrap()),
    )
    .await;
    let checked=AssertUnwindSafe(async{
        let alice=client(&fixture,Some("alice"));
        let (initial,session)=bounded(alice.delivery_sessions().create(UserContent::text("Delegate two independent questions after this turn."),DeliverySendOptions::default())).await.unwrap();
        let initial=result(&initial).await;
        assert_eq!(initial.status,RequestStatus::Completed,"the existing Background mode must actually end its parent before this no-live control is applicable");
        assert_eq!(initial.outcome,DeliveryOutcome::Handled);
        gate.notify_one();
        let id=session.id().to_owned();
        let (_child,a,b)=child_question_sources(&fixture,&id).await;
        let checkpoint=retained_source_checkpoint(&fixture,&id,&a,&b).await;
        assert!(checkpoint.emission_state.turn_id.is_empty(),"no-live is a native checkpoint fact, never a missing modern mapping");
        let routes=adam_harness::proxy_input_requests::get_proxy_input_requests(checkpoint.session_state());
        let before=fixture.history(&id).await;
        let answered=bounded(session.respond(answer(&a,"continue"),DeliveryRespondOptions{command:command("ended-parent-a"),..Default::default()})).await.unwrap();
        let applied=result(&answered).await;
        assert_eq!(applied.outcome,DeliveryOutcome::Applied);
        assert_eq!(applied.status,RequestStatus::Completed);
        let projected=facts(&answered).await;
        assert!(projected.iter().any(|fact|fact.record.record_type=="delivery.settled"&&fact.record.data["deliveryId"]==answered.delivery_id()&&fact.record.data.get("turnId").is_none()),"Applied is not bound to a fabricated turn");
        assert_eq!(count(&projected,"delivery.settled",answered.receipt()),1);
        assert!(!projected.iter().any(|fact|matches!(fact.record.record_type.as_str(),"turn.started"|"turn.paused"|"response.settled")),"forwarding and no-live admission cannot invent a conversational owner or child decision");
        bounded(async{loop{
            if fixture.observed.effects.load(Ordering::SeqCst)==1{break;}
            tokio::task::yield_now().await;
        }}).await;
        let after=fixture.history(&id).await;
        assert!(!after[before.len()..].iter().any(|event|event["type"]=="session.waiting"),"there is no still-open parent to repark");
        bounded(async{loop{
            for step in fixture.database.list_steps(&id).await.unwrap(){
                let Some(output)=step.output else{continue;};
                for candidate in super::proxy_response_delivery::route_checkpoint_states(&output).into_iter().flatten(){
                    let Ok(state)=serde_json::from_value::<adam_session::durable_session_store::DurableSessionState>(candidate.clone())else{continue;};
                    let remaining=adam_harness::proxy_input_requests::get_proxy_input_requests(state.session_state());
                    if state.session_id==id&&!remaining.contains_key(&a)&&remaining.get(&b)==routes.get(&b){assert!(state.emission_state.turn_id.is_empty());return;}
                }
            }
            tokio::task::yield_now().await;
        }}).await;
        let repeated=bounded(session.respond(answer(&a,"continue"),DeliveryRespondOptions{command:command("ended-parent-a"),..Default::default()})).await.unwrap();
        assert_eq!(repeated.receipt(),answered.receipt());assert_eq!(result(&repeated).await,applied);
        assert_eq!(fixture.observed.effects.load(Ordering::SeqCst),1);
        let second=bounded(session.respond(answer(&b,"continue"),DeliveryRespondOptions{command:command("ended-parent-b"),..Default::default()})).await.unwrap();
        assert_eq!(result(&second).await.outcome,DeliveryOutcome::Applied);
        bounded(async{loop{if fixture.observed.effects.load(Ordering::SeqCst)==2{break;}tokio::task::yield_now().await;}}).await;
    }).catch_unwind().await;
    fixture.close().await;
    if let Err(panic) = checked {
        std::panic::resume_unwind(panic);
    }
}
