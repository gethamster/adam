//! Real turn-completion capture and next-turn recall, sharing the parent's one bundle/model.
//! The document backend survives turn boundaries in-process; this is not a restart proof.
use super::*;

use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_definitions::memory::{
    MemoryRecallMessage, MemoryRecallResult, MemoryTurnCompletedContext, MemoryTurnStartedContext,
};
use adam_definitions::{BoxError, BoxFuture};
use adam_memory::file::{MemoryDocumentBackend, MemoryDocumentReadInput, MemoryDocumentWriteInput};
use adam_protocol::{DeliverPayload, ModelMessage, SendCommand, SessionCommand};

pub(super) const MODULES: [(&str, &str); 2] = [
    ("memory-settled", "memory/settled.rs"),
    ("memory-settled-failure", "memory/settled-failure.rs"),
];
const FIRST: &str = "SETTLED-HISTORY-FIRST";
const RECALL: &str = "SETTLED-HISTORY-RECALL";
const BOB: &str = "SETTLED-HISTORY-BOB";
const FAILURE: &str = "SETTLED-HISTORY-FAILURE";
const FAILURE_RECALL: &str = "SETTLED-HISTORY-FAILURE-RECALL";
const MARKER: &str = "settled-assistant-marker-3985";
const PREFIX: &str = "SETTLED-DOCUMENT ";

struct State {
    backend: Arc<dyn MemoryDocumentBackend>,
    failed_captures: AtomicUsize,
}

fn state() -> &'static State {
    static STATE: OnceLock<State> = OnceLock::new();
    STATE.get_or_init(|| State {
        backend: Arc::new(in_memory()),
        failed_captures: AtomicUsize::new(0),
    })
}

pub(super) fn memories() -> Vec<CompiledMemoryDefinition> {
    MODULES
        .into_iter()
        .zip(["settled", "aa_failure"])
        .map(|((source, path), slot)| CompiledMemoryDefinition {
            description: None,
            export_name: None,
            logical_path: path.into(),
            slot: slot.into(),
            source_id: source.into(),
            source_kind: Default::default(),
            visibility: MemoryVisibility::Scope,
        })
        .collect()
}

pub(super) fn providers() -> [(&'static str, Arc<dyn MemoryProvider>); 2] {
    [
        (MODULES[0].0, Arc::new(CaptureProvider)),
        (MODULES[1].0, Arc::new(FailingCaptureProvider)),
    ]
}

fn contains(messages: &[ModelMessage], role: &str, text: &str) -> bool {
    messages.iter().any(|message| {
        message.role() == role
            && serde_json::to_string(message)
                .expect("model message serializes")
                .contains(text)
    })
}

struct CaptureProvider;

impl MemoryProvider for CaptureProvider {
    fn recall_turn_started(
        &self,
        context: MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        Box::pin(async move {
            let document = state()
                .backend
                .read(MemoryDocumentReadInput {
                    key: context.operation.scope.key,
                    signal: context.operation.abort,
                })
                .await?;
            Ok(document.map(|document| {
                vec![MemoryRecallMessage {
                    content: format!("{PREFIX}{}", document.content),
                    id: Some("settled-capture".into()),
                }]
            }))
        })
    }

    fn capture_turn_completed(
        &self,
        context: MemoryTurnCompletedContext,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            // Gate on the actual current turn input, never an old marker in accumulated history.
            let input = if contains(&context.turn.input, "user", FIRST) {
                FIRST
            } else if contains(&context.turn.input, "user", FAILURE)
                && !contains(&context.turn.input, "user", FAILURE_RECALL)
            {
                FAILURE
            } else {
                return Ok(());
            };
            let operation = context.operation;
            let prior = state()
                .backend
                .read(MemoryDocumentReadInput {
                    key: operation.scope.key.clone(),
                    signal: operation.abort.clone(),
                })
                .await?;
            let previous_count = prior
                .as_ref()
                .map(|document| serde_json::from_str::<Value>(&document.content))
                .transpose()?
                .and_then(|value| value["captureCount"].as_u64())
                .unwrap_or(0);
            let summary = json!({
                "captureCount": previous_count + 1,
                "sawUser": contains(&operation.messages, "user", input),
                "sawAssistant": contains(&operation.messages, "assistant", MARKER),
                "marker": if contains(&operation.messages, "assistant", MARKER) { MARKER } else { "missing" },
                "operationId": operation.operation_id,
                "scopeKey": operation.scope.key,
                "sessionId": operation.session.session().id,
                "turnId": context.turn.id,
                "sequence": context.turn.sequence,
            });
            state()
                .backend
                .write(MemoryDocumentWriteInput {
                    key: operation.scope.key,
                    signal: operation.abort,
                    content: summary.to_string(),
                    expected_version: prior.map(|document| document.version),
                })
                .await?;
            Ok(())
        })
    }

    fn has_capture(&self) -> bool {
        true
    }
}

struct FailingCaptureProvider;

impl MemoryProvider for FailingCaptureProvider {
    fn recall_turn_started(
        &self,
        _context: MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        Box::pin(async { Ok(None) })
    }

    fn capture_turn_completed(
        &self,
        context: MemoryTurnCompletedContext,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            if contains(&context.turn.input, "user", FAILURE)
                && !contains(&context.turn.input, "user", FAILURE_RECALL)
            {
                state().failed_captures.fetch_add(1, Ordering::SeqCst);
                return Err("intentional settled-history capture failure".into());
            }
            Ok(())
        })
    }

    fn has_capture(&self) -> bool {
        true
    }
}

pub(super) fn respond(request: &MockModelRequest) -> Option<MockModelResponse> {
    let input = request.last_user_message.as_deref()?;
    match input {
        FIRST | FAILURE => Some(MockModelResponse::from(MARKER)),
        RECALL | FAILURE_RECALL => {
            // Echo only the memory provider's actual recalled model input, not prior assistant text.
            let document = request.messages.iter().find_map(|message| {
                let offset = message.text.find(PREFIX)? + PREFIX.len();
                let mut values = serde_json::Deserializer::from_str(&message.text[offset..])
                    .into_iter::<Value>();
                values.next()?.ok()
            });
            Some(MockModelResponse::from(document.map_or_else(
                || "missing settled capture".into(),
                |value| value.to_string(),
            )))
        }
        BOB => Some(MockModelResponse::from(
            if request
                .messages
                .iter()
                .any(|message| message.text.contains(PREFIX) || message.text.contains(MARKER))
            {
                "BOB-LEAKED-ALICE"
            } else {
                "BOB-ISOLATED"
            },
        )),
        _ => None,
    }
}

async fn send(harness: &Harness, session_id: &str, message: &str) {
    harness
        .runtime
        .dispatch_session(
            session_id,
            SessionCommand::Send(SendCommand {
                payload: DeliverPayload {
                    message: Some(UserContent::text(message)),
                    ..Default::default()
                },
                ..Default::default()
            }),
        )
        .await
        .expect("accept next real conversation turn");
    drive(&harness.engine, session_id).await;
}

fn assert_capture(events: &[Value], session_id: &str) -> Value {
    let response = last_message(events).expect("recall turn produced a real final reply");
    let summary: Value = serde_json::from_str(&response).unwrap_or_else(|error| {
        panic!("actual model request lacked settled recall: {response}: {error}")
    });
    assert_eq!(summary["captureCount"], 1);
    assert_eq!(summary["sawUser"], true);
    assert_eq!(summary["sawAssistant"], true);
    assert_eq!(summary["marker"], MARKER);
    assert_eq!(summary["sessionId"], session_id);
    let first_completion = events
        .iter()
        .find(|event| event["type"] == "turn.completed")
        .expect("actual producer published first turn completion");
    assert_eq!(summary["turnId"], first_completion["data"]["turnId"]);
    assert_eq!(summary["sequence"], first_completion["data"]["sequence"]);
    assert_eq!(
        summary["operationId"],
        adam_memory::memory_operation_id(
            "turn.completed",
            summary["sequence"].as_u64().expect("sequence"),
            session_id,
            "settled",
            summary["turnId"].as_str(),
        )
    );
    summary
}

pub(super) async fn journeys(harness: &Harness) {
    let alice = harness
        .runtime
        .create_session(run_input(
            FIRST,
            "http:settled-history:alice",
            "settled-alice",
        ))
        .await
        .expect("create actual Alice conversation");
    drive(&harness.engine, &alice.session_id).await;
    let first = recorded_events(&harness.runtime, &alice.session_id).await;
    assert_eq!(last_message(&first).as_deref(), Some(MARKER));
    send(harness, &alice.session_id, RECALL).await;
    let alice_events = recorded_events(&harness.runtime, &alice.session_id).await;
    let alice_summary = assert_capture(&alice_events, &alice.session_id);
    assert_eq!(
        alice_events
            .iter()
            .filter(|event| event["type"] == "turn.completed")
            .count(),
        2
    );

    let bob = harness
        .runtime
        .create_session(run_input(BOB, "http:settled-history:bob", "settled-bob"))
        .await
        .expect("create separate principal conversation");
    drive(&harness.engine, &bob.session_id).await;
    let bob_events = recorded_events(&harness.runtime, &bob.session_id).await;
    assert_eq!(last_message(&bob_events).as_deref(), Some("BOB-ISOLATED"));

    let failure = harness
        .runtime
        .create_session(run_input(
            FAILURE,
            "http:settled-history:failure",
            "settled-failure",
        ))
        .await
        .expect("create capture-failure conversation");
    drive(&harness.engine, &failure.session_id).await;
    let failure_events = recorded_events(&harness.runtime, &failure.session_id).await;
    assert_eq!(last_message(&failure_events).as_deref(), Some(MARKER));
    assert_eq!(state().failed_captures.load(Ordering::SeqCst), 1);
    assert!(
        failure_events
            .iter()
            .any(|event| event["type"] == "turn.completed")
    );
    assert!(
        !failure_events
            .iter()
            .any(|event| event["type"] == "turn.failed")
    );
    send(harness, &failure.session_id, FAILURE_RECALL).await;
    let recalled = recorded_events(&harness.runtime, &failure.session_id).await;
    let sibling = assert_capture(&recalled, &failure.session_id);
    assert_ne!(alice_summary["scopeKey"], sibling["scopeKey"]);
    assert_eq!(state().failed_captures.load(Ordering::SeqCst), 1);
}
