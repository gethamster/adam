//! Test seams: a scripted HTTP target and hand-built sessions/turns.
//!
//! No eve counterpart — eve's tests reach for `vi.mock` and ad-hoc fakes. adam needs concrete
//! constructors instead, and fixture crates writing their own eval tests use the same ones.

use std::sync::Arc;

use adam_client::Client;
use adam_client::clock::TokioSleeper;
use adam_client::transport::{HttpTransport, ScriptedResponse, ScriptedTransport};
use adam_client::types::ClientOptions;
use adam_protocol::message::{EVE_SESSION_ID_HEADER, EVE_STREAM_VERSION_HEADER, StreamEvent};
use adam_protocol::stream_version::MessageStreamVersion;

use crate::abort::EvalSignal;
use crate::assertions::collector::AssertionCollector;
use crate::conformance::testing::to_ndjson;
use crate::context::{EvalContext, EvalContextDeps, create_eval_context};
use crate::session::{EvalSession, EvalSessionInput, EvalTurn};
use crate::session_manager::{EvalSessionManager, EvalSessionManagerInput};
use crate::target::create_eval_target_handle;
use crate::types::{EvalOutcome, TargetCapabilities, TargetKind};

/// The host every scripted target answers on.
pub const SCRIPTED_HOST: &str = "http://eval.test";

/// A client bound to a scripted, in-memory transport.
pub fn scripted_client(transport: Arc<dyn HttpTransport>) -> Client {
    Client::with_transport(
        ClientOptions::new(SCRIPTED_HOST),
        transport,
        Arc::new(TokioSleeper),
    )
}

/// The `202 Accepted` body the message route returns for one turn.
pub fn accepted_response(session_id: &str, delivery_id: &str) -> ScriptedResponse {
    ScriptedResponse::json(
        202,
        serde_json::json!({ "sessionId": session_id, "deliveryId": delivery_id }),
    )
    .header(EVE_SESSION_ID_HEADER, session_id)
}

/// An NDJSON stream response carrying `events`.
///
/// The stream-version header is required: `adam-client` refuses a stream that does not declare
/// its schema version, exactly as it would refuse a real server that omitted it.
pub fn stream_response(events: &[StreamEvent]) -> ScriptedResponse {
    let body = to_ndjson(events);
    ScriptedResponse {
        status: 200,
        headers: vec![
            ("content-type".into(), "application/x-ndjson".into()),
            (
                EVE_STREAM_VERSION_HEADER.into(),
                MessageStreamVersion::CURRENT.as_str().into(),
            ),
        ],
        chunks: body
            .lines()
            .map(|line| Ok(bytes::Bytes::from(format!("{line}\n"))))
            .collect(),
    }
}

/// The delivery id [`scripted_turn_transport`] and [`stream_response_for`] use by default.
pub const SCRIPTED_DELIVERY_ID: &str = "delivery-1";

/// Stamps `delivery_id` onto every event's envelope.
///
/// A real server tags the events belonging to an accepted message with its delivery id, and
/// `adam-client` filters a send's stream by that tag — an untagged stream looks to it like
/// another turn's traffic and is skipped entirely.
pub fn with_delivery_id(events: &[StreamEvent], delivery_id: &str) -> Vec<StreamEvent> {
    events
        .iter()
        .map(|event| {
            let mut event = event.clone();
            if let Some(meta) = &mut event.meta {
                meta.delivery_ids = Some(vec![delivery_id.to_string()]);
            }
            event
        })
        .collect()
}

/// [`stream_response`] over events tagged with `delivery_id`.
pub fn stream_response_for(events: &[StreamEvent], delivery_id: &str) -> ScriptedResponse {
    stream_response(&with_delivery_id(events, delivery_id))
}

/// A transport that answers one `POST` turn with `202 Accepted` and then streams `events`.
pub fn scripted_turn_transport(
    session_id: &str,
    events: Vec<StreamEvent>,
) -> Arc<ScriptedTransport> {
    Arc::new(ScriptedTransport::new(vec![
        accepted_response(session_id, SCRIPTED_DELIVERY_ID),
        stream_response_for(&events, SCRIPTED_DELIVERY_ID),
    ]))
}

/// An [`EvalSession`] attached to `session_id` on a scripted client.
pub fn scripted_session(client: &Client, session_id: &str) -> EvalSession {
    let session = client
        .sessions
        .attach(session_id, Some(0))
        .expect("attach a scripted session");
    EvalSession::new(EvalSessionInput {
        collector: AssertionCollector::new(),
        on_session_start: None,
        primary: true,
        session,
        on_turn: Arc::new(|| {}),
        signal: EvalSignal::never(),
    })
}

/// A hand-built [`EvalTurn`] over `events`, for assertion and formatting tests that do not need
/// a live stream.
pub fn turn_for_tests(events: Vec<StreamEvent>, status: EvalOutcome) -> EvalTurn {
    let client = scripted_client(Arc::new(ScriptedTransport::empty()));
    let session = scripted_session(&client, "session-1");
    crate::session::build_turn_for_tests(session, events, status)
}

/// An [`EvalContext`] wired to a scripted client that answers nothing, for tests that only
/// exercise the context's own behaviour.
pub fn eval_context_for_tests() -> EvalContext {
    eval_context_over(Arc::new(ScriptedTransport::empty()))
}

/// An [`EvalContext`] wired to `transport`.
pub fn eval_context_over(transport: Arc<dyn HttpTransport>) -> EvalContext {
    let client = Arc::new(scripted_client(transport));
    let collector = AssertionCollector::new();
    create_eval_context(EvalContextDeps {
        manager: EvalSessionManager::new(EvalSessionManagerInput {
            client: Arc::clone(&client),
            collector: Some(Arc::clone(&collector)),
            on_session_start: None,
            signal: EvalSignal::never(),
        }),
        collector,
        target: create_eval_target_handle(
            client,
            TargetKind::Local,
            SCRIPTED_HOST,
            TargetCapabilities { dev_routes: true },
        ),
        signal: EvalSignal::never(),
        judge: None,
        log: Arc::new(|_| {}),
        shared_context: None,
    })
}
