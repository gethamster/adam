//! `evals/runtime/session-create-idempotency.eval.ts`: concurrent creates under the same
//! `operationId` converge on one owning session, serial retries resolve the race, and a
//! different authenticated issuer under the same `operationId` owns a distinct session.

use std::collections::BTreeSet;

use adam::serde_json::json;
use adam_client::transport::Method;
use adam_evals::expect::satisfies;
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EventMatch};
use adam_protocol::JsonValue;
use bytes::Bytes;

const PRINCIPAL_A: &str = "Bearer e2e-create-once-a";
const PRINCIPAL_B: &str = "Bearer e2e-create-once-b";

#[adam::eval(
    description: "Concurrent create candidates converge on one owner, serial retries resolve it, and issuers remain isolated.",
)]
async fn session_create_idempotency(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let operation_id = format!("session-create-idempotency-{}", adam_protocol::ulid::create_ulid());
    let message = format!("CREATE-ONCE-INITIAL-{}", adam_protocol::ulid::create_ulid());

    let (first, concurrent) = tokio::try_join!(
        create_session(&t, PRINCIPAL_A, &operation_id, &message),
        create_session(&t, PRINCIPAL_A, &operation_id, &message),
    )?;

    let mut accepted_candidates: BTreeSet<String> = BTreeSet::new();
    accepted_candidates.insert(first.session_id.clone());
    accepted_candidates.insert(concurrent.session_id.clone());

    let mut replay: Option<CreateSessionResponse> = None;
    for delay_ms in [100u64, 200, 400, 800, 1_600] {
        t.sleep(Some(delay_ms)).await?;
        let retry = create_session(&t, PRINCIPAL_A, &operation_id, &message).await?;
        if accepted_candidates.contains(&retry.session_id) {
            replay = Some(retry);
            break;
        }
        accepted_candidates.insert(retry.session_id.clone());
    }
    let replay = replay
        .ok_or_else(|| EvalAbort::failed("The operation owner was not resolvable after startup."))?;

    let other_issuer = create_session(&t, PRINCIPAL_B, &operation_id, &message).await?;
    let replay_session_id = replay.session_id.clone();
    t.require(
        JsonValue::String(other_issuer.session_id.clone()),
        satisfies(
            move |value| value.as_str() != Some(replay_session_id.as_str()),
            "the same operation under another issuer owns a distinct session",
        ),
    )
    .await?;

    let first_turn_watch = t.target().watch_turn(&replay.session_id, None)?;
    let issuer_turn_watch = t.target().watch_turn(&other_issuer.session_id, None)?;
    let (first_turn, issuer_turn) =
        tokio::try_join!(first_turn_watch.result(), issuer_turn_watch.result())?;
    first_turn.expect_ok()?;
    first_turn.event(
        EventMatch::new("message.received")
            .data(json!({ "message": message }))
            .count(1),
    );
    first_turn.event(EventMatch::new("step.started").count(1));
    issuer_turn.expect_ok()?;
    issuer_turn.event(
        EventMatch::new("message.received")
            .data(json!({ "message": message }))
            .count(1),
    );
    issuer_turn.event(EventMatch::new("step.started").count(1));

    let probe = format!("CREATE-ONCE-PROBE-{}", adam_protocol::ulid::create_ulid());
    let live_probe = t.target().watch_turn(
        &first_turn.session_id,
        Some(first_turn.events.len() as i64),
    )?;
    continue_session(&t, PRINCIPAL_A, &first_turn.session_id, &probe).await?;
    let probe_turn = live_probe.result().await?;
    probe_turn.expect_ok()?;
    probe_turn.event(
        EventMatch::new("message.received")
            .data(json!({ "message": probe }))
            .count(1),
    );
    probe_turn.event(EventMatch::new("step.started").count(1));

    Ok(())
}

#[derive(Clone, Debug)]
struct CreateSessionResponse {
    session_id: String,
}

async fn create_session(
    t: &EvalContext,
    authorization: &str,
    operation_id: &str,
    message: &str,
) -> Result<CreateSessionResponse, EvalAbort> {
    let body = json!({ "message": message, "operationId": operation_id });
    let bytes = Bytes::from(adam::serde_json::to_vec(&body).expect("serializable body"));
    let response = t
        .target()
        .client()
        .fetch(
            "/eve/v1/session",
            Method::Post,
            Some(bytes),
            Some(vec![
                ("authorization".to_string(), authorization.to_string()),
                ("content-type".to_string(), "application/json".to_string()),
            ]),
            None,
        )
        .await?;
    let status = response.status;
    let text = response.text().await?;
    if !(200..300).contains(&status) {
        return Err(EvalAbort::failed(format!(
            "POST /eve/v1/session failed ({status}): {text}"
        )));
    }
    let parsed: JsonValue = adam::serde_json::from_str(&text).map_err(|error| {
        EvalAbort::failed(format!("Unexpected /eve/v1/session response: {error}: {text}"))
    })?;
    let session_id = parsed
        .get("sessionId")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| EvalAbort::failed(format!("Missing 'sessionId' in response: {text}")))?
        .to_string();
    Ok(CreateSessionResponse { session_id })
}

async fn continue_session(
    t: &EvalContext,
    authorization: &str,
    session_id: &str,
    message: &str,
) -> Result<(), EvalAbort> {
    let body = json!({ "message": message });
    let bytes = Bytes::from(adam::serde_json::to_vec(&body).expect("serializable body"));
    let response = t
        .target()
        .client()
        .fetch(
            &format!("/eve/v1/session/{session_id}"),
            Method::Post,
            Some(bytes),
            Some(vec![
                ("authorization".to_string(), authorization.to_string()),
                ("content-type".to_string(), "application/json".to_string()),
            ]),
            None,
        )
        .await?;
    let status = response.status;
    if !(200..300).contains(&status) {
        let text = response.text().await.unwrap_or_default();
        return Err(EvalAbort::failed(format!(
            "POST continuation failed ({status}): {text}"
        )));
    }
    Ok(())
}
