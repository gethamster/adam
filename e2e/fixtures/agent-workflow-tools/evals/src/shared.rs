//! Shared driver helpers for the probe and sign-in evals (a port of eve's
//! `evals/agent-probe.shared.ts`: `runProbe`, `runStepAuth`, `runRejectedStepAuth`,
//! `waitForInput`, `waitForEvent`, `waitForMarker`, plus the fixture's
//! `fixtureAuthorizationCallback`).

use adam_client::transport::Method;
use adam_evals::{EvalAbort, EvalAssertions, EvalContext, EvalSession, EvalTurn};
use adam_protocol::message::StreamEvent;

/// How many follow-up turns a probe watches before giving up on an event or marker.
const MAX_ATTEMPTS: usize = 10;

fn event_json(event: &StreamEvent) -> serde_json::Value {
    serde_json::to_value(event).unwrap_or(serde_json::Value::Null)
}

/// `event.data.authorization?.url` off an `authorization.required` event.
pub fn authorization_url(event: &StreamEvent) -> Option<String> {
    event_json(event)
        .get("data")?
        .get("authorization")?
        .get("url")?
        .as_str()
        .map(str::to_string)
}

/// `event.data.outcome` off an `authorization.completed` event.
pub fn authorization_outcome(event: &StreamEvent) -> Option<String> {
    event_json(event)
        .get("data")?
        .get("outcome")?
        .as_str()
        .map(str::to_string)
}

/// `fixtureAuthorizationCallback(target, callback)`: the local world's `localhost` callback and
/// the eval's loopback IP reach the same server, so the callback is re-pointed at the eval's own
/// target host before it is fetched. Returns the path (plus query) to fetch against the target.
pub fn fixture_authorization_callback(
    target: &str,
    callback: Option<&str>,
) -> Result<String, EvalAbort> {
    let Some(callback) = callback else {
        return Err(EvalAbort::failed(
            "Authorization probe produced no callback URL",
        ));
    };
    let mut url = url::Url::parse(callback).map_err(|error| {
        EvalAbort::failed(format!("Invalid authorization callback URL: {error}"))
    })?;
    let target_url = url::Url::parse(target)
        .map_err(|error| EvalAbort::failed(format!("Invalid target URL: {error}")))?;
    let loopback = ["localhost", "127.0.0.1", "[::1]"];
    if url.scheme() == "http"
        && target_url.scheme() == "http"
        && loopback.contains(&url.host_str().unwrap_or_default())
        && loopback.contains(&target_url.host_str().unwrap_or_default())
    {
        let host = target_url.host_str().unwrap_or_default().to_string();
        url.set_host(Some(&host))
            .map_err(|error| EvalAbort::failed(format!("Cannot repoint callback host: {error}")))?;
    }
    if url.origin() != target_url.origin() {
        return Err(EvalAbort::failed(
            "Expected the fixture authorization callback on this deployment",
        ));
    }
    Ok(match url.query() {
        Some(query) => format!("{}?{}", url.path(), query),
        None => url.path().to_string(),
    })
}

/// Fetches the sign-in callback against the eval target; the fixture auth provider completes the
/// authorization from the `code` it carries.
pub async fn complete_sign_in(t: &EvalContext, required: &StreamEvent) -> Result<u16, EvalAbort> {
    let path =
        fixture_authorization_callback(t.target().url(), authorization_url(required).as_deref())?;
    let response = t.target().fetch(&path, Method::Get, None).await?;
    Ok(response.status)
}

/// Watches the next turn on `session` from its current stream cursor.
fn watch_next(
    t: &EvalContext,
    session: &EvalSession,
) -> Result<adam_evals::EvalLiveTurn, EvalAbort> {
    let state = session.client_state();
    t.target()
        .watch_turn(&state.session_id, Some(state.stream_index))
}

/// `waitForEvent`: the first `event_type` event on `initial_turn` or on the next turns of
/// `session`. Returns the event and the turn that carried it (`None` when it was on
/// `initial_turn`), whose session is the cursor to keep watching from.
pub async fn wait_for_event(
    t: &EvalContext,
    session: EvalSession,
    initial_turn: Option<&EvalTurn>,
    event_type: &str,
    allow_failed_actions: bool,
) -> Result<(StreamEvent, EvalSession, Option<EvalTurn>), EvalAbort> {
    let mut session = session;
    let mut events: Vec<StreamEvent> = initial_turn
        .map(|turn| turn.events.clone())
        .unwrap_or_default();
    let mut carrier: Option<EvalTurn> = None;
    for _attempt in 0..MAX_ATTEMPTS {
        if let Some(event) = events
            .iter()
            .find(|candidate| candidate.event_type() == event_type)
        {
            return Ok((event.clone(), session, carrier));
        }
        let live = watch_next(t, &session)?;
        let turn = live.result().await?;
        if !allow_failed_actions {
            turn.no_failed_actions();
        }
        events = turn.events.clone();
        session = turn.session.clone();
        carrier = Some(turn);
    }
    Err(EvalAbort::failed(format!(
        "Probe did not surface {event_type}."
    )))
}

/// `waitForMarker`: the first turn whose message includes `marker`.
pub async fn wait_for_marker(
    t: &EvalContext,
    session: EvalSession,
    initial_turn: Option<&EvalTurn>,
    marker: &str,
) -> Result<EvalTurn, EvalAbort> {
    if let Some(turn) = initial_turn
        && turn
            .message
            .as_deref()
            .is_some_and(|message| message.contains(marker))
    {
        return Ok(turn.clone());
    }
    let mut session = session;
    for _attempt in 0..MAX_ATTEMPTS {
        let live = watch_next(t, &session)?;
        let turn = live.result().await?;
        turn.no_failed_actions();
        if turn
            .message
            .as_deref()
            .is_some_and(|message| message.contains(marker))
        {
            return Ok(turn);
        }
        session = turn.session.clone();
    }
    Err(EvalAbort::failed(format!(
        "Probe did not produce {marker}."
    )))
}

/// `runStepAuth(t, scenario)`: a workflow tool body asks for a token, the eval completes the
/// sign-in through the callback URL, and the body then succeeds.
pub async fn run_step_auth(t: &EvalContext, scenario: &str) -> Result<(), EvalAbort> {
    let started = t
        .send_text(&format!("WORKFLOW-STEP-AUTH-{scenario}"))
        .await?;
    let (required, session, _) = wait_for_event(
        t,
        started.session.clone(),
        Some(&started),
        "authorization.required",
        false,
    )
    .await?;

    let status = complete_sign_in(t, &required).await?;
    if !(200..300).contains(&status) {
        return Err(EvalAbort::failed(format!(
            "Authorization callback failed ({status})."
        )));
    }

    let (_completed, session, _) =
        wait_for_event(t, session, None, "authorization.completed", false).await?;
    let done = wait_for_marker(t, session, None, "WORKFLOW-STEP-AUTH:authorized").await?;
    done.no_failed_actions();
    Ok(())
}

/// `runRejectedStepAuth(t)`: the service rejects the freshly minted token, so the body fails
/// without prompting for sign-in again, and the spent callback is gone.
pub async fn run_rejected_step_auth(t: &EvalContext) -> Result<(), EvalAbort> {
    let started = t.send_text("WORKFLOW-STEP-AUTH-REJECTED").await?;
    let (required, session, _) = wait_for_event(
        t,
        started.session.clone(),
        Some(&started),
        "authorization.required",
        false,
    )
    .await?;

    let path =
        fixture_authorization_callback(t.target().url(), authorization_url(&required).as_deref())?;
    let response = t.target().fetch(&path, Method::Get, None).await?;
    if !(200..300).contains(&response.status) {
        return Err(EvalAbort::failed(format!(
            "Authorization callback failed ({}).",
            response.status
        )));
    }

    let (completed, _session, _) =
        wait_for_event(t, session, None, "authorization.completed", true).await?;
    if authorization_outcome(&completed).as_deref() != Some("failed") {
        return Err(EvalAbort::failed(
            "A token rejected immediately after sign-in must fail authorization.",
        ));
    }

    let repeated = t.target().fetch(&path, Method::Get, None).await?;
    if repeated.status != 404 {
        return Err(EvalAbort::failed(format!(
            "The completed authorization callback must be disposed (got {}).",
            repeated.status
        )));
    }
    Ok(())
}

/// Which blocking local workflow-subagent probe to drive (`ProbeCase`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProbeKind {
    Auth,
    Hitl,
}

/// `runProbe(t, { kind })`: `blocking_agent_probe` delegates to a local subagent whose tool
/// either parks on human approval or on interactive authorization; the eval answers it and
/// waits for the subagent's marker to reach the root session.
pub async fn run_probe(t: &EvalContext, kind: ProbeKind) -> Result<(), EvalAbort> {
    let label = match kind {
        ProbeKind::Auth => "auth",
        ProbeKind::Hitl => "hitl",
    };
    let started = t
        .send_text(&format!("WORKFLOW-PROBE-blocking-local-{label}"))
        .await?;
    started.expect_ok()?;

    match kind {
        ProbeKind::Hitl => {
            let blocked = wait_for_input(t, started.session.clone(), "approval_gate").await?;
            let approved = blocked.respond_all("approve").await?;
            approved.expect_ok()?;
            wait_for_marker(t, blocked, Some(&approved), "WORKFLOW-HITL:approved").await?;
        }
        ProbeKind::Auth => {
            let (required, session, _) = wait_for_event(
                t,
                started.session.clone(),
                Some(&started),
                "authorization.required",
                false,
            )
            .await?;
            let status = complete_sign_in(t, &required).await?;
            if !(200..300).contains(&status) {
                return Err(EvalAbort::failed(format!(
                    "Authorization callback failed ({status})."
                )));
            }
            let (_completed, session, _) =
                wait_for_event(t, session, None, "authorization.completed", false).await?;
            wait_for_marker(t, session, None, "WORKFLOW-AUTH:authorized").await?;
        }
    }

    t.succeeded();
    t.no_failed_actions();
    Ok(())
}

/// `waitForInput`: the session cursor once a pending input request for `tool_name` surfaces.
pub async fn wait_for_input(
    t: &EvalContext,
    session: EvalSession,
    tool_name: &str,
) -> Result<EvalSession, EvalAbort> {
    let mut session = session;
    for _attempt in 0..MAX_ATTEMPTS {
        if session
            .pending_input_requests()
            .iter()
            .any(|request| request.action.tool_name == tool_name)
        {
            session.require_input_request(adam_evals::InputRequestMatchOptions {
                tool_name: Some(tool_name.to_string()),
                ..Default::default()
            })?;
            return Ok(session);
        }
        let live = watch_next(t, &session)?;
        let turn = live.result().await?;
        turn.no_failed_actions();
        session = turn.session.clone();
    }
    Err(EvalAbort::failed(format!(
        "Probe did not surface input for {tool_name}."
    )))
}
