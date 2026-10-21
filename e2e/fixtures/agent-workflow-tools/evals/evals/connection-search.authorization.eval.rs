use adam_client::transport::Method;
use adam_evals::{
    EvalAbort, EvalAssertions, EvalContext, EventMatch, ToolCallMatchOptions, ValueMatcher,
};
use serde_json::{Value, json};

/// The fixed search result includes the discovered connection/tool pair and signature.
fn discovers_list_items(value: Option<&Value>) -> bool {
    value
        .and_then(|value| value.get("tools"))
        .and_then(Value::as_array)
        .is_some_and(|entries| {
            entries.iter().any(|entry| {
                entry.get("connection").and_then(Value::as_str) == Some("private-catalog")
                    && entry.get("tool").and_then(Value::as_str) == Some("list_items")
                    && entry.get("signature").is_some_and(Value::is_string)
            })
        })
}

fn candidate_id(event: &adam_protocol::message::StreamEvent) -> Option<Value> {
    serde_json::to_value(event)
        .ok()?
        .get("data")?
        .get("candidateId")
        .cloned()
}

/// The `session.started` dynamic connection resolver (`agent/connections/private-catalog.rs`)
/// must reach the runtime registry so `connection_search` is advertised at all; the private
/// catalog then parks the explicit `signIn: true` request before its tools can be discovered.
#[adam::eval(
    description: "Connection search pauses for sign-in, then discovers tools over authenticated HTTP.",
    timeout_ms: 90_000
)]
async fn connection_search_authorization(t: EvalContext) -> Result<(), EvalAbort> {
    let started = t
        .send_text(
            "Alice wants to see which tools are available in private-catalog. Search for its items tools, then report the available tool names.",
        )
        .await?;
    let session = started.session.clone();
    started.expect_ok()?;
    started.event(EventMatch::new("authorization.required").count(1));
    started.not_event(EventMatch::new("authorization.completed"));
    started.event(EventMatch::new("session.waiting").count(1));

    let Some(required) = started
        .events
        .iter()
        .find(|event| event.event_type() == "authorization.required")
        .cloned()
    else {
        return Err(EvalAbort::failed(
            "Connection search did not produce an authorization challenge.",
        ));
    };
    let callback = crate::shared::fixture_authorization_callback(
        t.target().url(),
        crate::shared::authorization_url(&required).as_deref(),
    )?;

    let response = t.target().fetch(&callback, Method::Get, None).await?;
    if !(200..300).contains(&response.status) {
        return Err(EvalAbort::failed(format!(
            "Authorization callback failed ({}).",
            response.status
        )));
    }

    // The callback resumes the parked session on its own turn (eve's `watchTurn` from the
    // stream index the first turn ended at); the shared probe loop follows the stream to it.
    let (_completed, _session, resumed) =
        crate::shared::wait_for_event(&t, session, None, "authorization.completed", false).await?;
    let Some(completed) = resumed else {
        return Err(EvalAbort::failed(
            "The sign-in callback did not resume the session on a new turn.",
        ));
    };
    completed.expect_ok()?;
    completed.no_failed_actions();
    completed.not_event(EventMatch::new("authorization.required"));
    // eve matches `{ candidateId, outcome }`; an inline challenge without an approval candidate
    // carries no candidate id on either event, so only a present id is pinned.
    let mut expected = vec![("outcome", ValueMatcher::from(json!("authorized")))];
    if let Some(candidate_id) = candidate_id(&required).filter(|id| !id.is_null()) {
        expected.push(("candidateId", ValueMatcher::from(candidate_id)));
    }
    completed.event(
        EventMatch::new("authorization.completed")
            .count(1)
            .data(ValueMatcher::object(expected)),
    );
    completed.called_tool(
        "connection_search",
        ToolCallMatchOptions::default()
            .count(1)
            .output(ValueMatcher::predicate(discovers_list_items)),
    );
    completed.message_includes("private-catalog");
    completed.message_includes("list_items");
    Ok(())
}
