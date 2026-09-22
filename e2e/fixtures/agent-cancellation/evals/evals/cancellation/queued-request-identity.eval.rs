use adam_evals::EvalAssertions;
use std::collections::BTreeSet;

use adam_evals::EventMatch;

struct Group {
    actor: Option<&'static str>,
    markers: &'static [&'static str],
}

const GROUPS: &[Group] = &[
    Group {
        actor: Some("bob"),
        markers: &["bob-first"],
    },
    Group {
        actor: Some("carol"),
        markers: &["carol-first", "carol-second"],
    },
    Group {
        actor: Some("bob"),
        markers: &["bob-second"],
    },
    Group {
        actor: None,
        markers: &["guest-first"],
    },
    Group {
        actor: None,
        markers: &["guest-second"],
    },
];

fn message_for(marker: &str) -> String {
    format!(
        "The team is recording work requests. Please call record-request with marker \"{marker}\" exactly once for this request, then report its result."
    )
}

/// Queued channel requests batch only adjacent matching identities and retain their auth.
#[adam::eval(
    description: "Queued channel requests batch only adjacent matching identities and retain their auth.",
    timeout_ms: 240_000
)]
async fn queued_request_identity(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    let target = t.target().clone();
    let thread_id = crate::helpers::new_id();

    let post = |message: String, actor: Option<&'static str>| {
        let target = target.clone();
        let thread_id = thread_id.clone();
        async move {
            let (_, body) = crate::helpers::post_json(
                &target,
                &format!("/threads/{thread_id}/messages"),
                serde_json::json!({ "actor": actor, "message": message, "turnPolicy": "queue" }),
            )
            .await?;
            body["sessionId"]
                .as_str()
                .map(str::to_string)
                .ok_or_else(|| adam_evals::EvalAbort::failed("message delivery failed"))
        }
    };

    let session_id = post("Please wait for cancellation.".to_string(), Some("alice")).await?;
    let active = target.watch_turn(&session_id, None)?;
    active
        .wait_for_event(
            "actions.requested",
            Some(crate::helpers::actions_requested_matcher(
                "wait-for-cancellation",
            )),
        )
        .await?;

    for group in GROUPS {
        for marker in group.markers {
            let accepted = post(message_for(marker), group.actor).await?;
            if accepted != session_id {
                return Err(adam_evals::EvalAbort::failed(
                    "every queued message stays on the same session id",
                ));
            }
        }
    }

    let (status, _) = crate::helpers::post_json(
        &target,
        &format!("/threads/{thread_id}/stop"),
        serde_json::json!({}),
    )
    .await?;
    if !(200..300).contains(&status) {
        return Err(adam_evals::EvalAbort::failed(format!(
            "stop failed ({status})"
        )));
    }
    let cancelled = active.result().await?;
    cancelled.event(EventMatch::new("turn.cancelled").count(1));
    cancelled.not_event(EventMatch::new("turn.failed"));

    let mut cursor = cancelled.events.len() as i64;
    let mut turn_ids: BTreeSet<String> = BTreeSet::new();
    let mut delivery_ids: BTreeSet<String> = BTreeSet::new();
    for group in GROUPS {
        let live = target.watch_turn(&session_id, Some(cursor))?;
        let turn = live.result().await?;
        turn.expect_ok()?;
        turn.called_tool(
            "record-request",
            adam_evals::ToolCallMatchOptions::default()
                .count(group.markers.len())
                .status(adam_evals::ActionStatus::Completed),
        );
        let message = group
            .markers
            .iter()
            .map(|marker| message_for(marker))
            .collect::<Vec<_>>()
            .join("\n\n");
        turn.event(EventMatch::new("message.received").count(1));
        turn.not_event(EventMatch::new("turn.cancelled"));
        turn.not_event(EventMatch::new("turn.failed"));

        let received = turn
            .events
            .iter()
            .find(|event| event.event_type() == "message.received")
            .ok_or_else(|| adam_evals::EvalAbort::failed("missing queued message event"))?;
        let data = adam_evals::r#match::event_data(received).ok_or_else(|| {
            adam_evals::EvalAbort::failed("message.received event has no data")
        })?;
        if data.get("message").and_then(|v| v.as_str()) != Some(message.as_str()) {
            return Err(adam_evals::EvalAbort::failed(
                "the turn retains the exact batched message",
            ));
        }
        if let Some(turn_id) = data.get("turnId").and_then(|v| v.as_str()) {
            turn_ids.insert(turn_id.to_string());
        }
        let ids: &[String] = received
            .meta
            .as_ref()
            .and_then(|meta| meta.delivery_ids.as_deref())
            .unwrap_or(&[]);
        if ids.len() != group.markers.len() {
            return Err(adam_evals::EvalAbort::failed(
                "the turn retains every batched delivery",
            ));
        }
        for id in ids {
            delivery_ids.insert(id.clone());
        }
        cursor += turn.events.len() as i64;
    }

    if turn_ids.len() != GROUPS.len() {
        return Err(adam_evals::EvalAbort::failed(
            "each identity group owns a distinct turn",
        ));
    }
    let total_markers: usize = GROUPS.iter().map(|group| group.markers.len()).sum();
    if delivery_ids.len() != total_markers {
        return Err(adam_evals::EvalAbort::failed(
            "each request retains its delivery ID",
        ));
    }

    t.succeeded();
    Ok(())
}
