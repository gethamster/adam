//! Port of `agent/channels/lifecycle.ts`: fixture-only capability routes addressed by a per-eval
//! random `key`, so only the eval that registered a key can inspect or release its own gates.
//!
//! `adam::channel!` with hand-written routes is not in the macro set yet
//! (`e2e/fixtures/hello/agent/channels/webhook.rs`), so this is exported through the generic
//! `adam::export!` escape hatch, exactly like that fixture. The state this channel reads/writes
//! is `crate::support::lifecycle`'s in-process registry rather than eve's durable per-run
//! writable/readable stream and `resumeHook` — see that module's doc comment for the precise gap
//! (no `create_hook`/`resume_hook`/durable-run-stream primitive is reachable from authored code
//! yet). `notificationCount` and `status` in the `settled` response are therefore this registry's
//! own bookkeeping, not eve's real `world.steps`/`world.events` audit or `run.status`.

use adam::Export;
use adam::channel::define_channel::{ChannelDefinition, define_channel};
use adam::channel::http::{ChannelRequest, ChannelResponse};
use adam::channel::routes::post;
use http::StatusCode;
use serde::Deserialize;

use crate::support::lifecycle::{self, LifecycleMarker};

#[derive(Debug, Deserialize)]
struct Body {
    key: String,
    #[serde(default)]
    index: Option<u64>,
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    marker: Option<String>,
}

fn bad_request(message: &str) -> ChannelResponse {
    ChannelResponse::json(StatusCode::BAD_REQUEST, &serde_json::json!({ "error": message }))
}

fn forbidden() -> ChannelResponse {
    ChannelResponse::text(StatusCode::FORBIDDEN, "")
}

pub fn __adam_default() -> Export {
    define_channel(ChannelDefinition::<()>::new(vec![post(
        "/eve/v1/task-lifecycle/:sessionId/:action",
        |request: ChannelRequest, args| async move {
            // Every route is scoped by `key` alone (see the module doc); `sessionId` is kept in
            // the path only to mirror eve's route shape.
            if args.params.get("sessionId").is_none() {
                return Ok(bad_request("missing sessionId"));
            }
            let Some(action) = args.params.get("action").cloned() else {
                return Ok(bad_request("missing action"));
            };
            let body: Body = match request.json() {
                Ok(body) => body,
                Err(error) => return Ok(bad_request(&error.to_string())),
            };
            if body.key.trim().is_empty() {
                return Ok(bad_request("key must not be empty"));
            }

            match action.as_str() {
                "next" => {
                    let index = body.index.unwrap_or(0) as usize;
                    let event = lifecycle::read_event(&body.key, index).await;
                    Ok(ChannelResponse::ok_json(&event))
                }
                "release" | "active" => {
                    let Some(token) = body.token else {
                        return Ok(bad_request("missing token"));
                    };
                    if action == "active" {
                        let active = lifecycle::gate_active(&body.key, &token);
                        return Ok(ChannelResponse::ok_json(&serde_json::json!({
                            // eve answers with the gated run's own status
                            // (`getRun(hook.runId).status`): a held gate's run is `running`.
                            "status": if active { "running" } else { "completed" },
                        })));
                    }
                    if lifecycle::release_gate(&body.key, &token) {
                        Ok(ChannelResponse::ok_json(&serde_json::json!({ "released": true })))
                    } else {
                        Ok(forbidden())
                    }
                }
                "settled" => {
                    let Some(marker_text) = body.marker else {
                        return Ok(bad_request("missing marker"));
                    };
                    let Some(marker) = LifecycleMarker::parse(&marker_text) else {
                        return Ok(bad_request("invalid marker"));
                    };
                    let count = lifecycle::await_settlement(&body.key, marker).await;
                    Ok(ChannelResponse::ok_json(&serde_json::json!({
                        "marker": marker.as_str(),
                        "status": "completed",
                        "notificationCount": count,
                    })))
                }
                _ => Ok(bad_request("unknown action")),
            }
        },
    )]))
    .into_export()
}
