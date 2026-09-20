//! Development-only routes, mounted only when [`crate::config::HostMode::Development`]
//! (`internal/nitro/routes/dev-runtime-artifacts.ts`, `routes/dev-schedule-dispatch.ts`).
//!
//! `/eve/v1/dev/runtime-artifacts/{rebuild,suspend,resume}` are eve's dev-server rebuild
//! coordinator surface (`host/dev-authored-rebuild-coordinator.ts`, `host/drained-nitro-dev-server.ts`).
//! adam's rebuild supervisor is a later crate (`adam dev`, plan Phase 4); until it exists these
//! answer `501` rather than silently no-op, so a caller can tell "not wired up yet" from "nothing
//! to do". `/eve/v1/dev/runtime-artifacts` (the plain `GET`) and `/eve/v1/dev/schedules/:id`
//! (manual schedule dispatch) are fully implemented — both are pure functions of the already-
//! resolved bundle.

use std::sync::Arc;

use adam_channel::http::{ChannelRequest, ChannelResponse, json_error};
use http::StatusCode;

use crate::cron::{dispatch_due, load_registrations};
use crate::state::AppState;

/// `GET /eve/v1/dev/runtime-artifacts`: an opaque revision token for the currently served
/// compiled artifacts (`readDevelopmentRuntimeArtifactsRevision`). adam has no HMR publisher yet,
/// so the revision is the artifacts source's own cache key — stable until the process restarts
/// or a disk-backed source is reloaded under a new generation.
pub async fn runtime_artifacts_response(state: &Arc<AppState>) -> ChannelResponse {
    ChannelResponse::ok_json(&serde_json::json!({
        "revision": state.config.artifacts_source.cache_key(),
    }))
    .with_header("cache-control", "no-store")
}

/// `POST /eve/v1/dev/runtime-artifacts/{rebuild,suspend,resume}`: not implemented in this crate
/// (see module docs) — the `adam dev` supervisor owns the rebuild coordinator.
pub fn runtime_artifacts_not_implemented() -> ChannelResponse {
    json_error(
        StatusCode::NOT_IMPLEMENTED,
        "Rebuild coordination is owned by the `adam dev` supervisor, not this host.",
    )
}

/// `POST /eve/v1/dev/schedules/:scheduleId` (`handleDevScheduleDispatchRequest`): dispatches one
/// authored schedule by its human id, independent of cron timing.
pub async fn dispatch_schedule_route(
    state: &Arc<AppState>,
    schedule_id_raw: &str,
    _request: &ChannelRequest,
) -> ChannelResponse {
    let Ok(schedule_id) = percent_decode(schedule_id_raw) else {
        return ChannelResponse::json(
            StatusCode::BAD_REQUEST,
            &serde_json::json!({ "error": "Schedule id is not a valid URI component." }),
        );
    };
    if schedule_id.is_empty() {
        return ChannelResponse::json(
            StatusCode::BAD_REQUEST,
            &serde_json::json!({ "error": "Missing schedule id." }),
        );
    }
    let registrations = match load_registrations(&state.manifest) {
        Ok(registrations) => registrations,
        Err(error) => {
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string());
        }
    };
    let Some((registration, _)) = registrations
        .iter()
        .find(|(registration, _)| registration.schedule_id == schedule_id)
    else {
        let available: Vec<&str> = registrations
            .iter()
            .map(|(registration, _)| registration.schedule_id.as_str())
            .collect();
        return ChannelResponse::json(
            StatusCode::NOT_FOUND,
            &serde_json::json!({
                "error": format!("No authored schedule is registered with id \"{schedule_id}\"."),
                "availableScheduleIds": available,
            }),
        );
    };
    match dispatch_due(state, Some(registration.cron.as_str())).await {
        Ok(fired) => {
            let session_ids = fired
                .into_iter()
                .find(|(id, _)| *id == schedule_id)
                .map(|(_, sessions)| sessions)
                .unwrap_or_default();
            ChannelResponse::ok_json(&serde_json::json!({
                "scheduleId": schedule_id,
                "sessionIds": session_ids,
            }))
        }
        Err(error) => json_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
    }
}

fn percent_decode(value: &str) -> Result<String, std::str::Utf8Error> {
    percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .map(|s| s.into_owned())
}
