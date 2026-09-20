//! Framework-owned route constants and builders (`protocol/routes.ts`).

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

/// Stable framework-owned route prefix reserved for eve's runtime transport surfaces.
pub const EVE_ROUTE_PREFIX: &str = "/eve/v1";
pub const EVE_PRODUCTION_CRON_ROUTE_PATTERN: &str = "/eve/v1/cron/:token";
pub const EVE_HEALTH_ROUTE_PATH: &str = "/eve/v1/health";
pub const EVE_INFO_ROUTE_PATH: &str = "/eve/v1/info";
pub const EVE_SESSION_ROUTE_PATH: &str = "/eve/v1/session";
pub const EVE_SESSION_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId";
pub const EVE_SESSION_CANCEL_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId/cancel";
pub const EVE_SESSION_COMPACT_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId/compact";
pub const EVE_SESSION_CLEAR_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId/clear";
pub const EVE_SESSION_RESET_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId/reset";
pub const EVE_SESSION_STREAM_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId/stream";
pub const EVE_SUBAGENT_STREAM_ROUTE_PATTERN: &str =
    "/eve/v1/session/:parentSessionId/subagents/:callId/:childSessionId/stream";
pub const EVE_DEV_DISPATCH_SCHEDULE_ROUTE_PATTERN: &str = "/eve/v1/dev/schedules/:scheduleId";
pub const EVE_DEV_RUNTIME_ARTIFACTS_ROUTE_PATH: &str = "/eve/v1/dev/runtime-artifacts";
pub const EVE_DEV_RUNTIME_ARTIFACTS_REBUILD_ROUTE_PATH: &str =
    "/eve/v1/dev/runtime-artifacts/rebuild";
pub const EVE_DEV_RUNTIME_ARTIFACTS_SUSPEND_ROUTE_PATH: &str =
    "/eve/v1/dev/runtime-artifacts/suspend";
pub const EVE_DEV_RUNTIME_ARTIFACTS_RESUME_ROUTE_PATH: &str =
    "/eve/v1/dev/runtime-artifacts/resume";
pub const EVE_CONNECTION_CALLBACK_ROUTE_PATTERN: &str =
    "/eve/v1/connections/:name/callback/:attemptId/:token";
pub const EVE_CALLBACK_ROUTE_PATTERN: &str = "/eve/v1/callback/:token";
pub const EVE_TASK_INPUT_ROUTE_PATTERN: &str = "/eve/v1/task-input/:token";
pub const EVE_ACTIVITY_ROUTE_PATTERN: &str = "/eve/v1/activity/:token";

/// The set JavaScript's `encodeURIComponent` percent-encodes: everything except
/// `A-Z a-z 0-9 - _ . ! ~ * ' ( )`.
const URI_COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'!')
    .remove(b'~')
    .remove(b'*')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')');

/// `encodeURIComponent` with identical output.
pub fn encode_uri_component(value: &str) -> String {
    utf8_percent_encode(value, URI_COMPONENT).to_string()
}

pub fn create_eve_dev_dispatch_schedule_path(schedule_id: &str) -> String {
    format!(
        "{EVE_ROUTE_PREFIX}/dev/schedules/{}",
        encode_uri_component(schedule_id)
    )
}
pub fn create_eve_session_route_path(session_id: &str) -> String {
    format!(
        "{EVE_SESSION_ROUTE_PATH}/{}",
        encode_uri_component(session_id)
    )
}
pub fn create_eve_session_cancel_route_path(session_id: &str) -> String {
    format!(
        "{EVE_SESSION_ROUTE_PATH}/{}/cancel",
        encode_uri_component(session_id)
    )
}
pub fn create_eve_session_compact_route_path(session_id: &str) -> String {
    format!(
        "{EVE_SESSION_ROUTE_PATH}/{}/compact",
        encode_uri_component(session_id)
    )
}
pub fn create_eve_session_clear_route_path(session_id: &str) -> String {
    format!(
        "{EVE_SESSION_ROUTE_PATH}/{}/clear",
        encode_uri_component(session_id)
    )
}
pub fn create_eve_session_reset_route_path(session_id: &str) -> String {
    format!(
        "{EVE_SESSION_ROUTE_PATH}/{}/reset",
        encode_uri_component(session_id)
    )
}
pub fn create_eve_session_stream_route_path(session_id: &str) -> String {
    format!(
        "{EVE_SESSION_ROUTE_PATH}/{}/stream",
        encode_uri_component(session_id)
    )
}
pub fn create_eve_subagent_stream_route_path(
    parent_session_id: &str,
    call_id: &str,
    child_session_id: &str,
) -> String {
    format!(
        "{EVE_SESSION_ROUTE_PATH}/{}/subagents/{}/{}/stream",
        encode_uri_component(parent_session_id),
        encode_uri_component(call_id),
        encode_uri_component(child_session_id)
    )
}
pub fn create_eve_connection_callback_route_path(
    name: &str,
    attempt_id: &str,
    token: &str,
) -> String {
    format!(
        "{EVE_ROUTE_PREFIX}/connections/{}/callback/{}/{}",
        encode_uri_component(name),
        encode_uri_component(attempt_id),
        encode_uri_component(token)
    )
}
pub fn create_eve_callback_route_path(token: &str) -> String {
    format!(
        "{EVE_ROUTE_PREFIX}/callback/{}",
        encode_uri_component(token)
    )
}
pub fn create_eve_task_input_route_path(token: &str) -> String {
    format!(
        "{EVE_ROUTE_PREFIX}/task-input/{}",
        encode_uri_component(token)
    )
}
pub fn create_eve_activity_route_path(token: &str) -> String {
    format!(
        "{EVE_ROUTE_PREFIX}/activity/{}",
        encode_uri_component(token)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_like_encode_uri_component() {
        assert_eq!(
            encode_uri_component("a b/c?d=é!*'()~"),
            "a%20b%2Fc%3Fd%3D%C3%A9!*'()~"
        );
        assert_eq!(
            create_eve_session_stream_route_path("child/1"),
            "/eve/v1/session/child%2F1/stream"
        );
        assert_eq!(
            create_eve_subagent_stream_route_path("parent/1", "call/1", "child/1"),
            "/eve/v1/session/parent%2F1/subagents/call%2F1/child%2F1/stream"
        );
        assert_eq!(
            create_eve_connection_callback_route_path("linear", "attempt-1", "abc"),
            "/eve/v1/connections/linear/callback/attempt-1/abc"
        );
    }
}
