//! Framework-owned route constants and builders (`protocol/routes.ts`).

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};

/// Stable framework-owned route prefix reserved for eve's runtime transport surfaces.
pub const EVE_ROUTE_PREFIX: &str = "/eve/v1";
pub const EVE_PRODUCTION_CRON_ROUTE_PATTERN: &str = "/eve/v1/cron/:token";
pub const EVE_HEALTH_ROUTE_PATH: &str = "/eve/v1/health";
pub const EVE_INFO_ROUTE_PATH: &str = "/eve/v1/info";
/// Detailed inspection was denied independently of conversation access.
pub const AGENT_INFO_FORBIDDEN_CODE: &str = "info_forbidden";
/// Recovery guidance contains no agent configuration or source details.
pub const AGENT_INFO_FORBIDDEN_MESSAGE: &str = "Agent info is served only to operator credentials (service, runtime, or local-dev). Authenticate with operator credentials or explicitly allow_agent_info for this caller in the eve channel auth policy.";
pub const EVE_SESSION_ROUTE_PATH: &str = "/eve/v1/session";
pub const EVE_SESSION_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId";
pub const EVE_SESSION_CANCEL_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId/cancel";
pub const EVE_SESSION_COMPACT_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId/compact";
pub const EVE_SESSION_CLEAR_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId/clear";
/// Ends one exact Session while retaining the reset compatibility route.
pub const EVE_SESSION_END_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId/end";
pub const EVE_SESSION_RESET_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId/reset";
pub const EVE_SESSION_STREAM_ROUTE_PATTERN: &str = "/eve/v1/session/:sessionId/stream";
pub const EVE_DESCENDANT_STREAM_ROUTE_PATTERN: &str =
    "/eve/v1/session/:sessionId/descendants/stream";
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
/// The OAuth broker's stable redirect (decision 11): identity providers require a pre-registered
/// URL, which the per-attempt hook route cannot satisfy, so this one path bridges to it.
pub const EVE_OAUTH_CALLBACK_ROUTE_PATH: &str = "/eve/v1/oauth/callback";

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
/// Builds the retirement route for a fixed Session ID.
pub fn create_eve_session_end_route_path(session_id: &str) -> String {
    format!(
        "{EVE_SESSION_ROUTE_PATH}/{}/end",
        encode_uri_component(session_id)
    )
}
/// Compatibility retirement route for older clients and remote-agent cleanup.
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
pub fn create_eve_descendant_stream_route_path(session_id: &str) -> String {
    format!(
        "{EVE_SESSION_ROUTE_PATH}/{}/descendants/stream",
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

// ---------------------------------------------------------------------------------------------
// Public eve route paths (`shared/eve-route-path.ts`)
// ---------------------------------------------------------------------------------------------

fn is_named_agent_mount(base: &str) -> bool {
    let Some(name) = base.strip_prefix("/eve/") else {
        return false;
    };
    is_agent_mount_name(name)
}

fn is_named_agent_protocol_mount(base: &str) -> bool {
    let Some(rest) = base.strip_prefix("/eve/") else {
        return false;
    };
    let Some(name) = rest.strip_suffix("/v1") else {
        return false;
    };
    is_agent_mount_name(name)
}

fn is_agent_mount_name(name: &str) -> bool {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_lowercase() || first.is_ascii_digit())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
}

fn trim_trailing_slash(value: &str) -> &str {
    if value == "/" {
        return "";
    }
    value.strip_suffix('/').unwrap_or(value)
}

/// Joins an internal eve route to a public target, including compact named-agent mounts.
pub fn join_eve_route_path(base_path: &str, route_path: &str) -> String {
    let base = trim_trailing_slash(base_path);
    let route = if route_path.starts_with('/') {
        route_path.to_string()
    } else {
        format!("/{route_path}")
    };
    if route == EVE_ROUTE_PREFIX || route.starts_with(&format!("{EVE_ROUTE_PREFIX}/")) {
        if is_named_agent_mount(base) {
            return format!("{base}{}", &route["/eve".len()..]);
        }
        if is_named_agent_protocol_mount(base) {
            return format!("{base}{}", &route[EVE_ROUTE_PREFIX.len()..]);
        }
    }
    format!("{base}{route}")
}

/// Maps a compact named-agent route back to the internal eve protocol namespace.
pub fn normalize_public_eve_route_path(path: &str) -> String {
    if let Some(rest) = path.strip_prefix("/eve/")
        && let Some(slash) = rest.find('/')
    {
        let name = &rest[..slash];
        let after = &rest[slash..];
        if is_agent_mount_name(name)
            && let Some(tail) = after.strip_prefix("/v1")
            && (tail.is_empty() || tail.starts_with('/'))
        {
            return format!("{EVE_ROUTE_PREFIX}{tail}");
        }
    }
    path.to_string()
}

#[cfg(test)]
mod route_path_tests {
    use super::*;

    #[test]
    fn retirement_paths_encode_the_exact_session_id() {
        assert_eq!(
            create_eve_session_end_route_path("session/a ?"),
            "/eve/v1/session/session%2Fa%20%3F/end"
        );
        assert_eq!(
            create_eve_session_reset_route_path("session/a ?"),
            "/eve/v1/session/session%2Fa%20%3F/reset"
        );
    }

    #[test]
    fn joins_and_normalizes_named_agent_mounts() {
        assert_eq!(
            join_eve_route_path("/", "/eve/v1/session"),
            "/eve/v1/session"
        );
        assert_eq!(
            join_eve_route_path("/eve/billing", "/eve/v1/session"),
            "/eve/billing/v1/session"
        );
        assert_eq!(
            join_eve_route_path("/eve/billing/v1", "/eve/v1/session"),
            "/eve/billing/v1/session"
        );
        assert_eq!(
            join_eve_route_path("/app/", "eve/v1/health"),
            "/app/eve/v1/health"
        );
        assert_eq!(
            join_eve_route_path("/app", "/slack/events"),
            "/app/slack/events"
        );
        assert_eq!(
            normalize_public_eve_route_path("/eve/billing/v1/callback/abc"),
            "/eve/v1/callback/abc"
        );
        assert_eq!(
            normalize_public_eve_route_path("/eve/billing/v1"),
            "/eve/v1"
        );
        assert_eq!(
            normalize_public_eve_route_path("/eve/v1/session"),
            "/eve/v1/session"
        );
        assert_eq!(
            normalize_public_eve_route_path("/eve/Billing/v1/x"),
            "/eve/Billing/v1/x"
        );
    }

    // ---- eve `shared/eve-route-path.test.ts` ----

    #[test]
    fn maps_an_internal_route_onto_a_compact_named_agent_mount() {
        assert_eq!(
            join_eve_route_path("/eve/support", "/eve/v1/session"),
            "/eve/support/v1/session"
        );
    }

    #[test]
    fn appends_an_internal_route_to_ordinary_mounts_unchanged() {
        assert_eq!(
            join_eve_route_path("/api/support", "/eve/v1/session"),
            "/api/support/eve/v1/session"
        );
    }

    #[test]
    fn does_not_duplicate_the_protocol_base() {
        assert_eq!(
            join_eve_route_path("/eve/support/v1", "/eve/v1/session"),
            "/eve/support/v1/session"
        );
    }

    #[test]
    fn maps_a_compact_named_agent_route_to_its_internal_route() {
        assert_eq!(
            normalize_public_eve_route_path("/eve/support/v1/callback/token"),
            "/eve/v1/callback/token"
        );
    }

    #[test]
    fn preserves_ordinary_and_internal_routes() {
        assert_eq!(
            normalize_public_eve_route_path("/api/support/v1/callback/token"),
            "/api/support/v1/callback/token"
        );
        assert_eq!(
            normalize_public_eve_route_path("/eve/v1/callback/token"),
            "/eve/v1/callback/token"
        );
    }
}
