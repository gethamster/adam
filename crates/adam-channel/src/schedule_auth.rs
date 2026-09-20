//! The schedule principal (`channel/schedule-auth.ts`).

use std::sync::LazyLock;

use adam_protocol::{AuthAttributes, SessionAuthContext};

/// Framework-owned principal used when a schedule runs on behalf of the agent.
pub static SCHEDULE_APP_AUTH: LazyLock<SessionAuthContext> = LazyLock::new(|| SessionAuthContext {
    attributes: AuthAttributes::new(),
    authenticator: "app".into(),
    issuer: None,
    principal_id: "eve:app".into(),
    principal_type: "runtime".into(),
    subject: None,
});

/// Returns whether the current request is authenticated as eve's schedule principal.
pub fn is_schedule_app_auth(auth: Option<&SessionAuthContext>) -> bool {
    auth.is_some_and(|auth| {
        auth.authenticator == SCHEDULE_APP_AUTH.authenticator
            && auth.principal_id == SCHEDULE_APP_AUTH.principal_id
            && auth.principal_type == SCHEDULE_APP_AUTH.principal_type
    })
}
