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

#[cfg(test)]
mod tests {
    //! Ported 1:1 from eve `channel/schedule-auth.test.ts`.

    use super::*;
    use adam_protocol::AuthAttributeValue;

    #[test]
    fn recognizes_eve_s_schedule_principal() {
        assert!(is_schedule_app_auth(Some(&SCHEDULE_APP_AUTH)));
        let mut with_extras = SCHEDULE_APP_AUTH.clone();
        with_extras.attributes.insert(
            "deployment".into(),
            AuthAttributeValue::One("preview".into()),
        );
        with_extras.issuer = Some("eve".into());
        assert!(is_schedule_app_auth(Some(&with_extras)));
    }

    #[test]
    fn rejects_other_principals_and_missing_auth() {
        assert!(!is_schedule_app_auth(None));
        let variant = |edit: fn(&mut SessionAuthContext)| {
            let mut auth = SCHEDULE_APP_AUTH.clone();
            edit(&mut auth);
            is_schedule_app_auth(Some(&auth))
        };
        assert!(!variant(|a| a.authenticator = "oidc".into()));
        assert!(!variant(|a| a.principal_id = "another-app".into()));
        assert!(!variant(|a| a.principal_type = "user".into()));
    }
}
