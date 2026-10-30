//! Validate the authenticated Studio principal against its canonical scope.
use adam_protocol::{AuthAttributeValue, SessionAuthContext};

pub(crate) fn validate_identity(auth: &SessionAuthContext) -> Result<(), ()> {
    if auth.authenticator != "studio-service" {
        return Ok(());
    }
    if auth.principal_type != "service" || auth.issuer.as_deref() != Some("studio") {
        return Err(());
    }
    let one = |key: &str| match auth.attributes.get(key) {
        Some(AuthAttributeValue::One(value)) if !value.is_empty() => Ok(value.as_str()),
        _ => Err(()),
    };
    let organization = one("studio_organization_id")?;
    let conversation = one("studio_conversation_id")?;
    one("studio_actor_id")?;
    if auth.principal_id != format!("studio:{organization}:{conversation}")
        || auth
            .subject
            .as_ref()
            .is_some_and(|subject| subject != &auth.principal_id)
    {
        return Err(());
    }
    Ok(())
}
