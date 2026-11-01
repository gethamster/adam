//! Validate the authenticated Studio principal against its canonical scope.
use adam_protocol::{AuthAttributeValue, SessionAuthContext};

pub(crate) fn validate_identity(auth: &SessionAuthContext) -> Result<(), ()> {
    if auth.authenticator != "studio-service" {
        return Ok(());
    }
    let valid = |value: &str| {
        !value.is_empty()
            && value.len() <= 2048
            && !value.chars().any(char::is_whitespace)
            && !value.chars().any(char::is_control)
    };
    let issuer = auth.issuer.as_deref().filter(|v| valid(v)).ok_or(())?;
    let subject = auth.subject.as_deref().filter(|v| valid(v)).ok_or(())?;
    let canonical = serde_json::to_string(&[issuer, subject]).map_err(|_| ())?;
    if auth.principal_type != "service" || auth.principal_id != canonical {
        return Err(());
    }
    let one = |key: &str| match auth.attributes.get(key) {
        Some(AuthAttributeValue::One(value)) if !value.is_empty() => Ok(value.as_str()),
        _ => Err(()),
    };
    one("studio_organization_id")?;
    one("studio_conversation_id")?;
    one("studio_actor_id")?;
    Ok(())
}
