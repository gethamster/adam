//! The historical identity view keeps persisted Studio session ownership and retries stable.
use adam_protocol::{AuthAttributeValue, SessionAuthContext};

pub(crate) fn legacy_identity(auth: &SessionAuthContext) -> Result<Option<SessionAuthContext>, ()> {
    let namespace = match auth.authenticator.as_str() {
        "studio-service" => "studio",
        "foundry-service" => "foundry",
        _ => return Ok(None),
    };
    if auth.principal_type != "service" || auth.issuer.as_deref() != Some(namespace) {
        return Err(());
    }
    let mut legacy = auth.clone();
    for suffix in [
        "actor_id",
        "organization_id",
        "conversation_id",
        "application_id",
        "application_revision",
        "external_grant_id",
        "native_external_session",
        "automation_grant_id",
        "invocation_id",
        "initiating_actor_id",
    ] {
        let current = format!("studio_{suffix}");
        let old = format!("foundry_{suffix}");
        let a = auth.attributes.get(&current);
        let b = auth.attributes.get(&old);
        if a.is_some() && b.is_some() && a != b {
            return Err(());
        }
        if let Some(value) = a.or(b) {
            legacy.attributes.remove(&current);
            legacy.attributes.insert(old, value.clone());
        }
    }
    let one = |suffix: &str| match legacy.attributes.get(&format!("foundry_{suffix}")) {
        Some(AuthAttributeValue::One(value)) if !value.is_empty() => Ok(value.as_str()),
        _ => Err(()),
    };
    let organization = one("organization_id")?;
    let conversation = one("conversation_id")?;
    one("actor_id")?;
    if auth.principal_id != format!("{namespace}:{organization}:{conversation}")
        || auth
            .subject
            .as_ref()
            .is_some_and(|subject| subject != &auth.principal_id)
    {
        return Err(());
    }
    legacy.principal_id = format!("foundry:{organization}:{conversation}");
    legacy.subject = auth.subject.as_ref().map(|_| legacy.principal_id.clone());
    legacy.authenticator = "foundry-service".into();
    legacy.issuer = Some("foundry".into());
    Ok(Some(legacy))
}
