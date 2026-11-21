//! Bounded creator envelopes and timing validation for schedule collection writes.

use adam_definitions::schedule_collection::{SchedulePrincipalReference, ScheduleScope};
use adam_definitions::schedule_provider::{ScheduleExpression, ScheduleTiming};
use adam_protocol::{JsonObject, JsonValue, SessionAuthContext};
use chrono::{DateTime, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::BoxError;

pub const MAX_PREPARED_SCHEDULE_BYTES: usize = 64 * 1024;
pub const MAX_SCHEDULE_MESSAGE_BYTES: usize = 256 * 1024;
pub const MAX_SCHEDULE_DELAY_MINUTES: u32 = 525_600;

/// Stored payload; serialized identity is data, not a delivery or approval capability.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScheduleEnvelope {
    pub version: u8,
    pub payload: JsonValue,
    pub scope: ScheduleScope,
    pub principal: SchedulePrincipalReference,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchedulePayloadSource {
    pub version: u8,
    pub application: String,
    pub collection: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredSchedulePayload {
    pub eve: SchedulePayloadSource,
    pub payload: ScheduleEnvelope,
}

pub fn bounded_snapshot<T: Serialize + for<'de> Deserialize<'de>>(
    value: &T,
) -> Result<T, BoxError> {
    let bytes = serde_json::to_vec(value)?;
    if bytes.len() > MAX_PREPARED_SCHEDULE_BYTES {
        return Err(
            "Prepared schedule write exceeds the 64 KiB limit, including timing and payload."
                .into(),
        );
    }
    Ok(serde_json::from_slice(&bytes)?)
}

pub fn validate_payload(schema: &JsonObject, payload: &JsonValue) -> Result<(), BoxError> {
    let validator = jsonschema::validator_for(&JsonValue::Object(schema.clone()))?;
    validator
        .validate(payload)
        .map_err(|_| "Schedule payload does not match its declared input schema.".into())
}

pub fn principal_reference(
    auth: Option<&SessionAuthContext>,
) -> Result<SchedulePrincipalReference, BoxError> {
    let auth = auth.ok_or("Writing a schedule payload requires an authenticated creator.")?;
    if matches!(auth.principal_type.as_str(), "anonymous" | "runtime") {
        return Err("Writing a schedule payload requires an authenticated creator.".into());
    }
    let principal = SchedulePrincipalReference {
        principal_type: auth.principal_type.clone(),
        authenticator: auth.authenticator.clone(),
        issuer: auth.issuer.clone(),
        principal_id: auth.principal_id.clone(),
        subject: auth.subject.clone(),
    };
    validate_principal(&principal)?;
    Ok(principal)
}

pub fn validate_principal(principal: &SchedulePrincipalReference) -> Result<(), BoxError> {
    if matches!(principal.principal_type.as_str(), "anonymous" | "runtime")
        || [
            &principal.principal_type,
            &principal.authenticator,
            &principal.principal_id,
        ]
        .into_iter()
        .chain(principal.issuer.iter())
        .chain(principal.subject.iter())
        .any(|v| v.trim().is_empty() || v.chars().any(char::is_control))
    {
        return Err("Invalid stored schedule creator identity.".into());
    }
    Ok(())
}

pub fn validate_scope(scope: &ScheduleScope) -> Result<(), BoxError> {
    let parts: &[String] = match scope {
        ScheduleScope::Key(key) => std::slice::from_ref(key),
        ScheduleScope::Tuple(parts) => parts,
    };
    if parts.is_empty() || parts.iter().any(|s| s.trim().is_empty()) {
        return Err("Schedule scope must contain nonempty keys.".into());
    }
    Ok(())
}

pub fn validate_name(name: &str) -> Result<String, BoxError> {
    let name = name.trim();
    if name.is_empty()
        || name.len() > 256
        || !name.as_bytes()[0].is_ascii_alphanumeric()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err("Schedule name must contain 1 through 256 letters, digits, dots, underscores or dashes.".into());
    }
    Ok(name.to_string())
}

pub fn validate_timing(timing: &ScheduleTiming) -> Result<(), BoxError> {
    match timing {
        ScheduleTiming::Cron {
            cron,
            timezone,
            jitter,
        } => {
            if cron.split_whitespace().count() != 5 || !cron.is_ascii() {
                return Err("Schedule cron must contain five fields.".into());
            }
            croner::Cron::new(cron)
                .parse()
                .map_err(|_| "Invalid schedule cron expression.")?;
            if jitter.is_some_and(|j| !(1..=15).contains(&j)) {
                return Err("Schedule jitter must be 1 through 15 minutes.".into());
            }
            validate_timezone(timezone)?;
        }
        ScheduleTiming::Single { at, timezone } => {
            let valid = NaiveDateTime::parse_from_str(at, "%Y-%m-%dT%H:%M").is_ok()
                || (at.ends_with(":00")
                    && NaiveDateTime::parse_from_str(at, "%Y-%m-%dT%H:%M:%S").is_ok());
            if !valid {
                return Err("Schedule time must be a local date and time at minute precision without an offset.".into());
            }
            validate_timezone(timezone)?;
        }
        ScheduleTiming::Delay { minutes }
            if !(1..=MAX_SCHEDULE_DELAY_MINUTES).contains(minutes) =>
        {
            return Err("Schedule delay must be 1 through 525600 minutes.".into());
        }
        ScheduleTiming::Delay { .. } => {}
    }
    Ok(())
}

fn validate_timezone(timezone: &Option<String>) -> Result<(), BoxError> {
    if timezone
        .as_ref()
        .is_some_and(|t| t.trim().is_empty() || t.chars().any(char::is_control))
    {
        return Err("Invalid schedule timezone.".into());
    }
    // The configured scheduling provider validates its supported IANA zone database.
    Ok(())
}

pub fn resolve_timing(timing: &ScheduleTiming) -> Result<ScheduleExpression, BoxError> {
    validate_timing(timing)?;
    Ok(match timing {
        ScheduleTiming::Cron {
            cron,
            timezone,
            jitter,
        } => ScheduleExpression::Cron {
            cron: cron.split_whitespace().collect::<Vec<_>>().join(" "),
            timezone: timezone.clone(),
            jitter: *jitter,
        },
        ScheduleTiming::Single { at, timezone } => ScheduleExpression::Single {
            at: at.clone(),
            timezone: timezone.clone(),
        },
        ScheduleTiming::Delay { minutes } => {
            let millis = Utc::now()
                .timestamp_millis()
                .checked_add(i64::from(*minutes) * 60_000)
                .ok_or("Schedule delay overflow.")?;
            let minute = millis
                .checked_add(59_999)
                .ok_or("Schedule delay overflow.")?
                / 60_000;
            let at = DateTime::<Utc>::from_timestamp_millis(minute * 60_000)
                .ok_or("Schedule delay exceeds the supported clock range.")?;
            ScheduleExpression::Single {
                at: at.format("%Y-%m-%dT%H:%M").to_string(),
                timezone: Some("UTC".into()),
            }
        }
    })
}
