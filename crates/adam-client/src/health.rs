//! The `/eve/v1/health` response contract (`client/health-schema.ts`, `client/health-response-error.ts`).

use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HealthResult {
    ok: True,
    status: ReadyStatus,
    #[serde(rename = "workflowId")]
    pub workflow_id: String,
}

impl HealthResult {
    pub fn ok(&self) -> bool {
        true
    }
    pub fn status(&self) -> &'static str {
        "ready"
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct True;
impl<'de> Deserialize<'de> for True {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        if bool::deserialize(d)? {
            Ok(True)
        } else {
            Err(serde::de::Error::custom("expected true"))
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ReadyStatus;
impl<'de> Deserialize<'de> for ReadyStatus {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = String::deserialize(d)?;
        if value == "ready" {
            Ok(ReadyStatus)
        } else {
            Err(serde::de::Error::custom("expected \"ready\""))
        }
    }
}

/// A successful health request returned an unusable payload.
#[derive(Debug, Clone)]
pub struct HealthResponseError {
    pub issues: Vec<String>,
}

impl HealthResponseError {
    pub fn new(issues: Vec<String>) -> Self {
        Self { issues }
    }
}

impl std::fmt::Display for HealthResponseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.issues.is_empty() {
            write!(
                f,
                "The server returned an unrecognized eve health response."
            )
        } else {
            write!(
                f,
                "The server returned an unrecognized eve health response. ({})",
                self.issues.join("; ")
            )
        }
    }
}
impl std::error::Error for HealthResponseError {}

/// Parses a health response body, producing the same issue-summary shape eve's zod schema does.
pub fn parse_health_result(body: &str) -> Result<HealthResult, HealthResponseError> {
    let value: serde_json::Value =
        serde_json::from_str(body).map_err(|_| HealthResponseError::new(Vec::new()))?;
    serde_json::from_value(value.clone())
        .map_err(|_| HealthResponseError::new(describe_health_mismatch(&value)))
}

fn describe_health_mismatch(value: &serde_json::Value) -> Vec<String> {
    let mut issues = Vec::new();
    if value.get("ok") != Some(&serde_json::Value::Bool(true)) {
        issues.push("ok: Required".to_string());
    }
    if value.get("status").and_then(serde_json::Value::as_str) != Some("ready") {
        issues.push("status: Required".to_string());
    }
    if !value
        .get("workflowId")
        .is_some_and(|v| v.as_str().is_some_and(|s| !s.is_empty()))
    {
        issues.push("workflowId: Required".to_string());
    }
    issues.truncate(5);
    issues
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_valid_health_response() {
        let result =
            parse_health_result(r#"{"ok":true,"status":"ready","workflowId":"wf_1"}"#).unwrap();
        assert_eq!(result.workflow_id, "wf_1");
        assert!(result.ok());
    }

    #[test]
    fn reports_issues_for_a_malformed_response() {
        let error = parse_health_result(r#"{"ok":true}"#).unwrap_err();
        assert!(!error.issues.is_empty());
    }
}
