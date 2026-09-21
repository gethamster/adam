//! Classifying a deploy-tool failure (eve `setup/vercel-api-failure.ts`).
//!
//! eve reads structured errors out of `vercel api --raw`, which can exit zero
//! while carrying an API error. adam's drivers shell out to `docker`, `flyctl`,
//! `systemctl` and `ssh`, whose failures arrive the same three ways — not
//! found, already exists, denied — so the classification survives with the
//! payload shape generalized.

use serde::{Deserialize, Serialize};

/// A captured failure from a deploy tool.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CaptureFailure {
    pub stdout: String,
    pub stderr: String,
    pub message: String,
}

/// The result of one captured deploy-tool invocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "ok")]
pub enum CaptureResult {
    #[serde(rename = "true")]
    Ok { stdout: String },
    #[serde(rename = "false")]
    Failed { failure: CaptureFailure },
}

impl CaptureResult {
    pub fn is_ok(&self) -> bool {
        matches!(self, Self::Ok { .. })
    }

    pub fn stdout(&self) -> &str {
        match self {
            Self::Ok { stdout } => stdout,
            Self::Failed { failure } => &failure.stdout,
        }
    }

    pub fn failure(&self) -> Option<&CaptureFailure> {
        match self {
            Self::Failed { failure } => Some(failure),
            Self::Ok { .. } => None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
struct ApiError {
    #[serde(default)]
    code: Option<serde_json::Value>,
    #[serde(default)]
    message: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
struct ApiEnvelope {
    #[serde(default)]
    error: Option<ApiError>,
}

fn api_error_from_stdout(stdout: &str) -> Option<ApiError> {
    serde_json::from_str::<ApiEnvelope>(stdout).ok()?.error
}

fn api_failure_text(failure: &CaptureFailure) -> String {
    let error = api_error_from_stdout(&failure.stdout).unwrap_or_default();
    let code = error
        .code
        .map(|code| match code {
            serde_json::Value::String(text) => text,
            other => other.to_string(),
        })
        .unwrap_or_default();
    format!(
        "{code} {} {}",
        error.message.unwrap_or_default(),
        failure.stderr
    )
    .to_lowercase()
}

/// Treats a structured API error as a failure even when the tool exits zero.
pub fn normalize_api_result(result: CaptureResult) -> CaptureResult {
    let CaptureResult::Ok { stdout } = &result else {
        return result;
    };
    let Some(error) = api_error_from_stdout(stdout) else {
        return result;
    };
    let detail = error.message.clone().or_else(|| {
        error.code.map(|code| match code {
            serde_json::Value::String(text) => text,
            other => other.to_string(),
        })
    });
    CaptureResult::Failed {
        failure: CaptureFailure {
            stdout: stdout.clone(),
            stderr: String::new(),
            message: match detail {
                Some(detail) => format!("Deploy API request failed: {detail}."),
                None => "Deploy API request failed.".to_string(),
            },
        },
    }
}

fn contains_token(text: &str, token: &str) -> bool {
    text.split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
        .any(|word| word == token)
}

/// Whether a failure proves that the requested resource does not exist.
pub fn is_not_found_failure(failure: &CaptureFailure) -> bool {
    let text = api_failure_text(failure);
    contains_token(&text, "404")
        || contains_token(&text, "not_found")
        || text.contains("not found")
        || text.contains("no such")
}

/// Whether a failure proves that the requested resource already exists.
pub fn is_conflict_failure(failure: &CaptureFailure) -> bool {
    let text = api_failure_text(failure);
    contains_token(&text, "409")
        || contains_token(&text, "conflict")
        || text.contains("already exists")
        || text.contains("already in use")
}

/// Whether a scoped request was denied.
pub fn is_forbidden_failure(failure: &CaptureFailure) -> bool {
    let text = api_failure_text(failure);
    [
        "403",
        "forbidden",
        "not_authorized",
        "unauthorized",
        "sso",
        "saml",
    ]
    .iter()
    .any(|token| contains_token(&text, token))
        || text.contains("not authorized")
        || text.contains("permission denied")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failure(stdout: &str, stderr: &str) -> CaptureFailure {
        CaptureFailure {
            stdout: stdout.to_string(),
            stderr: stderr.to_string(),
            message: String::new(),
        }
    }

    #[test]
    fn normalizes_a_zero_exit_carrying_a_structured_error() {
        let result = normalize_api_result(CaptureResult::Ok {
            stdout: r#"{"error":{"code":"not_found","message":"No such app"}}"#.to_string(),
        });
        let failure = result.failure().expect("failed");
        assert_eq!(failure.message, "Deploy API request failed: No such app.");
    }

    #[test]
    fn falls_back_to_the_error_code_without_a_message() {
        let result = normalize_api_result(CaptureResult::Ok {
            stdout: r#"{"error":{"code":409}}"#.to_string(),
        });
        assert_eq!(
            result.failure().expect("failed").message,
            "Deploy API request failed: 409."
        );
    }

    #[test]
    fn leaves_a_clean_result_alone() {
        let result = normalize_api_result(CaptureResult::Ok {
            stdout: r#"{"ok":true}"#.to_string(),
        });
        assert!(result.is_ok());
    }

    #[test]
    fn detects_a_missing_resource() {
        assert!(is_not_found_failure(&failure(
            r#"{"error":{"code":404}}"#,
            ""
        )));
        assert!(is_not_found_failure(&failure("", "Error: app not found")));
        assert!(is_not_found_failure(&failure(
            "",
            "bash: no such file or directory"
        )));
        assert!(!is_not_found_failure(&failure("", "build failed")));
    }

    #[test]
    fn detects_a_conflict() {
        assert!(is_conflict_failure(&failure(
            r#"{"error":{"code":"conflict"}}"#,
            ""
        )));
        assert!(is_conflict_failure(&failure("", "app name already exists")));
        assert!(!is_conflict_failure(&failure("", "network error")));
    }

    #[test]
    fn detects_a_denied_request() {
        assert!(is_forbidden_failure(&failure("", "403 Forbidden")));
        assert!(is_forbidden_failure(&failure(
            "",
            "Permission denied (publickey)."
        )));
        assert!(is_forbidden_failure(&failure(
            r#"{"error":{"code":"not_authorized"}}"#,
            ""
        )));
        assert!(!is_forbidden_failure(&failure("", "timeout")));
    }
}
