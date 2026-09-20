//! Error thrown when the eve server returns a non-successful HTTP response (`client/client-error.ts`).

use std::fmt;

/// Non-successful HTTP response from the eve server.
#[derive(Debug, Clone)]
pub struct ClientError {
    /// Stable eve error code when the response body provides one.
    pub code: Option<String>,
    pub status: u16,
    pub body: String,
    /// Response headers, normalized to lowercase names.
    pub headers: Vec<(String, String)>,
    message: String,
}

impl ClientError {
    pub fn new(status: u16, body: String, headers: Vec<(String, String)>) -> Self {
        let mut message = if body.is_empty() {
            format!("Server returned {status}.")
        } else {
            body.clone()
        };
        let mut code = None;
        if let Ok(serde_json::Value::Object(parsed)) =
            serde_json::from_str::<serde_json::Value>(&body)
        {
            if let Some(serde_json::Value::String(error)) = parsed.get("error") {
                message = error.clone();
            }
            if let Some(serde_json::Value::String(c)) = parsed.get("code") {
                code = Some(c.clone());
            }
        }
        let headers = headers
            .into_iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), v))
            .collect();
        Self {
            code,
            status,
            body,
            headers,
            message,
        }
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        let name = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| *k == name)
            .map(|(_, v)| v.as_str())
    }
}

impl fmt::Display for ClientError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl std::error::Error for ClientError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn falls_back_to_a_generic_message_for_an_empty_body() {
        let error = ClientError::new(500, String::new(), Vec::new());
        assert_eq!(error.to_string(), "Server returned 500.");
        assert_eq!(error.code, None);
    }

    #[test]
    fn uses_the_raw_body_as_the_message_when_it_is_not_json() {
        let error = ClientError::new(400, "not json".into(), Vec::new());
        assert_eq!(error.to_string(), "not json");
    }

    #[test]
    fn extracts_error_and_code_from_a_json_body() {
        let error = ClientError::new(
            409,
            r#"{"error":"Session is not ready.","code":"session_not_ready"}"#.into(),
            vec![("Content-Type".into(), "application/json".into())],
        );
        assert_eq!(error.to_string(), "Session is not ready.");
        assert_eq!(error.code.as_deref(), Some("session_not_ready"));
        assert_eq!(error.header("content-type"), Some("application/json"));
    }

    #[test]
    fn normalizes_header_names_to_lowercase() {
        let error = ClientError::new(
            500,
            String::new(),
            vec![("X-Eve-Session-Id".into(), "s1".into())],
        );
        assert_eq!(error.header("x-eve-session-id"), Some("s1"));
    }
}
