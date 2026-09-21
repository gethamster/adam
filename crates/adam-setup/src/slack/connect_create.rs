//! Creates a Slack app from a manifest (eve `setup/slack-connect-create.ts`).
//!
//! eve's version races a `vercel connect create slack` subprocess against a
//! proactive connector-detail poll, because the CLI's own completion and
//! Slack's workspace connection can each land first. adam creates the app
//! with one synchronous `apps.manifest.create` call — there is no subprocess
//! to race, so the AbortController choreography eve needs to interrupt a
//! parked CLI process mid-flight has nothing left to do here. What eve's
//! function produced (a [`crate::slack::connect::SlackAppRef`], or a
//! definite failure) is exactly what [`create_slack_app`] produces.

use async_trait::async_trait;
use serde_json::Value;

use crate::SetupResult;
use crate::slack::connect::{SlackAppRef, parse_created_slack_app};

/// I/O this module needs from the Slack Web API (eve `SlackConnectorCreateDeps`).
/// Production calls `POST {base_url}/apps.manifest.create`; tests point a
/// `reqwest::Client` at a `wiremock::MockServer` instead of faking a
/// subprocess, per the brief's HTTP-goes-through-reqwest rule.
#[async_trait]
pub trait SlackAppCreateDeps: Send + Sync {
    /// Calls `apps.manifest.create` and returns the raw JSON body. Only
    /// transport failures (the request never got a response) are `Err`; a
    /// Slack-level failure (`{"ok": false, ...}`) is a normal `Ok` body for
    /// [`parse_created_slack_app`] to interpret.
    async fn create_manifest(&self, manifest: &Value, config_token: &str) -> SetupResult<Value>;
}

/// Outcome of one `apps.manifest.create` attempt (eve `SlackConnectorCreateResult`,
/// collapsed to two states: adam's call is synchronous, so eve's `unresolved`
/// state — reached only when a subprocess's own progress-line UID disagreed
/// with its final stdout — cannot occur here).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlackAppCreateResult {
    Created(SlackAppRef),
    Failed { message: String },
}

/// Creates a Slack app from `manifest` using the user's Slack app
/// configuration token (eve `createSlackConnector`).
pub async fn create_slack_app(
    deps: &dyn SlackAppCreateDeps,
    manifest: &Value,
    config_token: &str,
    now_ms: u64,
) -> SetupResult<SlackAppCreateResult> {
    let body = deps.create_manifest(manifest, config_token).await?;
    match parse_created_slack_app(&body, now_ms) {
        Some(app) => Ok(SlackAppCreateResult::Created(app)),
        None => {
            let message = body
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("Slack refused to create the app from this manifest.")
                .to_string();
            Ok(SlackAppCreateResult::Failed { message })
        }
    }
}

/// Production [`SlackAppCreateDeps`] backed by a real `reqwest::Client`
/// against `base_url` (defaults to `https://slack.com/api`, overridable so
/// tests can point it at a `wiremock::MockServer`).
pub struct ReqwestSlackAppCreateDeps {
    pub client: reqwest::Client,
    pub base_url: String,
}

impl ReqwestSlackAppCreateDeps {
    pub fn new(client: reqwest::Client) -> Self {
        Self {
            client,
            base_url: "https://slack.com/api".to_string(),
        }
    }

    pub fn with_base_url(client: reqwest::Client, base_url: impl Into<String>) -> Self {
        Self {
            client,
            base_url: base_url.into(),
        }
    }
}

#[async_trait]
impl SlackAppCreateDeps for ReqwestSlackAppCreateDeps {
    async fn create_manifest(&self, manifest: &Value, config_token: &str) -> SetupResult<Value> {
        let response = self
            .client
            .post(format!("{}/apps.manifest.create", self.base_url))
            .bearer_auth(config_token)
            .json(&serde_json::json!({ "manifest": manifest }))
            .send()
            .await
            .map_err(|error| crate::SetupError::message(format!("{error}")))?;
        response
            .json::<Value>()
            .await
            .map_err(|error| crate::SetupError::message(format!("{error}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Mutex;

    struct StubDeps {
        response: Mutex<Option<Value>>,
        seen_token: Mutex<Option<String>>,
    }

    #[async_trait]
    impl SlackAppCreateDeps for StubDeps {
        async fn create_manifest(
            &self,
            _manifest: &Value,
            config_token: &str,
        ) -> SetupResult<Value> {
            *self.seen_token.lock().unwrap() = Some(config_token.to_string());
            Ok(self.response.lock().unwrap().take().expect("response set"))
        }
    }

    #[tokio::test]
    async fn creates_an_app_from_a_successful_response() {
        let deps = StubDeps {
            response: Mutex::new(Some(json!({"ok": true, "app_id": "A0123"}))),
            seen_token: Mutex::new(None),
        };
        let result = create_slack_app(&deps, &json!({}), "xoxe-config", 10)
            .await
            .expect("no transport error");
        assert_eq!(
            result,
            SlackAppCreateResult::Created(SlackAppRef::new("A0123", 10))
        );
        assert_eq!(
            deps.seen_token.lock().unwrap().as_deref(),
            Some("xoxe-config")
        );
    }

    #[tokio::test]
    async fn reports_the_failure_message_from_a_refused_manifest() {
        let deps = StubDeps {
            response: Mutex::new(Some(json!({"ok": false, "error": "invalid_auth"}))),
            seen_token: Mutex::new(None),
        };
        let result = create_slack_app(&deps, &json!({}), "xoxe-config", 10)
            .await
            .expect("no transport error");
        assert_eq!(
            result,
            SlackAppCreateResult::Failed {
                message: "invalid_auth".to_string()
            }
        );
    }

    #[tokio::test]
    async fn falls_back_to_a_generic_message_without_an_error_field() {
        let deps = StubDeps {
            response: Mutex::new(Some(json!({"ok": false}))),
            seen_token: Mutex::new(None),
        };
        let result = create_slack_app(&deps, &json!({}), "xoxe-config", 10)
            .await
            .expect("no transport error");
        assert_eq!(
            result,
            SlackAppCreateResult::Failed {
                message: "Slack refused to create the app from this manifest.".to_string()
            }
        );
    }

    #[tokio::test]
    async fn talks_to_the_real_slack_endpoint_shape_via_wiremock() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/apps.manifest.create"))
            .and(wiremock::matchers::header(
                "authorization",
                "Bearer xoxe-config",
            ))
            .respond_with(
                wiremock::ResponseTemplate::new(200)
                    .set_body_json(json!({"ok": true, "app_id": "A9"})),
            )
            .mount(&server)
            .await;
        let deps = ReqwestSlackAppCreateDeps::with_base_url(reqwest::Client::new(), server.uri());
        let result = create_slack_app(&deps, &json!({"display_information": {}}), "xoxe-config", 1)
            .await
            .expect("no transport error");
        assert_eq!(
            result,
            SlackAppCreateResult::Created(SlackAppRef::new("A9", 1))
        );
    }
}
