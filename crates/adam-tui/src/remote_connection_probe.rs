//! Port of eve's `cli/dev/tui/remote-connection-probe.ts`.
//!
//! eve splits the pieces this module needs across `#services/dev-client/agent-info-probe.js`
//! (the retrying `probeAgentInfo`) and `#services/dev-client/vercel-auth-error.js` (Vercel
//! Deployment Protection / Trusted Sources error detection and formatting). Neither is one of
//! adam-tui's ten assigned files and neither exists elsewhere in the adam workspace, so both are
//! ported inline here — this module is their only caller in adam today. Detection logic and
//! copy stay Vercel-specific and verbatim, since Deployment Protection is a real behavior of a
//! Vercel-hosted target adam's remote client must recognize.
//!
//! `services/dev-client/agent-info-probe.test.ts`'s five cases are ported end-to-end against a
//! real `Client` in the `tests::agent_info_probe_eve_ports` module below (`bounds stalled
//! inspection, aborts the request, and does not retry`; `retries a transient server failure and
//! returns inspection once the server is ready`; `retries a network failure`; `stops after one
//! retry`; `does not retry %s`, whose "authorization failures" and "unrecognized inspection
//! payloads" sub-cases are ported and whose "unexpected client failures" sub-case is adapted —
//! `InfoError` is a closed `Client`/`Transport`/`Response` enum with no "unexpected other"
//! variant to construct).

use std::sync::Arc;
use std::time::Duration;

use adam_client::Client;
use adam_client::agent_info::AgentInfoResult;
use adam_client::cancel::CancelSignal;
use adam_client::client::InfoError;
use adam_client::client_error::ClientError;

use crate::env::Sleeper;
use crate::remote_connection_types::{
    RemoteAuthChallenge, RemoteConnectionState, RemoteRequestFailure,
};

/// The default deadline for one inspection probe (eve's `probeAgentInfo` default `timeoutMs`).
pub const DEFAULT_PROBE_TIMEOUT: Duration = Duration::from_millis(5000);

/// The delay before retrying a transient inspection failure (eve's `RETRY_DELAY_MS`).
pub const RETRY_DELAY: Duration = Duration::from_millis(100);

/// An error observed while probing a remote target, reduced to what [`classify_remote_error`]
/// needs (eve's polymorphic `unknown` error parameter, narrowed to a `ClientError`-shaped value
/// or an opaque message).
#[derive(Debug, Clone)]
pub enum RemoteProbeError {
    /// A structured HTTP failure from the eve client.
    Client(ClientError),
    /// Any other failure, already reduced to a display message.
    Other(String),
}

impl RemoteProbeError {
    /// The failure's display message.
    #[must_use]
    pub fn message(&self) -> String {
        match self {
            Self::Client(error) => error.to_string(),
            Self::Other(message) => message.clone(),
        }
    }
}

impl std::fmt::Display for RemoteProbeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message())
    }
}

impl From<ClientError> for RemoteProbeError {
    fn from(error: ClientError) -> Self {
        Self::Client(error)
    }
}

impl From<InfoError> for RemoteProbeError {
    fn from(error: InfoError) -> Self {
        match error {
            InfoError::Client(error) => Self::Client(error),
            InfoError::Transport(error) => Self::Other(error.to_string()),
            InfoError::Response(error) => Self::Other(error.to_string()),
        }
    }
}

/// Which phase a probe is running in (eve's `RemoteProbePhase`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RemoteProbePhase {
    /// The routine connection-status check.
    ConnectionCheck,
    /// Verifying a freshly authorized credential.
    AuthenticationVerification,
}

const TRUSTED_SOURCES_ERROR_PREFIX: &str = "TRUSTED_SOURCES_";

/// eve's `vercelTrustedSourcesErrorCode`: returns the stable Trusted Sources code embedded in a
/// Vercel error message, if any.
#[must_use]
pub fn vercel_trusted_sources_error_code(message: &str) -> Option<String> {
    message
        .replace("\r\n", "\n")
        .trim()
        .split('\n')
        .map(str::trim)
        .find(|line| is_trusted_sources_code(line))
        .map(str::to_string)
}

fn is_trusted_sources_code(candidate: &str) -> bool {
    let Some(rest) = candidate.strip_prefix(TRUSTED_SOURCES_ERROR_PREFIX) else {
        return false;
    };
    !rest.is_empty()
        && rest
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

/// eve's `formatVercelTrustedSourcesFailure`: keeps the actionable Trusted Sources reason and
/// stable error code while dropping Vercel's per-request id.
#[must_use]
pub fn format_vercel_trusted_sources_failure(message: &str) -> String {
    let normalized = message.replace("\r\n", "\n");
    let lines: Vec<&str> = normalized.trim().split('\n').collect();
    let Some(code_index) = lines
        .iter()
        .position(|line| is_trusted_sources_code(line.trim()))
    else {
        return message.to_string();
    };
    let code = lines[code_index].trim();
    let reason = lines[..code_index].join("\n");
    let reason = reason.trim();
    if reason.is_empty() {
        message.to_string()
    } else {
        format!("{reason}\n\n{code}")
    }
}

const VERCEL_AUTH_CHALLENGE_MARKERS: [&str; 2] = [
    "vercel.com/sso-api",
    "<title>Authentication Required</title>",
];
const VERCEL_SSO_ORIGIN: &str = "https://vercel.com";
const VERCEL_SSO_PATH: &str = "/sso-api";

fn is_vercel_sso_url(value: &str) -> bool {
    let Ok(url) = url::Url::parse(value) else {
        return false;
    };
    url.scheme() == "https"
        && url.host_str() == Some("vercel.com")
        && url.path() == VERCEL_SSO_PATH
        && url.query_pairs().any(|(key, _)| key == "url")
        && format!("{}://{}", url.scheme(), url.host_str().unwrap_or_default()) == VERCEL_SSO_ORIGIN
}

fn body_looks_like_vercel_auth_challenge(body: &str) -> bool {
    !body.is_empty()
        && VERCEL_AUTH_CHALLENGE_MARKERS
            .iter()
            .all(|marker| body.contains(marker))
}

fn body_looks_like_structured_vercel_auth_challenge(body: &str) -> bool {
    let Ok(payload) = serde_json::from_str::<serde_json::Value>(body) else {
        return false;
    };
    let Some(error) = payload.get("error") else {
        return false;
    };
    let Some(protection) = payload.get("protection") else {
        return false;
    };
    let code_matches = matches!(error.get("code"), Some(v) if v == 401 || v == "401");
    let message_matches =
        error.get("message").and_then(|v| v.as_str()) == Some("Protected deployment");
    let callback_matches = protection
        .get("vercel_auth_callback")
        .and_then(|v| v.as_str())
        .is_some_and(is_vercel_sso_url);
    code_matches && message_matches && callback_matches
}

fn is_vercel_sso_redirect(status: u16, error: &ClientError) -> bool {
    if !(300..400).contains(&status) {
        return false;
    }
    error.header("location").is_some_and(is_vercel_sso_url)
}

fn is_vercel_unauthorized_header(status: u16, error: &ClientError) -> bool {
    status == 401 && error.header("x-vercel-error") == Some("UNAUTHORIZED")
}

/// eve's `isVercelAuthChallenge`, narrowed to [`ClientError`] (adam has no duck-typed error
/// boundary to cross, unlike eve's IPC-surviving structurally-compatible errors).
#[must_use]
pub fn is_deployment_protection_challenge(error: &RemoteProbeError) -> bool {
    let RemoteProbeError::Client(client_error) = error else {
        return false;
    };
    let status = client_error.status;
    is_vercel_sso_redirect(status, client_error)
        || is_vercel_unauthorized_header(status, client_error)
        || (status == 401
            && (body_looks_like_vercel_auth_challenge(&client_error.body)
                || body_looks_like_structured_vercel_auth_challenge(&client_error.body)))
}

fn is_eve_oidc_challenge(error: &RemoteProbeError) -> bool {
    let RemoteProbeError::Client(client_error) = error else {
        return false;
    };
    if client_error.status != 401 {
        return false;
    }
    let Ok(body) = serde_json::from_str::<serde_json::Value>(&client_error.body) else {
        return false;
    };
    body.get("ok") == Some(&serde_json::Value::Bool(false))
        && body.get("code").and_then(|v| v.as_str()) == Some("unauthorized")
        && body.get("error").and_then(|v| v.as_str())
            == Some("Authorization is required for this route.")
}

/// eve's `classifyRemoteError`.
#[must_use]
pub fn classify_remote_error(
    error: &RemoteProbeError,
    phase: RemoteProbePhase,
) -> RemoteConnectionState {
    if is_deployment_protection_challenge(error) {
        return RemoteConnectionState::AuthRequired {
            challenge: RemoteAuthChallenge::DeploymentProtection,
        };
    }
    if is_eve_oidc_challenge(error) {
        return RemoteConnectionState::AuthRequired {
            challenge: RemoteAuthChallenge::EveOidc,
        };
    }
    if let RemoteProbeError::Client(client_error) = error {
        let message = client_error.to_string();
        let code = vercel_trusted_sources_error_code(&message);
        if phase == RemoteProbePhase::ConnectionCheck
            && client_error.status == 403
            && code.as_deref() == Some("TRUSTED_SOURCES_ENVIRONMENT_MISMATCH")
        {
            return RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::DeploymentProtection,
            };
        }
        let message = format_vercel_trusted_sources_failure(&message);
        return RemoteConnectionState::Unavailable {
            failure: RemoteRequestFailure { code, message },
        };
    }
    RemoteConnectionState::Unavailable {
        failure: RemoteRequestFailure {
            code: None,
            message: error.message(),
        },
    }
}

/// eve's `probeDeploymentHealth`: confirms the target is a live eve deployment via the
/// always-public health route.
async fn probe_deployment_health(client: &Client) -> bool {
    client.health().await.is_ok()
}

/// eve's `services/dev-client/agent-info-probe.ts` `isRetryableAgentInfoFailure`.
fn is_retryable_agent_info_failure(error: &InfoError) -> bool {
    match error {
        InfoError::Response(_) => false,
        InfoError::Client(client_error) => client_error.status >= 500,
        InfoError::Transport(_) => true,
    }
}

/// eve's `services/dev-client/agent-info-probe.ts` `probeAgentInfo`: reads best-effort inspection
/// data from a server whose lifecycle belongs to another process, retrying once after a
/// transient transport/server failure and bounding the whole attempt by `timeout`.
pub(crate) async fn probe_agent_info(
    client: &Client,
    cancel: CancelSignal,
    sleeper: &Arc<dyn Sleeper>,
    timeout: Duration,
) -> Result<Arc<AgentInfoResult>, InfoError> {
    let attempt = async {
        match client.info(Some(cancel.clone())).await {
            Ok(info) => Ok(Arc::new(info)),
            Err(error) => {
                if cancel.is_cancelled() || !is_retryable_agent_info_failure(&error) {
                    return Err(error);
                }
                sleeper.sleep(RETRY_DELAY).await;
                if cancel.is_cancelled() {
                    return Err(error);
                }
                client.info(Some(cancel.clone())).await.map(Arc::new)
            }
        }
    };
    tokio::select! {
        biased;
        result = attempt => result,
        () = sleeper.sleep(timeout) => Err(InfoError::Transport(
            adam_client::transport::TransportError::Other("Agent inspection timed out.".into()),
        )),
    }
}

/// eve's `probeRemoteInfo`: confirms the target is a live eve deployment and classifies any
/// failure into the resulting connection state.
pub async fn probe_remote_info(
    client: &Client,
    phase: RemoteProbePhase,
    cancel: CancelSignal,
    sleeper: &Arc<dyn Sleeper>,
) -> RemoteConnectionState {
    match probe_agent_info(client, cancel, sleeper, DEFAULT_PROBE_TIMEOUT).await {
        Ok(info) => RemoteConnectionState::Ready {
            info: Some(info),
            warning: None,
        },
        Err(error) => {
            // Inspection is best-effort: an authorized response we cannot use must not block the
            // connection, since the conversation transport does not depend on
            // `/eve/v1/info`. The info route can be missing or use an older payload shape. Only
            // call the target ready once the public health route confirms a live eve server.
            let is_missing_or_unrecognized = matches!(error, InfoError::Response(_))
                || matches!(&error, InfoError::Client(client_error) if client_error.status == 404);
            if is_missing_or_unrecognized && probe_deployment_health(client).await {
                return RemoteConnectionState::Ready {
                    info: None,
                    warning: None,
                };
            }
            if matches!(&error, InfoError::Client(error) if error.is_agent_info_forbidden())
                && probe_deployment_health(client).await
            {
                return RemoteConnectionState::Ready {
                    info: None,
                    warning: Some(format!(
                        "The remote agent refused GET /eve/v1/info. {}",
                        adam_protocol::routes::AGENT_INFO_FORBIDDEN_MESSAGE
                    )),
                };
            }
            classify_remote_error(&RemoteProbeError::from(error), phase)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::ManualSleeper;
    use adam_client::agent_info::AgentInfoResponseError;

    fn client_error(status: u16, body: &str) -> ClientError {
        ClientError::new(status, body.to_string(), Vec::new())
    }

    fn client_error_with_headers(
        status: u16,
        body: &str,
        headers: Vec<(String, String)>,
    ) -> ClientError {
        ClientError::new(status, body.to_string(), headers)
    }

    fn eve_unauthorized(message: &str) -> ClientError {
        client_error(
            401,
            &format!(r#"{{"code":"unauthorized","error":"{message}","ok":false}}"#),
        )
    }

    const VERCEL_SSO_CHALLENGE: &str = "\n<title>Authentication Required</title>\n<a href=\"https://vercel.com/sso-api?url=https%3A%2F%2Fvpoke.playground-vercel.tools\">\n  Vercel Authentication\n</a>";
    const VERCEL_SSO_URL: &str =
        "https://vercel.com/sso-api?url=https%3A%2F%2Fvpoke.playground-vercel.tools&nonce=test";

    fn vercel_protected_deployment() -> String {
        serde_json::json!({
            "error": {"code": "401", "message": "Protected deployment"},
            "protection": {"vercel_auth_callback": VERCEL_SSO_URL},
        })
        .to_string()
    }

    #[test]
    fn classifies_the_exact_eve_oidc_challenge() {
        let error = RemoteProbeError::Client(eve_unauthorized(
            "Authorization is required for this route.",
        ));
        assert_eq!(
            classify_remote_error(&error, RemoteProbePhase::ConnectionCheck),
            RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::EveOidc
            }
        );
    }

    #[test]
    fn an_eve_shaped_401_with_different_copy_is_unavailable() {
        let error = RemoteProbeError::Client(eve_unauthorized(
            "Authenticate with this unrelated service.",
        ));
        assert!(matches!(
            classify_remote_error(&error, RemoteProbePhase::ConnectionCheck),
            RemoteConnectionState::Unavailable { .. }
        ));
    }

    #[test]
    fn classifies_the_vercel_deployment_protection_challenge() {
        let error = RemoteProbeError::Client(client_error(401, VERCEL_SSO_CHALLENGE));
        assert_eq!(
            classify_remote_error(&error, RemoteProbePhase::ConnectionCheck),
            RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::DeploymentProtection
            }
        );
    }

    #[test]
    fn classifies_the_vercel_deployment_protection_redirect() {
        let error = RemoteProbeError::Client(client_error_with_headers(
            302,
            "Redirecting...",
            vec![("location".into(), VERCEL_SSO_URL.into())],
        ));
        assert_eq!(
            classify_remote_error(&error, RemoteProbePhase::ConnectionCheck),
            RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::DeploymentProtection
            }
        );
    }

    #[test]
    fn classifies_the_structured_vercel_deployment_protection_challenge() {
        let error = RemoteProbeError::Client(client_error(401, &vercel_protected_deployment()));
        assert_eq!(
            classify_remote_error(&error, RemoteProbePhase::ConnectionCheck),
            RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::DeploymentProtection
            }
        );
    }

    #[test]
    fn classifies_vercels_credentialed_deployment_protection_rejection() {
        let error = RemoteProbeError::Client(client_error_with_headers(
            401,
            "You must sign in\n\nUNAUTHORIZED\n\niad1::request-id\n",
            vec![("x-vercel-error".into(), "UNAUTHORIZED".into())],
        ));
        assert_eq!(
            classify_remote_error(&error, RemoteProbePhase::ConnectionCheck),
            RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::DeploymentProtection
            }
        );
    }

    #[test]
    fn classifies_a_403_trusted_sources_environment_mismatch() {
        let message =
            "The caller environment is not permitted.\n\nTRUSTED_SOURCES_ENVIRONMENT_MISMATCH";
        let error = RemoteProbeError::Client(client_error(403, message));
        assert_eq!(
            classify_remote_error(&error, RemoteProbePhase::ConnectionCheck),
            RemoteConnectionState::AuthRequired {
                challenge: RemoteAuthChallenge::DeploymentProtection
            }
        );
    }

    #[test]
    fn keeps_the_same_trusted_sources_code_on_a_non_403_response_as_unavailable() {
        let message =
            "The caller environment is not permitted.\n\nTRUSTED_SOURCES_ENVIRONMENT_MISMATCH";
        let error = RemoteProbeError::Client(client_error(500, message));
        match classify_remote_error(&error, RemoteProbePhase::ConnectionCheck) {
            RemoteConnectionState::Unavailable { failure } => {
                assert_eq!(
                    failure.code.as_deref(),
                    Some("TRUSTED_SOURCES_ENVIRONMENT_MISMATCH")
                );
            }
            other => panic!("expected unavailable, got {other:?}"),
        }
    }

    #[test]
    fn an_ordinary_http_failure_is_unavailable() {
        let error = RemoteProbeError::Client(client_error(503, "Unavailable"));
        match classify_remote_error(&error, RemoteProbePhase::ConnectionCheck) {
            RemoteConnectionState::Unavailable { failure } => {
                assert_eq!(failure.message, "Unavailable");
            }
            other => panic!("expected unavailable, got {other:?}"),
        }
    }

    #[test]
    fn a_network_failure_is_unavailable() {
        let error = RemoteProbeError::Other("offline".into());
        match classify_remote_error(&error, RemoteProbePhase::ConnectionCheck) {
            RemoteConnectionState::Unavailable { failure } => {
                assert_eq!(failure.message, "offline");
            }
            other => panic!("expected unavailable, got {other:?}"),
        }
    }

    #[test]
    fn trusted_sources_code_extraction_requires_the_full_stable_prefix() {
        assert_eq!(
            vercel_trusted_sources_error_code("boom\n\nTRUSTED_SOURCES_FOO_BAR"),
            Some("TRUSTED_SOURCES_FOO_BAR".to_string())
        );
        assert_eq!(vercel_trusted_sources_error_code("boom"), None);
    }

    #[test]
    fn formatting_drops_the_trailing_request_id_but_keeps_the_code() {
        let message = "reason line\n\nTRUSTED_SOURCES_ENVIRONMENT_MISMATCH\n\nreq_123";
        assert_eq!(
            format_vercel_trusted_sources_failure(message),
            "reason line\n\nTRUSTED_SOURCES_ENVIRONMENT_MISMATCH"
        );
        assert_eq!(
            format_vercel_trusted_sources_failure("no code here"),
            "no code here"
        );
    }

    #[tokio::test]
    async fn probe_agent_info_retries_a_transient_failure() {
        let sleeper: Arc<dyn Sleeper> = Arc::new(ManualSleeper);
        // A synthetic `InfoError` cannot be produced without a live transport, so this exercises
        // `is_retryable_agent_info_failure` directly instead of the network path (covered below
        // against a real `Client` over a scripted transport).
        assert!(is_retryable_agent_info_failure(&InfoError::Client(
            ClientError::new(
                500,
                "Runner did not become ready in time".into(),
                Vec::new()
            )
        )));
        assert!(!is_retryable_agent_info_failure(&InfoError::Response(
            AgentInfoResponseError {
                issues: vec!["agent: Required".into()]
            }
        )));
        let _ = sleeper; // keep the import exercised for documentation purposes
    }

    #[tokio::test]
    async fn forbidden_inspection_preserves_healthy_connection_with_recovery_warning() {
        use adam_client::transport::{ScriptedResponse, ScriptedTransport};
        use adam_client::types::ClientOptions;
        let transport = Arc::new(ScriptedTransport::new(vec![
            ScriptedResponse::json(
                403,
                serde_json::json!({
                    "ok":false,"code":adam_protocol::routes::AGENT_INFO_FORBIDDEN_CODE,
                    "error":adam_protocol::routes::AGENT_INFO_FORBIDDEN_MESSAGE,
                }),
            ),
            ScriptedResponse::json(
                200,
                serde_json::json!({"ok":true,"status":"ready","workflowId":"eve"}),
            ),
        ]));
        let client = Client::with_transport(
            ClientOptions::new("https://eve.test"),
            transport.clone(),
            Arc::new(adam_client::clock::TokioSleeper),
        );
        let state = probe_remote_info(
            &client,
            RemoteProbePhase::ConnectionCheck,
            CancelSignal::new(),
            &(Arc::new(crate::env::TokioSleeper) as Arc<dyn Sleeper>),
        )
        .await;
        let RemoteConnectionState::Ready { info, warning } = state else {
            panic!("conversation should remain ready");
        };
        assert!(info.is_none());
        let warning = warning.expect("inspection recovery warning");
        assert!(warning.contains("GET /eve/v1/info"));
        assert!(warning.contains("operator credentials"));
        let requests = transport.requests.lock().await;
        assert_eq!(
            requests.len(),
            2,
            "one info refusal and one health probe, no auth retry"
        );
        assert!(requests[1].url.ends_with("/eve/v1/health"));
    }

    #[tokio::test]
    async fn ordinary_forbidden_responses_and_unhealthy_targets_do_not_become_ready() {
        use adam_client::transport::{ScriptedResponse, ScriptedTransport};
        use adam_client::types::ClientOptions;
        for code in [
            "forbidden",
            adam_protocol::routes::AGENT_INFO_FORBIDDEN_CODE,
        ] {
            let transport = Arc::new(ScriptedTransport::new(vec![
                ScriptedResponse::json(
                    403,
                    serde_json::json!({"ok":false,"code":code,"error":"Forbidden"}),
                ),
                ScriptedResponse::json(503, serde_json::json!({"ok":false,"error":"Unavailable"})),
            ]));
            let client = Client::with_transport(
                ClientOptions::new("https://eve.test"),
                transport.clone(),
                Arc::new(adam_client::clock::TokioSleeper),
            );
            let state = probe_remote_info(
                &client,
                RemoteProbePhase::ConnectionCheck,
                CancelSignal::new(),
                &(Arc::new(crate::env::TokioSleeper) as Arc<dyn Sleeper>),
            )
            .await;
            assert!(matches!(state, RemoteConnectionState::Unavailable { .. }));
            assert_eq!(
                transport.requests.lock().await.len(),
                if code == "forbidden" { 1 } else { 2 }
            );
        }
    }

    /// Ports of eve's `services/dev-client/agent-info-probe.test.ts`, driving `probe_agent_info`
    /// end-to-end against a real `Client` over a scripted (or never-resolving) transport instead
    /// of eve's mocked `client.info`/fake timers.
    mod agent_info_probe_eve_ports {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use adam_client::clock::TokioSleeper as ClientTokioSleeper;
        use adam_client::transport::{
            HttpTransport, ScriptedResponse, ScriptedTransport, TransportError, TransportRequest,
            TransportResponse,
        };
        use adam_client::types::ClientOptions;

        use crate::env::TokioSleeper as TuiTokioSleeper;

        use super::super::*;

        /// The minimal valid `AgentInfoResult` shape (`agent_header.rs`'s test fixture).
        fn agent_info_fixture_json() -> serde_json::Value {
            let owner = serde_json::json!({"kind": "application"});
            serde_json::json!({
                "agent": {
                    "agentRoot": "/tmp/weather-agent/agent",
                    "appRoot": "/tmp/weather-agent",
                    "config": {
                        "binding": {
                            "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": "/tmp/weather-agent/agent/agent.ts"},
                            "logicalPath": "agent.ts",
                            "owner": owner,
                        },
                        "logicalPath": "agent.ts",
                        "owner": owner,
                        "sourceId": "agent.ts",
                        "sourceKind": "module",
                    },
                    "model": {"id": "zai/glm-5.2", "routing": {"kind": "gateway", "target": "zai"}},
                    "name": "Weather Agent",
                    "nodeId": "__root__",
                },
                "capabilities": {"devRoutes": true},
                "channels": {"routes": [], "shadowed": []},
                "composition": {"disabled": [], "shadowed": []},
                "connections": [],
                "diagnostics": {"discoveryErrors": 0, "discoveryWarnings": 0},
                "hooks": [],
                "instructions": {"dynamic": [], "static": []},
                "kernelEffects": [],
                "kind": "eve-agent-info",
                "memories": [],
                "mode": "development",
                "remoteAgents": {"entries": [], "total": 0},
                "sandbox": {
                    "binding": {
                        "backing": {"externalDependencies": [], "kind": "filesystem", "sourcePath": "/tmp/weather-agent/agent/sandbox.ts"},
                        "logicalPath": "sandbox.ts",
                        "owner": owner,
                    },
                    "hasBootstrap": false,
                    "hasOnSession": false,
                    "logicalPath": "sandbox.ts",
                    "owner": owner,
                    "sourceId": "sandbox.ts",
                    "sourceKind": "module",
                },
                "schedules": [],
                "skills": {"dynamic": [], "static": []},
                "subagents": {"local": [], "total": 0},
                "tools": {"dynamic": [], "static": []},
                "version": 4,
                "workspace": {"resourceRoot": null, "rootEntries": []},
            })
        }

        /// A transport whose `send` never resolves, standing in for eve's `info` mock that
        /// returns a promise that never settles.
        struct PendingTransport(Arc<AtomicUsize>);

        #[async_trait::async_trait]
        impl HttpTransport for PendingTransport {
            async fn send(
                &self,
                _request: TransportRequest,
            ) -> Result<TransportResponse, TransportError> {
                self.0.fetch_add(1, Ordering::SeqCst);
                std::future::pending().await
            }
        }

        fn client_with(transport: Arc<dyn HttpTransport>) -> Client {
            Client::with_transport(
                ClientOptions::new("https://eve.test"),
                transport,
                Arc::new(ClientTokioSleeper),
            )
        }

        fn tui_sleeper() -> Arc<dyn Sleeper> {
            Arc::new(TuiTokioSleeper)
        }

        #[tokio::test]
        async fn bounds_stalled_inspection_aborts_the_request_and_does_not_retry() {
            let calls = Arc::new(AtomicUsize::new(0));
            let client = client_with(Arc::new(PendingTransport(calls.clone())));
            let result = probe_agent_info(
                &client,
                CancelSignal::new(),
                &tui_sleeper(),
                Duration::from_millis(10),
            )
            .await;
            assert!(result.is_err());
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn retries_a_transient_server_failure_and_returns_inspection_once_the_server_is_ready()
         {
            let transport = Arc::new(ScriptedTransport::new(vec![
                ScriptedResponse::text(500, "Runner did not become ready in time"),
                ScriptedResponse::json(200, agent_info_fixture_json()),
            ]));
            let client = client_with(transport.clone());
            let result = probe_agent_info(
                &client,
                CancelSignal::new(),
                &tui_sleeper(),
                Duration::from_secs(5),
            )
            .await;
            assert!(result.is_ok());
            assert_eq!(transport.requests.lock().await.len(), 2);
        }

        #[tokio::test]
        async fn retries_a_network_failure() {
            let transport = Arc::new(ScriptedTransport::new(vec![
                ScriptedResponse {
                    status: 200,
                    headers: Vec::new(),
                    chunks: vec![Err(TransportError::Other("ECONNRESET".into()))],
                },
                ScriptedResponse::json(200, agent_info_fixture_json()),
            ]));
            let client = client_with(transport.clone());
            let result = probe_agent_info(
                &client,
                CancelSignal::new(),
                &tui_sleeper(),
                Duration::from_secs(5),
            )
            .await;
            assert!(result.is_ok());
            assert_eq!(transport.requests.lock().await.len(), 2);
        }

        #[tokio::test]
        async fn stops_after_one_retry() {
            let transport = Arc::new(ScriptedTransport::new(vec![
                ScriptedResponse::text(500, "Runner did not become ready in time"),
                ScriptedResponse::text(500, "Still unavailable"),
            ]));
            let client = client_with(transport.clone());
            let result = probe_agent_info(
                &client,
                CancelSignal::new(),
                &tui_sleeper(),
                Duration::from_secs(5),
            )
            .await;
            assert!(result.is_err());
            assert_eq!(transport.requests.lock().await.len(), 2);
        }

        /// eve's `it.each` "does not retry %s": the "authorization failures" and "unrecognized
        /// inspection payloads" sub-cases (a `Client`/`Response` error, respectively). The third
        /// sub-case, "unexpected client failures" (an arbitrary JS `Error` that is neither a
        /// `ClientError` nor a `TypeError`), has no Rust analogue: `InfoError` is a closed enum of
        /// `Client`/`Transport`/`Response`, so there is no fourth "unexpected" variant to
        /// construct or classify — adapted.
        #[tokio::test]
        async fn does_not_retry_authorization_failures() {
            let transport = Arc::new(ScriptedTransport::new(vec![ScriptedResponse::text(
                401,
                "Unauthorized",
            )]));
            let client = client_with(transport.clone());
            let result = probe_agent_info(
                &client,
                CancelSignal::new(),
                &tui_sleeper(),
                Duration::from_secs(5),
            )
            .await;
            assert!(result.is_err());
            assert_eq!(transport.requests.lock().await.len(), 1);
        }

        #[tokio::test]
        async fn does_not_retry_unrecognized_inspection_payloads() {
            let transport = Arc::new(ScriptedTransport::new(vec![ScriptedResponse::json(
                200,
                serde_json::json!({}),
            )]));
            let client = client_with(transport.clone());
            let result = probe_agent_info(
                &client,
                CancelSignal::new(),
                &tui_sleeper(),
                Duration::from_secs(5),
            )
            .await;
            assert!(matches!(result, Err(InfoError::Response(_))));
            assert_eq!(transport.requests.lock().await.len(), 1);
        }
    }
}
