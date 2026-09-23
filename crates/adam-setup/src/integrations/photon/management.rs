//! The Photon management API (eve
//! `setup/integrations/photon/management.ts`).
//!
//! Owns the Photon device-authorization handshake, project provisioning, the
//! dedicated-line lookup and the cleanup a failed setup runs.

use std::sync::Arc;

use serde::Deserialize;

use crate::integrations::types::{ExternalActionInput, SetupPresenter};
use crate::primitives::open_url::open_url;
use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// Photon's dashboard host.
pub const PHOTON_DASHBOARD_HOST: &str = "https://app.photon.codes";
/// Photon's API host.
pub const PHOTON_SPECTRUM_HOST: &str = "https://spectrum.photon.codes";
/// The device-flow client id the CLI authorizes as.
pub const PHOTON_DEVICE_CLIENT_ID: &str = "photon-cli";

/// How often the device-code poll runs when Photon does not say.
const DEFAULT_POLL_INTERVAL_MS: u64 = 5_000;

/// The dashboard URL for one project.
pub fn photon_dashboard_url(project_id: &str) -> String {
    format!("{PHOTON_DASHBOARD_HOST}/dashboard/{project_id}")
}

/// Validates international syntax and the fixed-length North American
/// numbering plan (eve `validatePhotonPhoneNumber`).
pub fn validate_photon_phone_number(value: &str) -> Option<String> {
    let phone_number = value.trim();
    // E.164: `+` followed by a non-zero leading digit and 6-14 more digits.
    let valid_e164 = phone_number.starts_with('+')
        && phone_number.len() >= 8
        && phone_number.len() <= 16
        && phone_number
            .chars()
            .nth(1)
            .is_some_and(|ch| ch.is_ascii_digit() && ch != '0')
        && phone_number[1..].chars().all(|ch| ch.is_ascii_digit());
    if !valid_e164 {
        return Some(
            "Use E.164 format: + followed by 7-15 digits, for example +15551234567".to_string(),
        );
    }
    if phone_number.starts_with("+1") && phone_number.len() != 12 {
        return Some(
            "US and Canadian numbers must be +1 followed by exactly 10 digits".to_string(),
        );
    }
    None
}

/// A Photon project this setup is using (eve `PhotonManagedProject`).
pub struct PhotonManagedProject {
    pub project_id: String,
    pub project_secret: String,
    pub assigned_phone_number: Option<String>,
    /// Whether this run created the project, and so owns deleting it.
    pub created: bool,
}

impl std::fmt::Debug for PhotonManagedProject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PhotonManagedProject")
            .field("project_id", &self.project_id)
            .field("assigned_phone_number", &self.assigned_phone_number)
            .field("created", &self.created)
            .finish()
    }
}

impl PhotonManagedProject {
    /// Deletes the project when a later setup phase fails (eve `cleanup`).
    /// Adopting an existing project never deletes it.
    pub async fn cleanup(&self) -> SetupResult<()> {
        if !self.created {
            return Ok(());
        }
        let response = reqwest::Client::new()
            .delete(format!(
                "{PHOTON_SPECTRUM_HOST}/api/v1/projects/{}",
                self.project_id
            ))
            .bearer_auth(&self.project_secret)
            .send()
            .await;
        match response {
            Ok(response) if response.status().is_success() => Ok(()),
            _ => Ok(()),
        }
    }
}

/// One device-authorization challenge (eve `PhotonDeviceAuthorization`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhotonDeviceAuthorization {
    pub user_code: String,
    pub verification_url: String,
}

#[derive(Debug, Clone, Deserialize)]
struct DeviceAuthorizationPayload {
    device_code: String,
    user_code: String,
    #[serde(default)]
    verification_uri_complete: Option<String>,
    #[serde(default)]
    verification_uri: Option<String>,
    #[serde(default)]
    interval: Option<u64>,
}

#[derive(Debug, Clone, Deserialize)]
struct ProjectPayload {
    #[serde(alias = "project_id")]
    id: String,
    #[serde(alias = "project_secret")]
    secret: String,
    #[serde(default)]
    assigned_phone_number: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct DedicatedLinePayload {
    #[serde(default)]
    dedicated_lines: Vec<DedicatedLine>,
}

#[derive(Debug, Clone, Deserialize)]
struct DedicatedLine {
    phone_number: String,
    #[serde(default)]
    active_conversations: u64,
}

/// Parses a device-authorization response into the challenge shown to the user.
pub fn parse_device_authorization(
    body: &str,
) -> SetupResult<(PhotonDeviceAuthorization, String, u64)> {
    let payload: DeviceAuthorizationPayload = serde_json::from_str(body)
        .map_err(|_| SetupError::message("Photon returned an invalid authorization response."))?;
    let verification_url = payload
        .verification_uri_complete
        .or(payload.verification_uri)
        .ok_or_else(|| {
            SetupError::message("Photon returned an authorization without a verification URL.")
        })?;
    Ok((
        PhotonDeviceAuthorization {
            user_code: payload.user_code,
            verification_url,
        },
        payload.device_code,
        payload.interval.unwrap_or(DEFAULT_POLL_INTERVAL_MS / 1_000) * 1_000,
    ))
}

/// The least-loaded dedicated iMessage line, when the project has one
/// (eve `findDedicatedPhotonLine`).
pub fn pick_dedicated_line(body: &str) -> SetupResult<Option<String>> {
    let payload: DedicatedLinePayload = serde_json::from_str(body)
        .map_err(|_| SetupError::message("Photon returned an invalid dedicated line response."))?;
    Ok(payload
        .dedicated_lines
        .into_iter()
        .min_by_key(|line| line.active_conversations)
        .map(|line| line.phone_number))
}

/// Looks up a dedicated line for an existing project.
pub async fn find_dedicated_photon_line(
    project: &super::setup_flow::PhotonProjectChoice,
    signal: &Signal,
) -> SetupResult<Option<String>> {
    let super::setup_flow::PhotonProjectChoice::Existing {
        project_id,
        project_secret,
    } = project
    else {
        return Ok(None);
    };
    signal.throw_if_aborted()?;
    let response = reqwest::Client::new()
        .get(format!(
            "{PHOTON_SPECTRUM_HOST}/api/v1/projects/{project_id}/dedicated_lines"
        ))
        .bearer_auth(project_secret)
        .send()
        .await
        .map_err(|error| SetupError::message(format!("Could not reach Photon: {error}")))?;
    if !response.status().is_success() {
        // A project without dedicated lines is the common case, not an error.
        return Ok(None);
    }
    let body = response.text().await.unwrap_or_default();
    pick_dedicated_line(&body)
}

/// Adopts an existing Photon project (eve `usePhotonProject`).
pub async fn use_photon_project(
    project_id: &str,
    project_secret: &str,
    dedicated_line: Option<&str>,
    phone_number: Option<&str>,
    signal: &Signal,
) -> SetupResult<PhotonManagedProject> {
    signal.throw_if_aborted()?;
    if let Some(line) = dedicated_line {
        return Ok(PhotonManagedProject {
            project_id: project_id.to_string(),
            project_secret: project_secret.to_string(),
            assigned_phone_number: Some(line.to_string()),
            created: false,
        });
    }
    let Some(phone_number) = phone_number else {
        return Err(SetupError::message(
            "Photon phone number is required for projects without a dedicated line.",
        ));
    };
    if let Some(problem) = validate_photon_phone_number(phone_number) {
        return Err(SetupError::message(problem));
    }
    Ok(PhotonManagedProject {
        project_id: project_id.to_string(),
        project_secret: project_secret.to_string(),
        assigned_phone_number: Some(phone_number.to_string()),
        created: false,
    })
}

/// Creates a Photon project behind the device-authorization handshake
/// (eve `provisionPhotonProject`).
pub async fn provision_photon_project(
    project_name: &str,
    phone_number: &str,
    presenter: Arc<dyn SetupPresenter>,
    signal: &Signal,
) -> SetupResult<PhotonManagedProject> {
    if let Some(problem) = validate_photon_phone_number(phone_number) {
        return Err(SetupError::message(problem));
    }
    signal.throw_if_aborted()?;
    let client = reqwest::Client::new();

    let started = client
        .post(format!("{PHOTON_SPECTRUM_HOST}/oauth/device/code"))
        .json(&serde_json::json!({ "client_id": PHOTON_DEVICE_CLIENT_ID }))
        .send()
        .await
        .map_err(|error| SetupError::message(format!("Could not reach Photon: {error}")))?;
    if !started.status().is_success() {
        return Err(SetupError::message(format!(
            "Photon refused the authorization request (HTTP {}).",
            started.status().as_u16()
        )));
    }
    let (authorization, device_code, interval_ms) =
        parse_device_authorization(&started.text().await.unwrap_or_default())?;

    // The user authorizes in a browser; the presenter owns showing the code
    // and the external action stays open until the poll settles.
    let action = presenter.begin_external_action(ExternalActionInput {
        message: "Authorize Photon".to_string(),
        url: authorization.verification_url.clone(),
        user_code: Some(authorization.user_code.clone()),
    });
    open_url(&authorization.verification_url);

    let outcome = poll_photon_authorization(
        &client,
        &device_code,
        project_name,
        phone_number,
        interval_ms,
        signal,
    )
    .await;
    action.complete();
    outcome
}

async fn poll_photon_authorization(
    client: &reqwest::Client,
    device_code: &str,
    project_name: &str,
    phone_number: &str,
    interval_ms: u64,
    signal: &Signal,
) -> SetupResult<PhotonManagedProject> {
    loop {
        signal.throw_if_aborted()?;
        let response = client
            .post(format!("{PHOTON_SPECTRUM_HOST}/api/v1/projects"))
            .json(&serde_json::json!({
                "client_id": PHOTON_DEVICE_CLIENT_ID,
                "device_code": device_code,
                "name": project_name,
                "phone_number": phone_number,
            }))
            .send()
            .await
            .map_err(|error| SetupError::message(format!("Could not reach Photon: {error}")))?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if status.is_success() {
            let payload: ProjectPayload = serde_json::from_str(&body)
                .map_err(|_| SetupError::message("Photon returned an invalid project response."))?;
            return Ok(PhotonManagedProject {
                project_id: payload.id,
                project_secret: payload.secret,
                assigned_phone_number: payload
                    .assigned_phone_number
                    .or_else(|| Some(phone_number.to_string())),
                created: true,
            });
        }
        if !body.contains("authorization_pending") && !body.contains("slow_down") {
            return Err(SetupError::message(format!(
                "Photon project creation failed (HTTP {}).",
                status.as_u16()
            )));
        }
        // Waiting on a human in a browser is the point of the device flow; the
        // workspace lint targets durable workflow bodies, which this is not.
        #[allow(clippy::disallowed_methods)]
        tokio::time::sleep(std::time::Duration::from_millis(interval_ms)).await;
    }
}

#[derive(Debug, Clone, Deserialize)]
struct SpectrumWebhook {
    id: String,
    #[serde(rename = "webhookUrl")]
    webhook_url: String,
}

#[derive(Debug, Clone, Deserialize)]
struct SpectrumWebhookList {
    #[serde(default)]
    data: Vec<SpectrumWebhook>,
}

#[derive(Debug, Clone, Deserialize)]
struct SpectrumCreatedWebhook {
    #[serde(rename = "signingSecret")]
    signing_secret: String,
}

#[derive(Debug, Clone, Deserialize)]
struct SpectrumCreatedWebhookEnvelope {
    data: SpectrumCreatedWebhook,
}

/// Registers the agent's webhook with Photon and returns its signing secret (the value the
/// channel reads as `IMESSAGE_WEBHOOK_SECRET`).
///
/// eve leaves this as a manual step: its managed path routes Photon webhooks through a Vercel
/// Connect trigger verified with `vercelOidc()`, and its portable path asks the user to create
/// the webhook in the dashboard. adam has no Connect trigger, so once the agent has a public URL
/// it uses Spectrum's webhook API instead (`POST /projects/{projectId}/webhooks/`, basic auth
/// with the project credentials), whose response is the only place the secret is ever returned.
/// Photon cannot show an existing webhook's secret again, so a webhook already registered for
/// the same URL is deleted and replaced rather than left delivering with a secret nobody holds.
pub async fn register_photon_webhook(
    project_id: &str,
    project_secret: &str,
    webhook_url: &str,
    signal: &Signal,
) -> SetupResult<String> {
    register_photon_webhook_at(
        PHOTON_SPECTRUM_HOST,
        project_id,
        project_secret,
        webhook_url,
        signal,
    )
    .await
}

/// [`register_photon_webhook`] against an explicit Spectrum host (tests).
pub async fn register_photon_webhook_at(
    host: &str,
    project_id: &str,
    project_secret: &str,
    webhook_url: &str,
    signal: &Signal,
) -> SetupResult<String> {
    let client = reqwest::Client::new();
    let base = format!(
        "{}/projects/{}/webhooks/",
        host.trim_end_matches('/'),
        urlencoding_segment(project_id)
    );
    let unreachable =
        |error: reqwest::Error| SetupError::message(format!("Could not reach Photon: {error}"));

    signal.throw_if_aborted()?;
    let listed = client
        .get(&base)
        .basic_auth(project_id, Some(project_secret))
        .send()
        .await
        .map_err(unreachable)?;
    if !listed.status().is_success() {
        return Err(SetupError::message(format!(
            "Photon refused to list the project's webhooks (HTTP {}).",
            listed.status().as_u16()
        )));
    }
    let existing: SpectrumWebhookList =
        serde_json::from_str(&listed.text().await.unwrap_or_default())
            .map_err(|_| SetupError::message("Photon returned an invalid webhook list."))?;
    for webhook in existing.data.iter().filter(|webhook| {
        webhook.webhook_url.trim_end_matches('/') == webhook_url.trim_end_matches('/')
    }) {
        signal.throw_if_aborted()?;
        let deleted = client
            .delete(format!("{base}{}", urlencoding_segment(&webhook.id)))
            .basic_auth(project_id, Some(project_secret))
            .send()
            .await
            .map_err(unreachable)?;
        let status = deleted.status();
        if !status.is_success() && status != reqwest::StatusCode::NOT_FOUND {
            return Err(SetupError::message(format!(
                "Photon refused to replace the existing webhook for {webhook_url} (HTTP {}).",
                status.as_u16()
            )));
        }
    }

    signal.throw_if_aborted()?;
    let created = client
        .post(&base)
        .basic_auth(project_id, Some(project_secret))
        .json(&serde_json::json!({
            "webhookUrl": webhook_url,
            "schemaVersion": "normalized-events.v1",
            "eventTypes": ["message.received"],
        }))
        .send()
        .await
        .map_err(unreachable)?;
    let status = created.status();
    if !status.is_success() {
        return Err(SetupError::message(format!(
            "Photon webhook registration failed (HTTP {}).",
            status.as_u16()
        )));
    }
    let created: SpectrumCreatedWebhookEnvelope =
        serde_json::from_str(&created.text().await.unwrap_or_default()).map_err(|_| {
            SetupError::message("Photon did not return the new webhook's signing secret.")
        })?;
    if created.data.signing_secret.is_empty() {
        return Err(SetupError::message(
            "Photon did not return the new webhook's signing secret.",
        ));
    }
    Ok(created.data.signing_secret)
}

/// Percent-encodes one URL path segment (eve's `encodeURIComponent`).
fn urlencoding_segment(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes())
        .collect::<String>()
        .replace('+', "%20")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_a_well_formed_e164_number() {
        assert_eq!(validate_photon_phone_number("+15551234567"), None);
        assert_eq!(validate_photon_phone_number("  +442071234567 "), None);
    }

    #[test]
    fn refuses_a_malformed_number() {
        assert!(validate_photon_phone_number("5551234567").is_some());
        assert!(validate_photon_phone_number("+0123456789").is_some());
        assert!(validate_photon_phone_number("+1555abc4567").is_some());
        assert!(validate_photon_phone_number("").is_some());
    }

    #[test]
    fn enforces_the_north_american_fixed_length() {
        assert!(validate_photon_phone_number("+1555123456").is_some());
        assert!(validate_photon_phone_number("+155512345678").is_some());
        assert_eq!(validate_photon_phone_number("+15551234567"), None);
    }

    #[test]
    fn parses_a_device_authorization_preferring_the_complete_url() {
        let (authorization, device_code, interval) = parse_device_authorization(
            r#"{"device_code":"d","user_code":"ABCD","verification_uri":"https://a","verification_uri_complete":"https://a?code=ABCD","interval":3}"#,
        )
        .expect("parse");
        assert_eq!(authorization.user_code, "ABCD");
        assert_eq!(authorization.verification_url, "https://a?code=ABCD");
        assert_eq!(device_code, "d");
        assert_eq!(interval, 3_000);
    }

    #[test]
    fn refuses_an_authorization_without_a_verification_url() {
        assert!(parse_device_authorization(r#"{"device_code":"d","user_code":"A"}"#).is_err());
        assert!(parse_device_authorization("not json").is_err());
    }

    #[test]
    fn picks_the_least_loaded_dedicated_line() {
        let picked = pick_dedicated_line(
            r#"{"dedicated_lines":[{"phone_number":"+1555","active_conversations":9},{"phone_number":"+1666","active_conversations":2}]}"#,
        )
        .expect("parse");
        assert_eq!(picked.as_deref(), Some("+1666"));
    }

    #[test]
    fn a_project_without_dedicated_lines_picks_nothing() {
        assert_eq!(
            pick_dedicated_line(r#"{"dedicated_lines":[]}"#).expect("parse"),
            None
        );
    }

    #[test]
    fn the_dashboard_url_names_the_project() {
        assert_eq!(
            photon_dashboard_url("p1"),
            "https://app.photon.codes/dashboard/p1"
        );
    }

    #[tokio::test]
    async fn adopting_an_existing_project_never_deletes_it() {
        let project = use_photon_project("p", "s", Some("+15551234567"), None, &Signal::none())
            .await
            .expect("adopt");
        assert!(!project.created);
        assert_eq!(
            project.assigned_phone_number.as_deref(),
            Some("+15551234567")
        );
        project.cleanup().await.expect("cleanup is a no-op");
    }

    #[tokio::test]
    async fn adopting_without_a_line_or_a_number_is_refused() {
        let error = use_photon_project("p", "s", None, None, &Signal::none())
            .await
            .expect_err("needs a number");
        assert!(error.to_string().contains("phone number is required"));
    }

    mod webhook_registration {
        use super::*;
        use wiremock::matchers::{body_json, header, method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        const AUTH: &str = "Basic cDE6c2VjcmV0"; // base64("p1:secret")
        const URL: &str = "https://agent.example/eve/v1/photon";

        async fn server(existing: serde_json::Value) -> MockServer {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path("/projects/p1/webhooks/"))
                .and(header("authorization", AUTH))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({ "succeed": true, "data": existing })),
                )
                .mount(&server)
                .await;
            Mock::given(method("POST"))
                .and(path("/projects/p1/webhooks/"))
                .and(header("authorization", AUTH))
                .and(body_json(serde_json::json!({
                    "webhookUrl": URL,
                    "schemaVersion": "normalized-events.v1",
                    "eventTypes": ["message.received"],
                })))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "succeed": true,
                    "data": {
                        "id": "w-new",
                        "webhookUrl": URL,
                        "signingSecret": "legacy-secret",
                        "standardSigningSecret": "whsec_standard",
                    },
                })))
                .expect(1)
                .mount(&server)
                .await;
            server
        }

        #[tokio::test]
        async fn registers_the_webhook_and_returns_its_signing_secret() {
            let server = server(serde_json::json!([])).await;
            let secret =
                register_photon_webhook_at(&server.uri(), "p1", "secret", URL, &Signal::none())
                    .await
                    .expect("register");
            assert_eq!(secret, "legacy-secret");
        }

        #[tokio::test]
        async fn replaces_a_webhook_already_registered_for_the_same_url() {
            let server = server(serde_json::json!([
                { "id": "w-old", "webhookUrl": format!("{URL}/") },
                { "id": "w-other", "webhookUrl": "https://other.example/hook" },
            ]))
            .await;
            Mock::given(method("DELETE"))
                .and(path("/projects/p1/webhooks/w-old"))
                .and(header("authorization", AUTH))
                .respond_with(ResponseTemplate::new(200))
                .expect(1)
                .mount(&server)
                .await;
            Mock::given(method("DELETE"))
                .and(path("/projects/p1/webhooks/w-other"))
                .respond_with(ResponseTemplate::new(200))
                .expect(0)
                .mount(&server)
                .await;
            let secret =
                register_photon_webhook_at(&server.uri(), "p1", "secret", URL, &Signal::none())
                    .await
                    .expect("register");
            assert_eq!(secret, "legacy-secret");
        }

        #[tokio::test]
        async fn a_refused_registration_is_an_error() {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .respond_with(ResponseTemplate::new(401))
                .mount(&server)
                .await;
            let error =
                register_photon_webhook_at(&server.uri(), "p1", "secret", URL, &Signal::none())
                    .await
                    .expect_err("refused");
            assert!(error.to_string().contains("HTTP 401"));
        }
    }

    #[tokio::test]
    async fn adopting_validates_the_supplied_number() {
        assert!(
            use_photon_project("p", "s", None, Some("5551234567"), &Signal::none())
                .await
                .is_err()
        );
    }
}
