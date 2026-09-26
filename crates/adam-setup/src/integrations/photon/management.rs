//! The Photon management API (eve
//! `setup/integrations/photon/management.ts`).
//!
//! Owns the Photon device-authorization handshake, project provisioning, the
//! dedicated-line lookup, operator registration and the cleanup a failed setup
//! runs. Two hosts, two credential systems, as eve and Photon's published
//! OpenAPI documents describe them:
//!
//! - The Dashboard API on `app.photon.codes` (`/api/auth/device/{code,token}`,
//!   `/api/projects`, `/api/projects/{id}/regenerate-secret`, `DELETE
//!   /api/projects/{id}`) takes the bearer token the device flow returns.
//! - The Spectrum API on `spectrum.photon.codes` (`/projects/{id}/users/`,
//!   `/projects/{id}/lines/route`, `/projects/{id}/webhooks/`) takes HTTP Basic
//!   auth with the project id and project secret.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::Deserialize;
use serde_json::Value;

use crate::step::Signal;
use crate::{SetupError, SetupResult};

/// Photon's dashboard host.
pub const PHOTON_DASHBOARD_HOST: &str = "https://app.photon.codes";
/// Photon's API host.
pub const PHOTON_SPECTRUM_HOST: &str = "https://spectrum.photon.codes";
/// The device-flow client id the CLI authorizes as.
pub const PHOTON_DEVICE_CLIENT_ID: &str = "photon-cli";

/// The device-code lifetime when Photon does not say (eve: 1800 seconds).
const DEFAULT_EXPIRES_IN_SECS: u64 = 1_800;
/// How often the device-code poll runs when Photon does not say (eve: 5 seconds).
const DEFAULT_POLL_INTERVAL_SECS: u64 = 5;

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

/// eve's `Photon phone number is invalid. <reason>.` check, run before any request.
fn require_valid_phone_number(phone_number: &str) -> SetupResult<()> {
    match validate_photon_phone_number(phone_number) {
        Some(problem) => Err(SetupError::message(format!(
            "Photon phone number is invalid. {problem}."
        ))),
        None => Ok(()),
    }
}

/// The wait between device-token polls (eve `PhotonManagementDeps.delay`).
pub type PhotonDelay =
    Arc<dyn Fn(Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// Photon setup dependencies: the two hosts, HTTP client, poll delay, and
/// browser handoff. Tests replace the hosts and side effects.
#[derive(Clone)]
pub struct PhotonApi {
    pub dashboard_host: String,
    pub spectrum_host: String,
    client: reqwest::Client,
    delay: PhotonDelay,
    open_url: Arc<dyn Fn(&str) + Send + Sync>,
}

impl std::fmt::Debug for PhotonApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PhotonApi")
            .field("dashboard_host", &self.dashboard_host)
            .field("spectrum_host", &self.spectrum_host)
            .finish_non_exhaustive()
    }
}

impl Default for PhotonApi {
    fn default() -> Self {
        Self::new(PHOTON_DASHBOARD_HOST, PHOTON_SPECTRUM_HOST)
    }
}

impl PhotonApi {
    /// Photon's API at explicit hosts, with the real poll delay.
    pub fn new(dashboard_host: &str, spectrum_host: &str) -> Self {
        Self {
            dashboard_host: dashboard_host.trim_end_matches('/').to_string(),
            spectrum_host: spectrum_host.trim_end_matches('/').to_string(),
            client: reqwest::Client::new(),
            // Waiting on a human in a browser is the point of the device flow; the
            // workspace lint targets durable workflow bodies, which this is not.
            #[allow(clippy::disallowed_methods)]
            delay: Arc::new(|duration| Box::pin(tokio::time::sleep(duration))),
            open_url: Arc::new(crate::primitives::open_url::open_url),
        }
    }

    /// Replaces the poll delay (tests).
    pub fn with_delay(mut self, delay: PhotonDelay) -> Self {
        self.delay = delay;
        self
    }

    /// Replaces the browser handoff, allowing tests to record authorization URLs.
    pub fn with_open_url(self, open_url: Arc<dyn Fn(&str) + Send + Sync>) -> Self {
        Self { open_url, ..self }
    }

    pub(super) fn open_authorization_url(&self, url: &str) {
        (self.open_url)(url);
    }

    fn dashboard(&self, path: &str) -> String {
        format!("{}{path}", self.dashboard_host)
    }

    fn spectrum(&self, path: &str) -> String {
        format!("{}{path}", self.spectrum_host)
    }
}

/// A Photon project this setup is using (eve `PhotonManagedProject`).
pub struct PhotonManagedProject {
    pub project_id: String,
    pub project_secret: String,
    pub assigned_phone_number: Option<String>,
    /// The dashboard token and API a freshly created project is deleted with;
    /// `None` for an adopted project, whose cleanup is a no-op (eve's
    /// `cleanup: async () => {}`).
    owner: Option<(PhotonApi, String)>,
}

impl std::fmt::Debug for PhotonManagedProject {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PhotonManagedProject")
            .field("project_id", &self.project_id)
            .field("assigned_phone_number", &self.assigned_phone_number)
            .field("created", &self.created())
            .finish()
    }
}

impl PhotonManagedProject {
    /// An existing project this setup adopts and so never deletes.
    pub fn adopted(
        project_id: impl Into<String>,
        project_secret: impl Into<String>,
        assigned_phone_number: Option<String>,
    ) -> Self {
        Self {
            project_id: project_id.into(),
            project_secret: project_secret.into(),
            assigned_phone_number,
            owner: None,
        }
    }

    /// Whether this run created the project, and so owns deleting it.
    pub fn created(&self) -> bool {
        self.owner.is_some()
    }

    /// Deletes the project when a later setup phase fails (eve `cleanup`):
    /// `DELETE /api/projects/{id}` with the dashboard token, where a 404 means
    /// it is already gone. Adopting an existing project never deletes it.
    pub async fn cleanup(&self) -> SetupResult<()> {
        let Some((api, token)) = &self.owner else {
            return Ok(());
        };
        let response = api
            .client
            .delete(api.dashboard(&format!(
                "/api/projects/{}",
                urlencoding_segment(&self.project_id)
            )))
            .bearer_auth(token)
            .header("content-type", "application/json")
            .send()
            .await
            .map_err(unreachable)?;
        if response.status().is_success() || response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        json(response, "project cleanup").await.map(|_| ())
    }
}

/// One device-authorization challenge (eve `PhotonDeviceAuthorization`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhotonDeviceAuthorization {
    pub user_code: String,
    pub verification_url: String,
}

/// eve `DeviceCodeResponse`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DeviceCode {
    device_code: String,
    authorization: PhotonDeviceAuthorization,
    expires_in_secs: u64,
    interval_secs: u64,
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
    expires_in: Option<f64>,
    #[serde(default)]
    interval: Option<f64>,
}

#[derive(Debug, Clone, Deserialize)]
struct DeviceTokenPayload {
    #[serde(default)]
    access_token: Option<String>,
    #[serde(default, rename = "accessToken")]
    access_token_camel: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct ProjectPayload {
    id: String,
}

#[derive(Debug, Clone, Deserialize)]
struct ProjectSecretPayload {
    #[serde(rename = "projectSecret")]
    project_secret: String,
}

#[derive(Debug, Clone, Deserialize)]
struct PhoneRegistrationPayload {
    data: PhoneRegistrationData,
}

#[derive(Debug, Clone, Deserialize)]
struct PhoneRegistrationData {
    #[serde(rename = "assignedPhoneNumber")]
    assigned_phone_number: String,
}

#[derive(Debug, Clone, Deserialize)]
struct DedicatedLinePayload {
    data: DedicatedLineData,
}

#[derive(Debug, Clone, Deserialize)]
struct DedicatedLineData {
    line: DedicatedLine,
}

#[derive(Debug, Clone, Deserialize)]
struct DedicatedLine {
    #[serde(rename = "phoneNumber")]
    phone_number: String,
}

fn unreachable(error: reqwest::Error) -> SetupError {
    SetupError::message(format!("Could not reach Photon: {error}"))
}

/// A string field of an error body, or its JSON text when it is not a string
/// (eve's `String(...)`).
fn error_field(body: &Value) -> Option<String> {
    ["error", "message"]
        .iter()
        .find_map(|key| body.get(key).filter(|value| !value.is_null()))
        .map(|value| match value {
            Value::String(text) => text.clone(),
            other => other.to_string(),
        })
}

fn status_text(status: reqwest::StatusCode) -> String {
    status.canonical_reason().unwrap_or_default().to_string()
}

/// eve's `json(response, action)`: the parsed body, or `Photon <action>
/// failed: <error | message | status text>` for a non-2xx response.
async fn json(response: reqwest::Response, action: &str) -> SetupResult<Value> {
    let status = response.status();
    let body: Value = response
        .text()
        .await
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or(Value::Null);
    if !status.is_success() {
        let detail = error_field(&body).unwrap_or_else(|| status_text(status));
        return Err(SetupError::message(format!(
            "Photon {action} failed: {detail}"
        )));
    }
    Ok(body)
}

/// eve's `parsePhotonResponse`: the body in `T`'s shape, or `message`.
fn parse<T: serde::de::DeserializeOwned>(body: Value, message: &str) -> SetupResult<T> {
    serde_json::from_value(body).map_err(|_| SetupError::message(message))
}

fn non_empty(value: &str) -> bool {
    !value.is_empty()
}

fn is_url(value: &str) -> bool {
    url::Url::parse(value).is_ok()
}

const INVALID_DEVICE_AUTHORIZATION: &str =
    "Photon returned an invalid device authorization response.";

async fn request_device_code(api: &PhotonApi) -> SetupResult<DeviceCode> {
    let response = api
        .client
        .post(api.dashboard("/api/auth/device/code"))
        .json(&serde_json::json!({
            "client_id": PHOTON_DEVICE_CLIENT_ID,
            "scope": "openid profile email",
        }))
        .send()
        .await
        .map_err(unreachable)?;
    let body: DeviceAuthorizationPayload = parse(
        json(response, "device login").await?,
        INVALID_DEVICE_AUTHORIZATION,
    )?;
    let positive = |value: Option<f64>| value.is_none_or(|value| value > 0.0);
    let urls_valid = [&body.verification_uri_complete, &body.verification_uri]
        .into_iter()
        .flatten()
        .all(|url| is_url(url));
    if !non_empty(&body.device_code)
        || !non_empty(&body.user_code)
        || !urls_valid
        || !positive(body.expires_in)
        || !positive(body.interval)
    {
        return Err(SetupError::message(INVALID_DEVICE_AUTHORIZATION));
    }
    let Some(verification_url) = body.verification_uri_complete.or(body.verification_uri) else {
        return Err(SetupError::message(INVALID_DEVICE_AUTHORIZATION));
    };
    Ok(DeviceCode {
        device_code: body.device_code,
        authorization: PhotonDeviceAuthorization {
            user_code: body.user_code,
            verification_url,
        },
        expires_in_secs: body
            .expires_in
            .map_or(DEFAULT_EXPIRES_IN_SECS, |value| value.ceil() as u64),
        interval_secs: body
            .interval
            .map_or(DEFAULT_POLL_INTERVAL_SECS, |value| value.ceil() as u64),
    })
}

const MISSING_ACCESS_TOKEN: &str =
    "Photon approved device login without returning an access token.";

/// eve `pollForToken`. The deadline counts the intervals waited rather than
/// reading the wall clock (the workspace bans clock access outside seams); the
/// device code's lifetime bounds the poll the same way.
async fn poll_for_token(
    api: &PhotonApi,
    code: &DeviceCode,
    signal: &Signal,
) -> SetupResult<String> {
    let deadline = Duration::from_secs(code.expires_in_secs);
    let mut waited = Duration::ZERO;
    let mut interval = Duration::from_secs(code.interval_secs);
    while waited < deadline {
        signal.throw_if_aborted()?;
        (api.delay)(interval).await;
        waited += interval;
        signal.throw_if_aborted()?;
        let response = api
            .client
            .post(api.dashboard("/api/auth/device/token"))
            .json(&serde_json::json!({
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                "device_code": code.device_code,
                "client_id": PHOTON_DEVICE_CLIENT_ID,
            }))
            .send()
            .await
            .map_err(unreachable)?;
        let status = response.status();
        // Photon's published OpenAPI also returns the token in the
        // `set-auth-token` header; eve reads only the body. The header is used
        // only when the body carries no token.
        let header_token = response
            .headers()
            .get("set-auth-token")
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let body: Value = response
            .text()
            .await
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or(Value::Null);
        if status.is_success() {
            let token: DeviceTokenPayload = parse(body, MISSING_ACCESS_TOKEN)?;
            if token.access_token.as_deref().is_some_and(str::is_empty)
                || token
                    .access_token_camel
                    .as_deref()
                    .is_some_and(str::is_empty)
            {
                return Err(SetupError::message(MISSING_ACCESS_TOKEN));
            }
            return token
                .access_token
                .or(token.access_token_camel)
                .or(header_token)
                .ok_or_else(|| SetupError::message(MISSING_ACCESS_TOKEN));
        }
        let status_code = error_field(&body);
        if status_code.as_deref() == Some("authorization_pending") {
            continue;
        }
        if status_code.as_deref() == Some("slow_down")
            || status == reqwest::StatusCode::TOO_MANY_REQUESTS
        {
            interval += Duration::from_secs(if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                10
            } else {
                5
            });
            continue;
        }
        return Err(SetupError::message(format!(
            "Photon device login failed: {}",
            status_code.unwrap_or_else(|| status_text(status))
        )));
    }
    Err(SetupError::message("Photon device login timed out."))
}

async fn create_project(api: &PhotonApi, token: &str, name: &str) -> SetupResult<String> {
    let response = api
        .client
        .post(api.dashboard("/api/projects"))
        .bearer_auth(token)
        .json(&serde_json::json!({
            "name": name,
            "location": "United States",
            "platforms": ["imessage"],
            "template": false,
            "observability": false,
        }))
        .send()
        .await
        .map_err(unreachable)?;
    let project: ProjectPayload = parse(
        json(response, "project creation").await?,
        "Photon did not return a project ID.",
    )?;
    if project.id.is_empty() {
        return Err(SetupError::message("Photon did not return a project ID."));
    }
    Ok(project.id)
}

async fn regenerate_secret(api: &PhotonApi, token: &str, project_id: &str) -> SetupResult<String> {
    let response = api
        .client
        .post(api.dashboard(&format!(
            "/api/projects/{}/regenerate-secret",
            urlencoding_segment(project_id)
        )))
        .bearer_auth(token)
        .header("content-type", "application/json")
        .body("{}")
        .send()
        .await
        .map_err(unreachable)?;
    let secret: ProjectSecretPayload = parse(
        json(response, "project credential provisioning").await?,
        "Photon did not return the new project secret.",
    )?;
    if secret.project_secret.is_empty() {
        return Err(SetupError::message(
            "Photon did not return the new project secret.",
        ));
    }
    Ok(secret.project_secret)
}

/// eve `registerUser`: registers the operator's phone number as a shared-pool
/// user and returns the number Photon assigned the agent.
async fn register_user(
    api: &PhotonApi,
    project_id: &str,
    project_secret: &str,
    phone_number: &str,
) -> SetupResult<String> {
    let response = api
        .client
        .post(api.spectrum(&format!(
            "/projects/{}/users/",
            urlencoding_segment(project_id)
        )))
        .basic_auth(project_id, Some(project_secret))
        .json(&serde_json::json!({ "type": "shared", "phoneNumber": phone_number }))
        .send()
        .await
        .map_err(unreachable)?;
    let registration: PhoneRegistrationPayload = parse(
        json(response, "phone registration").await?,
        "Photon returned an invalid phone registration response.",
    )?;
    if registration.data.assigned_phone_number.is_empty() {
        return Err(SetupError::message(
            "Photon returned an invalid phone registration response.",
        ));
    }
    Ok(registration.data.assigned_phone_number)
}

/// The least-loaded dedicated iMessage line, when the project has one
/// (eve `findDedicatedPhotonLine`): `GET /projects/{id}/lines/route`, where a
/// 404 means the project has none.
pub async fn find_dedicated_photon_line(
    api: &PhotonApi,
    project_id: &str,
    project_secret: &str,
) -> SetupResult<Option<String>> {
    let response = api
        .client
        .get(api.spectrum(&format!(
            "/projects/{}/lines/route",
            urlencoding_segment(project_id)
        )))
        .basic_auth(project_id, Some(project_secret))
        .header("content-type", "application/json")
        .send()
        .await
        .map_err(unreachable)?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    let line: DedicatedLinePayload = parse(
        json(response, "dedicated line lookup").await?,
        "Photon returned an invalid dedicated line response.",
    )?;
    if line.data.line.phone_number.is_empty() {
        return Err(SetupError::message(
            "Photon returned an invalid dedicated line response.",
        ));
    }
    Ok(Some(line.data.line.phone_number))
}

/// Validates existing Photon credentials and registers the agent's iMessage
/// user (eve `usePhotonProject`). A dedicated line (passed in, or found through
/// Photon) is used as is; otherwise the operator's number is registered on the
/// shared pool.
pub async fn use_photon_project(
    api: &PhotonApi,
    project_id: &str,
    project_secret: &str,
    dedicated_line: Option<&str>,
    phone_number: Option<&str>,
    signal: &Signal,
) -> SetupResult<PhotonManagedProject> {
    let project_id = project_id.trim();
    let project_secret = project_secret.trim();
    if project_id.is_empty() || project_secret.is_empty() {
        return Err(SetupError::message(
            "Photon project ID and project secret are required.",
        ));
    }
    signal.throw_if_aborted()?;
    let dedicated_line = match dedicated_line {
        Some(line) => Some(line.to_string()),
        None => find_dedicated_photon_line(api, project_id, project_secret).await?,
    };
    if let Some(line) = dedicated_line {
        return Ok(PhotonManagedProject::adopted(
            project_id,
            project_secret,
            Some(line),
        ));
    }
    let Some(phone_number) = phone_number else {
        return Err(SetupError::message(
            "Photon phone number is required for projects without a dedicated line.",
        ));
    };
    let phone_number = phone_number.trim();
    require_valid_phone_number(phone_number)?;
    signal.throw_if_aborted()?;
    let assigned = register_user(api, project_id, project_secret, phone_number).await?;
    Ok(PhotonManagedProject::adopted(
        project_id,
        project_secret,
        Some(assigned),
    ))
}

/// Authorizes Photon and creates an isolated iMessage project for one agent
/// (eve `provisionPhotonProject`). `on_authorization` receives the device
/// challenge to show the user; the project is deleted again if provisioning
/// fails after it was created.
pub async fn provision_photon_project(
    api: &PhotonApi,
    project_name: &str,
    phone_number: &str,
    on_authorization: &mut (dyn FnMut(PhotonDeviceAuthorization) + Send),
    signal: &Signal,
) -> SetupResult<PhotonManagedProject> {
    let phone_number = phone_number.trim();
    require_valid_phone_number(phone_number)?;
    signal.throw_if_aborted()?;
    let code = request_device_code(api).await?;
    on_authorization(code.authorization.clone());
    let token = poll_for_token(api, &code, signal).await?;
    let project_id = create_project(api, &token, project_name).await?;
    let mut project = PhotonManagedProject {
        project_id: project_id.clone(),
        project_secret: String::new(),
        assigned_phone_number: None,
        owner: Some((api.clone(), token.clone())),
    };
    let provisioned = async {
        let project_secret = regenerate_secret(api, &token, &project_id).await?;
        let assigned = register_user(api, &project_id, &project_secret, phone_number).await?;
        SetupResult::Ok((project_secret, assigned))
    }
    .await;
    match provisioned {
        Ok((project_secret, assigned)) => {
            project.project_secret = project_secret;
            project.assigned_phone_number = Some(assigned);
            Ok(project)
        }
        Err(error) => {
            let _ = project.cleanup().await;
            Err(error)
        }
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
    use std::sync::Mutex;

    use super::*;
    use wiremock::matchers::{body_json, header, method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    /// base64("project-id:project-secret").
    const PROJECT_AUTH: &str = "Basic cHJvamVjdC1pZDpwcm9qZWN0LXNlY3JldA==";

    /// The API at one mock server for both hosts, with the waits recorded
    /// instead of slept (eve's `delay: vi.fn(async () => {})`).
    fn api(server: &MockServer) -> (PhotonApi, Arc<Mutex<Vec<Duration>>>) {
        let waits = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&waits);
        let api =
            PhotonApi::new(&server.uri(), &server.uri()).with_delay(Arc::new(move |duration| {
                recorded.lock().expect("waits").push(duration);
                Box::pin(async {})
            }));
        (api, waits)
    }

    fn body(request: &Request) -> Value {
        serde_json::from_slice(&request.body).expect("json body")
    }

    async fn mount_device_code(server: &MockServer) {
        Mock::given(method("POST"))
            .and(path("/api/auth/device/code"))
            .and(body_json(serde_json::json!({
                "client_id": "photon-cli",
                "scope": "openid profile email",
            })))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "device_code": "device-code",
                "user_code": "ABCD-1234",
                "verification_uri_complete": "https://app.photon.codes/device?code=ABCD-1234",
                "expires_in": 600,
                "interval": 1,
            })))
            .expect(1)
            .mount(server)
            .await;
    }

    async fn mount_project_and_secret(server: &MockServer) {
        Mock::given(method("POST"))
            .and(path("/api/projects"))
            .and(header("authorization", "Bearer dashboard-token"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(serde_json::json!({ "id": "project-id" })),
            )
            .expect(1)
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/projects/project-id/regenerate-secret"))
            .and(header("authorization", "Bearer dashboard-token"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "projectSecret": "project-secret" })),
            )
            .expect(1)
            .mount(server)
            .await;
    }

    fn assigned_number() -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "succeed": true,
            "data": { "assignedPhoneNumber": "+15550000000" },
        }))
    }

    #[tokio::test]
    async fn authorizes_and_creates_a_dedicated_project_with_an_operator() {
        let server = MockServer::start().await;
        mount_device_code(&server).await;
        Mock::given(method("POST"))
            .and(path("/api/auth/device/token"))
            .and(body_json(serde_json::json!({
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                "device_code": "device-code",
                "client_id": "photon-cli",
            })))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "access_token": "dashboard-token" })),
            )
            .expect(1)
            .mount(&server)
            .await;
        mount_project_and_secret(&server).await;
        Mock::given(method("POST"))
            .and(path("/projects/project-id/users/"))
            .and(header("authorization", PROJECT_AUTH))
            .respond_with(assigned_number())
            .expect(1)
            .mount(&server)
            .await;
        let (api, waits) = api(&server);
        let mut authorizations = Vec::new();

        let project = provision_photon_project(
            &api,
            "eve \u{b7} demo",
            "+15551234567",
            &mut |authorization| authorizations.push(authorization),
            &Signal::none(),
        )
        .await
        .expect("provision");

        assert_eq!(project.project_id, "project-id");
        assert_eq!(project.project_secret, "project-secret");
        assert_eq!(
            project.assigned_phone_number.as_deref(),
            Some("+15550000000")
        );
        assert!(project.created());
        assert_eq!(
            authorizations,
            vec![PhotonDeviceAuthorization {
                user_code: "ABCD-1234".to_string(),
                verification_url: "https://app.photon.codes/device?code=ABCD-1234".to_string(),
            }]
        );
        assert_eq!(*waits.lock().expect("waits"), vec![Duration::from_secs(1)]);
        let requests = server.received_requests().await.expect("requests");
        let project_request = &requests[2];
        assert_eq!(body(project_request)["name"], "eve \u{b7} demo");
        assert_eq!(
            body(project_request)["platforms"],
            serde_json::json!(["imessage"])
        );
        let user_request = &requests[4];
        assert_eq!(body(user_request)["phoneNumber"], "+15551234567");
        assert_eq!(body(user_request)["type"], "shared");
    }

    #[tokio::test]
    async fn uses_an_existing_projects_dedicated_line_without_registering_the_operator() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/projects/project-id/lines/route"))
            .and(header("authorization", PROJECT_AUTH))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "succeed": true,
                "data": { "line": { "phoneNumber": "+15550000000" } },
            })))
            .expect(1)
            .mount(&server)
            .await;
        let (api, _) = api(&server);

        let project = use_photon_project(
            &api,
            "project-id",
            "project-secret",
            None,
            Some("+15551234567"),
            &Signal::none(),
        )
        .await
        .expect("adopt");

        assert_eq!(project.project_id, "project-id");
        assert_eq!(project.project_secret, "project-secret");
        assert_eq!(
            project.assigned_phone_number.as_deref(),
            Some("+15550000000")
        );
        assert_eq!(server.received_requests().await.expect("requests").len(), 1);
    }

    #[tokio::test]
    async fn registers_the_operator_on_an_existing_shared_project() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/projects/project-id/lines/route"))
            .respond_with(
                ResponseTemplate::new(404)
                    .set_body_json(serde_json::json!({ "message": "No dedicated line" })),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/projects/project-id/users/"))
            .and(header("authorization", PROJECT_AUTH))
            .and(body_json(serde_json::json!({
                "type": "shared",
                "phoneNumber": "+15551234567",
            })))
            .respond_with(assigned_number())
            .expect(1)
            .mount(&server)
            .await;
        let (api, _) = api(&server);

        let project = use_photon_project(
            &api,
            "project-id",
            "project-secret",
            None,
            Some("+15551234567"),
            &Signal::none(),
        )
        .await
        .expect("adopt");

        assert_eq!(
            project.assigned_phone_number.as_deref(),
            Some("+15550000000")
        );
        let requests = server.received_requests().await.expect("requests");
        assert_eq!(
            requests.last().expect("last").url.path(),
            "/projects/project-id/users/"
        );
    }

    #[tokio::test]
    async fn returns_no_dedicated_line_when_photon_reports_none() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/projects/project-id/lines/route"))
            .respond_with(ResponseTemplate::new(404).set_body_json(serde_json::json!({})))
            .mount(&server)
            .await;
        let (api, _) = api(&server);

        assert_eq!(
            find_dedicated_photon_line(&api, "project-id", "project-secret")
                .await
                .expect("lookup"),
            None
        );
    }

    #[test]
    fn validates_phone_number() {
        for (phone_number, expected) in [
            ("+15551234567", None),
            ("+442079460123", None),
            ("+1555123456", Some("exactly 10 digits")),
            ("+155512345678", Some("exactly 10 digits")),
            ("15551234567", Some("E.164")),
            ("+123456", Some("E.164")),
        ] {
            let result = validate_photon_phone_number(phone_number);
            match expected {
                None => assert_eq!(result, None, "{phone_number}"),
                Some(fragment) => assert!(
                    result
                        .as_deref()
                        .is_some_and(|text| text.contains(fragment)),
                    "{phone_number}: {result:?}"
                ),
            }
        }
    }

    #[tokio::test]
    async fn rejects_non_e164_phone_numbers_before_authorization() {
        let server = MockServer::start().await;
        let (api, _) = api(&server);
        let error = provision_photon_project(
            &api,
            "eve \u{b7} demo",
            "555-1234",
            &mut |_| {},
            &Signal::none(),
        )
        .await
        .expect_err("invalid number");
        assert!(error.to_string().contains("E.164"), "{error}");
        assert!(
            server
                .received_requests()
                .await
                .expect("requests")
                .is_empty()
        );
    }

    // adam-only cases below: eve's poll, cleanup and error paths, which eve's
    // suite does not exercise.

    #[tokio::test]
    async fn polls_through_pending_and_slow_down_and_backs_off() {
        let server = MockServer::start().await;
        mount_device_code(&server).await;
        let polls = Arc::new(Mutex::new(0_usize));
        let counter = Arc::clone(&polls);
        Mock::given(method("POST"))
            .and(path("/api/auth/device/token"))
            .respond_with(move |_: &Request| {
                let mut count = counter.lock().expect("polls");
                *count += 1;
                match *count {
                    1 => ResponseTemplate::new(400)
                        .set_body_json(serde_json::json!({ "error": "authorization_pending" })),
                    2 => ResponseTemplate::new(400)
                        .set_body_json(serde_json::json!({ "error": "slow_down" })),
                    3 => ResponseTemplate::new(429),
                    // Photon's OpenAPI: the token rides the `set-auth-token` header.
                    _ => ResponseTemplate::new(200)
                        .insert_header("set-auth-token", "dashboard-token")
                        .set_body_json(serde_json::json!({ "session": {}, "user": {} })),
                }
            })
            .mount(&server)
            .await;
        mount_project_and_secret(&server).await;
        Mock::given(method("POST"))
            .and(path("/projects/project-id/users/"))
            .respond_with(assigned_number())
            .mount(&server)
            .await;
        let (api, waits) = api(&server);

        provision_photon_project(&api, "p", "+15551234567", &mut |_| {}, &Signal::none())
            .await
            .expect("provision");

        assert_eq!(
            *waits.lock().expect("waits"),
            [1, 1, 6, 16].map(Duration::from_secs).to_vec()
        );
    }

    #[tokio::test]
    async fn a_denied_device_login_is_an_error() {
        let server = MockServer::start().await;
        mount_device_code(&server).await;
        Mock::given(method("POST"))
            .and(path("/api/auth/device/token"))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_json(serde_json::json!({ "error": "access_denied" })),
            )
            .mount(&server)
            .await;
        let (api, _) = api(&server);
        let error =
            provision_photon_project(&api, "p", "+15551234567", &mut |_| {}, &Signal::none())
                .await
                .expect_err("denied");
        assert_eq!(
            error.to_string(),
            "Photon device login failed: access_denied"
        );
    }

    #[tokio::test]
    async fn the_device_login_times_out_with_the_device_code() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/auth/device/code"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "device_code": "d",
                "user_code": "U",
                "verification_uri": "https://app.photon.codes/device",
                "expires_in": 10,
                "interval": 5,
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/api/auth/device/token"))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_json(serde_json::json!({ "error": "authorization_pending" })),
            )
            .expect(2)
            .mount(&server)
            .await;
        let (api, _) = api(&server);
        let error =
            provision_photon_project(&api, "p", "+15551234567", &mut |_| {}, &Signal::none())
                .await
                .expect_err("timed out");
        assert_eq!(error.to_string(), "Photon device login timed out.");
    }

    #[tokio::test]
    async fn a_failed_registration_deletes_the_created_project() {
        let server = MockServer::start().await;
        mount_device_code(&server).await;
        Mock::given(method("POST"))
            .and(path("/api/auth/device/token"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({ "accessToken": "dashboard-token" })),
            )
            .mount(&server)
            .await;
        mount_project_and_secret(&server).await;
        Mock::given(method("POST"))
            .and(path("/projects/project-id/users/"))
            .respond_with(
                ResponseTemplate::new(422).set_body_json(
                    serde_json::json!({ "succeed": false, "message": "bad number" }),
                ),
            )
            .mount(&server)
            .await;
        Mock::given(method("DELETE"))
            .and(path("/api/projects/project-id"))
            .and(header("authorization", "Bearer dashboard-token"))
            .respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;
        let (api, _) = api(&server);
        let error =
            provision_photon_project(&api, "p", "+15551234567", &mut |_| {}, &Signal::none())
                .await
                .expect_err("registration failed");
        assert_eq!(
            error.to_string(),
            "Photon phone registration failed: bad number"
        );
    }

    #[tokio::test]
    async fn a_dedicated_line_lookup_error_is_reported() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/projects/project-id/lines/route"))
            .respond_with(
                ResponseTemplate::new(401).set_body_json(
                    serde_json::json!({ "succeed": false, "message": "Unauthorized" }),
                ),
            )
            .mount(&server)
            .await;
        let (api, _) = api(&server);
        let error = find_dedicated_photon_line(&api, "project-id", "project-secret")
            .await
            .expect_err("unauthorized");
        assert_eq!(
            error.to_string(),
            "Photon dedicated line lookup failed: Unauthorized"
        );
    }

    #[tokio::test]
    async fn adopting_an_existing_project_never_deletes_it() {
        let server = MockServer::start().await;
        let (api, _) = api(&server);
        let project =
            use_photon_project(&api, "p", "s", Some("+15551234567"), None, &Signal::none())
                .await
                .expect("adopt");
        assert!(!project.created());
        assert_eq!(
            project.assigned_phone_number.as_deref(),
            Some("+15551234567")
        );
        project.cleanup().await.expect("cleanup is a no-op");
        assert!(
            server
                .received_requests()
                .await
                .expect("requests")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn adopting_needs_credentials_and_a_valid_number() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        let (api, _) = api(&server);
        let missing = use_photon_project(&api, " ", "s", None, None, &Signal::none())
            .await
            .expect_err("credentials");
        assert!(
            missing
                .to_string()
                .contains("project ID and project secret")
        );
        let no_number = use_photon_project(&api, "p", "s", None, None, &Signal::none())
            .await
            .expect_err("needs a number");
        assert!(no_number.to_string().contains("phone number is required"));
        let invalid = use_photon_project(&api, "p", "s", None, Some("5551234567"), &Signal::none())
            .await
            .expect_err("invalid number");
        assert!(
            invalid
                .to_string()
                .starts_with("Photon phone number is invalid.")
        );
    }

    #[test]
    fn the_dashboard_url_names_the_project() {
        assert_eq!(
            photon_dashboard_url("p1"),
            "https://app.photon.codes/dashboard/p1"
        );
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
}
