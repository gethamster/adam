//! `api.ts`: the Twilio REST API wrapper (Basic auth, form-encoded bodies, non-throwing HTTP
//! error handling).
//!
//! eve delegates the low-level HTTP call to the un-vendored `@chat-adapter/twilio` package
//! (`callTwilioApi`, `encodeTwilioForm`, `resolveTwilioCredential`). adam reimplements the same
//! observable behavior directly against `reqwest` since that package's source is not available;
//! `api.test.ts`'s request-shape assertions (Basic auth header, form body fields, path, and the
//! non-throwing `{ ok: false, status, body }` shape for non-2xx responses) are transliterated as
//! `wiremock`-backed tests below and pin the wire behavior exactly.

use std::collections::BTreeMap;

use adam_protocol::JsonValue;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use http::header::{AUTHORIZATION, CONTENT_TYPE};

use crate::BoxError;
use crate::verify::{TwilioAuthToken, resolve_twilio_credential};

/// Default Twilio REST API origin.
pub const DEFAULT_TWILIO_API_BASE_URL: &str = "https://api.twilio.com";

/// Twilio Account SID, materialized directly or from an async secret provider.
pub type TwilioAccountSid = crate::verify::TwilioCredential;

/// Resolves a Twilio Account SID, falling back to `TWILIO_ACCOUNT_SID`.
pub async fn resolve_twilio_account_sid(
    account_sid: Option<&TwilioAccountSid>,
) -> Result<String, BoxError> {
    resolve_twilio_credential(account_sid, "TWILIO_ACCOUNT_SID").await
}

/// Credentials used for Twilio REST API calls and webhook verification.
#[derive(Clone, Default)]
pub struct TwilioCredentials {
    pub account_sid: Option<TwilioAccountSid>,
    pub auth_token: Option<TwilioAuthToken>,
}

/// Shared Twilio REST API options.
#[derive(Clone, Default)]
pub struct TwilioApiOptions {
    /// Overrides `https://api.twilio.com`. Point this at a `wiremock` server in tests.
    pub api_base_url: Option<String>,
    /// Overrides the default `reqwest::Client` used for outbound calls.
    pub http_client: Option<reqwest::Client>,
}

/// A single Twilio REST API form field value.
#[derive(Clone, Debug, PartialEq)]
pub enum TwilioFormValue {
    Text(String),
    Number(f64),
    Bool(bool),
}

impl TwilioFormValue {
    fn to_form_text(&self) -> String {
        match self {
            TwilioFormValue::Text(value) => value.clone(),
            TwilioFormValue::Number(value) => {
                if value.fract() == 0.0 && value.abs() < 1e15 {
                    format!("{value:.0}")
                } else {
                    value.to_string()
                }
            }
            TwilioFormValue::Bool(value) => value.to_string(),
        }
    }
}

impl From<&str> for TwilioFormValue {
    fn from(value: &str) -> Self {
        TwilioFormValue::Text(value.to_string())
    }
}
impl From<String> for TwilioFormValue {
    fn from(value: String) -> Self {
        TwilioFormValue::Text(value)
    }
}
impl From<bool> for TwilioFormValue {
    fn from(value: bool) -> Self {
        TwilioFormValue::Bool(value)
    }
}
impl From<f64> for TwilioFormValue {
    fn from(value: f64) -> Self {
        TwilioFormValue::Number(value)
    }
}

/// Raw Twilio REST API form body: `None` values are omitted (eve's `encodeTwilioForm` drops
/// `undefined`/`null` fields).
pub type TwilioFormBody = BTreeMap<String, Option<TwilioFormValue>>;

/// Builds a `TwilioFormBody` from `(name, value)` pairs, skipping `None` values.
pub fn twilio_form_body(
    fields: impl IntoIterator<Item = (&'static str, Option<TwilioFormValue>)>,
) -> TwilioFormBody {
    fields
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}

fn encode_twilio_form(body: &TwilioFormBody) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in body {
        if let Some(value) = value {
            serializer.append_pair(key, &value.to_form_text());
        }
    }
    serializer.finish()
}

/// Result of a Twilio REST API call. Non-2xx Twilio responses surface as `NotOk` rather than an
/// `Err` (eve's `preserveTwilioApiResponse`); only network-level failures are `Err`.
#[derive(Clone, Debug, PartialEq)]
pub enum TwilioApiResponse {
    Ok { body: JsonValue },
    NotOk { status: u16, body: JsonValue },
}

impl TwilioApiResponse {
    pub fn is_ok(&self) -> bool {
        matches!(self, TwilioApiResponse::Ok { .. })
    }
    pub fn body(&self) -> &JsonValue {
        match self {
            TwilioApiResponse::Ok { body } | TwilioApiResponse::NotOk { body, .. } => body,
        }
    }
    pub fn status(&self) -> Option<u16> {
        match self {
            TwilioApiResponse::NotOk { status, .. } => Some(*status),
            TwilioApiResponse::Ok { .. } => None,
        }
    }
}

async fn resolve_credentials(
    credentials: Option<&TwilioCredentials>,
) -> Result<(String, String), BoxError> {
    let account_sid =
        resolve_twilio_account_sid(credentials.and_then(|c| c.account_sid.as_ref())).await?;
    let auth_token =
        crate::verify::resolve_twilio_auth_token(credentials.and_then(|c| c.auth_token.as_ref()))
            .await?;
    Ok((account_sid, auth_token))
}

/// Calls Twilio's REST API with Basic auth and a form-encoded body.
pub async fn call_twilio_api(
    credentials: Option<&TwilioCredentials>,
    api: &TwilioApiOptions,
    path: &str,
    body: &TwilioFormBody,
) -> Result<TwilioApiResponse, BoxError> {
    let (account_sid, auth_token) = resolve_credentials(credentials).await?;
    let base = api
        .api_base_url
        .as_deref()
        .unwrap_or(DEFAULT_TWILIO_API_BASE_URL);
    let url = format!("{}{path}", base.trim_end_matches('/'));
    let authorization = format!(
        "Basic {}",
        BASE64.encode(format!("{account_sid}:{auth_token}"))
    );
    let client = api.http_client.clone().unwrap_or_default();

    let response = client
        .post(&url)
        .header(AUTHORIZATION, authorization)
        .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(encode_twilio_form(body))
        .send()
        .await?;
    let status = response.status();
    let bytes = response.bytes().await?;
    let parsed: JsonValue = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| JsonValue::String(String::from_utf8_lossy(&bytes).into_owned()));

    if status.is_success() {
        Ok(TwilioApiResponse::Ok { body: parsed })
    } else {
        Ok(TwilioApiResponse::NotOk {
            status: status.as_u16(),
            body: parsed,
        })
    }
}

/// Parameters for creating an outbound Twilio message.
pub struct TwilioSendMessageInput<'a> {
    pub credentials: Option<&'a TwilioCredentials>,
    pub api: &'a TwilioApiOptions,
    pub to: &'a str,
    pub body: &'a str,
    pub from: Option<&'a str>,
    pub messaging_service_sid: Option<&'a str>,
    pub status_callback_url: Option<&'a str>,
}

/// Sends an outbound SMS/MMS-style message via Twilio's Messages resource.
pub async fn send_twilio_message(
    input: TwilioSendMessageInput<'_>,
) -> Result<TwilioApiResponse, BoxError> {
    if input.from.is_none() && input.messaging_service_sid.is_none() {
        return Err(
            "twilioChannel: sending a message requires from or messagingServiceSid.".into(),
        );
    }
    let account_sid =
        resolve_twilio_account_sid(input.credentials.and_then(|c| c.account_sid.as_ref())).await?;
    let body = twilio_form_body([
        ("Body", Some(TwilioFormValue::Text(input.body.to_string()))),
        (
            "From",
            input.from.map(|v| TwilioFormValue::Text(v.to_string())),
        ),
        (
            "MessagingServiceSid",
            input
                .messaging_service_sid
                .map(|v| TwilioFormValue::Text(v.to_string())),
        ),
        (
            "StatusCallback",
            input
                .status_callback_url
                .map(|v| TwilioFormValue::Text(v.to_string())),
        ),
        ("To", Some(TwilioFormValue::Text(input.to.to_string()))),
    ]);
    call_twilio_api(
        input.credentials,
        input.api,
        &format!(
            "/2010-04-01/Accounts/{}/Messages.json",
            url::form_urlencoded::byte_serialize(account_sid.as_bytes()).collect::<String>()
        ),
        &body,
    )
    .await
}

/// Parameters for updating a live Twilio call with new TwiML.
pub struct TwilioUpdateCallInput<'a> {
    pub credentials: Option<&'a TwilioCredentials>,
    pub api: &'a TwilioApiOptions,
    pub call_sid: &'a str,
    pub twiml: &'a str,
}

/// Updates a live call by posting replacement TwiML to the Calls resource.
pub async fn update_twilio_call(
    input: TwilioUpdateCallInput<'_>,
) -> Result<TwilioApiResponse, BoxError> {
    let account_sid =
        resolve_twilio_account_sid(input.credentials.and_then(|c| c.account_sid.as_ref())).await?;
    let body = twilio_form_body([(
        "Twiml",
        Some(TwilioFormValue::Text(input.twiml.to_string())),
    )]);
    call_twilio_api(
        input.credentials,
        input.api,
        &format!(
            "/2010-04-01/Accounts/{}/Calls/{}.json",
            url::form_urlencoded::byte_serialize(account_sid.as_bytes()).collect::<String>(),
            url::form_urlencoded::byte_serialize(input.call_sid.as_bytes()).collect::<String>(),
        ),
        &body,
    )
    .await
}

/// Builds the Twilio channel-local continuation token (`<from>:<to>`). eve namespaces this with
/// the channel name before handing it to the runtime.
pub fn twilio_continuation_token(from: &str, to: Option<&str>) -> String {
    format!("{from}:{}", to.unwrap_or(""))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn credentials() -> TwilioCredentials {
        TwilioCredentials {
            account_sid: Some(TwilioAccountSid::Value("AC123".to_string())),
            auth_token: Some(TwilioAuthToken::Value("token".to_string())),
        }
    }

    #[tokio::test]
    async fn calls_twilio_with_basic_auth_and_form_encoded_body_fields() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/2010-04-01/Accounts/AC123/Messages.json"))
            .and(header(
                "authorization",
                format!("Basic {}", BASE64.encode("AC123:token")).as_str(),
            ))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"sid": "SM123", "ok": true})),
            )
            .expect(1)
            .mount(&server)
            .await;

        let api = TwilioApiOptions {
            api_base_url: Some(server.uri()),
            http_client: None,
        };
        let body = twilio_form_body([
            ("Body", Some(TwilioFormValue::Text("hello".to_string()))),
            ("Optional", None),
            (
                "To",
                Some(TwilioFormValue::Text("+15551234567".to_string())),
            ),
        ]);
        let result = call_twilio_api(
            Some(&credentials()),
            &api,
            "/2010-04-01/Accounts/AC123/Messages.json",
            &body,
        )
        .await
        .unwrap();

        assert!(result.is_ok());
        let request = &server.received_requests().await.unwrap()[0];
        let received_body = String::from_utf8(request.body.clone()).unwrap();
        let decoded: BTreeMap<String, String> =
            url::form_urlencoded::parse(received_body.as_bytes())
                .into_owned()
                .collect();
        assert_eq!(decoded.get("Body").unwrap(), "hello");
        assert_eq!(decoded.get("To").unwrap(), "+15551234567");
        assert!(!decoded.contains_key("Optional"));
    }

    #[tokio::test]
    async fn returns_non_ok_responses_instead_of_throwing_on_twilio_http_errors() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_json(json!({"code": 20_001, "message": "bad request"})),
            )
            .mount(&server)
            .await;

        let api = TwilioApiOptions {
            api_base_url: Some(server.uri()),
            http_client: None,
        };
        let body = twilio_form_body([("Body", Some(TwilioFormValue::Text("hello".to_string())))]);
        let result = call_twilio_api(
            Some(&credentials()),
            &api,
            "/2010-04-01/Accounts/AC123/Messages.json",
            &body,
        )
        .await
        .unwrap();

        assert_eq!(
            result,
            TwilioApiResponse::NotOk {
                status: 400,
                body: json!({"code": 20_001, "message": "bad request"}),
            }
        );
    }

    #[tokio::test]
    async fn send_twilio_message_posts_to_messages_resource_with_normal_defaults() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/2010-04-01/Accounts/AC123/Messages.json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"sid": "SM999"})))
            .mount(&server)
            .await;

        let api = TwilioApiOptions {
            api_base_url: Some(server.uri()),
            http_client: None,
        };
        send_twilio_message(TwilioSendMessageInput {
            credentials: Some(&credentials()),
            api: &api,
            to: "+15551234567",
            body: "reply",
            from: Some("+15557654321"),
            messaging_service_sid: None,
            status_callback_url: None,
        })
        .await
        .unwrap();

        let request = &server.received_requests().await.unwrap()[0];
        let decoded: BTreeMap<String, String> = url::form_urlencoded::parse(&request.body)
            .into_owned()
            .collect();
        assert_eq!(decoded.get("Body").unwrap(), "reply");
        assert_eq!(decoded.get("From").unwrap(), "+15557654321");
        assert_eq!(decoded.get("To").unwrap(), "+15551234567");
    }

    #[tokio::test]
    async fn send_twilio_message_supports_messaging_service_sid_instead_of_from() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"sid": "SM999"})))
            .mount(&server)
            .await;

        let api = TwilioApiOptions {
            api_base_url: Some(server.uri()),
            http_client: None,
        };
        send_twilio_message(TwilioSendMessageInput {
            credentials: Some(&credentials()),
            api: &api,
            to: "+15551234567",
            body: "reply",
            from: None,
            messaging_service_sid: Some("MG123"),
            status_callback_url: None,
        })
        .await
        .unwrap();

        let request = &server.received_requests().await.unwrap()[0];
        let decoded: BTreeMap<String, String> = url::form_urlencoded::parse(&request.body)
            .into_owned()
            .collect();
        assert_eq!(decoded.get("MessagingServiceSid").unwrap(), "MG123");
        assert_eq!(decoded.get("To").unwrap(), "+15551234567");
        assert!(!decoded.contains_key("From"));
    }

    #[tokio::test]
    async fn update_twilio_call_posts_replacement_twiml_to_calls_resource() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/2010-04-01/Accounts/AC123/Calls/CA123.json"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({"sid": "CA123"})))
            .mount(&server)
            .await;

        let api = TwilioApiOptions {
            api_base_url: Some(server.uri()),
            http_client: None,
        };
        update_twilio_call(TwilioUpdateCallInput {
            credentials: Some(&credentials()),
            api: &api,
            call_sid: "CA123",
            twiml: "<Response><Say>Hello</Say></Response>",
        })
        .await
        .unwrap();

        let request = &server.received_requests().await.unwrap()[0];
        let decoded: BTreeMap<String, String> = url::form_urlencoded::parse(&request.body)
            .into_owned()
            .collect();
        assert_eq!(
            decoded.get("Twiml").unwrap(),
            "<Response><Say>Hello</Say></Response>"
        );
    }

    #[tokio::test]
    async fn send_twilio_message_errors_before_calling_fetch_when_no_sender_is_configured() {
        let server = MockServer::start().await;
        // No mock registered: any request would fail the test via wiremock's unmatched-request panic.
        let api = TwilioApiOptions {
            api_base_url: Some(server.uri()),
            http_client: None,
        };
        let error = send_twilio_message(TwilioSendMessageInput {
            credentials: Some(&credentials()),
            api: &api,
            to: "+15551234567",
            body: "reply",
            from: None,
            messaging_service_sid: None,
            status_callback_url: None,
        })
        .await
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("requires from or messagingServiceSid")
        );
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[test]
    fn twilio_continuation_token_joins_from_and_to() {
        assert_eq!(
            twilio_continuation_token("+15551234567", Some("+15557654321")),
            "+15551234567:+15557654321"
        );
        assert_eq!(
            twilio_continuation_token("+15551234567", None),
            "+15551234567:"
        );
    }
}
