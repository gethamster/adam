//! Content templates and Messaging v3 typing indicators (`vercel/chat#949`, `#918`).
use adam_protocol::JsonValue;
use serde_json::json;

use crate::{
    BoxError, TwilioApiOptions, TwilioApiResponse, TwilioCredentials, TwilioFormValue,
    call_twilio_api, resolve_twilio_account_sid, twilio_form_body,
};

/// Provider-specific typing targets. WhatsApp also marks the referenced message read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TwilioTypingIndicator {
    WhatsApp { message_id: String },
    Rcs { from: String, to: String },
}

pub struct TwilioTypingIndicatorInput<'a> {
    pub credentials: Option<&'a TwilioCredentials>,
    pub api: &'a TwilioApiOptions,
    pub messaging_api_url: Option<&'a str>,
    pub indicator: TwilioTypingIndicator,
}

/// Sends JSON to Twilio Messaging v3. Ordinary SMS conversations have no typing capability;
/// callers choose a WhatsApp message target or an RCS sender/recipient explicitly.
pub async fn send_twilio_typing_indicator(
    input: TwilioTypingIndicatorInput<'_>,
) -> Result<JsonValue, BoxError> {
    let body = match input.indicator {
        TwilioTypingIndicator::WhatsApp { message_id }
            if !message_id.is_empty() && !message_id.starts_with("action:") =>
        {
            json!({"channel":"WHATSAPP","messageId":message_id})
        }
        TwilioTypingIndicator::Rcs { from, to } if !from.is_empty() && !to.is_empty() => {
            json!({"channel":"RCS","event":"START","from":from,"to":to})
        }
        _ => return Err(
            "Twilio typing indicator needs a valid inbound message or RCS sender and recipient."
                .into(),
        ),
    };
    let account =
        resolve_twilio_account_sid(input.credentials.and_then(|c| c.account_sid.as_ref())).await?;
    let token = crate::verify::resolve_twilio_auth_token(
        input.credentials.and_then(|c| c.auth_token.as_ref()),
    )
    .await?;
    let base = input
        .messaging_api_url
        .or(input.api.api_base_url.as_deref())
        .unwrap_or("https://messaging.twilio.com");
    let client = match &input.api.http_client {
        Some(client) => client.clone(),
        None => reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()?,
    };
    let mut response = client
        .post(format!(
            "{}/v3/Indicators/Typing.json",
            base.trim_end_matches('/')
        ))
        .timeout(std::time::Duration::from_secs(5))
        .basic_auth(account, Some(token))
        .json(&body)
        .send()
        .await?;
    let status = response.status();
    const MAX_TYPING_RESPONSE_BYTES: usize = 64 * 1024;
    if response
        .content_length()
        .is_some_and(|size| size > MAX_TYPING_RESPONSE_BYTES as u64)
    {
        return Err("Twilio typing response exceeds size limit".into());
    }
    let read_body = async {
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| "Twilio typing response failed")?
        {
            if chunk.len() > MAX_TYPING_RESPONSE_BYTES.saturating_sub(bytes.len()) {
                return Err("Twilio typing response exceeds size limit");
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    };
    let bytes = tokio::time::timeout(std::time::Duration::from_secs(5), read_body)
        .await
        .map_err(|_| "Twilio typing response timed out")??;
    let result: JsonValue =
        serde_json::from_slice(&bytes).map_err(|_| "Twilio typing response is not valid JSON")?;
    if !status.is_success() || !result.is_object() || result["success"] == false {
        let code = result["code"]
            .as_i64()
            .map(|code| format!(" ({code})"))
            .unwrap_or_default();
        let message = result["message"]
            .as_str()
            .unwrap_or("Twilio typing indicator failed");
        return Err(format!(
            "Twilio typing indicator failed: HTTP {}{code}: {message}",
            status.as_u16()
        )
        .into());
    }
    Ok(result)
}

pub struct TwilioSendTemplateInput<'a> {
    pub credentials: Option<&'a TwilioCredentials>,
    pub api: &'a TwilioApiOptions,
    pub content_sid: &'a str,
    /// An object, or an already serialized JSON object string.
    pub content_variables: Option<&'a JsonValue>,
    pub from: Option<&'a str>,
    pub messaging_service_sid: Option<&'a str>,
    pub to: &'a str,
    pub status_callback_url: Option<&'a str>,
}

/// Sends an already approved Content API template without a plain-text Body field.
/// A provider HTTP rejection returns an error without reflecting the provider's body.
pub async fn send_twilio_template(
    input: TwilioSendTemplateInput<'_>,
) -> Result<TwilioApiResponse, BoxError> {
    let sid = input.content_sid.trim();
    if !sid.starts_with("HX")
        || sid.len() == 2
        || input.to.is_empty()
        || input.from.is_none() && input.messaging_service_sid.is_none()
    {
        return Err("Twilio template requires a Content SID starting with HX, a recipient, and a sender or Messaging Service.".into());
    }
    let variables = match input.content_variables {
        None => None,
        Some(JsonValue::Object(value)) => Some(serde_json::to_string(value)?),
        Some(JsonValue::String(value))
            if serde_json::from_str::<JsonValue>(value).is_ok_and(|v| v.is_object()) =>
        {
            Some(value.clone())
        }
        Some(_) => {
            return Err(
                "Twilio contentVariables must be an object or a JSON object string.".into(),
            );
        }
    };
    let account =
        resolve_twilio_account_sid(input.credentials.and_then(|c| c.account_sid.as_ref())).await?;
    let body = twilio_form_body([
        ("ContentSid", Some(TwilioFormValue::Text(sid.into()))),
        ("ContentVariables", variables.map(TwilioFormValue::Text)),
        ("From", input.from.map(|s| TwilioFormValue::Text(s.into()))),
        (
            "MessagingServiceSid",
            input
                .messaging_service_sid
                .map(|s| TwilioFormValue::Text(s.into())),
        ),
        ("To", Some(TwilioFormValue::Text(input.to.into()))),
        (
            "StatusCallback",
            input
                .status_callback_url
                .map(|s| TwilioFormValue::Text(s.into())),
        ),
    ]);
    let response = call_twilio_api(
        input.credentials,
        input.api,
        &format!(
            "/2010-04-01/Accounts/{}/Messages.json",
            url::form_urlencoded::byte_serialize(account.as_bytes()).collect::<String>()
        ),
        &body,
    )
    .await?;
    if let Some(status) = response.status() {
        return Err(format!("Twilio template send failed: HTTP {status}").into());
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::{
        Mock, MockServer, ResponseTemplate,
        matchers::{body_json, header, method, path},
    };

    fn credentials() -> TwilioCredentials {
        TwilioCredentials {
            account_sid: Some("AC123".into()),
            auth_token: Some("test-auth-token".into()),
        }
    }

    #[tokio::test]
    async fn whatsapp_and_rcs_typing_use_json_and_authenticated_messaging_v3_endpoint() {
        let server = MockServer::start().await;
        for body in [
            json!({"channel":"WHATSAPP","messageId":"SM123"}),
            json!({"channel":"RCS","event":"START","from":"rcs:bot","to":"rcs:+15551234"}),
        ] {
            Mock::given(method("POST"))
                .and(path("/v3/Indicators/Typing.json"))
                .and(body_json(body))
                .and(header("content-type", "application/json"))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({"success":true})))
                .expect(1)
                .mount(&server)
                .await;
        }
        let api = TwilioApiOptions {
            api_base_url: Some(server.uri()),
            ..Default::default()
        };
        let credentials = credentials();
        for indicator in [
            TwilioTypingIndicator::WhatsApp {
                message_id: "SM123".into(),
            },
            TwilioTypingIndicator::Rcs {
                from: "rcs:bot".into(),
                to: "rcs:+15551234".into(),
            },
        ] {
            assert_eq!(
                send_twilio_typing_indicator(TwilioTypingIndicatorInput {
                    credentials: Some(&credentials),
                    api: &api,
                    messaging_api_url: None,
                    indicator
                })
                .await
                .unwrap()["success"],
                true
            );
        }
    }

    #[tokio::test]
    async fn content_templates_encode_variables_without_a_body_and_reject_invalid_variables_before_network()
     {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/2010-04-01/Accounts/AC123/Messages.json"))
            .respond_with(ResponseTemplate::new(201).set_body_json(json!({"sid":"SM123"})))
            .expect(1)
            .mount(&server)
            .await;
        let api = TwilioApiOptions {
            api_base_url: Some(server.uri()),
            ..Default::default()
        };
        let credentials = credentials();
        let vars = json!({"1":"tomorrow"});
        let input = |variables| TwilioSendTemplateInput {
            credentials: Some(&credentials),
            api: &api,
            content_sid: "HX123",
            content_variables: variables,
            from: Some("whatsapp:+15550000"),
            messaging_service_sid: None,
            to: "whatsapp:+15551234",
            status_callback_url: None,
        };
        assert!(
            send_twilio_template(input(Some(&vars)))
                .await
                .unwrap()
                .is_ok()
        );
        assert!(send_twilio_template(input(Some(&json!([])))).await.is_err());
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let fields: std::collections::BTreeMap<_, _> =
            url::form_urlencoded::parse(&requests[0].body)
                .into_owned()
                .collect();
        assert_eq!(fields["ContentSid"], "HX123");
        assert_eq!(fields["ContentVariables"], "{\"1\":\"tomorrow\"}");
        assert!(!fields.contains_key("Body"));
    }
}
