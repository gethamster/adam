//! Native Content-template HTTP scenarios derived from all changed Chat #949 tests.
use crate::{TwilioApiOptions, TwilioCredentials, TwilioSendTemplateInput, send_twilio_template};
use serde_json::json;
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{method, path},
};

fn credentials() -> TwilioCredentials {
    TwilioCredentials {
        account_sid: Some("AC123".into()),
        auth_token: Some("test-auth-token".into()),
    }
}

#[tokio::test]
async fn template_routes_and_callbacks_preserve_object_serialized_and_omitted_variables() {
    for (from, service, variables, expected_variables) in [
        (
            Some("whatsapp:+15550000001"),
            None,
            Some(json!({"1":"Tomorrow at 2pm"})),
            Some("{\"1\":\"Tomorrow at 2pm\"}"),
        ),
        (None, Some("MG123"), None, None),
        (
            Some("+15550000001"),
            None,
            Some(json!("{ \"1\" : \"already json\" }")),
            Some("{ \"1\" : \"already json\" }"),
        ),
    ] {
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
        let response = send_twilio_template(TwilioSendTemplateInput {
            credentials: Some(&credentials),
            api: &api,
            content_sid: " HX123 ",
            content_variables: variables.as_ref(),
            from,
            messaging_service_sid: service,
            to: "whatsapp:+15550000002",
            status_callback_url: Some("https://example.com/status"),
        })
        .await
        .unwrap();
        assert!(response.is_ok());
        assert_eq!(response.body()["sid"], "SM123");
        let requests = server.received_requests().await.unwrap();
        let fields: std::collections::BTreeMap<_, _> =
            url::form_urlencoded::parse(&requests[0].body)
                .into_owned()
                .collect();
        assert_eq!(fields["ContentSid"], "HX123");
        assert_eq!(fields["To"], "whatsapp:+15550000002");
        assert_eq!(fields["StatusCallback"], "https://example.com/status");
        assert_eq!(fields.get("From").map(String::as_str), from);
        assert_eq!(
            fields.get("MessagingServiceSid").map(String::as_str),
            service
        );
        assert_eq!(
            fields.get("ContentVariables").map(String::as_str),
            expected_variables
        );
        assert!(!fields.contains_key("Body"));
    }
}

#[tokio::test]
async fn malformed_template_inputs_fail_before_any_credential_resolution_or_http() {
    let server = MockServer::start().await;
    let api = TwilioApiOptions {
        api_base_url: Some(server.uri()),
        ..Default::default()
    };
    for (sid, variables) in [
        ("", None),
        ("   ", None),
        ("SM123", None),
        ("HX123", Some(json!(""))),
        ("HX123", Some(json!("{1:'x'}"))),
        ("HX123", Some(json!("[\"x\"]"))),
        ("HX123", Some(json!("null"))),
        ("HX123", Some(json!([]))),
    ] {
        assert!(
            send_twilio_template(TwilioSendTemplateInput {
                credentials: None,
                api: &api,
                content_sid: sid,
                content_variables: variables.as_ref(),
                from: Some("+15550000001"),
                messaging_service_sid: None,
                to: "+15550000002",
                status_callback_url: None,
            })
            .await
            .is_err()
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn template_delivery_errors_are_not_reported_as_success_or_reflected_in_errors() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/2010-04-01/Accounts/AC123/Messages.json"))
        .respond_with(
            ResponseTemplate::new(403)
                .set_body_json(json!({"sid":"SMprivate","message":"private provider body"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let api = TwilioApiOptions {
        api_base_url: Some(server.uri()),
        ..Default::default()
    };
    let credentials = credentials();
    let result = send_twilio_template(TwilioSendTemplateInput {
        credentials: Some(&credentials),
        api: &api,
        content_sid: "HX123",
        content_variables: None,
        from: Some("+15550000001"),
        messaging_service_sid: None,
        to: "+15550000002",
        status_callback_url: None,
    })
    .await;
    assert!(
        result.is_err(),
        "a failed high-level template send must return an error"
    );
    let error = result.err().unwrap().to_string();
    assert!(error.contains("403"));
    assert!(!error.contains("private") && !error.contains("SMprivate"));
}

#[test]
fn external_template_taps_remain_raw_for_native_host_hooks_without_implicit_authority() {
    for body in ["Yes", ""] {
        let params = crate::TwilioParams::from_pairs([
            ("From".into(), "whatsapp:+15550000001".into()),
            ("To".into(), "whatsapp:+15550000002".into()),
            ("Body".into(), body.into()),
            ("ButtonPayload".into(), "external-template-action".into()),
            ("ButtonText".into(), "Yes".into()),
        ]);
        let message = crate::parse_twilio_text_message(&params).unwrap();
        assert_eq!(message.body, body);
        assert_eq!(
            message.raw.get("ButtonPayload"),
            Some("external-template-action")
        );
        assert_eq!(message.raw.get("ButtonText"), Some("Yes"));
    }
}
