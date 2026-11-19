//! Chat #918 trusted native typing target regressions.
use super::*;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn config(server: &MockServer) -> TwilioChannelConfig {
    TwilioChannelConfig {
        credentials: Some(TwilioCredentials {
            account_sid: Some("AC123".into()),
            auth_token: Some("token".into()),
        }),
        api: TwilioApiOptions {
            api_base_url: Some(server.uri()),
            ..Default::default()
        },
        messaging: Some(TwilioMessagingConfig {
            rcs_sender_id: Some("brand_agent".into()),
            ..Default::default()
        }),
        ..TwilioChannelConfig::new("*")
    }
}

fn restored(config: &TwilioChannelConfig, from: &str, to: &str, sid: Option<&str>) -> TwilioHandle {
    let state = Arc::new(parking_lot::Mutex::new(state_to_json(
        &TwilioChannelState {
            from: Some(from.into()),
            to: Some(to.into()),
            last_message_sid: sid.map(str::to_string),
            ..Default::default()
        },
    )));
    rebuild_twilio_context(&state, config).unwrap().twilio
}

#[tokio::test]
async fn recovered_whatsapp_target_uses_immutable_inbound_sid_and_does_not_block_on_failure() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v3/Indicators/Typing.json"))
        .respond_with(
            ResponseTemplate::new(400)
                .set_body_json(serde_json::json!({"message":"secret provider text"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let mut handle = restored(
        &config(&server),
        "whatsapp:+15550000002",
        "whatsapp:+15550000001",
        Some("SMinbound"),
    );
    handle.from = "whatsapp:+19999999999".into();
    handle.to = Some("whatsapp:+18888888888".into());
    handle.start_typing().await;
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests[0].body_json::<serde_json::Value>().unwrap(),
        serde_json::json!({"channel":"WHATSAPP","messageId":"SMinbound"})
    );
}

#[tokio::test]
async fn sms_proactive_and_synthetic_targets_never_send_or_resolve_credentials() {
    let server = MockServer::start().await;
    let mut config = config(&server);
    config.credentials = Some(TwilioCredentials {
        account_sid: Some(crate::api::TwilioAccountSid::Resolver(Arc::new(|| {
            Box::pin(async { panic!("no credential resolution for no-op") })
        }))),
        auth_token: None,
    });
    for (from, to, sid) in [
        ("+15550000002", "+15550000001", Some("SMsms")),
        ("+15550000002", "MG123", Some("SMsms")),
        ("whatsapp:+15550000002", "whatsapp:+15550000001", None),
        (
            "whatsapp:+15550000002",
            "whatsapp:+15550000001",
            Some("action:123"),
        ),
        ("whatsapp:+15550000002", "whatsapp:+15550000001", Some("")),
    ] {
        restored(&config, from, to, sid).start_typing().await;
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn rcs_typing_requires_transport_proof_and_resolves_native_sender() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"success":true})))
        .expect(2)
        .mount(&server)
        .await;
    let config = config(&server);
    restored(&config, "rcs:+15550000002", "rcs:direct_agent", None)
        .start_typing()
        .await;
    restored(&config, "rcs:+15550000002", "MG123", Some("SMinbound"))
        .start_typing()
        .await;
    let requests = server.received_requests().await.unwrap();
    let bodies: Vec<serde_json::Value> = requests.iter().map(|r| r.body_json().unwrap()).collect();
    assert_eq!(
        bodies,
        vec![
            serde_json::json!({"channel":"RCS","event":"START","from":"rcs:direct_agent","to":"rcs:+15550000002"}),
            serde_json::json!({"channel":"RCS","event":"START","from":"rcs:brand_agent","to":"rcs:+15550000002"})
        ]
    );
}

#[tokio::test]
async fn typing_provider_response_is_bounded_before_json_decode() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    for chunked in [false, true] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let body = serde_json::json!({"success":true,"padding":"x".repeat(70_000)}).to_string();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 8192];
            assert!(stream.read(&mut request).await.unwrap() > 0);
            let wire = if chunked {
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{body}\r\n0\r\n\r\n",
                    body.len()
                )
            } else {
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
            };
            // A bounded reader may disconnect while the provider is still sending.
            let _ = stream.write_all(wire.as_bytes()).await;
        });
        let credentials = TwilioCredentials {
            account_sid: Some("AC123".into()),
            auth_token: Some("token".into()),
        };
        let api = TwilioApiOptions {
            api_base_url: Some(format!("http://{address}")),
            ..Default::default()
        };
        let result = crate::send_twilio_typing_indicator(crate::TwilioTypingIndicatorInput {
            credentials: Some(&credentials),
            api: &api,
            messaging_api_url: None,
            indicator: crate::TwilioTypingIndicator::WhatsApp {
                message_id: "SM123".into(),
            },
        })
        .await;
        assert!(
            result.is_err(),
            "oversized provider response accepted (chunked={chunked})"
        );
        assert!(!result.unwrap_err().to_string().contains("padding"));
        task.await.unwrap();
    }
}

#[tokio::test]
async fn messaging_endpoint_override_wins_and_voice_recovery_cannot_type() {
    let general = MockServer::start().await;
    let messaging = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"success":true})))
        .expect(1)
        .mount(&messaging)
        .await;
    let mut config = config(&general);
    config.messaging.as_mut().unwrap().messaging_api_url = Some(messaging.uri());
    restored(
        &config,
        "whatsapp:+15550000002",
        "whatsapp:+15550000001",
        Some("SM123"),
    )
    .start_typing()
    .await;
    let voice = Arc::new(parking_lot::Mutex::new(state_to_json(
        &TwilioChannelState {
            from: Some("whatsapp:+15550000002".into()),
            to: Some("whatsapp:+15550000001".into()),
            last_message_sid: Some("SMold".into()),
            last_call_sid: Some("CAnew".into()),
            ..Default::default()
        },
    )));
    rebuild_twilio_context(&voice, &config)
        .unwrap()
        .twilio
        .start_typing()
        .await;
    assert!(general.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn unterminated_typing_body_has_a_total_deadline_and_static_failure() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buffer = [0; 8192];
        assert!(stream.read(&mut buffer).await.unwrap() > 0);
        stream.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/json\r\n\r\n1\r\n{\r\n").await.unwrap();
        std::future::pending::<()>().await;
    });
    let credentials = TwilioCredentials {
        account_sid: Some("AC123".into()),
        auth_token: Some("test-secret".into()),
    };
    let api = TwilioApiOptions {
        api_base_url: Some(format!("http://{address}")),
        ..Default::default()
    };
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(7),
        crate::send_twilio_typing_indicator(crate::TwilioTypingIndicatorInput {
            credentials: Some(&credentials),
            api: &api,
            messaging_api_url: None,
            indicator: crate::TwilioTypingIndicator::WhatsApp {
                message_id: "SM123".into(),
            },
        }),
    )
    .await
    .expect("typing request did not obey total deadline");
    let error = result.unwrap_err().to_string();
    assert!(
        error == "Twilio typing response failed" || error == "Twilio typing response timed out",
        "{error}"
    );
    assert!(!error.contains("test-secret"));
    task.abort();
}

#[tokio::test]
async fn active_delivery_updates_private_typing_snapshot_before_later_events() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"success":true})))
        .expect(1)
        .mount(&server)
        .await;
    let config = config(&server);
    let original = state_to_json(&TwilioChannelState {
        from: Some("whatsapp:+15550000002".into()),
        to: Some("whatsapp:+15550000001".into()),
        last_message_sid: Some("SMold".into()),
        ..Default::default()
    });
    let channel = twilio_channel(config.clone());
    let base = adam_channel::AdapterContext::new(
        original,
        adam_context::share(adam_context::ContextContainer::new()),
    );
    // Build before delivery, matching the framework's per-step context cache.
    let held = base
        .extension(|| rebuild_twilio_context(&base.state, &config))
        .unwrap();
    let payload: adam_protocol::DeliverPayload = serde_json::from_value(serde_json::json!({
        "message":"new inbound", "state":{"lastMessageSid":"SMnew","lastCallSid":null}
    }))
    .unwrap();
    let input = channel
        .adapter
        .behavior
        .deliver(&payload, &base)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(input.message, payload.message);
    held.twilio.start_typing().await;
    assert_eq!(
        server.received_requests().await.unwrap()[0]
            .body_json::<serde_json::Value>()
            .unwrap()["messageId"],
        "SMnew"
    );
    let voice: adam_protocol::DeliverPayload = serde_json::from_value(serde_json::json!({
        "message":"voice", "state":{"lastMessageSid":null,"lastCallSid":"CAnew"}
    }))
    .unwrap();
    channel
        .adapter
        .behavior
        .deliver(&voice, &base)
        .await
        .unwrap();
    held.twilio.start_typing().await;
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}
