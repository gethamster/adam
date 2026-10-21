// Authenticated cold hooks and warm state share the exact inbound SID; rejected webhooks
// must never gain a typing capability or resolve outbound credentials.
#[tokio::test]
async fn signed_text_hook_and_restored_context_type_only_after_admission() {
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"success":true})))
        .expect(2).mount(&server).await;
    let config = TwilioChannelConfig {
        api: TwilioApiOptions { api_base_url: Some(server.uri()), ..Default::default() },
        on_text: Some(Arc::new(|ctx, _message| Box::pin(async move {
            ctx.twilio.start_typing().await;
            Ok(Some(TwilioInboundResult::default()))
        }))),
        ..base_config("whatsapp:+15551234567")
    };
    let channel = twilio_channel(config.clone());
    let route = find_route(&channel, ChannelMethod::Post, "/eve/v1/twilio/messages");
    let runtime = Arc::new(FakeRuntime::default());
    let collector = WaitUntilCollector::default();
    let url = "https://example.com/eve/v1/twilio/messages";
    let pairs = [("Body","hello"),("From","whatsapp:+15551234567"),
        ("To","whatsapp:+15557654321"),("MessageSid","SMverified")];
    let unsigned = ChannelRequest::new(Method::POST, Url::parse(url).unwrap())
        .with_header("content-type", "application/x-www-form-urlencoded")
        .with_body(crate::inbound::TwilioParams::from_pairs(pairs.iter().map(|(k,v)| (k.to_string(),v.to_string()))).to_form_string().into_bytes());
    assert_eq!((route.handler)(unsigned, test_args(runtime.clone(), &collector)).await.unwrap().status, StatusCode::UNAUTHORIZED);
    let denied = signed_post(url, &[("Body","hello"),("From","whatsapp:+19999999999"),
        ("To","whatsapp:+15557654321"),("MessageSid","SMdenied")]);
    assert_eq!((route.handler)(denied, test_args(runtime.clone(), &collector)).await.unwrap().status, StatusCode::FORBIDDEN);
    collector.drain().await;
    assert!(server.received_requests().await.unwrap().is_empty());
    assert!(runtime.create_calls.lock().is_empty());
    assert_eq!((route.handler)(signed_post(url, &pairs), test_args(runtime.clone(), &collector)).await.unwrap().status, StatusCode::OK);
    collector.drain().await;
    let adapter = runtime.create_calls.lock()[0].adapter.clone();
    let shared = Arc::new(parking_lot::Mutex::new(adapter.state.unwrap()));
    // Reconstruct with the same function used by the native per-step context factory.
    let context = rebuild_twilio_context(&shared, &config).unwrap();
    context.twilio.start_typing().await;
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests {
        assert_eq!(request.body_json::<serde_json::Value>().unwrap(), serde_json::json!({"channel":"WHATSAPP","messageId":"SMverified"}));
    }
}
