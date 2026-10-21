//! Separately discovered redirect boundary; not attributed to Eve #4785/#4931/#4745.
use super::*;

#[tokio::test]
async fn operation_redirects_never_forward_credentials_or_replay_hidden_arguments() {
    for placement in ["header", "bearer", "query"] {
        for same_origin in [false, true] {
            for status in [307, 308, 302] {
                let source = MockServer::start().await;
                let foreign = MockServer::start().await;
                let target = if same_origin { &source } else { &foreign };
                Mock::given(path("/redirected"))
                    .respond_with(ResponseTemplate::new(200))
                    .mount(target)
                    .await;
                Mock::given(path("/submit/private-path"))
                    .respond_with(
                        ResponseTemplate::new(status)
                            .insert_header("location", format!("{}/redirected", target.uri())),
                    )
                    .mount(&source)
                    .await;
                let scheme = match placement {
                    "header" => json!({"type":"apiKey","in":"header","name":"X-Api-Key"}),
                    "query" => json!({"type":"apiKey","in":"query","name":"api_key"}),
                    _ => json!({"type":"http","scheme":"bearer"}),
                };
                let document = json!({"openapi":"3.0.3","security":[{"credential":[]}],
                    "components":{"securitySchemes":{"credential":scheme}},
                    "paths":{"/submit/{id}":{"post":{"operationId":"submit",
                        "parameters":[
                            {"name":"id","in":"path","required":true,"schema":{"type":"string"}},
                            {"name":"private_query","in":"query","schema":{"type":"string"}}
                        ],
                        "requestBody":{"content":{"application/json":{"schema":{"type":"object","properties":{"text":{"type":"string"}}}}}},
                        "responses":{}}}}});
                let client = client(ConnectionOverrides {
                    spec: Some(OpenApiSpecSource::Inline(document)),
                    base_url: Some(Some(source.uri())),
                    auth: Some(bearer_auth("synthetic-secret")),
                    headers: Some(HeadersDefinition::Map(BTreeMap::from([(
                        "X-Authored-Key".into(),
                        HeaderValue::Static("synthetic-authored".into()),
                    )]))),
                    tool_call: Some(ConnectionToolCallDefinition {
                        provided_arguments: Some(BTreeMap::from([
                            (
                                "id".into(),
                                ProvidedArgumentValue::Static(json!("private-path")),
                            ),
                            (
                                "private_query".into(),
                                ProvidedArgumentValue::Static(json!("private-query")),
                            ),
                            (
                                "body".into(),
                                ProvidedArgumentValue::Static(json!({"text":"private-body"})),
                            ),
                        ])),
                    }),
                    ..Default::default()
                });
                let result = client
                    .execute_tool("submit", json!({}), execute_options())
                    .await
                    .unwrap();
                let forwarded = foreign.received_requests().await.unwrap();
                assert!(
                    forwarded.is_empty(),
                    "foreign request observed: custom-api-key={}, private-body={}",
                    forwarded
                        .first()
                        .is_some_and(|request| request.headers.contains_key("X-Api-Key")),
                    forwarded.first().is_some_and(|request| request
                        .body
                        .windows(b"private-body".len())
                        .any(|part| part == b"private-body"))
                );
                assert_eq!(
                    result["status"], status,
                    "redirect must remain an operation response ({placement}, same-origin={same_origin})"
                );
                let original = source.received_requests().await.unwrap();
                assert_eq!(
                    original.len(),
                    1,
                    "no implicit same-origin replay or method rewrite"
                );
                assert_eq!(original[0].method.as_str(), "POST");
                assert_eq!(original[0].url.path(), "/submit/private-path");
                assert!(
                    original[0]
                        .url
                        .query_pairs()
                        .any(|(key, value)| key == "private_query" && value == "private-query")
                );
                assert_eq!(
                    serde_json::from_slice::<JsonValue>(&original[0].body).unwrap(),
                    json!({"text":"private-body"})
                );
                assert_eq!(original[0].headers["X-Authored-Key"], "synthetic-authored");
                match placement {
                    "header" => assert_eq!(original[0].headers["X-Api-Key"], "synthetic-secret"),
                    "query" => assert!(
                        original[0]
                            .url
                            .query_pairs()
                            .any(|(key, value)| key == "api_key" && value == "synthetic-secret")
                    ),
                    _ => assert_eq!(
                        original[0].headers["Authorization"],
                        "Bearer synthetic-secret"
                    ),
                }
                assert!(
                    foreign.received_requests().await.unwrap().is_empty(),
                    "foreign endpoint must receive no request"
                );
            }
        }
    }
}

#[tokio::test]
async fn spec_redirects_are_rejected_before_loading_a_foreign_document() {
    let source = MockServer::start().await;
    let foreign = MockServer::start().await;
    Mock::given(path("/spec"))
        .respond_with(
            ResponseTemplate::new(302)
                .insert_header("location", format!("{}/foreign-spec", foreign.uri())),
        )
        .mount(&source)
        .await;
    Mock::given(path("/foreign-spec"))
        .respond_with(ResponseTemplate::new(200).set_body_json(spec()))
        .mount(&foreign)
        .await;
    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Url(format!("{}/spec", source.uri()))),
        ..Default::default()
    });
    let error = client
        .get_tool_metadata()
        .await
        .expect_err("redirect is not a spec");
    assert!(error.to_string().contains("HTTP 302"));
    assert!(foreign.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn query_credentials_do_not_leave_through_a_redirect_referer() {
    let source = MockServer::start().await;
    let foreign = MockServer::start().await;
    Mock::given(path("/query"))
        .respond_with(
            ResponseTemplate::new(302).insert_header("location", format!("{}/sink", foreign.uri())),
        )
        .mount(&source)
        .await;
    Mock::given(path("/sink"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&foreign)
        .await;
    let document = json!({"openapi":"3.0.3","security":[{"queryKey":[]}],
        "components":{"securitySchemes":{"queryKey":{"type":"apiKey","in":"query","name":"api_key"}}},
        "paths":{"/query":{"get":{"operationId":"query","responses":{}}}}});
    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        base_url: Some(Some(source.uri())),
        auth: Some(bearer_auth("synthetic-query-secret")),
        ..Default::default()
    });
    let result = client
        .execute_tool("query", json!({}), execute_options())
        .await
        .unwrap();
    let forwarded = foreign.received_requests().await.unwrap();
    assert!(
        forwarded.is_empty(),
        "foreign GET observed with source-query Referer={}",
        forwarded
            .first()
            .and_then(|request| request.headers.get("referer"))
            .is_some_and(|header| header
                .to_str()
                .unwrap()
                .contains("api_key=synthetic-query-secret"))
    );
    assert_eq!(result["status"], 302);
    let requests = source.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert!(
        requests[0]
            .url
            .query_pairs()
            .any(|(key, value)| key == "api_key" && value == "synthetic-query-secret")
    );
}
