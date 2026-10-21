//! Source-derived Eve #4785/#4931 boundary regressions against real loopback HTTP.
use super::*;

#[tokio::test]
async fn rejects_exact_dot_path_segments_before_any_http_request() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    for id in [".", ".."] {
        let client = client(ConnectionOverrides {
            base_url: Some(Some(server.uri())),
            ..Default::default()
        });
        let error = client
            .execute_tool("getProject", json!({"id":id}), execute_options())
            .await
            .expect_err("dot segment must be refused");
        assert_eq!(
            error.to_string(),
            "Path parameter \"id\" for tool \"getProject\" in connection \"test\" must not be \".\" or \"..\"."
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn rejects_resolved_application_provided_dot_path_segments_before_dispatch() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let client = client(ConnectionOverrides {
        base_url: Some(Some(server.uri())),
        tool_call: Some(ConnectionToolCallDefinition {
            provided_arguments: Some(BTreeMap::from([(
                "id".into(),
                ProvidedArgumentValue::Resolver(Arc::new(|_| Box::pin(async { Ok(json!("..")) }))),
            )])),
        }),
        ..Default::default()
    });
    let error = adam_context::scoped(
        share(session_context()),
        client.execute_tool(
            "getProject",
            json!({"id":"safe-model-value"}),
            execute_options(),
        ),
    )
    .await
    .expect_err("application value wins and must be validated");
    assert!(
        error.to_string().starts_with("Path parameter \"id\""),
        "{error}"
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn preserves_encoded_provided_path_segments_and_dot_query_values() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    for (id, encoded) in [
        ("release.v1/café 100%", "release.v1%2Fcaf%C3%A9%20100%25"),
        ("folder/../item", "folder%2F..%2Fitem"),
        ("folder/./item", "folder%2F.%2Fitem"),
    ] {
        let client = client(ConnectionOverrides {
            base_url: Some(Some(server.uri())),
            tool_call: Some(ConnectionToolCallDefinition {
                provided_arguments: Some(BTreeMap::from([(
                    "id".into(),
                    ProvidedArgumentValue::Static(json!(id)),
                )])),
            }),
            ..Default::default()
        });
        client
            .execute_tool(
                "getProject",
                json!({"id":"..","teamId":".."}),
                execute_options(),
            )
            .await
            .unwrap();
        let requests = server.received_requests().await.unwrap();
        let actual = &requests.last().unwrap().url;
        assert_eq!(actual.path(), format!("/v1/projects/{encoded}"));
        assert_eq!(actual.query(), Some("teamId=.."));
    }
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
}

#[tokio::test]
async fn colliding_operation_ids_expose_distinct_provider_legal_metadata_names() {
    let base = "x".repeat(64);
    let document = json!({"openapi":"3.0.3","paths":{
        "/first":{"get":{"operationId":base,"responses":{}}},
        "/second":{"get":{"operationId":base,"responses":{}}},
        "/third":{"get":{"operationId":base,"responses":{}}}
    }});
    let client = client(ConnectionOverrides {
        spec: Some(OpenApiSpecSource::Inline(document)),
        ..Default::default()
    });
    let names: Vec<_> = client
        .get_tool_metadata()
        .await
        .unwrap()
        .into_iter()
        .map(|tool| tool.name)
        .collect();
    assert_eq!(
        names,
        vec![
            base,
            format!("{}_2", "x".repeat(62)),
            format!("{}_3", "x".repeat(62))
        ]
    );
}
