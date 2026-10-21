//! Modern wire regressions from Eve's dual-era server and MCP 2026-07-28.
use super::*;

#[tokio::test]
async fn discovery_reports_only_modern_versions_and_response_metadata() {
    let handle = server().handle;
    let response = handle
        .handle_buffered(negotiated_request(
            json!({"jsonrpc":"2.0", "id":1, "method":"server/discover"}),
            &[],
        ))
        .await;
    assert_eq!(response.status, StatusCode::OK);
    let body = json_rpc_response(&response);
    assert_match(
        &body,
        &json!({"result":{
            "supportedVersions":["2026-07-28"], "resultType":"complete",
            "cacheScope":"private", "ttlMs":300000,
            "_meta":{"io.modelcontextprotocol/serverInfo":{"name":"eve-test", "version":"0.0.0"}}
        }}),
    );
    assert!(body["result"].get("serverInfo").is_none());
    assert_eq!(response.header("mcp-session-id"), None);
}

#[tokio::test]
async fn missing_and_conflicting_standard_headers_fail_before_dispatch() {
    let TestServer { handle, calls } = server();
    let good = negotiated_request(
        json!({"jsonrpc":"2.0", "id":"call", "method":"tools/call", "params":{"name":"echo", "arguments":{"value":42}}}),
        &[],
    );
    for header in ["mcp-protocol-version", "mcp-method", "mcp-name"] {
        let mut missing = good.clone();
        missing.headers.remove(header);
        let response = handle.handle_buffered(missing).await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST, "{header}");
        assert_eq!(
            json_rpc_response(&response)["error"]["code"],
            -32020,
            "{header}"
        );
        let mut conflicting = good.clone();
        conflicting.headers.insert(
            http::HeaderName::from_static(header),
            http::HeaderValue::from_static("different"),
        );
        let response = handle.handle_buffered(conflicting).await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST);
        assert!(matches!(
            json_rpc_response(&response)["error"]["code"].as_i64(),
            Some(-32020 | -32022)
        ));
    }
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn malformed_envelopes_keep_validation_precedence() {
    let handle = server().handle;
    for meta in [
        json!({MCP_PROTOCOL_VERSION_META_KEY:"2026-07-28"}),
        json!({MCP_PROTOCOL_VERSION_META_KEY:"2026-07-28", "io.modelcontextprotocol/clientCapabilities":[]} ),
    ] {
        let response = handle.handle_buffered(request(&json!({"jsonrpc":"2.0", "id":1,"method":"server/discover", "params":{"_meta":meta}}), &[("mcp-method","server/discover")])).await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST);
        assert_eq!(json_rpc_response(&response)["error"]["code"], -32602);
    }
    for body in [
        json!({"jsonrpc":"1.0","id":1,"method":"tools/list"}),
        json!({"jsonrpc":"2.0","id":true,"method":"tools/list"}),
    ] {
        let response = handle.handle_buffered(request(&body, &[])).await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST);
        assert_eq!(json_rpc_response(&response)["error"]["code"], -32600);
    }
}

#[tokio::test]
async fn legacy_tool_results_do_not_leak_modern_discriminators() {
    let handle = server().handle;
    let response = handle.handle_buffered(request(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","arguments":{"value":42}}}),&[])).await;
    let body = json_rpc_response(&response);
    assert!(body["result"].get("resultType").is_none());
    assert!(body["result"].get("ttlMs").is_none());
}

#[tokio::test]
async fn modern_unknown_methods_have_protocol_not_found_http_status() {
    let response = server()
        .handle
        .handle_buffered(negotiated_request(
            json!({"jsonrpc":"2.0","id":1,"method":"not/implemented"}),
            &[],
        ))
        .await;
    assert_eq!(response.status, StatusCode::NOT_FOUND);
    assert_eq!(json_rpc_response(&response)["error"]["code"], -32601);
}

#[tokio::test]
async fn modern_ping_uses_the_removed_method_error_without_success_metadata() {
    let TestServer { handle, calls } = server();
    for id in [json!("modern-ping"), json!(42)] {
        for method in ["ping", "not/implemented"] {
            let response = handle
                .handle_buffered(negotiated_request(
                    json!({"jsonrpc":"2.0","id":id,"method":method}),
                    &[],
                ))
                .await;
            assert_eq!(response.status, StatusCode::NOT_FOUND, "{method}");
            assert_eq!(response.header("content-type"), Some("application/json"));
            assert_eq!(response.header("mcp-session-id"), None);
            assert_eq!(
                json_rpc_response(&response),
                json!({
                    "jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not found"}
                })
            );
        }
    }
    assert!(calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn legacy_ping_keeps_its_empty_sse_result_for_every_supported_revision() {
    let handle = server().handle;
    let versions = std::iter::once(None).chain(
        SUPPORTED_PROTOCOL_VERSIONS
            .iter()
            .copied()
            .filter(|version| *version != MCP_PROTOCOL_VERSION)
            .map(Some),
    );
    for version in versions {
        let headers: Vec<_> = version
            .map(|version| ("mcp-protocol-version", version))
            .into_iter()
            .collect();
        let response = handle
            .handle_buffered(request(
                &json!({"jsonrpc":"2.0","id":"legacy-ping","method":"ping"}),
                &headers,
            ))
            .await;
        assert_eq!(response.status, StatusCode::OK, "{version:?}");
        assert_eq!(response.header("content-type"), Some("text/event-stream"));
        assert_eq!(response.header("mcp-session-id"), None);
        assert_eq!(
            json_rpc_response(&response),
            json!({"jsonrpc":"2.0","id":"legacy-ping","result":{}})
        );
    }
}

#[tokio::test]
async fn modern_ping_authentication_still_precedes_method_and_header_validation() {
    let handle = create_mcp_streamable_http_server(McpStreamableHttpServerOptions {
        name: "private".into(),
        version: "1".into(),
        instructions: None,
        tools: vec![],
        authenticate: Arc::new(|_| {
            Box::pin(async {
                Outcome::Response(
                    ChannelResponse::new(StatusCode::UNAUTHORIZED)
                        .with_header("www-authenticate", "Bearer"),
                )
            })
        }),
    })
    .unwrap();
    for malformed in [false, true] {
        let mut ping = negotiated_request(
            json!({"jsonrpc":"2.0","id":"private-ping","method":"ping"}),
            &[],
        );
        if malformed {
            ping.headers.remove("mcp-method");
        }
        let response = handle.handle_buffered(ping).await;
        assert_eq!(response.status, StatusCode::UNAUTHORIZED);
        assert_eq!(response.header("www-authenticate"), Some("Bearer"));
        assert!(response.body_bytes().is_empty());
    }
}

#[tokio::test]
async fn carries_only_request_scoped_capabilities_and_application_metadata_to_handlers() {
    let TestServer { handle, calls } = server();
    let mut request = negotiated_request(
        json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","arguments":{"value":1}}}),
        &[],
    );
    let mut body: JsonValue = serde_json::from_slice(&request.body).unwrap();
    body["params"]["_meta"]["traceparent"] =
        json!("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01");
    body["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"] =
        json!({"experimental":{"example":{}}});
    request.body = serde_json::to_vec(&body).unwrap().into();
    assert_eq!(handle.handle_buffered(request).await.status, StatusCode::OK);
    let calls = calls.lock().unwrap();
    assert_eq!(
        calls[0].1.client_capabilities,
        Some(json!({"experimental":{"example":{}}}))
    );
    assert_eq!(calls[0].1.meta.as_ref().unwrap().len(), 1);
    assert!(
        calls[0]
            .1
            .meta
            .as_ref()
            .unwrap()
            .contains_key("traceparent")
    );
}

#[tokio::test]
async fn validates_nested_parameter_headers_and_decodes_base64_names() {
    let calls = Arc::new(Mutex::new(0));
    let observed = calls.clone();
    let tool = define_mcp_tool(
        tool_definition(
            "echo",
            None,
            json!({"type":"object","properties":{"nested":{"type":"object","properties":{"region":{"type":"string","x-mcp-header":"Region"}}}}}),
        ),
        move |_, _| {
            let observed = observed.clone();
            async move {
                *observed.lock().unwrap() += 1;
                Ok(CallToolResult::success(vec![]))
            }
        },
    );
    let handle = create_mcp_streamable_http_server(McpStreamableHttpServerOptions {
        name: "header-test".into(),
        version: "1".into(),
        instructions: None,
        tools: vec![tool],
        authenticate: fixed_auth(),
    })
    .unwrap();
    let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"echo","arguments":{"nested":{"region":" 世界 "}}}});
    let missing = handle
        .handle_buffered(negotiated_request(body.clone(), &[]))
        .await;
    assert_eq!(json_rpc_response(&missing)["error"]["code"], -32020);
    let correct = handle
        .handle_buffered(negotiated_request(
            body,
            &[
                ("mcp-name", "=?base64?ZWNobw==?="),
                ("mcp-param-region", "=?base64?IOS4lueVjCA=?="),
            ],
        ))
        .await;
    assert_eq!(correct.status, StatusCode::OK);
    assert_eq!(*calls.lock().unwrap(), 1);
}

#[tokio::test]
async fn preserves_modern_structured_arrays_and_wraps_them_only_for_legacy() {
    let handle = single_tool_server("array", |_, _| async {
        let mut result = CallToolResult::success(vec![]);
        result.structured_content = Some(json!([1, 2]));
        Ok(result)
    });
    let body = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"array","arguments":{}}});
    let modern = handle
        .handle_buffered(negotiated_request(body.clone(), &[]))
        .await;
    assert_eq!(
        json_rpc_response(&modern)["result"]["structuredContent"],
        json!([1, 2])
    );
    let legacy = handle.handle_buffered(request(&body, &[])).await;
    assert_eq!(
        json_rpc_response(&legacy)["result"]["structuredContent"],
        json!({"result":[1,2]})
    );
}
