//! Native first-error validation and complete MCP feedback budgets from upstream #6347.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

fn validation_server(
    name: &str,
    schema: JsonValue,
    calls: Arc<AtomicUsize>,
) -> McpStreamableHttpServer {
    let tool = define_mcp_tool(tool_definition(name, None, schema), move |_, _| {
        calls.fetch_add(1, Ordering::SeqCst);
        async {
            Ok(CallToolResult::success(vec![ContentBlock::text(
                "accepted",
            )]))
        }
    });
    server_for(tool)
}

fn server_for(tool: McpServerTool) -> McpStreamableHttpServer {
    create_mcp_streamable_http_server(McpStreamableHttpServerOptions {
        authenticate: fixed_auth(),
        instructions: None,
        name: "validation-budget".into(),
        tools: vec![tool],
        version: "0".into(),
    })
    .unwrap()
}

async fn invoke(handle: &McpStreamableHttpServer, name: &str, arguments: JsonValue) -> JsonValue {
    let response = handle
        .handle_buffered(negotiated_request(
            json!({
                "jsonrpc":"2.0", "id":1, "method":"tools/call",
                "params":{"name":name, "arguments":arguments},
            }),
            &[],
        ))
        .await;
    assert_eq!(response.status, StatusCode::OK);
    json_rpc_response(&response)
}

fn invalid_message(body: &JsonValue) -> &str {
    assert_eq!(body["result"]["isError"], true);
    let error = &body["result"]["structuredContent"]["error"];
    assert_eq!(error["code"], "invalid_input");
    assert_eq!(error["retryable"], false);
    let message = error["message"].as_str().unwrap();
    assert_eq!(body["result"]["content"][0]["text"], message);
    assert!(message.encode_utf16().count() <= MAX_VALIDATION_MESSAGE_CHARS);
    message
}

#[tokio::test]
async fn published_schemas_report_only_the_first_invalid_array_element_across_dialects() {
    for dialect in [
        None,
        Some("https://json-schema.org/draft/2020-12/schema"),
        Some("https://json-schema.org/draft/2019-09/schema"),
        Some("http://json-schema.org/draft-07/schema#"),
        Some("http://json-schema.org/draft-06/schema#"),
    ] {
        let mut schema = json!({"type":"object", "properties":{
            "values":{"type":"array", "items":{"type":"integer"}}
        }});
        if let Some(dialect) = dialect {
            schema["$schema"] = json!(dialect);
        }
        let calls = Arc::new(AtomicUsize::new(0));
        let handle = validation_server("first", schema, calls.clone());
        let invalid = invoke(&handle, "first", json!({"values":vec!["bad";2_000]})).await;
        let message = invalid_message(&invalid);
        assert!(message.contains("values.0:"), "{message}");
        assert!(!message.contains("values.1:"), "{message}");
        assert!(!message.contains(VALIDATION_TRUNCATED), "{message}");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let valid = invoke(&handle, "first", json!({"values":[1,2]})).await;
        assert_eq!(valid["result"]["content"][0]["text"], "accepted");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn schema_feedback_bounds_oversized_paths_and_messages_before_dispatch() {
    for (key, value) in [
        ("x".repeat(100_000), json!("bad")),
        ("value".into(), json!("\0".repeat(100_000))),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let handle = validation_server(
            "reject",
            json!({"type":"object", "properties":{
                (key.clone()):{"type":"integer"}
            }}),
            calls.clone(),
        );
        let body = invoke(&handle, "reject", json!({(key):value})).await;
        let message = invalid_message(&body);
        assert!(message.ends_with(VALIDATION_TRUNCATED));
        assert_eq!(message.matches(VALIDATION_TRUNCATED).count(), 1);
        assert!(serde_json::to_vec(&body).unwrap().len() < 50_000);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn custom_validation_bounds_complete_feedback_including_unicode_and_tool_names() {
    for (name, reason) in [
        ("reject".into(), "\0".repeat(100_000)),
        ("reject".into(), "漢".repeat(100_000)),
        ("reject".into(), "🦀".repeat(100_000)),
        ("n".repeat(100_000), "short reason".into()),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let tool = define_mcp_tool(
            tool_definition(&name, None, strict_empty_object()),
            move |_, _| {
                count.fetch_add(1, Ordering::SeqCst);
                async { Ok(CallToolResult::success(vec![])) }
            },
        )
        .with_input_validator(Arc::new(move |_| Err(reason.clone())));
        let body = invoke(&server_for(tool), &name, json!({})).await;
        let message = invalid_message(&body);
        assert!(message.starts_with("Invalid arguments for tool "));
        assert!(message.ends_with(VALIDATION_TRUNCATED));
        assert_eq!(message.matches(VALIDATION_TRUNCATED).count(), 1);
        assert!(message.encode_utf16().count() >= MAX_VALIDATION_MESSAGE_CHARS - 1);
        assert!(serde_json::to_vec(&body).unwrap().len() < 50_000);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn invalid_schemas_stay_fail_closed_with_bounded_compile_feedback() {
    let calls = Arc::new(AtomicUsize::new(0));
    let handle = validation_server("broken", json!({"type":"x".repeat(100_000)}), calls.clone());
    for _ in 0..2 {
        let body = invoke(&handle, "broken", json!({})).await;
        assert!(invalid_message(&body).ends_with(VALIDATION_TRUNCATED));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn short_custom_reasons_and_handler_operation_errors_preserve_their_contract() {
    let tool = define_mcp_tool(
        tool_definition("custom", None, strict_empty_object()),
        |_, _| async { panic!("invalid custom input must never dispatch") },
    )
    .with_input_validator(Arc::new(|_| Err("use a positive count".into())));
    let body = invoke(&server_for(tool), "custom", json!({})).await;
    assert_eq!(
        invalid_message(&body),
        "Invalid arguments for tool custom: use a positive count"
    );
    let message = "expected operation error ".repeat(300);
    let expected = message.clone();
    let handle = single_tool_server("operation", move |_, _| {
        let message = message.clone();
        async move {
            Err(Box::new(McpToolOperationError::new(
                McpToolOperationErrorCode::Conflict,
                message,
            )) as crate::BoxError)
        }
    });
    let body = invoke(&handle, "operation", json!({})).await;
    assert_eq!(
        body["result"]["structuredContent"]["error"]["message"],
        expected
    );
    assert_eq!(body["result"]["content"][0]["text"], expected);
    assert_eq!(
        body["result"]["structuredContent"]["error"]["code"],
        "conflict"
    );
}

#[test]
fn utf16_writer_stops_display_work_at_its_budget_and_keeps_character_boundaries() {
    struct LongDisplay(Arc<AtomicUsize>);
    impl std::fmt::Display for LongDisplay {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            for _ in 0..100_000 {
                self.0.fetch_add(1, Ordering::SeqCst);
                f.write_str("x")?;
            }
            Ok(())
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let mut output = ValidationMessage::new(4);
    assert!(write!(output, "{}", LongDisplay(calls.clone())).is_err());
    assert_eq!(output.text, "xxxx");
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    let mut unicode = ValidationMessage::new(3);
    assert!(unicode.write_str("🦀🦀").is_err());
    assert_eq!(unicode.text, "🦀");
    assert_eq!(unicode.text.encode_utf16().count(), 2);
}
