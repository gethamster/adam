//! Exercises the actual MCP channel route and protocol handler. Compiled execution is supplied
//! by the native route contract here; the lead owns the real compiled Host/Session journey.
use super::*;
use adam_channel::forwarded_principal::{
    FORWARDED_BY_ATTRIBUTE, TrustedForwarders, trusted_forwarders,
};
use adam_channel::invoke_tool::{
    AuthoredToolDescription, InvokeToolFailureCode, InvokeToolOptions, InvokeToolRejection,
    InvokeToolResult, RouteAuthoredTools,
};
use adam_protocol::ToolResultOutput;
use base64::Engine as _;
use std::sync::Mutex;

#[derive(Clone, Debug)]
struct Seen {
    name: String,
    auth: SessionAuthContext,
    initiator: Option<SessionAuthContext>,
    input: JsonValue,
    trace_parent: Option<adam_protocol::traceparent::TraceparentContext>,
}
struct Fixture {
    channel: Channel,
    service: RouteAuthoredTools,
    calls: Arc<Mutex<Vec<Seen>>>,
    descriptions: Arc<AtomicUsize>,
    creations: SessionCreations,
}

fn actor(id: &str) -> SessionAuthContext {
    SessionAuthContext {
        principal_id: id.into(),
        ..principal()
    }
}
fn description(name: &str) -> AuthoredToolDescription {
    AuthoredToolDescription {name:name.into(),description:format!("Authored {name}"),input_schema:json!({"type":"object","properties":{"value":{"type":"number"}},"additionalProperties":false}).as_object().unwrap().clone(),output_schema:None,requires_approval:name=="approval"}
}
fn auth_router() -> AuthFn {
    AuthFn::new(|_| async { Ok(Some(actor("router"))) })
}
fn trust_router() -> TrustedForwarders {
    trusted_forwarders(|forwarder, _| async move { Ok(forwarder.principal_id == "router") })
}
fn input_for(agent: bool, tools: bool, trust: Option<TrustedForwarders>) -> McpChannelInput {
    McpChannelInput {
        agent: Some(agent),
        tools: Some(tools),
        trusted_forwarders: trust,
        ..input(vec![auth_router()])
    }
}
fn encoded(value: &JsonValue) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(value).unwrap())
}
fn assertion() -> JsonValue {
    json!({"current":actor("alice"),"initiator":actor("bob")})
}
fn body(method: &str, name: Option<&str>, arguments: JsonValue) -> JsonValue {
    let mut params = json!({});
    if let Some(name) = name {
        params = json!({"name":name,"arguments":arguments});
    }
    json!({"jsonrpc":"2.0","id":1,"method":method,"params":params})
}
impl Fixture {
    fn new(config: McpChannelInput, described: Vec<AuthoredToolDescription>) -> Self {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorded = calls.clone();
        let descriptions = Arc::new(AtomicUsize::new(0));
        let descriptions_seen = descriptions.clone();
        let service = RouteAuthoredTools::new(
            move || {
                descriptions_seen.fetch_add(1, Ordering::SeqCst);
                let described = described.clone();
                async move { Ok(described) }
            },
            move |name, input, options: InvokeToolOptions| {
                recorded.lock().unwrap().push(Seen {
                    name: name.clone(),
                    auth: options.auth,
                    initiator: options.initiator.flatten(),
                    input,
                    trace_parent: options.trace_parent,
                });
                async move {
                    Ok(match name.as_str() {
                        "approval" => {
                            InvokeToolResult::Rejected(InvokeToolRejection::ApprovalRequired)
                        }
                        "authorization" => {
                            InvokeToolResult::Rejected(InvokeToolRejection::AuthorizationRequired {
                                connections: vec!["github".into()],
                            })
                        }
                        "denied" => InvokeToolResult::Rejected(InvokeToolRejection::Denied {
                            reason: "The actual policy denied this call.".into(),
                        }),
                        "invalid" => InvokeToolResult::Failed {
                            code: InvokeToolFailureCode::InvalidInput,
                            message: "Checked arguments were invalid.".into(),
                            error_id: None,
                        },
                        "failed" => InvokeToolResult::Failed {
                            code: InvokeToolFailureCode::Internal,
                            message: "The call failed.".into(),
                            error_id: Some("safe-error-id".into()),
                        },
                        "custom" => InvokeToolResult::Completed {
                            output: json!({"raw":true}),
                            model_output: ToolResultOutput::Text {
                                value: "custom model output".into(),
                            },
                        },
                        "error_output" => InvokeToolResult::Completed {
                            output: json!({"failed":true}),
                            model_output: ToolResultOutput::ErrorText {
                                value: "authored model error".into(),
                            },
                        },
                        "scalar" | "scalar_schema" => InvokeToolResult::Completed {
                            output: json!(42),
                            model_output: ToolResultOutput::Json { value: json!(42) },
                        },
                        _ => InvokeToolResult::Completed {
                            output: json!({"ok":true}),
                            model_output: ToolResultOutput::Json {
                                value: json!({"ok":true}),
                            },
                        },
                    })
                }
            },
        );
        Self {
            channel: channel(config),
            service,
            calls,
            descriptions,
            creations: SessionCreations::default(),
        }
    }
    fn args(&self) -> RouteHandlerArgs {
        let mut args = mcp_route_args(
            &self.channel,
            Arc::new(RecordingRuntime::default()),
            &self.creations,
        );
        args.extensions.insert(self.service.clone());
        args
    }
    async fn request(&self, body: JsonValue, header: Option<&str>) -> ChannelResponse {
        let request = match header {
            None => mcp_request(&body),
            Some(value) => mcp_request(&body).with_header("eve-forwarded-principal", value),
        };
        call(&self.channel, 1, request, self.args()).await
    }
    async fn invoke(&self, name: &str, arguments: JsonValue, header: Option<&str>) -> JsonValue {
        json_rpc_response(
            &self
                .request(body("tools/call", Some(name), arguments), header)
                .await,
        )
    }
}

#[tokio::test]
async fn publishes_agent_only_tools_only_and_both_with_sorted_schemas_and_no_empty_mode() {
    assert!(mcp_channel(input_for(false, false, None)).is_err());
    for (agent, tools) in [(true, false), (false, true), (true, true)] {
        let fixture = Fixture::new(
            input_for(agent, tools, None),
            vec![
                description("z_last"),
                description("a_first"),
                description("agent_start"),
            ],
        );
        let result = json_rpc_response(
            &fixture
                .request(body("tools/list", None, json!({})), None)
                .await,
        );
        let names: Vec<_> = result["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        let expected = match (agent, tools) {
            (true, false) => vec!["agent_start", "agent_get", "agent_update", "agent_cancel"],
            (false, true) => vec!["a_first", "agent_start", "z_last"],
            _ => vec![
                "agent_start",
                "agent_get",
                "agent_update",
                "agent_cancel",
                "a_first",
                "z_last",
            ],
        };
        assert_eq!(names, expected);
        let initialized = json_rpc_response(&fixture.request(initialize_body(), None).await);
        assert_eq!(initialized["result"].get("instructions").is_some(), agent);
        assert_eq!(
            fixture.descriptions.load(Ordering::SeqCst),
            if tools { 2 } else { 0 }
        );
        assert!(fixture.calls.lock().unwrap().is_empty());
        assert_eq!(fixture.creations.count(), 0);
    }
}

#[tokio::test]
async fn tools_only_does_not_require_the_durable_invocation_service() {
    let fixture = Fixture::new(input_for(false, true, None), vec![description("whoami")]);
    let mut args = fixture.args();
    args.extensions.remove::<RouteInvocationRuns>();
    args.extensions.remove::<RouteSessionCreator>();
    let response = call(
        &fixture.channel,
        1,
        mcp_request(&body("tools/call", Some("whoami"), json!({}))),
        args,
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(fixture.calls.lock().unwrap().len(), 1);
    assert_eq!(fixture.creations.count(), 0);
}

#[tokio::test]
async fn published_validation_blocks_execution_and_maps_native_results_without_model_dispatch() {
    let mut described: Vec<_> = [
        "approval",
        "authorization",
        "denied",
        "invalid",
        "failed",
        "custom",
        "error_output",
        "scalar",
        "scalar_schema",
    ]
    .into_iter()
    .map(description)
    .collect();
    described
        .iter_mut()
        .find(|d| d.name == "scalar_schema")
        .unwrap()
        .output_schema = Some(json!({"type":"number"}).as_object().unwrap().clone());
    let fixture = Fixture::new(input_for(false, true, None), described);
    let invalid = fixture
        .invoke("custom", json!({"value":"wrong"}), None)
        .await;
    assert_eq!(
        invalid["result"]["structuredContent"]["error"]["code"],
        "invalid_input"
    );
    assert!(fixture.calls.lock().unwrap().is_empty());
    for (name, code) in [
        ("approval", "approval_required"),
        ("authorization", "authorization_required"),
        ("denied", "denied"),
        ("invalid", "invalid_input"),
        ("failed", "internal"),
    ] {
        let result = fixture.invoke(name, json!({}), None).await;
        assert_eq!(result["result"]["isError"], true);
        assert_eq!(result["result"]["structuredContent"]["error"]["code"], code);
    }
    let custom = fixture.invoke("custom", json!({"value":7}), None).await;
    assert_eq!(tool_text(&custom), "custom model output");
    assert_eq!(custom["result"]["structuredContent"], json!({"raw":true}));
    let error = fixture.invoke("error_output", json!({}), None).await;
    assert_eq!(tool_text(&error), "authored model error");
    assert_eq!(error["result"]["isError"], true);
    let scalar = fixture.invoke("scalar", json!({}), None).await;
    assert!(scalar["result"].get("structuredContent").is_none());
    let scalar = fixture.invoke("scalar_schema", json!({}), None).await;
    assert_eq!(scalar["result"]["structuredContent"], json!({"result":42}));
    let mut modern = body("tools/call", Some("scalar_schema"), json!({}));
    modern["params"]["_meta"] = json!({
        "io.modelcontextprotocol/protocolVersion":"2026-07-28",
        "io.modelcontextprotocol/clientCapabilities":{},
        "io.modelcontextprotocol/clientInfo":{"name":"adam-test","version":"1"}
    });
    let modern = call(
        &fixture.channel,
        1,
        mcp_request(&modern)
            .with_header("mcp-protocol-version", "2026-07-28")
            .with_header("mcp-method", "tools/call")
            .with_header("mcp-name", "scalar_schema"),
        fixture.args(),
    )
    .await;
    assert_eq!(
        json_rpc_response(&modern)["result"]["structuredContent"],
        42
    );
    assert_eq!(fixture.creations.count(), 0);
    let calls = fixture.calls.lock().unwrap();
    assert_eq!(calls.len(), 10);
    assert_eq!(
        calls.iter().find(|c| c.name == "custom").unwrap().input,
        json!({"value":7})
    );
}

#[tokio::test]
async fn forwarded_users_and_both_stamps_are_verified_before_the_published_callback() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = seen.clone();
    let trust = trusted_forwarders(move |forwarder, assertion| {
        recorded
            .lock()
            .unwrap()
            .push((forwarder.clone(), assertion.clone()));
        async move {
            Ok(forwarder.principal_id == "router"
                && assertion.principal.as_ref().is_some_and(|p| {
                    p.current.principal_id == "alice" && p.initiator.principal_id == "bob"
                }))
        }
    });
    let fixture = Fixture::new(
        input_for(false, true, Some(trust)),
        vec![description("whoami")],
    );
    let mut value = assertion();
    value["current"]["attributes"] = json!({"eve:forwarded-by":"spoof"});
    value["initiator"]["attributes"] = json!({"eve:forwarded-by":"spoof-other"});
    fixture
        .invoke("whoami", json!({}), Some(&encoded(&value)))
        .await;
    let calls = fixture.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].auth.principal_id, "alice");
    assert_eq!(calls[0].initiator.as_ref().unwrap().principal_id, "bob");
    for identity in [&calls[0].auth, calls[0].initiator.as_ref().unwrap()] {
        assert_eq!(
            serde_json::to_value(identity).unwrap()["attributes"][FORWARDED_BY_ATTRIBUTE],
            "router"
        );
    }
    let trusted = seen.lock().unwrap();
    assert_eq!(trusted[0].0.principal_id, "router");
    let assertion = trusted[0].1.principal.as_ref().unwrap();
    assert_eq!(assertion.current, calls[0].auth);
    assert_eq!(assertion.initiator, *calls[0].initiator.as_ref().unwrap());
}

#[tokio::test]
async fn no_header_uses_route_identity_and_missing_initiator_defaults_to_current() {
    let fixture = Fixture::new(
        input_for(false, true, Some(trust_router())),
        vec![description("whoami")],
    );
    fixture.invoke("whoami", json!({}), None).await;
    fixture
        .invoke(
            "whoami",
            json!({}),
            Some(&encoded(&json!({"current":actor("alice")}))),
        )
        .await;
    let calls = fixture.calls.lock().unwrap();
    assert_eq!(calls[0].auth.principal_id, "router");
    assert_eq!(calls[0].initiator.as_ref().unwrap().principal_id, "router");
    assert_eq!(calls[1].auth.principal_id, "alice");
    assert_eq!(calls[1].initiator.as_ref().unwrap(), &calls[1].auth);
}

#[tokio::test]
async fn malformed_oversize_padded_and_unknown_assertions_never_fall_back_to_router_authority() {
    let valid = encoded(&assertion());
    let malformed = [
        format!("{valid}="),
        "A".into(),
        "***".into(),
        encoded(&json!({"current":{}})),
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([0xff]),
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"not json"),
        "a".repeat(16385),
    ];
    for header in malformed {
        let fixture = Fixture::new(
            input_for(false, true, Some(trust_router())),
            vec![description("whoami")],
        );
        let response = fixture
            .request(body("tools/call", Some("whoami"), json!({})), Some(&header))
            .await;
        assert_eq!(response.status, StatusCode::BAD_REQUEST, "{header}");
        assert_eq!(fixture.descriptions.load(Ordering::SeqCst), 0);
        assert!(fixture.calls.lock().unwrap().is_empty());
    }
    for trust in [None, Some(trusted_forwarders(|_, _| async { Ok(false) }))] {
        let fixture = Fixture::new(input_for(false, true, trust), vec![description("whoami")]);
        let response = fixture
            .request(body("tools/call", Some("whoami"), json!({})), Some(&valid))
            .await;
        assert_eq!(response.status, StatusCode::FORBIDDEN);
        assert!(fixture.calls.lock().unwrap().is_empty());
        assert_eq!(fixture.descriptions.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn anonymous_and_throwing_trust_refuse_without_callback_or_private_error_content() {
    let mut config = input_for(
        false,
        true,
        Some(trusted_forwarders(|_, _| async { Ok(true) })),
    );
    config.auth = vec![none()];
    let anonymous = Fixture::new(config, vec![description("whoami")]);
    assert_eq!(
        anonymous
            .request(
                body("tools/call", Some("whoami"), json!({})),
                Some(&encoded(&assertion()))
            )
            .await
            .status,
        StatusCode::FORBIDDEN
    );
    assert!(anonymous.calls.lock().unwrap().is_empty());
    let fixture = Fixture::new(
        input_for(
            false,
            true,
            Some(trusted_forwarders(|_, _| async {
                Err("private-trust-detail".into())
            })),
        ),
        vec![description("whoami")],
    );
    let response = fixture
        .request(
            body("tools/call", Some("whoami"), json!({})),
            Some(&encoded(&assertion())),
        )
        .await;
    assert_eq!(response.status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(
        !String::from_utf8(response.body_bytes().to_vec())
            .unwrap()
            .contains("private-trust-detail")
    );
    assert!(fixture.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn exact_header_limit_is_accepted_and_duplicate_fields_are_not_ambiguous() {
    let fixture = Fixture::new(
        input_for(false, true, Some(trust_router())),
        vec![description("whoami")],
    );
    let mut bytes = serde_json::to_vec(&assertion()).unwrap();
    bytes.resize(12288, b' ');
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes);
    assert_eq!(encoded.len(), 16384);
    assert_eq!(
        fixture
            .request(
                body("tools/call", Some("whoami"), json!({})),
                Some(&encoded)
            )
            .await
            .status,
        StatusCode::OK
    );
    let mut request = mcp_request(&body("tools/call", Some("whoami"), json!({})))
        .with_header("eve-forwarded-principal", &encoded);
    request.headers.append(
        "eve-forwarded-principal",
        http::HeaderValue::from_str(&encoded).unwrap(),
    );
    assert_eq!(
        call(&fixture.channel, 1, request, fixture.args())
            .await
            .status,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(fixture.calls.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn the_trust_predicate_can_refuse_an_asserted_initiator_without_invocation() {
    let fixture = Fixture::new(
        input_for(
            false,
            true,
            Some(trusted_forwarders(|forwarder, assertion| async move {
                Ok(forwarder.principal_id == "router"
                    && assertion.principal.as_ref().is_some_and(|p| {
                        p.current.principal_id == "alice" && p.initiator.principal_id == "bob"
                    }))
            })),
        ),
        vec![description("whoami")],
    );
    let response = fixture
        .request(
            body("tools/call", Some("whoami"), json!({})),
            Some(&encoded(
                &json!({"current":actor("alice"),"initiator":actor("mallory")}),
            )),
        )
        .await;
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    assert_eq!(fixture.descriptions.load(Ordering::SeqCst), 0);
    assert!(fixture.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn durable_agent_and_host_added_tools_keep_verified_router_ownership() {
    let owner_tool = crate::define_mcp_tool(
        serde_json::from_value(json!({"name":"owner_identity","inputSchema":{"type":"object"}}))
            .unwrap(),
        |_, context| async move {
            let auth = context.auth.expect("route auth retained");
            Ok(rmcp::model::CallToolResult::success(vec![
                rmcp::model::ContentBlock::text(auth.principal_id),
            ]))
        },
    );
    let mut fixture = Fixture::new(
        input_for(true, true, Some(trust_router())),
        vec![description("whoami"), description("owner_identity")],
    );
    fixture.channel = super::super::mcp_channel_with_tools(
        input_for(true, true, Some(trust_router())),
        None,
        vec![owner_tool],
    )
    .unwrap();
    let header = encoded(&assertion());
    fixture.invoke("whoami", json!({}), Some(&header)).await;
    assert_eq!(fixture.calls.lock().unwrap()[0].auth.principal_id, "alice");
    let owner = fixture
        .invoke("owner_identity", json!({}), Some(&header))
        .await;
    assert_eq!(tool_text(&owner), "router");
    assert_eq!(
        fixture.calls.lock().unwrap().len(),
        1,
        "compiled collision must not replace host-owned callback"
    );
    let created = Arc::new(Mutex::new(Vec::new()));
    let recorded = created.clone();
    let mut args = fixture.args();
    args.extensions
        .insert(RouteSessionCreator::new(move |input| {
            recorded.lock().unwrap().push(input.auth);
            async { Err("stop after real invocation dispatch".into()) }
        }));
    let response = call(
        &fixture.channel,
        1,
        mcp_request(&body(
            "tools/call",
            Some("agent_start"),
            json!({"message":"work"}),
        ))
        .with_header("eve-forwarded-principal", &header),
        args,
    )
    .await;
    assert_eq!(response.status, StatusCode::OK);
    let created = created.lock().unwrap();
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].as_ref().unwrap().principal_id, "router");
}

#[tokio::test]
async fn published_metadata_carries_only_valid_trace_parent_correlation() {
    let fixture = Fixture::new(input_for(false, true, None), vec![description("whoami")]);
    let trace = "00-0123456789abcdef0123456789abcdef-1234567890abcdef-01";
    let mut request = body("tools/call", Some("whoami"), json!({}));
    request["params"]["_meta"] = json!({"traceparent":trace,"tracestate":"eve=1111111111111111","baggage":"private-canary","auth":{"principalId":"forged"},"captureInput":true,"captureOutput":true});
    assert_eq!(fixture.request(request, None).await.status, StatusCode::OK);
    let mut invalid = body("tools/call", Some("whoami"), json!({}));
    invalid["params"]["_meta"] =
        json!({"traceparent":"invalid","tracestate":"eve=1111111111111111"});
    assert_eq!(fixture.request(invalid, None).await.status, StatusCode::OK);
    let calls = fixture.calls.lock().unwrap();
    assert_eq!(calls[0].auth.principal_id, "router");
    let parent = calls[0].trace_parent.as_ref().unwrap();
    assert_eq!(parent.trace_id, "0123456789abcdef0123456789abcdef");
    assert_eq!(parent.span_id, "1111111111111111");
    assert!(calls[1].trace_parent.is_none());
    assert_eq!(calls[1].auth.principal_id, "router");
}
