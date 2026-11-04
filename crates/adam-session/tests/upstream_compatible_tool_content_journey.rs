//! AI #21857/#22466: tool normalization, checkpoint recovery, then preuploaded-reference HTTP.
//! SQLite is closed/reopened across Engine instances using the existing checkpoint API;
//! this fixture does not claim PostgreSQL, process-crash or live-model qualification.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_definitions::agent::{ModelApi, ModelInstance, ModelRouting};
use adam_definitions::tool::ToolOutcome;
use adam_harness::{
    HarnessSession, HarnessToolDefinition, HarnessToolMap, ResolveModelFn, StepInput,
    ToolLoopHarness, ToolLoopHarnessConfig,
};
use adam_model::resolve::{DefaultModelResolver, EnvCredentials};
use adam_protocol::{JsonObject, ModelMessage, RunMode, ToolContentPart, UserContent};
use adam_runtime::bootstrap::{RuntimeTurnAgent, RuntimeTurnAgentModel};
use adam_runtime::turn::PreparedRuntimeTool;
use adam_runtime::workspace::WorkspaceRuntimeSpec;
use adam_session::durable_session_store::{
    DurableSessionState, create_durable_session_state, read_durable_session,
};
use adam_session::session::{CreateSessionInput, create_session, hydrate_durable_session};
use adam_workflow::{
    Engine, EngineConfig, SqliteStore, StartOptions, WorkflowRegistry, WorldStore, workflow_id,
};
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, Request, Respond, ResponseTemplate,
    matchers::{method, path},
};

fn object(value: Value) -> JsonObject {
    value.as_object().cloned().unwrap()
}

fn turn_agent() -> RuntimeTurnAgent {
    let tool: PreparedRuntimeTool = serde_json::from_value(json!({
        "kind":"authored-tool", "name":"inspect_image", "description":"Inspect an image.",
        "inputSchema":{"type":"object","properties":{}},
        "logicalPath":"tools/inspect_image", "sourceId":"multipart-fixture"
    }))
    .unwrap();
    RuntimeTurnAgent {
        available_skills: Vec::new(),
        id: "multipart-agent".into(),
        instructions: vec!["Inspect the image returned by the tool.".into()],
        initial_messages: Vec::new(),
        compaction_model: None,
        node_id: None,
        output_schema: None,
        reasoning: None,
        tools: vec![tool],
        workspace_spec: WorkspaceRuntimeSpec::default(),
        model: RuntimeTurnAgentModel::Static(CompiledRuntimeModelReference {
            id: "multipart-compatible".into(),
            routing: ModelRouting::External {
                provider: "fixture".into(),
            },
            context_window_tokens: Some(200_000),
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        }),
    }
}

fn authored_output() -> Value {
    json!({"type":"content","value":[
        {"type":"text","text":"Screenshot captured.","providerOptions":{"openaiCompatible":{"trace":"text"},"openai":{"trace":"wrong"}}},
        {"type":"file","mediaType":"image/png","filename":"screen.png","data":{"type":"data","data":"AAECAw=="},"providerOptions":{"openaiCompatible":{"trace":"inline"}}},
        {"type":"file","mediaType":"image/webp","data":{"type":"url","url":"https://example.invalid/restored.webp"},"providerOptions":{"openaiCompatible":{"trace":"url","image_url":{"url":"https://example.invalid/restored.webp","detail":"low"}},"fixture":{"trace":"wrong"}}},
        {"type":"file","mediaType":"application/pdf","filename":"uploaded.pdf","data":{"type":"reference","reference":{"fixture":"file-restored","openai":"wrong-provider-id"}},"providerOptions":{"openaiCompatible":{"trace":"reference"},"fixture":{"trace":"wrong"}}}
    ]})
}

fn persisted_output() -> Value {
    let mut expected = authored_output();
    expected["value"][1] = json!({
        "type":"file-data","mediaType":"image/png","filename":"screen.png","data":"AAECAw==",
        "providerOptions":{"openaiCompatible":{"trace":"inline"}}
    });
    expected
}

fn structured_content() -> Value {
    json!([
        {"type":"text","text":"Screenshot captured.","trace":"text"},
        {"type":"image_url","image_url":{"url":"data:image/png;base64,AAECAw=="},"trace":"inline"},
        {"type":"image_url","image_url":{"url":"https://example.invalid/restored.webp","detail":"low"},"trace":"url"},
        {"type":"file","file":{"file_id":"file-restored"},"trace":"reference"}
    ])
}

fn tool_output(history: &[ModelMessage]) -> Value {
    history
        .iter()
        .find_map(|message| {
            let ModelMessage::Tool { content, .. } = message else {
                return None;
            };
            content.iter().find_map(|part| {
                let ToolContentPart::ToolResult {
                    tool_call_id,
                    tool_name,
                    output,
                    ..
                } = part
                else {
                    return None;
                };
                assert_eq!(tool_call_id, "call-image");
                assert_eq!(tool_name, "inspect_image");
                Some(serde_json::to_value(output).unwrap())
            })
        })
        .expect("actual tool result in session history")
}

fn sse(delta: Value, finish: &str) -> ResponseTemplate {
    let first = json!({"id":"reply","choices":[{"index":0,"delta":delta,"finish_reason":null}]});
    let terminal = json!({"id":"reply","choices":[{"index":0,"delta":{},"finish_reason":finish}],"usage":{"prompt_tokens":2,"completion_tokens":1}});
    ResponseTemplate::new(200).set_body_raw(
        format!("data: {first}\n\ndata: {terminal}\n\ndata: [DONE]\n\n"),
        "text/event-stream",
    )
}

struct ToolThenInspect {
    calls: AtomicUsize,
    multipart: bool,
}

impl Respond for ToolThenInspect {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return sse(
                json!({"role":"assistant","tool_calls":[{
                    "index":0,"id":"call-image","type":"function",
                    "function":{"name":"inspect_image","arguments":"{}"}
                }]}),
                "tool_calls",
            );
        }
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        let tool = body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["role"] == "tool")
            .unwrap();
        let visible = if self.multipart {
            tool["content"] == structured_content()
        } else {
            tool["content"]
                .as_str()
                .and_then(|s| serde_json::from_str::<Value>(s).ok())
                == Some(authored_output()["value"].clone())
        };
        let marker = if !visible {
            "CONTENT_MISSING"
        } else if self.multipart {
            "IMAGE_VISIBLE"
        } else {
            "JSON_CONTENT_VISIBLE"
        };
        sse(json!({"role":"assistant","content":marker}), "stop")
    }
}

fn harness(
    server: &MockServer,
    multipart: bool,
    execute_calls: Arc<AtomicUsize>,
    projection_calls: Arc<AtomicUsize>,
) -> ToolLoopHarness {
    let model = DefaultModelResolver::new(EnvCredentials::default())
        .resolve_instance(&ModelInstance {
            provider: "fixture".into(),
            model_id: "image-name-does-not-enable-multipart".into(),
            base_url: Some(server.uri()),
            api_key_env: None,
            api: Some(ModelApi::ChatCompletions),
            provider_options: Some(BTreeMap::from([(
                "fixture".into(),
                object(json!({"supportsMultiPartToolContent":multipart})),
            )])),
        })
        .unwrap();
    let resolve: ResolveModelFn = Arc::new(move |_reference, _instance| {
        let model = Arc::clone(&model);
        Box::pin(async move { Ok(model) })
    });
    let mut tool = HarnessToolDefinition::new(
        "inspect_image",
        "Inspect an image.",
        object(json!({"type":"object","properties":{}})),
    );
    tool.execute = Some(HarnessToolDefinition::execute_fn(
        move |_input, _options| {
            let count = Arc::clone(&execute_calls);
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(ToolOutcome::Value(json!({"captured":true})))
            }
        },
    ));
    // The authored callback returns source content; the real harness wrapper calls
    // normalize_tool_model_output before appending the actual tool result to history.
    tool.to_model_output = Some(Arc::new(move |raw| {
        let count = Arc::clone(&projection_calls);
        Box::pin(async move {
            assert_eq!(raw, json!({"captured":true}));
            count.fetch_add(1, Ordering::SeqCst);
            Ok(authored_output())
        })
    }));
    let mut tools = HarnessToolMap::new();
    tools.insert("inspect_image".into(), tool);
    ToolLoopHarness::new(ToolLoopHarnessConfig::new(
        RunMode::Conversation,
        tools,
        resolve,
    ))
}

async fn store_and_restore(session: HarnessSession) -> HarnessSession {
    let registry = WorkflowRegistry::new();
    let name = workflow_id("adam", "multipartCheckpointFixture");
    registry.register_fn(name.clone(), |ctx, input| {
        Box::pin(async move {
            ctx.step("checkpoint", input, |_step, input| async move {
                let session: HarnessSession = serde_json::from_value(input).unwrap();
                Ok(serde_json::to_value(create_durable_session_state(&session)).unwrap())
            })
            .await
        })
    });
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("tool-content.sqlite");
    let store = Arc::new(SqliteStore::open(&database).await.unwrap());
    let engine = Engine::new(
        Arc::clone(&store) as Arc<dyn WorldStore>,
        registry,
        EngineConfig::for_deployment("multipart-fixture"),
    );
    let run = engine
        .start(
            &name,
            serde_json::to_value(session).unwrap(),
            StartOptions::default(),
        )
        .await
        .unwrap();
    let run_id = run.run_id().to_owned();
    engine.drive(&run_id).await.unwrap();
    drop(run);
    drop(engine);
    store.pool().close().await;
    drop(store);

    // A new Engine reads the real store's completed step/run output. No retained
    // in-memory HarnessSession or hand-assembled history supplies the continuation.
    let reopened = Arc::new(SqliteStore::open(&database).await.unwrap());
    let recovered = Engine::new(
        Arc::clone(&reopened) as Arc<dyn WorldStore>,
        WorkflowRegistry::new(),
        EngineConfig::for_deployment("multipart-fixture"),
    );
    let checkpoint = recovered.get_run(&run_id).return_value().await.unwrap();
    let steps = reopened.list_steps(&run_id).await.unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].step_name, "checkpoint");
    assert_eq!(steps[0].output.as_ref(), Some(&checkpoint));
    let state: DurableSessionState = serde_json::from_value(checkpoint).unwrap();
    let durable = read_durable_session(&state).unwrap();
    let restored = hydrate_durable_session(&durable, &turn_agent(), None).unwrap();
    reopened.pool().close().await;
    restored
}

#[tokio::test]
async fn restored_tool_content_reaches_the_second_actual_request_under_its_factory_policy() {
    for multipart in [false, true] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(ToolThenInspect {
                calls: AtomicUsize::new(0),
                multipart,
            })
            .mount(&server)
            .await;
        let execute_calls = Arc::new(AtomicUsize::new(0));
        let projection_calls = Arc::new(AtomicUsize::new(0));
        let first_harness = harness(
            &server,
            multipart,
            Arc::clone(&execute_calls),
            Arc::clone(&projection_calls),
        );
        let initial = create_session(
            &CreateSessionInput {
                session_id: "multipart-session".into(),
                continuation_token: "http:multipart-session".into(),
                ..Default::default()
            },
            &turn_agent(),
        )
        .unwrap();
        let first = first_harness
            .run_step(
                initial,
                Some(StepInput {
                    message: Some(UserContent::text("Inspect the screenshot.")),
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
        assert!(first.next.is_continue(), "{:?}", first.next);
        assert_eq!(execute_calls.load(Ordering::SeqCst), 1);
        assert_eq!(projection_calls.load(Ordering::SeqCst), 1);
        assert_eq!(tool_output(&first.session.history), persisted_output());
        drop(first_harness);
        let restored = store_and_restore(first.session).await;
        assert_eq!(restored.session_id, "multipart-session");
        assert_eq!(restored.continuation_token, "http:multipart-session");
        assert_eq!(tool_output(&restored.history), persisted_output());
        let fresh_harness = harness(
            &server,
            multipart,
            Arc::clone(&execute_calls),
            Arc::clone(&projection_calls),
        );
        let second = fresh_harness.run_step(restored, None).await.unwrap();
        assert!(second.next.is_park(), "{:?}", second.next);
        let marker = if multipart {
            "IMAGE_VISIBLE"
        } else {
            "JSON_CONTENT_VISIBLE"
        };
        assert!(
            serde_json::to_string(&second.session.history)
                .unwrap()
                .contains(marker)
        );
        assert_eq!(
            execute_calls.load(Ordering::SeqCst),
            1,
            "recovery must not rerun the tool"
        );
        assert_eq!(
            projection_calls.load(Ordering::SeqCst),
            1,
            "recovery must reuse normalized output"
        );
        let received = server.received_requests().await.unwrap();
        assert_eq!(received.len(), 2);
        let first_body: Value = serde_json::from_slice(&received[0].body).unwrap();
        let second_body: Value = serde_json::from_slice(&received[1].body).unwrap();
        assert!(
            first_body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|m| m["role"] != "tool")
        );
        let tool = second_body["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|m| m["role"] == "tool")
            .unwrap();
        assert_eq!(tool["tool_call_id"], "call-image");
        if multipart {
            assert_eq!(tool["content"], structured_content());
        } else {
            assert_eq!(
                serde_json::from_str::<Value>(tool["content"].as_str().unwrap()).unwrap(),
                authored_output()["value"]
            );
        }
        assert!(second_body.get("supportsMultiPartToolContent").is_none());
    }
}

#[tokio::test]
async fn old_checkpoint_content_without_metadata_keeps_its_legacy_history_tags() {
    let old_output = json!({"type":"content","value":[
        {"type":"text","text":"old text"},
        {"type":"media","mediaType":"image/png","data":"AAECAw=="},
        {"type":"file-data","mediaType":"application/pdf","filename":"old.pdf","data":"JVBERg=="}
    ]});
    let mut session = create_session(
        &CreateSessionInput {
            session_id: "old-session".into(),
            continuation_token: "http:old-session".into(),
            ..Default::default()
        },
        &turn_agent(),
    )
    .unwrap();
    session.history = serde_json::from_value(json!([
        {"role":"assistant","content":[{"type":"tool-call","toolCallId":"call-image","toolName":"inspect_image","input":{}}]},
        {"role":"tool","content":[{"type":"tool-result","toolCallId":"call-image","toolName":"inspect_image","output":old_output}]}
    ])).unwrap();
    let restored = store_and_restore(session).await;
    assert_eq!(restored.session_id, "old-session");
    assert_eq!(restored.continuation_token, "http:old-session");
    assert_eq!(tool_output(&restored.history), old_output);
}
