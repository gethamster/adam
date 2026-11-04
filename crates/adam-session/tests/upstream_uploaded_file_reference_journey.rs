//! AI #22466 inherited upload foundation: actual POST/files, normalization, SQLite recovery and HTTP.
//! SQLite is closed/reopened across Engine instances using the existing checkpoint API;
//! this fixture does not claim PostgreSQL, process-crash or live-model qualification.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_compiler::manifest::CompiledRuntimeModelReference;
use adam_definitions::agent::ModelRouting;
use adam_definitions::tool::ToolOutcome;
use adam_harness::{
    HarnessSession, HarnessToolDefinition, HarnessToolMap, ResolveModelFn, StepInput,
    ToolLoopHarness, ToolLoopHarnessConfig,
};
use adam_model::files::{UploadApi, UploadData, UploadFileOptions, upload_file};
use adam_model::providers::{OpenAiChatModel, openai_files::OpenAiFiles};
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
                provider: "openai".into(),
            },
            context_window_tokens: Some(200_000),
            max_output_tokens: None,
            provider_options: None,
            prompt_cache_ttl: None,
            source: None,
        }),
    }
}

fn authored_output(reference: Value) -> Value {
    json!({"type":"content","value":[
        {"type":"text","text":"Uploaded document."},
        {"type":"file","mediaType":"application/pdf","filename":"upload.pdf",
         "data":{"type":"reference","reference":reference},
         "providerOptions":{"openaiCompatible":{"trace":"upload-produced"}}}
    ]})
}
fn expected_output() -> Value {
    authored_output(json!({"openai":"file-from-actual-upload"}))
}
fn structured_content() -> Value {
    json!([
        {"type":"text","text":"Uploaded document."},
        {"type":"file","file":{"file_id":"file-from-actual-upload"},"trace":"upload-produced"}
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
                == Some(expected_output()["value"].clone())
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
    // Source example: a compatible provider explicitly named openai consumes
    // the OpenAI Files result. This does not alter the native openai.chat route.
    let model: Arc<dyn adam_model::LanguageModel> = Arc::new(
        OpenAiChatModel::new("uploaded-reference", "journey-key")
            .with_base_url(server.uri())
            .with_provider("openai", "openai")
            .with_compatible_tool_content(multipart),
    );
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
    let upload_base = server.uri();
    tool.to_model_output = Some(Arc::new(move |raw| {
        let upload_base = upload_base.clone();
        let count = Arc::clone(&projection_calls);
        Box::pin(async move {
            assert_eq!(raw, json!({"captured":true}));
            count.fetch_add(1, Ordering::SeqCst);
            let client = OpenAiFiles::new("journey-key").with_base_url(upload_base);
            let mut options =
                UploadFileOptions::new(UploadData::Text("%PDF journey payload".into()));
            options.filename = Some("upload.pdf".into());
            options.provider_options = Some(object(json!({"openai":{"purpose":"user_data"}})));
            let uploaded = upload_file(UploadApi::Files(&client), options).await?;
            Ok(authored_output(
                serde_json::to_value(uploaded.provider_reference).unwrap(),
            ))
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
async fn upload_produced_reference_survives_sqlite_restore_without_uploading_again() {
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
        Mock::given(method("POST"))
            .and(path("/files"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"id":"file-from-actual-upload"})),
            )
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
        assert_eq!(tool_output(&first.session.history), expected_output());
        drop(first_harness);
        let restored = store_and_restore(first.session).await;
        assert_eq!(restored.session_id, "multipart-session");
        assert_eq!(restored.continuation_token, "http:multipart-session");
        assert_eq!(tool_output(&restored.history), expected_output());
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
        let uploads: Vec<_> = received
            .iter()
            .filter(|r| r.url.path() == "/files")
            .collect();
        let chats: Vec<_> = received
            .iter()
            .filter(|r| r.url.path() == "/chat/completions")
            .collect();
        assert_eq!(uploads.len(), 1, "restore must never replay the upload");
        assert_eq!(chats.len(), 2);
        assert_eq!(uploads[0].headers["authorization"], "Bearer journey-key");
        assert!(
            uploads[0]
                .body
                .windows(b"%PDF journey payload".len())
                .any(|w| w == b"%PDF journey payload")
        );
        let first_body: Value = serde_json::from_slice(&chats[0].body).unwrap();
        let second_body: Value = serde_json::from_slice(&chats[1].body).unwrap();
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
                expected_output()["value"]
            );
        }
        assert!(second_body.get("supportsMultiPartToolContent").is_none());
    }
}
