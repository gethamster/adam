use super::*;
use crate::connections::{
    ConnectionRegistryAccess, ConnectionSummary, ConnectionToolCall, ConnectionToolError,
    StartedAuthorization,
};
use adam_context::{ContextContainer, scoped, share};
use adam_definitions::{
    BoxFuture,
    approval::Approval,
    connection::{ConnectionAuthError, ConnectionToolMetadata},
};
use parking_lot::Mutex;
use serde_json::json;
struct Registry {
    names: Vec<String>,
    protected: bool,
    interactive: bool,
    completed_now: bool,
    failure: Option<&'static str>,
    raw: JsonValue,
    approval: Option<Approval>,
    policy_enabled: Mutex<bool>,
    version: Mutex<u32>,
    starts: Mutex<usize>,
    executed: Mutex<Vec<(String, String, JsonValue, String)>>,
    completed: Mutex<Vec<String>>,
    metadata_delay: Option<std::time::Duration>,
    execution_delay: Option<std::time::Duration>,
    execution_abort: Mutex<Option<adam_definitions::context::CancelToken>>,
}
impl Registry {
    fn new(names: &[&str], protected: bool) -> Arc<Self> {
        Arc::new(Self {
            names: names.iter().map(|n| n.to_string()).collect(),
            protected,
            interactive: true,
            completed_now: false,
            failure: None,
            raw: json!({"content":[{"type":"text","text":"client text"}],"structuredContent":{"rows":[1]},"_meta":{"private":true}}),
            approval: None,
            policy_enabled: Mutex::new(true),
            version: Mutex::new(1),
            starts: Mutex::new(0),
            executed: Mutex::new(vec![]),
            completed: Mutex::new(vec![]),
            metadata_delay: None,
            execution_delay: None,
            execution_abort: Mutex::new(None),
        })
    }
}
impl ConnectionRegistryAccess for Registry {
    fn connection_names(&self) -> Vec<String> {
        self.names.clone()
    }
    fn connections(&self) -> Vec<ConnectionSummary> {
        self.names
            .iter()
            .map(|n| ConnectionSummary {
                connection_name: n.clone(),
                description: format!("{n} services"),
                instance_id: Some(format!("{n}:{}", *self.version.lock())),
                url: None,
            })
            .collect()
    }
    fn tool_metadata(
        &self,
        name: &str,
    ) -> BoxFuture<'_, Result<Vec<ConnectionToolMetadata>, ConnectionToolError>> {
        let result = if self.protected {
            Err(ConnectionToolError::Authorization(
                ConnectionAuthError::required(name),
            ))
        } else {
            Ok(["list_issues", "list_comments", "create_issue"]
                .into_iter()
                .map(|n| ConnectionToolMetadata {
                    name: n.into(),
                    description: n.into(),
                    input_schema: serde_json::from_value(
                        json!({"type":"object","properties":{"id":{"type":"integer","default":2}}}),
                    )
                    .unwrap(),
                    output_schema: None,
                    annotations: None,
                })
                .collect())
        };
        let delay = self.metadata_delay;
        Box::pin(async move {
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            result
        })
    }
    fn execute_tool(
        &self,
        name: &str,
        tool: &str,
        input: JsonValue,
        call: ConnectionToolCall,
    ) -> BoxFuture<'_, Result<JsonValue, ConnectionToolError>> {
        *self.execution_abort.lock() = Some(call.abort.clone());
        self.executed
            .lock()
            .push((name.into(), tool.into(), input, call.call_id));
        let result = match self.failure {
            Some("auth") => Err(ConnectionToolError::Authorization(
                ConnectionAuthError::required(name),
            )),
            Some(message) => Err(ConnectionToolError::Other(message.into())),
            None => Ok(self.raw.clone()),
        };
        let delay = self.execution_delay;
        Box::pin(async move {
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            result
        })
    }
    fn projects_model_output(&self, name: &str) -> bool {
        name != "api"
    }
    fn connection_approval(&self, _: &str) -> Option<Approval> {
        if *self.policy_enabled.lock() {
            self.approval.clone()
        } else {
            None
        }
    }
    fn can_start_authorization(&self, _: &str) -> BoxFuture<'_, Result<bool, ConnectionAuthError>> {
        let value = self.interactive;
        Box::pin(async move { Ok(value) })
    }
    fn start_authorization(
        &self,
        name: &str,
    ) -> BoxFuture<'_, Option<Result<StartedAuthorization, ConnectionAuthError>>> {
        *self.starts.lock() += 1;
        let challenge=serde_json::from_value(json!({"name":name,"instanceId":name,"challenge":{"url":"https://example.test/sign-in"},"hookUrl":"https://agent.test/callback"})).unwrap();
        Box::pin(async move {
            Some(Ok(StartedAuthorization {
                challenges: vec![challenge],
            }))
        })
    }
    fn complete_pending_authorization(
        &self,
        name: &str,
    ) -> BoxFuture<'_, Result<bool, ConnectionAuthError>> {
        self.completed.lock().push(name.into());
        let value = self.completed_now;
        Box::pin(async move { Ok(value) })
    }
}
async fn within<T>(registry: Arc<Registry>, f: impl Future<Output = T>) -> T {
    let ctx = share(ContextContainer::new());
    ctx.lock().set_virtual_context(
        &CONNECTION_REGISTRY_KEY,
        registry as Arc<dyn ConnectionRegistryAccess>,
    );
    scoped(ctx, f).await
}
fn value(outcome: ToolOutcome) -> JsonValue {
    match outcome {
        ToolOutcome::Value(v) => v,
        _ => panic!("unexpected sign-in"),
    }
}
#[tokio::test]
async fn fixed_tool_definitions_exist_for_an_empty_registry_and_never_embed_catalog_names() {
    let empty = within(Registry::new(&[], false), resolve_connection_tools())
        .await
        .unwrap();
    let DynamicToolResult::Map(empty) = empty else {
        panic!("registry presence must expose both fixed tools")
    };
    let listed = within(
        Registry::new(&["private_team"], false),
        resolve_connection_tools(),
    )
    .await
    .unwrap();
    let DynamicToolResult::Map(listed) = listed else {
        panic!("tools expected")
    };
    assert_eq!(
        empty.keys().collect::<Vec<_>>(),
        vec!["connection_execute", "connection_search"]
    );
    for name in empty.keys() {
        assert_eq!(empty[name].description, listed[name].description);
        assert_eq!(empty[name].input_schema, listed[name].input_schema);
        assert!(!listed[name].description.contains("private_team"));
    }
    let ctx = share(ContextContainer::new());
    assert!(matches!(
        scoped(ctx, resolve_connection_tools()).await.unwrap(),
        DynamicToolResult::None
    ));
}
#[tokio::test]
async fn plain_search_reports_sign_in_without_starting_it_and_targets_callback_completion() {
    let registry = Registry::new(&["a", "b"], true);
    let result = value(
        within(
            registry.clone(),
            search_connection_tools(json!({"connection":"b"})),
        )
        .await
        .unwrap(),
    );
    assert_eq!(result["unavailable"][0]["connection"], "b");
    assert_eq!(result["unavailable"][0]["requiresSignIn"], true);
    assert_eq!(*registry.starts.lock(), 0);
    assert_eq!(*registry.completed.lock(), vec!["b"]);
}
#[tokio::test]
async fn sign_in_requires_one_named_connection_and_returns_only_that_challenge() {
    let registry = Registry::new(&["a", "b"], true);
    assert!(
        within(
            registry.clone(),
            search_connection_tools(json!({"signIn":true}))
        )
        .await
        .is_err()
    );
    assert_eq!(*registry.starts.lock(), 0);
    let result = within(
        registry.clone(),
        search_connection_tools(json!({"connection":"b","signIn":true})),
    )
    .await
    .unwrap();
    let ToolOutcome::Authorization(signal) = result else {
        panic!("sign-in required")
    };
    assert_eq!(signal.challenges.len(), 1);
    assert_eq!(signal.challenges[0].name, "b");
    assert_eq!(*registry.starts.lock(), 1);
}
#[tokio::test]
async fn search_pages_ranked_signatures_with_a_total_and_rejects_unknown_connection() {
    let registry = Registry::new(&["issues"], false);
    let result = value(
        within(
            registry.clone(),
            search_connection_tools(json!({"query":"list","offset":1,"limit":1})),
        )
        .await
        .unwrap(),
    );
    assert_eq!(result["total"], 2);
    assert_eq!(result["tools"].as_array().unwrap().len(), 1);
    assert!(
        result["tools"][0]["signature"]
            .as_str()
            .unwrap()
            .contains("id?: number")
    );
    assert!(
        within(
            registry,
            search_connection_tools(json!({"connection":"unknown"}))
        )
        .await
        .err()
        .expect("unknown connection must fail")
        .to_string()
        .contains("issues")
    );
}

struct CallContext {
    abort: adam_definitions::context::CancelToken,
    session: adam_definitions::context::SessionInfo,
}
impl adam_definitions::context::SessionContext for CallContext {
    fn session(&self) -> &adam_definitions::context::SessionInfo {
        &self.session
    }
    fn get_sandbox(
        &self,
    ) -> BoxFuture<'_, Result<Arc<dyn adam_definitions::sandbox::RuntimeSandboxSession>, BoxError>>
    {
        Box::pin(async { Err("no sandbox".into()) })
    }
    fn get_skill(
        &self,
        _: &str,
    ) -> Result<Box<dyn adam_definitions::skill::SkillHandle>, BoxError> {
        Err("no skills".into())
    }
}
impl adam_definitions::tool::ToolContext for CallContext {
    fn abort(&self) -> &adam_definitions::context::CancelToken {
        &self.abort
    }
    fn call_id(&self) -> &str {
        "parent-call"
    }
    fn tool_name(&self) -> &str {
        "connection_execute"
    }
    fn get_token(
        &self,
        _: adam_definitions::connection::ToolAuthProvider,
        _: Option<adam_definitions::connection::ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<adam_definitions::connection::TokenResult, ConnectionAuthError>> {
        Box::pin(async { Err(ConnectionAuthError::required("test")) })
    }
    fn require_auth(
        &self,
        _: adam_definitions::connection::ToolAuthProvider,
        _: Option<adam_definitions::connection::ToolAuthOptions>,
    ) -> ToolError {
        ToolError::message("no tool auth")
    }
}
fn call_context() -> Arc<dyn adam_definitions::tool::ToolContext> {
    Arc::new(CallContext {
        abort: adam_definitions::context::CancelToken::new(),
        session: adam_definitions::context::SessionInfo {
            id: "session".into(),
            auth: Default::default(),
            turn: adam_protocol::SessionTurn {
                id: "turn".into(),
                sequence: 0,
            },
            parent: None,
        },
    })
}
async fn execute(input: JsonValue) -> Result<ToolOutcome, ToolError> {
    let DynamicToolResult::Map(tools) =
        resolve_connection_tools().await.map_err(ToolError::Other)?
    else {
        panic!("tools expected")
    };
    let adam_definitions::tool::ToolExecution::Inline(run) = &tools["connection_execute"].execution
    else {
        panic!("inline")
    };
    run(input, call_context()).await
}
#[tokio::test]
async fn execute_validates_and_defaults_before_effect_and_reports_converted_nested_result() {
    let registry = Registry::new(&["issues"], false);
    within(registry.clone(), async {
        assert!(
            execute(json!({"connection":"issues","tool":"list_issues","input":{"id":"bad"}}))
                .await
                .is_err()
        );
        assert!(registry.executed.lock().is_empty());
        let result = value(
            execute(json!({"connection":"issues","tool":"list_issues"}))
                .await
                .unwrap(),
        );
        assert_eq!(result, json!({"rows":[1]}));
        assert_eq!(
            *registry.executed.lock(),
            vec![(
                "issues".into(),
                "list_issues".into(),
                json!({"id":2}),
                "parent-call".into()
            )]
        );
        let nested = adam_context::nested_actions::take_nested_tool_actions("parent-call");
        assert_eq!(nested.len(), 1);
        assert_eq!(nested[0].tool_name, "issues__list_issues");
        assert_eq!(nested[0].input["id"], 2);
        assert_eq!(nested[0].output, result);
        assert!(!nested[0].is_error);
    })
    .await;
}
#[tokio::test]
async fn execute_auth_does_not_repeat_an_effect_or_report_it_as_a_nested_failure() {
    let registry = Registry::new(&["issues"], true);
    within(registry.clone(), async {
        let result = execute(json!({"connection":"issues","tool":"list_issues"}))
            .await
            .unwrap();
        assert!(matches!(result, ToolOutcome::Authorization(_)));
        assert_eq!(*registry.starts.lock(), 1);
        assert!(registry.executed.lock().is_empty());
        assert!(adam_context::nested_actions::take_nested_tool_actions("parent-call").is_empty());
    })
    .await;
}
#[tokio::test]
async fn execute_preserves_openapi_json_and_suggests_closest_exact_tool_names() {
    let registry = Registry::new(&["api"], false);
    within(registry.clone(), async {
        let result = value(
            execute(json!({"connection":"api","tool":"list_issues","input":{}}))
                .await
                .unwrap(),
        );
        assert_eq!(
            result["_meta"]["private"], true,
            "OpenAPI JSON is its programmatic data"
        );
        let error = execute(json!({"connection":"api","tool":"list_issue"}))
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("Closest tools:"));
        assert!(error.contains("list_issues"));
        assert_eq!(registry.executed.lock().len(), 1);
    })
    .await;
}

#[path = "connection_tools_approval_tests.rs"]
mod approval_tests;

#[tokio::test]
async fn fixed_execute_projection_and_labels_are_stamped_for_durable_replay() {
    within(Registry::new(&["issues"], false), async {
        let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
            panic!("tools expected")
        };
        let tool = &tools["connection_execute"];
        let projected = (tool
            .to_model_output
            .as_ref()
            .expect("fixed execute projects converted media"))(
            json!([{"type":"image","data":"YQ==","mimeType":"image/png","_meta":{"private":true}}]),
        )
        .await
        .unwrap();
        let wire = serde_json::to_value(projected).unwrap();
        assert_eq!(wire["value"][0]["type"], "file");
        assert!(!wire.to_string().contains("private"));
        let callbacks = tool.durable_callbacks.as_ref().unwrap();
        assert!(callbacks.to_model_output.is_some());
        assert!(callbacks.label.as_ref().unwrap().start.is_some());
        assert_eq!(
            (tool.label.as_ref().unwrap().start.as_ref().unwrap())(
                &json!({"connection":"issues","tool":"list_issues"})
            ),
            "issues__list_issues"
        );
    })
    .await;
}

#[tokio::test]
async fn search_cannot_loop_sign_in_after_a_fresh_callback_or_offer_unsupported_sign_in() {
    let mut registry = Registry::new(&["issues"], true);
    Arc::get_mut(&mut registry).unwrap().completed_now = true;
    let error = within(
        registry.clone(),
        search_connection_tools(json!({"connection":"issues","signIn":true})),
    )
    .await
    .err()
    .unwrap();
    assert!(
        error
            .to_string()
            .contains("immediately after authorization")
    );
    assert_eq!(*registry.starts.lock(), 0);
    let mut registry = Registry::new(&["issues"], true);
    Arc::get_mut(&mut registry).unwrap().interactive = false;
    let result = value(
        within(registry.clone(), search_connection_tools(json!({})))
            .await
            .unwrap(),
    );
    assert!(result["unavailable"][0].get("requiresSignIn").is_none());
    assert!(
        within(
            registry.clone(),
            search_connection_tools(json!({"connection":"issues","signIn":true}))
        )
        .await
        .is_err()
    );
    assert_eq!(*registry.starts.lock(), 0);
}
#[tokio::test]
async fn effect_auth_errors_park_without_retry_and_provider_errors_record_one_nested_failure() {
    for failure in ["auth", "provider refused"] {
        let mut registry = Registry::new(&["issues"], false);
        Arc::get_mut(&mut registry).unwrap().failure = Some(failure);
        within(registry.clone(), async {
            let result = execute(json!({"connection":"issues","tool":"list_issues"})).await;
            assert_eq!(
                registry.executed.lock().len(),
                1,
                "never repeat the attempted remote effect"
            );
            let nested = adam_context::nested_actions::take_nested_tool_actions("parent-call");
            if failure == "auth" {
                assert!(matches!(result.unwrap(), ToolOutcome::Authorization(_)));
                assert!(nested.is_empty());
                assert_eq!(*registry.starts.lock(), 1);
            } else {
                assert!(result.is_err());
                assert_eq!(nested.len(), 1);
                assert!(nested[0].is_error);
                assert_eq!(nested[0].output, "provider refused");
            }
        })
        .await;
    }
}
#[tokio::test]
async fn mcp_error_results_become_errors_with_converted_nested_observations() {
    let mut registry = Registry::new(&["issues"], false);
    Arc::get_mut(&mut registry).unwrap().raw = json!({"isError":true,"content":[{"type":"text","text":"cannot find item"}],"_meta":{"private":"client-only"}});
    within(registry, async {
        let error = execute(json!({"connection":"issues","tool":"list_issues"}))
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("cannot find item"));
        assert!(!error.to_string().contains("client-only"));
        let nested = adam_context::nested_actions::take_nested_tool_actions("parent-call");
        assert_eq!(nested.len(), 1);
        assert!(nested[0].is_error);
        assert_eq!(nested[0].output, "cannot find item");
    })
    .await;
}

#[path = "connection_tools_deadline_tests.rs"]
mod deadline_tests;
