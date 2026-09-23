//! Port of eve's `test/resolve-agent.test.ts` ("resolveAgent").
//!
//! eve compiles from memory against its real framework sources and resolves the root agent.
//! Here `compile_from_memory` runs against adam's real framework registry (`adam-tools`' framework
//! tools and the facade's framework channels), which is why this lives in the facade crate.
//!
//! eve's framework sandbox resolves with a concrete backend object; adam's framework sandbox
//! carries none (the deployment's default backend is substituted at session start), so the first
//! case checks the sandbox module and not a backend. eve's "live standard-schema validator" (a zod
//! schema whose parse fills defaults) is, in adam, the tool definition's own typed input parsing:
//! the resolved tool must be the linked definition itself, whose execute applies the defaults.

use std::sync::Arc;

use adam_compiler::compile_from_memory::{
    CompileFromMemoryInput, CompileFromMemoryToolInput, compile_from_memory,
};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::source_graph::{AgentSourceOwner, AgentSourceRegistry, ProgrammaticAgentModule};
use adam_compiler::testing::object_schema;
use adam_definitions::connection::{
    ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider,
};
use adam_definitions::context::{CancelToken, SessionContext, SessionInfo};
use adam_definitions::sandbox::RuntimeSandboxSession;
use adam_definitions::skill::{SkillDefinition, SkillHandle};
use adam_definitions::tool::{ToolContext, ToolDefinition, ToolError, ToolExecution, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture, Export};
use adam_runtime::resolve_agent::{ResolveAgentInput, resolve_agent};
use adam_runtime::types::ResolvedToolDefinition;
use serde_json::{Value, json};

fn framework() -> AgentSourceRegistry {
    adam::tools::framework::framework_registry(".ts", &adam::channels::framework_channel_export)
        .unwrap()
}

/// eve's `{ messages: [], toolCallId: "call_1" }`.
struct CallContext {
    session: SessionInfo,
    abort: CancelToken,
}

impl SessionContext for CallContext {
    fn session(&self) -> &SessionInfo {
        &self.session
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async { Err("no sandbox in this test".into()) })
    }
    fn get_skill(&self, _identifier: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        Err("no skills in this test".into())
    }
}

impl ToolContext for CallContext {
    fn abort(&self) -> &CancelToken {
        &self.abort
    }
    fn call_id(&self) -> &str {
        "call_1"
    }
    fn tool_name(&self) -> &str {
        "tool"
    }
    fn get_token(
        &self,
        _provider: ToolAuthProvider,
        _options: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        Box::pin(async { Err(ConnectionAuthError::required("test")) })
    }
    fn require_auth(
        &self,
        _provider: ToolAuthProvider,
        _options: Option<ToolAuthOptions>,
    ) -> ToolError {
        ToolError::message("no connections in this test")
    }
}

async fn execute(tool: &ResolvedToolDefinition, input: Value) -> Value {
    let definition = tool.definition.clone().expect("an executable tool");
    let ToolExecution::Inline(execute) = &definition.execution else {
        panic!("expected an inline tool");
    };
    let context = Arc::new(CallContext {
        session: SessionInfo {
            id: "session_1".into(),
            auth: Default::default(),
            turn: adam_protocol::SessionTurn {
                id: "turn_1".into(),
                sequence: 0,
            },
            parent: None,
        },
        abort: CancelToken::default(),
    });
    match execute(input, context).await {
        Ok(ToolOutcome::Value(value)) => value,
        other => panic!("unexpected outcome (ok: {})", other.is_ok()),
    }
}

fn resolve(
    compiled: &adam_compiler::compile_from_memory::CompileFromMemoryResult,
    module_map: &adam_compiler::module_map::CompiledModuleMap,
) -> Result<adam_runtime::types::ResolvedAgent, adam_runtime::error::ResolveAgentError> {
    resolve_agent(ResolveAgentInput {
        resources: &compiled.manifest.node.resources,
        config: Some(&compiled.manifest.node.config),
        module_map,
        node_id: None,
    })
}

#[tokio::test]
async fn hydrates_the_effective_compiled_graph_and_reattaches_tool_execution() {
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.name = Some("weather-agent".into());
    input.skills = vec![
        adam_compiler::compile_from_memory::CompileFromMemorySkillInput {
            name: "weather".into(),
            description: "Use weather data.".into(),
            markdown: None,
        },
    ];
    let mut weather = CompileFromMemoryToolInput::named("get_weather");
    weather.description = Some("Get the current weather for a city.".into());
    weather.input_schema = json!({
        "properties": { "city": { "type": "string" } },
        "required": ["city"],
        "type": "object",
    })
    .as_object()
    .cloned();
    weather.execute = Some(Arc::new(|input, _ctx| {
        Box::pin(async move { Ok(ToolOutcome::Value(input)) })
    }));
    input.tools = vec![weather];
    let compiled = compile_from_memory(&framework(), &BuiltInModelCatalog::new(), input).unwrap();

    let resolved = resolve(&compiled, &compiled.module_map).unwrap();

    let config = resolved.config.as_ref().unwrap();
    assert_eq!(config.name, "weather-agent");
    let adam_runtime::types::ResolvedAgentModel::Static(model) = &config.model else {
        panic!("expected a static model");
    };
    assert_eq!(model.id, "openai/gpt-5.4");
    let routes: Vec<(String, String)> = resolved
        .channels
        .iter()
        .map(|channel| {
            (
                serde_json::to_value(channel.method)
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_string(),
                channel.url_path.clone(),
            )
        })
        .collect();
    for expected in ["/eve/v1/health", "/eve/v1/info"] {
        assert!(
            routes
                .iter()
                .any(|(method, path)| method == "GET" && path == expected),
            "{routes:?}"
        );
    }
    assert_eq!(resolved.sandbox.source.logical_path, "sandbox.ts");
    assert!(
        resolved
            .skills
            .iter()
            .any(|skill| skill.name == "weather" && skill.description == "Use weather data.")
    );
    let weather = resolved
        .tools
        .iter()
        .find(|tool| tool.name == "get_weather")
        .unwrap();
    assert_eq!(weather.description, "Get the current weather for a city.");
    assert_eq!(weather.owner, AgentSourceOwner::Application);
    let schema = Value::Object(weather.input_schema().unwrap().clone());
    assert_eq!(
        schema["properties"],
        json!({ "city": { "type": "string" } })
    );
    assert_eq!(schema["required"], json!(["city"]));
    assert_eq!(schema["type"], "object");
    assert_eq!(
        execute(weather, json!({ "city": "Brooklyn" })).await,
        json!({ "city": "Brooklyn" })
    );
}

#[derive(serde::Deserialize, serde::Serialize)]
struct QueryInput {
    #[serde(default = "default_max_rows", rename = "maxRows")]
    max_rows: u32,
    #[serde(default = "default_sql")]
    sql: String,
}

fn default_max_rows() -> u32 {
    200
}

fn default_sql() -> String {
    "SELECT 1".into()
}

#[tokio::test]
async fn retains_live_standard_schema_validators_from_programmatic_sources() {
    let query = Arc::new(ToolDefinition::new(
        "Execute a query.",
        object_schema(),
        Arc::new(|input, _ctx| {
            Box::pin(async move {
                let parsed: QueryInput = serde_json::from_value(input)
                    .map_err(|error| ToolError::message(error.to_string()))?;
                Ok(ToolOutcome::Value(serde_json::to_value(parsed).unwrap()))
            })
        }),
    ));
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    let linked = query.clone();
    input.modules = vec![ProgrammaticAgentModule::default_export(
        "tools/query.ts",
        move || Ok(Export::Tool(linked.clone())),
    )];
    let compiled = compile_from_memory(&framework(), &BuiltInModelCatalog::new(), input).unwrap();

    let resolved = resolve(&compiled, &compiled.module_map).unwrap();
    let resolved_query = resolved
        .tools
        .iter()
        .find(|tool| tool.name == "query")
        .unwrap();

    assert!(Arc::ptr_eq(
        resolved_query.definition.as_ref().unwrap(),
        &query
    ));
    assert_eq!(
        execute(resolved_query, json!({})).await,
        json!({ "maxRows": 200, "sql": "SELECT 1" })
    );
}

#[tokio::test]
async fn rejects_an_invalid_live_export_for_a_compiled_executable_tool() {
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    let mut weather = CompileFromMemoryToolInput::named("weather");
    weather.execute = Some(Arc::new(|input, _ctx| {
        Box::pin(async move { Ok(ToolOutcome::Value(input)) })
    }));
    input.tools = vec![weather];
    let compiled = compile_from_memory(&framework(), &BuiltInModelCatalog::new(), input).unwrap();
    let source_id = compiled
        .manifest
        .node
        .resources
        .tools
        .iter()
        .find(|tool| tool.name == "weather")
        .unwrap()
        .source_id
        .clone();
    let mut invalid = compiled.module_map.clone();
    invalid.nodes.get_mut("__root__").unwrap().modules.insert(
        source_id,
        ModuleNamespace::default_export(Export::Skill(Arc::new(SkillDefinition {
            description: "Missing execute.".into(),
            license: None,
            markdown: String::new(),
            metadata: None,
            files: None,
        }))),
    );

    let Err(error) = resolve(&compiled, &invalid) else {
        panic!("a non-tool export for an executable tool is rejected");
    };
    assert!(
        error
            .to_string()
            .contains("Failed to attach the tool execute function"),
        "{error}"
    );
}
