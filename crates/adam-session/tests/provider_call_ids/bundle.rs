//! One actual compiled agent, counted inline executors and source-bound approval policy.
use std::sync::Arc;

use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::Export;
use adam_definitions::agent::{
    AgentDefinition, Experimental, Limits, SessionUsageLimit, WorkflowConfig, WorkflowRetention,
};
use adam_definitions::approval::{Approval, ApprovalResponseDecision, ApprovalStatus};
use adam_definitions::tool::{
    CompiledToolBehavior, CompiledToolHandling, ToolDefinition, ToolOutcome,
};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use serde_json::json;

use super::{Model, Resolver};

pub async fn install(model: Arc<Model>) {
    adam_session::install_default_model_resolver(Arc::new(Resolver(model.clone())));
    let framework = adam_tools::framework_registry(".ts", &|slot| {
        slot.strip_prefix("channels/").map(|name| {
            Export::Channel(adam_channel::define_channel::define_channel(
                adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                    adam_channel::routes::get(format!("/{name}"), |_, _| async {
                        Ok(adam_channel::http::ChannelResponse::ok_json(&json!({})))
                    }),
                ]),
            ))
        })
    })
    .unwrap();
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.name = Some("provider-call-identities".into());
    input.agent = Some(AgentDefinition {
        default_tools: Some(false),
        model_context_window_tokens: Some(200_000),
        limits: Some(Limits {
            session_timeout_ms: None,
            session_usage: Some(SessionUsageLimit::Off),
        }),
        experimental: Some(Experimental {
            workflow: Some(WorkflowConfig {
                retention: Some(WorkflowRetention::Default),
                ..Default::default()
            }),
        }),
        ..AgentDefinition::new("openai/gpt-5.4")
    });
    for (name, guarded) in [("effect", false), ("guarded", true)] {
        let counted = model.clone();
        let definition = ToolDefinition::new(
            format!("Count an actual {name} inline operation"),
            json!({"type":"object","properties":{"slot":{"type":"integer"}},"required":["slot"],"additionalProperties":false}).as_object().unwrap().clone(),
            Arc::new(move |input, ctx| {
                let counted = counted.clone();
                Box::pin(async move {
                    let slot = input["slot"].as_u64().expect("schema checked slot");
                    counted.effect(&ctx.session().id, slot);
                    Ok(ToolOutcome::Value(json!({"committedSlot":slot})))
                })
            }),
        );
        let approval = guarded.then(|| Approval::Configured {
            request: Arc::new(|_| Box::pin(async { Ok(ApprovalStatus::UserApproval) })),
            response: Some(Arc::new(|ctx| {
                Box::pin(async move {
                    assert_eq!(ctx.request.tool_name, "guarded");
                    assert_eq!(
                        ctx.request.principal.as_ref().unwrap().principal_id,
                        "alice"
                    );
                    Ok(if ctx.responder.principal_id == "alice" {
                        ApprovalResponseDecision::Allowed
                    } else {
                        ApprovalResponseDecision::Rejected {
                            reason: "Only the actual requester may approve this fixture call."
                                .into(),
                        }
                    })
                })
            })),
        });
        let definition = Arc::new(ToolDefinition {
            approval,
            behavior: Some(CompiledToolBehavior {
                handling: Some(CompiledToolHandling::Inline {
                    completion_on_abort_ms: 1_000,
                }),
                ..Default::default()
            }),
            ..definition
        });
        input.modules.push(ProgrammaticAgentModule::default_export(
            format!("tools/{name}.ts"),
            move || Ok(Export::Tool(definition.clone())),
        ));
    }
    let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input).unwrap();
    install_bundled_compiled_artifacts(BundledCompiledArtifacts {
        manifest: Arc::new(compiled.manifest),
        metadata: None,
        module_map: Arc::new(compiled.module_map),
    });
    adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
        &RuntimeCompiledArtifactsSource::bundled(),
        None,
    )
    .await
    .unwrap();
}
