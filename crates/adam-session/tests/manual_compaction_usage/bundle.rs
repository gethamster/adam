//! One compiled bundle and resolver install for the entire outer fixture.
use std::collections::BTreeMap;
use std::sync::Arc;

use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::Export;
use adam_definitions::agent::{
    AgentDefinition, Compaction, Experimental, Limits, SessionUsageLimit, WorkflowConfig,
    WorkflowRetention,
};
use adam_definitions::hook::{HookCancelError, HookDefinition, HookEventKey, HookHandler};
use adam_definitions::memory::{
    MemoryCompactionCompletedContext, MemoryCompactionRequestedContext, MemoryDefinition,
    MemoryNamespaceDefinition, MemoryProvider, MemoryRecallMessage, MemoryRecallResult,
    MemoryScopeDefinition, MemoryTurnStartedContext,
};
use adam_definitions::tool::{ToolDefinition, ToolExecution, ToolOutcome, WebhookOptions};
use adam_definitions::{BoxError, BoxFuture};
use adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource;
use adam_runtime::runtime_session::{BundledCompiledArtifacts, install_bundled_compiled_artifacts};
use serde_json::json;

use super::model::{Model, Resolver, Scenario};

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
    input.name = Some("manual-compaction-usage".into());
    let budget = model.clone();
    input.agent = Some(AgentDefinition {
        limits: Some(Limits {
            session_timeout_ms: None,
            session_usage: Some(SessionUsageLimit::new(move |usage| {
                budget.budget_reached(usage)
            })),
        }),
        default_tools: Some(false),
        model_context_window_tokens: Some(200_000),
        compaction: Some(Compaction {
            threshold_percent: Some(0.5),
            ..Default::default()
        }),
        experimental: Some(Experimental {
            workflow: Some(WorkflowConfig {
                retention: Some(WorkflowRetention::Default),
                ..Default::default()
            }),
        }),
        ..AgentDefinition::new("openai/gpt-5.4")
    });
    let memory = Arc::new(MemoryDefinition {
        description: Some("Observe actual accepted compaction identities".into()),
        namespace: Some(MemoryNamespaceDefinition::Static(
            "compaction-fixture".into(),
        )),
        scope: MemoryScopeDefinition::Static("alice-memory".into()),
        visibility: None,
        provider: Arc::new(CompactionMemory(model.clone())),
    });
    input.modules.push(ProgrammaticAgentModule::default_export(
        "memory/compaction.ts",
        move || Ok(Export::Memory(memory.clone())),
    ));
    let effects = model.clone();
    let effect = Arc::new(ToolDefinition::new(
        "Count an actual inline effect",
        json!({"type":"object"}).as_object().unwrap().clone(),
        Arc::new(move |_, ctx| {
            let model = effects.clone();
            Box::pin(async move {
                model.effect(&ctx.session().id);
                Ok(ToolOutcome::Value(json!({"effect":"committed"})))
            })
        }),
    ));
    input.modules.push(ProgrammaticAgentModule::default_export(
        "tools/effect.ts",
        move || Ok(Export::Tool(effect.clone())),
    ));
    let mut worker = ToolDefinition::new(
        "A real gated background task retained while the budget question waits",
        json!({"type":"object"}).as_object().unwrap().clone(),
        Arc::new(|_, _| {
            Box::pin(async { unreachable!("the worker must execute in its durable task") })
        }),
    );
    worker.execution = ToolExecution::Background {
        workflow_id: "workflow//held-budget-fixture//worker".into(),
        execute: Arc::new(|_, ctx| {
            Box::pin(async move {
                let gate = ctx.create_webhook(WebhookOptions::default())?;
                gate.get_conflict().await?;
                tokio::select! {
                    response = gate.next() => {
                        response?;
                        Ok(ToolOutcome::Value(json!("released")))
                    }
                    _ = ctx.abort().cancelled() => Err(adam_definitions::ToolError::Cancelled),
                }
            })
        }),
    };
    let worker = Arc::new(worker);
    adam_session::register_workflow_tools([&worker]);
    input.modules.push(ProgrammaticAgentModule::default_export(
        "tools/worker.ts",
        move || Ok(Export::Tool(worker.clone())),
    ));
    let observed = model.clone();
    let cancel: HookHandler = Arc::new(move |event, ctx| {
        let observed = observed.clone();
        Box::pin(async move {
            if event.event_type() != "compaction.completed" {
                return Ok(());
            }
            let id = &ctx.session.session().id;
            let before = observed.observation(id);
            let scenario = before.scenario;
            if scenario == Scenario::MemoryAuto {
                observed.hook(id, false, false);
            } else if scenario.automatic() {
                if before.completed_hooks == 0 {
                    ctx.cancel()?;
                }
                observed.hook(id, false, false);
            } else if scenario == Scenario::HookError {
                observed.hook(id, false, false);
                return Err("authored completed hook failure after paid Finish".into());
            } else {
                assert_eq!(
                    ctx.cancel(),
                    Err(HookCancelError::Ineligible),
                    "manual maintenance cannot cancel a historical or later turn"
                );
                observed.hook(id, false, true);
            }
            Ok(())
        })
    });
    let later: HookHandler = Arc::new(move |event, ctx| {
        let model = model.clone();
        Box::pin(async move {
            if event.event_type() == "compaction.completed" {
                model.hook(&ctx.session.session().id, true, false);
            }
            Ok(())
        })
    });
    for (path, handler) in [("hooks/00-cancel.ts", cancel), ("hooks/99-later.ts", later)] {
        let definition = Arc::new(HookDefinition {
            events: BTreeMap::from([(HookEventKey::Wildcard, handler)]),
        });
        input
            .modules
            .push(ProgrammaticAgentModule::default_export(path, move || {
                Ok(Export::Hook(definition.clone()))
            }));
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

struct CompactionMemory(Arc<Model>);
impl MemoryProvider for CompactionMemory {
    fn recall_turn_started(
        &self,
        context: MemoryTurnStartedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        // Ordinary memory phases retain their published coordinates and format.
        assert_eq!(
            context.operation.operation_id,
            format!(
                "eve-memory-operation-v1:{}:{}:{}:turn.started:{}",
                context.operation.session.session().id,
                context.turn.sequence,
                context.turn.id,
                context.operation.slot
            )
        );
        Box::pin(async { Ok(None) })
    }
    fn capture_compaction_requested(
        &self,
        context: MemoryCompactionRequestedContext,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.0
            .record_memory(&context.operation, "requested", context.turn.as_ref());
        Box::pin(async { Ok(()) })
    }
    fn recall_compaction_completed(
        &self,
        context: MemoryCompactionCompletedContext,
    ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
        let count = self
            .0
            .record_memory(&context.operation, "completed", context.turn.as_ref());
        Box::pin(async move {
            Ok(Some(vec![MemoryRecallMessage {
                id: Some("latest-compaction".into()),
                content: format!("MEMORY-COMPACTION-{count}"),
            }]))
        })
    }
    fn has_compaction_recall(&self) -> bool {
        true
    }
    fn has_capture(&self) -> bool {
        true
    }
}
