//! Shared helpers: a memory-compiled agent the runtime can resolve.

#![allow(dead_code)]

pub mod disk_app;

use std::sync::Arc;

use adam_compiler::compile_from_memory::{
    CompileFromMemoryInput, CompileFromMemoryResult, CompileFromMemorySkillInput,
    compile_from_memory,
};
use adam_compiler::framework_sources::create_framework_registry;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::source_graph::AgentSourceRegistry;
use adam_compiler::testing::{framework_slot_export, memory_wrapper_template_loader};
use adam_definitions::Export;

/// The compiler's test framework registry, with its stub channels replaced by real
/// `define_channel` values so the runtime can resolve the compiled graph.
pub fn framework_registry() -> AgentSourceRegistry {
    use adam_channel::define_channel::{ChannelDefinition, define_channel};
    use adam_channel::http::ChannelResponse;
    use adam_channel::routes::get;
    create_framework_registry(
        "0.0.0-test",
        ".ts",
        &|slot| {
            let export = match slot.strip_prefix("channels/") {
                Some(name) => {
                    let path = if name == "home" {
                        "/".to_string()
                    } else {
                        format!("/{name}")
                    };
                    Export::Channel(define_channel(ChannelDefinition::<()>::new(vec![get(
                        &path,
                        |_, _| async { Ok(ChannelResponse::ok_json(&serde_json::json!({}))) },
                    )])))
                }
                None => framework_slot_export(slot)?,
            };
            Some(Arc::new(move |_| {
                Ok(ModuleNamespace::default_export(export.clone()))
            }))
        },
        memory_wrapper_template_loader(),
    )
    .unwrap()
}

pub fn compile(skills: Vec<CompileFromMemorySkillInput>) -> CompileFromMemoryResult {
    let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
    input.agent_root = Some("/tmp/app/agent".into());
    input.app_root = Some("/tmp/app".into());
    input.name = Some("test-agent".into());
    input.skills = skills;
    compile_from_memory(&framework_registry(), &BuiltInModelCatalog::new(), input).unwrap()
}
