//! Compiles a synthetic application from in-memory definitions (`compiler/compile-from-memory.ts`).

use std::sync::Arc;

use adam_definitions::Export;
use adam_definitions::agent::{AgentDefinition, Limits};
use adam_definitions::skill::SkillDefinition;
use adam_definitions::tool::{ToolDefinition, ToolError, ToolExecuteFn};
use adam_discover::manifest::{CreateAgentSourceManifestInput, create_agent_source_manifest};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_source::MemoryProjectSource;
use adam_protocol::JsonObject;

use crate::error::CompileResult;
use crate::loader::MapAuthoredModuleLoader;
use crate::manifest::CompiledAgentManifest;
use crate::model_catalog::ModelCatalog;
use crate::module_map::{CompiledModuleMap, create_programmatic_compiled_module_map};
use crate::normalize_helpers::CompileEnvironment;
use crate::normalize_manifest::compile_agent_manifest;
use crate::source_graph::{
    AgentSourceRegistry, ProgrammaticAgentModule, ProgrammaticAgentSource, SourceApplyTo,
    create_agent_source_registry,
};

pub struct CompileFromMemoryToolInput {
    pub name: String,
    pub description: Option<String>,
    pub input_schema: Option<JsonObject>,
    pub output_schema: Option<JsonObject>,
    pub execute: Option<ToolExecuteFn>,
    pub approval: Option<adam_definitions::approval::Approval>,
}

impl CompileFromMemoryToolInput {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: None,
            input_schema: None,
            output_schema: None,
            execute: None,
            approval: None,
        }
    }
}

pub struct CompileFromMemorySkillInput {
    pub name: String,
    pub description: String,
    pub markdown: Option<String>,
}

pub struct CompileFromMemoryInput {
    pub agent: Option<AgentDefinition>,
    pub name: Option<String>,
    pub app_root: Option<String>,
    pub agent_root: Option<String>,
    pub model: String,
    pub limits: Option<Limits>,
    pub output_schema: Option<JsonObject>,
    pub revision: Option<String>,
    pub modules: Vec<ProgrammaticAgentModule>,
    pub tools: Vec<CompileFromMemoryToolInput>,
    pub skills: Vec<CompileFromMemorySkillInput>,
    /// Module grammar deciding the synthetic module extensions (defaults to eve's `.ts`).
    pub grammar: Option<ModuleGrammar>,
}

impl CompileFromMemoryInput {
    pub fn model(model: impl Into<String>) -> Self {
        Self {
            agent: None,
            name: None,
            app_root: None,
            agent_root: None,
            model: model.into(),
            limits: None,
            output_schema: None,
            revision: None,
            modules: vec![],
            tools: vec![],
            skills: vec![],
            grammar: None,
        }
    }
}

pub struct CompileFromMemoryResult {
    pub manifest: CompiledAgentManifest,
    pub module_map: CompiledModuleMap,
    pub registry: AgentSourceRegistry,
}

/// Compiles a synthetic application by registering one ordinary programmatic source.
pub fn compile_from_memory(
    framework_registry: &AgentSourceRegistry,
    model_catalog: &dyn ModelCatalog,
    input: CompileFromMemoryInput,
) -> CompileResult<CompileFromMemoryResult> {
    let grammar = input.grammar.clone().unwrap_or_else(ModuleGrammar::eve);
    let ext = grammar.primary_extension;
    let app_root = input
        .app_root
        .clone()
        .unwrap_or_else(|| "/virtual/eve-memory-app".to_string());
    let agent_root = input
        .agent_root
        .clone()
        .unwrap_or_else(|| format!("{app_root}/agent"));
    let name = input
        .name
        .clone()
        .unwrap_or_else(|| "memory-agent".to_string());
    let source_id = format!("memory:{name}");
    let config = Arc::new(input.agent.unwrap_or_else(|| {
        let mut agent = AgentDefinition::new(input.model.as_str());
        agent.limits = input.limits;
        agent.output_schema = input.output_schema.clone();
        agent
    }));
    let mut modules = vec![ProgrammaticAgentModule::default_export(
        format!("agent{ext}"),
        {
            let config = Arc::clone(&config);
            move || Ok(Export::Agent(Arc::clone(&config)))
        },
    )];
    modules.extend(input.modules);
    for tool in input.tools {
        let (tool_name, definition) = create_memory_tool_definition(tool);
        modules.push(ProgrammaticAgentModule::default_export(
            format!("tools/{tool_name}{ext}"),
            move || Ok(Export::Tool(Arc::clone(&definition))),
        ));
    }
    for skill in input.skills {
        let definition = Arc::new(SkillDefinition {
            description: skill.description,
            license: None,
            markdown: skill
                .markdown
                .unwrap_or_else(|| format!("# {}\n", skill.name)),
            metadata: None,
            files: None,
        });
        modules.push(ProgrammaticAgentModule::default_export(
            format!("skills/{}{ext}", skill.name),
            {
                let definition = Arc::clone(&definition);
                move || Ok(Export::Skill(Arc::clone(&definition)))
            },
        ));
    }
    let registry = create_agent_source_registry(
        vec![(
            SourceApplyTo::Root,
            ProgrammaticAgentSource {
                id: source_id,
                modules,
                revision: input.revision.unwrap_or_else(|| {
                    format!("memory-generation:{}", adam_protocol::ulid::create_ulid())
                }),
            },
        )],
        vec![],
    )?;
    let discovered = create_agent_source_manifest(CreateAgentSourceManifestInput {
        agent_id: Some(name),
        agent_root,
        app_root,
        ..Default::default()
    });
    let loader = MapAuthoredModuleLoader::new();
    let project_source =
        MemoryProjectSource::from_files::<[(String, String); 0], String, String>([]);
    let env = CompileEnvironment {
        framework_registry,
        source_registries: vec![&registry],
        model_catalog,
        authored_loader: &loader,
        project_source: &project_source,
        grammar: &grammar,
    };
    let mut diagnostics = Vec::new();
    let manifest = compile_agent_manifest(&discovered, &env, &mut diagnostics)?;
    let module_map = create_programmatic_compiled_module_map(
        &manifest,
        &[framework_registry, &registry],
        &loader,
    )?;
    Ok(CompileFromMemoryResult {
        manifest,
        module_map,
        registry,
    })
}

fn create_memory_tool_definition(
    input: CompileFromMemoryToolInput,
) -> (String, Arc<ToolDefinition>) {
    let name = input.name.clone();
    let missing_name = name.clone();
    let execute: ToolExecuteFn = input.execute.unwrap_or_else(|| {
        Arc::new(move |_input, _ctx| {
            let name = missing_name.clone();
            Box::pin(async move {
                Err(ToolError::message(format!(
                    "Memory tool \"{name}\" has no installed executor."
                )))
            })
        })
    });
    let mut schema = JsonObject::new();
    schema.insert("additionalProperties".into(), true.into());
    schema.insert("type".into(), "object".into());
    let mut definition = ToolDefinition::new(
        input
            .description
            .unwrap_or_else(|| format!("{name} test tool.")),
        input.input_schema.unwrap_or(schema),
        execute,
    );
    definition.output_schema = input.output_schema;
    definition.approval = input.approval;
    (name, Arc::new(definition))
}
