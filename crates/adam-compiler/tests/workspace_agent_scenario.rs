//! Port of eve's `compiler/workspace-agent.scenario.test.ts` ("Vercel workspace subagent
//! compilation").
//!
//! Like eve, each case writes a real two-member workspace to a temp directory (`agents/support`
//! authoring a workspace subagent addressed at `agents/research`) and drives the real
//! [`compile_agent`] entry point against it; `DiskProjectSource` stands in for eve's real
//! filesystem reads and [`MapAuthoredModuleLoader`] serves each authored module's default export
//! in place of a real import.

// The crate's own `CompileAgentFailure` is large by design (see `lib.rs`).
#![allow(clippy::result_large_err)]

use std::fs;
use std::sync::Arc;

use adam_compiler::compile_agent::{CompileAgentFailure, compile_agent};
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_compiler::testing::test_framework_registry;
use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_definitions::subagent::{
    RemoteAgentDefinition, SubagentExport, WorkspaceAgentDefinition, define_workspace_agent,
};
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::path;
use adam_discover::project_source::DiskProjectSource;

mod common;

use common::{assert_match_object, json};
use serde_json::json;
use tempfile::TempDir;

const MODEL: &str = "openai/gpt-5.4";

/// eve's two-member workspace fixture: `agents/support` (root config, authors the workspace
/// subagent) and `agents/research` (peer config, described as "Research product questions.").
struct Workspace {
    _dir: TempDir,
    loader: MapAuthoredModuleLoader,
    grammar: ModuleGrammar,
    support_root: String,
}

impl Workspace {
    /// `peer` is the exported subagent module addressed at the `research` workspace member.
    fn new(peer: RemoteAgentDefinition) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let root = dir.path().to_string_lossy().into_owned();
        let support_root = format!("{root}/agents/support");
        let support_agent_root = format!("{support_root}/agent");
        let research_agent_root = format!("{root}/agents/research/agent");

        fs::create_dir_all(format!("{support_agent_root}/subagents")).expect("mkdir support");
        fs::create_dir_all(&research_agent_root).expect("mkdir research");
        fs::write(
            format!("{root}/package.json"),
            r#"{"dependencies":{"eve":"*"}}"#,
        )
        .expect("write root package.json");
        fs::write(
            format!("{support_agent_root}/instructions.md"),
            "Support users.\n",
        )
        .expect("write instructions");
        fs::write(format!("{support_agent_root}/agent.ts"), "").expect("write support agent.ts");
        fs::write(format!("{support_agent_root}/subagents/research.ts"), "")
            .expect("write subagent module");
        fs::write(format!("{research_agent_root}/agent.ts"), "").expect("write research agent.ts");

        let mut loader = MapAuthoredModuleLoader::new();
        loader.insert(
            path::join2(&support_agent_root, "agent.ts"),
            ModuleNamespace::default_export(Export::Agent(Arc::new(AgentDefinition::new(MODEL)))),
        );
        loader.insert(
            path::join2(&support_agent_root, "subagents/research.ts"),
            ModuleNamespace::default_export(Export::Subagent(SubagentExport::Remote(Arc::new(
                peer,
            )))),
        );
        let mut research_config = AgentDefinition::new(MODEL);
        research_config.description = Some("Research product questions.".into());
        loader.insert(
            path::join2(&research_agent_root, "agent.ts"),
            ModuleNamespace::default_export(Export::Agent(Arc::new(research_config))),
        );

        let grammar = ModuleGrammar::eve();
        Self {
            _dir: dir,
            loader,
            grammar,
            support_root,
        }
    }

    fn compile(
        &self,
    ) -> Result<adam_compiler::compile_agent::CompileAgentResult, CompileAgentFailure> {
        let framework = test_framework_registry(&self.grammar);
        let catalog = BuiltInModelCatalog::new();
        let env = CompileEnvironment {
            framework_registry: &framework,
            source_registries: vec![],
            model_catalog: &catalog,
            authored_loader: &self.loader,
            project_source: &DiskProjectSource,
            grammar: &self.grammar,
        };
        compile_agent(&env, &self.support_root)
    }
}

fn workspace_peer(description: Option<&str>, name: &str) -> RemoteAgentDefinition {
    define_workspace_agent(WorkspaceAgentDefinition {
        description: description.map(String::from),
        forward_principal: None,
        output_schema: None,
        name: name.into(),
        tool: None,
        transport: None,
    })
}

/// "uses the addressed peer's description by default".
#[test]
fn uses_the_addressed_peers_description_by_default() {
    let workspace = Workspace::new(workspace_peer(None, "research"));
    let result = match workspace.compile() {
        Ok(result) => result,
        Err(error) => panic!("compile failed: {error}"),
    };
    let manifest = json(&result.manifest);
    assert_match_object(
        &manifest["remoteAgents"],
        &json!([{ "description": "Research product questions.", "name": "research" }]),
    );
}

/// "uses an authored description override".
#[test]
fn uses_an_authored_description_override() {
    let workspace = Workspace::new(workspace_peer(
        Some("Research urgent support escalations."),
        "research",
    ));
    let result = match workspace.compile() {
        Ok(result) => result,
        Err(error) => panic!("compile failed: {error}"),
    };
    let manifest = json(&result.manifest);
    assert_match_object(
        &manifest["remoteAgents"],
        &json!([{ "description": "Research urgent support escalations.", "name": "research" }]),
    );
}

/// "rejects an unknown peer even with a description override".
#[test]
fn rejects_an_unknown_peer_even_with_a_description_override() {
    let workspace = Workspace::new(workspace_peer(
        Some("Research urgent support escalations."),
        "missing",
    ));
    let error = match workspace.compile() {
        Ok(_) => panic!("expected the compile to fail"),
        Err(error) => error.to_string(),
    };
    assert!(
        error.contains("targets unknown workspace member \"missing\""),
        "{error}"
    );
}
