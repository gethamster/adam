//! Port of eve's `test/scenarios/add-to-chat.scenario.test.ts`
//! ("installs an addressed addition without a review and makes it available to the agent").
//!
//! eve installs a `registry:file` item fetched over real HTTP (a local `node:http` server) with
//! `runRegistryFlow({appRoot, initialAddress})`, then runs `compileAgent` and reads
//! `getCompiledRuntimeAgentBundle(...).resolvedAgent.skills`. adam's direct equivalent of the
//! addressed-install path is `adam_setup::flows::registry::run_registry_flow` with
//! `RegistryFlowInput::initial_address` set, run against `adam_registry::RealIo` (real `reqwest`
//! HTTP, matching eve's real server) so `add_item` fetches the item over the loopback server below.
//! The compiled bundle equivalent is the compiled manifest's own `skills` list (each entry already
//! carries the resolved runtime `name`, `crates/adam-compiler/src/normalize_skill.rs`'s
//! `skill_name`), which is what a runtime resolve (`adam_runtime::resolve_agent`) would also read
//! from, so checking it here avoids pulling `adam-runtime` into `adam-cli`'s dependency graph for
//! one assertion. Compiling from a disk app root reuses the pattern from
//! `adam-runtime/tests/compiled_artifacts_bootstrap_scenario.rs`.

use std::sync::Arc;

use adam_compiler::artifacts::CompilerArtifactLocations;
use adam_compiler::compile_agent::compile_agent_in_workspace;
use adam_compiler::loader::MapAuthoredModuleLoader;
use adam_compiler::model_catalog::BuiltInModelCatalog;
use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::normalize_helpers::CompileEnvironment;
use adam_compiler::testing::test_framework_registry;
use adam_definitions::Export;
use adam_definitions::agent::AgentDefinition;
use adam_discover::module_grammar::ModuleGrammar;
use adam_discover::project_source::DiskProjectSource;

use adam_registry::{RealIo, RegistryConfig};
use adam_setup::flows::registry::{
    RegistryFlowDeps, RegistryFlowInput, RegistryFlowOutcome, run_registry_flow,
};
use adam_setup::flows::registry_session::RegistrySessionDeps;
use adam_setup::prompter::headless::HeadlessPrompter;
use adam_setup::registry_setup::RegistrySetupOutcome;
use adam_setup::step::Signal;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Serves `body` over real loopback HTTP for every request, ignoring the request itself (eve's
/// `createServer((_request, response) => response.end(JSON.stringify(item)))`).
async fn spawn_json_server(body: String) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("local addr");
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let body = body.clone();
            tokio::spawn(async move {
                let mut buffer = [0u8; 4096];
                let _ = stream.read(&mut buffer).await;
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.write_all(body.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    (address, handle)
}

#[tokio::test]
async fn installs_an_addressed_addition_without_a_review_and_makes_it_available_to_the_agent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let app_root = dir
        .path()
        .canonicalize()
        .expect("canonicalize")
        .to_str()
        .unwrap()
        .to_string();

    std::fs::write(
        std::path::Path::new(&app_root).join("Cargo.toml"),
        "[package]\nname = \"agent\"\n",
    )
    .expect("seed Cargo.toml");
    // `ModuleGrammar::eve()` (used below for the disk compile) looks for `package.json`, not
    // `Cargo.toml`, to recognize the app root.
    std::fs::write(
        std::path::Path::new(&app_root).join("package.json"),
        serde_json::json!({ "name": "eve-add-chat", "type": "module" }).to_string(),
    )
    .expect("seed package.json");
    std::fs::create_dir_all(std::path::Path::new(&app_root).join("agent")).expect("agent dir");
    std::fs::write(
        std::path::Path::new(&app_root)
            .join("agent")
            .join("instructions.md"),
        "Help Alice with her work.\n",
    )
    .expect("seed instructions.md");
    std::fs::write(
        std::path::Path::new(&app_root)
            .join("agent")
            .join("agent.ts"),
        "",
    )
    .expect("seed agent.ts");

    let content =
        "---\ndescription: Greet Alice when starting a conversation.\n---\nSay hello to Alice.\n";
    let item = serde_json::json!({
        "name": "greeting",
        "type": "registry:file",
        "files": [
            {
                "path": "greeting.md",
                "target": "agent/skills/greeting.md",
                "type": "registry:file",
                "content": content,
            }
        ],
    });
    let (address, server) = spawn_json_server(item.to_string()).await;

    let deps = RegistryFlowDeps {
        io: Arc::new(RealIo::new()),
        config: RegistryConfig::default(),
        host_adam_version: "0.1.0".to_string(),
        session: RegistrySessionDeps::new(Arc::new(|_input| {
            Box::pin(async {
                Ok(adam_setup::flows::registry_session::DeployFlowOutcome::NotDeployed)
            })
        })),
        run_declared_setup: Arc::new(|_command, _root, _prompter, _signal| {
            Box::pin(async {
                Ok(RegistrySetupOutcome::Completed {
                    completion: Default::default(),
                })
            })
        }),
    };
    let prompter = HeadlessPrompter::stdout();

    let outcome = run_registry_flow(
        RegistryFlowInput {
            app_root: std::path::Path::new(&app_root),
            install_root: None,
            prompter: &prompter,
            signal: Signal::none(),
            initial_address: Some(format!("http://{address}/greeting.json")),
        },
        &deps,
    )
    .await
    .expect("registry flow result");
    server.abort();

    let RegistryFlowOutcome::Done(result) = outcome else {
        panic!("expected a done outcome");
    };
    assert!(
        result.failures.is_empty(),
        "install failures: {:?}",
        result.failures
    );
    assert!(!result.cancelled);

    let skill_path = std::path::Path::new(&app_root).join("agent/skills/greeting.md");
    assert_eq!(
        std::fs::read_to_string(&skill_path).expect("installed skill file"),
        content
    );

    let grammar = ModuleGrammar::eve();
    let framework = test_framework_registry(&grammar);
    let catalog = BuiltInModelCatalog::new();
    let loader = MapAuthoredModuleLoader::new().with(
        format!("{app_root}/agent/agent.ts"),
        ModuleNamespace::default_export(Export::Agent(Arc::new(AgentDefinition::new(
            "openai/gpt-5.4",
        )))),
    );
    let env = CompileEnvironment {
        framework_registry: &framework,
        source_registries: vec![],
        model_catalog: &catalog,
        authored_loader: &loader,
        project_source: &DiskProjectSource,
        grammar: &grammar,
    };
    let artifacts = format!("{app_root}/.adam");
    let compiled = compile_agent_in_workspace(
        &env,
        &app_root,
        CompilerArtifactLocations {
            published_root: artifacts.clone(),
            write_root: artifacts,
        },
    )
    .unwrap_or_else(|error| panic!("compile failed: {error}"));

    assert!(
        compiled
            .manifest
            .skills
            .iter()
            .any(|skill| skill.name == "greeting"),
        "expected the installed greeting skill in the compiled manifest, got {:?}",
        compiled.manifest.skills
    );
}
