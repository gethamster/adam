//! Eve #4113/#4115's root/root/child import journey through actual adam-build output.
//! Rust's shared initialization is process-scoped. Recompiling the same linked binary below
//! preserves that object; this test does not claim source hot reload or a fresh compile scope.

use std::{path::Path, sync::Arc};

use adam::connection::{ConnectionAuthError, TokenResult, ToolAuthOptions, ToolAuthProvider};
use adam::sandbox::RuntimeSandboxSession;
use adam::skill::SkillHandle;
use adam::tool::{ToolContext, ToolError, ToolExecution, ToolOutcome};
use adam::{
    BoxError, BoxFuture, CancelToken, LinkedManifest, LinkedNode, SessionContext, SessionInfo,
};
use serde_json::json;

struct Context {
    session: SessionInfo,
    abort: CancelToken,
}

impl SessionContext for Context {
    fn session(&self) -> &SessionInfo {
        &self.session
    }
    fn get_sandbox(&self) -> BoxFuture<'_, Result<Arc<dyn RuntimeSandboxSession>, BoxError>> {
        Box::pin(async { Err("shared SDK tool has no sandbox".into()) })
    }
    fn get_skill(&self, _: &str) -> Result<Box<dyn SkillHandle>, BoxError> {
        Err("shared SDK tool has no skills".into())
    }
}

impl ToolContext for Context {
    fn abort(&self) -> &CancelToken {
        &self.abort
    }
    fn call_id(&self) -> &str {
        "shared-call"
    }
    fn tool_name(&self) -> &str {
        "shared"
    }
    fn get_token(
        &self,
        _: ToolAuthProvider,
        _: Option<ToolAuthOptions>,
    ) -> BoxFuture<'_, Result<TokenResult, ConnectionAuthError>> {
        Box::pin(async { Err(ConnectionAuthError::required("no external SDK call")) })
    }
    fn require_auth(&self, _: ToolAuthProvider, _: Option<ToolAuthOptions>) -> ToolError {
        ToolError::message("no external SDK call")
    }
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &to.join(entry.file_name()));
        } else {
            std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
        }
    }
}

// Relocate discovery/artifact writes to a private application. The constructors and shared
// Rust dependency remain the real adam-build-generated modules in this fixture binary.
fn relocated_manifest(app: &Path) -> LinkedManifest {
    let nodes = crate::ADAM_MANIFEST
        .nodes
        .iter()
        .map(|node| {
            let root = app.join("agent").join(node.logical_path);
            LinkedNode {
                root: Box::leak(root.to_str().unwrap().to_owned().into_boxed_str()),
                logical_path: node.logical_path,
                modules: node.modules,
                resources: node.resources,
                extensions: node.extensions,
            }
        })
        .collect::<Vec<_>>();
    LinkedManifest {
        generator: crate::ADAM_MANIFEST.generator,
        discovery_json: crate::ADAM_MANIFEST.discovery_json,
        module_map_source: crate::ADAM_MANIFEST.module_map_source,
        packages: crate::ADAM_MANIFEST.packages,
        nodes: Box::leak(nodes.into_boxed_slice()),
    }
}

#[tokio::test]
async fn shared_dependency_is_one_object_across_linked_compiles_and_root_child_execution() {
    let app = tempfile::tempdir().unwrap();
    let original = Path::new(env!("CARGO_MANIFEST_DIR"));
    copy_tree(&original.join("agent"), &app.path().join("agent"));
    std::fs::copy(original.join("Cargo.toml"), app.path().join("Cargo.toml")).unwrap();
    let linked = relocated_manifest(app.path());
    let root = app.path().to_str().unwrap();
    let context = Arc::new(Context {
        session: SessionInfo {
            id: "shared-session".into(),
            auth: Default::default(),
            turn: adam_protocol::SessionTurn {
                id: "shared-turn".into(),
                sequence: 0,
            },
            parent: None,
        },
        abort: CancelToken::default(),
    });
    let mut calls = 0;
    for _compile in 0..2 {
        let compiled = adam::compile::compile_linked(&linked, root).unwrap();
        assert_eq!(
            compiled
                .manifest
                .node
                .resources
                .tools
                .iter()
                .filter(|tool| tool.name.starts_with("shared_"))
                .count(),
            2
        );
        let child = compiled
            .manifest
            .subagents
            .iter()
            .find(|child| child.logical_path == "subagents/helper")
            .unwrap();
        assert!(child.node_id.contains("helper"));
        for (name, consumer) in [
            ("shared_first", "first"),
            ("shared_second", "second"),
            ("shared_third", "third"),
        ] {
            let tool = compiled
                .manifest
                .node
                .resources
                .tools
                .iter()
                .chain(&child.resources().tools)
                .find(|tool| tool.name == name)
                .unwrap();
            assert_eq!(
                tool.description,
                format!("Shared SDK for {consumer}: generation=1, cache=65536")
            );
            assert!(tool.has_execute);
        }
        let module_map = adam::serve::build_module_map(&linked, &compiled.manifest).unwrap();
        let graph = adam::runtime::resolve_agent_graph::resolve_runtime_agent_graph(
            &compiled.manifest,
            &module_map,
        )
        .await
        .unwrap();
        assert_eq!(graph.nodes_by_node_id.len(), 2);
        for (tool_name, consumer) in [
            ("shared_first", "first"),
            ("shared_second", "second"),
            ("shared_third", "third"),
        ] {
            let node = if consumer == "third" {
                graph
                    .nodes_by_node_id
                    .values()
                    .find(|node| node.node_id != graph.root.node_id)
                    .unwrap()
            } else {
                &graph.root
            };
            let found = node
                .agent
                .tools
                .iter()
                .find(|tool| tool.name == tool_name)
                .unwrap();
            assert_eq!(
                found.definition.as_ref().unwrap().description,
                format!("Shared SDK for {consumer}: generation=1, cache=65536")
            );
            let ToolExecution::Inline(execute) = &found.definition.as_ref().unwrap().execution
            else {
                panic!("expected real inline tool execution");
            };
            let ToolOutcome::Value(value) = execute(json!({}), context.clone()).await.unwrap()
            else {
                panic!("expected SDK result");
            };
            calls += 1;
            assert_eq!(
                value,
                json!({"consumer":consumer,"generation":1,"calls":calls,
                "cacheBytes":65536,"cacheValue":7})
            );
        }
        assert_eq!(crate::__adam_modules::lib::shared::initializations(), 1);
    }
}
