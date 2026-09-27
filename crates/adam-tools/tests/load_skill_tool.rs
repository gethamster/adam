//! 1:1 port of eve's `execution/tools/load-skill.test.ts` "load_skill executor" cases (the two
//! definition cases live in `adam-tools/src/tools/load_skill.rs`).
//!
//! eve binds `BundleKey` (the resolved agent's skills), `SandboxKey`, `DynamicSkillManifestKey`
//! and `ConnectionRegistryKey` on a `ContextContainer`; adam binds the same slots:
//! [`adam_tools::AUTHORED_SKILLS_KEY`], [`adam_context::SANDBOX_KEY`],
//! [`adam_context::DYNAMIC_SKILL_MANIFEST_KEY`] and [`adam_tools::connections::CONNECTION_REGISTRY_KEY`].

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::{
    DYNAMIC_SKILL_MANIFEST_KEY, DurableDynamicSkillMetadata, SANDBOX_KEY, SandboxAccess, scoped,
};
use adam_definitions::approval::Approval;
use adam_definitions::connection::{ConnectionAuthError, ConnectionToolMetadata};
use adam_definitions::sandbox::{SandboxBackendSessionState, SandboxDeleteOptions, SandboxSession};
use adam_definitions::skill::SkillHandle;
use adam_definitions::tool::{ToolExecution, ToolOutcome};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::JsonValue;
use adam_tools::connections::{
    CONNECTION_REGISTRY_KEY, ConnectionRegistryAccess, ConnectionSummary, ConnectionToolCall,
    ConnectionToolError, StartedAuthorization,
};
use adam_tools::{AUTHORED_SKILLS_KEY, AuthoredSkill, tools};
use common::{FakeSandbox, FakeSandboxAccess, scope_with_sandbox, tool_context};
use indexmap::IndexMap;
use serde_json::json;

async fn load(skill: &str) -> Result<JsonValue, String> {
    let tool = tools::load_skill();
    let ToolExecution::Inline(execute) = &tool.execution else {
        panic!("inline tool");
    };
    match execute(json!({ "skill": skill }), tool_context("load_skill")).await {
        Ok(ToolOutcome::Value(value)) => Ok(value),
        Ok(_) => panic!("unexpected outcome"),
        Err(error) => Err(error.to_string()),
    }
}

fn authored(name: &str, description: &str, markdown: &str) -> AuthoredSkill {
    AuthoredSkill {
        name: name.into(),
        description: description.into(),
        markdown: markdown.into(),
    }
}

/// Counts `get()` calls, so a test can prove the sandbox was never opened.
struct CountingAccess {
    inner: FakeSandboxAccess,
    gets: AtomicUsize,
}

impl SandboxAccess for CountingAccess {
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        self.inner.capture_state()
    }
    fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.inner.get()
    }
    fn delete(&self, options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.delete(options)
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.stop()
    }
    fn skill_handle(&self, identifier: &str) -> Box<dyn SkillHandle> {
        self.inner.skill_handle(identifier)
    }
}

fn manifest(
    entries: &[(&str, &[(&str, &str)])],
) -> IndexMap<String, Vec<DurableDynamicSkillMetadata>> {
    entries
        .iter()
        .map(|(slug, skills)| {
            (
                (*slug).to_string(),
                skills
                    .iter()
                    .map(|(name, description)| DurableDynamicSkillMetadata {
                        name: (*name).to_string(),
                        description: (*description).to_string(),
                    })
                    .collect(),
            )
        })
        .collect()
}

#[tokio::test]
async fn loads_an_authored_markdown_skill_from_the_active_compiled_bundle() {
    let ctx = scope_with_sandbox(FakeSandbox::new("load-skill-1"));
    ctx.lock().set_virtual_context(
        &AUTHORED_SKILLS_KEY,
        Arc::new(vec![
            authored(
                "research",
                "Research a topic systematically",
                "# Research\n\nFollow the evidence.\n",
            ),
            authored("summarize", "Write a concise summary", "# Summarize\n"),
        ]),
    );
    scoped(ctx, async {
        assert_eq!(
            load("research").await.unwrap(),
            "# Research\n\nFollow the evidence.\n"
        );
    })
    .await;
}

/// eve also reads the sibling file through `createSandboxSkillHandle` afterwards; that handle is
/// `adam-sandbox`'s `SandboxSkillHandle` (tested there). The load_skill half — returning the
/// authored markdown without opening the sandbox — is what this crate owns.
#[tokio::test]
async fn opens_the_sandbox_only_when_a_loaded_static_skill_s_sibling_file_is_read() {
    let sandbox = FakeSandbox::new("load-skill-2").with_file(
        "/workspace/skills/incident-response/references/services/api/owners.md",
        "# API owners\n",
    );
    let access = Arc::new(CountingAccess {
        inner: FakeSandboxAccess(sandbox),
        gets: AtomicUsize::new(0),
    });
    let ctx = scope_with_sandbox(FakeSandbox::new("unused"));
    ctx.lock()
        .set_virtual_context(&SANDBOX_KEY, access.clone() as Arc<dyn SandboxAccess>);
    ctx.lock().set_virtual_context(
        &AUTHORED_SKILLS_KEY,
        Arc::new(vec![authored(
            "incident-response",
            "Run the full incident response procedure",
            "# Incident response\n\nConsult `references/services/api/owners.md` when needed.\n",
        )]),
    );
    scoped(ctx, async {
        assert_eq!(
            load("incident-response").await.unwrap(),
            "# Incident response\n\nConsult `references/services/api/owners.md` when needed.\n"
        );
    })
    .await;
    assert_eq!(access.gets.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn loads_an_active_dynamic_skill_from_the_sandbox_instead_of_a_same_named_authored_skill() {
    let sandbox = FakeSandbox::new("load-skill-3").with_file(
        "/home/agent/.agents/skills/policy/SKILL.md",
        "# Dynamic policy\n",
    );
    let ctx = scope_with_sandbox(sandbox);
    ctx.lock().set_virtual_context(
        &DYNAMIC_SKILL_MANIFEST_KEY,
        manifest(&[("policy", &[("policy", "Apply the dynamic policy")])]),
    );
    ctx.lock().set_virtual_context(
        &AUTHORED_SKILLS_KEY,
        Arc::new(vec![authored(
            "policy",
            "Apply the static policy",
            "# Static policy\n",
        )]),
    );
    scoped(ctx, async {
        assert_eq!(load("policy").await.unwrap(), "# Dynamic policy\n");
    })
    .await;
}

#[tokio::test]
async fn surfaces_dynamic_skill_names_when_the_requested_id_is_missing() {
    let ctx = scope_with_sandbox(FakeSandbox::new("load-skill-4"));
    ctx.lock().set_virtual_context(
        &DYNAMIC_SKILL_MANIFEST_KEY,
        manifest(&[(
            "custom",
            &[
                ("custom__talk-like-a-dog", "Talk like a dog"),
                ("custom__bark", "Bark"),
            ],
        )]),
    );
    scoped(ctx, async {
        let error = load("talk-like-a-dog").await.unwrap_err();
        assert!(
            error.contains("Available skills: custom__bark, custom__talk-like-a-dog."),
            "{error}"
        );
    })
    .await;
}

struct LinearOnly;

impl ConnectionRegistryAccess for LinearOnly {
    fn connection_names(&self) -> Vec<String> {
        vec!["linear".into()]
    }
    fn connections(&self) -> Vec<ConnectionSummary> {
        Vec::new()
    }
    fn tool_metadata(
        &self,
        _connection_name: &str,
    ) -> BoxFuture<'_, Result<Vec<ConnectionToolMetadata>, ConnectionToolError>> {
        Box::pin(async { Err(ConnectionToolError::Other("Not used by load_skill".into())) })
    }
    fn execute_tool(
        &self,
        _connection_name: &str,
        _tool_name: &str,
        _input: JsonValue,
        _call: ConnectionToolCall,
    ) -> BoxFuture<'_, Result<JsonValue, ConnectionToolError>> {
        Box::pin(async { Err(ConnectionToolError::Other("Not used by load_skill".into())) })
    }
    fn connection_approval(&self, _connection_name: &str) -> Option<Approval> {
        None
    }
    fn start_authorization(
        &self,
        _connection_name: &str,
    ) -> BoxFuture<'_, Option<Result<StartedAuthorization, ConnectionAuthError>>> {
        Box::pin(async { None })
    }
    fn complete_pending_authorization(
        &self,
        _connection_name: &str,
    ) -> BoxFuture<'_, Result<bool, ConnectionAuthError>> {
        Box::pin(async { Ok(false) })
    }
}

#[tokio::test]
async fn redirects_an_installed_connection_mistakenly_passed_as_a_skill() {
    let ctx = scope_with_sandbox(FakeSandbox::new("load-skill-5"));
    ctx.lock().set_virtual_context(
        &CONNECTION_REGISTRY_KEY,
        Arc::new(LinearOnly) as Arc<dyn ConnectionRegistryAccess>,
    );
    scoped(ctx, async {
        let error = load("linear").await.unwrap_err();
        assert!(
            error.contains(
                "\"linear\" is an installed connection, not a skill. Use connection_search with connection \"linear\" to find its tools."
            ),
            "{error}"
        );
    })
    .await;
}
