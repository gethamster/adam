//! Test doubles shared by the unit-test modules that port eve's `vi.mock`-based subagent start
//! tests (`subagents/start-local.test.ts`, `execution/tools/subagent/start.test.ts`).
//!
//! eve mocks `createWorkflowRuntime` to return `{ createSession }` and asserts on the call; here
//! [`RecordingRuntimes`] is the [`ChildRuntimeFactory`] seam and [`RecordingRuntime`] records each
//! [`RunInput`] it was asked to start, answers with a fixed candidate session id, and reports a
//! configurable continuation owner (eve's mocked `waitForCommandHookOwner`).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use adam_channel::BoxError;
use adam_channel::runtime::{EventStream, ResolvedContinuation, RunHandle, RunInput, Runtime};
use adam_context::keys::DynamicSubagentAgentConfig;
use adam_protocol::{
    CancelTurnResult, GetEventStreamOptions, SessionCommand, SessionCommandResult,
};
use async_trait::async_trait;
use futures::StreamExt;

use crate::child_runtime::ChildRuntimeFactory;

/// A [`Runtime`] that records every started run.
pub(crate) struct RecordingRuntime {
    pub candidate_session_id: String,
    /// The session reported as the owner of any continuation token, if any.
    pub continuation_owner: Option<String>,
    pub created: Mutex<Vec<RunInput>>,
    /// Session ids every `dispatch_session` call addressed, in order.
    pub dispatched: Mutex<Vec<String>>,
    /// Session ids whose `dispatch_session` fails.
    pub failing: Mutex<Vec<String>>,
    /// Session ids whose `send` command reports `session_not_active` instead of `accepted`.
    pub session_not_active: Mutex<HashSet<String>>,
    /// Every `send` command `dispatch_session` accepted, with its session id.
    pub sent: Mutex<Vec<(String, SessionCommand)>>,
    /// Session ids whose cancel always answers `no_active_turn`, never `accepted`.
    pub always_no_active_turn: Mutex<HashSet<String>>,
    /// Session ids that answer `no_active_turn` this many more times before `accepted`.
    pub no_active_turn_then_accepted: Mutex<HashMap<String, u32>>,
}

#[async_trait]
impl Runtime for RecordingRuntime {
    async fn create_session(&self, input: RunInput) -> Result<RunHandle, BoxError> {
        self.created.lock().expect("not poisoned").push(input);
        Ok(RunHandle {
            session_id: self.candidate_session_id.clone(),
            events: futures::stream::empty().boxed(),
        })
    }
    async fn dispatch_continuation(
        &self,
        _continuation_token: &str,
        _command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        Err("not used by these tests".into())
    }
    async fn dispatch_session(
        &self,
        session_id: &str,
        command: SessionCommand,
    ) -> Result<SessionCommandResult, BoxError> {
        self.dispatched
            .lock()
            .expect("not poisoned")
            .push(session_id.to_string());
        if self
            .failing
            .lock()
            .expect("not poisoned")
            .iter()
            .any(|failing| failing == session_id)
        {
            return Err(format!("{session_id} unavailable").into());
        }
        match command {
            command @ SessionCommand::Send(_) => {
                self.sent
                    .lock()
                    .expect("not poisoned")
                    .push((session_id.to_string(), command));
                if self
                    .session_not_active
                    .lock()
                    .expect("not poisoned")
                    .contains(session_id)
                {
                    return Ok(SessionCommandResult::Send(
                        adam_protocol::SessionSendCommandResult::SessionNotActive {
                            retryable: None,
                        },
                    ));
                }
                Ok(SessionCommandResult::Send(
                    adam_protocol::SessionSendCommandResult::Accepted {
                        session_id: session_id.to_string(),
                        delivery_id: None,
                    },
                ))
            }
            SessionCommand::Cancel(_) => {
                let always = self
                    .always_no_active_turn
                    .lock()
                    .expect("not poisoned")
                    .contains(session_id);
                let remaining = {
                    let mut remaining = self
                        .no_active_turn_then_accepted
                        .lock()
                        .expect("not poisoned");
                    match remaining.get_mut(session_id) {
                        Some(count) if *count > 0 => {
                            *count -= 1;
                            true
                        }
                        _ => false,
                    }
                };
                if always || remaining {
                    Ok(SessionCommandResult::Cancel(CancelTurnResult::NoActiveTurn))
                } else {
                    Ok(SessionCommandResult::Cancel(CancelTurnResult::Accepted {
                        session_id: session_id.to_string(),
                    }))
                }
            }
            SessionCommand::Reset(_) => Ok(SessionCommandResult::Reset(
                adam_protocol::ResetSessionResult::Reset {
                    previous_session_id: session_id.to_string(),
                },
            )),
            _ => Err("only cancellation and reset are used by these tests".into()),
        }
    }
    async fn resolve_continuation(
        &self,
        _continuation_token: &str,
    ) -> Result<Option<ResolvedContinuation>, BoxError> {
        Ok(self
            .continuation_owner
            .clone()
            .map(|session_id| ResolvedContinuation { session_id }))
    }
    async fn get_event_stream(
        &self,
        _session_id: &str,
        _options: GetEventStreamOptions,
    ) -> Result<EventStream, BoxError> {
        Ok(futures::stream::empty().boxed())
    }
    async fn get_stream_tail_index(&self, _session_id: &str) -> Result<i64, BoxError> {
        Ok(-1)
    }
}

/// A [`ChildRuntimeFactory`] that hands out one shared [`RecordingRuntime`] and records each
/// `createWorkflowRuntime` call's node id.
pub(crate) struct RecordingRuntimes {
    pub runtime: Arc<RecordingRuntime>,
    pub node_ids: Mutex<Vec<Option<String>>>,
}

impl RecordingRuntimes {
    pub fn new(candidate_session_id: &str, continuation_owner: Option<&str>) -> Self {
        RecordingRuntimes {
            runtime: Arc::new(RecordingRuntime {
                candidate_session_id: candidate_session_id.to_string(),
                continuation_owner: continuation_owner.map(str::to_string),
                created: Mutex::new(Vec::new()),
                dispatched: Mutex::new(Vec::new()),
                failing: Mutex::new(Vec::new()),
                session_not_active: Mutex::new(HashSet::new()),
                sent: Mutex::new(Vec::new()),
                always_no_active_turn: Mutex::new(HashSet::new()),
                no_active_turn_then_accepted: Mutex::new(HashMap::new()),
            }),
            node_ids: Mutex::new(Vec::new()),
        }
    }

    pub fn created(&self) -> Vec<RunInput> {
        self.runtime.created.lock().expect("not poisoned").clone()
    }

    pub fn runtime_calls(&self) -> usize {
        self.node_ids.lock().expect("not poisoned").len()
    }
}

impl ChildRuntimeFactory for RecordingRuntimes {
    fn child_runtime(
        &self,
        node_id: Option<&str>,
        _dynamic_subagent_agent_config: Option<DynamicSubagentAgentConfig>,
    ) -> Arc<dyn Runtime> {
        self.node_ids
            .lock()
            .expect("not poisoned")
            .push(node_id.map(str::to_string));
        self.runtime.clone()
    }
}

/// The framework `subagent` adapter every child run carries.
pub(crate) fn subagent_adapter() -> adam_channel::adapter::ChannelAdapter {
    crate::adapter::framework_adapters()
        .into_iter()
        .find(|adapter| adapter.kind == crate::adapter_state::SUBAGENT_ADAPTER_KIND)
        .expect("the subagent adapter is a framework adapter")
}

/// A compiled bundle for one agent node, derived from a minimal real bundle (loaded through
/// `get_compiled_runtime_agent_bundle` against scoped bundled artifacts) with the node's
/// `node_id`, authored `description` and subagent registry replaced — eve's
/// `bundle: { nodeId, resolvedAgent: { config: { description } }, subagentRegistry } as never`.
pub(crate) async fn bundle_with(
    node_id: Option<&str>,
    description: Option<&str>,
    subagent_registry: adam_runtime::subagent_registry::RuntimeSubagentRegistry,
) -> adam_runtime::runtime_context_keys::CompiledBundle {
    let base = base_bundle().await;
    let root = &base.node;
    let mut agent = root.agent.clone();
    if let Some(config) = agent.config.as_mut() {
        config.description = description.map(str::to_string);
    }
    let node = adam_runtime::graph::ResolvedRuntimeAgentNode {
        agent,
        channels: root.channels.clone(),
        hook_registry: root.hook_registry.clone(),
        node_id: node_id
            .unwrap_or(adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID)
            .to_string(),
        sandbox_registry: parking_lot::RwLock::new(root.sandbox_registry.read().clone()),
        source_id: root.source_id.clone(),
        subagent_registry,
        tool_registry: root.tool_registry.clone(),
        turn_agent: parking_lot::RwLock::new(root.turn_agent.read().clone()),
    };
    Arc::new(
        adam_runtime::compiled_agent_cache::CompiledRuntimeAgentBundle {
            adapter_registry: base.adapter_registry.clone(),
            compiled_artifacts_source: base.compiled_artifacts_source.clone(),
            graph: base.graph.clone(),
            module_map: base.module_map.clone(),
            node_id: node_id.map(str::to_string),
            node: Arc::new(node),
        },
    )
}

/// eve's `makeInheritingGraph(nodeId)`: the minimal real graph plus one declared child node whose
/// sandbox selects `parent.sandbox`.
pub(crate) async fn inheriting_graph(
    node_id: &str,
) -> adam_runtime::graph::ResolvedAgentGraphBundle {
    let base = base_bundle().await;
    let root = &base.node;
    let mut sandbox_registry = root.sandbox_registry.read().clone();
    sandbox_registry.sandbox.definition.inherits_parent = true;
    let node = adam_runtime::graph::ResolvedRuntimeAgentNode {
        agent: root.agent.clone(),
        channels: root.channels.clone(),
        hook_registry: root.hook_registry.clone(),
        node_id: node_id.to_string(),
        sandbox_registry: parking_lot::RwLock::new(sandbox_registry),
        source_id: root.source_id.clone(),
        subagent_registry: root.subagent_registry.clone(),
        tool_registry: root.tool_registry.clone(),
        turn_agent: parking_lot::RwLock::new(root.turn_agent.read().clone()),
    };
    let mut graph = base.graph.clone();
    graph
        .nodes_by_node_id
        .insert(node_id.to_string(), Arc::new(node));
    graph
}

async fn base_bundle() -> adam_runtime::runtime_context_keys::CompiledBundle {
    use adam_compiler::manifest::{
        CompiledAgentCompactionDefinition, CompiledAgentDefinition,
        CreateCompiledAgentResourcesInput, create_compiled_agent_manifest,
    };
    use adam_compiler::source_graph::{
        AgentSourceBacking, AgentSourceOwner, CompiledModuleBinding, CompiledModuleUsage,
    };
    let config = CompiledAgentDefinition {
        build: None,
        compaction: CompiledAgentCompactionDefinition::default(),
        default_tools: Some(false),
        description: None,
        experimental: None,
        name: "coordinator".into(),
        output_schema: None,
        reasoning: None,
        limits: None,
        source: adam_definitions::source_ref::ModuleSourceRef::new("agent", "agent.rs"),
        tool: None,
        model: None,
        dynamic_model: None,
    };
    let binding = |logical_path: &str, runtime_entry: bool| CompiledModuleBinding {
        backing: AgentSourceBacking::Programmatic {
            dependencies: None,
            module_id: logical_path.into(),
            parameters: None,
            registry_id: "tests".into(),
            revision: "1".into(),
            semantic_revision: None,
        },
        logical_path: logical_path.into(),
        owner: AgentSourceOwner::Application,
        usage: CompiledModuleUsage {
            compile: true,
            runtime_entry,
        },
    };
    let mut bindings = indexmap::IndexMap::new();
    bindings.insert("agent".to_string(), binding("agent.rs", false));
    bindings.insert("sandbox".to_string(), binding("sandbox.rs", true));
    let manifest = create_compiled_agent_manifest(
        CreateCompiledAgentResourcesInput {
            agent_root: "/app/agent".into(),
            app_root: "/app".into(),
            bindings,
            sandbox: Some(adam_compiler::manifest::CompiledSandboxDefinition {
                backend_name: None,
                description: None,
                inherits_parent: None,
                export_name: None,
                logical_path: "sandbox.rs".into(),
                revalidation_key: None,
                source_hash: "test".into(),
                source_id: "sandbox".into(),
                source_kind: Default::default(),
            }),
            ..Default::default()
        },
        config,
        Vec::new(),
    )
    .expect("manifest");
    let mut modules = indexmap::IndexMap::new();
    modules.insert(
        "sandbox".to_string(),
        adam_compiler::namespace::ModuleNamespace::default_export(
            adam_definitions::Export::Sandbox(Arc::new(
                adam_definitions::sandbox::SandboxDefinition::Own(
                    adam_definitions::sandbox::OwnSandboxDefinition {
                        backend: None,
                        description: None,
                        on_session: None,
                        bootstrap: None,
                        revalidation_key: None,
                    },
                ),
            )),
        ),
    );
    let mut nodes = indexmap::IndexMap::new();
    nodes.insert(
        adam_compiler::manifest::ROOT_COMPILED_AGENT_NODE_ID.to_string(),
        adam_compiler::module_map::CompiledModuleNodeScope { modules },
    );
    adam_runtime::runtime_session::with_bundled_compiled_artifacts(
        adam_runtime::runtime_session::BundledCompiledArtifacts {
            manifest: Arc::new(manifest),
            metadata: None,
            module_map: Arc::new(adam_compiler::module_map::CompiledModuleMap { nodes }),
        },
        Some("adam-subagents-unit-tests"),
        adam_runtime::compiled_agent_cache::get_compiled_runtime_agent_bundle(
            &adam_runtime::artifacts_source::RuntimeCompiledArtifactsSource::Bundled,
            None,
        ),
    )
    .await
    .expect("the bundled agent resolves")
}

pub(crate) fn authorized_grant(
    session: &adam_harness::types::HarnessSession,
    parent: &crate::invocation::SubagentParentContext,
    action: &adam_protocol::RuntimeAgentDispatchRequest,
    child_id: &str,
) -> adam_protocol::LocalInvocationAllowance {
    use sha2::{Digest, Sha256};
    let (call_id, node_id, _, _) = crate::tool::read_dispatch_action(action);
    let turn_id = parent
        .lineage
        .as_ref()
        .map(|lineage| lineage.turn.id.as_str())
        .unwrap_or_default();
    adam_protocol::LocalInvocationAllowance {
        identity: adam_protocol::LocalInvocationIdentity {
            parent_session_id: session.session_id.clone(),
            child_session_id: child_id.to_owned(),
            operation_id: adam_harness::handles::operation_id::derive_agent_operation_id(
                call_id,
                &session.session_id,
                turn_id,
            ),
            owner_id: session.session_id.clone(),
            node_id: node_id.to_owned(),
            request_fingerprint: hex::encode(Sha256::digest(serde_json::to_vec(action).unwrap())),
            call_id: call_id.to_owned(),
        },
        generation: 1,
        limits: adam_harness::local_allowance::unreserved_quota(session)
            .unwrap()
            .limits(),
    }
}
