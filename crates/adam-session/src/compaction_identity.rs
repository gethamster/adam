//! Native accepted openings for compaction memory callbacks, separate from paid usage receipts.
//!
//! An opening precedes capture. Its stable key correlates retries, but does not acknowledge an
//! external provider effect or replay a provider result. Only the current native owner can use it.
use std::collections::BTreeMap;
use std::sync::Arc;

use adam_compiler::artifacts::CompileMetadata;
use adam_compiler::manifest::{
    CompiledAgentManifest, CompiledMemoryDefinition, CompiledSubagentAgent,
};
use adam_context::ContextReaderExt;
use adam_context::keys::{
    AUTH_KEY, MemoryCompactionIdentity, MemoryCompactionMode, MemoryCompactionOpening,
    MemoryCompactionOpeningError, MemoryCompactionOpeningInput, MemoryCompactionPhase,
    MemoryCompactionTarget, OpenMemoryCompaction,
};
use adam_definitions::memory::MemoryVisibility;
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{JsonValue, SessionAuthContext};
use adam_runtime::artifacts_source::{
    DurableCompiledArtifactsSource, RuntimeCompiledArtifactsSource,
    serialize_durable_compiled_artifacts_source,
};
use adam_runtime::loaders::{load_compile_metadata, load_compiled_manifest};
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_runtime::runtime_session::get_active_runtime_session;
use adam_workflow::{RunWritable, StepCtx, StepStatus, WorkflowCtx};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::error::{SessionError, SessionResult};

const NAMESPACE: &str = "eve.internal.compaction-memory-opening.v1";

fn opening_error(error: SessionError) -> BoxError {
    Box::new(MemoryCompactionOpeningError::from_native(Box::new(error)))
}

fn writer_error(error: adam_workflow::WorldError) -> SessionError {
    SessionError::from(adam_harness::HarnessError::SessionStreamWrite(
        adam_harness::session_stream_write_error::SessionStreamWriteError::from_writer(Box::new(
            error,
        )),
    ))
}

fn invalid() -> SessionError {
    SessionError::message(
        "The compaction memory opening could not be verified; the memory operation is blocked.",
    )
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Record {
    Opening {
        run_id: String,
        session_id: String,
        step_id: String,
        original_input: JsonValue,
        ordinal: u64,
        descriptor: MemoryCompactionOpeningInput,
        source: Box<SourceBinding>,
    },
    Target {
        ordinal: u64,
        target: MemoryCompactionTarget,
    },
}

struct Owner {
    step: StepCtx,
    input: JsonValue,
    writable: RunWritable,
    // Serializes appends and the attempt-local replay cursor; it is not the acceptance record.
    next_ordinal: Mutex<u64>,
}

struct Opening {
    owner: Arc<Owner>,
    ordinal: u64,
    id: String,
    descriptor: MemoryCompactionOpeningInput,
    source: SourceBinding,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum SourceBinding {
    Unavailable,
    Bound {
        artifacts: RuntimeCompiledArtifactsSource,
        selected_node_id: Option<String>,
        node_id: String,
        node_source_id: Option<String>,
        manifest: Box<CompiledAgentManifest>,
        metadata: Option<CompileMetadata>,
        principal: Option<SessionAuthContext>,
        mode: MemoryCompactionMode,
        resolved_memories: Vec<ResolvedMemoryBinding>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolvedMemoryBinding {
    slot: String,
    visibility: MemoryVisibility,
    source: ModuleSourceRef,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SerializedBundle {
    node_id: Option<String>,
    source: DurableCompiledArtifactsSource,
}

impl SourceBinding {
    fn capture(input: &JsonValue) -> Self {
        // Snapshot before dispatch moves the current container into the authored callback.
        let Some(context) = adam_context::current_context() else {
            return Self::Unavailable;
        };
        let Some(bundle) = context.lock().get(&BUNDLE_KEY).cloned() else {
            return Self::Unavailable;
        };
        let original = input
            .get("serializedContext")
            .and_then(|context| context.get(BUNDLE_KEY.name()));
        let Some(original) = original else {
            return Self::Unavailable;
        };
        let Ok(original) = serde_json::from_value::<SerializedBundle>(original.clone()) else {
            return Self::Unavailable;
        };
        // The codec omits nodeId for the root. A development selector is checked against the
        // codec, but the concrete generation source is retained separately, never the selector.
        if original.source
            != serialize_durable_compiled_artifacts_source(&bundle.compiled_artifacts_source)
            || original.node_id != bundle.node_id
        {
            return Self::Unavailable;
        }
        // A native turn step stores a reference to its conversation; the codec reads both forms.
        let Ok(recorded) = crate::session::turn_step_codec::input_descriptor(input) else {
            return Self::Unavailable;
        };
        let mode = match recorded.input.and_then(|payload| payload.control) {
            Some(crate::session::turn_step_types::TurnStepControl::Compact) => {
                MemoryCompactionMode::Manual
            }
            None => MemoryCompactionMode::Automatic,
            Some(crate::session::turn_step_types::TurnStepControl::Clear) => {
                return Self::Unavailable;
            }
        };
        let principal = context.lock().get(&AUTH_KEY).cloned().flatten();
        let session = get_active_runtime_session();
        let Ok(manifest) = load_compiled_manifest(&session, &bundle.compiled_artifacts_source)
        else {
            return Self::Unavailable;
        };
        let Ok(metadata) = load_compile_metadata(&session, &bundle.compiled_artifacts_source)
        else {
            return Self::Unavailable;
        };
        Self::Bound {
            artifacts: bundle.compiled_artifacts_source.clone(),
            selected_node_id: bundle.node_id.clone(),
            node_id: bundle.node.node_id.clone(),
            node_source_id: bundle.node.source_id.clone(),
            manifest: Box::new((*manifest).clone()),
            metadata: metadata.map(|value| (*value).clone()),
            principal,
            mode,
            resolved_memories: bundle
                .node
                .agent
                .memories
                .iter()
                .map(|memory| ResolvedMemoryBinding {
                    slot: memory.slot.clone(),
                    visibility: memory.visibility,
                    source: memory.source.clone(),
                })
                .collect(),
        }
    }

    fn memory(&self, target: &MemoryCompactionTarget) -> SessionResult<&CompiledMemoryDefinition> {
        let Self::Bound {
            node_id,
            node_source_id,
            manifest,
            resolved_memories,
            ..
        } = self
        else {
            return Err(invalid());
        };
        if node_id != &target.node_id {
            return Err(invalid());
        }
        let memories = if node_id == adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID {
            if node_source_id.is_some() {
                return Err(invalid());
            }
            &manifest.memories
        } else {
            let node = manifest
                .subagents
                .iter()
                .find(|node| &node.node_id == node_id)
                .ok_or_else(invalid)?;
            if node_source_id.as_ref() != Some(&node.source_id) {
                return Err(invalid());
            }
            match &node.agent {
                CompiledSubagentAgent::Static { agent, .. } => &agent.memories,
                CompiledSubagentAgent::Dynamic { agent, .. } => &agent.memories,
            }
        };
        let mut matches = memories.iter().filter(|memory| {
            memory.slot == target.slot && memory.logical_path == target.logical_path
        });
        let memory = matches.next().ok_or_else(invalid)?;
        if matches.next().is_some()
            || memory.source_id.is_empty()
            || !resolved_memories.iter().any(|resolved| {
                resolved.slot == memory.slot
                    && resolved.visibility == memory.visibility
                    && resolved.source.logical_path == memory.logical_path
                    && resolved.source.source_id == memory.source_id
                    && resolved.source.source_kind == memory.source_kind
                    && resolved.source.export_name == memory.export_name
            })
        {
            return Err(invalid());
        }
        Ok(memory)
    }
}

/// Called only after UsageHandoff has verified this actual stored native step and original input.
pub(crate) fn opener(
    workflow: &WorkflowCtx,
    step: &StepCtx,
    input: &JsonValue,
) -> SessionResult<OpenMemoryCompaction> {
    if workflow.run_id() != step.run_id || step.step_name != "turnStep" {
        return Err(invalid());
    }
    let writable =
        step.bind_writable(&workflow.writable(Some(&format!("{NAMESPACE}.{}", step.step_id))))?;
    let owner = Arc::new(Owner {
        step: step.clone(),
        input: input.clone(),
        writable,
        next_ordinal: Mutex::new(0),
    });
    Ok(Arc::new(move |descriptor| {
        let source = SourceBinding::capture(&owner.input);
        let owner = owner.clone();
        Box::pin(async move { owner.open(descriptor, source).await.map_err(opening_error) })
    }))
}

impl Owner {
    async fn ensure_current(&self) -> SessionResult<u64> {
        // Owned empty writes validate lease and exact attempt, returning the committed end.
        // Native SQLite/MemoryStore fence before their empty path; unsupported stores refuse.
        let end = self
            .writable
            .write_many(Vec::new())
            .await
            .map_err(writer_error)?;
        let native = self
            .step
            .engine()
            .store()
            .get_step(&self.step.run_id, &self.step.step_id)
            .await?;
        if native.run_id != self.step.run_id
            || native.step_id != self.step.step_id
            || native.status != StepStatus::Running
            || native.attempt != self.step.attempt
            || native.step_name != self.step.step_name
            || native.input != self.input
        {
            return Err(invalid());
        }
        Ok(end)
    }

    async fn records(&self) -> SessionResult<Vec<Record>> {
        let count = self
            .writable
            .tail_index()
            .await?
            .checked_add(1)
            .and_then(|count| usize::try_from(count).ok())
            .ok_or_else(invalid)?;
        if count == 0 {
            return Ok(Vec::new());
        }
        let page = self.writable.read_chunks(0, count).await?;
        if page.start_index != 0 || page.chunks.len() != count {
            return Err(invalid());
        }
        let records = page
            .chunks
            .iter()
            .map(|bytes| {
                let record: Record = serde_json::from_slice(bytes).map_err(|_| invalid())?;
                if serde_json::to_vec(&record)?.as_slice() != bytes.as_ref() {
                    return Err(invalid());
                }
                Ok(record)
            })
            .collect::<SessionResult<Vec<_>>>()?;
        validate_records(&records, &self.step.run_id, &self.step.step_id, &self.input)?;
        Ok(records)
    }

    async fn accept(&self, record: &Record) -> SessionResult<()> {
        let fenced_end = self.ensure_current().await?;
        // A complete read after the owned fence proves absence in native SQLite/MemoryStore:
        // prior writes are visible, and an older owner cannot commit a later append. A fresh
        // physical attempt may then accept its first opening; an unknown append below is never
        // repeated within this attempt. Custom stores must implement the same owned-write fence.
        let before = self.records().await?;
        if before.len() as u64 != fenced_end {
            return Err(invalid());
        }
        if before.contains(record) {
            return if self.ensure_current().await? == before.len() as u64 {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        let mut proposed = before;
        proposed.push(record.clone());
        validate_records(
            &proposed,
            &self.step.run_id,
            &self.step.step_id,
            &self.input,
        )?;
        // Never repeat this append after an unknown acknowledgement. Reconcile exact bytes/data
        // and fence the owner again, including when the store reports an after-commit failure.
        let append_error = self.writable.write(serde_json::to_vec(record)?).await.err();
        if matches!(
            &append_error,
            Some(adam_workflow::WorldError::ExecutionOwnershipLost)
        ) {
            return Err(writer_error(append_error.expect("matched ownership error")));
        }
        let after = match self.records().await {
            Ok(after) => after,
            Err(error) => return Err(append_error.map(writer_error).unwrap_or(error)),
        };
        if !after.contains(record) {
            return Err(append_error.map(writer_error).unwrap_or_else(invalid));
        }
        if self.ensure_current().await? != after.len() as u64 {
            return Err(invalid());
        }
        Ok(())
    }

    async fn open(
        self: &Arc<Self>,
        descriptor: MemoryCompactionOpeningInput,
        source: SourceBinding,
    ) -> SessionResult<MemoryCompactionIdentity> {
        let mut next = self.next_ordinal.lock().await;
        if descriptor.session_id != self.step.run_id {
            return Err(invalid());
        }
        if let SourceBinding::Bound {
            principal, mode, ..
        } = &source
            && (principal != &descriptor.principal || mode != &descriptor.mode)
        {
            return Err(invalid());
        }
        let ordinal = *next;
        let record = Record::Opening {
            run_id: self.step.run_id.clone(),
            session_id: self.step.run_id.clone(),
            step_id: self.step.step_id.clone(),
            original_input: self.input.clone(),
            ordinal,
            descriptor: descriptor.clone(),
            source: Box::new(source.clone()),
        };
        self.accept(&record).await?;
        *next = ordinal.checked_add(1).ok_or_else(invalid)?;
        Ok(MemoryCompactionIdentity::new(Arc::new(Opening {
            owner: self.clone(),
            ordinal,
            id: format!(
                "eve-memory-compaction-v1:{}:{}:{ordinal}",
                self.step.run_id, self.step.step_id
            ),
            descriptor,
            source,
        })))
    }
}

impl MemoryCompactionOpening for Opening {
    fn id(&self) -> &str {
        &self.id
    }

    fn operation_id(
        &self,
        mut target: MemoryCompactionTarget,
    ) -> BoxFuture<'_, Result<String, BoxError>> {
        Box::pin(async move {
            // The same append lock also prevents simultaneous phase/slot bindings racing.
            let _guard = self.owner.next_ordinal.lock().await;
            self.source.memory(&target).map_err(opening_error)?;
            if target.principal != self.descriptor.principal {
                return Err(opening_error(invalid()));
            }
            let phase = target.phase.as_str();
            let id = format!("{}:{phase}:{}", self.id, target.slot);
            // Capture and recall must bind the same actual slot target, independent of phase.
            target.phase = MemoryCompactionPhase::Requested;
            self.owner
                .accept(&Record::Target {
                    ordinal: self.ordinal,
                    target,
                })
                .await
                .map_err(opening_error)?;
            Ok(id)
        })
    }
}

fn validate_records(
    records: &[Record],
    run_id: &str,
    step_id: &str,
    input: &JsonValue,
) -> SessionResult<()> {
    let mut openings = BTreeMap::new();
    let mut targets = BTreeMap::new();
    for record in records {
        match record {
            Record::Opening {
                run_id: actual_run,
                session_id,
                step_id: actual_step,
                original_input,
                ordinal,
                descriptor,
                source,
            } => {
                if actual_run != run_id
                    || session_id != run_id
                    || actual_step != step_id
                    || original_input != input
                    || descriptor.session_id != run_id
                    || *ordinal != openings.len() as u64
                {
                    return Err(invalid());
                }
                openings.insert(*ordinal, (descriptor, source));
            }
            Record::Target { ordinal, target } => {
                let (descriptor, source) = openings.get(ordinal).ok_or_else(invalid)?;
                source.memory(target)?;
                if target.phase != MemoryCompactionPhase::Requested
                    || target.principal != descriptor.principal
                    || target.slot.is_empty()
                    || target.logical_path.is_empty()
                    || target.namespace_key.is_empty()
                    || target.scope_key.is_empty()
                    || targets.insert((*ordinal, &target.slot), target).is_some()
                {
                    return Err(invalid());
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_context::keys::MemoryCompactionMode;
    use adam_definitions::memory::{MemoryScope, MemoryScopeValue};
    use adam_protocol::SessionAuthContext;
    use adam_workflow::{Engine, EngineConfig, SqliteStore, StartOptions, WorkflowRegistry};

    fn principal(id: &str) -> SessionAuthContext {
        SessionAuthContext {
            principal_id: id.into(),
            principal_type: "user".into(),
            authenticator: "fixture".into(),
            issuer: None,
            subject: None,
            attributes: BTreeMap::new(),
        }
    }

    fn descriptor(session: &str) -> MemoryCompactionOpeningInput {
        MemoryCompactionOpeningInput {
            session_id: session.into(),
            sequence: 4,
            step_index: 2,
            turn_id: "same-turn".into(),
            mode: MemoryCompactionMode::Manual,
            model_id: "fixture-model".into(),
            history: Vec::new(),
            principal: Some(principal("alice")),
        }
    }

    fn target() -> MemoryCompactionTarget {
        MemoryCompactionTarget {
            phase: MemoryCompactionPhase::Requested,
            node_id: adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID.into(),
            slot: "facts".into(),
            logical_path: "memory/facts.ts".into(),
            namespace_key: "fixture-app".into(),
            scope_key: "alice".into(),
            scope: MemoryScope {
                key: "alice".into(),
                namespace: "fixture-app".into(),
                value: MemoryScopeValue::One("alice".into()),
            },
            principal: Some(principal("alice")),
        }
    }

    fn record(ordinal: u64) -> Record {
        Record::Opening {
            run_id: "session".into(),
            session_id: "session".into(),
            step_id: "native-step".into(),
            original_input: serde_json::json!({"bundle":"actual-artifact"}),
            ordinal,
            descriptor: descriptor("session"),
            source: Box::new(SourceBinding::Unavailable),
        }
    }

    fn bound_record() -> Record {
        use adam_compiler::compile_from_memory::{CompileFromMemoryInput, compile_from_memory};
        use adam_compiler::model_catalog::BuiltInModelCatalog;
        use adam_compiler::source_graph::ProgrammaticAgentModule;
        use adam_definitions::memory::{
            MemoryDefinition, MemoryProvider, MemoryRecallResult, MemoryScopeDefinition,
            MemoryTurnStartedContext,
        };
        struct Empty;
        impl MemoryProvider for Empty {
            fn recall_turn_started(
                &self,
                _: MemoryTurnStartedContext,
            ) -> BoxFuture<'_, Result<MemoryRecallResult, BoxError>> {
                Box::pin(async { Ok(None) })
            }
        }
        let framework = adam_tools::framework_registry(".ts", &|slot| {
            slot.strip_prefix("channels/").map(|name| {
                adam_definitions::Export::Channel(adam_channel::define_channel::define_channel(
                    adam_channel::define_channel::ChannelDefinition::<()>::new(vec![
                        adam_channel::routes::get(format!("/{name}"), |_, _| async {
                            Ok(adam_channel::http::ChannelResponse::ok_json(
                                &serde_json::json!({}),
                            ))
                        }),
                    ]),
                ))
            })
        })
        .unwrap();
        let mut input = CompileFromMemoryInput::model("openai/gpt-5.4");
        let memory = Arc::new(MemoryDefinition {
            description: None,
            namespace: None,
            scope: MemoryScopeDefinition::None,
            visibility: None,
            provider: Arc::new(Empty),
        });
        input.modules.push(ProgrammaticAgentModule::default_export(
            "memory/facts.ts",
            move || Ok(adam_definitions::Export::Memory(memory.clone())),
        ));
        let compiled = compile_from_memory(&framework, &BuiltInModelCatalog::new(), input).unwrap();
        let memory = compiled.manifest.memories.first().unwrap();
        let resolved = ResolvedMemoryBinding {
            slot: memory.slot.clone(),
            visibility: memory.visibility,
            source: ModuleSourceRef {
                source_kind: memory.source_kind,
                source_id: memory.source_id.clone(),
                logical_path: memory.logical_path.clone(),
                export_name: memory.export_name.clone(),
            },
        };
        let mut record = record(0);
        if let Record::Opening { source, .. } = &mut record {
            **source = SourceBinding::Bound {
                artifacts: RuntimeCompiledArtifactsSource::Bundled,
                selected_node_id: None,
                node_id: adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID.into(),
                node_source_id: None,
                manifest: Box::new(compiled.manifest),
                metadata: None,
                principal: Some(principal("alice")),
                mode: MemoryCompactionMode::Manual,
                resolved_memories: vec![resolved],
            };
        }
        record
    }

    fn validate(records: &[Record]) -> SessionResult<()> {
        validate_records(
            records,
            "session",
            "native-step",
            &serde_json::json!({"bundle":"actual-artifact"}),
        )
    }

    #[test]
    fn accepted_ordinals_are_contiguous_and_bind_actual_native_source() {
        let original_wire = format!(
            concat!(
                "{{\"kind\":\"opening\",\"run_id\":\"session\",",
                "\"session_id\":\"session\",\"step_id\":\"native-step\",",
                "\"original_input\":{{\"bundle\":\"actual-artifact\"}},",
                "\"ordinal\":0,\"descriptor\":{},\"source\":{{\"status\":\"unavailable\"}}}}"
            ),
            serde_json::to_string(&descriptor("session")).unwrap()
        );
        assert_eq!(
            serde_json::to_vec(&record(0)).unwrap(),
            original_wire.as_bytes()
        );
        for original in [record(0), bound_record()] {
            let bytes = serde_json::to_vec(&original).unwrap();
            let decoded: Record = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(decoded, original);
            assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
            if let Record::Opening { source, .. } = &original {
                assert_eq!(
                    serde_json::to_value(&original).unwrap()["source"],
                    serde_json::to_value(source.as_ref()).unwrap()
                );
            }
        }
        eprintln!(
            "NATIVE_RECORD_LAYOUT record={} source={} box={}",
            std::mem::size_of::<Record>(),
            std::mem::size_of::<SourceBinding>(),
            std::mem::size_of::<Box<SourceBinding>>()
        );
        assert!(validate(&[record(0), record(1)]).is_ok());
        assert!(validate(&[record(1)]).is_err());
        assert!(validate(&[record(0), record(0)]).is_err());
        for field in ["run_id", "session_id", "step_id", "original_input"] {
            let mut forged = serde_json::to_value(record(0)).unwrap();
            forged[field] = serde_json::json!("foreign");
            let forged: Record = serde_json::from_value(forged).unwrap();
            assert!(validate(&[forged]).is_err(), "accepted foreign {field}");
        }
        let mut changed = record(0);
        if let Record::Opening { descriptor, .. } = &mut changed {
            descriptor.session_id = "foreign".into();
        }
        assert!(validate(&[changed]).is_err());
    }

    #[test]
    fn target_receipts_require_an_opening_and_native_compiled_source() {
        let binding = Record::Target {
            ordinal: 0,
            target: target(),
        };
        assert!(validate(std::slice::from_ref(&binding)).is_err());
        assert!(validate(&[record(0), binding.clone()]).is_err()); // no compiled source capability
        assert!(validate(&[bound_record(), binding.clone()]).is_ok());
        assert!(validate(&[bound_record(), binding.clone(), binding]).is_err());
        let refuses =
            |target| validate(&[bound_record(), Record::Target { ordinal: 0, target }]).is_err();
        let mut foreign = target();
        foreign.principal = Some(principal("bob"));
        assert!(refuses(foreign));
        let mut completed = target();
        completed.phase = MemoryCompactionPhase::Completed;
        assert!(refuses(completed));
        for field in ["nodeId", "slot", "logicalPath"] {
            let mut changed = serde_json::to_value(target()).unwrap();
            changed[field] = "foreign".into();
            let changed = serde_json::from_value(changed).unwrap();
            assert!(
                validate(&[
                    bound_record(),
                    Record::Target {
                        ordinal: 0,
                        target: changed
                    }
                ])
                .is_err()
            );
        }
        let mut forged = serde_json::to_value(record(0)).unwrap();
        forged["unknown"] = true.into();
        assert!(serde_json::from_value::<Record>(forged).is_err());
    }

    #[test]
    fn owned_write_failure_keeps_native_fence_through_harness_box_boundary() {
        let error = writer_error(adam_workflow::WorldError::ExecutionOwnershipLost);
        assert!(error.is_execution_ownership_lost());
        let harness = adam_harness::HarnessError::from_box(Box::new(error));
        assert!(SessionError::from(harness).is_execution_ownership_lost());
        let descriptor_error = adam_harness::HarnessError::from_box(Box::new(invalid()));
        assert!(!SessionError::from(descriptor_error).is_execution_ownership_lost());
    }

    #[tokio::test]
    #[allow(clippy::disallowed_methods)]
    async fn sqlite_native_owner_rejects_unbound_source_and_original_input() {
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(
            SqliteStore::connect(&format!(
                "sqlite://{}?mode=rwc",
                directory.path().join("opening.sqlite").display()
            ))
            .await
            .unwrap(),
        );
        let registry = WorkflowRegistry::new();
        let original = Arc::new(parking_lot::Mutex::new(None::<(StepCtx, RunWritable)>));
        registry.register_fn("workflow//opening//native", move |workflow, input| {
            let original = original.clone();
            Box::pin(async move {
                let context = workflow.clone();
                workflow
                    .step("turnStep", input, move |step, input| {
                        let context = context.clone();
                        let original = original.clone();
                        Box::pin(async move {
                            if input.get("retry").is_some() && step.attempt == 1 {
                                let writable = step
                                    .writable(Some(&format!("{NAMESPACE}.{}", step.step_id)))
                                    .unwrap();
                                *original.lock() = Some((step.clone(), writable));
                                return Err(adam_workflow::StepError::failed(
                                    "before first opening",
                                ));
                            }
                            let open = opener(&context, &step, &input).unwrap();
                            if input.get("refuse").is_some() {
                                return open(descriptor(&step.run_id))
                                    .await
                                    .unwrap()
                                    .operation_id(target())
                                    .await
                                    .map(|_| JsonValue::Null)
                                    .map_err(|error| {
                                        adam_workflow::StepError::fatal(error.to_string())
                                    });
                            }
                            let source = descriptor(&step.run_id);
                            let first = open(source.clone()).await.unwrap();
                            if input.get("retry").is_some() {
                                assert_eq!(step.attempt, 2);
                                let (old_step, old_writer) = original.lock().take().unwrap();
                                assert_eq!(old_step.step_id, step.step_id);
                                assert_eq!(old_step.attempt, 1);
                                // Attempt2's opening fenced then read the complete absent stream
                                // before accepting ordinal0. The real retained old owner cannot
                                // append late after that fence, even though its step ID is identical.
                                assert!(matches!(
                                    old_writer.write(b"late old owner".to_vec()).await,
                                    Err(adam_workflow::WorldError::ExecutionOwnershipLost)
                                ));
                                assert_eq!(old_writer.tail_index().await.unwrap(), 0);
                                return Ok(serde_json::json!({"retryAttempt":step.attempt}));
                            }
                            assert!(first.operation_id(target()).await.is_err());
                            let second = open(source).await.unwrap();
                            assert_ne!(first.id(), second.id());
                            let wrong_input =
                                opener(&context, &step, &serde_json::json!({"foreign":true}))
                                    .unwrap();
                            assert!(wrong_input(descriptor(&step.run_id)).await.is_err());
                            let replay = opener(&context, &step, &input).unwrap();
                            assert_eq!(
                                replay(descriptor(&step.run_id)).await.unwrap().id(),
                                first.id()
                            );
                            let altered = opener(&context, &step, &input).unwrap();
                            let mut changed = descriptor(&step.run_id);
                            changed.model_id = "foreign-model".into();
                            assert!(altered(changed).await.is_err());
                            let mut foreign_run = step.clone();
                            foreign_run.run_id = "foreign-session".into();
                            assert!(opener(&context, &foreign_run, &input).is_err());
                            let mut unowned = step.clone();
                            unowned.owner = None;
                            assert!(opener(&context, &unowned, &input).is_err());
                            Ok(serde_json::json!({"opening":"verified"}))
                        })
                    })
                    .await
            })
        });
        let engine = Engine::new(
            store,
            registry,
            EngineConfig {
                step_retry_delay: std::time::Duration::from_millis(1),
                ..EngineConfig::for_deployment("opening")
            },
        );
        let run = engine
            .start(
                "workflow//opening//native",
                serde_json::json!({"bundle":"actual-artifact","node":"selected-agent"}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.drive(run.run_id()).await.unwrap();
        assert_eq!(
            run.return_value().await.unwrap(),
            serde_json::json!({"opening":"verified"})
        );
        let denied = engine
            .start(
                "workflow//opening//native",
                serde_json::json!({"refuse": true}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.drive(denied.run_id()).await.unwrap();
        assert!(denied.return_value().await.is_err());
        let retry = engine
            .start(
                "workflow//opening//native",
                serde_json::json!({"retry": true}),
                StartOptions::default(),
            )
            .await
            .unwrap();
        engine.drive(retry.run_id()).await.unwrap();
        assert_eq!(
            retry.return_value().await.unwrap(),
            serde_json::json!({"retryAttempt": 2})
        );
    }
}
