//! Private durable acknowledgements for native inline operations, independent of mounted tools.

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};

use adam_context::keys::{
    SESSION_DYNAMIC_TOOL_METADATA_KEY, SESSION_ID_KEY, STEP_DYNAMIC_TOOL_METADATA_KEY,
    TURN_DYNAMIC_TOOL_METADATA_KEY,
};
use adam_context::{ContextContainer, ContextReaderExt, SharedContext};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::tool::ToolCompletionLease;
use adam_definitions::{BoxError, BoxFuture};
use adam_harness::error::{HarnessError, HarnessResult};
use adam_harness::inline_completion::{
    INLINE_COMPLETION_JOURNAL_KEY, InlineCompletionCall, InlineCompletionJournal,
};
use adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID;
use adam_runtime::runtime_context_keys::BUNDLE_KEY;
use adam_workflow::{RunWritable, WorkflowCtx};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

// Stable across deployments: unfinished records outlive the tool or mount that wrote them.
#[path = "inline_effect_store.rs"]
mod indexed;

const NAMESPACE: &str = "eve.internal.inline-completion.v1";
const PAGE_SIZE: usize = 128;
const MAX_RECORD_BYTES: usize = 16 * 1024;
const PENDING_MESSAGE: &str =
    "An earlier inline operation has no confirmed completion. Model admission is blocked.";
const REPLAY_MESSAGE: &str =
    "An earlier inline tool operation cannot be executed again from this checkpoint.";
#[path = "inline_authorization_completion.rs"]
pub(crate) mod authorization;
#[path = "inline_channel_completion.rs"]
pub(crate) mod channel;

const INVALID_MESSAGE: &str = "The private inline completion journal could not be verified.";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    lease_id: String,
    run_id: String,
    session_id: String,
    node_id: String,
    source: ModuleSourceRef,
    tool_name: String,
    tool_call_id: String,
}

impl Binding {
    fn same_tool_operation(&self, other: &Self) -> bool {
        self.run_id == other.run_id
            && self.session_id == other.session_id
            && self.node_id == other.node_id
            && self.source == other.source
            && self.tool_name == other.tool_name
            && self.tool_call_id == other.tool_call_id
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "record", deny_unknown_fields)]
enum Record {
    #[serde(rename = "begin")]
    Begin { binding: Binding },
    #[serde(rename = "acknowledge")]
    Acknowledge { binding: Binding },
    #[serde(rename = "channel.begin")]
    ChannelBegin { binding: channel::ChannelBinding },
    #[serde(rename = "channel.acknowledge")]
    ChannelAcknowledge { binding: channel::ChannelBinding },
    #[serde(rename = "authorization.begin")]
    AuthorizationBegin {
        binding: authorization::AuthorizationBinding,
    },
    #[serde(rename = "authorization.acknowledge")]
    AuthorizationAcknowledge {
        binding: authorization::AuthorizationBinding,
    },
}

#[derive(PartialEq, Eq)]
enum CompletionBinding {
    Tool(Binding),
    Channel(channel::ChannelBinding),
    Authorization(authorization::AuthorizationBinding),
}

impl CompletionBinding {
    fn lease_id(&self) -> &str {
        match self {
            Self::Tool(binding) => &binding.lease_id,
            Self::Channel(binding) => &binding.lease_id,
            Self::Authorization(binding) => &binding.lease_id,
        }
    }
    fn valid_for_run(&self, run_id: &str) -> bool {
        match self {
            Self::Tool(binding) => {
                binding.run_id == run_id
                    && binding.session_id == binding.run_id
                    && !binding.lease_id.is_empty()
                    && !binding.node_id.is_empty()
                    && !binding.source.source_id.is_empty()
                    && !binding.source.logical_path.is_empty()
                    && !binding.tool_name.is_empty()
                    && !binding.tool_call_id.is_empty()
            }
            Self::Channel(binding) => binding.valid_for_run(run_id),
            Self::Authorization(binding) => binding.valid_for_run(run_id),
        }
    }
}

#[derive(Clone)]
pub(crate) struct CompletionLog {
    native: Option<adam_workflow::StepCtx>,
    writable: RunWritable,
}

impl CompletionLog {
    pub(crate) fn for_workflow(workflow: &WorkflowCtx) -> Self {
        Self {
            writable: workflow.writable(Some(NAMESPACE)),
            native: workflow.session_step_context(),
        }
    }

    async fn records(&self) -> HarnessResult<BTreeMap<String, (CompletionBinding, bool)>> {
        if let Some(step) = &self.native {
            return indexed::pending(self, step).await;
        }
        self.legacy_records().await
    }

    async fn authorization_records(
        &self,
        attempts: &[String],
    ) -> HarnessResult<Vec<(CompletionBinding, bool)>> {
        if let Some(step) = &self.native {
            let mut records = Vec::new();
            for attempt in attempts {
                if let Some(record) = indexed::authorization(self, step, attempt).await? {
                    records.push(record);
                }
            }
            return Ok(records);
        }
        Ok(self.legacy_records().await?.into_values().collect())
    }

    async fn legacy_records(&self) -> HarnessResult<BTreeMap<String, (CompletionBinding, bool)>> {
        let tail = self.writable.tail_index().await.map_err(|_| invalid())?;
        let end = tail
            .checked_add(1)
            .and_then(|value| u64::try_from(value).ok())
            .ok_or_else(invalid)?;
        let mut records = BTreeMap::new();
        let mut next = 0;
        while next < end {
            let limit = ((end - next).min(PAGE_SIZE as u64)) as usize;
            let page = self
                .writable
                .read_chunks(next, limit)
                .await
                .map_err(|_| invalid())?;
            if page.start_index != next || page.chunks.is_empty() || page.chunks.len() > limit {
                return Err(invalid());
            }
            next += page.chunks.len() as u64;
            for chunk in page.chunks {
                if chunk.len() > MAX_RECORD_BYTES {
                    return Err(invalid());
                }
                let record: Record = serde_json::from_slice(&chunk).map_err(|_| invalid())?;
                self.apply(&mut records, record)?;
            }
        }
        Ok(records)
    }

    fn apply(
        &self,
        records: &mut BTreeMap<String, (CompletionBinding, bool)>,
        record: Record,
    ) -> HarnessResult<()> {
        let (binding, acknowledge) = match record {
            Record::Begin { binding } => (CompletionBinding::Tool(binding), false),
            Record::Acknowledge { binding } => (CompletionBinding::Tool(binding), true),
            Record::ChannelBegin { binding } => (CompletionBinding::Channel(binding), false),
            Record::ChannelAcknowledge { binding } => (CompletionBinding::Channel(binding), true),
            Record::AuthorizationBegin { binding } => {
                (CompletionBinding::Authorization(binding), false)
            }
            Record::AuthorizationAcknowledge { binding } => {
                (CompletionBinding::Authorization(binding), true)
            }
        };
        if !binding.valid_for_run(self.writable.run_id()) {
            return Err(invalid());
        }
        let lease_id = binding.lease_id().to_string();
        if acknowledge {
            let Some((original, acknowledged)) = records.get_mut(&lease_id) else {
                return Err(invalid());
            };
            if original != &binding {
                return Err(invalid());
            }
            *acknowledged = true;
        } else if records.insert(lease_id, (binding, false)).is_some() {
            return Err(invalid());
        }
        Ok(())
    }

    async fn append(&self, record: Record) -> HarnessResult<()> {
        if let Some(step) = &self.native {
            return indexed::append(self, step, record).await;
        }
        let bytes = serde_json::to_vec(&record).map_err(|_| invalid())?;
        if bytes.len() > MAX_RECORD_BYTES {
            return Err(invalid());
        }
        self.writable.write(bytes).await.map_err(|_| invalid())?;
        Ok(())
    }

    /// Validated original tool IDs for fresh-provider allocation, never replay/approval authority.
    pub(crate) async fn tool_call_ids(&self, session_id: &str) -> HarnessResult<Vec<String>> {
        if session_id.is_empty() || self.writable.run_id() != session_id {
            return Err(invalid());
        }
        Ok(self
            .legacy_records()
            .await?
            .into_values()
            .filter_map(|(binding, _)| match binding {
                CompletionBinding::Tool(binding) => Some(binding.tool_call_id),
                CompletionBinding::Channel(_) | CompletionBinding::Authorization(_) => None,
            })
            .collect())
    }

    pub(crate) async fn validate(&self) -> HarnessResult<()> {
        self.records().await.map(|_| ())
    }

    async fn validate_tool_begin(&self, binding: &Binding) -> HarnessResult<()> {
        if let Some(step) = &self.native {
            if indexed::lookup(self, step, &CompletionBinding::Tool(binding.clone()))
                .await?
                .is_some()
            {
                return Err(boundary(REPLAY_MESSAGE));
            }
            return Ok(());
        }
        let recorded = self.records().await?;
        if recorded.values().any(|(original, _)| {
            matches!(original, CompletionBinding::Tool(original) if original.same_tool_operation(binding))
        }) {
            // A body ACK is not an adopted tool result or permission to replay the body.
            // Compare the original validated operation binding, never an allocation-only ID set.
            return Err(boundary(REPLAY_MESSAGE));
        }
        Ok(())
    }

    pub(crate) async fn check_admission(&self) -> HarnessResult<()> {
        if self
            .records()
            .await?
            .values()
            .any(|(_, complete)| !complete)
        {
            return Err(boundary(PENDING_MESSAGE));
        }
        Ok(())
    }
}

/// An old execution can enter schema 2 only after every prior outward operation has an ACK.
/// Reading this legacy fold happens once, before the current cursor is first committed.
pub(crate) async fn verify_legacy_boundary(
    store: adam_workflow::SharedStore,
    run: &str,
) -> HarnessResult<()> {
    let log = CompletionLog {
        writable: RunWritable::new(store, run.into(), Some(NAMESPACE)),
        native: None,
    };
    authorization::validate_session(&log, Some(run)).await?;
    log.check_admission().await
}

struct SessionJournal {
    log: CompletionLog,
    context: Weak<Mutex<ContextContainer>>,
}

impl InlineCompletionJournal for SessionJournal {
    fn begin(
        &self,
        call: InlineCompletionCall,
    ) -> BoxFuture<'_, HarnessResult<Arc<dyn ToolCompletionLease>>> {
        Box::pin(async move {
            let binding = self.binding(call)?;
            self.log.validate_tool_begin(&binding).await?;
            self.log
                .append(Record::Begin {
                    binding: binding.clone(),
                })
                .await?;
            Ok(Arc::new(CompletionLease {
                binding,
                log: self.log.clone(),
                acknowledged: tokio::sync::Mutex::new(false),
            }) as Arc<dyn ToolCompletionLease>)
        })
    }

    fn check_admission(&self) -> BoxFuture<'_, HarnessResult<()>> {
        Box::pin(async {
            let session = self
                .context
                .upgrade()
                .and_then(|context| context.lock().get(&SESSION_ID_KEY).cloned());
            authorization::validate_session(&self.log, session.as_deref()).await?;
            self.log.check_admission().await
        })
    }
}

impl SessionJournal {
    fn binding(&self, call: InlineCompletionCall) -> HarnessResult<Binding> {
        let context = self.context.upgrade().ok_or_else(invalid)?;
        let context = context.lock();
        let session_id = context.get(&SESSION_ID_KEY).ok_or_else(invalid)?;
        if session_id != self.log.writable.run_id()
            || call.tool_name.is_empty()
            || call.tool_call_id.is_empty()
        {
            return Err(invalid());
        }
        let bundle = context.get(&BUNDLE_KEY).ok_or_else(invalid)?;
        let agent = bundle.resolved_agent();
        let mut source = None;
        for key in [
            &STEP_DYNAMIC_TOOL_METADATA_KEY,
            &TURN_DYNAMIC_TOOL_METADATA_KEY,
            &SESSION_DYNAMIC_TOOL_METADATA_KEY,
        ] {
            if let Some(metadata) = context.get(key).and_then(|values| {
                values
                    .iter()
                    .find(|value| value.base().name == call.tool_name)
            }) {
                let mut matches = agent
                    .dynamic_tool_resolvers
                    .iter()
                    .filter(|resolver| resolver.slug == metadata.base().resolver_slug);
                let resolver = matches.next().ok_or_else(invalid)?;
                if matches.next().is_some() {
                    return Err(invalid());
                }
                source = Some(resolver.source.clone());
                break;
            }
        }
        let source = match source {
            Some(source) => source,
            None => {
                let mut matches = agent
                    .tools
                    .iter()
                    .filter(|tool| tool.name == call.tool_name);
                let source = matches.next().ok_or_else(invalid)?.source.clone();
                if matches.next().is_some() {
                    return Err(invalid());
                }
                source
            }
        };
        Ok(Binding {
            lease_id: hex::encode(rand::random::<[u8; 32]>()),
            run_id: self.log.writable.run_id().to_string(),
            session_id: session_id.clone(),
            node_id: bundle
                .node_id
                .clone()
                .unwrap_or_else(|| ROOT_RUNTIME_AGENT_NODE_ID.to_string()),
            source,
            tool_name: call.tool_name,
            tool_call_id: call.tool_call_id,
        })
    }
}

struct CompletionLease {
    binding: Binding,
    log: CompletionLog,
    acknowledged: tokio::sync::Mutex<bool>,
}

impl std::fmt::Debug for CompletionLease {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ToolCompletionLease { .. }")
    }
}

impl ToolCompletionLease for CompletionLease {
    fn id(&self) -> &str {
        &self.binding.lease_id
    }

    fn acknowledge(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            let mut acknowledged = self.acknowledged.lock().await;
            if !*acknowledged {
                self.log
                    .append(Record::Acknowledge {
                        binding: self.binding.clone(),
                    })
                    .await
                    .map_err(|error| Box::new(error) as BoxError)?;
                *acknowledged = true;
            }
            Ok(())
        })
    }
}

/// Installs the framework journal bound to the actual session workflow, before native hooks.
#[doc(hidden)]
pub fn install_inline_completion_journal(context: &SharedContext, workflow: &WorkflowCtx) {
    let log = CompletionLog::for_workflow(workflow);
    channel::install_log(context, log.clone());
    let journal: Arc<dyn InlineCompletionJournal> = Arc::new(SessionJournal {
        log,
        context: Arc::downgrade(context),
    });
    context
        .lock()
        .set_virtual_context(&INLINE_COMPLETION_JOURNAL_KEY, journal);
}

fn boundary(message: &'static str) -> HarnessError {
    HarnessError::boundary_hook(HarnessError::message(message))
}

fn invalid() -> HarnessError {
    boundary(INVALID_MESSAGE)
}

#[cfg(test)]
#[path = "inline_completion_tests.rs"]
mod tests;

#[cfg(test)]
mod tool_replay_binding_tests {
    use super::*;

    #[test]
    fn only_the_same_original_tool_binding_blocks_a_new_lease() {
        let original = Binding {
            lease_id: "old-lease".into(),
            run_id: "run".into(),
            session_id: "run".into(),
            node_id: "node".into(),
            tool_name: "tool".into(),
            tool_call_id: "call".into(),
            source: serde_json::from_value(serde_json::json!({
                "sourceKind":"module", "logicalPath":"tools/tool.ts", "sourceId":"source"
            }))
            .unwrap(),
        };
        assert!(original.same_tool_operation(&Binding {
            lease_id: "new-lease".into(),
            ..original.clone()
        }));
        for different in [
            Binding {
                run_id: "foreign".into(),
                ..original.clone()
            },
            Binding {
                session_id: "foreign".into(),
                ..original.clone()
            },
            Binding {
                node_id: "foreign".into(),
                ..original.clone()
            },
            Binding {
                tool_name: "foreign".into(),
                ..original.clone()
            },
            Binding {
                tool_call_id: "fresh-call".into(),
                ..original.clone()
            },
            Binding {
                source: serde_json::from_value(serde_json::json!({
                    "sourceKind":"module", "logicalPath":"tools/other.ts", "sourceId":"source"
                }))
                .unwrap(),
                ..original.clone()
            },
        ] {
            assert!(!original.same_tool_operation(&different));
        }
    }
}
