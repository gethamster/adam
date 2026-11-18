//! Native channel effects share the run-wide private completion fold with inline tools.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use adam_channel::adapter::{AdapterEventFailure, ChannelAdapter, call_adapter_event_handler};
use adam_channel::adapter_context::AdapterContext;
use adam_context::keys::SESSION_ID_KEY;
use adam_context::{ContextContainer, ContextReaderExt, SharedContext};
use adam_definitions::channel::{ChannelCompletionLease, ChannelEventCompletion};
use adam_definitions::source_ref::ModuleSourceRef;
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::StreamEventBody;
use adam_runtime::graph::ROOT_RUNTIME_AGENT_NODE_ID;
use adam_runtime::runtime_context_keys::{BUNDLE_KEY, CHANNEL_KEY, CompiledBundle};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{CompletionLog, Record, invalid};
use crate::channel_source::{ChannelOrigin, resolve_channel_origin};

#[derive(Clone)]
struct ChannelJournal {
    log: CompletionLog,
    admission: Arc<tokio::sync::Mutex<()>>,
}

adam_context::context_key!(transient static CHANNEL_COMPLETION_LOG: ChannelJournal = "eve.internal.channelCompletionLog");

pub(super) fn install_log(context: &SharedContext, log: CompletionLog) {
    context.lock().set_virtual_context(
        &CHANNEL_COMPLETION_LOG,
        ChannelJournal {
            log,
            admission: Arc::new(tokio::sync::Mutex::new(())),
        },
    );
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub(super) enum ChannelEventIdentity {
    #[serde(rename = "turn.started")]
    TurnStarted { turn_id: String, sequence: u64 },
    #[serde(rename = "step.started")]
    StepStarted {
        turn_id: String,
        sequence: u64,
        step_index: u64,
    },
}

impl ChannelEventIdentity {
    fn from_event(event: &StreamEventBody) -> Option<Self> {
        match event {
            StreamEventBody::TurnStarted(data) => Some(Self::TurnStarted {
                turn_id: data.turn_id.clone(),
                sequence: data.sequence,
            }),
            StreamEventBody::StepStarted(data) => Some(Self::StepStarted {
                turn_id: data.turn_id.clone(),
                sequence: data.sequence,
                step_index: data.step_index,
            }),
            _ => None,
        }
    }
    fn valid(&self) -> bool {
        match self {
            Self::TurnStarted { turn_id, .. } | Self::StepStarted { turn_id, .. } => {
                !turn_id.is_empty()
            }
        }
    }
}

/// Metadata only: no state, transcript, arguments, caller text or credential content.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ChannelBinding {
    pub(super) lease_id: String,
    invocation_id: String,
    run_id: String,
    session_id: String,
    node_id: String,
    source: ModuleSourceRef,
    adapter_kind: String,
    native_kind: String,
    event: ChannelEventIdentity,
}

impl ChannelBinding {
    pub(super) fn valid_for_run(&self, run: &str) -> bool {
        self.run_id == run
            && self.session_id == run
            && !self.lease_id.is_empty()
            && !self.invocation_id.is_empty()
            && !self.node_id.is_empty()
            && !self.source.source_id.is_empty()
            && !self.source.logical_path.is_empty()
            && self
                .source
                .export_name
                .as_ref()
                .is_none_or(|name| !name.is_empty())
            && !self.adapter_kind.is_empty()
            && !self.native_kind.is_empty()
            && self.event.valid()
    }
}

struct CallbackLifetime(Arc<AtomicBool>);
impl Drop for CallbackLifetime {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

struct EventCompletion {
    log: CompletionLog,
    admission: Arc<tokio::sync::Mutex<()>>,
    context: Weak<Mutex<ContextContainer>>,
    bundle: CompiledBundle,
    adapter: ChannelAdapter,
    origin: ChannelOrigin,
    binding: ChannelBinding,
    active: Arc<AtomicBool>,
    attempted: AtomicBool,
    owner_id: String,
}

impl EventCompletion {
    fn create(
        context: &SharedContext,
        adapter: &ChannelAdapter,
        event: &StreamEventBody,
    ) -> Option<(Arc<Self>, CallbackLifetime)> {
        let event = ChannelEventIdentity::from_event(event)?;
        if !event.valid() {
            return None;
        }
        let ctx = context.lock();
        let journal = ctx.get(&CHANNEL_COMPLETION_LOG)?.clone();
        let log = journal.log;
        let session_id = ctx.get(&SESSION_ID_KEY)?.clone();
        if session_id != log.writable.run_id() {
            return None;
        }
        let bundle = ctx.get(&BUNDLE_KEY)?.clone();
        let current_adapter = ctx.get(&CHANNEL_KEY)?;
        if current_adapter.kind != adapter.kind
            || !Arc::ptr_eq(&current_adapter.behavior, &adapter.behavior)
        {
            return None;
        }
        let origin = resolve_channel_origin(&bundle.node.channels, adapter)?;
        let active = Arc::new(AtomicBool::new(true));
        let binding = ChannelBinding {
            lease_id: hex::encode(rand::random::<[u8; 32]>()),
            invocation_id: hex::encode(rand::random::<[u8; 32]>()),
            run_id: log.writable.run_id().to_string(),
            session_id,
            node_id: bundle
                .node_id
                .clone()
                .unwrap_or_else(|| ROOT_RUNTIME_AGENT_NODE_ID.to_string()),
            source: origin.source.clone(),
            native_kind: origin.native_kind.clone(),
            adapter_kind: adapter.kind.clone(),
            event,
        };
        // The capability and every returned lease retain this exact bundle. A registry retaining
        // either witness cannot collide with a later allocation at the same address.
        let owner_id = hex::encode(Sha256::digest(
            serde_json::to_vec(&(
                &binding.run_id,
                &binding.session_id,
                &binding.node_id,
                &binding.source,
                &binding.native_kind,
                &binding.adapter_kind,
                Arc::as_ptr(&bundle) as usize,
            ))
            .ok()?,
        ));
        Some((
            Arc::new(Self {
                log,
                admission: journal.admission,
                context: Arc::downgrade(context),
                bundle,
                adapter: adapter.clone(),
                origin,
                binding,
                active: active.clone(),
                attempted: AtomicBool::new(false),
                owner_id,
            }),
            CallbackLifetime(active),
        ))
    }

    fn verify(&self) -> Result<(), BoxError> {
        if !self.active.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        let context = self.context.upgrade().ok_or_else(unavailable)?;
        let context = context.lock();
        let session = context.get(&SESSION_ID_KEY).ok_or_else(unavailable)?;
        let bundle = context.get(&BUNDLE_KEY).ok_or_else(unavailable)?;
        let adapter = context.get(&CHANNEL_KEY).ok_or_else(unavailable)?;
        if session != &self.binding.session_id
            || !Arc::ptr_eq(bundle, &self.bundle)
            || adapter.kind != self.adapter.kind
            || !Arc::ptr_eq(&adapter.behavior, &self.adapter.behavior)
            || resolve_channel_origin(&bundle.node.channels, adapter).as_ref() != Some(&self.origin)
        {
            return Err(unavailable());
        }
        Ok(())
    }
}

impl ChannelEventCompletion for EventCompletion {
    fn owner_id(&self) -> &str {
        &self.owner_id
    }
    fn begin(&self) -> BoxFuture<'_, Result<Arc<dyn ChannelCompletionLease>, BoxError>> {
        Box::pin(async move {
            if self.attempted.swap(true, Ordering::AcqRel) {
                return Err(unavailable());
            }
            // Channel startup effects serialize check+append within this native context.
            // Inline tool admission retains its existing parallel contract.
            let _admission = self.admission.lock().await;
            self.verify()?;
            self.log
                .check_admission()
                .await
                .map_err(|error| Box::new(error) as BoxError)?;
            // One attempt only. An uncertain write may already be pending and never permits effects.
            self.log
                .append(Record::ChannelBegin {
                    binding: self.binding.clone(),
                })
                .await
                .map_err(|error| Box::new(error) as BoxError)?;
            // A detached or cancelled callback cannot gain fresh resource authority while append waits.
            self.verify()?;
            Ok(Arc::new(EventLease {
                log: self.log.clone(),
                binding: self.binding.clone(),
                acknowledged: tokio::sync::Mutex::new(false),
                owner_id: self.owner_id.clone(),
                _owner: self.bundle.clone(),
            }) as Arc<dyn ChannelCompletionLease>)
        })
    }
}

struct EventLease {
    owner_id: String,
    _owner: CompiledBundle,
    log: CompletionLog,
    binding: ChannelBinding,
    acknowledged: tokio::sync::Mutex<bool>,
}
impl ChannelCompletionLease for EventLease {
    fn owner_id(&self) -> &str {
        &self.owner_id
    }
    fn id(&self) -> &str {
        &self.binding.lease_id
    }
    fn acknowledge(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            let mut acknowledged = self.acknowledged.lock().await;
            if !*acknowledged {
                self.log
                    .append(Record::ChannelAcknowledge {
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

/// Only the actual adapter callback gets this scope; observers, model tools and later events do not.
/// An explicit empty scope masks an outer capability for nested or unsupported callbacks.
pub(crate) async fn call_event_handler(
    adapter: &ChannelAdapter,
    event: &StreamEventBody,
    context: &AdapterContext,
) -> Result<StreamEventBody, AdapterEventFailure> {
    let (completion, lifetime) = match EventCompletion::create(&context.ctx, adapter, event) {
        Some((completion, lifetime)) => (
            Some(completion as Arc<dyn ChannelEventCompletion>),
            Some(lifetime),
        ),
        None => (None, None),
    };
    let _lifetime = lifetime;
    adam_context::channel_completion::scope_channel_event_completion(
        context.ctx.clone(),
        completion,
        call_adapter_event_handler(adapter, event, context),
    )
    .await
}

fn unavailable() -> BoxError {
    Box::new(invalid())
}

#[cfg(test)]
#[path = "inline_channel_completion_tests.rs"]
mod tests;
