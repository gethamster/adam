//! Private parent-run records for remote child opening and dispatch attempts.
//!
//! Public handle coordinates locate these records; they never substitute for their authority.
use std::collections::{BTreeMap, BTreeSet};

use adam_definitions::BoxError;
use adam_runtime::dynamic_remote_credentials::DynamicRemoteOpeningBinding;
use adam_workflow::{Engine, RunWritable};
use serde::{Deserialize, Serialize};

use crate::remote_dispatch::{
    RemoteAgentStartRequestError, RemoteCreateReportedContract, RemoteCreateRequestContract,
    RemoteCreateUnconfirmedReason, is_safe_known_remote_session_id,
};
use crate::tools::receipt_identity::StartOperationMint;

const NAMESPACE: &str = "eve.internal.remoteChildBindings.v1";
const MAX_RECORD_BYTES: usize = 5 * 1024 * 1024;
const MAX_LOG_BYTES: usize = 64 * 1024 * 1024;
const MAX_RECORDS: u64 = 4096;
const PAGE_SIZE: usize = 8;

pub(crate) fn invalid() -> BoxError {
    "The remote child opening binding could not be verified.".into()
}

pub(crate) fn dynamic_resolver_id(node_id: &str) -> String {
    format!("dynamic:{node_id}")
}

pub(crate) fn is_dynamic_resolver(resolver_id: Option<&str>) -> bool {
    resolver_id.is_some_and(|id| id.starts_with("dynamic:"))
}

#[derive(Clone)]
#[doc(hidden)]
pub struct ChildBindingLog {
    writable: RunWritable,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Opening {
    operation_id: String,
    call_id: String,
    parent_turn_id: String,
    binding: DynamicRemoteOpeningBinding,
}

// Authored starts have no dynamic evaluation. Retain only their exact dispatch coordinates.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StaticOpening {
    operation_id: String,
    owner_id: String,
    call_id: String,
    parent_turn_id: String,
    name: String,
    node_id: String,
    url: String,
    path: String,
    callback_base_url: String,
    #[serde(
        default,
        skip_serializing_if = "adam_definitions::subagent::RemoteAgentProtocol::is_native_unversioned"
    )]
    remote_protocol: adam_definitions::subagent::RemoteAgentProtocol,
}

/// A peer named a child, but its accepted contract never became a usable native address.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct NamedUnconfirmedStart {
    pub(crate) child_session_id: String,
    pub(crate) requested_contract: RemoteCreateRequestContract,
    pub(crate) reported_contract: RemoteCreateReportedContract,
    pub(crate) reason: RemoteCreateUnconfirmedReason,
}

impl NamedUnconfirmedStart {
    pub(crate) fn from_error(error: &RemoteAgentStartRequestError) -> Option<Self> {
        let outcome = Self {
            child_session_id: error.remote_session_id.clone()?,
            requested_contract: error.requested_contract,
            reported_contract: error.reported_contract,
            reason: error.reason,
        };
        outcome.is_valid().then_some(outcome)
    }

    fn is_valid(&self) -> bool {
        is_safe_known_remote_session_id(&self.child_session_id)
            && self.reported_contract.is_bounded()
            && match self.reason {
                RemoteCreateUnconfirmedReason::InvalidResponse => {
                    self.reported_contract != RemoteCreateReportedContract::Unavailable
                }
                RemoteCreateUnconfirmedReason::MalformedContract => {
                    self.reported_contract == RemoteCreateReportedContract::Malformed
                }
                RemoteCreateUnconfirmedReason::UnimplementedContract => matches!(
                    self.reported_contract,
                    RemoteCreateReportedContract::Version { .. }
                        | RemoteCreateReportedContract::Absent
                ),
                _ => false,
            }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
enum Record {
    StaticPrepare {
        opening: StaticOpening,
    },
    Prepare {
        opening: Opening,
    },
    StartRequested {
        operation_id: String,
    },
    VersionedStartRequested {
        operation_id: String,
        version: u8,
        parent_position: Option<adam_protocol::RequestCoordinates>,
        forward_principal: bool,
    },
    RefusedBeforeAdmission {
        operation_id: String,
        requested_version: u8,
        receiver_version: u8,
    },
    VersionedStarted {
        operation_id: String,
        child_session_id: String,
        protocol_version: Option<u8>,
    },
    CurrentContinuationRequested {
        operation_id: String,
        continuation_id: String,
        call_id: String,
        parent_position: adam_protocol::RequestCoordinates,
        reply: bool,
    },
    CurrentContinuationConfirmed {
        operation_id: String,
        continuation_id: String,
    },
    StartUnconfirmed {
        operation_id: String,
        outcome: NamedUnconfirmedStart,
    },
    Started {
        operation_id: String,
        child_session_id: String,
    },
    Call {
        operation_id: String,
        child_session_id: String,
        call_id: String,
    },
}

struct Entry {
    opening: Opening,
    attempt: Attempt,
    calls: BTreeSet<String>,
}

#[derive(Default)]
struct Attempt {
    requested: bool,
    requested_index: Option<u64>,
    second_requested_index: Option<u64>,
    requested_version: Option<u8>,
    refused_before_admission: bool,
    terminal_refused_before_admission: bool,
    accepted_version: Option<u8>,
    parent_position: Option<adam_protocol::RequestCoordinates>,
    forward_principal: bool,
    call_positions: BTreeMap<String, adam_protocol::RequestCoordinates>,
    continuations: BTreeMap<String, continuation::ContinuationAttempt>,
    child_session_id: Option<String>,
    unconfirmed: Option<NamedUnconfirmedStart>,
}

impl Attempt {
    fn state(&self) -> StartState {
        match (&self.unconfirmed, &self.child_session_id) {
            (Some(outcome), _) => StartState::Unconfirmed(outcome.clone()),
            (_, Some(child)) => StartState::Started(child.clone()),
            _ if self.terminal_refused_before_admission => StartState::RefusedTerminal,
            _ if self.refused_before_admission && self.second_requested_index.is_none() => {
                StartState::RefusedBeforeAdmission
            }
            _ if self.requested => StartState::Requested,
            _ => StartState::Prepared,
        }
    }
}

struct StaticEntry {
    opening: StaticOpening,
    attempt: Attempt,
}

#[derive(Default)]
struct Entries {
    operations: BTreeMap<String, Entry>,
    static_operations: BTreeMap<String, StaticEntry>,
    bytes: usize,
    records: u64,
}

impl Entries {
    fn attempt(&self, id: &str) -> Option<&Attempt> {
        self.operations
            .get(id)
            .map(|entry| &entry.attempt)
            .or_else(|| self.static_operations.get(id).map(|entry| &entry.attempt))
    }

    fn attempt_mut(&mut self, id: &str) -> Option<&mut Attempt> {
        if let Some(entry) = self.operations.get_mut(id) {
            Some(&mut entry.attempt)
        } else {
            self.static_operations
                .get_mut(id)
                .map(|entry| &mut entry.attempt)
        }
    }

    fn child_belongs_elsewhere(&self, operation_id: &str, child: &str) -> bool {
        // Dynamic credential lookup addresses a child by ID and retains its existing uniqueness
        // rule. Static attempts are addressed by owner/operation; independent peers may reuse IDs.
        self.operations.contains_key(operation_id)
            && self.operations.iter().any(|(id, entry)| {
                id != operation_id && entry.attempt.child_session_id.as_deref() == Some(child)
            })
    }

    fn apply(&mut self, parent: &str, record: Record) -> Result<(), BoxError> {
        match record {
            Record::StaticPrepare { opening } => {
                if opening.operation_id.is_empty()
                    || opening.owner_id.is_empty()
                    || opening.call_id.is_empty()
                    || opening.parent_turn_id.is_empty()
                    || opening.name.is_empty()
                    || opening.node_id.is_empty()
                    || opening.url.is_empty()
                    || opening.path.is_empty()
                    || opening.callback_base_url.is_empty()
                    || opening.operation_id
                        != adam_harness::handles::operation_id::derive_agent_operation_id(
                            &opening.call_id,
                            parent,
                            &opening.parent_turn_id,
                        )
                    || self.operations.contains_key(&opening.operation_id)
                    || self.static_operations.iter().any(|(id, entry)| {
                        id != &opening.operation_id
                            && entry.opening.owner_id == opening.owner_id
                            && entry.opening.call_id == opening.call_id
                    })
                {
                    return Err(invalid());
                }
                if let Some(prior) = self.static_operations.get(&opening.operation_id) {
                    if prior.opening != opening {
                        return Err(invalid());
                    }
                } else {
                    self.static_operations.insert(
                        opening.operation_id.clone(),
                        StaticEntry {
                            opening,
                            attempt: Attempt::default(),
                        },
                    );
                }
            }

            Record::Prepare { opening } => {
                if self.static_operations.contains_key(&opening.operation_id)
                    || opening.binding.parent_session_id() != parent
                    || opening.operation_id.is_empty()
                    || opening.call_id.is_empty()
                    || opening.parent_turn_id.is_empty()
                    || opening.operation_id
                        != adam_harness::handles::operation_id::derive_agent_operation_id(
                            &opening.call_id,
                            parent,
                            &opening.parent_turn_id,
                        )
                {
                    return Err(invalid());
                }
                if let Some(prior) = self.operations.get(&opening.operation_id) {
                    if prior.opening != opening {
                        return Err(invalid());
                    }
                } else {
                    self.operations.insert(
                        opening.operation_id.clone(),
                        Entry {
                            calls: BTreeSet::from([opening.call_id.clone()]),
                            opening,
                            attempt: Attempt::default(),
                        },
                    );
                }
            }
            Record::StartRequested { operation_id } => {
                if self.remote_protocol(&operation_id)?
                    != adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned
                {
                    return Err(invalid());
                }
                let index = self.records;
                let attempt = self.attempt_mut(&operation_id).ok_or_else(invalid)?;
                attempt.requested = true;
                attempt.requested_index.get_or_insert(index);
            }
            record @ (Record::VersionedStartRequested { .. }
            | Record::RefusedBeforeAdmission { .. }
            | Record::VersionedStarted { .. }) => self.apply_versioned(record)?,
            record @ (Record::CurrentContinuationRequested { .. }
            | Record::CurrentContinuationConfirmed { .. }) => {
                self.apply_continuation(parent, record)?
            }
            Record::StartUnconfirmed {
                operation_id,
                outcome,
            } => {
                let entry = self.attempt_mut(&operation_id).ok_or_else(invalid)?;
                if entry.terminal_refused_before_admission
                    || !outcome.is_valid()
                    || !entry.requested
                    || entry.child_session_id.is_some()
                    || entry
                        .unconfirmed
                        .as_ref()
                        .is_some_and(|prior| prior != &outcome)
                {
                    return Err(invalid());
                }
                entry.unconfirmed = Some(outcome);
            }
            Record::Started {
                operation_id,
                child_session_id,
            } => {
                if child_session_id.is_empty()
                    || self.child_belongs_elsewhere(&operation_id, &child_session_id)
                {
                    return Err(invalid());
                }
                let entry = self.attempt_mut(&operation_id).ok_or_else(invalid)?;
                if entry.terminal_refused_before_admission
                    || !entry.requested
                    || entry.unconfirmed.is_some()
                {
                    return Err(invalid());
                }
                if entry
                    .child_session_id
                    .as_ref()
                    .is_some_and(|id| id != &child_session_id)
                {
                    return Err(invalid());
                }
                entry.child_session_id = Some(child_session_id);
            }
            Record::Call {
                operation_id,
                child_session_id,
                call_id,
            } => {
                if call_id.is_empty() {
                    return Err(invalid());
                }
                let entry = self.operations.get_mut(&operation_id).ok_or_else(invalid)?;
                if entry.attempt.child_session_id.as_deref() != Some(&child_session_id) {
                    return Err(invalid());
                }
                entry.calls.insert(call_id);
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum StartState {
    Prepared,
    Requested,
    RefusedBeforeAdmission,
    RefusedTerminal,
    Unconfirmed(NamedUnconfirmedStart),
    Started(String),
}

impl ChildBindingLog {
    pub(crate) fn parent_session_id(&self) -> &str {
        self.writable.run_id()
    }
    pub(crate) fn for_parent(engine: &Engine, parent_session_id: &str) -> Result<Self, BoxError> {
        if parent_session_id.is_empty() {
            return Err(invalid());
        }
        Ok(Self {
            writable: engine.writable(parent_session_id, Some(NAMESPACE)),
        })
    }

    async fn entries(&self) -> Result<Entries, BoxError> {
        let end = self
            .writable
            .tail_index()
            .await
            .map_err(|_| invalid())?
            .checked_add(1)
            .and_then(|index| u64::try_from(index).ok())
            .ok_or_else(invalid)?;
        if end > MAX_RECORDS {
            return Err(invalid());
        }
        let mut entries = Entries::default();
        let mut next = 0;
        while next < end {
            let limit = (end - next).min(PAGE_SIZE as u64) as usize;
            let page = self
                .writable
                .read_chunks(next, limit)
                .await
                .map_err(|_| invalid())?;
            if page.start_index != next || page.chunks.is_empty() || page.chunks.len() > limit {
                return Err(invalid());
            }
            next += page.chunks.len() as u64;
            for bytes in page.chunks {
                entries.bytes = entries.bytes.checked_add(bytes.len()).ok_or_else(invalid)?;
                if bytes.len() > MAX_RECORD_BYTES || entries.bytes > MAX_LOG_BYTES {
                    return Err(invalid());
                }
                entries.apply(
                    self.writable.run_id(),
                    serde_json::from_slice(&bytes).map_err(|_| invalid())?,
                )?;
                entries.records += 1;
            }
        }
        Ok(entries)
    }

    async fn append(&self, entries: &Entries, record: Record) -> Result<(), BoxError> {
        self.append_at(entries, record).await.map(|_| ())
    }

    async fn append_at(&self, entries: &Entries, record: Record) -> Result<u64, BoxError> {
        let bytes = serde_json::to_vec(&record).map_err(|_| invalid())?;
        if bytes.len() > MAX_RECORD_BYTES
            || entries
                .bytes
                .checked_add(bytes.len())
                .is_none_or(|total| total > MAX_LOG_BYTES)
            || entries.records >= MAX_RECORDS
        {
            return Err(invalid());
        }
        // An uncertain append never permits an effect. A retry may reconcile the exact record.
        let index = self.writable.write(bytes).await.map_err(|_| invalid())?;
        self.entries().await?;
        Ok(index)
    }

    pub(crate) async fn prepare(
        &self,
        operation: &StartOperationMint,
        binding: &DynamicRemoteOpeningBinding,
    ) -> Result<StartOperationMint, BoxError> {
        let opening = Opening {
            operation_id: operation.operation_id().into(),
            call_id: operation.operation.call_id().into(),
            parent_turn_id: operation.operation.parent_turn_id().into(),
            binding: binding.clone(),
        };
        if binding.parent_session_id() != self.writable.run_id()
            || operation.identity.name != binding.destination_name()
            || operation.identity.node_id != binding.node_id()
            || operation.operation.call_id().is_empty()
            || operation.operation.parent_turn_id().is_empty()
        {
            return Err(invalid());
        }
        let entries = self.entries().await?;
        if entries
            .static_operations
            .contains_key(operation.operation_id())
        {
            return Err(invalid());
        }
        if let Some(prior) = entries.operations.get(operation.operation_id()) {
            if prior.opening.binding != *binding
                || prior.opening.call_id != opening.call_id
                || operation.identity.id
                    != adam_harness::handles::store::derive_agent_id(
                        binding.destination_name(),
                        &prior.opening.operation_id,
                    )
            {
                return Err(invalid());
            }
            return Ok(StartOperationMint {
                identity: operation.identity.clone(),
                operation: adam_harness::handles::store::AgentOperation::Start {
                    id: prior.opening.operation_id.clone(),
                    call_id: prior.opening.call_id.clone(),
                    parent_turn_id: prior.opening.parent_turn_id.clone(),
                },
            });
        }
        if operation.operation_id()
            != adam_harness::handles::operation_id::derive_agent_operation_id(
                operation.operation.call_id(),
                self.writable.run_id(),
                operation.operation.parent_turn_id(),
            )
            || operation.identity.id
                != adam_harness::handles::store::derive_agent_id(
                    binding.destination_name(),
                    operation.operation_id(),
                )
        {
            return Err(invalid());
        }
        self.append(&entries, Record::Prepare { opening }).await?;
        Ok(operation.clone())
    }

    fn static_opening(
        operation: &StartOperationMint,
        owner_id: &str,
        remote: &adam_runtime::types::ResolvedRuntimeRemoteAgentNode,
        callback_base_url: &str,
    ) -> Result<StaticOpening, BoxError> {
        if operation.identity.name != remote.name
            || operation.identity.node_id != remote.node_id
            || operation.identity.id
                != adam_harness::handles::store::derive_agent_id(
                    &remote.name,
                    operation.operation_id(),
                )
        {
            return Err(invalid());
        }
        Ok(StaticOpening {
            operation_id: operation.operation_id().into(),
            owner_id: owner_id.into(),
            call_id: operation.operation.call_id().into(),
            parent_turn_id: operation.operation.parent_turn_id().into(),
            name: remote.name.clone(),
            node_id: remote.node_id.clone(),
            url: remote.url.clone(),
            path: remote.path.clone(),
            callback_base_url: callback_base_url.into(),
            remote_protocol: remote.remote_protocol,
        })
    }

    /// The owner writes this before creating a fresh reservation, never for an old reservation.
    pub(crate) async fn prepare_static(
        &self,
        operation: &StartOperationMint,
        owner_id: &str,
        remote: &adam_runtime::types::ResolvedRuntimeRemoteAgentNode,
        callback_base_url: &str,
    ) -> Result<StartOperationMint, BoxError> {
        let mut opening = Self::static_opening(operation, owner_id, remote, callback_base_url)?;
        let entries = self.entries().await?;
        if entries.operations.contains_key(operation.operation_id()) {
            return Err(invalid());
        }
        if let Some(prior) = entries.static_operations.values().find(|entry| {
            entry.opening.owner_id == owner_id && entry.opening.call_id == opening.call_id
        }) {
            // A parent journal replay may have lost the reservation/return acknowledgment.
            // The private owner/call record, not a new turn, retains the original operation.
            opening.operation_id.clone_from(&prior.opening.operation_id);
            opening
                .parent_turn_id
                .clone_from(&prior.opening.parent_turn_id);
            if prior.opening != opening {
                return Err(invalid());
            }
            return Ok(crate::tools::receipt_identity::mint_start_operation(
                &opening.call_id,
                &opening.name,
                &opening.node_id,
                self.parent_session_id(),
                &opening.parent_turn_id,
            ));
        }
        if entries
            .static_operations
            .contains_key(operation.operation_id())
        {
            return Err(invalid());
        }
        let mut validation = Entries::default();
        validation.apply(
            self.parent_session_id(),
            Record::StaticPrepare {
                opening: opening.clone(),
            },
        )?;
        self.append(&entries, Record::StaticPrepare { opening })
            .await?;
        Ok(operation.clone())
    }

    pub(crate) async fn static_start_state(
        &self,
        operation: &StartOperationMint,
        owner_id: &str,
        remote: &adam_runtime::types::ResolvedRuntimeRemoteAgentNode,
        callback_base_url: &str,
    ) -> Result<StartState, BoxError> {
        let mut opening = Self::static_opening(operation, owner_id, remote, callback_base_url)?;
        let entries = self.entries().await?;
        let entry = entries
            .static_operations
            .get(operation.operation_id())
            .ok_or_else(invalid)?;
        opening
            .parent_turn_id
            .clone_from(&entry.opening.parent_turn_id);
        if entry.opening != opening {
            return Err(invalid());
        }
        Ok(entry.attempt.state())
    }

    pub(crate) async fn started(
        &self,
        operation_id: &str,
        child_session_id: &str,
    ) -> Result<(), BoxError> {
        let entries = self.entries().await?;
        if child_session_id.is_empty()
            || entries.child_belongs_elsewhere(operation_id, child_session_id)
        {
            return Err(invalid());
        }
        let entry = entries.attempt(operation_id).ok_or_else(invalid)?;
        if entry.terminal_refused_before_admission
            || !entry.requested
            || entry.unconfirmed.is_some()
        {
            return Err(invalid());
        }
        if let Some(prior) = &entry.child_session_id {
            return if prior == child_session_id {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        self.append(
            &entries,
            Record::Started {
                operation_id: operation_id.into(),
                child_session_id: child_session_id.into(),
            },
        )
        .await
    }

    /// Record an unusable accepted response without creating a normal child address.
    pub(crate) async fn unconfirmed_start(
        &self,
        operation_id: &str,
        outcome: &NamedUnconfirmedStart,
    ) -> Result<(), BoxError> {
        let entries = self.entries().await?;
        let attempt = entries.attempt(operation_id).ok_or_else(invalid)?;
        if attempt.terminal_refused_before_admission
            || !outcome.is_valid()
            || !attempt.requested
            || attempt.child_session_id.is_some()
        {
            return Err(invalid());
        }
        if let Some(prior) = &attempt.unconfirmed {
            return if prior == outcome {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        match self
            .append(
                &entries,
                Record::StartUnconfirmed {
                    operation_id: operation_id.into(),
                    outcome: outcome.clone(),
                },
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(_) => match self.start_state(operation_id).await {
                Ok(StartState::Unconfirmed(recorded)) if &recorded == outcome => Ok(()),
                _ => Err(invalid()),
            },
        }
    }

    pub(crate) async fn start_state(&self, operation_id: &str) -> Result<StartState, BoxError> {
        let entries = self.entries().await?;
        let entry = entries.attempt(operation_id).ok_or_else(invalid)?;
        Ok(entry.state())
    }

    /// Called after credentials resolve, immediately before the HTTP transport can dispatch.
    pub(crate) async fn request_start(&self, operation_id: &str) -> Result<(), BoxError> {
        let entries = self.entries().await?;
        let entry = entries.attempt(operation_id).ok_or_else(invalid)?;
        if entry.requested || entry.child_session_id.is_some() {
            return Err(invalid());
        }
        let index = self
            .append_at(
                &entries,
                Record::StartRequested {
                    operation_id: operation_id.into(),
                },
            )
            .await?;
        // stream_write returns a unique atomic append index. If overlapping dispatchers both
        // observed Prepared, only the first Requested record authorizes its own physical send.
        let committed = self.entries().await?;
        if committed
            .attempt(operation_id)
            .and_then(|attempt| attempt.requested_index)
            != Some(index)
        {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) async fn associate_call(
        &self,
        child_session_id: &str,
        call_id: &str,
    ) -> Result<(), BoxError> {
        if call_id.is_empty() {
            return Err(invalid());
        }
        let entries = self.entries().await?;
        let entry = entries
            .operations
            .values()
            .find(|entry| entry.attempt.child_session_id.as_deref() == Some(child_session_id))
            .ok_or_else(invalid)?;
        if entry.calls.contains(call_id) {
            return Ok(());
        }
        self.append(
            &entries,
            Record::Call {
                operation_id: entry.opening.operation_id.clone(),
                child_session_id: child_session_id.into(),
                call_id: call_id.into(),
            },
        )
        .await
    }

    pub(crate) async fn opening(
        &self,
        child_session_id: &str,
        call_id: Option<&str>,
    ) -> Result<Option<DynamicRemoteOpeningBinding>, BoxError> {
        let entries = self.entries().await?;
        let Some(entry) = entries
            .operations
            .values()
            .find(|entry| entry.attempt.child_session_id.as_deref() == Some(child_session_id))
        else {
            return Ok(None);
        };
        if call_id.is_some_and(|id| !entry.calls.contains(id)) {
            return Err(invalid());
        }
        Ok(Some(entry.opening.binding.clone()))
    }
}

#[path = "child_binding/versioned.rs"]
mod versioned;
pub(crate) use versioned::RemoteStartBinding;

#[path = "child_binding/continuation.rs"]
mod continuation;
pub(crate) use continuation::CurrentContinuationRequest;
