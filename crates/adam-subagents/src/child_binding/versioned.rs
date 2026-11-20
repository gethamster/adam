//! Physical negotiation remains owned by the existing private opening record.

use super::*;
use crate::remote_dispatch::RemoteStartDispatch;
use adam_protocol::RequestCoordinates;

/// Parent-owned coordinates for one accepted remote child, never callback-supplied authority.
pub(crate) struct RemoteStartBinding {
    pub(crate) protocol_version: Option<u8>,
    pub(crate) parent_position: Option<RequestCoordinates>,
    pub(crate) child_session_id: String,
    pub(crate) call_id: String,
    pub(crate) name: String,
    pub(crate) url: String,
    pub(crate) node_id: String,
    pub(crate) resolver_id: String,
    pub(crate) forward_principal: bool,
}

impl ChildBindingLog {
    pub(crate) async fn dispatch_versioned_start(
        &self,
        operation_id: &str,
        event: RemoteStartDispatch,
        parent_position: Option<RequestCoordinates>,
        forward_principal: bool,
    ) -> Result<(), BoxError> {
        let entries = self.entries().await?;
        let profile = entries.remote_protocol(operation_id)?;
        if event == RemoteStartDispatch::NativeRequested {
            return if profile == adam_definitions::subagent::RemoteAgentProtocol::NativeUnversioned
            {
                self.request_start(operation_id).await
            } else {
                Err(invalid())
            };
        }
        if profile != adam_definitions::subagent::RemoteAgentProtocol::Current {
            return Err(invalid());
        }
        let attempt = entries.attempt(operation_id).ok_or_else(invalid)?;
        match event {
            RemoteStartDispatch::NativeRequested => unreachable!("handled native dispatch"),
            RemoteStartDispatch::Requested { version } => {
                if attempt.terminal_refused_before_admission
                    || attempt.child_session_id.is_some()
                    || attempt.unconfirmed.is_some()
                    || match version {
                        3 => attempt.requested,
                        2 => {
                            !attempt.refused_before_admission
                                || attempt.second_requested_index.is_some()
                        }
                        _ => true,
                    }
                {
                    return Err(invalid());
                }
                let index = self
                    .append_at(
                        &entries,
                        Record::VersionedStartRequested {
                            operation_id: operation_id.into(),
                            version,
                            parent_position: if version == 2 {
                                attempt.parent_position.clone()
                            } else {
                                parent_position
                            },
                            forward_principal: if version == 2 {
                                attempt.forward_principal
                            } else {
                                forward_principal
                            },
                        },
                    )
                    .await?;
                let committed = self.entries().await?;
                let attempt = committed.attempt(operation_id).ok_or_else(invalid)?;
                let first = if version == 3 {
                    attempt.requested_index
                } else {
                    attempt.second_requested_index
                };
                if first != Some(index) {
                    return Err(invalid());
                }
                Ok(())
            }
            RemoteStartDispatch::RefusedBeforeAdmission {
                requested_version,
                receiver_version,
            } => {
                let terminal = requested_version == 2 && receiver_version == 2;
                if if terminal {
                    attempt.terminal_refused_before_admission
                } else {
                    requested_version == 3
                        && receiver_version == 2
                        && attempt.refused_before_admission
                } {
                    return Ok(());
                }
                if !matches!((requested_version, receiver_version), (3, 2) | (2, 2))
                    || attempt.requested_version != Some(requested_version)
                    || (terminal
                        && (!attempt.refused_before_admission
                            || attempt.second_requested_index.is_none()))
                    || attempt.child_session_id.is_some()
                    || attempt.unconfirmed.is_some()
                {
                    return Err(invalid());
                }
                let record = Record::RefusedBeforeAdmission {
                    operation_id: operation_id.into(),
                    requested_version,
                    receiver_version,
                };
                match self.append(&entries, record).await {
                    Ok(()) => Ok(()),
                    Err(_) => {
                        // A committed refusal can be reconciled. A Requested append never
                        // becomes permission to send its physical request again.
                        let committed = self.entries().await?;
                        if committed.attempt(operation_id).is_some_and(|attempt| {
                            if terminal {
                                attempt.terminal_refused_before_admission
                            } else {
                                attempt.refused_before_admission
                            }
                        }) {
                            Ok(())
                        } else {
                            Err(invalid())
                        }
                    }
                }
            }
        }
    }

    pub(crate) async fn started_versioned(
        &self,
        operation_id: &str,
        child_session_id: &str,
        protocol_version: Option<u8>,
    ) -> Result<(), BoxError> {
        let entries = self.entries().await?;
        let attempt = entries.attempt(operation_id).ok_or_else(invalid)?;
        if attempt.terminal_refused_before_admission {
            return Err(invalid());
        }
        if attempt.requested_version.is_none() && protocol_version.is_none() {
            return self.started(operation_id, child_session_id).await;
        }
        if attempt.child_session_id.as_deref() == Some(child_session_id) {
            return if attempt.accepted_version == protocol_version {
                Ok(())
            } else {
                Err(invalid())
            };
        }
        let record = Record::VersionedStarted {
            operation_id: operation_id.into(),
            child_session_id: child_session_id.into(),
            protocol_version,
        };
        match self.append(&entries, record).await {
            Ok(()) => Ok(()),
            Err(_) => {
                let committed = self.entries().await?;
                if committed.attempt(operation_id).is_some_and(|attempt| {
                    attempt.child_session_id.as_deref() == Some(child_session_id)
                        && attempt.accepted_version == protocol_version
                }) {
                    Ok(())
                } else {
                    Err(invalid())
                }
            }
        }
    }

    pub(crate) async fn remote_start(
        &self,
        child_session_id: &str,
        call_id: &str,
    ) -> Result<Option<RemoteStartBinding>, BoxError> {
        if child_session_id.is_empty() || call_id.is_empty() {
            return Err(invalid());
        }
        let entries = self.entries().await?;
        let static_binding = entries.static_operations.values().find(|entry| {
            (entry.opening.call_id == call_id || entry.attempt.call_positions.contains_key(call_id))
                && entry.attempt.child_session_id.as_deref() == Some(child_session_id)
        });
        let dynamic_binding = entries.operations.values().find(|entry| {
            (entry.calls.contains(call_id) || entry.attempt.call_positions.contains_key(call_id))
                && entry.attempt.child_session_id.as_deref() == Some(child_session_id)
        });
        if static_binding.is_some() && dynamic_binding.is_some() {
            return Err(invalid());
        }
        let binding = if let Some(entry) = static_binding {
            RemoteStartBinding {
                protocol_version: entry.attempt.accepted_version,
                parent_position: entry
                    .attempt
                    .call_positions
                    .get(call_id)
                    .cloned()
                    .or_else(|| entry.attempt.parent_position.clone()),
                child_session_id: child_session_id.into(),
                call_id: call_id.into(),
                name: entry.opening.name.clone(),
                url: entry.opening.url.clone(),
                node_id: entry.opening.node_id.clone(),
                resolver_id: entry.opening.node_id.clone(),
                forward_principal: entry.attempt.forward_principal,
            }
        } else if let Some(entry) = dynamic_binding {
            RemoteStartBinding {
                protocol_version: entry.attempt.accepted_version,
                parent_position: entry
                    .attempt
                    .call_positions
                    .get(call_id)
                    .cloned()
                    .or_else(|| entry.attempt.parent_position.clone()),
                child_session_id: child_session_id.into(),
                call_id: call_id.into(),
                name: entry.opening.binding.destination_name().into(),
                url: entry.opening.binding.destination_url().into(),
                node_id: entry.opening.binding.node_id().into(),
                resolver_id: dynamic_resolver_id(entry.opening.binding.node_id()),
                forward_principal: entry.attempt.forward_principal,
            }
        } else {
            return Ok(None);
        };
        Ok(Some(binding))
    }
}

impl Entries {
    pub(super) fn remote_protocol(
        &self,
        operation_id: &str,
    ) -> Result<adam_definitions::subagent::RemoteAgentProtocol, BoxError> {
        self.static_operations
            .get(operation_id)
            .map(|entry| entry.opening.remote_protocol)
            .or_else(|| {
                self.operations
                    .get(operation_id)
                    .map(|entry| entry.opening.binding.remote_protocol())
            })
            .ok_or_else(invalid)
    }

    pub(super) fn apply_versioned(&mut self, record: Record) -> Result<(), BoxError> {
        let operation_id = match &record {
            Record::VersionedStartRequested { operation_id, .. }
            | Record::RefusedBeforeAdmission { operation_id, .. }
            | Record::VersionedStarted { operation_id, .. } => operation_id,
            _ => return Err(invalid()),
        };
        if self.remote_protocol(operation_id)?
            != adam_definitions::subagent::RemoteAgentProtocol::Current
        {
            return Err(invalid());
        }
        match record {
            Record::VersionedStartRequested {
                operation_id,
                version,
                parent_position,
                forward_principal,
            } => {
                let index = self.records;
                let attempt = self.attempt_mut(&operation_id).ok_or_else(invalid)?;
                if attempt.terminal_refused_before_admission
                    || !matches!(version, 2 | 3)
                    || attempt.child_session_id.is_some()
                    || attempt.unconfirmed.is_some()
                    || (version == 3
                        && (attempt.refused_before_admission
                            || attempt.requested_version.is_some_and(|prior| prior != 3)))
                    || (version == 2 && !attempt.refused_before_admission)
                    || (attempt.requested && attempt.requested_version.is_none())
                    || parent_position
                        .as_ref()
                        .is_some_and(|position| position.turn_id.is_empty())
                    || (attempt.requested
                        && (attempt.parent_position != parent_position
                            || attempt.forward_principal != forward_principal))
                {
                    return Err(invalid());
                }
                attempt.requested = true;
                attempt.requested_version = Some(version);
                attempt.parent_position = parent_position;
                attempt.forward_principal = forward_principal;
                if version == 3 {
                    attempt.requested_index.get_or_insert(index);
                } else {
                    attempt.second_requested_index.get_or_insert(index);
                }
            }
            Record::RefusedBeforeAdmission {
                operation_id,
                requested_version,
                receiver_version,
            } => {
                let attempt = self.attempt_mut(&operation_id).ok_or_else(invalid)?;
                let terminal = requested_version == 2 && receiver_version == 2;
                if !matches!((requested_version, receiver_version), (3, 2) | (2, 2))
                    || !attempt.requested
                    || attempt.requested_version != Some(requested_version)
                    || (terminal
                        && (!attempt.refused_before_admission
                            || attempt.second_requested_index.is_none()))
                    || attempt.child_session_id.is_some()
                    || attempt.unconfirmed.is_some()
                {
                    return Err(invalid());
                }
                if terminal {
                    attempt.terminal_refused_before_admission = true;
                } else {
                    attempt.refused_before_admission = true;
                }
            }
            Record::VersionedStarted {
                operation_id,
                child_session_id,
                protocol_version,
            } => {
                if !is_safe_known_remote_session_id(&child_session_id)
                    || self.child_belongs_elsewhere(&operation_id, &child_session_id)
                    || protocol_version.is_some_and(|version| !matches!(version, 2 | 3))
                {
                    return Err(invalid());
                }
                let attempt = self.attempt_mut(&operation_id).ok_or_else(invalid)?;
                if attempt.terminal_refused_before_admission
                    || !attempt.requested
                    || attempt.unconfirmed.is_some()
                    || attempt.requested_version.is_none()
                    || attempt.child_session_id.as_ref().is_some_and(|prior| {
                        prior != &child_session_id || attempt.accepted_version != protocol_version
                    })
                {
                    return Err(invalid());
                }
                attempt.child_session_id = Some(child_session_id);
                attempt.accepted_version = protocol_version;
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "current_tests.rs"]
mod tests;
