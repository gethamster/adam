//! Current follow-up calls retain their own immutable parent and physical dispatch identity.
use super::*;
use adam_protocol::RequestCoordinates;

pub(super) struct ContinuationAttempt {
    index: u64,
    call_id: String,
    parent_position: RequestCoordinates,
    reply: bool,
    confirmed: bool,
}

pub(crate) struct CurrentContinuationRequest<'a> {
    pub(crate) child: &'a str,
    pub(crate) name: &'a str,
    pub(crate) url: &'a str,
    pub(crate) resolver: &'a str,
    pub(crate) call: &'a str,
    pub(crate) parent_position: RequestCoordinates,
    pub(crate) reply: bool,
}

pub(crate) struct CurrentContinuation {
    pub(crate) protocol_version: u8,
    pub(crate) operation_id: String,
    pub(crate) continuation_id: String,
    pub(crate) confirmed: bool,
}

fn identity(parent: &str, call: &str, position: &RequestCoordinates) -> String {
    format!(
        "continue:{}",
        adam_harness::handles::operation_id::derive_agent_operation_id(
            call,
            parent,
            &position.turn_id
        )
    )
}

impl Entries {
    pub(super) fn apply_continuation(
        &mut self,
        parent: &str,
        record: Record,
    ) -> Result<(), BoxError> {
        match record {
            Record::CurrentContinuationRequested {
                operation_id,
                continuation_id,
                call_id,
                parent_position,
                reply,
            } => {
                if self.remote_protocol(&operation_id)?
                    != adam_definitions::subagent::RemoteAgentProtocol::Current
                    || call_id.is_empty()
                    || parent_position.turn_id.is_empty()
                    || continuation_id != identity(parent, &call_id, &parent_position)
                {
                    return Err(invalid());
                }
                let original_call = self
                    .static_operations
                    .get(&operation_id)
                    .map(|entry| entry.opening.call_id.clone())
                    .or_else(|| {
                        self.operations
                            .get(&operation_id)
                            .map(|entry| entry.opening.call_id.clone())
                    })
                    .ok_or_else(invalid)?;
                let index = self.records;
                let attempt = self.attempt_mut(&operation_id).ok_or_else(invalid)?;
                if reply
                    && call_id == original_call
                    && attempt.parent_position.as_ref() != Some(&parent_position)
                {
                    return Err(invalid());
                }
                if attempt.child_session_id.is_none()
                    || !matches!(attempt.accepted_version, Some(2 | 3))
                    || attempt.unconfirmed.is_some()
                {
                    return Err(invalid());
                }
                if let Some(prior) = attempt.continuations.get(&continuation_id) {
                    if prior.call_id != call_id
                        || prior.parent_position != parent_position
                        || prior.reply != reply
                    {
                        return Err(invalid());
                    }
                } else {
                    attempt.continuations.insert(
                        continuation_id,
                        ContinuationAttempt {
                            index,
                            call_id: call_id.clone(),
                            parent_position: parent_position.clone(),
                            reply,
                            confirmed: false,
                        },
                    );
                }
                if reply {
                    if attempt
                        .call_positions
                        .get(&call_id)
                        .is_some_and(|prior| prior != &parent_position)
                    {
                        return Err(invalid());
                    }
                    attempt.call_positions.insert(call_id, parent_position);
                }
            }
            Record::CurrentContinuationConfirmed {
                operation_id,
                continuation_id,
            } => {
                let attempt = self.attempt_mut(&operation_id).ok_or_else(invalid)?;
                let continuation = attempt
                    .continuations
                    .get_mut(&continuation_id)
                    .ok_or_else(invalid)?;
                continuation.confirmed = true;
            }
            _ => return Err(invalid()),
        }
        Ok(())
    }
}

impl ChildBindingLog {
    pub(crate) async fn request_current_continuation(
        &self,
        input: CurrentContinuationRequest<'_>,
    ) -> Result<CurrentContinuation, BoxError> {
        let entries = self.entries().await?;
        let mut openings = entries
            .static_operations
            .iter()
            .filter_map(|(id, entry)| {
                (entry.attempt.child_session_id.as_deref() == Some(input.child)
                    && entry.opening.name == input.name
                    && entry.opening.url == input.url
                    && entry.opening.node_id == input.resolver)
                    .then_some((id, &entry.attempt))
            })
            .chain(entries.operations.iter().filter_map(|(id, entry)| {
                (entry.attempt.child_session_id.as_deref() == Some(input.child)
                    && entry.opening.binding.destination_name() == input.name
                    && entry.opening.binding.destination_url() == input.url
                    && dynamic_resolver_id(entry.opening.binding.node_id()) == input.resolver)
                    .then_some((id, &entry.attempt))
            }));
        let (opening, attempt) = openings.next().ok_or_else(invalid)?;
        if openings.next().is_some()
            || entries.remote_protocol(opening)?
                != adam_definitions::subagent::RemoteAgentProtocol::Current
        {
            return Err(invalid());
        }
        let protocol_version = attempt
            .accepted_version
            .filter(|version| matches!(version, 2 | 3))
            .ok_or_else(invalid)?;
        let continuation_id =
            identity(self.parent_session_id(), input.call, &input.parent_position);
        if let Some(prior) = attempt.continuations.get(&continuation_id) {
            if prior.call_id != input.call
                || prior.parent_position != input.parent_position
                || prior.reply != input.reply
                || !prior.confirmed
            {
                return Err(invalid());
            }
            return Ok(CurrentContinuation {
                protocol_version,
                operation_id: opening.clone(),
                continuation_id,
                confirmed: true,
            });
        }
        let operation_id = opening.clone();
        let index = self
            .append_at(
                &entries,
                Record::CurrentContinuationRequested {
                    operation_id: operation_id.clone(),
                    continuation_id: continuation_id.clone(),
                    call_id: input.call.into(),
                    parent_position: input.parent_position,
                    reply: input.reply,
                },
            )
            .await?;
        let committed = self.entries().await?;
        let first = committed
            .attempt(&operation_id)
            .and_then(|attempt| attempt.continuations.get(&continuation_id))
            .ok_or_else(invalid)?;
        if first.index != index {
            return Err(invalid());
        }
        Ok(CurrentContinuation {
            protocol_version,
            operation_id,
            continuation_id,
            confirmed: false,
        })
    }

    pub(crate) async fn confirm_current_continuation(
        &self,
        input: &CurrentContinuation,
    ) -> Result<(), BoxError> {
        let entries = self.entries().await?;
        let prior = entries
            .attempt(&input.operation_id)
            .and_then(|attempt| attempt.continuations.get(&input.continuation_id))
            .ok_or_else(invalid)?;
        if prior.confirmed {
            return Ok(());
        }
        match self
            .append(
                &entries,
                Record::CurrentContinuationConfirmed {
                    operation_id: input.operation_id.clone(),
                    continuation_id: input.continuation_id.clone(),
                },
            )
            .await
        {
            Ok(()) => Ok(()),
            Err(_) => {
                let committed = self.entries().await?;
                if committed
                    .attempt(&input.operation_id)
                    .and_then(|attempt| attempt.continuations.get(&input.continuation_id))
                    .is_some_and(|record| record.confirmed)
                {
                    Ok(())
                } else {
                    Err(invalid())
                }
            }
        }
    }
}
