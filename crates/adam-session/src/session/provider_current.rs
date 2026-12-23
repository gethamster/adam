//! Indexed provider ownership and acknowledgements, committed with their publication.
//! A completed call stays addressable on disk, without requiring its historical stream bytes.
use super::*;
use adam_workflow::store::{PublicationRecord, SessionProjectionEntry};

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CallEntry {
    provider: Option<ProviderEntry>,
    partial: Option<PartialCall>,
    unbound: bool,
}

impl NativeCallProjection {
    fn entry(&self, key: &str) -> CallEntry {
        CallEntry {
            provider: self.provider.get(key).cloned(),
            partial: self.partial.get(key).cloned(),
            unbound: self.unbound.contains(key),
        }
    }
    fn set_entry(&mut self, key: String, entry: CallEntry) {
        if let Some(provider) = entry.provider {
            self.provider.insert(key.clone(), provider);
        } else {
            self.provider.remove(&key);
        }
        if let Some(partial) = entry.partial {
            self.partial.insert(key.clone(), partial);
        } else {
            self.partial.remove(&key);
        }
        if entry.unbound {
            self.unbound.insert(key);
        } else {
            self.unbound.remove(&key);
        }
    }
    pub(super) async fn load_current(
        state: &mut DeliveryState,
        store: &SharedStore,
    ) -> SessionResult<()> {
        let run = &state.terminal.session_run_id;
        let tail = state.terminal.private_tail;
        if store.session_projection_tail(run).await? != Some(tail) {
            state.native_calls = Some(std::sync::Arc::new(Self::legacy(state)?));
            return Ok(());
        }
        let Some(marker) = store
            .session_projection_entry(run, "view", "provider-v2")
            .await?
        else {
            state.native_calls = Some(std::sync::Arc::new(Self::legacy(state)?));
            return Ok(());
        };
        if marker.group != "view"
            || marker.key != "provider-v2"
            || marker.active
            || !marker.partition.is_empty()
        {
            return Err(invalid());
        }
        let mut projection = Self::empty();
        projection.coverage =
            serde_json::from_value(store.get_journal_value(run, &marker.value).await?)?;
        let owners = state
            .steps
            .iter()
            .filter(|step| step.status == adam_workflow::StepStatus::Running)
            .map(|step| step.step_id.clone())
            .collect::<Vec<_>>();
        for group in ["provider-call", "provider-publication"] {
            for (entry, value) in current_working_set::entries(store, run, group, &owners).await? {
                if group == "provider-call" {
                    let row: CallEntry = serde_json::from_value(value)?;
                    row.verify(run, &entry)?;
                    projection.set_entry(entry.key, row);
                } else {
                    let key: (String, u32, u64) = serde_json::from_str(&entry.key)?;
                    let acknowledged: bool = serde_json::from_value(value)?;
                    if key.0 != entry.partition || entry.active == acknowledged {
                        return Err(invalid());
                    }
                    projection.publications.insert(key, acknowledged);
                }
            }
        }
        if store.session_projection_tail(run).await? != Some(tail) {
            state.native_calls = Some(std::sync::Arc::new(Self::legacy(state)?));
            return Ok(());
        }
        state.native_calls = Some(std::sync::Arc::new(projection));
        state.current_native_calls = true;
        Ok(())
    }

    async fn for_ids(
        state: &DeliveryState,
        store: &SharedStore,
        ids: impl IntoIterator<Item = String>,
    ) -> SessionResult<Self> {
        let mut projection = (*Self::fold(state)?).clone();
        if state.current_native_calls {
            for id in ids {
                if let Some((entry, value)) = current_working_set::entry(
                    store,
                    &state.terminal.session_run_id,
                    "provider-call",
                    &id,
                )
                .await?
                {
                    let row: CallEntry = serde_json::from_value(value)?;
                    row.verify(&state.terminal.session_run_id, &entry)?;
                    projection.set_entry(id, row);
                }
            }
        }
        Ok(projection)
    }
    pub(crate) async fn lookup_current(
        state: &DeliveryState,
        store: &SharedStore,
        id: &str,
        parent: Option<&str>,
        tool: &str,
    ) -> SessionResult<ProviderCallLookup> {
        Self::for_ids(state, store, [id.to_owned()])
            .await?
            .lookup(id, parent, tool)
    }
    pub(crate) async fn validate_current(
        state: &DeliveryState,
        store: &SharedStore,
        owner: &ProviderCallOwner,
        binding: &NativeCallBinding,
        event: Option<&StreamEvent>,
    ) -> SessionResult<()> {
        Self::for_ids(
            state,
            store,
            binding.original.ids().into_iter().map(str::to_owned),
        )
        .await?
        .validate(owner, binding, event)
    }

    pub(crate) async fn current_updates(
        state: &DeliveryState,
        step: &adam_workflow::StepCtx,
        record: &PublicationRecord,
    ) -> SessionResult<Vec<SessionProjectionEntry>> {
        let mut prior = (*Self::fold(state)?).clone();
        let import = !state.current_native_calls;
        let binding = state.source_binding(record)?;
        let mut ids = BTreeSet::new();
        let mut publication_keys = BTreeSet::new();
        match &binding.detail {
            SourceDetail::Normalized { event, calls, .. } => {
                if let Some(call) = NativeCallEvent::from_event(&event.body) {
                    ids.extend(call.ids().into_iter().map(str::to_owned));
                }
                match &event.body {
                    StreamEventBody::ActionInputAppended(data) => {
                        ids.insert(data.call_id.clone());
                    }
                    StreamEventBody::ActionPartial(data) => {
                        ids.insert(data.result.call_id.clone());
                    }
                    _ => {}
                }
                if calls.is_some() {
                    publication_keys.insert((
                        record.key.step_id.clone(),
                        record.receipt.committed_attempt,
                        record.key.ordinal,
                    ));
                }
            }
            SourceDetail::CallSuppressed { calls } => {
                ids.extend(calls.original.ids().into_iter().map(str::to_owned));
                publication_keys.insert((
                    record.key.step_id.clone(),
                    record.receipt.committed_attempt,
                    record.key.ordinal,
                ));
            }
            SourceDetail::CallAcknowledged { owner, ordinal } => {
                publication_keys.insert((owner.step_id.clone(), owner.attempt, *ordinal));
            }
            _ => {}
        }
        if import {
            ids.extend(prior.provider.keys().cloned());
            ids.extend(prior.partial.keys().cloned());
            ids.extend(prior.unbound.iter().cloned());
            publication_keys.extend(prior.publications.keys().cloned());
        }
        if !import {
            for id in &ids {
                if let Some((entry, value)) = current_working_set::entry(
                    step.engine().store(),
                    &step.run_id,
                    "provider-call",
                    id,
                )
                .await?
                {
                    let row: CallEntry = serde_json::from_value(value)?;
                    row.verify(&step.run_id, &entry)?;
                    prior.set_entry(id.clone(), row);
                }
            }
            for key in &publication_keys {
                if !prior.publications.contains_key(key)
                    && let Some((entry, value)) = current_working_set::entry(
                        step.engine().store(),
                        &step.run_id,
                        "provider-publication",
                        &serde_json::to_string(key)?,
                    )
                    .await?
                {
                    let acknowledged: bool = serde_json::from_value(value)?;
                    if entry.partition != key.0 || entry.active == acknowledged {
                        return Err(invalid());
                    }
                    prior.publications.insert(key.clone(), acknowledged);
                }
            }
        }
        let mut next = Self::empty();
        next.coverage = prior.coverage;
        for id in &ids {
            next.set_entry(id.clone(), prior.entry(id));
        }
        for key in &publication_keys {
            if let Some(ack) = prior.publications.get(key) {
                next.publications.insert(key.clone(), *ack);
            }
        }
        next.apply_record(state, &SessionJournalRecord::Publication(record.clone()))?;
        let owner = step.owner.as_ref().ok_or_else(|| invalid())?;
        let store = step.engine().store();
        let mut entries = Vec::new();
        for id in ids {
            let row = next.entry(&id);
            if import || row != prior.entry(&id) {
                let value = store
                    .put_journal_value_owned(&step.run_id, serde_json::to_value(&row)?, owner)
                    .await?;
                entries.push(SessionProjectionEntry {
                    group: "provider-call".into(),
                    key: id,
                    partition: row.partition().to_owned(),
                    active: row.active(),
                    value,
                });
            }
        }
        for key in publication_keys {
            if let Some(ack) = next.publications.get(&key)
                && (import || prior.publications.get(&key) != Some(ack))
            {
                let value = store
                    .put_journal_value_owned(&step.run_id, serde_json::to_value(ack)?, owner)
                    .await?;
                entries.push(SessionProjectionEntry {
                    group: "provider-publication".into(),
                    key: serde_json::to_string(&key)?,
                    partition: key.0,
                    active: !*ack,
                    value,
                });
            }
        }
        if import || next.coverage != prior.coverage {
            let value = store
                .put_journal_value_owned(&step.run_id, serde_json::to_value(next.coverage)?, owner)
                .await?;
            entries.push(SessionProjectionEntry {
                group: "view".into(),
                key: "provider-v2".into(),
                partition: String::new(),
                active: false,
                value,
            });
        }
        Ok(entries)
    }
}
impl CallEntry {
    fn verify(&self, run: &str, entry: &SessionProjectionEntry) -> SessionResult<()> {
        if self.provider.as_ref().is_some_and(|p| {
            p.call.source.request.call_id() != entry.key || p.call.owner.run_id != run
        }) || self.partial.as_ref().is_some_and(|p| p.owner.run_id != run)
            || entry.group != "provider-call"
            || entry.active != self.active()
            || entry.partition != self.partition()
        {
            return Err(invalid());
        }
        Ok(())
    }

    fn active(&self) -> bool {
        !self.unbound
            && (self.provider.as_ref().is_some_and(|p| !p.terminal) || self.partial.is_some())
    }
    fn partition(&self) -> &str {
        self.provider
            .as_ref()
            .map(|p| p.call.owner.step_id.as_str())
            .or_else(|| self.partial.as_ref().map(|p| p.owner.step_id.as_str()))
            .unwrap_or("")
    }
}
