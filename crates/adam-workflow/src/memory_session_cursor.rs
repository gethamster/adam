//! In-memory implementation of the same atomic Session cursor/effect contract as SQLite.
use super::*;
use crate::session_cursor::*;

#[derive(Default)]
pub(super) struct SessionMemory {
    pub(super) call_names_imported: bool,
    pub(super) call_names: std::collections::HashSet<String>,
    pub(super) call_suffixes: HashMap<String, u64>,
    pub(super) cursor: Option<SessionCursor>,
    pub(super) projection_tail: Option<i64>,
    pub(super) projection: BTreeMap<(String, String), SessionProjectionEntry>,
    pub(super) projection_active: std::collections::BTreeSet<(String, String)>,
    pub(super) projection_partitions: std::collections::BTreeSet<(String, String, String)>,
    effect_receipts: BTreeMap<u64, SessionEffectReceipt>,
    effect_keys: HashMap<String, u64>,
    effects: BTreeMap<String, SessionEffectRecord>,
    pending: std::collections::BTreeSet<String>,
    receipts: BTreeMap<u64, SessionCursorReceipt>,
    keys: HashMap<String, u64>,
}

fn key(value: &SessionEffectKey) -> StoreResult<String> {
    serde_json::to_string(value).map_err(|error| WorldError::Storage(error.to_string()))
}

fn page_limit(limit: usize) -> StoreResult<()> {
    if !(1..=500).contains(&limit) {
        return Err(WorldError::InvalidRequest(
            "Session page size must be between 1 and 500".into(),
        ));
    }
    Ok(())
}

impl MemoryStore {
    pub(super) fn session_cursor_read(&self, run_id: &str) -> Option<SessionCursor> {
        self.state
            .lock()
            .sessions
            .get(run_id)
            .and_then(|session| session.cursor.clone())
    }

    pub(super) fn session_effect_read(
        &self,
        run_id: &str,
        effect: &SessionEffectKey,
    ) -> StoreResult<Option<SessionEffectRecord>> {
        let key = key(effect)?;
        Ok(self
            .state
            .lock()
            .sessions
            .get(run_id)
            .and_then(|session| session.effects.get(&key).cloned()))
    }

    pub(super) fn session_effects_pending(
        &self,
        run_id: &str,
        after: Option<&SessionEffectKey>,
        limit: usize,
    ) -> StoreResult<Vec<SessionEffectRecord>> {
        page_limit(limit)?;
        let after = after.map(key).transpose()?.unwrap_or_default();
        let state = self.state.lock();
        let Some(session) = state.sessions.get(run_id) else {
            return Ok(Vec::new());
        };
        Ok(session
            .pending
            .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
            .take(limit)
            .map(|key| session.effects[key].clone())
            .collect())
    }

    pub(super) fn session_cursor_audit(
        &self,
        run_id: &str,
        after: u64,
        limit: usize,
    ) -> StoreResult<Vec<SessionCursorReceipt>> {
        page_limit(limit)?;
        let state = self.state.lock();
        let Some(session) = state.sessions.get(run_id) else {
            return Ok(Vec::new());
        };
        Ok(session
            .receipts
            .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
            .take(limit)
            .map(|(_, receipt)| receipt.clone())
            .collect())
    }

    pub(super) fn session_cursor_commit(
        &self,
        run_id: &str,
        request: SessionCursorCommit,
        owner: &ExecutionOwner,
    ) -> StoreResult<SessionCursorReceipt> {
        let cursor = request.cursor()?;
        let mut state = self.state.lock();
        ensure_owner(&state, run_id, owner, None, self.clock.now())?;
        let session = state.sessions.get(run_id);
        if let Some(prior) = session.and_then(|session| {
            session
                .keys
                .get(&request.key)
                .map(|revision| &session.receipts[revision])
        }) {
            if prior.commit != request || prior.cursor != cursor {
                return Err(WorldError::EntityConflict(
                    "Session commit key already has different content".into(),
                ));
            }
            return Ok(prior.clone());
        }
        if session
            .and_then(|session| session.cursor.as_ref())
            .map_or(0, |cursor| cursor.revision)
            != request.expected_revision
        {
            return Err(WorldError::EntityConflict(
                "Session cursor advanced before this commit".into(),
            ));
        }
        for value in request.references() {
            value.identity()?;
            let stream = state.streams.get(&(
                run_id.to_owned(),
                format!("__adam_content_v2_{}", value.digest),
            ));
            if stream.is_none_or(|stream| stream.chunks.is_empty()) {
                return Err(WorldError::Storage(
                    "Session commit references missing content".into(),
                ));
            }
        }
        for effect in &request.effects {
            let key = key(&effect.key)?;
            effect.validate_after(session.and_then(|session| session.effects.get(&key)))?;
        }
        let effect_keys = request
            .effects
            .iter()
            .map(|effect| key(&effect.key))
            .collect::<StoreResult<Vec<_>>>()?;
        ensure_owner(&state, run_id, owner, None, self.clock.now())?;
        let session = state.sessions.entry(run_id.to_owned()).or_default();
        for (key, effect) in effect_keys.into_iter().zip(&request.effects) {
            if matches!(
                effect.phase,
                SessionEffectPhase::Completed | SessionEffectPhase::Abandoned
            ) {
                session.pending.remove(&key);
            } else {
                session.pending.insert(key.clone());
            }
            session.effects.insert(key, effect.clone());
        }
        session.cursor = Some(cursor.clone());
        session.keys.insert(request.key.clone(), cursor.revision);
        let receipt = SessionCursorReceipt {
            cursor,
            commit: request,
        };
        session
            .receipts
            .insert(receipt.cursor.revision, receipt.clone());
        Ok(receipt)
    }
}

impl MemoryStore {
    pub(super) fn session_effect_receipt(
        &self,
        run_id: &str,
        key: &str,
    ) -> Option<SessionEffectReceipt> {
        let state = self.state.lock();
        let session = state.sessions.get(run_id)?;
        session
            .effect_keys
            .get(key)
            .map(|sequence| session.effect_receipts[sequence].clone())
    }

    pub(super) fn session_effect_audit(
        &self,
        run_id: &str,
        after: u64,
        limit: usize,
    ) -> StoreResult<Vec<SessionEffectReceipt>> {
        page_limit(limit)?;
        let state = self.state.lock();
        Ok(state.sessions.get(run_id).map_or_else(Vec::new, |session| {
            session
                .effect_receipts
                .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
                .take(limit)
                .map(|(_, receipt)| receipt.clone())
                .collect()
        }))
    }

    pub(super) fn session_effect_commit(
        &self,
        run_id: &str,
        request: SessionEffectCommit,
        owner: &ExecutionOwner,
    ) -> StoreResult<SessionEffectReceipt> {
        request.validate()?;
        let mut state = self.state.lock();
        ensure_owner(&state, run_id, owner, None, self.clock.now())?;
        let session = state
            .sessions
            .get(run_id)
            .filter(|session| {
                session
                    .cursor
                    .as_ref()
                    .is_some_and(|cursor| cursor.version == 2)
            })
            .ok_or_else(|| {
                WorldError::InvalidRequest(
                    "Session effects require a verified current continuation".into(),
                )
            })?;
        if let Some(sequence) = session.effect_keys.get(&request.key) {
            let receipt = &session.effect_receipts[sequence];
            if receipt.commit != request {
                return Err(WorldError::EntityConflict(
                    "Session effect commit key already has different content".into(),
                ));
            }
            return Ok(receipt.clone());
        }
        for reference in request.references() {
            if state
                .streams
                .get(&(
                    run_id.into(),
                    format!("__adam_content_v2_{}", reference.digest),
                ))
                .is_none_or(|stream| stream.chunks.is_empty())
            {
                return Err(WorldError::Storage(
                    "Session effect references missing content".into(),
                ));
            }
        }
        let mut effects = Vec::new();
        for effect in &request.effects {
            let key = key(&effect.key)?;
            effect.validate_after(session.effects.get(&key))?;
            effects.push((key, effect.clone()));
        }
        // Resolve and validate every new chunk before mutating any projection or effect.
        let mut appends = Vec::new();
        for append in &request.appends {
            let stream = state.streams.get(&(run_id.into(), append.name.clone()));
            if stream.is_some_and(|stream| stream.closed)
                || stream.map_or(0, |stream| stream.chunks.len() as u64)
                    != append.expected_next_index
            {
                return Err(WorldError::EntityConflict(
                    "Session effect projection position changed".into(),
                ));
            }
            let mut chunks = Vec::new();
            for reference in &append.chunks {
                let saved = &state.streams[&(
                    run_id.into(),
                    format!("__adam_content_v2_{}", reference.digest),
                )]
                    .chunks;
                if saved.iter().any(|chunk| chunk != &saved[0]) {
                    return Err(WorldError::Storage(
                        "Session projection content has conflicting values".into(),
                    ));
                }
                let value: JsonValue = serde_json::from_slice(&saved[0])
                    .map_err(|error| WorldError::Storage(error.to_string()))?;
                if session_value_identity(&value)? != reference.identity()? {
                    return Err(WorldError::Storage(
                        "Session projection content does not match its digest".into(),
                    ));
                }
                let JsonValue::String(bytes) = value else {
                    return Err(WorldError::InvalidRequest(
                        "Session effect projection content must be UTF-8 text".into(),
                    ));
                };
                chunks.push(Bytes::from(bytes));
            }
            appends.push((append.name.clone(), append.expected_next_index, chunks));
        }
        let sequence = session
            .effect_receipts
            .last_key_value()
            .map_or(0, |(sequence, _)| *sequence)
            .checked_add(1)
            .filter(|value| *value <= i64::MAX as u64)
            .ok_or_else(|| WorldError::Storage("Session effect sequence overflow".into()))?;
        let receipt = SessionEffectReceipt {
            sequence,
            commit: request,
        };
        ensure_owner(&state, run_id, owner, None, self.clock.now())?;
        let mut notices = Vec::new();
        for (name, first, chunks) in appends {
            for offset in 0..chunks.len() {
                notices.push(StoreNotice::StreamChunk {
                    run_id: run_id.into(),
                    name: name.clone(),
                    index: first + offset as u64,
                });
            }
            state
                .streams
                .entry((run_id.into(), name))
                .or_insert_with(|| StreamRecord {
                    chunks: Vec::new(),
                    closed: false,
                })
                .chunks
                .extend(chunks);
        }
        let session = state
            .sessions
            .get_mut(run_id)
            .expect("validated Session under lock");
        for (key, effect) in effects {
            if matches!(
                effect.phase,
                SessionEffectPhase::Completed | SessionEffectPhase::Abandoned
            ) {
                session.pending.remove(&key);
            } else {
                session.pending.insert(key.clone());
            }
            session.effects.insert(key, effect);
        }
        session
            .effect_keys
            .insert(receipt.commit.key.clone(), sequence);
        session.effect_receipts.insert(sequence, receipt.clone());
        drop(state);
        for notice in notices {
            self.notify(notice);
        }
        Ok(receipt)
    }
}

pub(super) fn prepare_execution_projection(
    state: &State,
    run: &str,
    request: &OwnedPublication,
    index: i64,
) -> StoreResult<Option<SessionProjectionBatch>> {
    let Some(batch) = publication_projection_batch(request)? else {
        return Ok(None);
    };
    let session = state
        .sessions
        .get(run)
        .filter(|s| s.cursor.is_some())
        .ok_or(WorldError::ExecutionFencingUnsupported)?;
    if !batch.import && session.projection_tail != Some(index - 1) {
        return Err(WorldError::EntityConflict(
            "Session current projection requires verified import".into(),
        ));
    }
    for entry in &batch.entries {
        let stream = state.streams.get(&(
            run.into(),
            format!("__adam_content_v2_{}", entry.value.digest),
        ));
        if stream.is_none_or(|stream| stream.chunks.is_empty()) {
            return Err(WorldError::Storage(
                "Session projection references missing content".into(),
            ));
        }
    }
    Ok(Some(batch))
}

pub(super) fn apply_execution_projection(
    state: &mut State,
    run: &str,
    batch: SessionProjectionBatch,
    index: i64,
) {
    let session = state
        .sessions
        .get_mut(run)
        .expect("validated current Session");
    if batch.import {
        session.projection.clear();
        session.projection_active.clear();
        session.projection_partitions.clear();
    }
    for entry in batch.entries {
        let key = (entry.group.clone(), entry.key.clone());
        if let Some(previous) = session.projection.get(&key) {
            session.projection_active.remove(&key);
            session.projection_partitions.remove(&(
                previous.group.clone(),
                previous.partition.clone(),
                previous.key.clone(),
            ));
        }
        if entry.active {
            session.projection_active.insert(key.clone());
        }
        session.projection_partitions.insert((
            entry.group.clone(),
            entry.partition.clone(),
            entry.key.clone(),
        ));
        session.projection.insert(key, entry);
    }
    session.projection_tail = Some(index);
}

impl MemoryStore {
    pub(super) fn reserve_call_name(
        &self,
        run: &str,
        known: Vec<String>,
        raw: Option<String>,
        owner: &ExecutionOwner,
    ) -> StoreResult<Option<String>> {
        if known.iter().any(String::is_empty) || raw.as_ref().is_some_and(String::is_empty) {
            return Err(WorldError::InvalidRequest("Empty Session call name".into()));
        }
        let mut state = self.state.lock();
        ensure_owner(&state, run, owner, None, self.clock.now())?;
        let session = state.sessions.entry(run.into()).or_default();
        if raw.is_some() && !session.call_names_imported {
            return Err(WorldError::InvalidRequest(
                "Session call names require verified import".into(),
            ));
        }
        session.call_names.extend(known);
        let Some(raw) = raw else {
            session.call_names_imported = true;
            return Ok(None);
        };
        let mut name = raw.clone();
        let suffix = session.call_suffixes.entry(raw.clone()).or_insert(2);
        while !session.call_names.insert(name.clone()) {
            name = format!("{raw}_{suffix}");
            *suffix = suffix.checked_add(1).ok_or_else(|| {
                WorldError::InvalidRequest("Session call name space exhausted".into())
            })?;
        }
        Ok(Some(name))
    }
}
