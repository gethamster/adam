//! Transactional current delivery state. Settled entries remain addressable on disk; a
//! publication loads only keys named by its delta, independently of the audit length.
use super::*;
use std::collections::BTreeSet;

pub(super) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS session_call_names (run_id TEXT NOT NULL, name TEXT NOT NULL, PRIMARY KEY(run_id,name)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS session_call_suffixes (run_id TEXT NOT NULL, raw TEXT NOT NULL, next INTEGER NOT NULL, PRIMARY KEY(run_id,raw)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS session_call_name_imports (run_id TEXT PRIMARY KEY) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS session_terminal_projection (
    run_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    entry_key TEXT NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY(run_id,kind,entry_key)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS session_native_publication_keys (
 run_id TEXT NOT NULL,event_id TEXT NOT NULL,receipt_index INTEGER NOT NULL,PRIMARY KEY(run_id,event_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS session_publication_keys (
    run_id TEXT NOT NULL,
    publication_key TEXT NOT NULL,
    receipt_index INTEGER NOT NULL,
    PRIMARY KEY(run_id,publication_key)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS session_execution_projection_head (
    run_id TEXT PRIMARY KEY,
    tail INTEGER NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS session_execution_projection (
    run_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    entry_key TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    active INTEGER NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY(run_id,kind,entry_key)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS session_projection_partition
ON session_execution_projection(run_id,kind,partition_key,entry_key);
CREATE INDEX IF NOT EXISTS session_projection_active
ON session_execution_projection(run_id,kind,entry_key) WHERE active=1;
CREATE INDEX IF NOT EXISTS session_pending_deliveries ON session_terminal_projection(run_id,entry_key)
WHERE kind='delivery' AND json_extract(data,'$.settlement') IS NULL;
CREATE INDEX IF NOT EXISTS session_pending_turns ON session_terminal_projection(run_id,entry_key)
WHERE kind='turn' AND json_extract(data,'$.settled')=0;
CREATE INDEX IF NOT EXISTS session_pending_interactions ON session_terminal_projection(run_id,entry_key)
WHERE kind='interaction' AND json_extract(data,'$.settled')=0;
CREATE INDEX IF NOT EXISTS session_running_steps ON steps(run_id,step_id)
WHERE json_extract(data,'$.status')='running';
CREATE TABLE IF NOT EXISTS session_pending_turn_sources (
 run_id TEXT NOT NULL, step_id TEXT NOT NULL, PRIMARY KEY(run_id,step_id)
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS session_source_completed AFTER UPDATE OF data ON steps
WHEN json_extract(NEW.data,'$.stepName')='turnStep' AND json_extract(NEW.data,'$.status')='completed'
 AND NOT EXISTS(SELECT 1 FROM session_execution_projection WHERE run_id=NEW.run_id AND kind='source-accounted' AND entry_key=NEW.step_id)
BEGIN INSERT OR IGNORE INTO session_pending_turn_sources VALUES(NEW.run_id,NEW.step_id); END;
CREATE TRIGGER IF NOT EXISTS session_source_inserted AFTER INSERT ON steps
WHEN json_extract(NEW.data,'$.stepName')='turnStep' AND json_extract(NEW.data,'$.status')='completed'
 AND NOT EXISTS(SELECT 1 FROM session_execution_projection WHERE run_id=NEW.run_id AND kind='source-accounted' AND entry_key=NEW.step_id)
BEGIN INSERT OR IGNORE INTO session_pending_turn_sources VALUES(NEW.run_id,NEW.step_id); END;
CREATE TRIGGER IF NOT EXISTS session_source_removed AFTER DELETE ON steps
BEGIN DELETE FROM session_pending_turn_sources WHERE run_id=OLD.run_id AND step_id=OLD.step_id; END;
CREATE TRIGGER IF NOT EXISTS session_source_accounted_insert AFTER INSERT ON session_execution_projection WHEN NEW.kind='source-accounted'
BEGIN DELETE FROM session_pending_turn_sources WHERE run_id=NEW.run_id AND step_id=NEW.entry_key; END;
CREATE TRIGGER IF NOT EXISTS session_source_accounted_update AFTER UPDATE ON session_execution_projection WHEN NEW.kind='source-accounted'
BEGIN DELETE FROM session_pending_turn_sources WHERE run_id=NEW.run_id AND step_id=NEW.entry_key; END;
CREATE TRIGGER IF NOT EXISTS session_source_imported AFTER INSERT ON session_execution_projection WHEN NEW.kind='source-pending'
BEGIN INSERT OR IGNORE INTO session_pending_turn_sources VALUES(NEW.run_id,NEW.entry_key); END;

"#;

async fn read<T: serde::de::DeserializeOwned>(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    run: &str,
    kind: &str,
    key: &str,
) -> StoreResult<Option<T>> {
    let data: Option<String> = sqlx::query_scalar(
        "SELECT data FROM session_terminal_projection WHERE run_id=? AND kind=? AND entry_key=?",
    )
    .bind(run)
    .bind(kind)
    .bind(key)
    .fetch_optional(&mut **tx)
    .await
    .map_err(storage)?;
    data.as_deref().map(parse).transpose()
}

async fn write<T: serde::Serialize>(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    run: &str,
    kind: &str,
    key: &str,
    value: &T,
) -> StoreResult<()> {
    sqlx::query("INSERT INTO session_terminal_projection(run_id,kind,entry_key,data) VALUES(?,?,?,?) ON CONFLICT(run_id,kind,entry_key) DO UPDATE SET data=excluded.data")
        .bind(run).bind(kind).bind(key).bind(json(value)?)
        .execute(&mut **tx).await.map_err(storage)?;
    Ok(())
}

impl SqliteStore {
    pub(super) async fn current_terminal_for_publication(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run: &str,
        request: &OwnedPublication,
    ) -> StoreResult<Option<(SessionTerminalState, Vec<Event>, Vec<SessionStepSource>)>> {
        let Some(mut state) = read::<SessionTerminalState>(tx, run, "head", "").await? else {
            return Ok(None);
        };
        if state.schema != 1
            || state.session_run_id != run
            || !state.deliveries.is_empty()
            || !state.turns.is_empty()
            || !state.interactions.is_empty()
        {
            return Err(WorldError::Storage(
                "Invalid Session terminal projection".into(),
            ));
        }
        let count: Option<i64> =
            sqlx::query_scalar("SELECT chunk_count FROM streams WHERE run_id=? AND name=?")
                .bind(run)
                .bind(PUBLICATION_RECEIPTS_STREAM)
                .fetch_optional(&mut **tx)
                .await
                .map_err(storage)?;
        if count != state.private_tail.checked_add(1) {
            // A schema-1 writer may have appended since this projection was introduced.
            // Re-enter its verified import path rather than accepting a stale current view.
            return Ok(None);
        }
        let delta = SessionPublicationTerminal::parse(&request.transition)?.terminal;
        let mut deliveries = BTreeSet::new();
        deliveries.extend(delta.admitted.iter().cloned());
        deliveries.extend(delta.consumed.iter().map(|d| d.delivery_id.clone()));
        deliveries.extend(delta.settled.iter().map(|d| d.delivery_id.clone()));
        let mut turns = BTreeSet::new();
        turns.extend(delta.consumed.iter().map(|d| d.turn_id.clone()));
        turns.extend(delta.turns.iter().map(|t| t.turn_id.clone()));
        turns.extend(delta.interactions.iter().map(|i| i.turn_id.clone()));
        let mut sources = turns.clone();
        if let Some(ready) = &delta.ready {
            deliveries.extend(ready.decisions.iter().map(|d| d.delivery_id.clone()));
            turns.extend(ready.turns.iter().map(|t| t.turn_id.clone()));
            sources.extend(ready.sources.iter().map(|s| s.step_id.clone()));
        }
        let mut event_ids = BTreeSet::new();
        for key in deliveries {
            if let Some(row) = read::<SessionTerminalDelivery>(tx, run, "delivery", &key).await? {
                if row.delivery_id != key {
                    return Err(WorldError::Storage("Session delivery key differs".into()));
                }
                event_ids.extend(row.sources.iter().map(|source| match source {
                    SessionNativeSource::Initial { event_id, .. }
                    | SessionNativeSource::Inbox { event_id, .. } => event_id.clone(),
                }));
                state.deliveries.push(row);
            }
        }
        for key in turns {
            if let Some(row) = read::<SessionTerminalTurn>(tx, run, "turn", &key).await? {
                if row.turn_id != key {
                    return Err(WorldError::Storage("Session turn key differs".into()));
                }
                state.turns.push(row);
            }
        }
        for key in delta
            .interactions
            .iter()
            .map(|i| &i.interaction_id)
            .collect::<BTreeSet<_>>()
        {
            if let Some(row) =
                read::<SessionTerminalInteraction>(tx, run, "interaction", key).await?
            {
                if row.interaction_id != *key {
                    return Err(WorldError::Storage(
                        "Session interaction key differs".into(),
                    ));
                }
                state.interactions.push(row);
            }
        }
        let mut events = Vec::new();
        for key in event_ids {
            let rows = sqlx::query("SELECT * FROM events WHERE run_id=? AND event_id=?")
                .bind(run)
                .bind(key)
                .fetch_all(&mut **tx)
                .await
                .map_err(storage)?;
            events.extend(events_from_rows(tx, run, &rows).await?);
        }
        let sources =
            Self::session_selected_step_sources(tx, run, sources.iter().map(String::as_str))
                .await?;
        Ok(Some((state, events, sources)))
    }

    pub(super) async fn save_terminal_projection(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        previous: Option<&SessionTerminalState>,
        state: &SessionTerminalState,
    ) -> StoreResult<()> {
        let run = &state.session_run_id;
        let mut head = state.clone();
        head.deliveries.clear();
        head.turns.clear();
        head.interactions.clear();
        write(tx, run, "head", "", &head).await?;
        for row in &state.deliveries {
            if previous.and_then(|p| {
                p.deliveries
                    .iter()
                    .find(|p| p.delivery_id == row.delivery_id)
            }) != Some(row)
            {
                write(tx, run, "delivery", &row.delivery_id, row).await?;
            }
        }
        for row in &state.turns {
            if previous.and_then(|p| p.turns.iter().find(|p| p.turn_id == row.turn_id)) != Some(row)
            {
                write(tx, run, "turn", &row.turn_id, row).await?;
            }
        }
        for row in &state.interactions {
            if previous.and_then(|p| {
                p.interactions
                    .iter()
                    .find(|p| p.interaction_id == row.interaction_id)
            }) != Some(row)
            {
                write(tx, run, "interaction", &row.interaction_id, row).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn session_selected_step_sources<'a>(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run: &str,
        ids: impl Iterator<Item = &'a str>,
    ) -> StoreResult<Vec<SessionStepSource>> {
        let mut sources = Vec::new();
        for id in ids.collect::<BTreeSet<_>>() {
            let row = sqlx::query("SELECT data,encoding FROM steps WHERE run_id=? AND step_id=?")
                .bind(run)
                .bind(id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(storage)?;
            let Some(row) = row else { continue };
            let (text, encoding) = encoded_data(&row)?;
            let mut data: JsonValue = parse(&text)?;
            let identity = |value: &JsonValue| -> StoreResult<String> {
                if encoding == journal_values::ENCODING_SHARED {
                    Ok(journal_values::encoded_identity(value))
                } else {
                    session_value_identity(value)
                }
            };
            let proof = SessionSourceProof {
                input: identity(&data["input"])?,
                output: identity(&data["output"])?,
            };
            if compact_session_step(data["stepName"].as_str().unwrap_or_default()) {
                data["input"] = JsonValue::Null;
                data["output"] = JsonValue::Null;
            }
            let mut values =
                journal_values::decode_rows(tx, run, vec![(json(&data)?, encoding)]).await?;
            let step: Step = serde_json::from_value(values.pop().expect("one step"))
                .map_err(|e| WorldError::Storage(e.to_string()))?;
            let rows = sqlx::query("SELECT data,encoding FROM events WHERE run_id=? AND correlation_id=? AND event_type='step_completed'")
                .bind(run).bind(id).fetch_all(&mut **tx).await.map_err(storage)?;
            let mut completed = false;
            for row in rows {
                let (text, encoding) = encoded_data(&row)?;
                let data: JsonValue = parse(&text)?;
                let result = if encoding == journal_values::ENCODING_SHARED {
                    journal_values::encoded_identity(&data["result"])
                } else {
                    session_value_identity(&data["result"])?
                };
                completed |= result == proof.output;
            }
            sources.push(SessionStepSource {
                step: Arc::new(step),
                proof,
                completed,
            });
        }
        Ok(sources)
    }
}

impl SqliteStore {
    pub(super) async fn commit_execution_projection(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run: &str,
        request: &OwnedPublication,
        index: i64,
    ) -> StoreResult<()> {
        let Some(batch) = publication_projection_batch(request)? else {
            return Ok(());
        };
        let native: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM session_cursors WHERE run_id=?)")
                .bind(run)
                .fetch_one(&mut **tx)
                .await
                .map_err(storage)?;
        if !native {
            return Err(WorldError::ExecutionFencingUnsupported);
        }
        let prior: Option<i64> =
            sqlx::query_scalar("SELECT tail FROM session_execution_projection_head WHERE run_id=?")
                .bind(run)
                .fetch_optional(&mut **tx)
                .await
                .map_err(storage)?;
        if !batch.import && prior != Some(index - 1) {
            return Err(WorldError::EntityConflict(
                "Session current projection requires verified import".into(),
            ));
        }
        for entry in &batch.entries {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM journal_values WHERE run_id=? AND hash=?)",
            )
            .bind(run)
            .bind(&entry.value.digest)
            .fetch_one(&mut **tx)
            .await
            .map_err(storage)?;
            if !exists {
                return Err(WorldError::Storage(
                    "Session projection references missing content".into(),
                ));
            }
        }
        if batch.import {
            sqlx::query("DELETE FROM session_execution_projection WHERE run_id=?")
                .bind(run)
                .execute(&mut **tx)
                .await
                .map_err(storage)?;
        }
        for entry in &batch.entries {
            if entry.group == "native-source" {
                let receipt_index = entry.partition.parse::<i64>().map_err(|_| {
                    WorldError::Storage("Invalid native Session receipt position".into())
                })?;
                if entry.active || receipt_index < 0 || receipt_index >= index {
                    return Err(WorldError::Storage(
                        "Invalid native Session source import".into(),
                    ));
                }
                sqlx::query("INSERT INTO session_native_publication_keys(run_id,event_id,receipt_index) VALUES(?,?,?) ON CONFLICT(run_id,event_id) DO NOTHING")
                    .bind(run).bind(&entry.key).bind(receipt_index).execute(&mut **tx).await.map_err(storage)?;
                let saved:i64=sqlx::query_scalar("SELECT receipt_index FROM session_native_publication_keys WHERE run_id=? AND event_id=?")
                    .bind(run).bind(&entry.key).fetch_one(&mut **tx).await.map_err(storage)?;
                if saved != receipt_index {
                    return Err(WorldError::Storage(
                        "Native Session receipt identity changed".into(),
                    ));
                }
            }
            sqlx::query("INSERT INTO session_execution_projection(run_id,kind,entry_key,partition_key,active,data) VALUES(?,?,?,?,?,?) ON CONFLICT(run_id,kind,entry_key) DO UPDATE SET partition_key=excluded.partition_key,active=excluded.active,data=excluded.data")
                .bind(run).bind(&entry.group).bind(&entry.key).bind(&entry.partition).bind(entry.active).bind(json(entry)?)
                .execute(&mut **tx).await.map_err(storage)?;
        }
        sqlx::query("INSERT INTO session_execution_projection_head(run_id,tail) VALUES(?,?) ON CONFLICT(run_id) DO UPDATE SET tail=excluded.tail")
            .bind(run).bind(index).execute(&mut **tx).await.map_err(storage)?;
        Ok(())
    }
}

impl SqliteStore {
    pub(super) async fn current_delivery_view(
        &self,
        run: &str,
        extra_steps: &[String],
        include_completed: bool,
    ) -> StoreResult<Option<SessionDeliveryView>> {
        if extra_steps.len() > 500 {
            return Err(WorldError::InvalidRequest(
                "Session source selection exceeds 500 steps".into(),
            ));
        }
        let mut tx = self.pool.begin().await.map_err(storage)?;
        let compatible:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM session_execution_projection_head AS h JOIN streams AS s ON s.run_id=h.run_id AND s.name=? JOIN session_cursors AS c ON c.run_id=h.run_id WHERE h.run_id=? AND h.tail+1=s.chunk_count AND json_extract(c.data,'$.version')=2 AND EXISTS(SELECT 1 FROM session_execution_projection AS p WHERE p.run_id=h.run_id AND p.kind='view' AND p.entry_key='sources-v2'))")
            .bind(PUBLICATION_RECEIPTS_STREAM).bind(run).fetch_one(&mut *tx).await.map_err(storage)?;
        if !compatible {
            let imported:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM session_execution_projection WHERE run_id=? AND kind='view' AND entry_key='sources-v2')")
                .bind(run).fetch_one(&mut *tx).await.map_err(storage)?;
            if imported {
                return Err(WorldError::Storage(
                    "Current Session execution state is out of date".into(),
                ));
            }
            return Ok(None);
        }
        let Some(mut terminal) = read::<SessionTerminalState>(&mut tx, run, "head", "").await?
        else {
            return Ok(None);
        };
        if terminal.session_run_id != run
            || !terminal.deliveries.is_empty()
            || !terminal.turns.is_empty()
            || !terminal.interactions.is_empty()
        {
            return Err(WorldError::Storage(
                "Invalid Session current delivery head".into(),
            ));
        }
        let count: i64 =
            sqlx::query_scalar("SELECT chunk_count FROM streams WHERE run_id=? AND name=?")
                .bind(run)
                .bind(PUBLICATION_RECEIPTS_STREAM)
                .fetch_one(&mut *tx)
                .await
                .map_err(storage)?;
        if terminal.private_tail + 1 != count {
            return Err(WorldError::Storage(
                "Current Session delivery state is out of date".into(),
            ));
        }
        let pending:Vec<String>=sqlx::query_scalar("SELECT data FROM session_terminal_projection WHERE run_id=? AND kind='delivery' AND json_extract(data,'$.settlement') IS NULL ORDER BY entry_key")
            .bind(run).fetch_all(&mut *tx).await.map_err(storage)?;
        terminal.deliveries = pending
            .iter()
            .map(|data| parse(data))
            .collect::<StoreResult<_>>()?;
        let pending:Vec<String>=sqlx::query_scalar("SELECT data FROM session_terminal_projection WHERE run_id=? AND kind='turn' AND json_extract(data,'$.settled')=0 ORDER BY entry_key")
            .bind(run).fetch_all(&mut *tx).await.map_err(storage)?;
        terminal.turns = pending
            .iter()
            .map(|data| parse(data))
            .collect::<StoreResult<_>>()?;
        let pending:Vec<String>=sqlx::query_scalar("SELECT data FROM session_terminal_projection WHERE run_id=? AND kind='interaction' AND json_extract(data,'$.settled')=0 ORDER BY entry_key")
            .bind(run).fetch_all(&mut *tx).await.map_err(storage)?;
        terminal.interactions = pending
            .iter()
            .map(|data| parse(data))
            .collect::<StoreResult<_>>()?;
        let running: Vec<String> = sqlx::query_scalar(
            "SELECT step_id FROM steps WHERE run_id=? AND json_extract(data,'$.status')='running'",
        )
        .bind(run)
        .fetch_all(&mut *tx)
        .await
        .map_err(storage)?;
        let unaccounted: Vec<String> = if include_completed {
            sqlx::query_scalar("SELECT step_id FROM session_pending_turn_sources WHERE run_id=?")
                .bind(run)
                .fetch_all(&mut *tx)
                .await
                .map_err(storage)?
        } else {
            Vec::new()
        };
        let mut selected = extra_steps
            .iter()
            .cloned()
            .chain(running)
            .chain(unaccounted)
            .collect::<BTreeSet<_>>();
        selected.extend(terminal.turns.iter().map(|turn| turn.turn_id.clone()));
        if let Some(ready) = &terminal.ready {
            selected.extend(ready.sources.iter().map(|source| source.step_id.clone()));
        }
        let sources =
            Self::session_selected_step_sources(&mut tx, run, selected.iter().map(String::as_str))
                .await?;
        let mut events = Vec::new();
        let mut event_ids = BTreeSet::new();
        for source in terminal
            .deliveries
            .iter()
            .flat_map(|delivery| &delivery.sources)
        {
            event_ids.insert(match source {
                SessionNativeSource::Initial { event_id, .. }
                | SessionNativeSource::Inbox { event_id, .. } => event_id.clone(),
            });
        }
        let mut native_records = Vec::new();
        for id in event_ids {
            if let Some(record) = Self::native_source_record(&mut tx, run, &id).await? {
                native_records.push(record);
            }
            let rows = sqlx::query("SELECT * FROM events WHERE run_id=? AND event_id=?")
                .bind(run)
                .bind(id)
                .fetch_all(&mut *tx)
                .await
                .map_err(storage)?;
            events.extend(events_from_rows(&mut tx, run, &rows).await?);
        }
        let mut accounted_sources = BTreeSet::new();
        // The state needs each step's events, their order and their attempts, not the turn
        // snapshots inside them: `sources` above already carries those as digests only.
        let columns = session_event_columns();
        for id in selected {
            let accounted: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM session_execution_projection WHERE run_id=? AND kind='source-accounted' AND entry_key=?)")
                .bind(run).bind(&id).fetch_one(&mut *tx).await.map_err(storage)?;
            if accounted {
                accounted_sources.insert(id.clone());
            }
            let rows = sqlx::query(&format!(
                "SELECT {columns} FROM events WHERE run_id=? AND correlation_id=? ORDER BY slot"
            ))
            .bind(run)
            .bind(id)
            .fetch_all(&mut *tx)
            .await
            .map_err(storage)?;
            events.extend(events_from_rows(&mut tx, run, &rows).await?);
        }
        events.sort_by_key(|event| event.slot);
        events.dedup_by_key(|event| event.slot);
        tx.commit().await.map_err(storage)?;
        Ok(Some(SessionDeliveryView {
            accounted_sources,
            terminal,
            sources,
            events,
            native_records,
        }))
    }
}

impl SqliteStore {
    /// The start or ingress record of one native event, by its committed position.
    async fn native_source_record(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run: &str,
        id: &str,
    ) -> StoreResult<Option<SessionJournalRecord>> {
        let receipt:Option<(i64,Vec<u8>)>=sqlx::query_as("SELECT k.receipt_index,c.bytes FROM session_native_publication_keys AS k JOIN stream_chunks AS c ON c.run_id=k.run_id AND c.name=? AND c.idx=k.receipt_index WHERE k.run_id=? AND k.event_id=?")
            .bind(PUBLICATION_RECEIPTS_STREAM).bind(run).bind(id).fetch_optional(&mut **tx).await.map_err(storage)?;
        let Some((index, bytes)) = receipt else {
            return Ok(None);
        };
        let record = SessionJournalRecord::decode(&bytes, index as u64)?;
        match &record {
            SessionJournalRecord::NativeStart(native)
            | SessionJournalRecord::NativeIngress(native)
                if native.event_id == id =>
            {
                Ok(Some(record))
            }
            _ => Err(WorldError::Storage(
                "Invalid native Session source index".into(),
            )),
        }
    }

    pub(super) async fn registered_sources(
        &self,
        run: &str,
        event_ids: &[String],
    ) -> StoreResult<SessionRegisteredSources> {
        if event_ids.len() > 500 {
            return Err(WorldError::InvalidRequest(
                "Session source selection exceeds 500 events".into(),
            ));
        }
        let mut tx = self.pool.begin().await.map_err(storage)?;
        let mut found = SessionRegisteredSources::default();
        let mut deliveries = BTreeSet::new();
        for id in event_ids.iter().collect::<BTreeSet<_>>() {
            let Some(
                SessionJournalRecord::NativeStart(native)
                | SessionJournalRecord::NativeIngress(native),
            ) = Self::native_source_record(&mut tx, run, id).await?
            else {
                continue;
            };
            deliveries.extend(native.registered.into_iter().map(|entry| entry.delivery_id));
            let rows = sqlx::query("SELECT * FROM events WHERE run_id=? AND event_id=?")
                .bind(run)
                .bind(id)
                .fetch_all(&mut *tx)
                .await
                .map_err(storage)?;
            found
                .events
                .extend(events_from_rows(&mut tx, run, &rows).await?);
        }
        for id in deliveries {
            let row = read::<SessionTerminalDelivery>(&mut tx, run, "delivery", &id).await?;
            if let Some(row) = row {
                if row.delivery_id != id {
                    return Err(WorldError::Storage("Session delivery key differs".into()));
                }
                found.deliveries.push(row);
            }
        }
        tx.commit().await.map_err(storage)?;
        Ok(found)
    }
}

impl SqliteStore {
    /// Native ingress and termination use the same current head as ordinary publications.
    /// Only pending rows and the incoming delivery identities can affect this transaction.
    pub(super) async fn current_terminal_for_native(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        run: &str,
        event: &Event,
        projection: Option<&NativeSessionEventProjection>,
    ) -> StoreResult<
        Option<(
            Vec<SessionJournalRecord>,
            SessionTerminalState,
            Vec<Event>,
            Vec<SessionStepSource>,
        )>,
    > {
        let imported:bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM session_execution_projection AS p JOIN session_cursors AS c ON c.run_id=p.run_id WHERE p.run_id=? AND p.kind='view' AND p.entry_key='sources-v2' AND json_extract(c.data,'$.version')=2)")
            .bind(run).fetch_one(&mut **tx).await.map_err(storage)?;
        if !imported {
            return Ok(None);
        }
        let Some(mut state) = read::<SessionTerminalState>(tx, run, "head", "").await? else {
            return Err(WorldError::Storage(
                "Current Session head is missing".into(),
            ));
        };
        let count: Option<i64> =
            sqlx::query_scalar("SELECT chunk_count FROM streams WHERE run_id=? AND name=?")
                .bind(run)
                .bind(PUBLICATION_RECEIPTS_STREAM)
                .fetch_optional(&mut **tx)
                .await
                .map_err(storage)?;
        if count != state.private_tail.checked_add(1) {
            return Err(WorldError::Storage(
                "Current Session head is out of date".into(),
            ));
        }
        if state.session_run_id != run
            || !state.deliveries.is_empty()
            || !state.turns.is_empty()
            || !state.interactions.is_empty()
        {
            return Err(WorldError::Storage("Invalid current Session head".into()));
        }
        let pending:Vec<String>=sqlx::query_scalar("SELECT data FROM session_terminal_projection WHERE run_id=? AND kind='delivery' AND json_extract(data,'$.settlement') IS NULL ORDER BY entry_key")
            .bind(run).fetch_all(&mut **tx).await.map_err(storage)?;
        state.deliveries = pending
            .iter()
            .map(|data| parse(data))
            .collect::<StoreResult<_>>()?;
        let pending:Vec<String>=sqlx::query_scalar("SELECT data FROM session_terminal_projection WHERE run_id=? AND kind='turn' AND json_extract(data,'$.settled')=0 ORDER BY entry_key")
            .bind(run).fetch_all(&mut **tx).await.map_err(storage)?;
        state.turns = pending
            .iter()
            .map(|data| parse(data))
            .collect::<StoreResult<_>>()?;
        let pending:Vec<String>=sqlx::query_scalar("SELECT data FROM session_terminal_projection WHERE run_id=? AND kind='interaction' AND json_extract(data,'$.settled')=0 ORDER BY entry_key")
            .bind(run).fetch_all(&mut **tx).await.map_err(storage)?;
        state.interactions = pending
            .iter()
            .map(|data| parse(data))
            .collect::<StoreResult<_>>()?;
        let derived = match &event.data {
            EventData::HookReceived { payload, .. } => derive_session_ingress(payload)?,
            _ => None,
        };
        if let Some(NativeSessionEventProjection::Ingress(ingress)) =
            projection.or(derived.as_ref())
        {
            for registered in register_items(run, event, false, &ingress.deliveries)? {
                if !state
                    .deliveries
                    .iter()
                    .any(|delivery| delivery.delivery_id == registered.delivery_id)
                    && let Some(delivery) = read::<SessionTerminalDelivery>(
                        tx,
                        run,
                        "delivery",
                        &registered.delivery_id,
                    )
                    .await?
                {
                    if delivery.delivery_id != registered.delivery_id {
                        return Err(WorldError::Storage(
                            "Session delivery identity differs".into(),
                        ));
                    }
                    state.deliveries.push(delivery);
                }
            }
        }
        let mut event_ids = BTreeSet::from([event.event_id.clone()]);
        event_ids.extend(
            state
                .deliveries
                .iter()
                .flat_map(|delivery| delivery.sources.iter())
                .map(|source| match source {
                    SessionNativeSource::Initial { event_id, .. }
                    | SessionNativeSource::Inbox { event_id, .. } => event_id.clone(),
                }),
        );
        let mut events = Vec::new();
        for id in event_ids {
            let rows = sqlx::query("SELECT * FROM events WHERE run_id=? AND event_id=?")
                .bind(run)
                .bind(id)
                .fetch_all(&mut **tx)
                .await
                .map_err(storage)?;
            events.extend(events_from_rows(tx, run, &rows).await?);
        }
        if let Some(hook) = &event.correlation_id {
            let rows=sqlx::query("SELECT * FROM events WHERE run_id=? AND correlation_id=? AND event_type='hook_created'")
                .bind(run).bind(hook).fetch_all(&mut **tx).await.map_err(storage)?;
            events.extend(events_from_rows(tx, run, &rows).await?);
        }
        let mut ids = state
            .turns
            .iter()
            .map(|turn| turn.turn_id.clone())
            .collect::<BTreeSet<_>>();
        if let Some(ready) = &state.ready {
            ids.extend(ready.sources.iter().map(|source| source.step_id.clone()));
        }
        let sources =
            Self::session_selected_step_sources(tx, run, ids.iter().map(String::as_str)).await?;
        let saved:Option<(i64,Vec<u8>)>=sqlx::query_as("SELECT k.receipt_index,c.bytes FROM session_native_publication_keys AS k JOIN stream_chunks AS c ON c.run_id=k.run_id AND c.name=? AND c.idx=k.receipt_index WHERE k.run_id=? AND k.event_id=?")
            .bind(PUBLICATION_RECEIPTS_STREAM).bind(run).bind(&event.event_id).fetch_optional(&mut **tx).await.map_err(storage)?;
        let mut records = Vec::new();
        if let Some((index, bytes)) = saved {
            let record = SessionJournalRecord::decode(&bytes, index as u64)?;
            match &record {
                SessionJournalRecord::NativeStart(native)
                | SessionJournalRecord::NativeIngress(native)
                | SessionJournalRecord::NativeTerminal(native)
                    if native.event_id == event.event_id => {}
                _ => {
                    return Err(WorldError::Storage(
                        "Native Session receipt index differs".into(),
                    ));
                }
            }
            records.push(record);
        }
        Ok(Some((records, state, events, sources)))
    }
}

impl SqliteStore {
    pub(super) async fn call_names_imported(&self, run: &str) -> StoreResult<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM session_call_name_imports WHERE run_id=?)")
            .bind(run)
            .fetch_one(&self.pool)
            .await
            .map_err(storage)
    }
    pub(super) async fn reserve_call_name(
        &self,
        run: &str,
        known: Vec<String>,
        raw: Option<String>,
        owner: &ExecutionOwner,
    ) -> StoreResult<Option<String>> {
        if known.iter().any(String::is_empty) || raw.as_ref().is_some_and(String::is_empty) {
            return Err(WorldError::InvalidRequest("Empty Session call name".into()));
        }
        let (mut tx, _permit) = self.write_transaction().await?;
        self.ensure_owner(&mut tx, run, owner, None).await?;
        if raw.is_some() {
            let imported: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM session_call_name_imports WHERE run_id=?)",
            )
            .bind(run)
            .fetch_one(&mut *tx)
            .await
            .map_err(storage)?;
            if !imported {
                return Err(WorldError::InvalidRequest(
                    "Session call names require verified import".into(),
                ));
            }
        }
        for name in known {
            sqlx::query("INSERT OR IGNORE INTO session_call_names VALUES(?,?)")
                .bind(run)
                .bind(name)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
        }
        let allocated = if let Some(raw) = raw {
            let mut name = raw.clone();
            let mut suffix: i64 = sqlx::query_scalar(
                "SELECT next FROM session_call_suffixes WHERE run_id=? AND raw=?",
            )
            .bind(run)
            .bind(&raw)
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage)?
            .unwrap_or(2);
            loop {
                let added = sqlx::query("INSERT OR IGNORE INTO session_call_names VALUES(?,?)")
                    .bind(run)
                    .bind(&name)
                    .execute(&mut *tx)
                    .await
                    .map_err(storage)?
                    .rows_affected();
                if added == 1 {
                    break;
                }
                name = format!("{raw}_{suffix}");
                suffix = suffix.checked_add(1).ok_or_else(|| {
                    WorldError::InvalidRequest("Session call name space exhausted".into())
                })?;
            }
            sqlx::query("INSERT INTO session_call_suffixes VALUES(?,?,?) ON CONFLICT(run_id,raw) DO UPDATE SET next=excluded.next").bind(run).bind(raw).bind(suffix).execute(&mut *tx).await.map_err(storage)?;
            Some(name)
        } else {
            sqlx::query("INSERT OR IGNORE INTO session_call_name_imports VALUES(?)")
                .bind(run)
                .execute(&mut *tx)
                .await
                .map_err(storage)?;
            None
        };
        self.ensure_owner(&mut tx, run, owner, None).await?;
        tx.commit().await.map_err(storage)?;
        Ok(allocated)
    }
}
