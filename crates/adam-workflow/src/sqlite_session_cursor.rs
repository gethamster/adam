//! SQLite transaction boundary for schema-2 Session execution.
use super::*;
use crate::session_cursor::*;

pub(super) const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS session_cursors (
    run_id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL,
    data TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS session_effects (
    run_id TEXT NOT NULL,
    effect_key TEXT NOT NULL,
    phase TEXT NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY (run_id, effect_key)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS session_effects_pending_v2
ON session_effects(run_id, effect_key) WHERE phase <> 'completed' AND phase <> 'abandoned';
CREATE TABLE IF NOT EXISTS session_cursor_commits (
    run_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    commit_key TEXT NOT NULL,
    digest TEXT NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY (run_id, revision),
    UNIQUE (run_id, commit_key)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS session_effect_commits (
    run_id TEXT NOT NULL,
    sequence INTEGER NOT NULL,
    commit_key TEXT NOT NULL,
    digest TEXT NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY (run_id, sequence),
    UNIQUE (run_id, commit_key)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS session_writer_leases (
    run_id TEXT PRIMARY KEY,
    generation TEXT NOT NULL,
    schema_version INTEGER NOT NULL
) WITHOUT ROWID;
-- An older executable does not know this table. It cannot acquire a schema-2 run and
-- accidentally replay it through schema 1, even though it ignores the new cursor tables.
CREATE TRIGGER IF NOT EXISTS require_session_writer_version
BEFORE UPDATE OF lease_generation, lease_worker ON runs
WHEN NEW.lease_generation IS NOT NULL
 AND EXISTS (SELECT 1 FROM session_cursors WHERE run_id = NEW.run_id)
 AND NOT EXISTS (
    SELECT 1 FROM session_writer_leases AS writer
    JOIN session_cursors AS cursor ON cursor.run_id = writer.run_id
    WHERE writer.run_id = NEW.run_id AND writer.generation = NEW.lease_generation
      AND writer.schema_version >= json_extract(cursor.data, '$.version')
 )
BEGIN
    SELECT RAISE(ABORT, 'This worker cannot acquire this Session format');
END;
"#;

fn encoded<T: serde::Serialize>(value: &T) -> StoreResult<String> {
    serde_json::to_string(value).map_err(|error| WorldError::Storage(error.to_string()))
}

fn decoded<T: serde::de::DeserializeOwned>(value: &str) -> StoreResult<T> {
    serde_json::from_str(value).map_err(|error| WorldError::Storage(error.to_string()))
}

fn page_limit(limit: usize) -> StoreResult<i64> {
    if !(1..=500).contains(&limit) {
        return Err(WorldError::InvalidRequest(
            "Session page size must be between 1 and 500".into(),
        ));
    }
    Ok(limit as i64)
}

fn phase(value: SessionEffectPhase) -> &'static str {
    match value {
        SessionEffectPhase::Prepared => "prepared",
        SessionEffectPhase::Abandoned => "abandoned",
        SessionEffectPhase::Admitted => "admitted",
        SessionEffectPhase::Completed => "completed",
        SessionEffectPhase::Interrupted => "interrupted",
    }
}

impl SqliteStore {
    pub(super) async fn register_session_writer(
        conn: &mut SqliteConnection,
        run_id: &str,
        generation: &str,
    ) -> StoreResult<()> {
        sqlx::query("INSERT INTO session_writer_leases(run_id,generation,schema_version) VALUES(?,?,2) ON CONFLICT(run_id) DO UPDATE SET generation=excluded.generation,schema_version=excluded.schema_version")
            .bind(run_id).bind(generation).execute(conn).await.map_err(storage)?;
        Ok(())
    }

    pub(super) async fn session_cursor_read(
        &self,
        run_id: &str,
    ) -> StoreResult<Option<SessionCursor>> {
        let data: Option<String> =
            sqlx::query_scalar("SELECT data FROM session_cursors WHERE run_id = ?")
                .bind(run_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(storage)?;
        let cursor = data.as_deref().map(decoded::<SessionCursor>).transpose()?;
        if let Some(cursor) = &cursor {
            if cursor.version != 2 || cursor.revision == 0 {
                return Err(WorldError::Storage(
                    "Unsupported Session cursor format".into(),
                ));
            }
            cursor.state.identity()?;
            cursor.continuation.identity()?;
        }
        Ok(cursor)
    }

    pub(super) async fn session_effect_read(
        &self,
        run_id: &str,
        key: &SessionEffectKey,
    ) -> StoreResult<Option<SessionEffectRecord>> {
        let data: Option<String> = sqlx::query_scalar(
            "SELECT data FROM session_effects WHERE run_id = ? AND effect_key = ?",
        )
        .bind(run_id)
        .bind(encoded(key)?)
        .fetch_optional(&self.pool)
        .await
        .map_err(storage)?;
        data.as_deref().map(decoded).transpose()
    }

    pub(super) async fn session_effects_pending(
        &self,
        run_id: &str,
        after: Option<&SessionEffectKey>,
        limit: usize,
    ) -> StoreResult<Vec<SessionEffectRecord>> {
        let after = after.map(encoded).transpose()?.unwrap_or_default();
        let rows: Vec<String> = sqlx::query_scalar("SELECT data FROM session_effects WHERE run_id = ? AND phase <> 'completed' AND phase <> 'abandoned' AND effect_key > ? ORDER BY effect_key LIMIT ?")
            .bind(run_id).bind(after).bind(page_limit(limit)?).fetch_all(&self.pool).await.map_err(storage)?;
        rows.iter().map(|data| decoded(data)).collect()
    }

    pub(super) async fn session_cursor_audit(
        &self,
        run_id: &str,
        after: u64,
        limit: usize,
    ) -> StoreResult<Vec<SessionCursorReceipt>> {
        let after =
            i64::try_from(after).map_err(|error| WorldError::InvalidRequest(error.to_string()))?;
        let rows: Vec<String> = sqlx::query_scalar("SELECT data FROM session_cursor_commits WHERE run_id = ? AND revision > ? ORDER BY revision LIMIT ?")
            .bind(run_id).bind(after).bind(page_limit(limit)?).fetch_all(&self.pool).await.map_err(storage)?;
        rows.iter().map(|data| decoded(data)).collect()
    }

    pub(super) async fn session_cursor_commit(
        &self,
        run_id: &str,
        request: SessionCursorCommit,
        owner: &ExecutionOwner,
    ) -> StoreResult<SessionCursorReceipt> {
        let cursor = request.cursor()?;
        let digest = request.digest()?;
        let (mut tx, _permit) = self.write_transaction().await?;
        self.ensure_owner(&mut tx, run_id, owner, None).await?;
        // Reconcile by stable key before the cursor CAS: the acknowledged cursor may already
        // have advanced beyond this commit. No history scan or payload decode is involved.
        if let Some(row) = sqlx::query(
            "SELECT digest,data FROM session_cursor_commits WHERE run_id = ? AND commit_key = ?",
        )
        .bind(run_id)
        .bind(&request.key)
        .fetch_optional(&mut *tx)
        .await
        .map_err(storage)?
        {
            if row.try_get::<String, _>("digest").map_err(storage)? != digest {
                return Err(WorldError::EntityConflict(
                    "Session commit key already has different content".into(),
                ));
            }
            let receipt: SessionCursorReceipt =
                decoded(&row.try_get::<String, _>("data").map_err(storage)?)?;
            if receipt.commit != request || receipt.cursor != cursor {
                return Err(WorldError::Storage(
                    "Session commit receipt is inconsistent".into(),
                ));
            }
            self.ensure_owner(&mut tx, run_id, owner, None).await?;
            tx.commit().await.map_err(storage)?;
            return Ok(receipt);
        }
        let revision: Option<i64> =
            sqlx::query_scalar("SELECT revision FROM session_cursors WHERE run_id = ?")
                .bind(run_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(storage)?;
        if revision.unwrap_or(0) != request.expected_revision as i64 {
            return Err(WorldError::EntityConflict(
                "Session cursor advanced before this commit".into(),
            ));
        }
        for value in request.references() {
            value.identity()?;
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM journal_values WHERE run_id = ? AND hash = ?)",
            )
            .bind(run_id)
            .bind(&value.digest)
            .fetch_one(&mut *tx)
            .await
            .map_err(storage)?;
            if !exists {
                return Err(WorldError::Storage(
                    "Session commit references missing content".into(),
                ));
            }
        }
        // Validate every changed effect before modifying any row. The transaction also rolls
        // back all rows if a later write fails or the final ownership fence is lost.
        for effect in &request.effects {
            let previous: Option<String> = sqlx::query_scalar(
                "SELECT data FROM session_effects WHERE run_id = ? AND effect_key = ?",
            )
            .bind(run_id)
            .bind(encoded(&effect.key)?)
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage)?;
            let previous: Option<SessionEffectRecord> =
                previous.as_deref().map(decoded).transpose()?;
            effect.validate_after(previous.as_ref())?;
        }
        for effect in &request.effects {
            sqlx::query("INSERT INTO session_effects(run_id,effect_key,phase,data) VALUES(?,?,?,?) ON CONFLICT(run_id,effect_key) DO UPDATE SET phase=excluded.phase,data=excluded.data")
                .bind(run_id).bind(encoded(&effect.key)?).bind(phase(effect.phase)).bind(encoded(effect)?)
                .execute(&mut *tx).await.map_err(storage)?;
        }
        sqlx::query("INSERT INTO session_cursors(run_id,revision,data) VALUES(?,?,?) ON CONFLICT(run_id) DO UPDATE SET revision=excluded.revision,data=excluded.data")
            .bind(run_id).bind(cursor.revision as i64).bind(encoded(&cursor)?)
            .execute(&mut *tx).await.map_err(storage)?;
        let receipt = SessionCursorReceipt {
            cursor,
            commit: request,
        };
        sqlx::query("INSERT INTO session_cursor_commits(run_id,revision,commit_key,digest,data) VALUES(?,?,?,?,?)")
            .bind(run_id).bind(receipt.cursor.revision as i64).bind(&receipt.commit.key).bind(digest).bind(encoded(&receipt)?)
            .execute(&mut *tx).await.map_err(storage)?;
        self.ensure_owner(&mut tx, run_id, owner, None).await?;
        tx.commit().await.map_err(storage)?;
        Ok(receipt)
    }
}

fn effect_receipt(row: &sqlx::sqlite::SqliteRow) -> StoreResult<SessionEffectReceipt> {
    let receipt: SessionEffectReceipt =
        decoded(&row.try_get::<String, _>("data").map_err(storage)?)?;
    let sequence: i64 = row.try_get("sequence").map_err(storage)?;
    if sequence <= 0
        || receipt.sequence != sequence as u64
        || receipt.commit.digest()? != row.try_get::<String, _>("digest").map_err(storage)?
        || receipt.commit.key != row.try_get::<String, _>("commit_key").map_err(storage)?
    {
        return Err(WorldError::Storage(
            "Session effect receipt is inconsistent".into(),
        ));
    }
    receipt.commit.validate()?;
    Ok(receipt)
}

impl SqliteStore {
    pub(super) async fn session_effect_receipt(
        &self,
        run_id: &str,
        key: &str,
    ) -> StoreResult<Option<SessionEffectReceipt>> {
        sqlx::query("SELECT sequence,commit_key,digest,data FROM session_effect_commits WHERE run_id=? AND commit_key=?")
            .bind(run_id).bind(key).fetch_optional(&self.pool).await.map_err(storage)?
            .as_ref().map(effect_receipt).transpose()
    }

    pub(super) async fn session_effect_audit(
        &self,
        run_id: &str,
        after: u64,
        limit: usize,
    ) -> StoreResult<Vec<SessionEffectReceipt>> {
        let after =
            i64::try_from(after).map_err(|error| WorldError::InvalidRequest(error.to_string()))?;
        sqlx::query("SELECT sequence,commit_key,digest,data FROM session_effect_commits WHERE run_id=? AND sequence>? ORDER BY sequence LIMIT ?")
            .bind(run_id).bind(after).bind(page_limit(limit)?).fetch_all(&self.pool).await.map_err(storage)?
            .iter().map(effect_receipt).collect()
    }

    pub(super) async fn session_effect_commit(
        &self,
        run_id: &str,
        request: SessionEffectCommit,
        owner: &ExecutionOwner,
    ) -> StoreResult<SessionEffectReceipt> {
        request.validate()?;
        let (mut tx, _permit) = self.write_transaction().await?;
        self.ensure_owner(&mut tx, run_id, owner, None).await?;
        if let Some(row) = sqlx::query("SELECT sequence,commit_key,digest,data FROM session_effect_commits WHERE run_id=? AND commit_key=?")
            .bind(run_id).bind(&request.key).fetch_optional(&mut *tx).await.map_err(storage)?
        {
            let receipt = effect_receipt(&row)?;
            if receipt.commit != request {
                return Err(WorldError::EntityConflict("Session effect commit key already has different content".into()));
            }
            self.ensure_owner(&mut tx, run_id, owner, None).await?;
            tx.commit().await.map_err(storage)?;
            return Ok(receipt);
        }
        let cursor: Option<String> =
            sqlx::query_scalar("SELECT data FROM session_cursors WHERE run_id=?")
                .bind(run_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(storage)?;
        if cursor
            .as_deref()
            .map(decoded::<SessionCursor>)
            .transpose()?
            .is_none_or(|cursor| cursor.version != 2)
        {
            return Err(WorldError::InvalidRequest(
                "Session effects require a verified current continuation".into(),
            ));
        }
        for reference in request.references() {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM journal_values WHERE run_id=? AND hash=?)",
            )
            .bind(run_id)
            .bind(&reference.digest)
            .fetch_one(&mut *tx)
            .await
            .map_err(storage)?;
            if !exists {
                return Err(WorldError::Storage(
                    "Session effect references missing content".into(),
                ));
            }
        }
        for effect in &request.effects {
            let previous: Option<String> = sqlx::query_scalar(
                "SELECT data FROM session_effects WHERE run_id=? AND effect_key=?",
            )
            .bind(run_id)
            .bind(encoded(&effect.key)?)
            .fetch_optional(&mut *tx)
            .await
            .map_err(storage)?;
            let previous: Option<SessionEffectRecord> =
                previous.as_deref().map(decoded).transpose()?;
            effect.validate_after(previous.as_ref())?;
        }
        let mut notices = Vec::new();
        for append in &request.appends {
            let row =
                sqlx::query("SELECT closed,chunk_count FROM streams WHERE run_id=? AND name=?")
                    .bind(run_id)
                    .bind(&append.name)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(storage)?;
            let (closed, count) = match row {
                Some(row) => (
                    row.try_get::<i64, _>("closed").map_err(storage)? != 0,
                    row.try_get::<i64, _>("chunk_count").map_err(storage)?,
                ),
                None => (false, 0),
            };
            if closed || count < 0 || count as u64 != append.expected_next_index {
                return Err(WorldError::EntityConflict(
                    "Session effect projection position changed".into(),
                ));
            }
            // Decode only the new chunks, not earlier transcript bytes. The decoder verifies
            // their digests before any projection becomes visible.
            let roots = append
                .chunks
                .iter()
                .map(|reference| {
                    (
                        serde_json::json!({"$adam.value":reference.digest}).to_string(),
                        journal_values::ENCODING_SHARED,
                    )
                })
                .collect();
            let values = journal_values::decode_rows(&mut tx, run_id, roots).await?;
            for (offset, value) in values.into_iter().enumerate() {
                let JsonValue::String(bytes) = value else {
                    return Err(WorldError::InvalidRequest(
                        "Session effect projection content must be UTF-8 text".into(),
                    ));
                };
                let index = append.expected_next_index + offset as u64;
                sqlx::query("INSERT INTO stream_chunks(run_id,name,idx,bytes) VALUES(?,?,?,?)")
                    .bind(run_id)
                    .bind(&append.name)
                    .bind(index as i64)
                    .bind(bytes.into_bytes())
                    .execute(&mut *tx)
                    .await
                    .map_err(storage)?;
                notices.push(StoreNotice::StreamChunk {
                    run_id: run_id.into(),
                    name: append.name.clone(),
                    index,
                });
            }
            sqlx::query("INSERT INTO streams(run_id,name,closed,chunk_count) VALUES(?,?,0,?) ON CONFLICT(run_id,name) DO UPDATE SET chunk_count=excluded.chunk_count")
                .bind(run_id).bind(&append.name).bind((append.expected_next_index + append.chunks.len() as u64) as i64)
                .execute(&mut *tx).await.map_err(storage)?;
        }
        for effect in &request.effects {
            sqlx::query("INSERT INTO session_effects(run_id,effect_key,phase,data) VALUES(?,?,?,?) ON CONFLICT(run_id,effect_key) DO UPDATE SET phase=excluded.phase,data=excluded.data")
                .bind(run_id).bind(encoded(&effect.key)?).bind(phase(effect.phase)).bind(encoded(effect)?)
                .execute(&mut *tx).await.map_err(storage)?;
        }
        let previous: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(sequence),0) FROM session_effect_commits WHERE run_id=?",
        )
        .bind(run_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(storage)?;
        let sequence = previous
            .checked_add(1)
            .ok_or_else(|| WorldError::Storage("Session effect sequence overflow".into()))?;
        let receipt = SessionEffectReceipt {
            sequence: sequence as u64,
            commit: request,
        };
        sqlx::query("INSERT INTO session_effect_commits(run_id,sequence,commit_key,digest,data) VALUES(?,?,?,?,?)")
            .bind(run_id).bind(sequence).bind(&receipt.commit.key).bind(receipt.commit.digest()?).bind(encoded(&receipt)?)
            .execute(&mut *tx).await.map_err(storage)?;
        self.ensure_owner(&mut tx, run_id, owner, None).await?;
        tx.commit().await.map_err(storage)?;
        for notice in notices {
            self.notify(notice);
        }
        Ok(receipt)
    }
}
