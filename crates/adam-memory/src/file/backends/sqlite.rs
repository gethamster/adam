//! SQLite-rooted document backend.
//!
//! eve has no SQLite memory backend (it targets Vercel Blob); this is adam's multi-process-durable
//! backend, matching plan decision 5 ("self-hosted single static binary + SQLite ... for
//! durability") for deployments where several `adam` processes share one database. One row per
//! scope key; the conditional write is one atomic SQL statement, so concurrency is correct across
//! processes without any additional locking.

use sqlx::{Row, SqlitePool};
use uuid::Uuid;

use crate::file::backend::{
    MemoryBackendError, MemoryBackendResult, MemoryDocument, MemoryDocumentBackend,
    MemoryDocumentConflictError, MemoryDocumentReadInput, MemoryDocumentWriteInput,
    throw_if_aborted,
};

const TABLE: &str = "adam_memory_documents";

/// SQLite-rooted [`MemoryDocumentBackend`]. Shares a pool so several memory slots (or the fuller
/// application) can reuse one connection to the same database file.
pub struct SqliteBackend {
    pool: SqlitePool,
}

impl SqliteBackend {
    /// Opens the backend against `pool`, creating its table when absent.
    pub async fn new(pool: SqlitePool) -> MemoryBackendResult<Self> {
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {TABLE} (\
                key TEXT PRIMARY KEY, \
                content TEXT NOT NULL, \
                version TEXT NOT NULL\
            )"
        ))
        .execute(&pool)
        .await
        .map_err(MemoryBackendError::other)?;
        Ok(Self { pool })
    }
}

fn new_version() -> String {
    format!("sqlite1_{}", Uuid::new_v4())
}

#[async_trait::async_trait]
impl MemoryDocumentBackend for SqliteBackend {
    async fn read(
        &self,
        input: MemoryDocumentReadInput,
    ) -> MemoryBackendResult<Option<MemoryDocument>> {
        throw_if_aborted(&input.signal)?;
        let row = sqlx::query(&format!(
            "SELECT content, version FROM {TABLE} WHERE key = ?1"
        ))
        .bind(&input.key)
        .fetch_optional(&self.pool)
        .await
        .map_err(MemoryBackendError::other)?;
        Ok(row.map(|row| MemoryDocument {
            content: row.get::<String, _>("content"),
            version: row.get::<String, _>("version"),
        }))
    }

    async fn write(&self, input: MemoryDocumentWriteInput) -> MemoryBackendResult<MemoryDocument> {
        throw_if_aborted(&input.signal)?;
        let version = new_version();
        let rows_affected = match &input.expected_version {
            None => sqlx::query(&format!(
                "INSERT INTO {TABLE} (key, content, version) VALUES (?1, ?2, ?3) \
                     ON CONFLICT(key) DO NOTHING"
            ))
            .bind(&input.key)
            .bind(&input.content)
            .bind(&version)
            .execute(&self.pool)
            .await
            .map_err(MemoryBackendError::other)?
            .rows_affected(),
            Some(expected) => sqlx::query(&format!(
                "UPDATE {TABLE} SET content = ?1, version = ?2 WHERE key = ?3 AND version = ?4"
            ))
            .bind(&input.content)
            .bind(&version)
            .bind(&input.key)
            .bind(expected)
            .execute(&self.pool)
            .await
            .map_err(MemoryBackendError::other)?
            .rows_affected(),
        };
        if rows_affected != 1 {
            return Err(MemoryDocumentConflictError::new(input.key).into());
        }
        Ok(MemoryDocument {
            content: input.content,
            version,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;

    async fn backend() -> SqliteBackend {
        // A single connection: separate connections to `sqlite::memory:` are separate databases.
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        SqliteBackend::new(pool).await.unwrap()
    }

    fn signal() -> adam_definitions::context::CancelToken {
        adam_definitions::context::CancelToken::new()
    }

    #[tokio::test]
    async fn reads_and_conditionally_replaces_isolated_documents() {
        let backend = backend().await;
        assert!(
            backend
                .read(MemoryDocumentReadInput {
                    key: "a".into(),
                    signal: signal(),
                })
                .await
                .unwrap()
                .is_none()
        );
        let first = backend
            .write(MemoryDocumentWriteInput {
                key: "a".into(),
                signal: signal(),
                content: "first".into(),
                expected_version: None,
            })
            .await
            .unwrap();
        let second = backend
            .write(MemoryDocumentWriteInput {
                key: "a".into(),
                signal: signal(),
                content: "second".into(),
                expected_version: Some(first.version.clone()),
            })
            .await
            .unwrap();
        assert_ne!(first.version, second.version);
    }

    #[tokio::test]
    async fn rejects_stale_and_duplicate_create_writes() {
        let backend = backend().await;
        backend
            .write(MemoryDocumentWriteInput {
                key: "a".into(),
                signal: signal(),
                content: "first".into(),
                expected_version: None,
            })
            .await
            .unwrap();

        let duplicate = backend
            .write(MemoryDocumentWriteInput {
                key: "a".into(),
                signal: signal(),
                content: "duplicate".into(),
                expected_version: None,
            })
            .await;
        assert!(duplicate.unwrap_err().is_conflict());

        let stale = backend
            .write(MemoryDocumentWriteInput {
                key: "a".into(),
                signal: signal(),
                content: "stale".into(),
                expected_version: Some("old".into()),
            })
            .await;
        assert!(stale.unwrap_err().is_conflict());
    }
}
