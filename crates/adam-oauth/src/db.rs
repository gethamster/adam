//! The SQLite store shared by the pending table, the token vault and the client registry.

use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Pool, Sqlite};

use crate::error::OAuthError;

/// The broker's SQLite pool.
pub type OAuthPool = Pool<Sqlite>;

/// Opens (and creates) the broker database at `path`.
pub async fn open_database(path: &str) -> Result<OAuthPool, OAuthError> {
    let options = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .foreign_keys(true);
    connect(options).await
}

/// Opens a private in-memory database (tests, and `adam dev` without a data directory).
pub async fn open_in_memory() -> Result<OAuthPool, OAuthError> {
    let options = SqliteConnectOptions::new().in_memory(true);
    // One connection keeps the in-memory database alive for the pool's lifetime.
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
    migrate(&pool).await?;
    Ok(pool)
}

async fn connect(options: SqliteConnectOptions) -> Result<OAuthPool, OAuthError> {
    let pool = SqlitePoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await
        .map_err(|error| OAuthError::Vault(error.to_string()))?;
    migrate(&pool).await?;
    Ok(pool)
}

/// Creates the broker's tables. Idempotent.
pub async fn migrate(pool: &OAuthPool) -> Result<(), OAuthError> {
    for statement in [
        "CREATE TABLE IF NOT EXISTS oauth_pending (
            state TEXT PRIMARY KEY,
            scope TEXT NOT NULL,
            principal_key TEXT NOT NULL,
            hook_url TEXT NOT NULL,
            attempt_id TEXT,
            instance_id TEXT,
            code_verifier TEXT,
            redirect_uri TEXT NOT NULL,
            authorization_endpoint TEXT NOT NULL,
            token_endpoint TEXT NOT NULL,
            client_id TEXT NOT NULL,
            client_secret TEXT,
            resource TEXT,
            scopes TEXT,
            created_at INTEGER NOT NULL,
            expires_at INTEGER NOT NULL
        )",
        "CREATE INDEX IF NOT EXISTS oauth_pending_expires_at ON oauth_pending (expires_at)",
        "CREATE TABLE IF NOT EXISTS oauth_tokens (
            scope TEXT NOT NULL,
            principal_key TEXT NOT NULL,
            nonce BLOB NOT NULL,
            ciphertext BLOB NOT NULL,
            expires_at INTEGER,
            updated_at INTEGER NOT NULL,
            PRIMARY KEY (scope, principal_key)
        )",
        "CREATE TABLE IF NOT EXISTS oauth_clients (
            issuer TEXT NOT NULL,
            redirect_uri TEXT NOT NULL,
            nonce BLOB NOT NULL,
            ciphertext BLOB NOT NULL,
            updated_at INTEGER NOT NULL,
            PRIMARY KEY (issuer, redirect_uri)
        )",
    ] {
        sqlx::query(statement)
            .execute(pool)
            .await
            .map_err(|error| OAuthError::Vault(error.to_string()))?;
    }
    // Existing pending attempts predate the explicit issuer column. Preserve their rows;
    // the broker requires trusted configuration before completing an unbound old attempt.
    let has_issuer: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pragma_table_info('oauth_pending') WHERE name = 'issuer'",
    )
    .fetch_one(pool)
    .await
    .map_err(|error| OAuthError::Vault(error.to_string()))?;
    if has_issuer == 0 {
        sqlx::query("ALTER TABLE oauth_pending ADD COLUMN issuer TEXT")
            .execute(pool)
            .await
            .map_err(|error| OAuthError::Vault(error.to_string()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn creates_every_table() {
        let pool = open_in_memory().await.expect("a database");
        for table in ["oauth_pending", "oauth_tokens", "oauth_clients"] {
            let found: (i64,) = sqlx::query_as(
                "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
            )
            .bind(table)
            .fetch_one(&pool)
            .await
            .expect("a row");
            assert_eq!(found.0, 1, "{table}");
        }
    }

    #[tokio::test]
    async fn issuer_migration_preserves_existing_pending_attempts() {
        let pool = open_in_memory().await.unwrap();
        let store = crate::pending::PendingStore::new(pool.clone());
        store
            .insert(&crate::pending::PendingAuthorization {
                state: "existing-attempt".into(),
                scope: "linear".into(),
                principal_key: "user".into(),
                expires_at: 1000,
                issuer: Some("https://issuer.example".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        sqlx::query("ALTER TABLE oauth_pending DROP COLUMN issuer")
            .execute(&pool)
            .await
            .unwrap();
        migrate(&pool).await.unwrap();
        migrate(&pool).await.unwrap();
        let existing = store
            .take_for("existing-attempt", 1, "linear", "user")
            .await
            .unwrap();
        assert_eq!(existing.state, "existing-attempt");
        assert_eq!(existing.issuer, None);
    }

    #[tokio::test]
    async fn migration_is_idempotent() {
        let pool = open_in_memory().await.expect("a database");
        migrate(&pool).await.expect("migrated");
        migrate(&pool).await.expect("migrated");
    }
}
