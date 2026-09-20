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
    async fn migration_is_idempotent() {
        let pool = open_in_memory().await.expect("a database");
        migrate(&pool).await.expect("migrated");
        migrate(&pool).await.expect("migrated");
    }
}
