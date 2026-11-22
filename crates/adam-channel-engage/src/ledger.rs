use serde_json::Value;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};
use std::str::FromStr;

use crate::{EngageError, TaskClaim};

/// Application-owned durable receipts, reply outbox, and private task capabilities.
///
/// Use a persistent database outside the checkout. Completed receipts are retained, so old
/// watcher retries remain harmless after Adam's bounded input-key window has advanced.
#[derive(Clone, Debug)]
pub struct DeliveryLedger {
    pool: SqlitePool,
    migrated: std::sync::Arc<tokio::sync::OnceCell<()>>,
}

pub(crate) enum Admission {
    Complete,
    Busy,
    Held(String),
}

impl DeliveryLedger {
    /// Opens and migrates a ledger. `sqlite::memory:` is for tests only.
    ///
    /// # Errors
    /// Returns a configuration or database error if the ledger cannot be opened.
    pub async fn open(url: &str) -> Result<Self, EngageError> {
        let ledger = Self::lazy(url)?;
        ledger.initialize().await?;
        Ok(ledger)
    }

    /// Creates a ledger handle without opening a database connection, for synchronous extension registration.
    /// The schema is initialized before its first operation.
    pub fn lazy(url: &str) -> Result<Self, EngageError> {
        let options = SqliteConnectOptions::from_str(url)
            .map_err(|_| EngageError::Configuration("invalid delivery ledger URL".into()))?
            .create_if_missing(true)
            .busy_timeout(std::time::Duration::from_secs(10));
        if url != "sqlite::memory:" {
            private_database(options.get_filename())?;
        }
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(options);
        Ok(Self {
            pool,
            migrated: Default::default(),
        })
    }

    async fn initialize(&self) -> Result<(), EngageError> {
        self.migrated.get_or_try_init(|| async {
            sqlx::raw_sql("CREATE TABLE IF NOT EXISTS engage_deliveries (id TEXT PRIMARY KEY, status TEXT NOT NULL, lease TEXT NOT NULL, expires INTEGER NOT NULL, session TEXT); CREATE TABLE IF NOT EXISTS engage_outbox (id TEXT PRIMARY KEY, thread TEXT NOT NULL, text TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0); CREATE TABLE IF NOT EXISTS engage_claims (id TEXT NOT NULL, session TEXT NOT NULL, capability TEXT NOT NULL, PRIMARY KEY(id,session)); CREATE TABLE IF NOT EXISTS engage_waiters (id TEXT PRIMARY KEY, thread TEXT NOT NULL, callback TEXT NOT NULL, done INTEGER NOT NULL DEFAULT 0); CREATE TABLE IF NOT EXISTS engage_operations (id TEXT PRIMARY KEY, result TEXT NOT NULL);")
                .execute(&self.pool).await?;
            Ok::<(), sqlx::Error>(())
        }).await?;
        Ok(())
    }

    pub(crate) async fn admit(&self, id: &str) -> Result<Admission, EngageError> {
        self.initialize().await?;
        let lease = uuid::Uuid::new_v4().to_string();
        let result = sqlx::query("INSERT INTO engage_deliveries(id,status,lease,expires) VALUES (?,'pending',?,unixepoch()+60) ON CONFLICT(id) DO UPDATE SET lease=excluded.lease,expires=excluded.expires WHERE engage_deliveries.status='pending' AND engage_deliveries.expires<unixepoch() RETURNING lease")
            .bind(id).bind(&lease).fetch_optional(&self.pool).await?;
        if result.is_some() {
            return Ok(Admission::Held(lease));
        }
        let status: String = sqlx::query_scalar("SELECT status FROM engage_deliveries WHERE id=?")
            .bind(id)
            .fetch_one(&self.pool)
            .await?;
        Ok(if status == "done" {
            Admission::Complete
        } else {
            Admission::Busy
        })
    }

    pub(crate) async fn complete(
        &self,
        id: &str,
        lease: &str,
        session: &str,
    ) -> Result<(), EngageError> {
        self.initialize().await?;
        let changed = sqlx::query("UPDATE engage_deliveries SET status='done',session=? WHERE id=? AND lease=? AND status='pending'")
            .bind(session).bind(id).bind(lease).execute(&self.pool).await?.rows_affected();
        if changed == 0 {
            return Err(EngageError::Response("delivery lease was lost".into()));
        }
        Ok(())
    }

    pub(crate) async fn release(&self, id: &str, lease: &str) -> Result<(), EngageError> {
        self.initialize().await?;
        sqlx::query(
            "UPDATE engage_deliveries SET expires=0 WHERE id=? AND lease=? AND status='pending'",
        )
        .bind(id)
        .bind(lease)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Records a reply before contacting Engage. An operation key may never change meaning.
    pub async fn enqueue_reply(
        &self,
        id: &str,
        thread: &str,
        text: &str,
    ) -> Result<(), EngageError> {
        self.initialize().await?;
        sqlx::query(
            "INSERT INTO engage_outbox(id,thread,text) VALUES (?,?,?) ON CONFLICT(id) DO NOTHING",
        )
        .bind(id)
        .bind(thread)
        .bind(text)
        .execute(&self.pool)
        .await?;
        let row = sqlx::query("SELECT thread,text FROM engage_outbox WHERE id=?")
            .bind(id)
            .fetch_one(&self.pool)
            .await?;
        if row.get::<String, _>("thread") != thread || row.get::<String, _>("text") != text {
            return Err(EngageError::Response(
                "reply operation key changed meaning".into(),
            ));
        }
        Ok(())
    }

    /// Retries up to 100 pending replies in rounds across independent threads.
    /// Engage's post IDs close the ambiguous-response retry window. A failed thread stays
    /// pending without blocking other conversations or allowing its later replies to overtake it.
    pub async fn flush(&self, client: &crate::BoardClient) -> Result<usize, EngageError> {
        self.initialize().await?;
        let mut count = 0;
        let mut attempts = 0;
        let mut failed_threads = std::collections::BTreeSet::new();
        let mut first_error = None;
        while attempts < 100 {
            let rows = sqlx::query(
                "SELECT item.id,item.thread,item.text FROM engage_outbox AS item WHERE item.done=0 AND NOT EXISTS (SELECT 1 FROM engage_outbox AS prior WHERE prior.done=0 AND prior.thread=item.thread AND prior.rowid<item.rowid) ORDER BY item.rowid LIMIT 100",
            )
            .fetch_all(&self.pool)
            .await?;
            let previous_attempts = attempts;
            for row in rows {
                let thread: String = row.get("thread");
                if attempts == 100 || failed_threads.contains(&thread) {
                    continue;
                }
                attempts += 1;
                let id: String = row.get("id");
                if let Err(error) = client
                    .reply(&thread, &row.get::<String, _>("text"), &id)
                    .await
                {
                    failed_threads.insert(thread);
                    first_error.get_or_insert(error);
                    continue;
                }
                sqlx::query("UPDATE engage_outbox SET done=1 WHERE id=?")
                    .bind(id)
                    .execute(&self.pool)
                    .await?;
                count += 1;
            }
            if attempts == previous_attempts {
                break;
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(count),
        }
    }

    pub(crate) async fn prepare_claim(
        &self,
        task: &str,
        session: &str,
    ) -> Result<TaskClaim, EngageError> {
        self.initialize().await?;
        use base64::Engine;
        let mut bytes = [0_u8; 32];
        bytes[..16].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        bytes[16..].copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        let proposed = TaskClaim {
            epoch: 0,
            token: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes),
            until: String::new(),
        };
        sqlx::query("INSERT INTO engage_claims(id,session,capability) VALUES (?,?,?) ON CONFLICT(id,session) DO NOTHING")
            .bind(task).bind(session).bind(serde_json::to_string(&proposed)?).execute(&self.pool).await?;
        self.claim(task, session).await
    }

    pub(crate) async fn save_claim(
        &self,
        task: &str,
        session: &str,
        claim: &TaskClaim,
    ) -> Result<(), EngageError> {
        self.initialize().await?;
        sqlx::query("INSERT INTO engage_claims(id,session,capability) VALUES (?,?,?) ON CONFLICT(id,session) DO UPDATE SET capability=excluded.capability")
            .bind(task).bind(session).bind(serde_json::to_string(claim)?).execute(&self.pool).await?;
        Ok(())
    }

    pub(crate) async fn claim(&self, task: &str, session: &str) -> Result<TaskClaim, EngageError> {
        self.initialize().await?;
        let claim: Option<String> =
            sqlx::query_scalar("SELECT capability FROM engage_claims WHERE id=? AND session=?")
                .bind(task)
                .bind(session)
                .fetch_optional(&self.pool)
                .await?;
        serde_json::from_str(
            &claim
                .ok_or_else(|| EngageError::Response("this session holds no task claim".into()))?,
        )
        .map_err(Into::into)
    }

    pub(crate) async fn drop_claim(&self, task: &str, session: &str) -> Result<(), EngageError> {
        self.initialize().await?;
        sqlx::query("DELETE FROM engage_claims WHERE id=? AND session=?")
            .bind(task)
            .bind(session)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub(crate) async fn register_wait(
        &self,
        id: &str,
        thread: &str,
        callback: &str,
    ) -> Result<(), EngageError> {
        self.initialize().await?;
        sqlx::query("INSERT INTO engage_waiters(id,thread,callback) VALUES (?,?,?) ON CONFLICT(id) DO NOTHING")
            .bind(id).bind(thread).bind(callback).execute(&self.pool).await?;
        Ok(())
    }

    pub(crate) async fn finish_wait(&self, id: &str) -> Result<(), EngageError> {
        self.initialize().await?;
        sqlx::query("UPDATE engage_waiters SET done=1 WHERE id=?")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub(crate) async fn wake_waiters(&self, thread: &str) -> Result<(), EngageError> {
        self.initialize().await?;
        let rows = sqlx::query("SELECT id,callback FROM engage_waiters WHERE thread=? AND done=0")
            .bind(thread)
            .fetch_all(&self.pool)
            .await?;
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(15))
            .build()
            .map_err(|error| EngageError::Transport(error.without_url()))?;
        for row in rows {
            let callback: String = row.get("callback");
            let result = http
                .post(callback)
                .send()
                .await
                .map_err(|error| EngageError::Transport(error.without_url()))?;
            if !result.status().is_success() && !matches!(result.status().as_u16(), 404 | 410) {
                return Err(EngageError::Response(
                    "workflow callback was not accepted".into(),
                ));
            }
            sqlx::query("UPDATE engage_waiters SET done=1 WHERE id=?")
                .bind(row.get::<String, _>("id"))
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn operation(&self, id: &str) -> Result<Option<Value>, EngageError> {
        self.initialize().await?;
        let row: Option<String> =
            sqlx::query_scalar("SELECT result FROM engage_operations WHERE id=?")
                .bind(id)
                .fetch_optional(&self.pool)
                .await?;
        let Some(encoded) = row else {
            return Ok(None);
        };
        let original: Value = serde_json::from_str(&encoded)?;
        let public = public_operation(original.clone());
        if public != original {
            sqlx::query("UPDATE engage_operations SET result=? WHERE id=?")
                .bind(serde_json::to_string(&public)?)
                .bind(id)
                .execute(&self.pool)
                .await?;
        }
        Ok(Some(public))
    }

    pub(crate) async fn save_operation(&self, id: &str, result: &Value) -> Result<(), EngageError> {
        self.initialize().await?;
        sqlx::query(
            "INSERT INTO engage_operations(id,result) VALUES (?,?) ON CONFLICT(id) DO NOTHING",
        )
        .bind(id)
        .bind(serde_json::to_string(&public_operation(result.clone()))?)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Returns only a public receipt; private task tokens are never returned.
    pub async fn receipt(&self, id: &str) -> Result<Option<Value>, EngageError> {
        self.initialize().await?;
        let row = sqlx::query("SELECT status,session FROM engage_deliveries WHERE id=?")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|row| serde_json::json!({"status":row.get::<String,_>("status"),"session":row.get::<Option<String>,_>("session")})))
    }
}

/// Claim responses are transport capabilities, never model-facing operation receipts.
pub(crate) fn public_operation(mut result: Value) -> Value {
    if let Some(object) = result.as_object_mut() {
        object.remove("claim");
    }
    result
}

#[cfg(unix)]
fn private_database(path: &std::path::Path) -> Result<(), EngageError> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    if path == std::path::Path::new(":memory:") {
        return Ok(());
    }
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let metadata = std::fs::symlink_metadata(path)
                .map_err(|_| EngageError::Configuration("cannot inspect delivery ledger".into()))?;
            if metadata.file_type().is_symlink() || metadata.permissions().mode() & 0o077 != 0 {
                return Err(EngageError::Configuration(
                    "delivery ledger must be a private regular file (mode 0600)".into(),
                ));
            }
            Ok(())
        }
        Err(_) => Err(EngageError::Configuration(
            "cannot create private delivery ledger".into(),
        )),
    }
}

#[cfg(not(unix))]
fn private_database(_path: &std::path::Path) -> Result<(), EngageError> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn completed_receipt_survives_reopening() {
        let directory = tempfile::tempdir().unwrap();
        let url = format!("sqlite://{}", directory.path().join("ledger.db").display());
        let first = DeliveryLedger::open(&url).await.unwrap();
        let Admission::Held(lease) = first.admit("event-1").await.unwrap() else {
            panic!("first delivery must be held");
        };
        assert!(matches!(
            first.admit("event-1").await.unwrap(),
            Admission::Busy
        ));
        first
            .complete("event-1", &lease, "session-1")
            .await
            .unwrap();
        drop(first);
        let reopened = DeliveryLedger::open(&url).await.unwrap();
        assert!(matches!(
            reopened.admit("event-1").await.unwrap(),
            Admission::Complete
        ));
        assert_eq!(
            reopened.receipt("event-1").await.unwrap().unwrap()["session"],
            "session-1"
        );
    }

    #[tokio::test]
    async fn released_delivery_is_fenced_from_previous_attempt() {
        let ledger = DeliveryLedger::open("sqlite::memory:").await.unwrap();
        let Admission::Held(first) = ledger.admit("event").await.unwrap() else {
            panic!("first claim");
        };
        ledger.release("event", &first).await.unwrap();
        let Admission::Held(second) = ledger.admit("event").await.unwrap() else {
            panic!("second claim");
        };
        assert_ne!(first, second);
        assert!(ledger.complete("event", &first, "bad").await.is_err());
        ledger.complete("event", &second, "good").await.unwrap();
    }

    #[tokio::test]
    async fn claim_secret_survives_retry_and_is_bound_to_session() {
        let ledger = DeliveryLedger::open("sqlite::memory:").await.unwrap();
        let first = ledger.prepare_claim("task", "session-1").await.unwrap();
        let retry = ledger.prepare_claim("task", "session-1").await.unwrap();
        assert_eq!(first.token, retry.token);
        assert_eq!(first.token.len(), 43);
        assert!(!format!("{first:?}").contains(&first.token));
        assert!(ledger.claim("task", "session-2").await.is_err());
        ledger.drop_claim("task", "session-1").await.unwrap();
        let next = ledger.prepare_claim("task", "session-2").await.unwrap();
        assert_ne!(first.token, next.token);
    }

    #[tokio::test]
    async fn operation_key_cannot_change_reply_meaning() {
        let ledger = DeliveryLedger::open("sqlite::memory:").await.unwrap();
        ledger.enqueue_reply("key", "root", "proof").await.unwrap();
        ledger.enqueue_reply("key", "root", "proof").await.unwrap();
        assert!(
            ledger
                .enqueue_reply("key", "root", "different")
                .await
                .is_err()
        );
        assert!(
            ledger
                .enqueue_reply("key", "another", "proof")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn waiter_relay_delivers_once_and_disposed_waits_do_not_block_threads() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{method, path},
        };
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/workflow/capability"))
            .respond_with(ResponseTemplate::new(202))
            .expect(1)
            .mount(&server)
            .await;
        let ledger = DeliveryLedger::open("sqlite::memory:").await.unwrap();
        ledger
            .register_wait(
                "wait-1",
                "thread",
                &format!("{}/workflow/capability", server.uri()),
            )
            .await
            .unwrap();
        ledger.wake_waiters("thread").await.unwrap();
        ledger.wake_waiters("thread").await.unwrap();
        ledger
            .register_wait("wait-2", "thread", &format!("{}/gone", server.uri()))
            .await
            .unwrap();
        ledger.finish_wait("wait-2").await.unwrap();
        ledger.wake_waiters("thread").await.unwrap();
    }

    #[tokio::test]
    async fn failed_reply_preserves_thread_order_without_blocking_other_threads() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{body_json, method, path},
        };
        let server = MockServer::start().await;
        let client = crate::BoardClient::new(
            &server.uri(),
            std::sync::Arc::new(|| Box::pin(async { Ok("test".into()) })),
        )
        .unwrap();
        let ledger = DeliveryLedger::open("sqlite::memory:").await.unwrap();
        ledger
            .enqueue_reply("first", "blocked", "first reply")
            .await
            .unwrap();
        ledger
            .enqueue_reply("second", "blocked", "second reply")
            .await
            .unwrap();
        ledger
            .enqueue_reply("independent", "healthy", "independent reply")
            .await
            .unwrap();
        ledger
            .enqueue_reply("healthy-next", "healthy", "next reply")
            .await
            .unwrap();
        Mock::given(method("POST"))
            .and(path("/messages"))
            .and(body_json(
                serde_json::json!({"re":"blocked","text":"first reply","id":"first"}),
            ))
            .respond_with(
                ResponseTemplate::new(403)
                    .set_body_json(serde_json::json!({"error":{"code":"forbidden"}})),
            )
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/messages"))
            .and(body_json(
                serde_json::json!({"re":"blocked","text":"second reply","id":"second"}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id":"2"})))
            .expect(0)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/messages"))
            .and(body_json(
                serde_json::json!({"re":"healthy","text":"independent reply","id":"independent"}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id":"3"})))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/messages"))
            .and(body_json(
                serde_json::json!({"re":"healthy","text":"next reply","id":"healthy-next"}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id":"4"})))
            .expect(1)
            .mount(&server)
            .await;
        assert!(
            ledger.flush(&client).await.is_err(),
            "failed reply stays reportable"
        );
        let pending: Vec<String> =
            sqlx::query_scalar("SELECT id FROM engage_outbox WHERE done=0 ORDER BY rowid")
                .fetch_all(&ledger.pool)
                .await
                .unwrap();
        assert_eq!(
            pending,
            ["first", "second"],
            "independent thread must progress"
        );
    }

    #[tokio::test]
    async fn historical_cached_operations_are_scrubbed_on_replay() {
        let ledger = DeliveryLedger::open("sqlite::memory:").await.unwrap();
        ledger.initialize().await.unwrap();
        sqlx::query("INSERT INTO engage_operations(id,result) VALUES (?,?)")
            .bind("old-renew")
            .bind(
                serde_json::json!({"until":"future","claim":{"token":"legacy-secret","epoch":1}})
                    .to_string(),
            )
            .execute(&ledger.pool)
            .await
            .unwrap();
        let replay = ledger.operation("old-renew").await.unwrap().unwrap();
        assert!(
            replay.get("claim").is_none(),
            "cached task capabilities must not reach model history"
        );
        let stored: String =
            sqlx::query_scalar("SELECT result FROM engage_operations WHERE id='old-renew'")
                .fetch_one(&ledger.pool)
                .await
                .unwrap();
        assert!(
            !stored.contains("legacy-secret"),
            "scrub historical storage as it is replayed"
        );
    }

    #[tokio::test]
    async fn outbox_retries_same_logical_post_after_transport_recovery() {
        use wiremock::{
            Mock, MockServer, ResponseTemplate,
            matchers::{body_json, method, path},
        };
        let server = MockServer::start().await;
        let client = crate::BoardClient::new(
            &server.uri(),
            std::sync::Arc::new(|| Box::pin(async { Ok("test".into()) })),
        )
        .unwrap();
        let ledger = DeliveryLedger::open("sqlite::memory:").await.unwrap();
        ledger
            .enqueue_reply("stable", "root", "proof")
            .await
            .unwrap();
        assert!(ledger.flush(&client).await.is_err());
        Mock::given(method("POST"))
            .and(path("/messages"))
            .and(body_json(
                serde_json::json!({"re":"root","text":"proof","id":"stable"}),
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id":"42"})))
            .expect(1)
            .mount(&server)
            .await;
        assert_eq!(ledger.flush(&client).await.unwrap(), 1);
        assert_eq!(ledger.flush(&client).await.unwrap(), 0);
    }
}
