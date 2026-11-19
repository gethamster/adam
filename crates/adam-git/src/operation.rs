//! Exact live resources for recovery; the framework's private journal owns admission authority.
use std::collections::HashMap;
use std::sync::{
    Arc, LazyLock,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use adam_definitions::{
    BoxError,
    context::CancelToken,
    sandbox::{SandboxCredentialCommandSession, SandboxRemovePathOptions, SandboxRunOptions},
    tool::ToolCompletionLease,
};
use parking_lot::Mutex;
use serde::Serialize;
use uuid::Uuid;

use crate::credential_boundary::cleanup_error;

#[cfg(test)]
#[path = "operation_tests.rs"]
mod tests;

static SDK_GENERATION: LazyLock<String> = LazyLock::new(|| Uuid::new_v4().to_string());
static OPERATIONS: LazyLock<Mutex<HashMap<String, Arc<Operation>>>> =
    LazyLock::new(Default::default);

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ResourceIdentity {
    session_id: String,
    tool: String,
    parent_sandbox_id: String,
    command_sandbox_id: String,
    sdk_generation: String,
    operation_id: String,
}

pub(crate) struct Operation {
    identity: ResourceIdentity,
    pub handle: Arc<dyn SandboxCredentialCommandSession>,
    completion: Arc<dyn ToolCompletionLease>,
    abort: CancelToken,
    cwd: Mutex<Option<String>>,
    signed: Mutex<Option<Arc<crate::signed_transaction::SignedTransaction>>>,
    fetch: Mutex<Option<Arc<crate::fetch_transaction::FetchTransaction>>>,
    pull: Mutex<Option<Arc<crate::pull_transaction::PullTransaction>>>,
    close_gate: tokio::sync::Mutex<()>,
    attempted_close: AtomicBool,
    recovery_needed: AtomicBool,
    acknowledged: AtomicBool,
}

impl Operation {
    pub fn register(
        handle: Arc<dyn SandboxCredentialCommandSession>,
        completion: Arc<dyn ToolCompletionLease>,
        session_id: &str,
        tool: &str,
        abort: CancelToken,
    ) -> Result<(Arc<Self>, OperationGuard), BoxError> {
        let operation = Arc::new(Self {
            identity: ResourceIdentity {
                session_id: session_id.into(),
                tool: tool.into(),
                parent_sandbox_id: handle.parent_scope_id().into(),
                command_sandbox_id: handle.session().id().into(),
                sdk_generation: SDK_GENERATION.clone(),
                operation_id: completion.id().into(),
            },
            handle,
            completion,
            abort,
            cwd: Mutex::new(None),
            signed: Mutex::new(None),
            fetch: Mutex::new(None),
            pull: Mutex::new(None),
            close_gate: Default::default(),
            attempted_close: AtomicBool::new(false),
            recovery_needed: AtomicBool::new(false),
            acknowledged: AtomicBool::new(false),
        });
        let mut operations = OPERATIONS.lock();
        if operations.contains_key(operation.completion.id()) {
            return Err(cleanup_error());
        }
        operations.insert(operation.completion.id().into(), operation.clone());
        Ok((operation.clone(), OperationGuard(operation)))
    }

    pub fn set_directory(&self, cwd: String) {
        *self.cwd.lock() = Some(cwd);
    }

    pub fn set_signed(
        &self,
        transaction: Arc<crate::signed_transaction::SignedTransaction>,
    ) -> Result<(), BoxError> {
        let mut signed = self.signed.lock();
        if signed.is_some() || self.fetch.lock().is_some() || self.pull.lock().is_some() {
            return Err(cleanup_error());
        }
        *signed = Some(transaction);
        Ok(())
    }

    pub fn set_fetch(
        &self,
        transaction: Arc<crate::fetch_transaction::FetchTransaction>,
    ) -> Result<(), BoxError> {
        let signed = self.signed.lock();
        let mut fetch = self.fetch.lock();
        if signed.is_some() || fetch.is_some() || self.pull.lock().is_some() {
            return Err(cleanup_error());
        }
        *fetch = Some(transaction);
        Ok(())
    }

    pub fn set_pull(
        &self,
        transaction: Arc<crate::pull_transaction::PullTransaction>,
    ) -> Result<(), BoxError> {
        let signed = self.signed.lock();
        let fetch = self.fetch.lock();
        let mut pull = self.pull.lock();
        if signed.is_some() || fetch.is_some() || pull.is_some() {
            return Err(cleanup_error());
        }
        *pull = Some(transaction);
        Ok(())
    }

    /// Resource metadata is private and fsynced before any selected credential can be leased.
    /// It contains no credential or proxy placeholder and is never an admission decision.
    pub async fn record_resource(&self) -> Result<(), BoxError> {
        let data = serde_json::to_vec(&self.identity)?;
        if data.len() > 16_384 {
            return Err("GitHub operation identity exceeds its size limit.".into());
        }
        let path = format!(
            "{}/operation-{}.json",
            self.handle.control_path(),
            Uuid::new_v4()
        );
        let result = self
            .handle
            .session()
            .run(SandboxRunOptions {
                cmd: "/usr/bin/python3".into(),
                args: vec!["-I".into(), "-c".into(), WRITE_MARKER.into(), path],
                stdin: Some(data.into()),
                timeout_ms: Some(5_000),
                abort: Some(self.abort.clone()),
                ..Default::default()
            })
            .await
            .map_err(|_| "Could not persist private GitHub operation metadata.")?;
        if result.exit_code != 0 {
            return Err("Could not persist private GitHub operation metadata.".into());
        }
        Ok(())
    }

    // Live command cleanup has real deadlines; it does not run inside durable workflow replay.
    #[allow(clippy::disallowed_methods)]
    pub async fn close(self: Arc<Self>) -> Result<(), BoxError> {
        tokio::spawn(async move { self.close_owned().await })
            .await
            .map_err(|_| cleanup_error())?
    }

    #[allow(clippy::disallowed_methods)]
    async fn close_owned(&self) -> Result<(), BoxError> {
        let _guard = tokio::time::timeout(Duration::from_secs(2), self.close_gate.lock())
            .await
            .map_err(|_| cleanup_error())?;
        if self.acknowledged.load(Ordering::SeqCst) {
            return Ok(());
        }
        self.attempted_close.store(true, Ordering::SeqCst);
        self.recovery_needed.store(true, Ordering::SeqCst);
        let signed = self.signed.lock().clone();
        if let Some(transaction) = signed
            && !matches!(
                tokio::time::timeout(Duration::from_secs(10), transaction.reconcile()).await,
                Ok(Ok(()))
            )
        {
            return Err(cleanup_error());
        }
        let fetch = self.fetch.lock().clone();
        if let Some(transaction) = fetch
            && !matches!(
                tokio::time::timeout(Duration::from_secs(10), transaction.reconcile()).await,
                Ok(Ok(()))
            )
        {
            return Err(cleanup_error());
        }
        let pull = self.pull.lock().clone();
        if let Some(transaction) = pull
            && !matches!(
                tokio::time::timeout(Duration::from_secs(10), transaction.reconcile()).await,
                Ok(Ok(()))
            )
        {
            return Err(cleanup_error());
        }
        let cwd = self.cwd.lock().clone();
        if let Some(path) = cwd {
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                self.handle.session().remove_path(SandboxRemovePathOptions {
                    path,
                    force: true,
                    recursive: true,
                    ..Default::default()
                }),
            )
            .await;
        }
        if !matches!(
            tokio::time::timeout(Duration::from_secs(35), self.handle.close()).await,
            Ok(Ok(()))
        ) {
            return Err(cleanup_error());
        }
        if !matches!(
            tokio::time::timeout(Duration::from_secs(5), self.completion.acknowledge()).await,
            Ok(Ok(()))
        ) {
            return Err(cleanup_error());
        }
        self.acknowledged.store(true, Ordering::SeqCst);
        self.recovery_needed.store(false, Ordering::SeqCst);
        let mut operations = OPERATIONS.lock();
        if operations
            .get(self.completion.id())
            .is_some_and(|owned| std::ptr::eq(owned.as_ref(), self))
        {
            operations.remove(self.completion.id());
        }
        Ok(())
    }
}

pub(crate) struct OperationGuard(Arc<Operation>);
impl Drop for OperationGuard {
    fn drop(&mut self) {
        if self.0.acknowledged.load(Ordering::SeqCst)
            || self.0.attempted_close.load(Ordering::SeqCst)
        {
            return;
        }
        self.0.recovery_needed.store(true, Ordering::SeqCst);
        let operation = self.0.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = operation.close_owned().await;
            });
        }
        // A missing runtime never clears durable pending state. A future guard must reconcile it.
    }
}

pub(crate) async fn recover_session(session_id: &str) -> Result<(), BoxError> {
    let operations: Vec<_> = OPERATIONS
        .lock()
        .values()
        .filter(|operation| operation.identity.session_id == session_id)
        .cloned()
        .collect();
    let results = futures::future::join_all(operations.into_iter().map(|operation| async move {
        // Cancellation alone does not transfer ownership: the retained actor may still be
        // installing a lease. Only its completed/failed cleanup (or its guard's drop) can
        // hand the exact resource to recovery; otherwise fail admission and let it settle.
        if !operation.recovery_needed.load(Ordering::SeqCst) {
            return Err(cleanup_error());
        }
        operation.close().await
    }))
    .await;
    for result in results {
        result?;
    }
    // Empty live state is not evidence: the unconditional framework journal gate follows hooks.
    Ok(())
}

const WRITE_MARKER: &str = r#"import os,sys
data=sys.stdin.buffer.read(16385)
if len(data)>16384: raise SystemExit(71)
path=sys.argv[1]
fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
with os.fdopen(fd,'wb') as out:
    out.write(data)
    out.flush()
    os.fsync(out.fileno())
directory=os.open(os.path.dirname(path),os.O_RDONLY|os.O_DIRECTORY)
try: os.fsync(directory)
finally: os.close(directory)
"#;
