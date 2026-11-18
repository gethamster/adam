//! Native live ownership for channel checkout; the private journal alone owns admission.
use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc, LazyLock,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use adam_definitions::channel::{ChannelCompletionLease, ChannelEventCompletion};
use adam_definitions::context::CancelToken;
use adam_definitions::sandbox::{
    SandboxCredentialCommandSession, SandboxRemovePathOptions, SandboxWorkspaceMutationLease,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use super::private::{PrivateCheckout, TreeManifest};
use super::{BoxError, checkout_boundary_error};

#[cfg(test)]
#[path = "checkout_operation_tests.rs"]
mod tests;

static OPERATIONS: LazyLock<Mutex<HashMap<String, Arc<CheckoutOperation>>>> =
    LazyLock::new(Default::default);
static OWNED: LazyLock<Mutex<HashMap<Owner, Arc<OwnedCheckout>>>> = LazyLock::new(Default::default);
const MAX_OWNERS: usize = 64;
static RESERVED: LazyLock<Mutex<HashSet<SourceOwner>>> = LazyLock::new(Default::default);
static SLOTS: LazyLock<Arc<tokio::sync::Semaphore>> =
    LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(32)));

#[derive(Clone, Hash, PartialEq, Eq)]
struct Owner {
    source: String,
    session: String,
    parent: String,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct SourceOwner {
    source: String,
    session: String,
}
impl SourceOwner {
    fn matches(&self, owner: &Owner) -> bool {
        self.source == owner.source && self.session == owner.session
    }
}

pub(super) struct Reservation {
    owner: SourceOwner,
    previous: Option<(String, Arc<OwnedCheckout>)>,
    _source: Arc<dyn ChannelEventCompletion>,
    _slot: tokio::sync::OwnedSemaphorePermit,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        RESERVED.lock().remove(&self.owner);
    }
}

/// Keeping the exact lease Arc keeps its sealed native source/bundle owner alive. The partition
/// string or a protected target.json alone must never reconstruct this prior-checkout authority.
pub(super) struct OwnedCheckout {
    pub staging: Arc<PrivateCheckout>,
    pub manifest: TreeManifest,
    _owner: Arc<dyn ChannelCompletionLease>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ResourceIdentity {
    operation_id: String,
    source: String,
    session: String,
    parent: String,
    worker: String,
}

pub(super) struct CheckoutTransaction {
    pub staging: Arc<PrivateCheckout>,
    pub manifest: TreeManifest,
    pub previous: Option<Arc<OwnedCheckout>>,
    pub target_untouched: AtomicBool,
}

enum HandleState {
    Unopened,
    Opening,
    Unsupported,
    Open(Arc<dyn SandboxCredentialCommandSession>),
}

pub(super) struct CheckoutOperation {
    session: String,
    completion: Arc<dyn ChannelCompletionLease>,
    abort: CancelToken,
    handle: Mutex<HandleState>,
    mutation: Mutex<Option<Arc<dyn SandboxWorkspaceMutationLease>>>,
    directory: Mutex<Option<String>>,
    transaction: Mutex<Option<Arc<CheckoutTransaction>>>,
    close_gate: tokio::sync::Mutex<()>,
    recovery_needed: AtomicBool,
    transaction_settled: AtomicBool,
    mutation_released: AtomicBool,
    worker_closed: AtomicBool,
    directories_removed: AtomicBool,
    acknowledged: AtomicBool,
    reservation: Reservation,
}

impl CheckoutOperation {
    /// Reserve bounded native capacity before journal begin or resource effects.
    pub fn reserve(
        source: Arc<dyn ChannelEventCompletion>,
        session: &str,
    ) -> Result<Reservation, BoxError> {
        let slot = SLOTS
            .clone()
            .try_acquire_owned()
            .map_err(|_| checkout_boundary_error())?;
        let owner = SourceOwner {
            source: source.owner_id().into(),
            session: session.into(),
        };
        let mut reserved = RESERVED.lock();
        let owned = OWNED.lock();
        let new_owners = reserved
            .iter()
            .filter(|key| !owned.keys().any(|owner| key.matches(owner)))
            .count();
        let mut previous = owned.iter().filter(|(key, _)| owner.matches(key));
        let prior = previous
            .next()
            .map(|(key, value)| (key.parent.clone(), value.clone()));
        if previous.next().is_some()
            || reserved.contains(&owner)
            || (prior.is_none() && owned.len() + new_owners >= MAX_OWNERS)
        {
            return Err(checkout_boundary_error());
        }
        reserved.insert(owner.clone());
        Ok(Reservation {
            owner,
            previous: prior,
            _source: source,
            _slot: slot,
        })
    }

    pub fn register(
        completion: Arc<dyn ChannelCompletionLease>,
        reservation: Reservation,
    ) -> Result<Arc<Self>, BoxError> {
        if completion.owner_id() != reservation.owner.source {
            return Err(checkout_boundary_error());
        }
        let operation = Arc::new(Self {
            session: reservation.owner.session.clone(),
            completion,
            abort: CancelToken::new(),
            handle: Mutex::new(HandleState::Unopened),
            mutation: Mutex::new(None),
            directory: Mutex::new(None),
            transaction: Mutex::new(None),
            close_gate: Default::default(),
            recovery_needed: AtomicBool::new(false),
            transaction_settled: AtomicBool::new(false),
            mutation_released: AtomicBool::new(false),
            worker_closed: AtomicBool::new(false),
            directories_removed: AtomicBool::new(false),
            acknowledged: AtomicBool::new(false),
            reservation,
        });
        let mut entries = OPERATIONS.lock();
        if entries.contains_key(operation.completion.id()) {
            return Err(checkout_boundary_error());
        }
        entries.insert(operation.completion.id().into(), operation.clone());
        Ok(operation)
    }

    pub async fn open(
        &self,
        source: &dyn adam_definitions::sandbox::SandboxSession,
    ) -> Result<Arc<dyn SandboxCredentialCommandSession>, BoxError> {
        {
            let mut state = self.handle.lock();
            if !matches!(*state, HandleState::Unopened) {
                return Err(checkout_boundary_error());
            }
            *state = HandleState::Opening;
        }
        match source.open_credential_command_session().await {
            Ok(Some(handle)) => {
                let handle = Arc::from(handle);
                *self.handle.lock() = HandleState::Open(Arc::clone(&handle));
                if self
                    .reservation
                    .previous
                    .as_ref()
                    .is_some_and(|(parent, _)| parent != handle.parent_scope_id())
                {
                    return Err(checkout_boundary_error());
                }
                Ok(handle)
            }
            Ok(None) => {
                *self.handle.lock() = HandleState::Unsupported;
                Err(checkout_boundary_error())
            }
            // An unknown creation outcome is never an ordinary completion or positive close.
            Err(_) => Err(checkout_boundary_error()),
        }
    }

    pub fn set_directory(&self, path: String) {
        *self.directory.lock() = Some(path);
    }

    pub fn previous(
        &self,
        handle: &dyn SandboxCredentialCommandSession,
    ) -> Option<Arc<OwnedCheckout>> {
        self.reservation
            .previous
            .as_ref()
            .filter(|(parent, _)| parent == handle.parent_scope_id())
            .map(|(_, owned)| owned.clone())
    }

    /// Called only after credentials are revoked, immediately after positive quiescence and
    /// before starting the first apply process. Registry ownership prevents Drop auto-resume.
    pub fn set_transaction(
        &self,
        mutation: Arc<dyn SandboxWorkspaceMutationLease>,
        transaction: Arc<CheckoutTransaction>,
    ) -> Result<(), BoxError> {
        if self.transaction.lock().is_some() || self.mutation.lock().is_some() {
            return Err(checkout_boundary_error());
        }
        *self.mutation.lock() = Some(mutation);
        *self.transaction.lock() = Some(transaction);
        Ok(())
    }

    fn owner(&self, handle: &dyn SandboxCredentialCommandSession) -> Owner {
        Owner {
            source: self.completion.owner_id().into(),
            session: self.session.clone(),
            parent: handle.parent_scope_id().into(),
        }
    }

    fn identity(&self, handle: &dyn SandboxCredentialCommandSession) -> ResourceIdentity {
        ResourceIdentity {
            operation_id: self.completion.id().into(),
            source: self.completion.owner_id().into(),
            session: self.session.clone(),
            parent: handle.parent_scope_id().into(),
            worker: handle.session().id().into(),
        }
    }

    pub fn transaction_request(
        &self,
        handle: &dyn SandboxCredentialCommandSession,
        action: &str,
        transaction: &CheckoutTransaction,
    ) -> Result<serde_json::Value, BoxError> {
        Ok(serde_json::json!({
            "action":action, "root":transaction.staging.root, "workspace":"/workspace",
            "previousRoot":transaction.previous.as_ref().map(|previous| &previous.staging.root),
            "target":transaction.manifest,
            "previous":transaction.previous.as_ref().map(|previous| &previous.manifest),
            "owner":self.identity(handle),
        }))
    }

    /// The retained actor must hand ownership to recovery only after it stops issuing effects.
    pub fn hand_to_recovery(&self) {
        self.recovery_needed.store(true, Ordering::SeqCst);
    }

    pub fn abort(&self) -> &CancelToken {
        &self.abort
    }

    pub fn ensure_active(&self) -> Result<(), BoxError> {
        if self.abort.is_cancelled() {
            Err(checkout_boundary_error())
        } else {
            Ok(())
        }
    }

    #[cfg(test)]
    pub fn is_acknowledged(&self) -> bool {
        self.acknowledged.load(Ordering::SeqCst)
    }

    #[allow(clippy::disallowed_methods)]
    pub async fn close(self: Arc<Self>) -> Result<(), BoxError> {
        tokio::spawn(async move { self.close_owned().await })
            .await
            .map_err(|_| checkout_boundary_error())?
    }

    #[allow(clippy::disallowed_methods)]
    async fn close_owned(&self) -> Result<(), BoxError> {
        let _gate = tokio::time::timeout(Duration::from_secs(2), self.close_gate.lock())
            .await
            .map_err(|_| checkout_boundary_error())?;
        if self.acknowledged.load(Ordering::SeqCst) {
            return Ok(());
        }
        if !self.recovery_needed.load(Ordering::SeqCst) {
            return Err(checkout_boundary_error());
        }
        let handle = {
            let state = self.handle.lock();
            match &*state {
                HandleState::Opening => return Err(checkout_boundary_error()),
                HandleState::Open(handle) => Some(handle.clone()),
                HandleState::Unopened | HandleState::Unsupported => None,
            }
        };
        if let Some(handle) = handle {
            let transaction = self.transaction.lock().clone();
            if let Some(transaction) =
                transaction.filter(|_| !self.transaction_settled.load(Ordering::SeqCst))
            {
                if transaction.target_untouched.load(Ordering::SeqCst) {
                    self.transaction_settled.store(true, Ordering::SeqCst);
                } else {
                    let request =
                        self.transaction_request(handle.as_ref(), "repair", &transaction)?;
                    let result = tokio::time::timeout(
                        Duration::from_secs(15),
                        handle
                            .session()
                            .run(transaction.staging.transaction_options(request)?),
                    )
                    .await;
                    let output = match result {
                        Ok(Ok(output)) if output.exit_code == 0 && output.stdout.len() <= 1024 => {
                            output.stdout
                        }
                        _ => return Err(checkout_boundary_error()),
                    };
                    let settled: Settled =
                        serde_json::from_str(&output).map_err(|_| checkout_boundary_error())?;
                    match settled {
                        Settled::Committed { sha } if sha == transaction.manifest.sha => {
                            OWNED.lock().insert(
                                self.owner(handle.as_ref()),
                                Arc::new(OwnedCheckout {
                                    staging: transaction.staging.clone(),
                                    manifest: transaction.manifest.clone(),
                                    _owner: self.completion.clone(),
                                }),
                            );
                        }
                        Settled::RolledBack => {}
                        _ => return Err(checkout_boundary_error()),
                    }
                    self.transaction_settled.store(true, Ordering::SeqCst);
                }
            }
            let mutation = self.mutation.lock().clone();
            if let Some(mutation) =
                mutation.filter(|_| !self.mutation_released.load(Ordering::SeqCst))
            {
                confirmed(Duration::from_secs(10), mutation.close()).await?;
                self.mutation_released.store(true, Ordering::SeqCst);
            }
            if !self.directories_removed.load(Ordering::SeqCst) {
                let retained = OWNED
                    .lock()
                    .get(&self.owner(handle.as_ref()))
                    .map(|owned| owned.staging.root.clone());
                let mut paths: Vec<_> = self.directory.lock().clone().into_iter().collect();
                if let Some(previous) = self
                    .transaction
                    .lock()
                    .as_ref()
                    .and_then(|transaction| transaction.previous.as_ref())
                {
                    paths.push(previous.staging.root.clone());
                }
                paths.sort();
                paths.dedup();
                let cleanup = async {
                    for path in paths
                        .into_iter()
                        .filter(|path| Some(path) != retained.as_ref())
                    {
                        handle
                            .session()
                            .remove_path(SandboxRemovePathOptions {
                                path,
                                force: true,
                                recursive: true,
                                ..Default::default()
                            })
                            .await?;
                    }
                    Ok(())
                };
                confirmed(Duration::from_secs(2), cleanup).await?;
                self.directories_removed.store(true, Ordering::SeqCst);
            }
            if !self.worker_closed.load(Ordering::SeqCst) {
                confirmed(Duration::from_secs(25), handle.close()).await?;
                self.worker_closed.store(true, Ordering::SeqCst);
            }
        }
        confirmed(Duration::from_secs(5), self.completion.acknowledge()).await?;
        self.acknowledged.store(true, Ordering::SeqCst);
        let mut entries = OPERATIONS.lock();
        if entries
            .get(self.completion.id())
            .is_some_and(|entry| std::ptr::eq(entry.as_ref(), self))
        {
            entries.remove(self.completion.id());
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(tag = "state", deny_unknown_fields)]
enum Settled {
    #[serde(rename = "committed")]
    Committed { sha: String },
    #[serde(rename = "rolledBack")]
    RolledBack,
}

#[allow(clippy::disallowed_methods)]
async fn confirmed<F: std::future::Future<Output = Result<(), BoxError>>>(
    timeout: Duration,
    future: F,
) -> Result<(), BoxError> {
    match tokio::time::timeout(timeout, future).await {
        Ok(Ok(())) => Ok(()),
        _ => Err(checkout_boundary_error()),
    }
}

pub(crate) async fn recover_session(session: &str) -> Result<(), BoxError> {
    let operations: Vec<_> = OPERATIONS
        .lock()
        .values()
        .filter(|operation| operation.session == session)
        .cloned()
        .collect();
    for operation in operations {
        operation.close().await?;
    }
    Ok(())
}

/// Terminal lifecycle revokes completed native manifest authority. Pending resources remain
/// retained; the existing source lifecycle owns eventual private control-volume deletion.
pub(crate) fn retire_session(session: &str) {
    let operations = OPERATIONS.lock();
    if operations
        .values()
        .any(|operation| operation.session == session)
    {
        return;
    }
    OWNED.lock().retain(|owner, _| owner.session != session);
}
