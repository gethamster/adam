//! eve's `TEST_SANDBOX_BACKEND` (`internal/testing/app-harness.ts`): an in-memory sandbox backend
//! so runtime tests never depend on a host container, VM or subprocess. Files live in a map;
//! commands are not supported. Deletions are counted so a test can observe them.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_definitions::sandbox::{
    InternalSandboxSession, SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle,
    SandboxBackendPrewarmInput, SandboxBackendPrewarmResult, SandboxBackendSessionState,
    SandboxDeleteOptions, SandboxNetworkPolicy, SandboxProcess, SandboxRemovePathOptions,
    SandboxSession, SandboxSpawnOptions,
};
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;
use futures::StreamExt;
use parking_lot::Mutex;

/// The backend name persisted in reconnect state.
pub const MEMORY_SANDBOX_BACKEND_NAME: &str = "adam-test-memory";

/// See the [module docs](self).
#[derive(Default)]
pub struct MemorySandboxBackend {
    deletions: Arc<AtomicUsize>,
    refused_writes: Arc<AtomicUsize>,
}

impl MemorySandboxBackend {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// How many sandboxes were deleted through this backend.
    pub fn deletions(&self) -> usize {
        self.deletions.load(Ordering::SeqCst)
    }

    /// Refuses the next `count` file writes in any sandbox of this backend.
    pub fn refuse_writes(&self, count: usize) {
        self.refused_writes.store(count, Ordering::SeqCst);
    }

    /// How many of those refusals are still to come.
    pub fn refused_writes_left(&self) -> usize {
        self.refused_writes.load(Ordering::SeqCst)
    }
}

struct MemoryFiles {
    id: String,
    files: Mutex<BTreeMap<String, Bytes>>,
    refused_writes: Arc<AtomicUsize>,
}

impl InternalSandboxSession for MemoryFiles {
    fn id(&self) -> &str {
        &self.id
    }
    fn resolve_path(&self, path: &str) -> String {
        if path.starts_with('/') {
            path.to_string()
        } else {
            format!("/workspace/{path}")
        }
    }
    fn spawn(
        &self,
        _options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        Box::pin(async { Err("the in-memory test sandbox cannot run commands".into()) })
    }
    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        let content = self.files.lock().get(path).cloned();
        Box::pin(async move {
            Ok(content.map(|bytes| futures::stream::once(async move { Ok(bytes) }).boxed()))
        })
    }
    fn write_file(
        &self,
        path: &str,
        mut data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let path = path.to_string();
        let refused = self
            .refused_writes
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        Box::pin(async move {
            if refused {
                return Err("sandbox 10.0.0.7 refused the write".into());
            }
            let mut content = Vec::new();
            while let Some(chunk) = data.next().await {
                content.extend_from_slice(&chunk?);
            }
            self.files.lock().insert(path, Bytes::from(content));
            Ok(())
        })
    }
    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        let prefix = format!("{}/", options.path.trim_end_matches('/'));
        self.files
            .lock()
            .retain(|path, _| *path != options.path && !path.starts_with(&prefix));
        Box::pin(async { Ok(()) })
    }
    fn set_network_policy(
        &self,
        _policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

struct MemoryHandle {
    session_key: String,
    session: Arc<dyn SandboxSession>,
    deletions: Arc<AtomicUsize>,
}

impl SandboxBackendHandle for MemoryHandle {
    fn session(&self) -> Arc<dyn SandboxSession> {
        self.session.clone()
    }
    fn use_session(
        &self,
        _options: Option<adam_protocol::JsonValue>,
    ) -> BoxFuture<'_, Result<Arc<dyn SandboxSession>, BoxError>> {
        let session = self.session.clone();
        Box::pin(async move { Ok(session) })
    }
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        let session_key = self.session_key.clone();
        Box::pin(async move {
            Ok(SandboxBackendSessionState {
                backend_name: MEMORY_SANDBOX_BACKEND_NAME.to_string(),
                metadata: Default::default(),
                session_key,
            })
        })
    }
    fn delete(&self, _options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        self.deletions.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(()) })
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
    fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

impl SandboxBackend for MemorySandboxBackend {
    fn name(&self) -> &str {
        MEMORY_SANDBOX_BACKEND_NAME
    }
    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        let deletions = self.deletions.clone();
        let refused_writes = self.refused_writes.clone();
        Box::pin(async move {
            let files = Arc::new(MemoryFiles {
                id: input.session_key.clone(),
                files: Mutex::new(BTreeMap::new()),
                refused_writes,
            });
            Ok(Box::new(MemoryHandle {
                session_key: input.session_key,
                session: adam_sandbox::session_builder::build_sandbox_session(files),
                deletions,
            }) as Box<dyn SandboxBackendHandle>)
        })
    }
    fn prewarm(
        &self,
        _input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        Box::pin(async { Ok(SandboxBackendPrewarmResult { reused: true }) })
    }
}
