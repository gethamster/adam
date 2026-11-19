//! Native test observation only: forward actual provider authority without widening it.
use super::Counts;
use adam_definitions::sandbox::*;
use adam_definitions::{BoxError, BoxFuture, BoxStream};
use bytes::Bytes;
use std::sync::{Arc, atomic::Ordering};

pub(super) struct Backend {
    pub inner: Arc<dyn SandboxBackend>,
    pub state: Arc<Counts>,
}
impl SandboxBackend for Backend {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn create(
        &self,
        input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        Box::pin(async move {
            Ok(Box::new(Handle {
                inner: self.inner.create(input).await?,
                state: self.state.clone(),
            }) as Box<dyn SandboxBackendHandle>)
        })
    }
    fn create_with_credential_restore_requirement(
        &self,
        input: SandboxBackendCreateInput,
        requirement: SandboxCredentialRestoreRequirement,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
        Box::pin(async move {
            Ok(Box::new(Handle {
                inner: self
                    .inner
                    .create_with_credential_restore_requirement(input, requirement)
                    .await?,
                state: self.state.clone(),
            }) as Box<dyn SandboxBackendHandle>)
        })
    }
    fn prewarm(
        &self,
        input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
        self.inner.prewarm(input)
    }
}
struct Handle {
    inner: Box<dyn SandboxBackendHandle>,
    state: Arc<Counts>,
}
fn session(inner: Arc<dyn SandboxSession>, state: Arc<Counts>) -> Arc<dyn SandboxSession> {
    Arc::new(Session { inner, state })
}
impl SandboxBackendHandle for Handle {
    fn session(&self) -> Arc<dyn SandboxSession> {
        session(self.inner.session(), self.state.clone())
    }
    fn use_session(
        &self,
        options: Option<serde_json::Value>,
    ) -> BoxFuture<'_, Result<Arc<dyn SandboxSession>, BoxError>> {
        Box::pin(async move {
            Ok(session(
                self.inner.use_session(options).await?,
                self.state.clone(),
            ))
        })
    }
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        self.inner.capture_state()
    }
    fn delete(&self, options: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.delete(options)
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.stop()
    }
    fn shutdown(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.shutdown()
    }
}
struct Command {
    inner: Box<dyn SandboxCredentialCommandSession>,
    state: Arc<Counts>,
}
impl SandboxCredentialCommandSession for Command {
    fn parent_scope_id(&self) -> &str {
        self.inner.parent_scope_id()
    }
    fn control_path(&self) -> &str {
        self.inner.control_path()
    }
    fn session(&self) -> Arc<dyn SandboxSession> {
        session(self.inner.session(), self.state.clone())
    }
    fn acquire_workspace_mutation_lease(
        &self,
    ) -> BoxFuture<'_, Result<Option<Box<dyn SandboxWorkspaceMutationLease>>, BoxError>> {
        self.state.mutation_attempts.fetch_add(1, Ordering::SeqCst);
        self.inner.acquire_workspace_mutation_lease()
    }
    fn close(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.inner.close().await?;
            self.state.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
}
struct Session {
    inner: Arc<dyn SandboxSession>,
    state: Arc<Counts>,
}
impl SandboxSession for Session {
    fn id(&self) -> &str {
        self.inner.id()
    }
    fn resolve_path(&self, path: &str) -> String {
        self.inner.resolve_path(path)
    }
    fn current_base_network_policy(
        &self,
    ) -> BoxFuture<'_, Result<Option<SandboxNetworkPolicy>, BoxError>> {
        self.inner.current_base_network_policy()
    }
    fn command_uid(&self) -> BoxFuture<'_, Result<Option<u32>, BoxError>> {
        self.inner.command_uid()
    }
    fn supports_conditional_header_transforms(&self) -> bool {
        self.inner.supports_conditional_header_transforms()
    }
    fn supports_ephemeral_credential_overlays(&self) -> bool {
        self.inner.supports_ephemeral_credential_overlays()
    }
    fn install_credential_overlay(
        &self,
        overlay: SandboxCredentialOverlay,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.inner.install_credential_overlay(overlay).await?;
            self.state.installs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
    fn remove_credential_overlay(
        &self,
        owner: String,
        lease: String,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async move {
            self.inner.remove_credential_overlay(owner, lease).await?;
            self.state.removals.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
    fn acquire_operation_lease(
        &self,
    ) -> BoxFuture<'_, Result<Option<Box<dyn SandboxOperationLease>>, BoxError>> {
        self.inner.acquire_operation_lease()
    }
    fn run_credential_control(
        &self,
        command: adam_definitions::sandbox::SandboxCredentialControlCommand,
        abort: Option<adam_definitions::context::CancelToken>,
    ) -> BoxFuture<'_, Result<adam_definitions::sandbox::SandboxCommandResult, BoxError>> {
        self.inner.run_credential_control(command, abort)
    }
    fn open_credential_command_session(
        &self,
    ) -> BoxFuture<'_, Result<Option<Box<dyn SandboxCredentialCommandSession>>, BoxError>> {
        Box::pin(async move {
            Ok(self
                .inner
                .open_credential_command_session()
                .await?
                .map(|inner| {
                    Box::new(Command {
                        inner,
                        state: self.state.clone(),
                    }) as Box<dyn SandboxCredentialCommandSession>
                }))
        })
    }
    fn run(
        &self,
        mut options: SandboxRunOptions,
    ) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        Box::pin(async move {
            let production_fetch = options.cmd == "/usr/bin/git"
                && options
                    .args
                    .iter()
                    .any(|arg| arg.starts_with("https://github.com/"));
            if production_fetch {
                self.state.production_fetches.fetch_add(1, Ordering::SeqCst);
                self.state.fetch_entered.notify_one();
                while self.state.hold_fetch.load(Ordering::SeqCst) {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                // Fixture-only observation; retain status codes and discard every trace byte.
                options.env.insert("GIT_TRACE_CURL".into(), "1".into());
                options
                    .env
                    .insert("GIT_TRACE_CURL_NO_DATA".into(), "1".into());
            }
            let mut output = self.inner.run(options).await?;
            if production_fetch {
                for line in output
                    .stderr
                    .lines()
                    .filter(|line| line.contains("Recv header") || line.contains("< HTTP/"))
                {
                    if let Some(offset) = line.find("HTTP/")
                        && let Some(status) = line[offset..]
                            .split_whitespace()
                            .nth(1)
                            .and_then(|status| status.parse::<u16>().ok())
                    {
                        self.state.http_statuses.lock().push(status);
                    }
                }
                output.stderr.clear();
            }
            Ok(output)
        })
    }
    fn spawn(
        &self,
        options: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        self.inner.spawn(options)
    }
    fn read_file(
        &self,
        path: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        self.inner.read_file(path)
    }
    fn read_binary_file(&self, path: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        self.inner.read_binary_file(path)
    }
    fn read_text_file(
        &self,
        options: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        self.inner.read_text_file(options)
    }
    fn write_file(
        &self,
        path: &str,
        data: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.write_file(path, data)
    }
    fn write_binary_file(&self, path: &str, data: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.write_binary_file(path, data)
    }
    fn write_text_file(&self, path: &str, data: String) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.write_text_file(path, data)
    }
    fn remove_path(
        &self,
        options: SandboxRemovePathOptions,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.remove_path(options)
    }
    fn set_network_policy(
        &self,
        policy: SandboxNetworkPolicy,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.set_network_policy(policy)
    }
}
