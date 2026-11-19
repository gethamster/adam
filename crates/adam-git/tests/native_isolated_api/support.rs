//! Forwarding instrumentation around the actual Docker provider; no credential capability is faked.
use adam_context::sandbox_access::SandboxAccess;
use adam_definitions::sandbox::*;
use adam_definitions::skill::SkillHandle;
use adam_definitions::{BoxError, BoxFuture};
use bytes::Bytes;
use futures::stream::BoxStream;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

#[derive(Default)]
pub struct Counts {
    pub gets: AtomicUsize,
    pub opens: AtomicUsize,
    pub installs: AtomicUsize,
    pub commands: AtomicUsize,
    pub closes: AtomicUsize,
    pub fail_close: AtomicBool,
}
pub struct Access {
    pub handle: Arc<dyn SandboxBackendHandle>,
    pub counts: Arc<Counts>,
}
impl SandboxAccess for Access {
    fn capture_state(&self) -> BoxFuture<'_, Result<SandboxBackendSessionState, BoxError>> {
        self.handle.capture_state()
    }
    fn get(&self) -> BoxFuture<'_, Result<Option<Arc<dyn SandboxSession>>, BoxError>> {
        self.counts.gets.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(Some(Arc::new(Tracked {
                inner: self.handle.session(),
                counts: self.counts.clone(),
            }) as Arc<dyn SandboxSession>))
        })
    }
    fn delete(&self, o: SandboxDeleteOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        self.handle.delete(o)
    }
    fn stop(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.handle.stop()
    }
    fn skill_handle(&self, _: &str) -> Box<dyn SkillHandle> {
        panic!("API qualification uses no skills")
    }
}
struct Tracked {
    inner: Arc<dyn SandboxSession>,
    counts: Arc<Counts>,
}
struct Handle {
    inner: Box<dyn SandboxCredentialCommandSession>,
    counts: Arc<Counts>,
}
impl SandboxCredentialCommandSession for Handle {
    fn parent_scope_id(&self) -> &str {
        self.inner.parent_scope_id()
    }
    fn control_path(&self) -> &str {
        self.inner.control_path()
    }
    fn session(&self) -> Arc<dyn SandboxSession> {
        Arc::new(Tracked {
            inner: self.inner.session(),
            counts: self.counts.clone(),
        })
    }
    fn acquire_workspace_mutation_lease(
        &self,
    ) -> BoxFuture<'_, Result<Option<Box<dyn SandboxWorkspaceMutationLease>>, BoxError>> {
        self.inner.acquire_workspace_mutation_lease()
    }
    fn close(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        self.counts.closes.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            if self.counts.fail_close.swap(false, Ordering::SeqCst) {
                Err("injected exact-close failure".into())
            } else {
                self.inner.close().await
            }
        })
    }
}
impl SandboxSession for Tracked {
    fn id(&self) -> &str {
        self.inner.id()
    }
    fn resolve_path(&self, p: &str) -> String {
        self.inner.resolve_path(p)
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
        self.counts.opens.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(self
                .inner
                .open_credential_command_session()
                .await?
                .map(|inner| {
                    Box::new(Handle {
                        inner,
                        counts: self.counts.clone(),
                    }) as Box<dyn SandboxCredentialCommandSession>
                }))
        })
    }
    fn install_credential_overlay(
        &self,
        o: SandboxCredentialOverlay,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.counts.installs.fetch_add(1, Ordering::SeqCst);
        self.inner.install_credential_overlay(o)
    }
    fn remove_credential_overlay(
        &self,
        o: String,
        l: String,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.remove_credential_overlay(o, l)
    }
    fn run(&self, o: SandboxRunOptions) -> BoxFuture<'_, Result<SandboxCommandResult, BoxError>> {
        let fetch = o.cmd == "/usr/bin/python3"
            && o.args.first().is_some_and(|value| value == "-I")
            && o.args.get(1).is_some_and(|value| value == "-c")
            && o.stdin
                .as_ref()
                .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(bytes).ok())
                .is_some_and(|value| value["action"] == "fetch");
        if fetch
            || o.cmd == "/usr/bin/gh"
            || (o.cmd == "/usr/bin/git" && o.args.first().is_some_and(|arg| arg == "ls-remote"))
        {
            use base64::Engine as _;
            let encoded = base64::engine::general_purpose::STANDARD
                .encode(format!("x-access-token:{}", super::TOKEN));
            for secret in [super::TOKEN, encoded.as_str()] {
                assert!(!o.env.values().any(|value| value.contains(secret)));
                assert!(!o.stdin.as_ref().is_some_and(|bytes| {
                    bytes
                        .windows(secret.len())
                        .any(|window| window == secret.as_bytes())
                }));
            }
            assert_ne!(o.cwd.as_deref(), Some("/workspace"));
            if o.cmd == "/usr/bin/git" {
                assert!(o.env["GIT_EXEC_PATH"].starts_with('/'));
                assert_eq!(o.env["GIT_OPTIONAL_LOCKS"], "0");
            }
            self.counts.commands.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.run(o)
    }
    fn spawn(
        &self,
        o: SandboxSpawnOptions,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxProcess>, BoxError>> {
        self.inner.spawn(o)
    }
    fn read_file(
        &self,
        p: &str,
    ) -> BoxFuture<'_, Result<Option<BoxStream<'static, Result<Bytes, BoxError>>>, BoxError>> {
        self.inner.read_file(p)
    }
    fn read_binary_file(&self, p: &str) -> BoxFuture<'_, Result<Option<Bytes>, BoxError>> {
        self.inner.read_binary_file(p)
    }
    fn read_text_file(
        &self,
        o: SandboxReadTextFileOptions,
    ) -> BoxFuture<'_, Result<Option<String>, BoxError>> {
        self.inner.read_text_file(o)
    }
    fn write_file(
        &self,
        p: &str,
        d: BoxStream<'static, Result<Bytes, BoxError>>,
    ) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.write_file(p, d)
    }
    fn write_binary_file(&self, p: &str, d: Bytes) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.write_binary_file(p, d)
    }
    fn write_text_file(&self, p: &str, t: String) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.write_text_file(p, t)
    }
    fn remove_path(&self, o: SandboxRemovePathOptions) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.remove_path(o)
    }
    fn set_network_policy(&self, p: SandboxNetworkPolicy) -> BoxFuture<'_, Result<(), BoxError>> {
        self.inner.set_network_policy(p)
    }
}
