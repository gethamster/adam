//! Two independent SDK processes use operator-owned native authority and one Git lock.
//! Abandoned lock directories are seeded explicitly; this does not prove crashed-worker reaping.
//! TLS uses fresh connections to the fixed GitHub /user endpoint with synthetic credentials;
//! the Docker provider does not support a fixture-owned upstream CA.
#![allow(clippy::disallowed_methods)]
#![cfg(unix)]

use adam_channel_github::credential_lock::with_sandbox_lease_lock;
use adam_definitions::{
    BoxError,
    context::CancelToken,
    sandbox::{
        SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle,
        SandboxBackendRuntimeContext, SandboxCredentialCommandSession, SandboxCredentialOverlay,
        SandboxDeleteOptions, SandboxNetworkPolicy, SandboxProcess, SandboxRunOptions,
        SandboxWorkspaceMutationLease,
    },
};
use adam_sandbox_docker::{DockerBackend, DockerSandboxCreateOptions, DockerSandboxPullPolicy};
use bytes::Bytes;
use futures::{FutureExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    process::{Child, Command},
    sync::{Notify, mpsc},
    task::JoinHandle,
};

const SECRET: &str = "ghs_adam_shared_authority_invalid_fixture";
const PLACEHOLDER: &str = "adam-shared-authority-placeholder";
const OWNER: &str = "native-shared-fixture";
const WAIT: Duration = Duration::from_secs(45);

fn base() -> SandboxNetworkPolicy {
    serde_json::from_value(json!({"allow":{"api.github.com":[],"github.com":[]}})).unwrap()
}
fn overlay(lease: &str) -> SandboxCredentialOverlay {
    let SandboxNetworkPolicy::Allow { allow } = serde_json::from_value(json!({"allow":{
        "api.github.com":[{"match":{"headers":[{"key":{"exact":"authorization"},
        "value":{"exact":PLACEHOLDER}}]},"transform":[{"headers":{"authorization":SECRET}}]}]
    }}))
    .unwrap() else {
        unreachable!()
    };
    SandboxCredentialOverlay {
        owner: OWNER.into(),
        lease_id: lease.into(),
        rules: allow,
    }
}
fn backend(root: &Path, shared: bool) -> DockerBackend {
    let image = std::env::var("ADAM_ISOLATION_TEST_IMAGE").expect("immutable task-owned image");
    assert!(image.starts_with("sha256:"));
    DockerBackend::with_options(DockerSandboxCreateOptions {
        image: Some(image),
        workspace_volume: true,
        shared_state_directory: shared.then(|| root.join("authority")),
        pull_policy: Some(DockerSandboxPullPolicy::Never),
        network_policy: Some(base()),
        ..Default::default()
    })
    .unwrap()
}
fn input(root: &Path, key: &str) -> SandboxBackendCreateInput {
    SandboxBackendCreateInput {
        template_key: None,
        session_key: key.into(),
        existing_metadata: None,
        tags: None,
        runtime_context: SandboxBackendRuntimeContext {
            app_root: root.display().to_string(),
        },
    }
}
fn assert_redacted(value: &str) {
    assert!(!value.contains(SECRET), "synthetic credential escaped");
    assert!(!value.contains(PLACEHOLDER), "runtime matcher escaped");
}
fn publish(path: &Path, value: &Value) {
    let temporary = path.with_extension("pending");
    std::fs::write(&temporary, serde_json::to_vec(value).unwrap()).unwrap();
    std::fs::rename(temporary, path).unwrap();
}
async fn receive(path: &Path) -> Value {
    tokio::time::timeout(WAIT, async {
        loop {
            match std::fs::read(path) {
                Ok(bytes) => return serde_json::from_slice(&bytes).unwrap(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(error) => panic!("private fixture barrier failed: {error}"),
            }
        }
    })
    .await
    .expect("bounded native role barrier")
}

// Fixed fixture actions only. This protocol is never installed in the product or sandbox.
#[derive(Serialize, Deserialize)]
enum Action {
    Start(String),
    Join { success: bool, cleanups: usize },
    Cancel,
    Release,
    Seed { age: u64, guard_age: Option<u64> },
    Age(u64),
    Clear,
    OwnerFile(Option<String>),
    MissingOwner,
    LateOrdinaryOperations,
    HoldReleaseGuard,
    CheckReleaseGuard,
    TlsStart,
    TlsNext(bool),
    Close,
    Open,
    Deny,
    Restore,
    AcquireMutation,
    ReleaseMutation,
    Fences,
    Capture,
    StopReopen,
    Exit,
}
struct Role {
    name: &'static str,
    root: PathBuf,
    next: usize,
    process: Child,
}
impl Role {
    async fn start(root: &Path, name: &'static str, key: &str) -> Self {
        let process = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "shared_authority_worker",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("ADAM_SHARED_ROLE", name)
            .env("ADAM_SHARED_ROOT", root)
            .env("ADAM_SHARED_KEY", key)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let ready = receive(&root.join(format!("{name}-ready"))).await;
        assert_eq!(ready["ok"], true);
        Self {
            name,
            root: root.into(),
            next: 0,
            process,
        }
    }
    async fn call(&mut self, action: Action) -> Value {
        let number = self.next;
        self.next += 1;
        publish(
            &self.root.join(format!("{}-request-{number}", self.name)),
            &serde_json::to_value(action).unwrap(),
        );
        let value = receive(&self.root.join(format!("{}-result-{number}", self.name))).await;
        assert_eq!(
            value["ok"], true,
            "native role {} action {number} failed",
            self.name
        );
        value
    }
    async fn entered(&self, lease: &str) {
        assert_eq!(
            receive(&self.root.join(format!("{}-entered-{lease}", self.name))).await["ok"],
            true
        );
    }
    async fn blocked(&self, lease: &str) {
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(
            !self
                .root
                .join(format!("{}-entered-{lease}", self.name))
                .exists()
        );
    }
}

struct RunningLease {
    abort: CancelToken,
    release: Arc<Notify>,
    task: JoinHandle<bool>,
    cleanups: Arc<AtomicUsize>,
    lease_id: String,
}
struct Tls {
    process: Arc<dyn SandboxProcess>,
    lines: mpsc::UnboundedReceiver<String>,
    reader: JoinHandle<()>,
}
impl Tls {
    async fn line(&mut self) -> String {
        tokio::time::timeout(WAIT, self.lines.recv())
            .await
            .unwrap()
            .expect("TLS probe output")
    }
    async fn close(self) {
        let _ = self.process.kill().await;
        self.reader.abort();
    }
}
const TLS: &str = r#"import http.client,os,socket,ssl,sys,urllib.parse
p=urllib.parse.urlparse(os.environ['HTTPS_PROXY'])
def request():
    s=socket.create_connection((p.hostname,p.port),timeout=15)
    s.sendall(b'CONNECT api.github.com:443 HTTP/1.1\r\nHost: api.github.com:443\r\n\r\n')
    b=b''
    while not b.endswith(b'\r\n\r\n'):
        chunk=s.recv(1)
        if not chunk: raise ConnectionError('proxy closed')
        b+=chunk
    assert b.startswith(b'HTTP/1.1 200')
    s=ssl.create_default_context(cafile=os.environ['SSL_CERT_FILE']).wrap_socket(s,server_hostname='api.github.com')
    s.sendall(('GET /user HTTP/1.1\r\nHost: api.github.com\r\nUser-Agent: adam-native-proof\r\nAuthorization: '+os.environ['ADAM_FIXTURE_PLACEHOLDER']+'\r\nConnection: close\r\n\r\n').encode())
    r=http.client.HTTPResponse(s); r.begin(); r.read(); print(r.status,flush=True); s.close()
request()
for line in sys.stdin:
    try: request()
    except Exception as error: print('retry-error='+type(error).__name__,file=sys.stderr,flush=True); print('revoked',flush=True); break
"#;

struct Worker {
    root: PathBuf,
    role: String,
    key: String,
    backend: DockerBackend,
    source: Box<dyn SandboxBackendHandle>,
    command: Option<Arc<dyn SandboxCredentialCommandSession>>,
    lease: Option<RunningLease>,
    tls: Option<Tls>,
    mutation: Option<Box<dyn SandboxWorkspaceMutationLease>>,
}
impl Worker {
    fn command(&self) -> Arc<dyn SandboxCredentialCommandSession> {
        self.command.as_ref().unwrap().clone()
    }
    async fn control(&self, script: &str, env: BTreeMap<String, String>) -> Result<(), BoxError> {
        let result = self
            .command()
            .session()
            .run(SandboxRunOptions {
                cmd: "/usr/bin/python3".into(),
                args: vec!["-I".into(), "-c".into(), script.into()],
                env,
                timeout_ms: Some(5_000),
                ..Default::default()
            })
            .await?;
        if result.exit_code != 0 {
            return Err("fixture private control operation failed".into());
        }
        Ok(())
    }
    async fn act(&mut self, action: Action) -> Result<Value, BoxError> {
        match action {
            Action::Start(id) => {
                assert!(self.lease.is_none());
                let command = self.command(); let session = command.session();
                let control = command.control_path().to_string();
                let abort = CancelToken::new(); let signal = abort.clone();
                let release = Arc::new(Notify::new()); let wait = release.clone();
                let cleanups = Arc::new(AtomicUsize::new(0)); let cleaned = cleanups.clone();
                let entered = self.root.join(format!("{}-entered-{id}", self.role));
                let lease_id=id.clone();
                let task = tokio::spawn(async move {
                    with_sandbox_lease_lock(session.as_ref(), &control, &id, &signal,
                        || async {
                            session.install_credential_overlay(overlay(&id)).await?;
                            publish(&entered, &json!({"ok":true}));
                            wait.notified().await;
                            Ok(())
                        },
                        || async {
                            cleaned.fetch_add(1, Ordering::SeqCst);
                            session.remove_credential_overlay(OWNER.into(), id.clone()).await
                        }).await.is_ok()
                });
                self.lease = Some(RunningLease { abort, release, task, cleanups, lease_id });
            }
            Action::Join { success, cleanups } => {
                let running = self.lease.take().unwrap();
                assert_eq!(tokio::time::timeout(WAIT, running.task).await.unwrap().unwrap(), success);
                assert_eq!(running.cleanups.load(Ordering::SeqCst), cleanups);
            }
            Action::Cancel => self.lease.as_ref().unwrap().abort.cancel(),
            Action::Release => self.lease.as_ref().unwrap().release.notify_one(),
            Action::Seed { age, guard_age } => {
                self.control(r#"import os,time
p='/run/adam-credential-control/leases/github-lease.lock'
os.mkdir(p); open(p+'/owner','w').write('abandoned-fixture')
t=time.time()-int(os.environ['AGE']); os.utime(p,(t,t))
g=os.environ['GUARD']
if g!='none':
 os.mkdir(p+'.guard'); t=time.time()-int(g); os.utime(p+'.guard',(t,t))
"#, BTreeMap::from([("AGE".into(),age.to_string()),("GUARD".into(),guard_age.map_or("none".into(),|v|v.to_string()))])).await?;
            }
            Action::Age(age) => self.control("import os,time; p='/run/adam-credential-control/leases/github-lease.lock'; t=time.time()-int(os.environ['AGE']); os.utime(p,(t,t))", BTreeMap::from([("AGE".into(),age.to_string())])).await?,
            Action::Clear => self.control("import shutil; p='/run/adam-credential-control/leases/github-lease.lock'; shutil.rmtree(p,ignore_errors=True); shutil.rmtree(p+'.guard',ignore_errors=True)",BTreeMap::new()).await?,
            Action::OwnerFile(value) => {
                self.control(r#"import os
p='/run/adam-credential-control/leases/github-lease.lock/owner'
value=os.environ.get('OWNER')
if value is None: os.unlink(p)
else:
 fd=os.open(p,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
 with os.fdopen(fd,'wb') as out:
  out.write(value.encode()); out.flush(); os.fsync(out.fileno())
"#,value.map_or_else(BTreeMap::new,|value|BTreeMap::from([("OWNER".into(),value)]))).await?;
            }
            Action::HoldReleaseGuard => {
                let lease_id=self.lease.as_ref().unwrap().lease_id.clone();
                let result=self.command().session().run_credential_control(adam_definitions::sandbox::SandboxCredentialControlCommand::BeginRelease {lease_id},None).await?;
                assert_eq!(result.exit_code,0);
                assert_eq!(result.stdout.split_whitespace().next(),Some("1"));
            }
            Action::CheckReleaseGuard => {
                self.control("import os; assert os.path.isdir('/run/adam-credential-control/leases/github-lease.lock.guard')",BTreeMap::new()).await?;
                let lease_id=self.lease.as_ref().unwrap().lease_id.clone();
                let result=self.command().session().run_credential_control(adam_definitions::sandbox::SandboxCredentialControlCommand::FinishRelease {lease_id,guarded:true,cleanup_confirmed:false},None).await?;
                assert_eq!(result.exit_code,0);
            }
            Action::LateOrdinaryOperations => {
                let session=self.command().session();
                assert!(session.run_credential_control(adam_definitions::sandbox::SandboxCredentialControlCommand::BeginRelease {lease_id:"live-next".into()},None).await.is_err());
                let lease_id=self.lease.as_ref().unwrap().lease_id.clone();
                let finish=session.run_credential_control(adam_definitions::sandbox::SandboxCredentialControlCommand::FinishRelease {lease_id,guarded:true,cleanup_confirmed:true},None).await?;
                assert_eq!(finish.exit_code,0);
                assert!(session.run(SandboxRunOptions::shell("touch /workspace/late-ordinary-proof")).await.is_err());
                assert!(session.spawn(SandboxRunOptions::shell("touch /workspace/late-ordinary-proof")).await.is_err());
                assert!(session.write_text_file("/workspace/late-ordinary-proof","unexpected".into()).await.is_err());
                assert!(session.read_binary_file("/workspace/late-ordinary-proof").await.is_err());
                assert!(session.install_credential_overlay(overlay("late-unowned")).await.is_err());
                assert!(self.command().acquire_workspace_mutation_lease().await.is_err());
                assert!(self.source.session().read_binary_file("/workspace/late-ordinary-proof").await?.is_none());
            }
            Action::MissingOwner => {
                assert!(self.command().session().install_credential_overlay(overlay("unowned")).await.is_err());
            }
            Action::TlsStart => {
                assert!(self.tls.is_none());
                let process: Arc<dyn SandboxProcess> = Arc::from(self.command().session().spawn(SandboxRunOptions {
                    cmd:"/usr/bin/python3".into(), args:vec!["-I".into(),"-u".into(),"-c".into(),TLS.into()],
                    env:BTreeMap::from([("ADAM_FIXTURE_PLACEHOLDER".into(),PLACEHOLDER.into())]),
                    ..Default::default()
                }).await?);
                let output = process.clone(); let (send, lines) = mpsc::unbounded_channel();
                let reader = tokio::spawn(async move {
                    let mut stream = output.stdout(); let mut buffer = String::new();
                    while let Some(chunk) = stream.next().await {
                        let Ok(chunk) = chunk else { break };
                        buffer.push_str(std::str::from_utf8(&chunk).unwrap()); assert!(buffer.len()<4096);
                        while let Some(end) = buffer.find('\n') {
                            let line = buffer[..end].trim().to_string(); buffer.drain(..=end);
                            assert!(line=="401" || line=="revoked", "unexpected TLS receipt");
                            if send.send(line).is_err() { return; }
                        }
                    }
                });
                let mut tls = Tls { process, lines, reader };
                assert_eq!(tls.line().await,"401"); self.tls=Some(tls);
            }
            Action::TlsNext(revoked) => {
                let tls=self.tls.as_mut().unwrap();
                tls.process.write_stdin(Bytes::from_static(b"next\n")).await?;
                let observed=tls.line().await;
                if observed != if revoked {"revoked"} else {"401"} {
                    let mut diagnostics=tls.process.stderr();
                    while let Some(chunk)=diagnostics.next().await { if let Ok(chunk)=chunk { eprintln!("native TLS metadata: {}",String::from_utf8_lossy(&chunk)); } }
                }
                assert_eq!(observed,if revoked {"revoked"} else {"401"});
                if revoked { self.tls.take().unwrap().close().await; }
            }
            Action::Close => {
                if let Some(tls)=self.tls.take() { tls.close().await; }
                self.command.take().unwrap().close().await?;
            }
            Action::Open => {
                assert!(self.command.is_none());
                self.command=Some(Arc::from(self.source.session().open_credential_command_session().await?.unwrap()));
            }
            Action::Deny => self.source.session().set_network_policy(SandboxNetworkPolicy::DENY_ALL).await?,
            Action::Restore => self.source.session().set_network_policy(base()).await?,
            Action::AcquireMutation => {
                self.mutation=Some(self.command().acquire_workspace_mutation_lease().await?.unwrap());
                let command=self.command(); let session=command.session();
                let attempted=with_sandbox_lease_lock(session.as_ref(),command.control_path(),"paused-overlay",&CancelToken::new(),
                    || async {session.install_credential_overlay(overlay("paused-overlay")).await},
                    || async {session.remove_credential_overlay(OWNER.into(),"paused-overlay".into()).await}).await;
                assert!(attempted.is_err(),"native workspace pause admitted a credential overlay");
            }
            Action::ReleaseMutation => self.mutation.take().unwrap().close().await?,
            Action::Fences => {
                assert!(self.backend.create(input(&self.root,&self.key)).await.is_err());
                assert!(self.source.session().run(SandboxRunOptions::shell("true")).await.is_err());
                assert!(self.source.session().spawn(SandboxRunOptions::shell("true")).await.is_err());
                assert!(self.source.session().read_binary_file("/workspace/proof").await.is_err());
                assert!(self.source.session().write_text_file("/workspace/proof","unexpected".into()).await.is_err());
                assert!(self.source.session().open_credential_command_session().await.is_err());
                assert!(self.source.stop().await.is_err());
                assert!(self.source.delete(SandboxDeleteOptions::default()).await.is_err());
            }
            Action::Capture => {
                use sha2::{Digest,Sha256};
                let source_id=self.command().parent_scope_id().to_string();
                let worker_id=self.command().session().id().to_string();
                let source:Value=serde_json::from_slice(&std::fs::read(self.root.join("authority").join(format!("source-{source_id}.json")))?)?;
                let worker:Value=serde_json::from_slice(&std::fs::read(self.root.join("authority").join(format!("source-{worker_id}.json")))?)?;
                if let Some(running)=&self.lease {
                assert_eq!(source["lease"]["worker"],worker_id);
                assert_eq!(source["lease"]["worker_epoch"],worker["epoch"]);
                assert_eq!(source["lease"]["lease_digest"],hex::encode(Sha256::digest(running.lease_id.as_bytes())));
                assert_eq!(source["lease"]["owner_digest"],hex::encode(Sha256::digest(OWNER.as_bytes())));
                } else {
                    assert!(source["lease"].is_null(), "no credential operation remains after mutation cleanup");
                }
                let captured=self.source.capture_state().await?;
                assert_redacted(&serde_json::to_string(&captured)?);
                assert_eq!(self.source.session().current_base_network_policy().await?,Some(base()));
                assert!(self.source.stop().await.is_err());
                assert!(self.source.delete(SandboxDeleteOptions::default()).await.is_err());
                for entry in std::fs::read_dir(self.root.join("authority"))? {
                    let entry=entry?;
                    if entry.path().extension().is_some_and(|extension|extension=="json") {
                        assert_redacted(&std::fs::read_to_string(entry.path())?);
                    }
                }
            }
            Action::StopReopen => {
                let id=self.source.session().id().to_string();
                self.source.stop().await?;
                self.source=self.backend.create(input(&self.root,&self.key)).await?;
                assert_eq!(self.source.session().id(),id);
            }
            Action::Exit => {
                if let Some(running)=self.lease.take() {
                    running.abort.cancel(); let _=running.task.await;
                }
                if let Some(tls)=self.tls.take() { tls.close().await; }
                if let Some(mutation)=self.mutation.take() { mutation.close().await?; }
                if let Some(command)=self.command.take() { command.close().await?; }
            }
        }
        Ok(json!({"ok":true}))
    }
}

#[tokio::test]
#[ignore = "fixed-role subprocess entry; run only through shared_authority_two_process_native"]
async fn shared_authority_worker() {
    let Ok(role) = std::env::var("ADAM_SHARED_ROLE") else {
        return;
    };
    assert!(matches!(role.as_str(), "a" | "b"));
    let root = PathBuf::from(std::env::var("ADAM_SHARED_ROOT").unwrap());
    let key = std::env::var("ADAM_SHARED_KEY").unwrap();
    let shared_backend = backend(&root, true);
    let mut creation = input(&root, &key);
    // Captured values can validate an identity, but an attempted policy widening is ignored.
    let mut capture: adam_definitions::sandbox::SandboxBackendSessionState =
        serde_json::from_slice(&std::fs::read(root.join("capture.json")).unwrap()).unwrap();
    capture.metadata.insert(
        "networkPolicy".into(),
        serde_json::to_value(SandboxNetworkPolicy::ALLOW_ALL).unwrap(),
    );
    creation.existing_metadata = Some(capture.metadata);
    let source = shared_backend.create(creation).await.unwrap();
    let command = Arc::from(
        source
            .session()
            .open_credential_command_session()
            .await
            .unwrap()
            .unwrap(),
    );
    let mut worker = Worker {
        root: root.clone(),
        role: role.clone(),
        key,
        backend: shared_backend,
        source,
        command: Some(command),
        lease: None,
        tls: None,
        mutation: None,
    };
    publish(
        &root.join(format!("{role}-ready")),
        &json!({"ok":true,"source":worker.command().parent_scope_id(),"worker":worker.command().session().id()}),
    );
    for number in 0..100 {
        let action: Action =
            serde_json::from_value(receive(&root.join(format!("{role}-request-{number}"))).await)
                .unwrap();
        let exit = matches!(action, Action::Exit);
        let result = std::panic::AssertUnwindSafe(worker.act(action))
            .catch_unwind()
            .await;
        let ok = matches!(result, Ok(Ok(_)));
        publish(
            &root.join(format!("{role}-result-{number}")),
            &json!({"ok":ok}),
        );
        if !ok {
            let _ = std::panic::AssertUnwindSafe(worker.act(Action::Exit))
                .catch_unwind()
                .await;
            return;
        }
        if exit {
            return;
        }
    }
    panic!("fixed fixture action bound exceeded");
}

async fn prove(a: &mut Role, b: &mut Role) {
    a.call(Action::MissingOwner).await;
    a.call(Action::Start("serial-a".into())).await;
    a.entered("serial-a").await;
    a.call(Action::Capture).await;
    b.call(Action::Start("serial-b".into())).await;
    b.blocked("serial-b").await;
    a.call(Action::Release).await;
    a.call(Action::Join {
        success: true,
        cleanups: 1,
    })
    .await;
    b.entered("serial-b").await;
    b.call(Action::Release).await;
    b.call(Action::Join {
        success: true,
        cleanups: 1,
    })
    .await;

    a.call(Action::Start("held-for-abort".into())).await;
    a.entered("held-for-abort").await;
    b.call(Action::Start("cancelled-waiter".into())).await;
    b.blocked("cancelled-waiter").await;
    b.call(Action::Cancel).await;
    b.call(Action::Join {
        success: false,
        cleanups: 0,
    })
    .await;
    a.call(Action::Release).await;
    a.call(Action::Join {
        success: true,
        cleanups: 1,
    })
    .await;

    for (age, guard_age, id, admit) in [
        (0, None, "fresh-abandoned", false),
        (601, Some(0), "fresh-guard", false),
        (601, Some(61), "stale-guard", true),
    ] {
        a.call(Action::Seed { age, guard_age }).await;
        b.call(Action::Start(id.into())).await;
        if admit {
            b.entered(id).await;
            b.call(Action::Release).await;
            b.call(Action::Join {
                success: true,
                cleanups: 1,
            })
            .await;
        } else {
            b.blocked(id).await;
            b.call(Action::Cancel).await;
            b.call(Action::Join {
                success: false,
                cleanups: 0,
            })
            .await;
            a.call(Action::Clear).await;
        }
    }

    a.call(Action::Start("live-old".into())).await;
    a.entered("live-old").await;
    a.call(Action::Age(601)).await;
    b.call(Action::Start("live-next".into())).await;
    b.entered("live-next").await;
    b.call(Action::HoldReleaseGuard).await;
    a.call(Action::LateOrdinaryOperations).await;
    b.call(Action::CheckReleaseGuard).await;
    b.call(Action::TlsStart).await;
    a.call(Action::Release).await;
    a.call(Action::Join {
        success: true,
        cleanups: 0,
    })
    .await;
    a.call(Action::Close).await;
    b.call(Action::TlsNext(false)).await;
    b.call(Action::Capture).await;
    a.call(Action::Deny).await;
    b.call(Action::TlsNext(true)).await;
    b.call(Action::Release).await;
    b.call(Action::Join {
        success: true,
        cleanups: 1,
    })
    .await;
    b.call(Action::Close).await;
    a.call(Action::Restore).await;

    a.call(Action::Open).await;
    b.call(Action::Open).await;
    a.call(Action::Start("unknown-old".into())).await;
    a.entered("unknown-old").await;
    a.call(Action::Age(601)).await;
    b.call(Action::Start("unknown-next".into())).await;
    b.entered("unknown-next").await;
    b.call(Action::TlsStart).await;
    // A failed owner lookup cannot authorize treating the active successor as absent.
    // Only the common control file is faulted; native host authority is never changed.
    b.call(Action::OwnerFile(None)).await;
    a.call(Action::Release).await;
    a.call(Action::Join {
        success: true,
        cleanups: 1,
    })
    .await;
    a.call(Action::Close).await;
    b.call(Action::TlsNext(false)).await;
    b.call(Action::Capture).await;
    b.call(Action::OwnerFile(Some("unknown-next".into()))).await;
    b.call(Action::Release).await;
    b.call(Action::Join {
        success: true,
        cleanups: 1,
    })
    .await;
    b.call(Action::Close).await;

    a.call(Action::Open).await;
    a.call(Action::AcquireMutation).await;
    b.call(Action::Fences).await;
    a.call(Action::ReleaseMutation).await;
    b.call(Action::Open).await;
    a.call(Action::Capture).await;
    a.call(Action::Close).await;
    b.call(Action::Close).await;
    b.call(Action::StopReopen).await;
}

#[tokio::test]
#[ignore = "requires task-owned Docker/image and fixed read-only GitHub /user with synthetic credentials"]
async fn shared_authority_two_process_native() {
    use std::os::unix::fs::PermissionsExt;
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().canonicalize().unwrap();
    std::fs::create_dir(root.join("authority")).unwrap();
    std::fs::set_permissions(
        root.join("authority"),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    let shared_backend = backend(&root, true);
    let key = format!(
        "shared-native-{}",
        root.file_name().unwrap().to_string_lossy()
    );
    let source = shared_backend.create(input(&root, &key)).await.unwrap();
    let captured = source.capture_state().await.unwrap();
    assert_redacted(&serde_json::to_string(&captured).unwrap());
    publish(
        &root.join("capture.json"),
        &serde_json::to_value(&captured).unwrap(),
    );
    let mut a = Role::start(&root, "a", &key).await;
    let mut b = Role::start(&root, "b", &key).await;
    let a_ready = receive(&root.join("a-ready")).await;
    let b_ready = receive(&root.join("b-ready")).await;
    assert_eq!(a_ready["source"], b_ready["source"]);
    assert_ne!(a_ready["worker"], b_ready["worker"]);
    let proof = std::panic::AssertUnwindSafe(prove(&mut a, &mut b))
        .catch_unwind()
        .await;
    for role in [&mut a, &mut b] {
        if role.process.try_wait().unwrap().is_none() {
            publish(
                &role
                    .root
                    .join(format!("{}-request-{}", role.name, role.next)),
                &serde_json::to_value(Action::Exit).unwrap(),
            );
            role.next += 1;
        }
        assert!(
            tokio::time::timeout(WAIT, role.process.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
    if let Err(error) = source.delete(SandboxDeleteOptions::default()).await {
        let kept = directory.keep();
        eprintln!(
            "native authority cleanup state retained at {}",
            kept.display()
        );
        panic!("native source cleanup failed: {error}");
    }
    if let Err(panic) = proof {
        std::panic::resume_unwind(panic);
    }

    // A capture and matching session key cannot establish missing native authority.
    let original_backend = backend(&root, false);
    let foreign_key = format!("unrecorded-{key}");
    let foreign = original_backend
        .create(input(&root, &foreign_key))
        .await
        .unwrap();
    let capture = foreign.capture_state().await.unwrap();
    let mut restore = input(&root, &foreign_key);
    restore.existing_metadata = Some(capture.metadata);
    assert!(shared_backend.create(restore).await.is_err());
    foreign
        .delete(SandboxDeleteOptions::default())
        .await
        .unwrap();
}
