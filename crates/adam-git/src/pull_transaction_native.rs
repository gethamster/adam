//! Actual pull owner, real Docker mutation lease and completion ordering; synthetic bundle only.
use super::*;
use adam_definitions::{
    BoxFuture,
    sandbox::{
        SandboxBackendCreateInput, SandboxBackendRuntimeContext, SandboxDeleteOptions,
        SandboxSession, SandboxSpawnOptions,
    },
    tool::ToolCompletionLease,
};
use adam_sandbox_docker::{DockerSandboxCreateOptions, DockerSandboxPullPolicy};
use std::sync::atomic::AtomicUsize;

#[derive(Debug)]
struct Completion {
    id: String,
    acknowledgements: AtomicUsize,
    worker: String,
    parent: String,
}
impl ToolCompletionLease for Completion {
    fn id(&self) -> &str {
        &self.id
    }
    #[allow(clippy::disallowed_methods)]
    fn acknowledge(&self) -> BoxFuture<'_, Result<(), BoxError>> {
        Box::pin(async {
            assert!(
                !paused(&self.parent),
                "source must positively resume before ACK"
            );
            let gone = std::process::Command::new("docker")
                .args(["inspect", "--format={{.Id}}", &self.worker])
                .output()
                .unwrap();
            assert!(!gone.status.success());
            let error = String::from_utf8_lossy(&gone.stderr);
            let classification = error.to_ascii_lowercase();
            assert!(
                error.contains(&self.worker)
                    && (classification.contains("no such object")
                        || classification.contains("no such container")),
                "{error}"
            );
            self.acknowledgements.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
}

async fn run(session: &dyn SandboxSession, script: String, input: Value) -> Value {
    let result = session
        .run(SandboxRunOptions {
            cmd: "/usr/bin/python3".into(),
            args: vec!["-I".into(), "-c".into(), script],
            stdin: Some(serde_json::to_vec(&input).unwrap().into()),
            timeout_ms: Some(30_000),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    serde_json::from_str(&result.stdout).unwrap()
}

#[allow(clippy::disallowed_methods)]
fn paused(id: &str) -> bool {
    let output = std::process::Command::new("docker")
        .args(["inspect", "--format={{.State.Paused}}", id])
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8_lossy(&output.stdout).trim() == "true"
}

#[tokio::test]
#[ignore = "requires task-owned Docker and ADAM_GIT_SMOKE_IMAGE; positive transport is local file bundle"]
#[allow(clippy::disallowed_methods)]
async fn native_pull_owner_reconciles_exact_fast_forward_before_completion_ack() {
    for (selected, mode) in [
        ("", "success"),
        ("repos/selected", "success"),
        ("", "lost-index"),
        ("repos/selected", "lost-commit"),
        ("repos/selected", "foreign-index"),
        ("repos/selected", "writer"),
    ] {
        let image = std::env::var("ADAM_GIT_SMOKE_IMAGE").expect("immutable trusted image");
        assert!(image.starts_with("sha256:"));
        let backend = adam_sandbox_docker::docker(DockerSandboxCreateOptions {
            image: Some(image),
            workspace_volume: true,
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        });
        let parent = backend
            .create(SandboxBackendCreateInput {
                template_key: None,
                session_key: format!("pull-native-{}", uuid::Uuid::new_v4()),
                existing_metadata: None,
                tags: None,
                runtime_context: SandboxBackendRuntimeContext {
                    app_root: std::env::temp_dir().to_string_lossy().into_owned(),
                },
            })
            .await
            .unwrap();
        let sandbox = parent.session();
        let seeded = sandbox
            .run(SandboxRunOptions {
                cmd: "/bin/bash".into(),
                args: vec![
                    "-c".into(),
                    r#"set -eu
/usr/bin/git init -q -b main
printf 'base\n' > README
/usr/bin/git add README
/usr/bin/git -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm base
old=$(/usr/bin/git rev-parse HEAD)
mkdir nested
printf 'new file\n' > nested/new
printf 'updated\n' > README
/usr/bin/git add README nested/new
/usr/bin/git -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm accepted
accepted=$(/usr/bin/git rev-parse HEAD)
/usr/bin/git bundle create /workspace/graph.bundle main
/usr/bin/git reset --hard "$old" >/dev/null
/usr/bin/git reflog expire --expire=now --all
/usr/bin/git prune --expire=now
printf 'preserved\n' > untracked
printf '#!/bin/sh\nprintf ran > /workspace/source-helper-ran\n' > source-helper
chmod 755 source-helper
/usr/bin/git config core.fsmonitor /workspace/source-helper
/usr/bin/git config core.hooksPath /workspace/source-helper
printf '%s\n' "$accepted"
"#
                    .into(),
                ],
                timeout_ms: Some(30_000),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(seeded.exit_code, 0, "{}", seeded.stderr);
        let accepted = seeded.stdout.trim().to_string();
        if !selected.is_empty() {
            run(sandbox.as_ref(), "import os,shutil,json; os.makedirs('/workspace/repos/selected'); [shutil.copytree('/workspace/'+p,'/workspace/repos/selected/'+p) if os.path.isdir('/workspace/'+p) else shutil.copy2('/workspace/'+p,'/workspace/repos/selected/'+p) for p in ['.git','README','untracked','source-helper']]; shutil.copytree('/workspace/repos/selected','/workspace/repos/sibling'); print('{}')".into(), json!({})).await;
        }
        let writer = if mode == "writer" {
            Some(sandbox.spawn(SandboxSpawnOptions::shell("n=0; while :; do n=$((n+1)); printf '%s' \"$n\" > /workspace/parent-counter; sleep 0.01; done")).await.unwrap())
        } else {
            None
        };
        if writer.is_some() {
            let ready = sandbox
                .run(SandboxRunOptions {
                    timeout_ms: Some(10_000),
                    ..SandboxRunOptions::shell(
                        "while test ! -s /workspace/parent-counter; do sleep 0.01; done",
                    )
                })
                .await
                .unwrap();
            assert_eq!(ready.exit_code, 0);
        }
        let handle: Arc<dyn SandboxCredentialCommandSession> = Arc::from(
            sandbox
                .open_credential_command_session()
                .await
                .unwrap()
                .unwrap(),
        );
        let cwd = format!(
            "{}/pull-native-{}",
            handle.control_path(),
            uuid::Uuid::new_v4()
        );
        run(
            handle.session().as_ref(),
            "import os,json,sys; os.mkdir(json.load(sys.stdin)['cwd'],0o700); print('{}')".into(),
            json!({"cwd":cwd}),
        )
        .await;
        let completion = Arc::new(Completion {
            id: uuid::Uuid::new_v4().to_string(),
            acknowledgements: AtomicUsize::new(0),
            worker: handle.session().id().into(),
            parent: handle.parent_scope_id().into(),
        });
        let session = uuid::Uuid::new_v4().to_string();
        let (operation, guard) = crate::operation::Operation::register(
            handle.clone(),
            completion.clone(),
            &session,
            "gh",
            CancelToken::new(),
        )
        .unwrap();
        operation.set_directory(cwd.clone());
        operation.record_resource().await.unwrap();
        let command = crate::git_pull_input::validate(
            &crate::parse_command(
                "git pull --ff-only https://github.com/acme/widgets.git refs/heads/main",
            )
            .unwrap(),
        )
        .unwrap();
        let transaction = PullTransaction::new(
            handle.clone(),
            &cwd,
            selected,
            command,
            &session,
            "gh",
            "pull-call",
        )
        .unwrap();
        operation.set_pull(transaction.clone()).unwrap();
        transaction.snapshot(&CancelToken::new()).await.unwrap();
        let mut request = transaction.invocation.clone();
        request.as_object_mut().unwrap().extend(json!({"root":format!("{cwd}/pull"),"expected":transaction.snapshot.lock().clone(),"url":"https://github.com/acme/widgets.git","reference":"refs/heads/main","accepted":accepted,"mode":mode}).as_object().unwrap().clone());
        // Only fixture transport is substituted, after the actual owner's production snapshot.
        // Production dispatch remains a fixed GitHub URL and never reads workspace Git config.
        let graph = run(handle.session().as_ref(), source(r#"request=json.load(sys.stdin)
root=os.open(request['root'],os.O_RDONLY|os.O_DIRECTORY)
dispatch(request,True)
subprocess.run(['/usr/bin/git','--git-dir='+request['root']+'/metadata','-c','protocol.file.allow=always','fetch','--no-tags','/workspace/graph.bundle','refs/heads/main'],cwd=request['root'],env=environment(request['root'],False),check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
graph=validate_graph(request['root'],request['accepted'])
graph.update({'ownerDigest':request['expected']['ownerDigest'],'binding':binding(request)})
encoded=canonical(graph); write_new(root,'graph.json',encoded)
request['graphDigest']=digest(encoded)
pull_plan(request,root)
print(json.dumps({'graphDigest':request['graphDigest']}))
os.close(root)
"#), request.clone()).await;
        request["graphDigest"] = graph["graphDigest"].clone();
        *transaction.graph.lock() = Some((
            accepted.clone(),
            graph["graphDigest"].as_str().unwrap().into(),
        ));
        assert_eq!(completion.acknowledgements.load(Ordering::SeqCst), 0);
        if mode == "success" {
            transaction.apply().await.unwrap();
        } else {
            transaction.acquire().await.unwrap();
            transaction.applying.store(true, Ordering::SeqCst);
            run(handle.session().as_ref(), source(r#"request=json.load(sys.stdin)
root=os.open(request['root'],os.O_RDONLY|os.O_DIRECTORY)
fds,w,m=open_source(request)
if request['mode']=='writer':
 first=open('/workspace/parent-counter').read(); time.sleep(0.1)
 assert open('/workspace/parent-counter').read()==first,'ordinary source writer was not paused'
original_rename=rename
def lost(fd,old,new):
 original_rename(fd,old,new)
 if new=='index' and request['mode'] in ('lost-index','foreign-index'): raise RuntimeError('index reply lost')
rename=lost
original_append=Journal.append
def lost_commit(journal,record):
 original_append(journal,record)
 if record=={'record':'committed'} and request['mode']=='lost-commit': raise RuntimeError('commit reply lost')
Journal.append=lost_commit
try: apply_pull(request,root,w,m)
except RuntimeError: pass
else: assert request['mode']=='writer'
for fd in reversed(fds):os.close(fd)
os.close(root)
print('{}')
"#), request.clone()).await;
            assert!(paused(handle.parent_scope_id()));
            if mode == "foreign-index" {
                run(handle.session().as_ref(), source("request=json.load(sys.stdin); fds,w,m=open_source(request); body=read(m,'index',MAX_INDEX)[0]; rename(m,'index','.fixture-original-index'); write_new(m,'index',body); print('{}')"), request.clone()).await;
                assert!(operation.clone().close().await.is_err());
                assert_eq!(completion.acknowledgements.load(Ordering::SeqCst), 0);
                assert!(paused(handle.parent_scope_id()));
                // Restore the exact original inode solely to retire this fault fixture safely.
                run(handle.session().as_ref(), source("request=json.load(sys.stdin); fds,w,m=open_source(request); os.unlink('index',dir_fd=m); rename(m,'.fixture-original-index','index'); print('{}')"), request.clone()).await;
            }
        }
        operation.clone().close().await.unwrap();
        assert_eq!(completion.acknowledgements.load(Ordering::SeqCst), 1);
        assert!(!paused(handle.parent_scope_id()));
        if let Some(writer) = writer {
            writer.kill().await.unwrap();
            let _ = writer.wait().await;
        }
        run(
            sandbox.as_ref(),
            source(
                r#"request=json.load(sys.stdin)
fds,w,m=open_source(request)
assert read(m,'refs/heads/main',4096)[0]==(request['accepted']+'\n').encode()
assert read(w,'README',4096)[0]==b'updated\n'
assert read(w,'nested/new',4096)[0]==b'new file\n'
assert read(w,'untracked',4096)[0]==b'preserved\n'
assert not os.path.exists('/workspace/source-helper-ran')
assert not any('.adam-pull-' in path for path in scan(w))
if request['sourceRelative']:
 for p in ['/workspace','/workspace/repos/sibling']:
  assert open(p+'/README','rb').read()==b'base\n'
for fd in reversed(fds):os.close(fd)
print('{}')
"#,
            ),
            request,
        )
        .await;
        drop(guard);
        parent
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
    }
}
