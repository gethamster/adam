//! Real provider pause/recovery; fixed-host authenticated HTTP is a separate mounted fixture.
use super::*;
use adam_definitions::sandbox::{
    SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendRuntimeContext,
    SandboxDeleteOptions, SandboxSession,
};
use adam_sandbox_docker::{DockerSandboxCreateOptions, DockerSandboxPullPolicy};

async fn run(session: &dyn SandboxSession, script: String, input: Option<Value>) -> Value {
    let result = session
        .run(SandboxRunOptions {
            cmd: "/usr/bin/python3".into(),
            args: vec!["-I".into(), "-c".into(), script],
            stdin: input.map(|value| serde_json::to_vec(&value).unwrap().into()),
            timeout_ms: Some(30_000),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(result.exit_code, 0, "{}", result.stderr);
    serde_json::from_str(&result.stdout).unwrap()
}
fn script(body: &str) -> String {
    [
        "__name__='adam_fetch_native_fixture'",
        crate::PRIVATE_GIT_COMMON,
        HELPER,
        body,
    ]
    .join("\n")
}

#[tokio::test]
#[ignore = "requires task-owned Docker and ADAM_GIT_SMOKE_IMAGE; synthetic file-bundle transport only"]
#[allow(clippy::disallowed_methods)]
async fn native_private_fetch_import_drift_and_uncertain_repair_keep_exact_source_ownership() {
    for (source_relative, mode) in [
        ("", "success"),
        ("", "drift"),
        ("", "lost-apply"),
        ("", "unknown-repair"),
        ("repos/selected", "success"),
        ("repos/selected", "drift"),
        ("repos/selected", "lost-apply"),
        ("repos/selected", "unknown-repair"),
    ] {
        let image = std::env::var("ADAM_GIT_SMOKE_IMAGE").expect("immutable trusted image");
        assert!(image.starts_with("sha256:"));
        let backend = adam_sandbox_docker::docker(DockerSandboxCreateOptions {
            image: Some(image),
            workspace_volume: true,
            pull_policy: Some(DockerSandboxPullPolicy::Never),
            ..Default::default()
        });
        let parent: Arc<dyn SandboxBackendHandle> = Arc::from(
            backend
                .create(SandboxBackendCreateInput {
                    template_key: None,
                    session_key: format!("fetch-native-{}", uuid::Uuid::new_v4()),
                    existing_metadata: None,
                    tags: None,
                    runtime_context: SandboxBackendRuntimeContext {
                        app_root: std::env::temp_dir().to_string_lossy().into_owned(),
                    },
                })
                .await
                .unwrap(),
        );
        let source = parent.session();
        let seed = source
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
printf 'complete remote graph\n' > nested/new
/usr/bin/git add nested/new
/usr/bin/git -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm accepted
accepted=$(/usr/bin/git rev-parse HEAD)
/usr/bin/git bundle create /workspace/graph.bundle main
/usr/bin/git reset --hard "$old" >/dev/null
# Remove unreachable accepted graph so the import must install genuinely new objects.
/usr/bin/git reflog expire --expire=now --all
/usr/bin/git prune --expire=now
printf 'staged local bytes\n' > README
/usr/bin/git add README
printf 'unstaged local bytes\n' > README
printf 'untracked bytes\n' > untracked
printf 'original FETCH_HEAD\n' > .git/FETCH_HEAD
printf '#!/bin/sh\nprintf ran > /workspace/source-helper-ran\n' > /workspace/source-helper
chmod 755 /workspace/source-helper
/usr/bin/git config core.fsmonitor /workspace/source-helper
/usr/bin/git status --porcelain >/dev/null 2>&1
[ -f /workspace/source-helper-ran ]
/bin/rm /workspace/source-helper-ran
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
        assert_eq!(seed.exit_code, 0, "{}", seed.stderr);
        let accepted = seed.stdout.trim().to_string();
        if !source_relative.is_empty() {
            run(
                source.as_ref(),
                r#"import shutil,os,json
os.mkdir('/workspace/repos')
os.mkdir('/workspace/repos/selected')
for name in ('.git','README','untracked','source-helper'):
 source='/workspace/'+name; target='/workspace/repos/selected/'+name
 if os.path.isdir(source): shutil.copytree(source,target)
 else: shutil.copy2(source,target)
shutil.copytree('/workspace/repos/selected','/workspace/repos/sibling')
print('{}')
"#
                .into(),
                None,
            )
            .await;
        }
        let unselected = run(source.as_ref(), script(r#"request=json.load(sys.stdin)
w=os.open('/workspace',os.O_RDONLY|os.O_DIRECTORY)
state=scan(w,content=True) if request['sourceRelative'] else {}
print(json.dumps({key:value for key,value in state.items() if not key.startswith(request['sourceRelative']+'/')}))
os.close(w)
"#), Some(json!({"sourceRelative":source_relative}))).await;
        let handle: Arc<dyn SandboxCredentialCommandSession> = Arc::from(
            source
                .open_credential_command_session()
                .await
                .unwrap()
                .unwrap(),
        );
        let worker = handle.session();
        let cwd = format!(
            "{}/fetch-native-{}",
            handle.control_path(),
            uuid::Uuid::new_v4()
        );
        run(
            worker.as_ref(),
            "import json,os,sys; os.mkdir(json.load(sys.stdin)['cwd'],0o700); print('{}')".into(),
            Some(json!({"cwd":cwd})),
        )
        .await;
        let command = crate::git_fetch_input::validate(
            &crate::parse_command("git fetch https://github.com/acme/widgets.git refs/heads/main")
                .unwrap(),
        )
        .unwrap();
        let transaction = FetchTransaction::new(
            handle.clone(),
            &cwd,
            source_relative,
            command,
            "native-session",
            "gh",
            "fetch-call",
        )
        .unwrap();
        transaction.snapshot(&CancelToken::new()).await.unwrap();
        assert!(!paused(handle.parent_scope_id()));
        let mut request = transaction.invocation.clone();
        request.as_object_mut().unwrap().extend(json!({"root":format!("{cwd}/fetch"),"expected":transaction.snapshot.lock().clone(),"url":"https://github.com/acme/widgets.git","reference":"refs/heads/main","accepted":accepted}).as_object().unwrap().clone());
        // Test-only transport setup. Production fetch_remote retains its fixed GitHub URL.
        let graph=run(worker.as_ref(),script(r#"request=json.load(sys.stdin)
root=os.open(request['root'],os.O_RDONLY|os.O_DIRECTORY)
subprocess.run(['/usr/bin/git','--git-dir='+request['root']+'/metadata','-c','protocol.file.allow=always','fetch','--no-tags','/workspace/graph.bundle','refs/heads/main'],cwd=request['root'],env=environment(request['root'],False),check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
graph=validate_graph(request['root'],request['accepted'])
graph.update({'ownerDigest':request['expected']['ownerDigest'],'binding':binding(request)})
encoded=canonical(graph); write_new(root,'graph.json',encoded); os.close(root)
print(json.dumps({'accepted':graph['accepted'],'graphDigest':digest(encoded),'count':len(graph['objects'])}))
"#),Some(request.clone())).await;
        assert!(graph["count"].as_u64().unwrap() > 3);
        let graph_digest = graph["graphDigest"].as_str().unwrap().to_string();
        *transaction.graph.lock() = Some((accepted.clone(), graph_digest.clone()));
        request["graphDigest"] = json!(graph_digest);
        if mode == "drift" {
            run(
                source.as_ref(),
                "import json; request=json.load(__import__('sys').stdin); open(request['workspace'].rstrip('/')+'/'+request['sourceRelative']+'/README','a').write('concurrent edit'); print('{}')".into(),
                Some(request.clone()),
            )
            .await;
            assert!(
                transaction
                    .apply()
                    .await
                    .unwrap_err()
                    .to_string()
                    .contains("changed")
            );
            assert!(!paused(handle.parent_scope_id()));
        } else if mode == "success" {
            transaction.apply().await.unwrap();
        } else {
            transaction.acquire().await.unwrap();
            transaction.applying.store(true, Ordering::SeqCst);
            run(
                worker.as_ref(),
                script(
                    r#"request=json.load(sys.stdin)
root=os.open(request['root'],os.O_RDONLY|os.O_DIRECTORY)
source_fds,workspace,metadata=open_source(request)
original=rename
def lost(metadata,source,destination):
 original(metadata,source,destination)
 if destination=='FETCH_HEAD': raise RuntimeError('lost apply response')
rename=lost
try: apply_fetch(request,root,workspace,metadata)
except RuntimeError: pass
else: raise AssertionError('fault was not exercised')
for fd in reversed(source_fds):os.close(fd)
os.close(root)
print('{}')
"#,
                ),
                Some(request.clone()),
            )
            .await;
            assert!(paused(handle.parent_scope_id()));
            if mode == "unknown-repair" {
                run(worker.as_ref(),script("request=json.load(sys.stdin); fds,w,m=open_source(request); out=os.open('FETCH_HEAD',os.O_WRONLY|os.O_TRUNC,dir_fd=m); os.write(out,b'unknown foreign value'); os.close(out); print('{}')"),Some(request.clone())).await;
                assert!(transaction.reconcile().await.is_err());
                assert!(paused(handle.parent_scope_id()));
                assert!(
                    parent
                        .delete(SandboxDeleteOptions::default())
                        .await
                        .is_err()
                );
                run(worker.as_ref(),script("request=json.load(sys.stdin); fds,w,m=open_source(request); value=fetch_head(request); out=os.open('FETCH_HEAD',os.O_WRONLY|os.O_TRUNC,dir_fd=m); os.write(out,value); os.fsync(out); os.close(out); print('{}')"),Some(request.clone())).await;
            }
            transaction.reconcile().await.unwrap();
        }
        assert!(!paused(handle.parent_scope_id()));
        let state=run(source.as_ref(),script(r#"request=json.load(sys.stdin)
source_fds,w,m=open_source(request)
assert not os.path.exists('/workspace/source-helper-ran')
current=source_state(w,m)
expected=request['expected']['state']
assert current['files']==expected['files'] if request['mode']!='drift' else read(w,'README',4096)[0].endswith(b'concurrent edit')
if request['mode']=='success':
 assert read(m,'FETCH_HEAD',4096)[0]==fetch_head(request)
 assert inspect(m,'objects/'+request['accepted'][:2]+'/'+request['accepted'][2:]) is not None
else:
 assert current['git']==expected['git']
assert current['git']['HEAD']==expected['git']['HEAD']
assert current['git']['index']==expected['git']['index']
if request['sourceRelative']:
 anchor=os.open('/workspace',os.O_RDONLY|os.O_DIRECTORY)
 unselected={key:value for key,value in scan(anchor,content=True).items() if not key.startswith(request['sourceRelative']+'/')}
 assert unselected==request['unselected'], 'root/sibling bytes or identities changed'
 os.close(anchor)
for fd in reversed(source_fds):os.close(fd)
print('{}')
"#),Some({request["mode"]=json!(mode);request["unselected"]=unselected;request.clone()})).await;
        assert!(state.is_object());
        handle.close().await.unwrap();
        parent
            .delete(SandboxDeleteOptions::default())
            .await
            .unwrap();
        eprintln!(
            "native private fetch: source={source_relative:?} {mode} exact source/pause/cleanup verified"
        );
    }
}

#[tokio::test]
#[ignore = "requires task-owned Docker; no network or credentials"]
#[allow(clippy::disallowed_methods)]
async fn native_private_fetch_cancelled_child_group_is_gone_before_positive_worker_close() {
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
            session_key: format!("fetch-cancel-{}", uuid::Uuid::new_v4()),
            existing_metadata: None,
            tags: None,
            runtime_context: SandboxBackendRuntimeContext {
                app_root: std::env::temp_dir().to_string_lossy().into_owned(),
            },
        })
        .await
        .unwrap();
    let handle = parent
        .session()
        .open_credential_command_session()
        .await
        .unwrap()
        .unwrap();
    let worker = handle.session();
    let worker_id = worker.id().to_string();
    let initial = std::process::Command::new("docker")
        .args(["inspect", &worker_id])
        .output()
        .unwrap();
    assert!(
        initial.status.success(),
        "the exact worker must exist before cancellation proof"
    );
    let inspected: Value = serde_json::from_slice(&initial.stdout).unwrap();
    let worker_cid = inspected[0]["Id"].as_str().unwrap().to_string();
    assert_eq!(worker_cid.len(), 64);
    assert!(worker_cid.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let limits = run(
        worker.as_ref(),
        script(
            r#"request=json.load(sys.stdin)
programs={
 'file': '''import errno,os,resource,sys
assert resource.getrlimit(resource.RLIMIT_FSIZE)==(67108864,67108864)
try:
 with open(sys.argv[1],'xb') as output: output.truncate(67108865)
except OSError as error:
 assert error.errno==errno.EFBIG
else: raise AssertionError('file limit did not refuse')
finally:
 if os.path.exists(sys.argv[1]): os.unlink(sys.argv[1])
''',
 'memory': '''import resource
assert resource.getrlimit(resource.RLIMIT_AS)==(536870912,536870912)
try: value=bytearray(600*1024*1024)
except MemoryError: pass
else: raise AssertionError('memory limit did not refuse')
''',
 'descriptors': '''import errno,os,resource
assert resource.getrlimit(resource.RLIMIT_NOFILE)==(128,128)
opened=[]
try:
 for _ in range(129): opened.append(os.open('/dev/null',os.O_RDONLY))
except OSError as error: assert error.errno==errno.EMFILE
else: raise AssertionError('descriptor limit did not refuse')
finally:
 for item in opened: os.close(item)
'''}
for name,program in programs.items():
 result=subprocess.run(['/usr/bin/python3','-I','-c',program,request['path']],preexec_fn=fetch_limits,stdout=subprocess.PIPE,stderr=subprocess.PIPE)
 assert result.returncode==0,(name,result.returncode,result.stderr.decode())
print(json.dumps({name:True for name in programs}))
"#,
        ),
        Some(json!({"path":format!("{}/resource-limit-{}",handle.control_path(),uuid::Uuid::new_v4())})),
    )
    .await;
    assert_eq!(
        limits,
        json!({"file":true,"memory":true,"descriptors":true})
    );
    let marker = format!(
        "{}/cancel-started-{}",
        handle.control_path(),
        uuid::Uuid::new_v4()
    );
    let abort = CancelToken::new();
    let cancel = abort.clone();
    let call=worker.run(SandboxRunOptions{cmd:"/usr/bin/python3".into(),args:vec!["-I".into(),"-c".into(),"import subprocess,sys; p=subprocess.Popen(['/bin/sleep','120'],start_new_session=True); open(sys.argv[1],'x').write(str(p.pid)); p.wait()".into(),marker.clone()],abort:Some(abort),timeout_ms:Some(120_000),..Default::default()});
    let cancellation = async {
        for attempt in 0..40 {
            let status = worker
                .run(SandboxRunOptions {
                    cmd: "/usr/bin/python3".into(),
                    args: vec![
                        "-I".into(),
                        "-c".into(),
                        "import os,sys; sys.exit(not os.path.isfile(sys.argv[1]))".into(),
                        marker.clone(),
                    ],
                    timeout_ms: Some(5_000),
                    ..Default::default()
                })
                .await
                .unwrap();
            if status.exit_code == 0 {
                cancel.cancel();
                return;
            }
            assert!(attempt < 39, "actual setsid child did not start");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    };
    let (_result, ()) = tokio::join!(call, cancellation);
    handle.close().await.unwrap();
    let inspection = std::process::Command::new("docker")
        .args(["inspect", &worker_cid])
        .output()
        .unwrap();
    assert!(
        !inspection.status.success(),
        "positive exact worker close must remove its PID namespace, including setsid/query descendants"
    );
    let parent_inspection = std::process::Command::new("docker")
        .args(["inspect", handle.parent_scope_id()])
        .output()
        .unwrap();
    assert!(
        parent_inspection.status.success(),
        "daemon and exact parent remain available after owned worker close"
    );
    eprintln!("native fetch cancellation: exact host-inspected worker CID {worker_cid} removed");
    parent
        .delete(SandboxDeleteOptions::default())
        .await
        .unwrap();
}

#[allow(clippy::disallowed_methods)]
fn paused(cid: &str) -> bool {
    let output = std::process::Command::new("docker")
        .args(["inspect", "--format", "{{.State.Paused}}", cid])
        .output()
        .unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout).unwrap().trim() == "true"
}
