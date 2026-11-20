//! Native fixture prerequisites and actual process/client observations.
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use adam_cli::dev::coordinator::{DevSupervisor, WorkerLaunch};
use adam_client::Client;
use adam_client::session::ClientSession;
use adam_client::types::{ClientOptions, SendTurnOptions};
use adam_evals::spawn::{SpawnTargetOptions, SpawnedTarget, spawn_target};
use adam_protocol::UserContent;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub const ABANDONED_RUNNER_ENV: &str = "ADAM_EVAL_STATE_ABANDONED_RUNNER";
const REPLY: &str = "actual-isolated-model-reply";

pub struct Fixture {
    pub root: PathBuf,
    pub binary: PathBuf,
    pub workspace_root: PathBuf,
    pub workspace_binary: PathBuf,
    pub temporary: tempfile::TempDir,
    pub script: PathBuf,
}
fn required(name: &str) -> PathBuf {
    let path =
        std::env::var_os(name).unwrap_or_else(|| panic!("native prerequisite missing: {name}"));
    std::fs::canonicalize(path).unwrap_or_else(|error| panic!("{name}: {error}"))
}
impl Fixture {
    pub fn prepared() -> Self {
        let root = required("ADAM_EVAL_STATE_APP_ROOT");
        let binary = required("ADAM_EVAL_STATE_BINARY");
        let workspace_root = required("ADAM_EVAL_STATE_WORKSPACE_ROOT");
        let workspace_binary = required("ADAM_EVAL_STATE_WORKSPACE_BINARY");
        for (name, app_root, executable) in [
            ("standalone", &root, &binary),
            ("workspace", &workspace_root, &workspace_binary),
        ] {
            eprintln!(
                "prepared {name} sourceRoot={} binary={} sha256={}",
                app_root.display(),
                executable.display(),
                binary_digest(executable),
            );
        }
        assert_ne!(root, workspace_root);
        assert!(
            !root.join(".adam/adam.db").exists(),
            "refuse a root with an existing dev journal"
        );
        for name in ["research", "support"] {
            assert!(
                workspace_root
                    .join("agents")
                    .join(name)
                    .join("agent")
                    .is_dir()
            );
            assert!(
                !workspace_root
                    .join("agents")
                    .join(name)
                    .join(".adam/adam.db")
                    .exists()
            );
        }
        let temporary = tempfile::tempdir().unwrap();
        let script = temporary.path().join("mock.json");
        let replies: Vec<_> = (0..32).map(|_| json!({"text": REPLY})).collect();
        std::fs::write(
            &script,
            serde_json::to_vec(&json!({
                "agent-basic-runtime": replies,
                "eval-state-research": replies,
                "eval-state-support": replies,
            }))
            .unwrap(),
        )
        .unwrap();
        Self {
            root,
            binary,
            workspace_root,
            workspace_binary,
            temporary,
            script,
        }
    }
    pub fn environment(&self, name: &str) -> Vec<(String, String)> {
        vec![
            ("ADAM_MOCK_SCRIPT".into(), self.script.display().to_string()),
            (
                "ADAM_MOCK_CAPTURE".into(),
                self.temporary
                    .path()
                    .join(format!("{name}.requests.jsonl"))
                    .display()
                    .to_string(),
            ),
            ("ADAM_STORE".into(), "sqlite".into()),
            ("ADAM_FROZEN_ARTIFACTS".into(), "0".into()),
            ("ADAM_TELEMETRY_DISABLED".into(), "1".into()),
        ]
    }
    pub async fn dev(&self) -> DevSupervisor {
        let binary = self.binary.clone();
        let mut environment = self.environment("dev");
        environment.extend([
            ("ADAM_DEV_STATE_DIR".into(), String::new()),
            (
                "ADAM_DB".into(),
                self.root.join(".adam/adam.db").display().to_string(),
            ),
        ]);
        DevSupervisor::start(
            self.root.clone(),
            "agent-basic-runtime-agent".into(),
            "127.0.0.1:0".parse().unwrap(),
            Box::new(move || Ok(binary.clone())),
            WorkerLaunch {
                args: WorkerLaunch::serve_dev().args,
                extra_env_fn: Box::new(move |_| environment.clone()),
            },
        )
        .await
        .expect("real dev supervisor starts a linked server")
    }
    pub fn options(&self, name: &str, workspace: bool) -> SpawnTargetOptions {
        let root = if workspace {
            &self.workspace_root
        } else {
            &self.root
        };
        let binary = if workspace {
            &self.workspace_binary
        } else {
            &self.binary
        };
        let mut options = SpawnTargetOptions::new(root).binary(binary);
        options.health_timeout = Duration::from_secs(30);
        options.env = self.environment(name);
        // These hostile ambient choices must not escape the spawner's exact owned state.
        options.env.extend([
            (
                "ADAM_DB".into(),
                self.root.join(".adam/adam.db").display().to_string(),
            ),
            ("ADAM_DEV_STATE_DIR".into(), self.root.display().to_string()),
            ("ADAM_GENERATION".into(), "foreign-dev-generation".into()),
        ]);
        if workspace {
            options.serve_args.push("--workspace".into());
        }
        options
    }
    pub async fn eval(&self, name: &str, workspace: bool) -> SpawnedTarget {
        spawn_target(self.options(name, workspace))
            .await
            .expect("real eval server is healthy")
    }
}

fn binary_digest(path: &Path) -> String {
    let mut file = std::fs::File::open(path).unwrap();
    let mut digest = Sha256::new();
    let mut buffer = [0; 65_536];
    loop {
        let read = file.read(&mut buffer).unwrap();
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
    }
    format!("{:x}", digest.finalize())
}

pub fn client(url: &str) -> Client {
    Client::new(ClientOptions::new(url))
}
pub async fn create(url: &str, message: &str) -> ClientSession {
    let created = client(url)
        .sessions
        .create(UserContent::text(message), SendTurnOptions::default())
        .await
        .unwrap();
    let result = created.response.result::<Value>().await.unwrap();
    assert_eq!(result.message.as_deref(), Some(REPLY));
    created.session
}
pub async fn continued(session: &ClientSession, message: &str) {
    let response = session
        .send(UserContent::text(message), SendTurnOptions::default())
        .await
        .unwrap();
    assert_eq!(
        response.result::<Value>().await.unwrap().message.as_deref(),
        Some(REPLY)
    );
}
pub async fn rejects_foreign(url: &str, id: &str) {
    let session = client(url).sessions.attach(id, None).unwrap();
    assert!(
        session.snapshot(None).await.is_err(),
        "foreign session must not exist in another journal"
    );
}
pub fn owner(root: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(root.join("owner.json")).unwrap()).unwrap()
}
pub fn assert_owned(target: &SpawnedTarget, app_root: &Path) -> PathBuf {
    let root = target
        .state_directory()
        .expect("eval owns runtime state")
        .to_path_buf();
    assert_eq!(
        root.parent(),
        Some(app_root.join(".adam/eval-servers").as_path())
    );
    let record = owner(&root);
    assert_eq!(record["version"], 1);
    assert_eq!(record["runnerPid"], std::process::id());
    assert_eq!(record["childPid"], target.pid().unwrap());
    assert_eq!(record["group"], target.pid().unwrap());
    assert_eq!(
        record["runId"],
        root.file_name().unwrap().to_string_lossy().as_ref()
    );
    assert_eq!(
        record["generation"],
        format!("eval-{}", record["runId"].as_str().unwrap())
    );
    assert!(!record["token"].as_str().unwrap().is_empty());
    root
}
pub fn assert_artifacts(root: &Path, expected_app_root: &Path) {
    let artifact = std::fs::canonicalize(root.join(".adam")).unwrap();
    assert!(artifact.join("adam.db").is_file());
    let manifest: Value = serde_json::from_slice(
        &std::fs::read(artifact.join("compile/compiled-agent-manifest.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(
        Path::new(manifest["appRoot"].as_str().unwrap()),
        expected_app_root,
        "isolated artifacts must retain the real canonical authored application root",
    );
    assert_eq!(
        Path::new(manifest["agentRoot"].as_str().unwrap()),
        expected_app_root.join("agent"),
        "runtime storage must not become the authored agent root",
    );
    let metadata: Value = serde_json::from_slice(
        &std::fs::read(artifact.join("compile/compile-metadata.json")).unwrap(),
    )
    .unwrap();
    for digest in [
        &metadata["compile"]["manifest"],
        &metadata["compile"]["moduleMap"],
        &metadata["discovery"]["manifest"],
        &metadata["discovery"]["diagnostics"],
    ] {
        let recorded = Path::new(digest["path"].as_str().unwrap());
        let resolved = if recorded.is_absolute() {
            recorded.to_path_buf()
        } else {
            expected_app_root.join(recorded)
        };
        let path = std::fs::canonicalize(resolved).unwrap();
        assert!(
            path.starts_with(&artifact),
            "receipt must name this runtime's artifacts: {path:?}"
        );
        assert!(path.is_file());
        assert_eq!(
            format!("{:x}", Sha256::digest(std::fs::read(&path).unwrap())),
            digest["sha256"].as_str().unwrap()
        );
    }
}
pub fn snapshot(root: &Path) -> BTreeMap<PathBuf, String> {
    fn visit(root: &Path, path: &Path, out: &mut BTreeMap<PathBuf, String>) {
        if !path.is_dir() {
            return;
        }
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                visit(root, &path, out);
            } else if entry.file_type().unwrap().is_file() {
                out.insert(
                    path.strip_prefix(root).unwrap().into(),
                    format!("{:x}", Sha256::digest(std::fs::read(&path).unwrap())),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    visit(root, root, &mut out);
    out
}
pub async fn wait_for(what: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out observing {what}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}
pub async fn traces(root: &Path) {
    wait_for("actual local trace segment", || {
        !snapshot(&root.join(".adam/traces/v1")).is_empty()
    })
    .await;
}
pub fn alive(pid: i32) -> bool {
    // SAFETY: signal zero observes only a test-owned process/group; EPERM is conservatively live.
    unsafe {
        libc::kill(pid, 0) == 0
            || std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
}
pub async fn abandoned_runner() {
    let binary = required("ADAM_EVAL_STATE_BINARY");
    let root = required("ADAM_EVAL_STATE_APP_ROOT");
    let script = required("ADAM_EVAL_STATE_RUNNER_SCRIPT");
    let mut options = SpawnTargetOptions::new(root).binary(binary);
    options.env = vec![
        ("ADAM_MOCK_SCRIPT".into(), script.display().to_string()),
        ("ADAM_FROZEN_ARTIFACTS".into(), "0".into()),
    ];
    let target = spawn_target(options).await.unwrap();
    let _session = create(
        target.url(),
        "A real child-runner session exists before runner exit",
    )
    .await;
    let payload = json!({"root":target.state_directory().unwrap(),"child":target.pid().unwrap()});
    let output = PathBuf::from(std::env::var_os(ABANDONED_RUNNER_ENV).unwrap());
    std::fs::write(&output, serde_json::to_vec(&payload).unwrap()).unwrap();
    // Deliberately skip Drop like a crashed runner; the outer process owns the recorded child.
    std::process::exit(0);
}
