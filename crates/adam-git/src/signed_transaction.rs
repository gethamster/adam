//! Exact native ownership of one private signed-commit snapshot and local metadata transaction.
use crate::credential_boundary::cleanup_error;
use adam_definitions::{
    BoxError,
    context::CancelToken,
    sandbox::{SandboxCredentialCommandSession, SandboxRunOptions, SandboxWorkspaceMutationLease},
};
use parking_lot::Mutex;
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

const HELPER: &str = include_str!("signed_private.py");
const REPEATED: &str = "This signed-commit call may already have published. Its original dispatch is retained; inspect remote state before making a new call.";

pub(crate) struct SignedTransaction {
    handle: Arc<dyn SandboxCredentialCommandSession>,
    root: String,
    workspace: String,
    source_relative: String,
    input: crate::signed_commit::SignedCommitInput,
    dispatch: String,
    owner: serde_json::Value,
    snapshot: Mutex<Option<serde_json::Value>>,
    mutation: Mutex<Option<Arc<dyn SandboxWorkspaceMutationLease>>>,
    publication_requested: AtomicBool,
    applying: AtomicBool,
    accepted: Mutex<Option<String>>,
}

impl SignedTransaction {
    pub fn new(
        handle: Arc<dyn SandboxCredentialCommandSession>,
        cwd: &str,
        source_relative: &str,
        input: &crate::signed_commit::SignedCommitInput,
        session: &str,
        tool: &str,
        call: &str,
    ) -> Result<Arc<Self>, BoxError> {
        fn coordinate(value: &str) -> Result<String, BoxError> {
            if value.is_empty() || value.len() > 120 {
                return Err(
                    "Signed-commit invocation identity exceeds its supported bound.".into(),
                );
            }
            Ok(value
                .as_bytes()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect())
        }
        let dispatch = format!(
            "{}/signed-dispatch/{}/{}/{}",
            handle.control_path(),
            coordinate(session)?,
            coordinate(tool)?,
            coordinate(call)?
        );
        let owner = json!({"parentScope":handle.parent_scope_id(),"session":session,"tool":tool,"call":call,"nonce":uuid::Uuid::new_v4().to_string()});
        Ok(Arc::new(Self {
            workspace: handle.session().resolve_path(""),
            owner,
            handle,
            root: format!("{cwd}/signed"),
            source_relative: source_relative.into(),
            input: input.clone(),
            dispatch,
            snapshot: Mutex::new(None),
            mutation: Mutex::new(None),
            publication_requested: AtomicBool::new(false),
            applying: AtomicBool::new(false),
            accepted: Mutex::new(None),
        }))
    }

    pub async fn snapshot(&self, abort: &CancelToken) -> Result<(), BoxError> {
        self.dispatch_record(false).await?;
        self.acquire().await?;
        let result = self.helper("snapshot", None, Some(abort.clone())).await;
        // A snapshot does not mutate shared state. It can release its exact pause even on refusal.
        self.release().await?;
        let output = result?;
        if output.get("state").and_then(serde_json::Value::as_str) != Some("snapshotted") {
            return Err("Invalid private signed-commit snapshot.".into());
        }
        let value = output
            .get("stage")
            .cloned()
            .ok_or("Missing private signed-commit snapshot.")?;
        if value["version"].as_u64() != Some(2)
            || value["workspace"].as_str() != Some(self.workspace.as_str())
            || value["binding"]["sourceRelative"].as_str() != Some(self.source_relative.as_str())
            || value["worktree"].as_str() != Some(format!("{}/worktree", self.root).as_str())
            || value["metadata"].as_str() != Some(format!("{}/metadata", self.root).as_str())
            || value["index"].as_str() != Some(format!("{}/metadata/index", self.root).as_str())
            || !value["gitExecPath"]
                .as_str()
                .is_some_and(|path| path.starts_with('/') && !path.chars().any(char::is_control))
        {
            return Err("Inconsistent private signed-commit snapshot.".into());
        }
        *self.snapshot.lock() = Some(value);
        Ok(())
    }

    pub fn working_directory(&self) -> Result<String, BoxError> {
        self.snapshot
            .lock()
            .as_ref()
            .map(|value| value["worktree"].as_str().unwrap_or_default().to_string())
            .ok_or_else(|| "Signed-commit snapshot is missing.".into())
    }
    pub fn environment(
        &self,
        mut environment: BTreeMap<String, String>,
    ) -> Result<BTreeMap<String, String>, BoxError> {
        let snapshot = self.snapshot.lock();
        let value = snapshot
            .as_ref()
            .ok_or("Signed-commit snapshot is missing.")?;
        for (key, value) in [
            ("GIT_DIR", value["metadata"].as_str().unwrap_or_default()),
            (
                "GIT_WORK_TREE",
                value["worktree"].as_str().unwrap_or_default(),
            ),
            (
                "GIT_INDEX_FILE",
                value["index"].as_str().unwrap_or_default(),
            ),
            (
                "GIT_EXEC_PATH",
                value["gitExecPath"].as_str().unwrap_or_default(),
            ),
            (
                "GIT_COMMON_DIR",
                value["metadata"].as_str().unwrap_or_default(),
            ),
            ("GIT_OBJECT_DIRECTORY", ""),
        ] {
            environment.insert(key.into(), value.into());
        }
        // An inherited object override must be absent, rather than an empty path interpreted by Git.
        environment.remove("GIT_OBJECT_DIRECTORY");
        environment.insert("GIT_NO_REPLACE_OBJECTS".into(), "1".into());
        Ok(environment)
    }
    pub fn publication_requested(&self) -> bool {
        self.publication_requested.load(Ordering::SeqCst)
    }
    pub async fn before_publish(&self) -> Result<(), BoxError> {
        self.publication_requested.store(true, Ordering::SeqCst);
        self.dispatch_record(true).await
    }

    pub async fn apply(&self, accepted: &str) -> Result<(), BoxError> {
        self.acquire().await?;
        *self.accepted.lock() = Some(accepted.to_string());
        self.applying.store(true, Ordering::SeqCst);
        let result = self.helper("apply", Some(accepted), None).await?;
        match result.get("state").and_then(serde_json::Value::as_str) {
            Some("committed") => {
                self.applying.store(false, Ordering::SeqCst);
                self.release().await
            }
            Some("refused_before_write") => {
                self.applying.store(false, Ordering::SeqCst);
                self.release().await?;
                Err("The signed commit was published, but the local index or worktree changed. Local bytes were preserved; inspect remote state before retrying.".into())
            }
            _ => Err(cleanup_error()),
        }
    }
    pub async fn reconcile(&self) -> Result<(), BoxError> {
        if self.mutation.lock().is_none() {
            return Ok(());
        }
        if self.applying.load(Ordering::SeqCst) {
            let accepted = self.accepted.lock().clone();
            let result = self
                .helper("repair", accepted.as_deref(), None)
                .await
                .map_err(|_| cleanup_error())?;
            if result.get("state").and_then(serde_json::Value::as_str) != Some("repaired") {
                return Err(cleanup_error());
            }
            self.applying.store(false, Ordering::SeqCst);
        }
        self.release().await
    }
    async fn acquire(&self) -> Result<(), BoxError> {
        if self.mutation.lock().is_some() {
            return Err(cleanup_error());
        }
        let lease = self
            .handle
            .acquire_workspace_mutation_lease()
            .await?
            .ok_or("Signed commits require provider-owned workspace mutation isolation.")?;
        *self.mutation.lock() = Some(Arc::from(lease));
        Ok(())
    }
    async fn release(&self) -> Result<(), BoxError> {
        let lease = self.mutation.lock().clone();
        if let Some(lease) = lease {
            lease.close().await.map_err(|_| cleanup_error())?;
            let mut current = self.mutation.lock();
            if current
                .as_ref()
                .is_some_and(|value| Arc::ptr_eq(value, &lease))
            {
                *current = None;
            }
        }
        Ok(())
    }
    async fn helper(
        &self,
        action: &str,
        accepted: Option<&str>,
        abort: Option<CancelToken>,
    ) -> Result<serde_json::Value, BoxError> {
        let input = json!({"action":action,"root":self.root,"workspace":self.workspace,"sourceRelative":self.source_relative,"branch":self.input.branch,
            "signedInput":self.input,"control":self.handle.control_path(),"dispatch":self.dispatch,"owner":self.owner,"expected":self.snapshot.lock().clone(),"accepted":accepted});
        let result = self
            .handle
            .session()
            .run(SandboxRunOptions {
                cmd: "/usr/bin/python3".into(),
                args: vec![
                    "-I".into(),
                    "-c".into(),
                    [crate::PRIVATE_GIT_COMMON, HELPER].join("\n"),
                ],
                stdin: Some(serde_json::to_vec(&input)?.into()),
                timeout_ms: Some(if matches!(action, "repair" | "check" | "publish") {
                    5_000
                } else {
                    20_000
                }),
                abort,
                ..Default::default()
            })
            .await
            .map_err(|_| "Private signed-commit transaction could not be confirmed.")?;
        if result.exit_code != 0
            || result.stdout.len()
                > if action == "snapshot" {
                    2 * 1024 * 1024
                } else {
                    16_384
                }
        {
            return Err("Private signed-commit snapshot or transaction was refused.".into());
        }
        serde_json::from_str(&result.stdout)
            .map_err(|_| "Invalid private signed-commit transaction result.".into())
    }
    async fn dispatch_record(&self, publish: bool) -> Result<(), BoxError> {
        let action = if publish { "publish" } else { "check" };
        let result = self
            .helper(action, None, None)
            .await
            .map_err(|_| REPEATED)?;
        if result["state"] != if publish { "requested" } else { "checked" } {
            return Err(REPEATED.into());
        }
        Ok(())
    }
}

pub(crate) const DISPATCH: &str = r#"import os,sys
path,action=sys.argv[1:]
base=path
for _ in range(3): base=os.path.dirname(base)
count=0
if os.path.exists(base):
 for root,dirs,files in os.walk(base):
  count+=len(dirs)+len(files)
  if count>=4096: raise SystemExit(71)
parent=os.path.dirname(base)
fd=os.open(parent,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
try:
 for name in path[len(parent)+1:].split('/'):
  try: os.mkdir(name,0o700,dir_fd=fd)
  except FileExistsError: pass
  child=os.open(name,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW,dir_fd=fd)
  os.fsync(fd)
  os.close(fd)
  fd=child
 os.fsync(fd)
finally: os.close(fd)
marker=path+'/publication-requested'
if os.path.lexists(marker): raise SystemExit(72)
if action=='publish':
 fd=os.open(marker,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
 with os.fdopen(fd,'wb') as out:
  out.write(b'publication may have started\n'); out.flush(); os.fsync(out.fileno())
 directory=os.open(path,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
 try: os.fsync(directory)
 finally: os.close(directory)
"#;

#[cfg(test)]
#[path = "signed_transaction_native.rs"]
mod native_tests;

#[cfg(test)]
#[path = "signed_transaction_tests.rs"]
mod tests;
