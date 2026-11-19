//! Native ownership of one private download and one recoverable fast-forward pull.
use crate::credential_boundary::cleanup_error;
use adam_definitions::{
    BoxError,
    context::CancelToken,
    sandbox::{
        SandboxCommandResult, SandboxCredentialCommandSession, SandboxRunOptions,
        SandboxWorkspaceMutationLease,
    },
};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

const FETCH_HELPER: &str = include_str!("fetch_private.py");
const HELPER: &str = include_str!("pull_private.py");

fn source(body: &str) -> String {
    [
        "__name__ = 'adam_pull_private'",
        crate::PRIVATE_GIT_COMMON,
        FETCH_HELPER,
        HELPER,
        body,
    ]
    .join("\n")
}

pub(crate) struct PullTransaction {
    handle: Arc<dyn SandboxCredentialCommandSession>,
    cwd: String,
    command: crate::git_pull_input::GitPullCommand,
    invocation: Value,
    snapshot: Mutex<Option<Value>>,
    graph: Mutex<Option<(String, String)>>,
    mutation: Mutex<Option<Arc<dyn SandboxWorkspaceMutationLease>>>,
    applying: AtomicBool,
}

impl PullTransaction {
    pub fn new(
        handle: Arc<dyn SandboxCredentialCommandSession>,
        cwd: &str,
        source_relative: &str,
        command: crate::git_pull_input::GitPullCommand,
        session: &str,
        tool: &str,
        call: &str,
    ) -> Result<Arc<Self>, BoxError> {
        fn coordinate(value: &str) -> Result<String, BoxError> {
            if value.is_empty() || value.len() > 120 {
                return Err("Pull invocation identity exceeds its supported bound.".into());
            }
            Ok(value
                .as_bytes()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect())
        }
        let dispatch = format!(
            "{}/fetch-dispatch/{}/{}/{}",
            handle.control_path(),
            coordinate(session)?,
            coordinate(tool)?,
            coordinate(call)?
        );
        let invocation = json!({"session":session,"tool":tool,"call":call,"parentScope":handle.parent_scope_id(),
            "dispatch":dispatch,"control":handle.control_path(),"workspace":handle.session().resolve_path(""),"sourceRelative":source_relative,
            "owner":{"session":session,"tool":tool,"call":call,"parentScope":handle.parent_scope_id(),"nonce":uuid::Uuid::new_v4().to_string()}});
        Ok(Arc::new(Self {
            handle,
            cwd: cwd.into(),
            command,
            invocation,
            snapshot: Mutex::new(None),
            graph: Mutex::new(None),
            mutation: Mutex::new(None),
            applying: AtomicBool::new(false),
        }))
    }

    pub async fn snapshot(&self, abort: &CancelToken) -> Result<(), BoxError> {
        self.acquire().await?;
        let result = self.helper("snapshot", None, Some(abort.clone())).await;
        // This phase reads the source only. Its exact native pause is releasable on refusal.
        self.release().await?;
        let result = result?;
        let stage = result
            .get("stage")
            .cloned()
            .ok_or("Missing private pull snapshot.")?;
        if result["state"] != "snapshotted"
            || stage["version"].as_u64() != Some(3)
            || stage["root"].as_str() != Some(format!("{}/pull", self.cwd).as_str())
            || stage["workspace"] != self.invocation["workspace"]
            || stage["binding"]["sourceRelative"] != self.invocation["sourceRelative"]
            || stage["binding"]["operation"] != "pull"
            || stage["binding"]["argv"] != json!(self.command.argv)
            || stage["binding"]["reference"] != self.command.reference
            || stage["binding"]["url"] != self.command.url
        {
            return Err("Invalid private pull snapshot.".into());
        }
        *self.snapshot.lock() = Some(stage);
        Ok(())
    }

    pub async fn fetch(
        &self,
        environment: BTreeMap<String, String>,
        abort: &CancelToken,
    ) -> Result<SandboxCommandResult, BoxError> {
        let result = self
            .helper("fetch", Some(environment), Some(abort.clone()))
            .await?;
        let exit_code = result["exitCode"]
            .as_i64()
            .and_then(|code| i32::try_from(code).ok())
            .ok_or("Invalid private pull status.")?;
        if exit_code == 0 {
            let accepted = result["accepted"]
                .as_str()
                .filter(|value| {
                    value.len() == 40
                        && value
                            .bytes()
                            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
                })
                .ok_or("Invalid pulled commit identity.")?;
            let digest = result["graphDigest"]
                .as_str()
                .filter(|value| {
                    value.len() == 64
                        && value
                            .bytes()
                            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
                })
                .ok_or("Invalid pull graph identity.")?;
            *self.graph.lock() = Some((accepted.into(), digest.into()));
        }
        Ok(SandboxCommandResult {
            exit_code,
            stdout: result["stdout"]
                .as_str()
                .ok_or("Invalid pull output.")?
                .into(),
            stderr: result["stderr"]
                .as_str()
                .ok_or("Invalid pull output.")?
                .into(),
        })
    }

    /// Called only after exact credential-overlay removal has positively completed.
    pub async fn apply(&self) -> Result<(), BoxError> {
        if self.graph.lock().is_none() {
            return Err("A validated pull graph is required before local apply.".into());
        }
        self.acquire().await?;
        self.applying.store(true, Ordering::SeqCst);
        let result = self.helper("apply", None, None).await?;
        match result["state"].as_str() {
            Some("committed") => {
                self.applying.store(false, Ordering::SeqCst);
                self.release().await
            }
            Some("refused_before_write") => {
                self.applying.store(false, Ordering::SeqCst);
                self.release().await?;
                Err("The source repository or requested fast-forward was refused before writes. Its bytes were preserved; inspect the original call before issuing another pull.".into())
            }
            _ => Err(cleanup_error()),
        }
    }

    pub async fn reconcile(&self) -> Result<(), BoxError> {
        if self.mutation.lock().is_none() {
            return Ok(());
        }
        if self.applying.load(Ordering::SeqCst) {
            let result = self
                .helper("repair", None, None)
                .await
                .map_err(|_| cleanup_error())?;
            if result["state"] != "repaired" {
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
            .ok_or("Pull requires provider-owned workspace mutation isolation.")?;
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
        environment: Option<BTreeMap<String, String>>,
        abort: Option<CancelToken>,
    ) -> Result<Value, BoxError> {
        let mut input = self.invocation.clone();
        let graph = self.graph.lock().clone();
        input.as_object_mut().ok_or("Invalid native pull identity.")?.extend(json!({
            "action":action,"root":format!("{}/pull",self.cwd),"url":self.command.url,"reference":self.command.reference,
            "expected":self.snapshot.lock().clone(),"accepted":graph.as_ref().map(|value|&value.0),"graphDigest":graph.as_ref().map(|value|&value.1),"environment":environment
        }).as_object().ok_or("Invalid native pull request.")?.clone());
        let result=self.handle.session().run(SandboxRunOptions{
            cmd:"/usr/bin/python3".into(), args:vec!["-I".into(),"-c".into(),source("pull_entry()")],
            cwd:Some(self.cwd.clone()),stdin:Some(serde_json::to_vec(&input)?.into()),
            timeout_ms:Some(match action{"fetch"=>300_000,"repair"=>5_000,_=>20_000}),abort,..Default::default()
        }).await.map_err(|_|"Private Git pull could not be confirmed. Its original dispatch will not be repeated.")?;
        if result.exit_code != 0
            || result.stdout.len()
                > if action == "snapshot" {
                    2 * 1024 * 1024
                } else {
                    200_000
                }
        {
            return Err("Private Git pull or import was refused. Inspect the original call before issuing a new pull.".into());
        }
        serde_json::from_str(&result.stdout).map_err(|_| "Invalid private pull result.".into())
    }
}

#[cfg(test)]
#[path = "pull_transaction_native.rs"]
mod native_tests;
#[cfg(test)]
#[path = "pull_transaction_tests.rs"]
mod tests;
