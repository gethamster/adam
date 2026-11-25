//! Retain a mutation call's dispatch intent in provider-private, exact-parent control storage.
use adam_definitions::{
    BoxError,
    sandbox::{SandboxCredentialCommandSession, SandboxRunOptions},
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

pub(crate) struct RepositoryMutationDispatch {
    handle: Arc<dyn SandboxCredentialCommandSession>,
    path: String,
    requested: AtomicBool,
}

impl RepositoryMutationDispatch {
    pub fn new(
        handle: Arc<dyn SandboxCredentialCommandSession>,
        session: &str,
        tool: &str,
        call: &str,
    ) -> Result<Self, BoxError> {
        fn coordinate(value: &str) -> Result<String, BoxError> {
            if value.is_empty() || value.len() > 120 {
                return Err(
                    "GitHub mutation invocation identity exceeds its supported bound.".into(),
                );
            }
            Ok(value
                .as_bytes()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect())
        }
        // Existing create intents keep their original namespace and coordinate encoding.
        let path = format!(
            "{}/pr-dispatch/{}/{}/{}",
            handle.control_path(),
            coordinate(session)?,
            coordinate(tool)?,
            coordinate(call)?
        );
        Ok(Self {
            handle,
            path,
            requested: AtomicBool::new(false),
        })
    }
    pub fn requested(&self) -> bool {
        self.requested.load(Ordering::SeqCst)
    }
    pub async fn check(&self) -> Result<(), BoxError> {
        self.record(false).await
    }
    pub async fn request(&self) -> Result<(), BoxError> {
        self.requested.store(true, Ordering::SeqCst);
        self.record(true).await
    }
    async fn record(&self, request: bool) -> Result<(), BoxError> {
        let result = self
            .handle
            .session()
            .run(SandboxRunOptions {
                cmd: "/usr/bin/python3".into(),
                args: vec![
                    "-I".into(),
                    "-c".into(),
                    crate::signed_transaction::DISPATCH.into(),
                    self.path.clone(),
                    if request { "publish" } else { "check" }.into(),
                ],
                timeout_ms: Some(10_000),
                ..Default::default()
            })
            .await
            .map_err(
                |_| "Could not confirm the private GitHub mutation dispatch record; no new request was started.",
            )?;
        if result.exit_code != 0 {
            return Err("This GitHub mutation call may already have started. Inspect remote state before making a new call; its original dispatch will not repeat.".into());
        }
        Ok(())
    }
}
