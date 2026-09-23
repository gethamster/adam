//! Prewarms backend sandbox templates under the per-template lock
//! (`execution/sandbox/prewarm.ts`).
//!
//! eve's `prewarmSandboxes` also walks the compiled agent graph to discover which nodes need a
//! template (`collectPrewarmTargets`, `prewarmAppSandboxes`, `prewarmBuiltAppSandboxes`). That
//! walk needs the compiled manifest and resolved agent graph, which live in `adam-compiler` and
//! `adam-runtime` — crates `adam-sandbox` must not depend on (see `xtask check-deps`). This
//! module ports the backend-agnostic core: given an already-resolved list of prewarm targets
//! (one per sandboxed node, with its backend, label and `SandboxBackendPrewarmInput`), it drives
//! `backend.prewarm(...)` under [`crate::template_prewarm_lock`], aggregates the reused/built
//! counts, and reports progress. The graph walk that produces the target list is adam-runtime's
//! job, calling back into this function.

use std::sync::Arc;

use adam_definitions::BoxError;
use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendPrewarmInput, SandboxBackendPrewarmResult, SandboxLogFn,
};
use futures::stream::{FuturesUnordered, StreamExt};

use crate::template_prewarm_lock::{
    PrewarmLockClock, SandboxTemplatePrewarmLockInput, with_sandbox_template_prewarm_lock,
};

/// One sandbox template to prewarm.
pub struct PrewarmTarget {
    pub backend: Arc<dyn SandboxBackend>,
    /// Human-readable label (usually the node id) for progress logs.
    pub label: String,
    pub input: SandboxBackendPrewarmInput,
}

/// Outcome of prewarming a batch of templates.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PrewarmSummary {
    pub total: usize,
    pub reused: usize,
}

impl PrewarmSummary {
    pub fn built(&self) -> usize {
        self.total - self.reused
    }
}

/// Prewarms every target's template, in parallel, each under its own per-template lock.
pub async fn prewarm_sandboxes(
    app_root: &str,
    mut targets: Vec<PrewarmTarget>,
    log: Option<SandboxLogFn>,
    clock: &dyn PrewarmLockClock,
) -> Result<PrewarmSummary, BoxError> {
    if targets.is_empty() {
        return Ok(PrewarmSummary::default());
    }
    targets.sort_by(|a, b| a.label.cmp(&b.label));
    let total = targets.len();

    if let Some(log) = &log {
        log(&format!(
            "adam: initializing {}...",
            format_template_count(total)
        ));
    }

    let mut pending: FuturesUnordered<_> = targets
        .into_iter()
        .map(|target| prewarm_one(app_root.to_string(), target, clock, log.clone()))
        .collect();

    let mut reused = 0usize;
    while let Some(result) = pending.next().await {
        if result?.reused {
            reused += 1;
        }
    }

    if let Some(log) = &log {
        log(&format!(
            "adam: initialized {} ({reused} reused, {} built).",
            format_template_count(total),
            total - reused
        ));
    }

    Ok(PrewarmSummary { total, reused })
}

async fn prewarm_one(
    app_root: String,
    target: PrewarmTarget,
    clock: &dyn PrewarmLockClock,
    log: Option<SandboxLogFn>,
) -> Result<SandboxBackendPrewarmResult, BoxError> {
    let backend_name = target.backend.name().to_string();
    let label = target.label.clone();
    let template_key = target.input.template_key.clone();
    let mut input = target.input;

    if let Some(outer) = log.clone() {
        let prefix_label = label.clone();
        let prefix_backend = backend_name.clone();
        input.log = Some(Arc::new(move |message: &str| {
            if !should_log_sandbox_prewarm_progress(message) {
                return;
            }
            outer(&format!(
                "adam: sandbox template \"{prefix_label}\" ({prefix_backend}): {message}"
            ));
        }));
    }

    let backend = target.backend;
    let lock_input = SandboxTemplatePrewarmLockInput {
        app_root: &app_root,
        backend_name: &backend_name,
        template_key: &template_key,
        log: log.clone(),
    };

    let result =
        with_sandbox_template_prewarm_lock(lock_input, clock, || backend.prewarm(input)).await;
    if let Err(error) = &result
        && let Some(log) = &log
    {
        log(&format!(
            "adam: failed to initialize sandbox template \"{label}\" on backend \"{backend_name}\": {error}"
        ));
    }
    result
}

/// Backend progress worth surfacing in the build log (`shouldLogSandboxPrewarmProgress`): cache
/// probes ("checking …") and reuse notices ("reusing …") are noise on a warm build.
pub fn should_log_sandbox_prewarm_progress(message: &str) -> bool {
    !message.starts_with("checking ") && !message.starts_with("reusing ")
}

fn format_template_count(count: usize) -> String {
    format!(
        "{count} sandbox {}",
        if count == 1 { "template" } else { "templates" }
    )
}

#[cfg(test)]
mod tests {
    use adam_definitions::BoxFuture;
    use adam_definitions::sandbox::{
        SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendRuntimeContext,
    };
    use parking_lot::Mutex;

    use super::*;
    use crate::template_prewarm_lock::TokioPrewarmLockClock;

    struct RecordingBackend {
        name: &'static str,
        reused: bool,
        calls: Arc<Mutex<Vec<String>>>,
    }
    impl SandboxBackend for RecordingBackend {
        fn name(&self) -> &str {
            self.name
        }
        fn create(
            &self,
            _input: SandboxBackendCreateInput,
        ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
            Box::pin(async { Err("unused".into()) })
        }
        fn prewarm(
            &self,
            input: SandboxBackendPrewarmInput,
        ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
            self.calls.lock().push(input.template_key.clone());
            let reused = self.reused;
            Box::pin(async move { Ok(SandboxBackendPrewarmResult { reused }) })
        }
    }

    fn runtime_context() -> SandboxBackendRuntimeContext {
        SandboxBackendRuntimeContext {
            app_root: "/app".into(),
        }
    }

    #[tokio::test]
    async fn empty_targets_short_circuit() {
        let dir = tempfile::tempdir().unwrap();
        let summary = prewarm_sandboxes(
            dir.path().to_str().unwrap(),
            vec![],
            None,
            &TokioPrewarmLockClock,
        )
        .await
        .unwrap();
        assert_eq!(summary, PrewarmSummary::default());
    }

    #[tokio::test]
    async fn aggregates_reused_and_built_counts() {
        let dir = tempfile::tempdir().unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let targets = vec![
            PrewarmTarget {
                backend: Arc::new(RecordingBackend {
                    name: "docker",
                    reused: true,
                    calls: calls.clone(),
                }),
                label: "root".into(),
                input: SandboxBackendPrewarmInput {
                    template_key: "tpl-a".into(),
                    bootstrap: None,
                    log: None,
                    runtime_context: runtime_context(),
                    seed_files: vec![],
                },
            },
            PrewarmTarget {
                backend: Arc::new(RecordingBackend {
                    name: "docker",
                    reused: false,
                    calls: calls.clone(),
                }),
                label: "worker".into(),
                input: SandboxBackendPrewarmInput {
                    template_key: "tpl-b".into(),
                    bootstrap: None,
                    log: None,
                    runtime_context: runtime_context(),
                    seed_files: vec![],
                },
            },
        ];

        let summary = prewarm_sandboxes(
            dir.path().to_str().unwrap(),
            targets,
            None,
            &TokioPrewarmLockClock,
        )
        .await
        .unwrap();
        assert_eq!(summary.total, 2);
        assert_eq!(summary.reused, 1);
        assert_eq!(summary.built(), 1);
        let mut seen = calls.lock().clone();
        seen.sort();
        assert_eq!(seen, vec!["tpl-a".to_string(), "tpl-b".to_string()]);
    }

    #[tokio::test]
    async fn propagates_backend_prewarm_failure() {
        struct FailingBackend;
        impl SandboxBackend for FailingBackend {
            fn name(&self) -> &str {
                "docker"
            }
            fn create(
                &self,
                _input: SandboxBackendCreateInput,
            ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, BoxError>> {
                Box::pin(async { Err("unused".into()) })
            }
            fn prewarm(
                &self,
                _input: SandboxBackendPrewarmInput,
            ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, BoxError>> {
                Box::pin(async { Err("boom".into()) })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let targets = vec![PrewarmTarget {
            backend: Arc::new(FailingBackend),
            label: "root".into(),
            input: SandboxBackendPrewarmInput {
                template_key: "tpl-fail".into(),
                bootstrap: None,
                log: None,
                runtime_context: runtime_context(),
                seed_files: vec![],
            },
        }];
        let result = prewarm_sandboxes(
            dir.path().to_str().unwrap(),
            targets,
            None,
            &TokioPrewarmLockClock,
        )
        .await;
        assert!(result.is_err());
    }
}
