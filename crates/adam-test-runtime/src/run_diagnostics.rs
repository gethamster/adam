//! Bounded lifecycle diagnostics for failed test captures; never include inputs or outputs.
use adam_workflow::{Engine, ListRunsParams};
use std::{sync::Arc, time::Duration};

pub(crate) struct RunDiagnostics {
    pub engine: Arc<Engine>,
    pub session_id: String,
}
impl RunDiagnostics {
    pub async fn describe(&self) -> String {
        let snapshot = async {
            let page = self
                .engine
                .store()
                .list_runs(ListRunsParams {
                    limit: 100,
                    ..Default::default()
                })
                .await;
            match page {
                Ok(page) => {
                    let runs: Vec<_> = page.data.into_iter().map(|run| {
                        serde_json::json!({
                            "runId": run.run_id,
                            "workflow": run.workflow_name,
                            "registered": self.engine.registry().get(&run.workflow_name).is_some(),
                            "status": run.status,
                            "errorCode": run.error_code,
                            "errorName": run.error.and_then(|error| error.name),
                        })
                    }).collect();
                    serde_json::json!({"sessionId": self.session_id, "runs": runs}).to_string()
                }
                Err(_) => "run diagnostics unavailable: store read failed".into(),
            }
        };
        tokio::time::timeout(Duration::from_millis(250), snapshot)
            .await
            .unwrap_or_else(|_| "run diagnostics unavailable: store read timed out".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_workflow::{EngineConfig, MemoryStore, WorkflowRegistry};
    #[tokio::test]
    async fn reports_lifecycle_and_missing_registration_without_inputs_or_outputs() {
        let engine = Engine::new(
            Arc::new(MemoryStore::new()),
            WorkflowRegistry::new(),
            EngineConfig::for_deployment("diagnostics"),
        );
        let missing = engine
            .start(
                "workflow//missing",
                serde_json::json!({"private":"input-must-not-appear"}),
                Default::default(),
            )
            .await
            .unwrap();
        engine.drive(missing.run_id()).await.unwrap();
        engine.registry().register_fn("workflow//done", |_, _| {
            Box::pin(async { Ok(serde_json::json!({"private":"output-must-not-appear"})) })
        });
        let done = engine
            .start(
                "workflow//done",
                serde_json::Value::Null,
                Default::default(),
            )
            .await
            .unwrap();
        engine.drive(done.run_id()).await.unwrap();
        engine.registry().register_fn("workflow//failed", |_, _| {
            Box::pin(async {
                Err(adam_workflow::WorkflowError::Failed(
                    adam_workflow::StructuredError {
                        message: "private-error-message".into(),
                        stack: Some("private-error-stack".into()),
                        data: Some(serde_json::json!({"private": "private-error-data"})),
                        code: Some("TEST_FAILURE".into()),
                        name: Some("TestFailure".into()),
                    },
                ))
            })
        });
        let failed = engine
            .start(
                "workflow//failed",
                serde_json::Value::Null,
                Default::default(),
            )
            .await
            .unwrap();
        engine.drive(failed.run_id()).await.unwrap();
        let report = RunDiagnostics {
            engine,
            session_id: "diagnostic-session".into(),
        }
        .describe()
        .await;
        assert!(report.contains("workflow//missing"), "{report}");
        assert!(report.contains("\"registered\":false"), "{report}");
        assert!(!report.contains("input-must-not-appear"));
        assert!(!report.contains("output-must-not-appear"));
        assert!(report.contains("TEST_FAILURE"), "{report}");
        assert!(report.contains("TestFailure"), "{report}");
        assert!(!report.contains("private-error-"), "{report}");
    }
}
