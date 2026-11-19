//! Real turn-step dispatch, retry/exhaustion journal, and native tracing diagnostics.
use super::*;
use adam_harness::{HarnessError, error::ErrorShape};
use adam_workflow::EventData;
use std::collections::BTreeMap;

type Events = Arc<Mutex<Vec<BTreeMap<String, String>>>>;
struct Capture(Events);
struct Visitor<'a>(&'a mut BTreeMap<String, String>);
impl tracing::field::Visit for Visitor<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().into(), format!("{value:?}"));
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().into(), value.into());
    }
}
impl tracing::Subscriber for Capture {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "adam_session::session::turn"
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        if event.metadata().target() == "adam_session::session::turn" {
            let mut fields = BTreeMap::new();
            event.record(&mut Visitor(&mut fields));
            self.0.lock().push(fields);
        }
    }
}

const PRIVATE: &str = "request-arguments-4242-秘密";
const DIAGNOSTIC: &str = "session-turn-step-failed";

fn failure(kind: &str) -> SessionError {
    match kind {
        "type" => HarnessError::type_error(PRIVATE).into(),
        "shape" => HarnessError::Shape(ErrorShape {
            name: Some(PRIVATE.into()),
            message: PRIVATE.into(),
            code: Some(PRIVATE.into()),
            hint: Some(PRIVATE.into()),
            data: Some(json!({"input": PRIVATE, "parts": [{"text": PRIVATE}]})),
            response_body: Some(PRIVATE.into()),
            cause: Some(Box::new(HarnessError::type_error(PRIVATE))),
            ..Default::default()
        })
        .into(),
        "boundary" => HarnessError::BoundaryHook {
            message: PRIVATE.into(),
            cause: Some(Box::new(HarnessError::turn_cancelled())),
        }
        .into(),
        "cancelled" => SessionError::TurnCancelled,
        "hook" => SessionError::HookConflict {
            token: PRIVATE.into(),
            conflicting_run_id: PRIVATE.into(),
        },
        _ => SessionError::message(PRIVATE),
    }
}

#[tokio::test]
async fn exhausted_turn_diagnostics_preserve_classes_and_retry_control_without_request_content() {
    // The engine spawns step attempts, so capture their real process-wide tracing dispatch too.
    let events: Events = Arc::default();
    tracing::subscriber::set_global_default(Capture(events.clone())).expect("test tracing capture");
    for (kind, name, attempts) in [
        ("type", "TypeError", 4),
        ("shape", "Error", 4),
        ("message", "Error", 4),
        ("boundary", "BoundaryHookError", 1),
        ("cancelled", "TurnCancelledError", 4),
        ("hook", "HookConflictError", 4),
    ] {
        events.lock().clear();
        let run = run_turn(
            Arc::new(move |_| async move { Err(failure(kind)) }.boxed()),
            None,
        )
        .await;
        assert!(run.failures.is_empty(), "{:?}", run.failures);
        assert_eq!(run.calls, attempts, "{kind}");
        assert_eq!(run.diagnostics.len(), attempts, "{kind}");
        let error = run.error.expect("unsettled failure still propagates");
        assert!(
            error.contains(DIAGNOSTIC) && error.contains(name),
            "{error}"
        );
        assert!(!error.contains(PRIVATE));
        let terminal = run.diagnostics.last().unwrap();
        match terminal {
            EventData::StepFailed { error, .. } if kind == "boundary" => {
                assert_eq!(error.name.as_deref(), Some("FatalError"));
                assert_eq!(error.code, None);
            }
            EventData::StepFailed { error, .. } => {
                assert_eq!(error.code.as_deref(), Some("STEP_RETRIES_EXHAUSTED"));
            }
            other => panic!("expected durable failure, got {other:?}"),
        }
        let persisted = serde_json::to_string(&run.diagnostics).unwrap();
        assert!(!persisted.contains(PRIVATE), "{persisted}");
        assert!(persisted.contains(DIAGNOSTIC) && persisted.contains(name));
        let logs = events.lock();
        assert_eq!(logs.len(), attempts);
        for (index, log) in logs.iter().enumerate() {
            assert_eq!(log["error_name"], name);
            assert_eq!(log["error_id"], DIAGNOSTIC);
            assert_eq!(log["run_id"], "session-1");
            assert!(!log["step_id"].is_empty());
            assert_eq!(log["attempt"], (index + 1).to_string());
            assert!(!format!("{log:?}").contains(PRIVATE));
            assert!(!log.contains_key("error"));
        }
    }

    events.lock().clear();
    let run = run_turn(
        Arc::new(|call| {
            async move {
                if call.index == 0 {
                    return Err(failure("type"));
                }
                step_result(
                    &call.input,
                    json!({"action": "done", "output": "safe successful retry"}),
                )
            }
            .boxed()
        }),
        None,
    )
    .await;
    assert_eq!(run.calls, 2);
    assert_eq!(run.diagnostics.len(), 1);
    assert!(matches!(run.diagnostics[0], EventData::StepRetrying { .. }));
    assert_eq!(run.outcome["output"], "safe successful retry");
    assert!(run.error.is_none());
    assert_eq!(events.lock().len(), 1);
}
