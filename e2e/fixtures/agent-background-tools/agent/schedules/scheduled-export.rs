//! Handler schedule used by `evals/scheduled-export.quiet-launch.eval.rs` (port of
//! `agent/schedules/scheduled-export.ts`).
//!
//! Uses a user-shaped principal to reproduce schedules that run with an owner's grants. Schedule
//! provenance must remain independent from that active principal so the launch stays silent (the
//! quiet-launch behavior itself is `adam-tasks`/`adam-session` framework behavior, not anything
//! authored here).

use std::collections::BTreeMap;

use adam::{ProactiveSendOptions, ScheduleHandlerArgs};
use adam_protocol::{AuthAttributeValue, SessionAuthContext, UserContent};

// See `agent/channels/schedule_sink.rs` for why this builds its own `Channel` handle instead of
// importing a compiled singleton the way eve's `import scheduleSink from "../channels/..."` does.
use crate::__adam_modules::channels::schedule_sink;

adam::schedule! {
    cron: "0 0 * * *",
    run: |args: ::std::boxed::Box<dyn ScheduleHandlerArgs>| async move {
        let channel = schedule_sink::channel();
        let target = args.to(&*channel, serde_json::json!({ "id": "scheduled-export" }));

        let mut attributes: BTreeMap<String, AuthAttributeValue> = BTreeMap::new();
        attributes.insert("scheduled".to_string(), AuthAttributeValue::One("true".to_string()));
        let auth = SessionAuthContext {
            attributes,
            authenticator: "fixture-user".to_string(),
            issuer: None,
            principal_id: "scheduled-export-owner".to_string(),
            principal_type: "user".to_string(),
            subject: None,
        };

        args.wait_until(Box::pin(async move {
            let _ = target
                .send(
                    UserContent::Text(
                        "BACKGROUND-EXPORT-SCHEDULED Run the nightly export in the background."
                            .to_string(),
                    ),
                    ProactiveSendOptions {
                        auth: Some(auth),
                        ..Default::default()
                    },
                )
                .await;
        }));
        Ok::<(), anyhow::Error>(())
    },
}
