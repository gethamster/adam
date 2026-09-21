//! Programmatic (`run`) schedule that proactively delivers into the `quiet-sink` channel
//! (`agent/channels/quiet-sink.rs`) via the cross-channel `to(...).send(...)` handle a schedule's
//! `run` handler receives (`crates/adam-definitions/src/schedule.rs::ScheduleHandlerArgs`).
//!
//! `adam_build::agent()` compiles every `agent/**/*.rs` file into its own `pub mod` under the
//! generated `__adam_modules` tree (see `crates/adam-build/src/codegen.rs`), keyed by its logical
//! path, so this file reaches the channel file's compiled export directly at
//! `crate::__adam_modules::channels::quiet_sink::__adam_default()` — the same mechanism
//! `ADAM_MANIFEST` itself links against — rather than needing a hand-authored re-export.
adam::schedule! {
    cron: "* * * * *",
    run: |args| async move {
        let adam::Export::Channel(quiet_sink) =
            crate::__adam_modules::channels::quiet_sink::__adam_default()
        else {
            return Err(anyhow::anyhow!(
                "agent/channels/quiet-sink.rs did not export a channel"
            ));
        };
        let target = args.to(
            &*quiet_sink,
            adam::serde_json::json!({ "id": "quiet-alerts" }),
        );
        let auth = args.app_auth();
        args.wait_until(Box::pin(async move {
            let _ = target
                .send(
                    adam::UserContent::Text(
                        [
                            "Call the `check-alerts` tool exactly once with an empty object.",
                            "Report the critical alerts only when the returned `alerts` list is non-empty.",
                            "Do not send a message when the list is empty.",
                        ]
                        .join("\n"),
                    ),
                    adam::ProactiveSendOptions {
                        auth: Some(auth),
                        ..Default::default()
                    },
                )
                .await;
        }));
        Ok::<(), anyhow::Error>(())
    },
}
