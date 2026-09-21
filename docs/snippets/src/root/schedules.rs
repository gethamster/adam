//! Snippets for `docs/schedules.md`.

/// The markdown (fire-and-forget / task-mode) form: `eve dev`'s equivalent, `adam dev`, never
/// fires this on its own cron cadence — see `docs/schedules.md#trigger-a-schedule-while-iterating`.
pub mod heartbeat_schedule {
    adam::schedule! {
        cron: "*/5 * * * *",
        markdown: "Pull open Linear issues and POST a summary to the metrics endpoint.",
    }
}

/// The handler form: full control over delivery, used when the schedule should reach a channel.
/// eve's `to`/`waitUntil`/`appAuth` become the `to`/`wait_until`/`app_auth` methods on the
/// `ScheduleHandlerArgs` trait object the handler receives.
pub mod critical_alerts_schedule {
    adam::schedule! {
        cron: "* * * * *",
        run: |_args: ::std::boxed::Box<dyn ::adam::ScheduleHandlerArgs>| async move {
            // A real handler selects a channel target and sends through it, e.g.:
            //   let target = args.to(&slack_channel, serde_json::json!({ "channelId": "C0123ABC" }));
            //   let auth = args.app_auth();
            //   args.wait_until(Box::pin(async move {
            //       let _ = target.send("Check for new critical alerts.".into(), Default::default()).await;
            //   }));
            Ok::<(), anyhow::Error>(())
        },
    }
}

#[cfg(test)]
mod tests {
    use adam::Export;

    #[test]
    fn markdown_schedule_builds() {
        let Export::Schedule(definition) = super::heartbeat_schedule::__adam_default() else {
            panic!("expected a schedule export");
        };
        assert_eq!(definition.cron, "*/5 * * * *");
    }

    #[test]
    fn handler_schedule_builds() {
        assert!(matches!(
            super::critical_alerts_schedule::__adam_default(),
            Export::Schedule(_)
        ));
    }
}
