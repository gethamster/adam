//! Port of eve's `agent/schedules/scheduled-remote.ts`: a daily schedule whose run sends the
//! scheduled-remote root scenario into the `scheduled-remote-sink` channel as the app principal.

use adam::{ProactiveSendOptions, ScheduleHandlerArgs};
use adam_protocol::UserContent;

use crate::__adam_modules::channels::scheduled_remote_sink;
use crate::constants::SCHEDULED_REMOTE_ROOT_SCENARIO;

adam::schedule! {
    cron: "0 0 * * *",
    run: |args: ::std::boxed::Box<dyn ScheduleHandlerArgs>| async move {
        let channel = scheduled_remote_sink::channel();
        let target = args.to(&*channel, serde_json::json!({ "id": "scheduled-remote" }));
        let auth = args.app_auth();
        args.wait_until(Box::pin(async move {
            let _ = target
                .send(
                    UserContent::Text(SCHEDULED_REMOTE_ROOT_SCENARIO.to_string()),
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
