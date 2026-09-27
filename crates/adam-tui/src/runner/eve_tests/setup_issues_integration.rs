//! 1:1 port of eve's `cli/dev/tui/setup-issues.integration.test.ts`'s runner-level case (the
//! three `BOOT_DETECTIONS against a real directory` cases live in `tests/scenarios.rs`, since
//! they only need `setup_issues`'s public API), driven through [`crate::runner::harness`].

use std::sync::Arc;

use parking_lot::Mutex;

use crate::prompt_commands::PromptCommandExtensionName;
use crate::runner::harness::{
    FakeEve, FakeHandler, FakeRenderer, FakeSession, FakeSetupFlow, HOST, Reply, options, outcome,
    ready, run,
};

/// "opens only login during onboarding when inspection is unavailable"
#[tokio::test(start_paused = true)]
async fn opens_only_login_during_onboarding_when_inspection_is_unavailable() {
    let eve = FakeEve::new();
    eve.info_once(|_| ready(Reply::Fail("inspection unavailable".to_string())));
    let order = Arc::new(Mutex::new(Vec::<String>::new()));
    let handled = order.clone();
    let handler = FakeHandler::new(move |command| {
        handled.lock().push(command.name.to_string());
        ready(outcome(&format!("/{} dismissed.", command.name)))
    });
    let renderer = FakeRenderer::new(Vec::new()).with_setup(FakeSetupFlow::new());
    let session = FakeSession::stub("session_test");
    let mut options = options(&renderer, eve.source(Some(&session), false), "eve");
    options.server_url = Some(HOST.into());
    options.app_root = Some("/tmp/agent".into());
    options.onboard = true;
    options.prompt_command_handler = Some(handler.clone());
    run(options).await.expect("run");

    let handled = handler.handled.lock();
    assert_eq!(handled.len(), 1);
    let (command, initial_model_step, title) = &handled[0];
    assert_eq!(command.name, PromptCommandExtensionName::Login);
    assert_eq!(command.argument, "");
    assert!(initial_model_step);
    assert_eq!(title, "eve");
    drop(handled);

    let log = renderer.log.lock();
    assert_eq!(log.prompt_reads.len(), 1);
    let mut timeline = order.lock().clone();
    timeline.extend(log.prompt_reads.iter().map(|_| "prompt".to_string()));
    assert_eq!(timeline, vec!["login", "prompt"]);
}
