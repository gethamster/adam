//! `adam dev` end to end: the real supervisor builds an e2e fixture (`--profile adam-dev`),
//! starts its worker behind the public proxy, and the real TUI (`AdamTuiBridge::tui_options` →
//! `adam_tui::run_tui`, i.e. the live `ClientTurnSource`) runs against that proxy URL, painting
//! into a `MockScreen` and reading keys from an injected terminal event stream
//! (`RunnerOptions::events`). The mock model's reply must appear in the transcript, and a tool
//! approval must round-trip through the TUI's approval keys.
//!
//! Both tests pay for a full `adam-dev` build of their fixture, so they are `#[ignore]`d; run
//! them one at a time with
//!
//! ```sh
//! cargo test -p adam-cli --test dev_tui_live -- --ignored --test-threads=1
//! ```

// A test harness polling a real server's output against its own deadline; the workspace lint
// exists for workflow bodies, which this is not.
#![allow(clippy::disallowed_methods)]

use std::path::PathBuf;
use std::time::{Duration, Instant};

use adam_cli::bridge::{AdamTuiBridge, TuiAttachOptions, TuiBridge};
use adam_cli::dev::DevOptions;
use adam_tui::MockScreen;
use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use futures::channel::mpsc::UnboundedSender;

fn fixture(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../e2e/fixtures")
        .join(name)
        .canonicalize()
        .expect("fixture exists")
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind")
        .local_addr()
        .expect("addr")
        .port()
}

/// One scripted step of the terminal session.
enum Step {
    /// Types text into the prompt.
    Type(&'static str),
    /// Presses one key.
    Key(KeyCode, KeyModifiers),
    /// Waits (bounded) until the screen shows the text.
    WaitFor(&'static str),
}

/// A `TuiBridge` that runs the production TUI options with a mock screen and a scripted key
/// stream in place of the host terminal.
struct ScriptedTui {
    screen: MockScreen,
    steps: parking_lot::Mutex<Vec<Step>>,
    server_url: parking_lot::Mutex<Option<String>>,
}

fn send(keys: &UnboundedSender<std::io::Result<Event>>, code: KeyCode, modifiers: KeyModifiers) {
    let _ = keys.unbounded_send(Ok(Event::Key(KeyEvent::new(code, modifiers))));
}

async fn wait_for(screen: &MockScreen, text: &str) {
    let deadline = Instant::now() + Duration::from_secs(180);
    while !screen.contains(text) {
        assert!(
            Instant::now() < deadline,
            "screen never showed {text:?}:\n{}",
            screen.snapshot()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[async_trait::async_trait(?Send)]
impl TuiBridge for ScriptedTui {
    async fn attach(&self, options: &TuiAttachOptions) -> anyhow::Result<()> {
        *self.server_url.lock() = Some(options.server_url.clone());
        let (keys, events) = futures::channel::mpsc::unbounded();
        let mut tui_options = AdamTuiBridge::tui_options(options);
        tui_options.screen = Some(Box::new(self.screen.clone()));
        tui_options.events = Some(Box::pin(events));
        let steps = std::mem::take(&mut *self.steps.lock());
        let screen = self.screen.clone();
        let driver = async move {
            for step in steps {
                match step {
                    Step::Type(text) => {
                        for character in text.chars() {
                            send(&keys, KeyCode::Char(character), KeyModifiers::NONE);
                        }
                    }
                    Step::Key(code, modifiers) => send(&keys, code, modifiers),
                    Step::WaitFor(text) => wait_for(&screen, text).await,
                }
            }
            // Back at the prompt: Ctrl+D on the empty draft exits the TUI, which ends `adam dev`.
            send(&keys, KeyCode::Char('d'), KeyModifiers::CONTROL);
        };
        let (result, ()) = tokio::join!(adam_tui::run_tui(tui_options), driver);
        result.map_err(|error| anyhow::anyhow!("{error}"))
    }
}

async fn run_dev(
    fixture_name: &str,
    worker_env: Vec<(String, String)>,
    steps: Vec<Step>,
) -> String {
    let screen = MockScreen::new(120, 40);
    let tui = ScriptedTui {
        screen: screen.clone(),
        steps: parking_lot::Mutex::new(steps),
        server_url: parking_lot::Mutex::new(None),
    };
    let root = fixture(fixture_name);
    let options = DevOptions {
        port: Some(free_port()),
        worker_env,
        ..DevOptions::default()
    };
    let setup = adam_cli::bridge::PlainTerminalSetupBridge::default();
    let code = adam_cli::dev::run(
        &root.display().to_string(),
        options,
        &setup,
        &tui,
        &adam_cli::dev::RealLocalServerLauncher,
    )
    .await
    .expect("adam dev runs");
    assert_eq!(code, 0);
    let server_url = tui.server_url.lock().clone().expect("the TUI attached");
    assert!(
        server_url.starts_with("http://127.0.0.1:"),
        "the TUI talks to the supervisor's public proxy: {server_url}"
    );
    screen.transcript_snapshot()
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "builds the hello fixture under --profile adam-dev; run with --ignored"]
async fn adam_dev_streams_the_mock_models_reply_into_the_tui() {
    let root = fixture("hello");
    let db = tempfile::tempdir().expect("tempdir");
    let transcript = run_dev(
        "hello",
        vec![
            (
                "ADAM_MOCK_SCRIPT".to_string(),
                root.join("mock.json").display().to_string(),
            ),
            (
                "ADAM_DB".to_string(),
                db.path().join("dev.db").display().to_string(),
            ),
        ],
        vec![
            Step::Type("hello"),
            Step::Key(KeyCode::Enter, KeyModifiers::NONE),
            Step::WaitFor("Hello from the hello fixture."),
        ],
    )
    .await;
    assert!(
        transcript.contains("Hello from the hello fixture."),
        "{transcript}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "builds the agent-tools-hitl fixture under --profile adam-dev; run with --ignored"]
async fn adam_dev_round_trips_a_tool_approval_through_the_tui() {
    let db = tempfile::tempdir().expect("tempdir");
    let transcript = run_dev(
        "agent-tools-hitl",
        vec![(
            "ADAM_DB".to_string(),
            db.path().join("dev.db").display().to_string(),
        )],
        vec![
            Step::Type(
                "Call the guarded-echo tool with note \"from-tui\", then reply with exactly TUI-APPROVED-OK",
            ),
            Step::Key(KeyCode::Enter, KeyModifiers::NONE),
            Step::WaitFor("(y/n)"),
            Step::Type("y"),
            Step::WaitFor("TUI-APPROVED-OK"),
        ],
    )
    .await;
    assert!(transcript.contains("TUI-APPROVED-OK"), "{transcript}");
    assert!(transcript.contains("guarded-echo"), "{transcript}");
}
