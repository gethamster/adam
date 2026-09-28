//! Port of eve's `test/scenarios/dev-server-workflow-generations.scenario.test.ts` ("eve dev
//! server workflow generations").
//!
//! "makes a newly added tool available to the next turn in a continued session" is ported here.
//! It needs neither of the things the sibling case below needs: only (a) a structural rebuild
//! that picks up a newly authored tool file (`adam-build`'s codegen `read_dir`s `agent/tools/*.rs`
//! at build time), and (b) session continuity across a worker swap, which
//! `crate::dev::coordinator`'s own module doc already documents as supported ("in-flight sessions
//! ... resume from SQLite once the new generation claims their run"). A real `adam dev` supervisor
//! ([`RealLocalServerLauncher`]) builds and boots a scaffolded throwaway project; a session sends
//! a first turn; a new tool file is then written into `agent/tools/` mid-test; the real `notify`
//! watcher/debouncer/structural rebuild picks it up (confirmed by polling `/eve/v1/info` for the
//! new tool's manifest entry, never by re-sending a turn early, since the scripted mock's replies
//! are one ordered, name-scoped queue and an early send would consume one out of order); and the
//! *same* session's next turn calls the newly discovered tool. The scripted mock's own reply text
//! does not need to parrot the tool's real output: the assertion instead reads the tool's actual
//! `action.result` event.
//!
//! "retries an active child Workflow on its selected generation after promotion" is eve-only.
//! eve's dev host is a single long-lived Node process; `runtime/durable-compiled-artifacts-source.ts`
//! (already ported at the unit level in `adam-runtime/src/artifacts_source.rs`) lets a durable
//! retry re-resolve a *specific* on-disk generation snapshot while a *different* generation's code
//! is simultaneously live for new work, because JS's dynamic `import()` can keep multiple
//! module-map generations warm in one process. adam's dev supervisor
//! (`crate::dev::coordinator`) is a transactional whole-OS-process swap: `structural_rebuild`
//! drains and SIGTERMs the prior generation's process, and a crash restart always rebuilds and
//! promotes the *latest* source rather than resuming the crashed generation. There is no seam for
//! keeping an old generation's whole process alive indefinitely just to service one pinned durable
//! retry while a new process serves everything else; building one would mean reversing the
//! documented crash-restart/swap behavior. This is a JS-module/bundler-internals capability (live
//! multi-generation code coexistence) with no Rust static-binary counterpart, not merely a hard
//! feature.
//!
//! eve's file holds exactly these 2 cases (verified against the current `vercel/eve` `main`); an
//! earlier determinations pass on this row noted a 3rd, `it.skip`ped case ("recovers a nonterminal
//! child Workflow on its selected generation after restart") that no longer exists anywhere in
//! eve's source.
//!
//! Ignored by default because it compiles the full adam crate graph and drives a real dev
//! rebuild; run it on its own with
//!
//! ```sh
//! cargo test -p adam-cli --test dev_server_workflow_generations_scenario -- --ignored
//! ```

// A test harness polling a real server's output against its own deadline: wall-clock waits are
// the point here, not a workflow body.
#![allow(clippy::disallowed_methods)]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use adam_cli::dev::{
    ExistingServerPolicy, LocalServerLauncher, LocalServerOptions, RealLocalServerLauncher,
};
use adam_client::Client;
use adam_client::types::{ClientOptions, SendTurnOptions};
use adam_protocol::user_content::UserContent;
use adam_protocol::{ActionResultStatus, RuntimeActionResult, StreamEventBody};

const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
const MODEL_NAME: &str = "dev-workflow-generations";
const FIRST_REPLY: &str = "Hello back.";
const FINAL_REPLY: &str = "ADDED-TOOL-REPLY-OK";
const TOOL_MARKER: &str = "added-tool-marker";
const TOOL_NAME: &str = "get_added_marker";

const TOOL_SOURCE: &str = r#"use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Output {
    pub marker: String,
}

/// Returns a marker proving a tool authored mid-session was discovered by the rebuilt generation.
#[adam::tool]
pub async fn get_added_marker(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    Ok(Output {
        marker: "added-tool-marker".to_string(),
    })
}
"#;

fn run(command: &mut Command, what: &str) {
    let output = command
        .output()
        .unwrap_or_else(|error| panic!("{what}: {error}"));
    assert!(
        output.status.success(),
        "{what} failed:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn target_dir() -> PathBuf {
    std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(CHECKOUT).join("target"))
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind an ephemeral port")
        .local_addr()
        .expect("local addr")
        .port()
}

/// Confirms the rebuilt generation actually discovered the new tool, without ever sending a turn
/// that would consume a scripted mock reply out of order.
async fn wait_for_tool(client: &Client, deadline: Instant) {
    loop {
        if let Ok(info) = client.info(None).await
            && info
                .tools
                .r#static
                .iter()
                .any(|tool| tool.entry.name == TOOL_NAME)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "the rebuilt generation never registered the {TOOL_NAME} tool"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "compiles the full adam crate graph and drives a real dev rebuild"]
async fn makes_a_newly_added_tool_available_to_the_next_turn_in_a_continued_session() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project = dir.path().join("agent");
    run(
        Command::new(env!("CARGO_BIN_EXE_adam"))
            .arg("init")
            .arg(&project)
            .arg("--non-interactive")
            .env("ADAM_LOCAL_PATH", CHECKOUT),
        "adam init",
    );
    std::fs::write(
        project.join("agent/agent.rs"),
        format!("adam::agent! {{\n    model: adam::models::mock({MODEL_NAME:?}),\n}}\n"),
    )
    .expect("write agent.rs");

    let mock_script = project.join("mock.json");
    std::fs::write(
        &mock_script,
        serde_json::json!({
            MODEL_NAME: [
                { "text": FIRST_REPLY },
                { "toolCalls": [ { "name": TOOL_NAME, "input": {} } ] },
                { "text": FINAL_REPLY },
            ]
        })
        .to_string(),
    )
    .expect("write mock.json");

    // Created empty ahead of the dev server's startup watch, so the notify recursive watch
    // already covers this directory: creating it only once the server is running would race the
    // watcher's own dynamic subdirectory tracking against the immediate file write inside it.
    std::fs::create_dir_all(project.join("agent/tools")).expect("create agent/tools");

    // Shares this checkout's own `target/` so the standalone scaffolded project's build reuses
    // already-compiled dependency artifacts instead of recompiling the whole adam crate graph
    // from scratch (see HANDOFF.md's "Build economy").
    // SAFETY: nothing else on this process's runtime reads or writes the environment before the
    // dev supervisor's build below is the first thing to read it.
    unsafe { std::env::set_var("CARGO_TARGET_DIR", target_dir()) };

    let db = dir.path().join("adam.db");
    let launcher = RealLocalServerLauncher;
    let options = LocalServerOptions {
        existing: ExistingServerPolicy::Reject,
        host: None,
        port: Some(free_port()),
        on_boot_progress: None,
        worker_env: vec![
            (
                "ADAM_MOCK_SCRIPT".to_string(),
                mock_script.display().to_string(),
            ),
            ("ADAM_DB".to_string(), db.display().to_string()),
        ],
    };
    let server = launcher.start_host(&project.display().to_string(), options);
    let started = server
        .start()
        .await
        .unwrap_or_else(|error| panic!("dev server failed to start: {error}"));

    let scenario = async {
        let client = Client::new(ClientOptions::new(started.url.clone()));

        let created = client
            .sessions
            .create(UserContent::text("Hello."), SendTurnOptions::default())
            .await
            .expect("create session");
        let first_session_id = created.response.session_id.clone();
        let first_result = created
            .response
            .result::<serde_json::Value>()
            .await
            .expect("first turn result");
        assert_eq!(first_result.message.as_deref(), Some(FIRST_REPLY));

        std::fs::write(project.join("agent/tools/get_added_marker.rs"), TOOL_SOURCE)
            .expect("write the newly added tool");

        wait_for_tool(&client, Instant::now() + Duration::from_secs(180)).await;

        let second = created
            .session
            .send(
                UserContent::text("Use get_added_marker."),
                SendTurnOptions::default(),
            )
            .await
            .unwrap_or_else(|error| panic!("second turn failed: {error}"));
        assert_eq!(second.session_id, first_session_id);
        let second_result = second
            .result::<serde_json::Value>()
            .await
            .expect("second turn result");
        assert_eq!(second_result.message.as_deref(), Some(FINAL_REPLY));

        let tool_ran = second_result.events.iter().any(|event| {
            let StreamEventBody::ActionResult(data) = &event.body else {
                return false;
            };
            let RuntimeActionResult::ToolResult(result) = &data.result else {
                return false;
            };
            data.status == ActionResultStatus::Completed
                && result.tool_name == TOOL_NAME
                && result.output.get("marker").and_then(|value| value.as_str()) == Some(TOOL_MARKER)
        });
        assert!(
            tool_ran,
            "the {TOOL_NAME} tool did not run: {:?}",
            second_result.events
        );
    };

    tokio::select! {
        biased;
        () = server.run_until_closed() => panic!("the dev server exited before the scenario finished"),
        () = scenario => {},
    }
    server.close().await;
}
