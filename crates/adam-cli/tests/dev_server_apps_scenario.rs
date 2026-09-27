//! Ports of eve's `test/scenarios/dev-server-apps.scenario.test.ts` ("eve dev server app
//! layouts") that a real, subprocess `adam dev` over a compiled agent can exercise:
//!
//! - "runs an authored workflow tool through the development server" is ported as
//!   `runs_an_authored_workflow_tool_through_the_development_server`, against a real `adam init`
//!   project, a hand-authored `#[adam::workflow_tool]` (`agent/tools/deploy_service.rs`, eve's
//!   `defineWorkflowTool` port already at `e2e/fixtures/agent-workflow-tools/agent/tools/deploy_service.rs`)
//!   and the scripted mock model (`ADAM_MOCK_SCRIPT`) replying with a `deploy_service` tool call
//!   then text, exactly as `new_user_smoke.rs` drives `adam start`. The tool-execution semantics
//!   this exercises over HTTP are already proven at the engine level by
//!   `adam-test-runtime/tests/workflow_tool_run.rs`'s
//!   `parks_the_turn_on_a_workflow_tool_and_resumes_with_its_return_value` (the same
//!   `"Run deploy_service with service \"api\""` input and `"plan":"deploy api"` output); this
//!   test closes the remaining gap eve's case actually checks: the real HTTP dev-server boundary.
//!
//! - "rebuilds mounted workspace extensions from source and preserves the active dist on
//!   failure" is ported as
//!   `rebuilds_mounted_workspace_extensions_from_source_and_preserves_the_active_dist_on_failure`,
//!   against a real `adam extension init`-scaffolded extension crate mounted into a real
//!   `adam init` agent by a path dependency (`adam::mount!`, eve's `e2e/fixtures/extensions`
//!   pattern). `dev::extension_watch::rebuild_with_extension_dist_refresh` (added alongside this
//!   test) is the seam this closes: it snapshots each mounted extension's `dist` before every
//!   candidate build and restores it if that build fails, so a source edit that does not compile
//!   never leaves a stale-but-broken `dist` on disk, and the already-running worker (proven
//!   generically by `dev_server_rebuild_scenario.rs`'s
//!   `keeps_the_complete_prior_generation_active_when_a_structural_candidate_fails`) keeps serving
//!   the last good generation. Ported at the file level (not by exact wire route) since adam has
//!   no `GET /eve/v1/dev/runtime-artifacts` revision route eve's `readDevelopmentRevision` reads
//!   ([`crates/adam-cli/src/dev/runtime_artifacts.rs`] only wires the `suspend`/`resume` control
//!   routes); the served tool's description (`GET /eve/v1/info`'s `tools.static`, eve's own
//!   `workspaceExtensionToolDescription`) is the equally load-bearing signal eve's own assertions
//!   already lean on, and it is available here.
//!
//! Not ported: "serves an npm-installed app with hoisted real-directory dependencies" (npm
//! dependency hoisting has no adam counterpart: adam agents declare Cargo path/registry
//! dependencies, never a package manager's node_modules layout).
//!
//! Both cases compile the full adam crate graph (twice, for the second case: the extension crate
//! and the agent crate), so they are `#[ignore]`d; run them one at a time with
//! `cargo test -p adam-cli --test dev_server_apps_scenario -- --ignored --test-threads=1`.

// A test harness polling a real server's output and filesystem against its own deadline, not a
// workflow body.
#![allow(clippy::disallowed_methods)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const CHECKOUT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");

fn adam(project: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_adam"));
    command.arg("--cwd").arg(project);
    command
}

fn run(command: &mut Command, what: &str) -> String {
    let output = command
        .output()
        .unwrap_or_else(|error| panic!("{what}: {error}"));
    assert!(
        output.status.success(),
        "{what} failed:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn target_dir() -> PathBuf {
    std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(CHECKOUT).join("target"))
}

/// Kills the server when the test ends, pass or fail.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// One HTTP/1.1 request; reads until the connection closes, `until` appears, or 30 s pass
/// (`new_user_smoke.rs`'s `http`).
fn http(port: u16, method: &str, path: &str, body: Option<&str>, until: Option<&str>) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_millis(500)))
        .expect("read timeout");
    let body = body.unwrap_or("");
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\
         content-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    )
    .expect("write request");
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut response = Vec::new();
    let mut buffer = [0u8; 8192];
    while Instant::now() < deadline {
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => {
                response.extend_from_slice(&buffer[..read]);
                if until.is_some_and(|needle| String::from_utf8_lossy(&response).contains(needle)) {
                    break;
                }
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(error) => panic!("read {path}: {error}"),
        }
    }
    String::from_utf8_lossy(&response).into_owned()
}

fn http_body(response: &str) -> &str {
    response.split_once("\r\n\r\n").map_or("", |(_, b)| b)
}

fn free_port() -> u16 {
    TcpListener::bind(("127.0.0.1", 0))
        .expect("bind")
        .local_addr()
        .expect("addr")
        .port()
}

fn wait_for_port(port: u16, log: &Path, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(120);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(
            Instant::now() < deadline,
            "{what} never listened:\n{}",
            std::fs::read_to_string(log).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Polls `log`'s growing contents until `needle` appears.
fn wait_for_log(log: &Path, needle: &str, what: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let text = std::fs::read_to_string(log).unwrap_or_default();
        if text.contains(needle) {
            return text;
        }
        assert!(Instant::now() < deadline, "{what}:\n{text}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
#[ignore = "compiles the full adam crate graph and serves the agent"]
fn runs_an_authored_workflow_tool_through_the_development_server() {
    let dir = tempfile::tempdir().expect("tempdir");
    let project = dir.path().join("weather-agent");
    run(
        Command::new(env!("CARGO_BIN_EXE_adam"))
            .arg("init")
            .arg(&project)
            .arg("--non-interactive")
            .env("ADAM_LOCAL_PATH", CHECKOUT),
        "adam init",
    );

    std::fs::create_dir_all(project.join("agent/tools")).expect("agent/tools");
    std::fs::write(
        project.join("agent/tools/deploy_service.rs"),
        concat!(
            "use adam::prelude::*;\n",
            "\n",
            "#[derive(Debug, Deserialize, JsonSchema)]\n",
            "pub struct Input {\n",
            "    pub service: String,\n",
            "}\n",
            "\n",
            "#[derive(Debug, Serialize, JsonSchema)]\n",
            "pub struct Output {\n",
            "    pub plan: String,\n",
            "    pub tool: String,\n",
            "}\n",
            "\n",
            "/// Deploys a service after planning it durably.\n",
            "#[adam::workflow_tool]\n",
            "pub async fn deploy_service(\n",
            "    input: Input,\n",
            "    ctx: &dyn WorkflowToolContext,\n",
            ") -> Result<Output, anyhow::Error> {\n",
            "    Ok(Output {\n",
            "        plan: format!(\"deploy {}\", input.service),\n",
            "        tool: ctx.tool_name().to_string(),\n",
            "    })\n",
            "}\n",
        ),
    )
    .expect("write deploy_service.rs");

    // The scripted mock model: a `deploy_service` tool call, then a closing text reply once the
    // tool result is in the model's context (eve's `agent/agent.ts`, this fixture's `WORKFLOW_TOOL_DESCRIPTOR`).
    std::fs::write(
        project.join("agent/agent.rs"),
        "adam::agent! {\n    model: adam::models::mock(\"workflow\"),\n}\n",
    )
    .expect("write agent.rs");
    let mock_script = project.join("mock.json");
    std::fs::write(
        &mock_script,
        r#"{ "workflow": [
            { "toolCalls": [ { "name": "deploy_service", "input": { "service": "api" } } ] },
            { "text": "Done." }
        ] }
        "#,
    )
    .expect("write mock.json");

    let port = free_port();
    let log = dir.path().join("dev.log");
    let log_file = std::fs::File::create(&log).expect("log");
    let _server = Server(
        adam(&project)
            .arg("dev")
            .arg("--no-ui")
            .arg("--port")
            .arg(port.to_string())
            .env("CARGO_TARGET_DIR", target_dir())
            .env("ADAM_TELEMETRY_DISABLED", "1")
            .env("ADAM_MOCK_SCRIPT", &mock_script)
            .env("ADAM_DB", dir.path().join("dev.db"))
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file.try_clone().expect("log")))
            .stderr(Stdio::from(log_file))
            .spawn()
            .expect("adam dev"),
    );
    wait_for_port(port, &log, "adam dev");

    let created = http(
        port,
        "POST",
        "/eve/v1/session",
        Some(r#"{"message":"Run deploy_service with service \"api\""}"#),
        None,
    );
    assert!(created.starts_with("HTTP/1.1 202"), "{created}");
    let session_id = created
        .split("\"sessionId\":\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .unwrap_or_else(|| panic!("no session id in {created}"))
        .to_string();

    let stream = http(
        port,
        "GET",
        &format!("/eve/v1/session/{session_id}/stream"),
        None,
        Some("message.completed"),
    );
    assert!(
        stream.contains("message.completed"),
        "no message.completed on the stream:\n{stream}"
    );
    assert!(
        stream.contains(r#""plan":"deploy api""#),
        "expected the workflow tool's return value to settle the tool call:\n{stream}"
    );
    assert!(stream.contains(r#""tool":"deploy_service""#), "{stream}");
}

/// Rewrites `path`'s `[dependencies]` section to add `name = { path = "<dependency>" }`.
fn add_path_dependency(cargo_toml: &Path, name: &str, dependency: &Path) {
    let manifest = std::fs::read_to_string(cargo_toml).expect("read Cargo.toml");
    let marker = "[dependencies]\n";
    let at = manifest
        .find(marker)
        .unwrap_or_else(|| panic!("no [dependencies] section in {}", cargo_toml.display()));
    let insert_at = at + marker.len();
    let mut rewritten = manifest[..insert_at].to_string();
    rewritten.push_str(&format!(
        "{name} = {{ path = {:?} }}\n",
        dependency.display().to_string()
    ));
    rewritten.push_str(&manifest[insert_at..]);
    std::fs::write(cargo_toml, rewritten).expect("write Cargo.toml");
}

fn marker_tool_source(description: &str, ok: bool) -> String {
    format!(
        concat!(
            "use adam::prelude::*;\n",
            "\n",
            "#[derive(Debug, Deserialize, JsonSchema)]\n",
            "pub struct Input {{}}\n",
            "\n",
            "#[derive(Debug, Serialize, JsonSchema)]\n",
            "pub struct Output {{\n",
            "    pub ok: bool,\n",
            "}}\n",
            "\n",
            "/// {description}\n",
            "#[adam::tool]\n",
            "pub async fn marker(_input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {{\n",
            "    Ok(Output {{ ok: {ok} }})\n",
            "}}\n",
        ),
        description = description,
        ok = ok,
    )
}

/// Reads `GET /eve/v1/info`'s `tools.static[].description` for the composed `widget__marker`
/// tool (eve's `workspaceExtensionToolDescription`), or `None` while the mount has not resolved.
fn widget_marker_description(port: u16) -> Option<String> {
    let response = http(port, "GET", "/eve/v1/info", None, None);
    let body: serde_json::Value = serde_json::from_str(http_body(&response)).ok()?;
    body["tools"]["static"]
        .as_array()?
        .iter()
        .find(|tool| tool["name"] == "widget__marker")?
        .get("description")?
        .as_str()
        .map(str::to_string)
}

#[test]
#[ignore = "compiles the full adam crate graph twice and serves the agent"]
fn rebuilds_mounted_workspace_extensions_from_source_and_preserves_the_active_dist_on_failure() {
    let dir = tempfile::tempdir().expect("tempdir");

    // The extension crate: `adam extension init`, a marker tool, then `adam extension build` to
    // publish its first `dist/extension` (eve's `packages/workspace-extension`, installed via
    // `pnpm`; here `adam extension build` is the "install" step new_user_smoke.rs's doc comment
    // describes `cargo build` as generally).
    let extension = dir.path().join("widget-extension");
    run(
        Command::new(env!("CARGO_BIN_EXE_adam"))
            .arg("extension")
            .arg("init")
            .arg(&extension)
            .env("ADAM_LOCAL_PATH", CHECKOUT),
        "adam extension init",
    );
    std::fs::create_dir_all(extension.join("extension/tools")).expect("extension/tools");
    let marker_path = extension.join("extension/tools/marker.rs");
    std::fs::write(
        &marker_path,
        marker_tool_source("workspace extension marker one", true),
    )
    .expect("write marker.rs");
    run(
        Command::new(env!("CARGO_BIN_EXE_adam"))
            .arg("extension")
            .arg("build")
            .current_dir(&extension),
        "adam extension build",
    );
    let dist_marker = extension.join("dist/extension/tools/marker.rs");
    let original_dist = std::fs::read_to_string(&dist_marker).expect("dist/extension published");
    assert!(original_dist.contains("workspace extension marker one"));

    // The consuming agent: `adam init`, a path dependency on the extension crate, and a bare
    // mount (eve's `agent/extensions/workspace.mjs` re-export, no config).
    let project = dir.path().join("widget-agent");
    run(
        Command::new(env!("CARGO_BIN_EXE_adam"))
            .arg("init")
            .arg(&project)
            .arg("--non-interactive")
            .env("ADAM_LOCAL_PATH", CHECKOUT),
        "adam init",
    );
    add_path_dependency(&project.join("Cargo.toml"), "widget-extension", &extension);
    std::fs::create_dir_all(project.join("agent/extensions")).expect("agent/extensions");
    std::fs::write(
        project.join("agent/extensions/widget.rs"),
        "adam::mount!(widget_extension);\n",
    )
    .expect("write widget.rs");

    let port = free_port();
    let log = dir.path().join("dev.log");
    let log_file = std::fs::File::create(&log).expect("log");
    let _server = Server(
        adam(&project)
            .arg("dev")
            .arg("--no-ui")
            .arg("--port")
            .arg(port.to_string())
            .env("CARGO_TARGET_DIR", target_dir())
            .env("ADAM_TELEMETRY_DISABLED", "1")
            .env("ADAM_DB", dir.path().join("dev.db"))
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_file.try_clone().expect("log")))
            .stderr(Stdio::from(log_file))
            .spawn()
            .expect("adam dev"),
    );
    wait_for_port(port, &log, "adam dev");
    assert_eq!(
        widget_marker_description(port).as_deref(),
        Some("workspace extension marker one")
    );

    // A source edit that fails to compile once copied into the consuming agent's build (adam's
    // `dist` is a plain file copy, not a compiled artifact — see `extension_watch.rs`'s doc
    // comment — so the break only surfaces at the agent's own `cargo build`).
    std::fs::write(
        &marker_path,
        format!(
            "{}\ninvalid rust syntax !!!\n",
            marker_tool_source("rejected marker", true)
        ),
    )
    .expect("write broken marker.rs");
    wait_for_log(
        &log,
        "rebuild failed",
        "adam dev did not report a rebuild failure",
    );

    // The dist the failed candidate refreshed from the broken source is restored, not left
    // half-published, and the already-running worker (a different generation entirely) still
    // reports the original description.
    let dist_after_failure =
        std::fs::read_to_string(&dist_marker).expect("dist/extension still published");
    assert!(
        dist_after_failure.contains("workspace extension marker one"),
        "{dist_after_failure}"
    );
    assert_eq!(
        widget_marker_description(port).as_deref(),
        Some("workspace extension marker one")
    );

    // A fixed edit publishes normally: the mounted extension's dist refreshes, the consuming
    // agent rebuilds, and the new generation serves the new description.
    std::fs::write(
        &marker_path,
        marker_tool_source("workspace extension marker two", true),
    )
    .expect("write fixed marker.rs");
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        if widget_marker_description(port).as_deref() == Some("workspace extension marker two") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the workspace extension edit was never published:\n{}",
            std::fs::read_to_string(&log).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(250));
    }
}
