//! `agent/sandbox/sandbox.ts`: sandbox lifecycle fixture. `bootstrap` runs once per template and
//! writes a marker file, then installs a custom Python CLI (`eve-greet`) onto PATH so a later
//! session can prove bootstrap-provisioned tooling survives into every session that inherits the
//! template. `on_session` runs once per live session: it writes a per-session marker, then writes
//! and starts a Python `ThreadingHTTPServer` "fanout barrier" that releases once
//! [`FANOUT_BARRIER_SIZE`] concurrent `/barrier` requests have arrived, polling `/health` until
//! the server is ready (matching eve's own readiness loop) before returning.
//!
//! Backend is left as the framework default (`backend: None`) so this fixture works with
//! whatever backend `adam serve` resolves by default, mirroring eve's own `defaultBackend()`
//! framework-default indirection.
use std::sync::Arc;

use adam::SandboxRunOptions;

type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

fn sandbox_error(message: String) -> BoxError {
    message.into()
}

pub const SANDBOX_MARKER_PATH: &str = "/workspace/smoke-marker.txt";
pub const SANDBOX_MARKER_TOKEN: &str = "sandbox-bootstrap-ok-J3Q";
pub const SANDBOX_SESSION_MARKER_PATH: &str = "/workspace/session-marker.txt";
pub const SANDBOX_SESSION_MARKER_TOKEN: &str = "sandbox-onsession-ok-X5T";

/// Custom CLI installed during bootstrap. The base image puts the sandbox user's npm global
/// prefix on PATH, so the same install works across backends.
const SANDBOX_CLI_DIRECTORY_PATH: &str = "/home/vercel-sandbox/.local/bin";
pub const SANDBOX_CLI_NAME: &str = "eve-greet";
pub const SANDBOX_CLI_PATH: &str = "/home/vercel-sandbox/.local/bin/eve-greet";
pub const SANDBOX_CLI_TOKEN: &str = "eve-greet-cli-ok-R7M";

const FANOUT_SERVER_PORT: u16 = 43_100;
const FANOUT_SERVER_PATH: &str = "/workspace/eve-fanout-server.py";
const FANOUT_SERVER_LOG_PATH: &str = "/workspace/eve-fanout-server.log";
/// The same two files as seen from a shell, whose cwd is `/workspace` on every backend. The
/// process backend jails file I/O under a host directory standing in for `/workspace` but does
/// not rewrite literal `/workspace/...` paths inside a command string, so shell commands address
/// workspace files relatively.
const FANOUT_SERVER_SHELL_PATH: &str = "eve-fanout-server.py";
const FANOUT_SERVER_LOG_SHELL_PATH: &str = "eve-fanout-server.log";
pub const FANOUT_BARRIER_SIZE: u32 = 10;
const FANOUT_BARRIER_TIMEOUT_SECONDS: u32 = 15;
pub const FANOUT_BARRIER_SERVER_URL: &str = "http://127.0.0.1:43100/barrier";

fn cli_script() -> String {
    format!(
        "#!/usr/bin/env python3\n\
         import sys\n\
         name = sys.argv[1] if len(sys.argv) > 1 else \"world\"\n\
         print(f\"{SANDBOX_CLI_TOKEN}:{{name}}\")\n"
    )
}

fn fanout_server_script() -> String {
    format!(
        "import json\n\
         from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer\n\
         from threading import Condition\n\
         from time import monotonic\n\
         from urllib.parse import parse_qs, urlparse\n\
         \n\
         BARRIER_SIZE = {FANOUT_BARRIER_SIZE}\n\
         BARRIER_TIMEOUT_SECONDS = {FANOUT_BARRIER_TIMEOUT_SECONDS}\n\
         barrier = Condition()\n\
         arrived = 0\n\
         released_count = None\n\
         \n\
         class Handler(BaseHTTPRequestHandler):\n\
         \x20   def do_GET(self):\n\
         \x20       parsed = urlparse(self.path)\n\
         \x20       if parsed.path == '/health':\n\
         \x20           self.respond(200, {{'ok': True}})\n\
         \x20           return\n\
         \x20       if parsed.path != '/barrier':\n\
         \x20           self.respond(404, {{'error': 'not found'}})\n\
         \x20           return\n\
         \n\
         \x20       query = parse_qs(parsed.query)\n\
         \x20       label = query.get('label', [''])[0]\n\
         \x20       search_query = query.get('q', [''])[0]\n\
         \x20       if not label:\n\
         \x20           self.respond(400, {{'error': 'label is required'}})\n\
         \x20           return\n\
         \n\
         \x20       concurrent_calls_at_release = self.wait_for_barrier()\n\
         \x20       if concurrent_calls_at_release is None:\n\
         \x20           self.respond(504, {{'error': f'timed out waiting for {{BARRIER_SIZE}} concurrent calls'}})\n\
         \x20           return\n\
         \n\
         \x20       self.respond(200, {{\n\
         \x20           'label': label,\n\
         \x20           'query': search_query,\n\
         \x20           'concurrentCallsAtRelease': concurrent_calls_at_release,\n\
         \x20       }})\n\
         \n\
         \x20   def wait_for_barrier(self):\n\
         \x20       global arrived, released_count\n\
         \x20       deadline = monotonic() + BARRIER_TIMEOUT_SECONDS\n\
         \x20       with barrier:\n\
         \x20           if released_count is not None:\n\
         \x20               return released_count\n\
         \x20           arrived += 1\n\
         \x20           if arrived == BARRIER_SIZE:\n\
         \x20               released_count = arrived\n\
         \x20               barrier.notify_all()\n\
         \x20               return released_count\n\
         \x20           while released_count is None:\n\
         \x20               remaining = deadline - monotonic()\n\
         \x20               if remaining <= 0:\n\
         \x20                   return None\n\
         \x20               barrier.wait(remaining)\n\
         \x20           return released_count\n\
         \n\
         \x20   def log_message(self, format, *args):\n\
         \x20       return\n\
         \n\
         \x20   def respond(self, status, body):\n\
         \x20       encoded = json.dumps(body).encode('utf-8')\n\
         \x20       self.send_response(status)\n\
         \x20       self.send_header('Content-Type', 'application/json')\n\
         \x20       self.send_header('Content-Length', str(len(encoded)))\n\
         \x20       self.end_headers()\n\
         \x20       self.wfile.write(encoded)\n\
         \n\
         ThreadingHTTPServer(('127.0.0.1', {FANOUT_SERVER_PORT}), Handler).serve_forever()\n"
    )
}

fn start_fanout_server_command() -> String {
    format!(
        "if ! curl -fsS http://127.0.0.1:{FANOUT_SERVER_PORT}/health >/dev/null; then\n\
         \x20 nohup python3 {FANOUT_SERVER_SHELL_PATH} >{FANOUT_SERVER_LOG_SHELL_PATH} 2>&1 &\n\
         fi\n\
         for attempt in $(seq 1 300); do\n\
         \x20 if curl -fsS http://127.0.0.1:{FANOUT_SERVER_PORT}/health >/dev/null; then exit 0; fi\n\
         \x20 sleep 0.1\n\
         done\n\
         cat {FANOUT_SERVER_LOG_SHELL_PATH} >&2\n\
         exit 1"
    )
}

adam::export!(adam::SandboxDefinition::Own(adam::OwnSandboxDefinition {
    backend: None,
    description: Some("Sandbox lifecycle fixture exercising bootstrap/on_session.".to_string()),
    on_session: Some(Arc::new(|ctx: adam::SandboxSessionContext| {
        Box::pin(async move {
            let sandbox = (ctx.use_session)(None).await?;
            sandbox
                .write_text_file(
                    SANDBOX_SESSION_MARKER_PATH,
                    SANDBOX_SESSION_MARKER_TOKEN.to_string(),
                )
                .await?;
            sandbox
                .write_text_file(FANOUT_SERVER_PATH, fanout_server_script())
                .await?;
            let start = sandbox
                .run(SandboxRunOptions::shell(start_fanout_server_command()))
                .await?;
            if start.exit_code != 0 {
                return Err(sandbox_error(format!(
                    "Fanout server failed to start (exit {}): {}",
                    start.exit_code, start.stderr
                )));
            }
            Ok(())
        })
    })),
    bootstrap: Some(Arc::new(|ctx: adam::SandboxBootstrapContext| {
        Box::pin(async move {
            let sandbox = (ctx.use_template)(None).await?;
            sandbox
                .write_text_file(SANDBOX_MARKER_PATH, SANDBOX_MARKER_TOKEN.to_string())
                .await?;
            // Install a custom CLI onto the PATH and make it executable. Later sessions inherit
            // it from the template without re-running bootstrap. eve's base image puts the
            // sandbox user's `~/.local/bin` on PATH; adam's `sandbox/Dockerfile` has no such
            // user, so the install also links the CLI into `/usr/local/bin`, which every Debian
            // image has on PATH. Only a container can take that install (the host-process dev
            // backend behind `serve --dev` must not write into the developer's `/usr/local/bin`),
            // so outside one the CLI install is skipped rather than failing every session's
            // bootstrap — `cli-install.eval.rs` skips itself unless `ADAM_SANDBOX=docker`.
            let mkdir = sandbox
                .run(SandboxRunOptions::shell(format!(
                    "test -f /.dockerenv && mkdir -p {SANDBOX_CLI_DIRECTORY_PATH} && test -w /usr/local/bin"
                )))
                .await?;
            if mkdir.exit_code != 0 {
                return Ok(());
            }
            sandbox
                .write_text_file(SANDBOX_CLI_PATH, cli_script())
                .await?;
            let chmod = sandbox
                .run(SandboxRunOptions::shell(format!(
                    "chmod +x {SANDBOX_CLI_PATH} && ln -sf {SANDBOX_CLI_PATH} /usr/local/bin/{SANDBOX_CLI_NAME}"
                )))
                .await?;
            if chmod.exit_code != 0 {
                return Err(sandbox_error(format!(
                    "bootstrap: chmod of {SANDBOX_CLI_PATH} failed: {}",
                    chmod.stderr
                )));
            }
            Ok(())
        })
    })),
    revalidation_key: Some(Arc::new(|| Ok(
        "agent-tools-sandbox-bootstrap-v3".to_string()
    ))),
}));
