use adam_evals::EvalAssertions;
use adam_evals::ToolCallMatchOptions;
use regex::Regex;

/// Mirrors `agent/sandbox/sandbox.rs`: the CLI `bootstrap` installs onto PATH and the token it
/// prints.
const SANDBOX_CLI_NAME: &str = "eve-greet";
const SANDBOX_CLI_TOKEN: &str = "eve-greet-cli-ok-R7M";

/// `bootstrap` installed a custom Python CLI onto the PATH. Invoking it by name (no path)
/// through the `bash` tool proves the bootstrap-provisioned tooling is both on the PATH and
/// executable in later sessions, and that the base image's Python runtime ran the
/// bootstrap-authored script.
#[adam::eval(description: "Sandbox: a custom CLI installed in bootstrap is on the PATH for later sessions.")]
async fn cli_install(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    // The PATH-installed CLI is a container-image premise (eve runs this fixture on its docker /
    // Vercel base image). This fixture's `evals/src/main.rs` spawns the server on the docker
    // backend by default; a run that names another backend through `ADAM_SANDBOX` cannot install
    // onto PATH, so skip rather than fail there.
    #[allow(clippy::disallowed_methods)] // eval-runner configuration, not a workflow body
    let backend = std::env::var("ADAM_SANDBOX").unwrap_or_else(|_| "docker".to_string());
    if backend != "docker" {
        return Err(t.skip(&format!(
            "requires the docker sandbox backend (ADAM_SANDBOX={backend}): the CLI installed by \
             bootstrap lives on the container image's PATH, which no other backend provides."
        )));
    }
    let turn = t
        .send_text(&format!(
            "Run the bash command `{SANDBOX_CLI_NAME} sandbox` and reply with its output verbatim."
        ))
        .await?;
    turn.expect_ok()?;
    t.succeeded();
    turn.called_tool(
        "bash",
        ToolCallMatchOptions {
            output: Some(
                Regex::new(&format!("{SANDBOX_CLI_TOKEN}:sandbox"))
                    .expect("valid regex")
                    .into(),
            ),
            ..Default::default()
        },
    );
    turn.message_includes(format!("{SANDBOX_CLI_TOKEN}:sandbox"));
    Ok(())
}
