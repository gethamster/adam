#[adam::eval(description: "Sandbox: a custom CLI installed in bootstrap is on the PATH for later sessions.")]
async fn cli_install(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    return Err(t.skip(
        "not ported: eve's `agent/sandbox/sandbox.ts` bootstrap also generates and installs a \
         Python CLI script onto PATH (chmod +x, mkdir -p ~/.local/bin), which this fixture's \
         `agent/sandbox/sandbox.rs` intentionally left out (see the fixture's final report) to \
         keep the ported bootstrap to its marker-file core; the underlying adam sandbox \
         primitives (`SandboxSession::run`/`write_text_file`) are available and this could be \
         ported in a follow-up.",
    ));
}
