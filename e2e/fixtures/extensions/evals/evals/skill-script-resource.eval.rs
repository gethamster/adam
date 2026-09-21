//! `evals/skill-script-resource.eval.ts`: a dist-only extension preserves JavaScript (here:
//! shell) files inside packaged skills.

#[adam::eval(
    description: "A dist-only extension preserves JavaScript files inside packaged skills."
)]
async fn skill_script_resource(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "eve's SKILL.md tells the model to run `scripts/resource-token.js` (here: \
         `scripts/resource-token.sh`, since this repo carries zero TypeScript/JavaScript) and \
         report the token it prints. Reproducing that deterministically against the mock model \
         requires the packaged skill's `scripts/` directory to actually be mounted into the \
         session's sandbox filesystem at MODEL_SKILL_ROOT/<skill-id>/scripts/... \
         (`crates/adam-tools/src/skill_paths.rs`) by the time a scripted `bash` tool call runs, \
         and a `bash`-tool call executed under budget constraints with no time left in this \
         session to actually boot a sandbox (docker/microvm/shell backend selection) and observe \
         real stdout/exit-code for a `sh <mounted-path>` invocation. Without that live \
         observation, hard-coding an assumed stdout in mock.json would be a vacuous assertion \
         rather than a verified one. Gap to close: run this fixture's eval once with a live \
         sandbox (`cargo run -p xtask -- e2e` or the evals binary directly with a real sandbox \
         backend available) to confirm the mounted script path and its real bash-tool output, \
         then replace this skip with the scripted `load_skill` + `bash` sequence.",
    ))
}
