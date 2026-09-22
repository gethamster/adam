//! `evals/skill-script-resource.eval.ts`: a dist-only extension preserves JavaScript (here:
//! shell) files inside packaged skills.

#[adam::eval(
    description: "A dist-only extension preserves JavaScript files inside packaged skills."
)]
async fn skill_script_resource(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "Root cause #1 (named by this skip before the fix) is fixed: a compiled skill's whole \
         directory tree (SKILL.md + scripts/ + any other sibling files), not just its `files` \
         map, is now mounted through `crates/adam-sandbox/src/workspace.rs::seed_workspace`, \
         which resolves a seed file's literal `$HOME/.agents/skills/...` model path \
         (`crate::skills::SKILL_ROOT_MODEL_PATH`) against the sandbox's real, probed skill root \
         before writing — ported from eve's `writeSandboxSeedFiles` \
         (`execution/sandbox/bindings/local-backend-utils.ts`) calling `resolveSandboxModelPath` \
         per file; see `crates/adam-sandbox/src/workspace.rs`'s \
         `resolves_the_model_skill_root_against_a_usable_home` and \
         `falls_back_to_the_workspace_skill_root_without_a_usable_home` tests. Running this eval \
         live against a real process-backend sandbox (`ADAM_DB=<fresh> cargo run -p \
         extensions-evals -- skill-script-resource`) surfaced a second, deeper, *pre-existing* \
         gap that blocks it from actually passing: `cargo run -p extensions-evals` builds a \
         `RuntimeCompiledArtifactsSource::Bundled` agent (no on-disk `.adam/compile` app root at \
         runtime), and `adam-session::sandbox_provider::collect_seed_files` explicitly returns \
         `Ok(Vec::new())` for that case (see its doc comment: \"`Bundled` artifact sources ... \
         have nothing to walk here: their resources ship as embedded `LinkedResource` bytes, a \
         separate materialization path outside this crate's scope\"). That separate path, \
         `adam_runtime::workspace::materialize_linked_workspace` (which already handles a \
         `skills/`-prefixed `LinkedResource::Workspace` sibling correctly), is never called from \
         anywhere in the tree — so a bundled binary's static/authored skills (this fixture's \
         `toolkit__toolkit-guide`, `local-guide`, etc.) are never seeded into any sandbox \
         backend at all, independent of the `$HOME`-path bug. A second, unrelated finding from \
         the same run: `crates/adam-tools/src/tools/load_skill.rs`'s `AUTHORED_SKILLS_KEY` \
         (`crates/adam-tools/src/skills.rs`) is never bound by the runtime anywhere in the tree, \
         so `load_skill` can never resolve a static/authored skill by name even when its files \
         are mounted; only dynamic (resolver-produced) skills work today. Both gaps are outside \
         this task's crates (`adam-session`/`adam-runtime` wiring, not `adam-sandbox`/ \
         `adam-tools` seeding) and outside its budget. Gap to close: wire \
         `materialize_linked_workspace`'s output into the `Bundled` source's prewarm/on-session \
         seed files (mirroring `collect_seed_files`'s on-disk walk), and bind \
         `AUTHORED_SKILLS_KEY` from the resolved agent's compiled `skills` list once per step; \
         then replace this skip with the scripted `load_skill` + `bash` sequence.",
    ))
}
