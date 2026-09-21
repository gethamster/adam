//! Custom entry point (deviates from the usual `adam::main!();`): mirrors eve's
//! `agent-compaction-regressions/agent/agent.ts`, whose scripted task model branches on which
//! regression case a turn names and tracks per-case call counts across the session — the same
//! shape as `agent-compaction-envelope`/`agent-compaction-measured`. See those fixtures'
//! `src/main.rs` for the fuller rationale. All four evals in this fixture are `t.skip`-ped
//! (see `evals/evals/*.eval.rs`): eve tags every one of them `real-model`, because
//! `agent.rs`'s `compaction.model` is the live matrix model, not the scripted task model — only
//! a real provider's summarization exercises the regressions this fixture pins. This mock is
//! therefore authored for structural completeness (so the crate compiles and a future run wired
//! to a real compaction model has a working task loop to drive), not because any currently
//! non-skipped eval exercises it.
include!(concat!(env!("OUT_DIR"), "/adam_modules.rs"));

fn main() {
    register_task_mock_model();
    ::adam::entry::main(&ADAM_MANIFEST);
}

fn register_task_mock_model() {
    adam::model::register_mock_model(
        "compaction-regression-task",
        crate::task_model::build(),
    );
}

mod task_model;
