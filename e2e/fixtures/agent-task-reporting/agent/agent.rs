// The agent-task-reporting e2e fixture: a root coordinator delegates three checklist entries to
// background `agent` tasks (adam-tasks' TaskStatus/TaskCommand kernel underneath), one of which
// nests a further blocking workflow-tool delegation to `warehouse-worker`. eve's two upstream
// evals are tagged `real-model` and eve's own `e2eModel()` throws rather than substitute a mock
// model for them ("Warehouse reporting requires a real CI model") — see evals/evals/*.eval.rs for
// why both stay `t.skip`-ped here. The authored surface (this agent, its tools, and the nested
// subagent) is still ported in full so a later agent can wire the evals for real once adam grows
// a mock-model-compatible (or real-model) path for cohort/reporting assertions.
adam::agent! {
    model: e2e_config::e2e_model("task-reporting"),
    // A mock instance is not in the gateway catalog, so its context window is authored.
    model_context_window_tokens: 1_000_000,
}
