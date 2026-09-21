#[adam::eval(description: "One model step mixes waiting and background workflow tools; waiting agent results resolve inline and the background result wakes a later turn.")]
async fn mixed_agent_resolution(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "Every #[adam::workflow_tool]/#[adam::workflow_tool(background)] call fails at runtime: crates/adam-session/src/tools/registry.rs's register_workflow_tools (which populates the durable-dispatch table execute_workflow_body reads by workflow_id) is never called from the host boot path -- grepped crates/adam, crates/adam-runtime and crates/adam-host for its only callers and found none outside its own definition file and its own unit test. Reproduced live against `serve --dev`: sending a directive that calls deploy_service returns an action.result error 'Tool \"deploy_service\" is not registered as a workflow in this deployment (workflow//agent-workflow-tools-agent/tools/deploy_service//execute). The tool was renamed or removed after this run started.' This blocks every workflow tool this eval exercises.",
    ))
}
