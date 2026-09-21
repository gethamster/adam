#[adam::eval(description: "A bundled workflow webhook accepts a public callback and preserves its response.")]
async fn webhook_deploy(t: adam_evals::EvalContext) -> Result<(), adam_evals::EvalAbort> {
    Err(t.skip(
        "adam's authored WorkflowToolContext (crates/adam-definitions/src/tool.rs) exposes only agent/agents/ask/sleep to a workflow tool body -- there is no create_webhook/public-callback primitive an authored tool can reach yet (adam_workflow::WorkflowCtx has one, but only the runtime's WorkflowBodyContext holds it, not the trait object handed to authors). See the TODO on agent/tools/webhook_deploy.rs: its body substitutes constructing the callback payload directly instead of round-tripping a real inbound HTTP request through a public webhook route, which is exactly the mechanism this eval exists to exercise. (The separate register_workflow_tools boot-registration gap this eval used to also cite is fixed: crates/adam/src/serve.rs now calls adam_session::register_workflow_tools at boot.)",
    ))
}
