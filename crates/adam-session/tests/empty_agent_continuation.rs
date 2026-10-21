//! Eve #4822/#4823: empty optional continuation IDs start a fresh task.
//! Adam retains its existing `agentId` wire identifier for this capability.
use adam_context::ContextContainer;
use adam_harness::handles::store::AgentOperation;
use adam_session::tasks::parent::subagent_task_projection::{
    ProjectSubagentTaskInput, project_subagent_task,
};
use serde_json::json;

#[test]
fn an_empty_optional_continuation_selects_the_same_fresh_task_as_omission() {
    let ctx = ContextContainer::default();
    let project = |input: &serde_json::Map<String, serde_json::Value>| {
        project_subagent_task(ProjectSubagentTaskInput {
            ctx: &ctx,
            input,
            name: "researcher",
            node_id: "subagents/researcher",
            call_id: "call-1",
            parent_session_id: "parent",
            parent_turn_id: "turn_0",
        })
    };
    let omitted = project(
        json!({"message":"Find the March incidents."})
            .as_object()
            .unwrap(),
    );
    let first_id = omitted.identity.unwrap().identity.id;
    assert!(!first_id.is_empty());
    for continuation in [json!(""), json!("  "), json!(null), json!(23)] {
        let model_input = json!({"message":"Find the March incidents.","agentId":continuation});
        let selected = project(model_input.as_object().unwrap());
        assert_eq!(selected.agent_id, first_id);
        let fresh = selected
            .identity
            .expect("empty control input starts rather than continues");
        assert_eq!(fresh.identity.id, first_id);
        assert!(
            matches!(fresh.operation, AgentOperation::Start { call_id, .. } if call_id == "call-1")
        );
        assert_eq!(model_input["message"], "Find the March incidents.");
    }
    let resumed = project(
        json!({"agentId":"existing-agent","message":"continue"})
            .as_object()
            .unwrap(),
    );
    assert!(resumed.identity.is_none());
    assert_eq!(resumed.agent_id, "existing-agent");
}
