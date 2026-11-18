use super::*;
use adam_definitions::approval::{
    ApprovalMemory, ApprovalResponseDecision, ApprovalStatus, RememberRequest, RememberedApproval,
    RememberedApprovalOutcome, evaluate_approval,
};

#[tokio::test]
async fn direct_evaluation_field_is_scoped_to_the_exact_connection_target() {
    for targets in [
        [("a", "list_issues"), ("b", "list_issues")],
        // These pairs share the same display name but are different callable entries.
        [("a", "b__c"), ("a__b", "c")],
    ] {
        let mut registry = Registry::new(&[targets[0].0, targets[1].0], false);
        Arc::get_mut(&mut registry).unwrap().approval = Some(Approval::Configured {
            request: Arc::new(|context| {
                Box::pin(async move {
                    // Authored policies may read the supplied field directly. The wrapper owns
                    // final-target binding, independently of the helper an author chooses.
                    let evaluation = context.evaluation.as_ref().unwrap();
                    let remembered = evaluation.read("once");
                    Ok(
                        if !remembered.pending
                            && remembered.entry.is_some_and(|entry| {
                                entry.outcome == RememberedApprovalOutcome::Accepted
                            })
                        {
                            ApprovalStatus::Approved { reason: None }
                        } else {
                            evaluation.ask(RememberRequest {
                                key: "once".into(),
                                state: None,
                            })
                        },
                    )
                })
            }),
            response: Some(Arc::new(|_| {
                Box::pin(async { Ok(ApprovalResponseDecision::Allowed) })
            })),
        });
        within(registry, async {
            let DynamicToolResult::Map(tools) = resolve_connection_tools().await.unwrap() else {
                panic!("tools expected")
            };
            let policy = tools["connection_execute"].approval.as_ref().unwrap().request_policy();
            let input = |(connection, tool): (&str, &str)| json!({"connection":connection,"tool":tool,"input":{"id":1}});
            let first = evaluate_approval(policy, policy_context(input(targets[0]), Default::default()), ApprovalMemory::default(), false).await.unwrap();
            let remembered = first.remember.unwrap();
            let response = tools["connection_execute"].approval.as_ref().unwrap().response_policy().unwrap();
            assert_eq!(response(response_context(input(targets[0]))).await.unwrap(), ApprovalResponseDecision::Allowed,
                "an evaluator-issued prompt must retain its exact connection pin for responder authorization");
            let mut memory = ApprovalMemory::default();
            memory.remembered.insert(remembered.key.clone(), RememberedApproval {
                outcome:RememberedApprovalOutcome::Accepted, request_id:"approval-1".into(), state:None,
            });
            let same = evaluate_approval(policy, policy_context(input(targets[0]), Default::default()), memory.clone(), false).await.unwrap();
            assert_eq!(same.status, ApprovalStatus::Approved { reason:None });
            let mut other = policy_context(input(targets[1]), Default::default());
            other.call_id = "another-call".into();
            let other = evaluate_approval(policy, other, memory, false).await.unwrap();
            assert_eq!(other.status, ApprovalStatus::UserApproval);
            assert_ne!(other.remember.unwrap().key, remembered.key);
        }).await;
    }
}
