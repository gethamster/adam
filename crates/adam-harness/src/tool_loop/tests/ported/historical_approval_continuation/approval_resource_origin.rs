//! Eve #3763: prepare each pending response in its own originating resource frame.

use super::*;
use adam_definitions::approval::ApprovalResponseDecision;

#[tokio::test]
async fn cold_approval_policies_restore_each_origin_without_borrowing_the_response_turn() {
    let mut f = Fixture::new("eve-3763-independent-origins", true);
    f.gate(&["gateA"]).await;
    f.calls(&["gateB"]);
    f.drive(Some(user_input("Prepare a second independent change")))
        .await;
    let batches = get_pending_input_batches(f.session.state.as_ref());
    assert_eq!(batches.len(), 2);
    let expected: Vec<_> = batches
        .iter()
        .map(|batch| {
            let event = batch
                .event
                .as_ref()
                .expect("actual harness records the origin");
            (
                batch.requests[0].action.tool_name.clone(),
                event.turn_id.clone(),
                event.sequence,
            )
        })
        .collect();
    assert_ne!(
        expected[0].1, expected[1].1,
        "the fixture must create independent originating turns"
    );
    let first = f.response("gateA", "approve").input_responses.unwrap();
    let second = f.response("gateB", "approve").input_responses.unwrap();
    let response = StepInput {
        input_responses: Some(first.into_iter().chain(second).collect()),
        ..Default::default()
    };
    let restored = StdArc::new(PlMutex::new(Vec::<(String, u64)>::new()));
    let resource_frame = StdArc::new(PlMutex::new(None::<(String, u64)>));
    let policies = StdArc::new(PlMutex::new(Vec::new()));
    let mut config = f.harness.config().clone();
    let resolver_log = restored.clone();
    let current_resource = resource_frame.clone();
    config.resolve_step_dynamic_tools = Some(Arc::new(move |input| {
        let resolver_log = resolver_log.clone();
        let current_resource = current_resource.clone();
        Box::pin(async move {
            let frame = (input.event.turn_id, input.event.sequence);
            resolver_log.lock().push(frame.clone());
            *current_resource.lock() = Some(frame);
            Ok(())
        })
    }));
    for name in ["gateA", "gateB"] {
        let current_resource = resource_frame.clone();
        let policies = policies.clone();
        config.tools.get_mut(name).unwrap().approval = Some(Approval::Configured {
            request: Approval::always().request_policy().clone(),
            response: Some(Arc::new(move |context| {
                policies.lock().push((
                    context.request.tool_name.clone(),
                    current_resource.lock().clone(),
                ));
                assert_eq!(
                    context.responder.principal_id, "bob",
                    "restoration cannot replace verified responder"
                );
                assert!(
                    context.request.principal.is_none(),
                    "anonymous originating caller remains unattributed"
                );
                Box::pin(async {
                    Ok(ApprovalResponseDecision::Rejected {
                        reason: "Keep both requests answerable".into(),
                    })
                })
            })),
        });
    }
    // A fresh harness and serialized session use only public current resolver/callback ports.
    f.harness = ToolLoopHarness::new(config);
    f.session = serde_json::from_value(serde_json::to_value(&f.session).unwrap()).unwrap();
    let before = get_harness_emission_state(f.session.state.as_ref());
    let calls_before = f.model.calls();
    f.collector.clear();
    f.drive_as(Some(response), Some(actor("bob"))).await;
    assert_eq!(f.model.calls(), calls_before);
    assert!(f.executions.lock().is_empty());
    assert_eq!(f.pending().len(), 2);
    assert_eq!(policies.lock().len(), 2);
    let expected_frames: Vec<_> = expected
        .iter()
        .map(|(_, turn, sequence)| (turn.clone(), *sequence))
        .collect();
    assert_eq!(
        *restored.lock(),
        expected_frames,
        "each policy needs its own originating resource restoration"
    );
    let expected_policies: Vec<_> = expected
        .into_iter()
        .map(|(tool, turn, sequence)| (tool, Some((turn, sequence))))
        .collect();
    assert_eq!(
        *policies.lock(),
        expected_policies,
        "current response emission coordinates cannot stand in for either original turn"
    );
    let after = get_harness_emission_state(f.session.state.as_ref());
    assert_eq!(after.turn_id, before.turn_id);
    assert_eq!(after.sequence, before.sequence);
    assert!(
        !f.collector.types().contains(&"turn.started"),
        "restoring resources alone cannot emit a public turn"
    );
}
