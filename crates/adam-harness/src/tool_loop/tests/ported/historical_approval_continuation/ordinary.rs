use super::*;

#[tokio::test]
async fn ordinary_tool_success_errors_and_invalid_inputs_complete_with_and_without_old_approval() {
    for pending in [false, true] {
        for variant in ["read", "write", "parallel", "fail", "invalid"] {
            let mut f = Fixture::new(&format!("ordinary-{pending}-{variant}"), false);
            if pending {
                f.gate(&["gateA"]).await;
            }
            match variant {
                "parallel" => f.calls(&["read", "write"]),
                "invalid" => f.calls_with_input(vec![("read", json!({"n":"invalid"}))]),
                name => f.calls(&[name]),
            }
            f.answer("Unrelated work completed");
            let result = f
                .drive(Some(user_input("Finish unrelated tool work")))
                .await;
            assert_answer(&result, "Unrelated work completed");
            let expected = match variant {
                "parallel" => vec!["read", "write"],
                "invalid" => vec![],
                name => vec![name],
            };
            let mut actual = f.executions.lock().clone();
            actual.sort();
            assert_eq!(actual, expected, "{pending}/{variant}");
            assert_eq!(f.pending().len(), usize::from(pending));
            assert_eq!(f.model.calls(), if pending { 3 } else { 2 });
            let prompt =
                serde_json::to_string(&f.model.requests.lock().last().unwrap().messages).unwrap();
            match variant {
                "invalid" => assert!(prompt.contains("AI_InvalidToolInputError")),
                "fail" => assert!(prompt.contains("Recoverable tool failure")),
                _ => {
                    for name in expected {
                        assert!(prompt.contains(&format!("{name}-RESULT")));
                    }
                }
            }
            if pending {
                f.answer("Saved approval completed");
                f.drive(Some(f.response("gateA", "approve"))).await;
                assert_eq!(
                    f.executions.lock().iter().filter(|n| *n == "gateA").count(),
                    1
                );
                assert!(f.pending().is_empty());
            }
        }
    }
}

#[tokio::test]
async fn final_output_alongside_a_tool_does_not_consume_the_old_approval() {
    let mut f = Fixture::new("final-output-with-old-approval", false);
    f.gate(&["gateA"]).await;
    f.session.output_schema = Some(object(json!({
        "type":"object", "properties":{"status":{"type":"string"}},
        "required":["status"], "additionalProperties":false
    })));
    f.calls_with_input(vec![
        ("read", json!({"n":1})),
        ("final_output", json!({"status":"ready"})),
    ]);
    let result = f
        .drive(Some(user_input("Read and return structured output")))
        .await;
    assert_eq!(
        result.settled_turn.unwrap().output,
        json!({"status":"ready"})
    );
    assert_eq!(*f.executions.lock(), vec!["read"]);
    assert_eq!(f.pending()[0].action.tool_name, "gateA");
}
