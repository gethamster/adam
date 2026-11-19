//! Frozen #4289/#4288: model hydration never substitutes modified bytes for a staged upload.
use super::*;

fn missing_part(path: &str) -> UserContentPart {
    text(&format!(
        "FileNotFound: Current snapshot may be newer and does not contain {path}."
    ))
}

#[tokio::test]
async fn changed_length_content_or_address_degrades_to_the_existing_missing_file_note() {
    for mutation in [
        "same-size",
        "shorter",
        "longer",
        "recorded-length",
        "address",
        "short-address",
        "long-address",
        "empty-address",
    ] {
        let (sandbox, mock) = fresh();
        let original = small_image();
        let staged = stage_parts(
            &sandbox,
            None,
            vec![file(
                FileData::Bytes(original.clone()),
                "logo.png",
                "image/png",
            )],
        )
        .await;
        let mut reference = sandbox_ref(file_fields(&staged[0]).0);
        let bytes = match mutation {
            "same-size" => {
                let mut bytes = original.clone();
                *bytes.last_mut().unwrap() ^= 1;
                bytes
            }
            "shorter" => original[..original.len() - 1].to_vec(),
            "longer" => [original.clone(), vec![0]].concat(),
            "recorded-length" => {
                reference.size += 1;
                original.clone()
            }
            "address" => {
                reference.path = format!("{ATTACHMENTS_ROOT}/0000000000000000/logo.png");
                original.clone()
            }
            "short-address" | "long-address" | "empty-address" => {
                let address = reference.path.rsplit('/').nth(1).unwrap();
                let address = match mutation {
                    "short-address" => address[..8].to_string(),
                    "long-address" => format!("{address}0"),
                    _ => String::new(),
                };
                reference.path = format!("{ATTACHMENTS_ROOT}/{address}/logo.png");
                original.clone()
            }
            _ => unreachable!(),
        };
        sandbox
            .write_binary_file(&reference.path, bytes::Bytes::from(bytes.clone()))
            .await
            .unwrap();
        assert_eq!(
            sandbox
                .read_binary_file(&reference.path)
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            bytes,
            "the fixture must return the actual latest write"
        );
        let part = url_file(
            adam_protocol::attachments::encode_sandbox_ref(&reference)
                .unwrap()
                .as_str(),
            &reference.path,
            "image/png",
        );
        let before = vec![user_parts(vec![part])];
        let after = hydrated_parts(&hydrate_in(&sandbox, before.clone()).await);
        assert_eq!(after, vec![missing_part(&reference.path)], "{mutation}");
        assert!(matches!(
            &before[0],
            ModelMessage::User { content: UserMessageContent::Parts(parts), .. }
                if matches!(&parts[0], UserContentPart::File { data: FileData::Url(_), .. })
        ));
        assert_eq!(
            mock.writes().len(),
            2,
            "hydration must never rewrite the file"
        );
    }
}

fn model_attachment_parts(model: &ScriptedModel, index: usize) -> Vec<UserContentPart> {
    model.requests.lock()[index]
        .messages
        .iter()
        .filter_map(|message| match message {
            ModelMessage::User {
                content: UserMessageContent::Parts(parts),
                ..
            } => Some(parts),
            _ => None,
        })
        .flatten()
        .cloned()
        .collect()
}

#[tokio::test]
async fn default_model_hydration_checks_each_call_without_losing_approval_or_replaying_a_tool() {
    let (sandbox, mock) = fresh();
    let context = bound_context(Some(sandbox.clone()), None);
    let bound_session = test_context()
        .lock()
        .get(&adam_context::keys::SESSION_KEY)
        .cloned()
        .unwrap();
    context
        .lock()
        .set_virtual_context(&adam_context::keys::SESSION_KEY, bound_session);
    let original = small_image();
    let model = ScriptedModel::new(|_, index| {
        if index == 0 {
            Ok(vec![
                tool_call("completed-call", "status", json!({"command":"status"})),
                tool_call("pending-call", "guarded", json!({"command":"publish"})),
                finish(FinishReason::ToolCalls, ModelUsage::default()),
            ])
        } else {
            Ok(reply(
                "The attachment is unavailable; approval remains separate.",
                FinishReason::Stop,
            ))
        }
    });
    let completed_runs = StdArc::new(PlMutex::new(0));
    let guarded_runs = StdArc::new(PlMutex::new(0));
    let mut completed = bash_tool(json!("already completed"), &completed_runs);
    completed.name = "status".into();
    let mut guarded = bash_tool(json!("published once"), &guarded_runs);
    guarded.name = "guarded".into();
    guarded.approval = Some(Approval::always());
    let collector = EventCollector::new();
    let mut config = scripted_config(
        RunMode::Conversation,
        tool_map(vec![completed, guarded]),
        &model,
        &collector,
    );
    config.approval_wait_message_policy = crate::types::ApprovalWaitMessagePolicy::Join;
    let harness = ToolLoopHarness::new(config);
    let first = adam_context::scoped(
        context.clone(),
        harness.run_step(
            test_session(),
            Some(StepInput {
                message: Some(UserContent::Parts(vec![
                    text("Inspect this image, check status, and prepare publishing."),
                    file(FileData::Bytes(original.clone()), "logo.png", "image/png"),
                ])),
                ..Default::default()
            }),
        ),
    )
    .await
    .unwrap();
    assert!(first.next.is_park());
    let pending = pending_ids(&first.session);
    assert_eq!(pending.len(), 1);
    assert_eq!(*completed_runs.lock(), 1);
    assert_eq!(*guarded_runs.lock(), 0);
    assert!(model_attachment_parts(&model, 0).iter().any(|part| {
        matches!(part, UserContentPart::File { data: FileData::Bytes(bytes), .. } if bytes == &original)
    }));
    let reference = sandbox_ref(file_fields(&hydrated_parts(&first.session.history)[1]).0);
    let mut replacement = original.clone();
    *replacement.last_mut().unwrap() ^= 1;
    sandbox
        .write_binary_file(&reference.path, bytes::Bytes::from(replacement))
        .await
        .unwrap();
    // Restore the actual checkpoint rather than relying on an in-memory hydrated prompt.
    let checkpoint: HarnessSession =
        serde_json::from_value(serde_json::to_value(&first.session).unwrap()).unwrap();
    let follow_up = adam_context::scoped(
        context.clone(),
        harness.run_step(
            checkpoint,
            Some(user_input("What remains before publishing?")),
        ),
    )
    .await
    .unwrap();
    assert!(follow_up.next.is_park());
    assert_eq!(pending_ids(&follow_up.session), pending);
    assert_eq!(*completed_runs.lock(), 1);
    assert_eq!(*guarded_runs.lock(), 0);
    let second_parts = model_attachment_parts(&model, 1);
    assert!(second_parts.contains(&missing_part(&reference.path)));
    assert!(!second_parts.iter().any(|part| matches!(
        part,
        UserContentPart::File {
            data: FileData::Bytes(_),
            ..
        }
    )));
    assert!(
        history_json(&follow_up.session)
            .to_string()
            .contains("eve-sandbox:")
    );
    assert!(
        !history_json(&follow_up.session)
            .to_string()
            .contains("FileNotFound:")
    );
    let approval_id = pending.iter().next().unwrap();
    let approved = adam_context::scoped(
        context,
        harness.run_step(follow_up.session, Some(respond_to(approval_id, "approve"))),
    )
    .await
    .unwrap();
    assert!(pending_ids(&approved.session).is_empty());
    assert_eq!(*completed_runs.lock(), 1, "completed work must not replay");
    assert_eq!(
        *guarded_runs.lock(),
        1,
        "only the approved pending tool may run"
    );
    assert_eq!(model.calls(), 3);
    assert!(model_attachment_parts(&model, 2).contains(&missing_part(&reference.path)));
    assert_eq!(mock.writes().len(), 2);
    assert!(events_of(&collector, "turn.failed").is_empty());
}
