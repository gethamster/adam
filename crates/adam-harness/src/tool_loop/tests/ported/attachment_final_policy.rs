//! Final file policy decisions happen before writes and before the actual model request.
use super::*;
use adam_channel::upload_policy::{AllowedMediaTypes, UploadPolicy, UploadPolicyConfig};
use adam_protocol::attachments::{AttachmentRef, encode_attachment_ref};

fn limited(max_bytes: u64, media_types: AllowedMediaTypes) -> UploadPolicy {
    UploadPolicy::Config(UploadPolicyConfig {
        max_bytes,
        allowed_media_types: media_types,
    })
}

#[tokio::test]
async fn final_resolver_bytes_override_declared_size_and_only_the_allowed_sibling_is_written() {
    let adapter = fetching_adapter(json!({}), |_, _| {
        Ok(Some(FetchFileResult::from(b"123456789".to_vec())))
    })
    .with_upload_policy(limited(4, AllowedMediaTypes::Any));
    let reference = encode_attachment_ref(&AttachmentRef {
        params: json!({"file":"declared-small"}),
        size: Some(1),
    });
    let (sandbox, mock) = fresh();
    let collector = EventCollector::new();
    let model =
        ScriptedModel::new(|_, _| Ok(reply("Received the allowed file.", FinishReason::Stop)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let input = StepInput {
        message: Some(UserContent::Parts(vec![
            file(
                FileData::Url(reference),
                "large.bin",
                "application/octet-stream",
            ),
            file(FileData::Bytes(b"ok".to_vec()), "allowed.txt", "text/plain"),
        ])),
        ..Default::default()
    };
    let result = adam_context::scoped(
        bound_context(Some(sandbox), Some(adapter)),
        harness.run_step(test_session(), Some(input)),
    )
    .await
    .unwrap();
    assert!(result.next.is_park());
    assert_eq!(mock.writes().len(), 1);
    assert_eq!(mock.writes()[0].content, b"ok");
    let requests = model.requests.lock();
    assert_eq!(requests.len(), 1);
    let request = serde_json::to_string(&requests[0].messages).unwrap();
    assert!(request.contains("large.bin was not accepted"), "{request}");
    assert!(request.contains("9 bytes") && request.contains("4-byte upload limit"));
    assert!(!request.contains("declared-small"));
}

#[tokio::test]
async fn final_mime_refusal_uses_actual_signatures_for_resolver_and_inline_bytes() {
    let adapter = fetching_adapter(json!({}), |_, _| {
        Ok(Some(FetchFileResult {
            bytes: bytes::Bytes::from_static(b"%PDF-1.7"),
            media_type: Some("image/png".into()),
            filename: None,
        }))
    })
    .with_upload_policy(limited(
        1024,
        AllowedMediaTypes::List(vec!["image/*".into()]),
    ));
    let (sandbox, mock) = fresh();
    let staged = stage_parts(
        &sandbox,
        Some(adapter),
        vec![
            url_file("https://private.example/file", "remote.png", "image/png"),
            file(
                FileData::Bytes(b"%PDF-1.7".to_vec()),
                "inline.png",
                "image/png",
            ),
        ],
    )
    .await;
    assert!(mock.writes().is_empty());
    for (part, name) in staged.iter().zip(["remote.png", "inline.png"]) {
        let UserContentPart::Text { text, .. } = part else {
            panic!("file must become a note")
        };
        assert!(
            text.contains(name) && text.contains("application/pdf") && text.contains("not allowed"),
            "{text}"
        );
        assert!(!text.contains("private.example"));
    }
}

#[tokio::test]
async fn disabled_policies_reject_even_empty_bytes_on_a_behaviorless_adapter() {
    for policy in [
        UploadPolicy::Disabled,
        limited(0, AllowedMediaTypes::Any),
        limited(1024, AllowedMediaTypes::List(Vec::new())),
    ] {
        let adapter = ChannelAdapter::bare("policy-only").with_upload_policy(policy);
        assert!(!adapter.behavior.has_deliver());
        assert!(adapter.fetch_file().is_none());
        let (sandbox, mock) = fresh();
        let staged = stage_parts(
            &sandbox,
            Some(adapter),
            vec![file(FileData::Bytes(Vec::new()), "empty.txt", "text/plain")],
        )
        .await;
        assert!(mock.writes().is_empty());
        assert!(
            matches!(&staged[0],UserContentPart::Text{text,..}if text.contains("does not accept file uploads"))
        );
    }
}

#[tokio::test]
async fn resolver_notes_keep_safe_reasons_and_private_causes_separate_at_the_actual_model_boundary()
{
    // Other tests can first register the shared staging callsite on an uncaptured thread.
    // Keep two live dispatchers so tracing computes interest across both, rather than its
    // single-dispatcher shortcut caching that other thread's NoSubscriber interest.
    let _other_dispatch = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let (_guard, logs) = super::super::logging::capture_logs();
    let adapter = fetching_adapter(json!({}), |url, _| {
        if url.ends_with("safe") {
            let mut safe = adam_channel::attachment_error(
                "Ask for a smaller file.",
                Some("private cause https://secret.example/?token=private-token".into()),
            );
            safe.adapter_kind = Some("forged-channel".into());
            Err(Box::new(safe))
        } else {
            Err("raw private cause https://secret.example/?token=private-token".into())
        }
    });
    let (sandbox, mock) = fresh();
    let collector = EventCollector::new();
    let model =
        ScriptedModel::new(|_, _| Ok(reply("Please send another file.", FinishReason::Stop)));
    let harness = ToolLoopHarness::new(scripted_config(
        RunMode::Conversation,
        HarnessToolMap::new(),
        &model,
        &collector,
    ));
    let input = StepInput {
        message: Some(UserContent::Parts(vec![
            url_file(
                "https://files.example/safe",
                "safe.bin",
                "application/octet-stream",
            ),
            url_file(
                "https://files.example/generic",
                "generic.bin",
                "application/octet-stream",
            ),
        ])),
        ..Default::default()
    };
    let result = adam_context::scoped(
        bound_context(Some(sandbox), Some(adapter)),
        harness.run_step(test_session(), Some(input)),
    )
    .await
    .unwrap();
    assert!(result.next.is_park());
    assert!(mock.writes().is_empty());
    let requests = model.requests.lock();
    assert_eq!(requests.len(), 1);
    let visible = serde_json::to_string(&requests[0].messages).unwrap();
    assert!(visible.contains("Ask for a smaller file."));
    assert!(visible.contains("Attachment retrieval failed in the"));
    for private in ["secret.example", "private-token", "forged-channel"] {
        assert!(!visible.contains(private));
        assert!(!history_json(&result.session).to_string().contains(private));
    }
    let entries =
        super::super::logging::logged(&logs, "attachment resolver failed — degrading to text part");
    assert_eq!(entries.len(), 2, "captured logs: {:?}", *logs.lock());
    for entry in entries {
        assert_eq!(entry["adapter_kind"], "custom-channel");
        assert!(
            entry.get("error").is_none(),
            "resolver causes may contain credentials"
        );
        assert!(!format!("{entry:?}").contains("private-token"));
    }
}
