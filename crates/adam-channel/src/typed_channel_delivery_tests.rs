//! Authored public replacements preserve runtime-owned context without reviving drops.
use super::*;
use adam_protocol::{InputResponse, UserContent};

fn original() -> DeliverPayload {
    let mut payload = DeliverPayload {
        message: Some(UserContent::text("Alice: yes")),
        input_responses: Some(vec![InputResponse {
            request_id: "question-1".into(),
            option_id: Some("yes".into()),
            text: None,
        }]),
        context: Some(vec!["Saved context".into()]),
        output_schema: Some(json!({"type":"object"}).as_object().unwrap().clone()),
        state: Some(json!({"increment":2}).as_object().unwrap().clone()),
        ..Default::default()
    };
    adam_protocol::attach_input_text(&mut payload.extra, Some("yes"));
    adam_protocol::attach_client_context(&mut payload.extra, Some(&["Turn-only context".into()]));
    payload
}

#[tokio::test]
async fn typed_delivery_state_only_no_replacement_preserves_public_and_private_input() {
    for async_hook in [false, true] {
        let channel = define_channel(
            ChannelDefinition::<()>::new(Vec::new())
                .state(json!({"count":0}))
                .deliver(move |payload, ctx| {
                    let count = payload.state.as_ref().unwrap()["increment"]
                        .as_u64()
                        .unwrap();
                    if !async_hook {
                        ctx.state.lock().insert("count".into(), json!(count));
                    }
                    async move {
                        if async_hook {
                            ctx.state.lock().insert("count".into(), json!(count));
                        }
                        Ok(None)
                    }
                }),
        );
        let ctx = build_adapter_context(&channel.adapter, session_context("typed-noop", None));
        let payload = original();
        let result = channel
            .adapter
            .behavior
            .deliver(&payload, &ctx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ctx.state_snapshot()["count"], 2);
        assert_eq!(result.message, payload.message);
        assert_eq!(result.input_responses, payload.input_responses);
        assert_eq!(result.context, payload.context);
        assert_eq!(result.output_schema, payload.output_schema);
        assert_eq!(result.input_text.as_deref(), Some("yes"));
        assert_eq!(
            result.client_context,
            Some(vec!["Turn-only context".into()])
        );
        assert!(result.message_auth.is_none());
        assert!(result.native_approval_receipts.is_empty());
    }
}

#[tokio::test]
async fn typed_delivery_empty_replacement_drops_private_context_and_answers() {
    let channel = define_channel(
        ChannelDefinition::<()>::new(Vec::new())
            .deliver(|_, _| async { Ok(Some(ChannelDeliveryReplacement::default())) }),
    );
    assert!(channel.adapter.behavior.has_deliver());
    let ctx = build_adapter_context(&channel.adapter, session_context("typed-drop", None));
    assert!(
        channel
            .adapter
            .behavior
            .deliver(&original(), &ctx)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn typed_delivery_only_hook_replaces_public_fields_and_preserves_original_private_context() {
    let observed = Arc::new(Mutex::new(0));
    let calls = observed.clone();
    let channel = define_channel(ChannelDefinition::<()>::new(Vec::new()).deliver(
        move |payload, _| {
            *calls.lock() += 1;
            async move {
                assert_eq!(payload.answer_text.as_deref(), Some("yes"));
                assert_eq!(payload.state.unwrap()["increment"], 2);
                Ok(Some(ChannelDeliveryReplacement {
                    history: None,
                    message: Some(UserContent::text("Transformed display")),
                    context: Some(vec!["Replacement context".into()]),
                    input_responses: payload.input_responses,
                    output_schema: payload.output_schema,
                    answer_text: None,
                }))
            }
        },
    ));
    assert!(channel.adapter.carries_behavior());
    let ctx = build_adapter_context(&channel.adapter, session_context("typed-replacement", None));
    let payload = original();
    let result = channel
        .adapter
        .behavior
        .deliver(&payload, &ctx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(*observed.lock(), 1);
    assert_eq!(
        result.message,
        Some(UserContent::text("Transformed display"))
    );
    assert_eq!(result.context, Some(vec!["Replacement context".into()]));
    assert_eq!(result.input_responses, payload.input_responses);
    assert_eq!(result.output_schema, payload.output_schema);
    assert_eq!(result.answer_text(), Some("yes"));
    assert_eq!(
        result.client_context,
        Some(vec!["Turn-only context".into()])
    );
    assert!(result.attributed_input_responses.is_none());
    assert!(result.native_approval_receipts.is_empty());
}

#[tokio::test]
async fn typed_delivery_nonstring_original_cannot_acquire_answer_authority_from_display_replacement()
 {
    let channel = define_channel(
        ChannelDefinition::<()>::new(Vec::new()).deliver(|_, _| async {
            Ok(Some(ChannelDeliveryReplacement {
                message: Some(UserContent::text("yes")),
                answer_text: Some("yes".into()),
                ..Default::default()
            }))
        }),
    );
    let ctx = build_adapter_context(&channel.adapter, session_context("typed-nonstring", None));
    for message in [None, Some(UserContent::Parts(Vec::new()))] {
        let payload = DeliverPayload {
            message,
            ..original()
        };
        let result = channel
            .adapter
            .behavior
            .deliver(&payload, &ctx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.message, Some(UserContent::text("yes")));
        assert!(result.input_text.is_none());
        assert!(result.text_responses_disabled);
    }
}

#[tokio::test]
async fn typed_delivery_explicit_raw_replacement_does_not_change_model_text_or_private_context() {
    for answer in ["no", ""] {
        let channel = define_channel(ChannelDefinition::<()>::new(Vec::new()).deliver(
            move |payload, _| async move {
                assert_eq!(payload.answer_text.as_deref(), Some("yes"));
                Ok(Some(ChannelDeliveryReplacement {
                    answer_text: Some(answer.into()),
                    ..payload.into_replacement()
                }))
            },
        ));
        let ctx = build_adapter_context(&channel.adapter, session_context("typed-override", None));
        let payload = original();
        let result = channel
            .adapter
            .behavior
            .deliver(&payload, &ctx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.message, payload.message);
        assert_eq!(result.input_text.as_deref(), Some(answer));
        assert_eq!(result.answer_text(), Some(answer));
        assert_eq!(
            result.client_context,
            Some(vec!["Turn-only context".into()])
        );
        assert!(result.message_auth.is_none());
        assert!(result.attributed_input_responses.is_none());
        assert!(result.native_approval_receipts.is_empty());
    }
}

#[tokio::test]
async fn typed_delivery_raw_text_alone_does_not_revive_an_explicit_drop() {
    let channel = define_channel(
        ChannelDefinition::<()>::new(Vec::new()).deliver(|_, _| async {
            Ok(Some(ChannelDeliveryReplacement {
                answer_text: Some("yes".into()),
                ..Default::default()
            }))
        }),
    );
    let ctx = build_adapter_context(&channel.adapter, session_context("typed-raw-drop", None));
    assert!(
        channel
            .adapter
            .behavior
            .deliver(&original(), &ctx)
            .await
            .unwrap()
            .is_none()
    );
}
