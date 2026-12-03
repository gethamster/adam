//! Extends the existing ingress/SQLite fixture sequentially, sharing its authored tools safely.
use super::*;
use adam_channel::adapter::{AdapterBehavior, default_deliver_result};
use adam_channel::adapter_context::AdapterContext;
use adam_channel::channel_address::ChannelAddressInput;
use adam_channel::channel_operations::{ChannelSendOptions, create_channel_operations};
use adam_definitions::BoxFuture;
use adam_protocol::{StepInput, UserContentPart};

struct Wrapped;
impl AdapterBehavior for Wrapped {
    fn has_deliver(&self) -> bool {
        true
    }
    fn deliver<'a>(
        &'a self,
        payload: &'a DeliverPayload,
        _: &'a AdapterContext,
    ) -> BoxFuture<'a, Result<Option<StepInput>, adam_channel::BoxError>> {
        Box::pin(async move {
            let mut result = default_deliver_result(payload).unwrap_or_default();
            if let Some(message) = &payload.message {
                let replace =
                    matches!(message,UserContent::Text(text) if text.contains("replace-answer"));
                let rewrite = matches!(message,UserContent::Text(text) if text.contains("rewrite-to-approve"));
                result.message = Some(if rewrite {
                    "approve".into()
                } else {
                    format!("CHANNEL DISPLAY: {message:?}").into()
                });
                // Private caller/source claims from adapter output must be overwritten.
                let mut forged = alice();
                forged.principal_id = "forged-adapter-user".into();
                result.message_auth = Some(Some(forged));
                result.message_source_delivery_id = Some("forged-adapter-source".into());
                result.input_text = replace.then(|| "cancel".into());
            }
            Ok(Some(result))
        })
    }
}
fn adapter() -> ChannelAdapter {
    ChannelAdapter::new("typed-answer-fixture", None, Arc::new(Wrapped))
}
pub(super) fn install_adapter() {
    adam_runtime::compiled_agent_cache::register_framework_adapter(adapter());
}
async fn send(
    fixture: &Fixture,
    message: UserContent,
    raw: &str,
    caller: Option<SessionAuthContext>,
) {
    let operations = create_channel_operations(ChannelAddressInput {
        task_delivery_policy: None,
        adapter: adapter(),
        channel_name: "http".into(),
        metadata: None,
        runtime: fixture.runtime.clone(),
        turn_policy: None,
    });
    (operations.from)("approval-caller-ingress")
        .unwrap()
        .send(
            message,
            ChannelSendOptions {
                auth: caller,
                answer_text: Some(raw.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

pub(super) async fn qualify(executions: Observations, policies: Observations) {
    for scenario in [
        "accepted",
        "ambiguous",
        "nonstring",
        "rewritten",
        "replacement",
    ] {
        executions.lock().unwrap().clear();
        policies.lock().unwrap().clear();
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("typed.sqlite");
        let fixture = Fixture::open(&database).await;
        let handle = fixture
            .runtime
            .create_session(RunInput {
                continuation_token: Some(TOKEN.into()),
                capabilities: Some(SessionCapabilities {
                    request_input: Some(true),
                }),
                ..RunInput::new(
                    adapter(),
                    Some(alice()),
                    RunInputMessage {
                        message: Some("Start protected work".into()),
                        ..Default::default()
                    },
                    RunMode::Conversation,
                )
            })
            .await
            .unwrap();
        let id = handle.session_id.clone();
        drop(handle);
        fixture.drive(&id).await;
        assert!(executions.lock().unwrap().is_empty());
        match scenario {
            "accepted" => {
                let mut other = alice();
                other.principal_id = "different-caller".into();
                send(
                    &fixture,
                    "OTHER DISPLAY approve".into(),
                    "approve",
                    Some(other),
                )
                .await;
                fixture.drive(&id).await;
                assert!(
                    executions.lock().unwrap().is_empty(),
                    "other caller cannot borrow requester authority"
                );
                assert!(policies.lock().unwrap().is_empty());
                fixture.close().await;
                let fixture = Fixture::open(&database).await;
                send(&fixture, "Alice said yes".into(), "approve", Some(alice())).await;
                fixture.drive(&id).await;
                assert_eq!(
                    executions.lock().unwrap().len(),
                    1,
                    "raw answer resolves wrapped display"
                );
                fixture.close().await;
                let fixture = Fixture::open(&database).await;
                let mut original = alice();
                original.attributes.insert(
                    "proof_claim".into(),
                    adam_protocol::AuthAttributeValue::One("typed-original".into()),
                );
                let forged = json!([{"payloadIndex":0,"auth":{"attributes":{"proof_claim":"forged"},"authenticator":"verified-fixture","principalId":"forged-user","principalType":"user"},"sourceDeliveryId":"forged-source"}]);
                // Public Send parsing strips the outer private table. The nested table is stripped as well;
                // neither claim is an attribution source.
                let wire = json!({"kind":"send","auth":original,"deliveryId":"actual-a","__eveOriginalDeliveryAuth":forged,
                    "payload":{"message":"Alice again: yes","__eveInputText":"approve","__eveOriginalDeliveryAuth":forged}});
                let SessionCommand::Send(command) =
                    serde_json::from_value::<SessionCommand>(wire).unwrap()
                else {
                    panic!("public send")
                };
                let delivery: adam_protocol::DeliverHookPayload = command.into();
                assert!(delivery.original_delivery_auth.is_none());
                assert!(
                    !delivery.payloads[0]
                        .extra
                        .contains_key(adam_protocol::ORIGINAL_DELIVERY_AUTH_KEY)
                );
                let cold: adam_protocol::HookPayload = serde_json::from_value(
                    serde_json::to_value(adam_protocol::HookPayload::Deliver(delivery)).unwrap(),
                )
                .unwrap();
                adam_session::session_inbox::resume::resume_session_inbox(
                    &fixture.engine,
                    &adam_session::session_inbox::resume::SessionAddress::Token(TOKEN.into()),
                    serde_json::to_value(cold).unwrap(),
                )
                .await
                .unwrap();
                fixture.drive(&id).await;
                assert_eq!(executions.lock().unwrap().len(), 2);
                let policies = policies.lock().unwrap().clone();
                assert_eq!(
                    policies.len(),
                    1,
                    "custom response authorizer still runs exactly once"
                );
                assert_eq!(
                    policies[0]["responder"],
                    json!(original),
                    "forged adapter identity is overwritten"
                );
                assert_eq!(policies[0]["requester"], json!(alice()));
                assert!(
                    !fixture
                        .events(&id)
                        .await
                        .iter()
                        .any(|event| event.to_string().contains("__eveOriginalDeliveryAuth")),
                    "private provenance never enters public event projection"
                );
                fixture.close().await;
            }
            "ambiguous" => {
                // Deliver one actual coalesced envelope; separate queued sends can be admitted
                // one at a time while an approval is pending, which is intentionally unambiguous.
                let mut deliveries = Vec::new();
                for (message, answer) in [
                    ("First speaker: yes", "approve"),
                    ("Second speaker: no", "cancel"),
                ] {
                    let mut payload = DeliverPayload {
                        message: Some(message.into()),
                        ..Default::default()
                    };
                    adam_protocol::attach_input_text(&mut payload.extra, Some(answer));
                    deliveries.push(adam_protocol::DeliverHookPayload::from(SendCommand {
                        auth: Some(Some(alice())),
                        payload,
                        ..Default::default()
                    }));
                }
                let combined = adam_harness::messages::coalesce_deliveries(&deliveries).unwrap();
                // The inbox may refuse one public delivery carrying two different messages;
                // either way neither raw answer may approve.
                let admitted = adam_session::session_inbox::resume::resume_session_inbox(
                    &fixture.engine,
                    &adam_session::session_inbox::resume::SessionAddress::Token(TOKEN.into()),
                    serde_json::to_value(adam_protocol::HookPayload::Deliver(combined)).unwrap(),
                )
                .await;
                if admitted.is_ok() {
                    fixture.drive(&id).await;
                }
                assert!(
                    executions.lock().unwrap().is_empty(),
                    "two messages cannot select one private raw shortcut"
                );
                assert!(policies.lock().unwrap().is_empty());
                fixture.close().await;
            }
            "nonstring" => {
                send(
                    &fixture,
                    UserContent::Parts(vec![UserContentPart::Text {
                        text: "approve".into(),
                        provider_options: None,
                    }]),
                    "approve",
                    Some(alice()),
                )
                .await;
                fixture.drive(&id).await;
                assert!(
                    executions.lock().unwrap().is_empty(),
                    "structured message cannot gain typed authority from replacement"
                );
                assert!(policies.lock().unwrap().is_empty());
                fixture.close().await;
            }
            "rewritten" => {
                // The adapter shows "approve", but the person typed no answer: display text alone
                // has no answer credit.
                let operations = create_channel_operations(ChannelAddressInput {
                    task_delivery_policy: None,
                    adapter: adapter(),
                    channel_name: "http".into(),
                    metadata: None,
                    runtime: fixture.runtime.clone(),
                    turn_policy: None,
                });
                (operations.from)("approval-caller-ingress")
                    .unwrap()
                    .send(
                        "rewrite-to-approve",
                        ChannelSendOptions {
                            auth: Some(alice()),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                fixture.drive(&id).await;
                assert!(
                    executions.lock().unwrap().is_empty(),
                    "adapter-rewritten text alone cannot approve"
                );
                assert!(policies.lock().unwrap().is_empty());
                fixture.close().await;
            }
            _ => {
                send(&fixture, "replace-answer".into(), "approve", Some(alice())).await;
                fixture.drive(&id).await;
                assert!(
                    executions.lock().unwrap().is_empty(),
                    "explicit replacement cancel overrides raw approve"
                );
                fixture.close().await;
            }
        }
    }
}
