//! Cases ported 1:1 from eve `channel/channel-address.test.ts`.

use std::sync::Arc;

use adam_protocol::{InputResponse, TurnPolicy};
use serde_json::json;

use super::*;
use crate::activity_renderer::{
    ActivityDisposeInput, ActivityRenderInput, ChannelActivityPresentation,
    ChannelActivityRenderer, attach_channel_activity_presentation,
    get_channel_activity_presentation,
};
use crate::adapter::ChannelAdapter;
use crate::delivery_metadata::ChannelDeliverySource;
use crate::testing::RecordingRuntime;

fn input(runtime: Arc<RecordingRuntime>, turn_policy: Option<TurnPolicy>) -> ChannelAddressInput {
    ChannelAddressInput {
        task_delivery_policy: None,
        adapter: ChannelAdapter::bare("slack"),
        channel_name: "slack".to_string(),
        metadata: None,
        runtime,
        turn_policy,
    }
}

#[test]
fn rejects_channel_addresses_in_the_framework_reserved_session_namespace() {
    let Err(error) = create_channel_address(
        &ChannelAddressInput {
            task_delivery_policy: None,
            adapter: ChannelAdapter::bare("http"),
            channel_name: "eve".to_string(),
            metadata: None,
            runtime: Arc::new(RecordingRuntime::default()),
            turn_policy: None,
        },
        "session:wrun_1:inbox",
    ) else {
        panic!("a reserved address is rejected");
    };
    assert!(
        error.to_string().contains("reserved session namespace"),
        "{error}"
    );
}

#[tokio::test]
async fn sends_directly_through_the_address_and_returns_a_fixed_session_handle() {
    let runtime = Arc::new(RecordingRuntime::default());
    let address = create_channel_address(&input(runtime.clone(), None), "C1:T1").unwrap();

    let session = address
        .send("hello", ChannelAddressDeliveryOptions::default())
        .await
        .unwrap();
    session.clear().await.unwrap();

    let commands = runtime.commands.lock().clone();
    assert_eq!(commands.len(), 1);
    assert_eq!(commands[0].0, "slack:C1:T1");
    let command = &commands[0].1;
    assert_eq!(command["kind"], "send");
    assert_eq!(command["auth"], serde_json::Value::Null);
    assert_eq!(command["payload"], json!({ "message": "hello" }));
    assert_eq!(command["turnPolicy"], "steer");
    assert!(runtime.resolved.lock().is_empty());
    assert!(runtime.created.lock().is_empty());
    assert_eq!(
        runtime.session_commands.lock().clone(),
        vec![("session-1".to_string(), json!({ "kind": "clear" }))]
    );
}

#[tokio::test]
async fn uses_the_channel_policy_unless_a_send_overrides_it() {
    let runtime = Arc::new(RecordingRuntime::default());
    let address =
        create_channel_address(&input(runtime.clone(), Some(TurnPolicy::Queue)), "C1:T1").unwrap();

    address
        .send("queued", ChannelAddressDeliveryOptions::default())
        .await
        .unwrap();
    address
        .send(
            "replace",
            ChannelAddressDeliveryOptions {
                turn_policy: Some(TurnPolicy::Steer),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    address
        .respond(
            vec![InputResponse {
                option_id: Some("yes".to_string()),
                request_id: "input-1".to_string(),
                text: None,
            }],
            ChannelAddressDeliveryOptions::default(),
        )
        .await
        .unwrap();

    let commands = runtime.commands.lock().clone();
    assert_eq!(commands[0].1["turnPolicy"], "queue");
    assert_eq!(commands[1].1["turnPolicy"], "steer");
    assert!(
        commands[2]
            .1
            .get("turnPolicy")
            .is_none_or(serde_json::Value::is_null),
        "{}",
        commands[2].1
    );
}

#[tokio::test]
async fn mints_a_distinct_delivery_identity_for_each_channel_operation() {
    let runtime = Arc::new(RecordingRuntime::default());
    let address = create_channel_address(
        &ChannelAddressInput {
            metadata: Some(ChannelDeliverySource {
                accepted_deployment_id: None,
                channel_kind: "channel:slack".to_string(),
                channel_name: "slack".to_string(),
                request_id: Some("request-1".to_string()),
                request_trace_context: None,
            }),
            ..input(runtime.clone(), None)
        },
        "C1:T1",
    )
    .unwrap();

    address
        .send("first", ChannelAddressDeliveryOptions::default())
        .await
        .unwrap();
    address
        .send("second", ChannelAddressDeliveryOptions::default())
        .await
        .unwrap();

    let commands = runtime.commands.lock().clone();
    let first = &commands[0].1["delivery"];
    let second = &commands[1].1["delivery"];
    assert_eq!(first["channelKind"], "channel:slack");
    assert_eq!(first["channelName"], "slack");
    assert_eq!(first["requestId"], "request-1");
    assert!(first["deliveryId"].is_string(), "{first}");
    assert_ne!(first["deliveryId"], second["deliveryId"]);
}

#[tokio::test]
async fn binds_every_control_directly_to_the_namespaced_continuation_token() {
    let runtime = Arc::new(RecordingRuntime::default());
    let address = create_channel_address(&input(runtime.clone(), None), "C1:T1").unwrap();

    address.cancel(Some("turn_1".to_string())).await.unwrap();
    address.compact().await.unwrap();
    address.clear().await.unwrap();
    address.end(Some("fresh start".to_string())).await.unwrap();
    address
        .reset(Some("fresh start".to_string()))
        .await
        .unwrap();

    assert_eq!(
        runtime.commands.lock().clone(),
        vec![
            (
                "slack:C1:T1".to_string(),
                json!({ "kind": "cancel", "turnId": "turn_1" })
            ),
            ("slack:C1:T1".to_string(), json!({ "kind": "compact" })),
            ("slack:C1:T1".to_string(), json!({ "kind": "clear" })),
            (
                "slack:C1:T1".to_string(),
                json!({ "kind": "reset", "reason": "fresh start" })
            ),
            (
                "slack:C1:T1".to_string(),
                json!({ "kind": "reset", "reason": "fresh start" })
            ),
        ]
    );
    assert!(runtime.resolved.lock().is_empty());
}

#[tokio::test]
async fn resolves_explicitly_to_a_fixed_session_handle() {
    let runtime = Arc::new(RecordingRuntime {
        resolve_to: Some("sess_2".to_string()),
        ..Default::default()
    });
    let address = create_channel_address(&input(runtime.clone(), None), "C1:T1").unwrap();

    let session = address.resolve_session().await.unwrap().unwrap();
    session.clear().await.unwrap();

    assert_eq!(
        runtime.resolved.lock().clone(),
        vec!["slack:C1:T1".to_string()]
    );
    assert_eq!(
        runtime.session_commands.lock().clone(),
        vec![("sess_2".to_string(), json!({ "kind": "clear" }))]
    );
}

/// "carries each send's task policy through creation and continuation". eve reuses one runtime
/// whose first continuation dispatch finds no owner; adam's recording runtime is either unowned
/// or owned, so the creating and continuing sends use one of each.
#[tokio::test]
async fn carries_each_sends_task_policy_through_creation_and_continuation() {
    use adam_protocol::TaskDeliveryPolicy;
    let unowned = Arc::new(RecordingRuntime::unowned());
    create_channel_address(&input(unowned.clone(), None), "alice")
        .unwrap()
        .send(
            "Prepare reports",
            ChannelAddressDeliveryOptions {
                task_delivery_policy: Some(TaskDeliveryPolicy::Cohort),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let created = unowned.created.lock().clone();
    assert_eq!(created.len(), 1);
    assert_eq!(
        created[0].task_delivery_policy,
        Some(TaskDeliveryPolicy::Cohort)
    );
    assert_eq!(
        created[0]
            .continuation_conflict_command
            .as_ref()
            .unwrap()
            .task_delivery_policy,
        Some(TaskDeliveryPolicy::Cohort)
    );

    let owned = Arc::new(RecordingRuntime::default());
    create_channel_address(&input(owned.clone(), None), "alice")
        .unwrap()
        .send(
            "Share useful results as they arrive",
            ChannelAddressDeliveryOptions {
                task_delivery_policy: Some(TaskDeliveryPolicy::Auto),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let commands = owned.commands.lock().clone();
    assert_eq!(commands.last().unwrap().1["taskDeliveryPolicy"], "auto");
}

struct StatusRenderer;

impl ChannelActivityRenderer for StatusRenderer {
    fn id(&self) -> &str {
        "status"
    }
    fn render(
        &self,
        _input: ActivityRenderInput,
    ) -> crate::BoxFuture<'_, Result<serde_json::Value, crate::BoxError>> {
        Box::pin(async { Ok(json!({})) })
    }
    fn dispose(
        &self,
        _input: ActivityDisposeInput,
    ) -> crate::BoxFuture<'_, Result<(), crate::BoxError>> {
        Box::pin(async { Ok(()) })
    }
}

/// "enables activity only for a newly created session with configured renderers": a fresh
/// adapter built for a newly created session (no session owns the address, so
/// `merge_state`/`with_state` builds a distinct adapter) still carries the activity presentation
/// stamped on the address's own adapter.
#[tokio::test]
async fn enables_activity_only_for_a_newly_created_session_with_configured_renderers() {
    let mut adapter = ChannelAdapter::bare("slack");
    attach_channel_activity_presentation(
        &mut adapter,
        ChannelActivityPresentation {
            destination: Arc::new(|_state| json!({}).as_object().cloned().unwrap()),
            renderers: vec![Arc::new(StatusRenderer)],
        },
    );
    let runtime = Arc::new(RecordingRuntime::unowned());
    let address = create_channel_address(
        &ChannelAddressInput {
            adapter,
            ..input(runtime.clone(), None)
        },
        "C1:T1",
    )
    .unwrap();

    address
        .send(
            "hello",
            ChannelAddressDeliveryOptions {
                state: Some(
                    json!({ "channelId": "C1", "threadTs": "T1" })
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let created = runtime.created.lock().clone();
    assert_eq!(created.len(), 1);
    let presentation = get_channel_activity_presentation(&created[0].adapter)
        .expect("the newly created session's adapter carries the activity presentation");
    let ids: Vec<&str> = presentation
        .renderers
        .iter()
        .map(|renderer| renderer.id())
        .collect();
    assert_eq!(ids, vec!["status"]);
}
