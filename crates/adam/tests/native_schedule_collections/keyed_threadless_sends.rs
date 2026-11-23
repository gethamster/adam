//! Signed generic Slack and source-bound static cron sends through real SQLite admission.
//! Private journal registrations supply observable receipt IDs; public facts supply no authority.
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use adam_definitions::schedule::{ProactiveSendOptions, ScheduleDefinition};
use adam_definitions::{BoxError, BoxFuture};
use adam_protocol::{SessionAuthContext, UserContent};
use adam_workflow::store::{
    PUBLICATION_RECEIPTS_STREAM, SessionJournalRecord, SessionNativeSource,
};
use adam_workflow::{EventData, HookPurpose, SessionProjectionKind, WorldStore};
use futures::{FutureExt, StreamExt};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Notify;

use super::host::{Fixture, SlackService, bounded};
use super::model::{Control, SendObservation, actor};
use super::provider::Service;

const SECRET: &str = "fixture-only-keyed-slack-signing-secret";
const CRON: &str = "17 * * * *";
#[derive(Clone)]
struct Spec {
    key: Option<String>,
    text: String,
    principal: String,
    initial: bool,
}
impl Spec {
    fn keyed(key: &str) -> Self {
        Self {
            key: Some(key.into()),
            text: message("generic"),
            principal: "alice".into(),
            initial: false,
        }
    }
}
struct Calls {
    spec: Mutex<Spec>,
    completed: Mutex<Vec<Result<String, String>>>,
    entered: AtomicUsize,
    changed: Notify,
}
impl Calls {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            spec: Mutex::new(Spec::keyed("generic-key")),
            completed: Mutex::new(Vec::new()),
            entered: AtomicUsize::new(0),
            changed: Notify::new(),
        })
    }
    fn set(&self, spec: Spec) {
        *self.spec.lock().unwrap() = spec;
    }
    fn count(&self) -> usize {
        self.completed.lock().unwrap().len()
    }
    fn wait(&self, count: usize) -> BoxFuture<'_, Vec<Result<String, String>>> {
        Box::pin(async move {
            bounded(async {
                loop {
                    let changed = self.changed.notified();
                    tokio::pin!(changed);
                    changed.as_mut().enable();
                    let values = self.completed.lock().unwrap().clone();
                    if values.len() >= count {
                        return values;
                    }
                    changed.await;
                }
            })
            .await
        })
    }
    fn record(&self, result: Result<String, BoxError>) {
        self.completed
            .lock()
            .unwrap()
            .push(result.map_err(|error| error.to_string()));
        self.changed.notify_waiters();
    }
}
fn message(label: &str) -> String {
    format!("FIRE {}", json!({"mode":"effect","name":label}))
}
fn target(initial: bool) -> adam_channel_slack::slack_channel::SlackReceiveTarget {
    serde_json::from_value(if initial {json!({"channelId":"C-fixture","initialMessage":{"card":{"children":[]},"fallbackText":"initial anchor"}})} else {json!({"channelId":"C-fixture"})}).unwrap()
}
fn channel(
    service: &SlackService,
    calls: Arc<Calls>,
) -> Arc<dyn adam_definitions::channel::ChannelExport> {
    use adam_channel_slack::api::{SlackBotToken, SlackTransport};
    use adam_channel_slack::slack_channel::{
        SlackChannelConfig, SlackChannelCredentials, SlackEventSendOptions, slack_channel,
    };
    let transport = SlackTransport {
        client: reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap(),
        ..SlackTransport::default().with_base_url(format!("{}/api", service.origin))
    };
    slack_channel(SlackChannelConfig {
        transport,
        credentials: SlackChannelCredentials {
            bot_token: Some(SlackBotToken::from("fixture-slack-token")),
            signing_secret: Some(SECRET.into()),
            ..Default::default()
        },
        on_event: Some(Arc::new(move |ctx, event| {
            let calls = calls.clone();
            Box::pin(async move {
                assert_eq!(event["type"], "team_join");
                calls.entered.fetch_add(1, Ordering::SeqCst);
                let spec = calls.spec.lock().unwrap().clone();
                let result = ctx
                    .send(
                        spec.text,
                        SlackEventSendOptions {
                            context: None,
                            idempotency_key: spec.key,
                            auth: Some(actor(&spec.principal)),
                            target: target(spec.initial),
                            ..Default::default()
                        },
                    )
                    .await
                    .map(|session| session.receipt().session_id.clone());
                calls.record(result);
                Ok(())
            })
        })),
        ..Default::default()
    })
}
fn static_schedule(control: Arc<Control>, calls: Arc<Calls>) -> Arc<ScheduleDefinition> {
    Arc::new(ScheduleDefinition::run(
        CRON,
        Arc::new(move |args| {
            let control = control.clone();
            let calls = calls.clone();
            Box::pin(async move {
                let spec = calls.spec.lock().unwrap().clone();
                let channel = control.extra_channel.lock().unwrap().clone().unwrap();
                let target = args.to(
                    channel.as_ref(),
                    serde_json::to_value(target(spec.initial)).unwrap(),
                );
                let handle = target
                    .send(
                        UserContent::text(spec.text),
                        ProactiveSendOptions {
                            idempotency_key: spec.key.clone(),
                            auth: Some(actor(&spec.principal)),
                            ..Default::default()
                        },
                    )
                    .await?;
                control.sent.lock().unwrap().push(SendObservation {
                    recipient: "static-slack".into(),
                    key: spec.key,
                    session_id: handle.receipt().session_id.clone(),
                });
                Ok(())
            })
        }),
    ))
}
fn signature(timestamp: &str, body: &str) -> String {
    // Standard HMAC-SHA256 over exact HTTP bytes, using the fixture-only signing secret.
    let mut key = [0u8; 64];
    key[..SECRET.len()].copy_from_slice(SECRET.as_bytes());
    let mut inner = Sha256::new();
    inner.update(key.map(|byte| byte ^ 0x36));
    inner.update(format!("v0:{timestamp}:{body}").as_bytes());
    let mut outer = Sha256::new();
    outer.update(key.map(|byte| byte ^ 0x5c));
    outer.update(inner.finalize());
    format!("v0={}", hex::encode(outer.finalize()))
}
fn request<'a>(
    host: &'a Fixture,
    event_id: &'a str,
    valid: bool,
) -> BoxFuture<'a, reqwest::Response> {
    Box::pin(async move {
        let timestamp = chrono::Utc::now().timestamp().to_string();
        let body=json!({"type":"event_callback","api_app_id":"A-fixture","team_id":"T-fixture","event_id":event_id,"event_time":timestamp.parse::<i64>().unwrap(),"event":{"type":"team_join","user":"U-fixture"}}).to_string();
        let signature = if valid {
            signature(&timestamp, &body)
        } else {
            "v0=invalid".into()
        };
        bounded(
            reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .post(format!("{}/eve/v1/slack", host.url))
                .header("x-slack-request-timestamp", timestamp)
                .header("x-slack-signature", signature)
                .header("content-type", "application/json")
                .body(body)
                .send(),
        )
        .await
        .unwrap()
    })
}
fn generic<'a>(host: &'a Fixture, calls: &'a Calls, event_id: &'a str) -> BoxFuture<'a, String> {
    Box::pin(async move {
        let count = calls.count();
        assert!(request(host, event_id, true).await.status().is_success());
        calls
            .wait(count + 1)
            .await
            .last()
            .unwrap()
            .clone()
            .expect("actual registered generic send")
    })
}
fn posts(slack: &SlackService) -> usize {
    slack
        .posts
        .lock()
        .unwrap()
        .iter()
        .filter(|request| request["operation"] == "chat.postMessage")
        .count()
}

/// Reads the backend-owned journal, validates actual native provenance, and returns ONLY
/// IDs present in its registered vector. Never mint fallback IDs in fixture code.
fn registrations<'a>(host: &'a Fixture, id: &'a str, key: &'a str) -> BoxFuture<'a, Vec<String>> {
    Box::pin(async move {
        let info = host
            .database
            .stream_info(id, PUBLICATION_RECEIPTS_STREAM)
            .await
            .unwrap();
        assert!(info.tail_index >= 0 && info.tail_index < 8192);
        let chunks = host
            .database
            .stream_chunks(
                id,
                PUBLICATION_RECEIPTS_STREAM,
                0,
                (info.tail_index + 1) as usize,
            )
            .await
            .unwrap();
        assert_eq!(chunks.start_index, 0);
        let events = adam_workflow::load_all_events(host.database.as_ref(), id)
            .await
            .unwrap();
        let hooks = host.database.list_hooks(id).await.unwrap();
        let mut found = Vec::new();
        let mut initial = false;
        for (index, bytes) in chunks.chunks.iter().enumerate() {
            let (record, is_start) =
                match SessionJournalRecord::decode(bytes, index as u64).unwrap() {
                    SessionJournalRecord::NativeStart(record) => (record, true),
                    SessionJournalRecord::NativeIngress(record) => (record, false),
                    _ => continue,
                };
            let event = events
                .iter()
                .find(|event| event.event_id == record.event_id)
                .expect("journal record binds committed native event");
            assert_eq!(event.slot, record.event_slot);
            assert_eq!(event.run_id, id);
            if is_start {
                assert!(
                    !record.registered.is_empty(),
                    "actual message start must register a native delivery"
                );
            }
            for registered in record
                .registered
                .iter()
                .filter(|registered| registered.kind == SessionProjectionKind::Send)
            {
                let (source_key, auth, metadata) = match (&registered.source, &event.data) {
                    (
                        SessionNativeSource::Initial {
                            event_id,
                            payload_ordinal,
                        },
                        EventData::RunCreated { input, .. },
                    ) => {
                        assert!(is_start);
                        assert_eq!(event_id, &event.event_id);
                        assert_eq!(*payload_ordinal, 0);
                        assert!(!input["input"]["message"].is_null());
                        initial = true;
                        (
                            &input["idempotencyKey"],
                            &input["serializedContext"]["eve.auth"],
                            &input["serializedContext"]["eve.channelDelivery"],
                        )
                    }
                    (
                        SessionNativeSource::Inbox {
                            event_id,
                            hook_id,
                            payload_ordinal,
                        },
                        EventData::HookReceived { token, payload, .. },
                    ) => {
                        assert!(!is_start);
                        assert_eq!(event_id, &event.event_id);
                        assert_eq!(event.correlation_id.as_ref(), Some(hook_id));
                        let hook = hooks
                            .iter()
                            .find(|hook| &hook.hook_id == hook_id)
                            .expect("actual native hook");
                        assert_eq!(hook.purpose, Some(HookPurpose::SessionInbox));
                        if let Some(token) = token {
                            assert_eq!(&hook.token, token);
                        }
                        let metadata = if payload["kind"] == "send" {
                            assert_eq!(*payload_ordinal, 0);
                            assert!(!payload["payload"]["message"].is_null());
                            &payload["delivery"]
                        } else {
                            assert_eq!(payload["kind"], "deliver");
                            assert!(!payload["payloads"][*payload_ordinal]["message"].is_null());
                            payload["deliveryMetadata"]
                                .as_array()
                                .and_then(|items| {
                                    items.iter().find(|item| {
                                        item["payloadIndex"].as_u64()
                                            == Some(*payload_ordinal as u64)
                                    })
                                })
                                .unwrap_or(&Value::Null)
                        };
                        (&payload["idempotencyKey"], &payload["auth"], metadata)
                    }
                    _ => {
                        panic!("private registered source kind does not match actual native source")
                    }
                };
                if source_key.as_str() != Some(key) {
                    continue;
                }
                let auth: SessionAuthContext = serde_json::from_value(auth.clone()).unwrap();
                let principal = registered
                    .principal
                    .as_ref()
                    .expect("registered real caller");
                assert_eq!(principal.id, auth.principal_id);
                assert_eq!(principal.principal_type, auth.principal_type);
                assert_eq!(principal.issuer, auth.issuer);
                assert_eq!(
                    registered.channel.as_deref(),
                    metadata["channelKind"].as_str()
                );
                if let Some(actual) = metadata["deliveryId"].as_str() {
                    assert_eq!(registered.delivery_id, actual);
                } else {
                    assert_eq!(
                        registered.delivery_id,
                        if is_start {
                            id
                        } else {
                            event.event_id.as_str()
                        }
                    );
                }
                found.push(registered.delivery_id.clone());
            }
        }
        assert!(initial);
        assert!(
            !found.is_empty(),
            "no backend registration for exercised actual key"
        );
        found
    })
}
fn outcomes<'a>(
    host: &'a Fixture,
    id: &'a str,
    ids: &'a [String],
) -> BoxFuture<'a, BTreeMap<String, String>> {
    Box::pin(async move {
        let expected = ids.iter().cloned().collect::<BTreeSet<_>>();
        let mut stream = host.native_lines(id).await;
        bounded(async move {
            let mut admitted = BTreeSet::new();
            let mut settled = BTreeMap::new();
            while let Some(bytes) = stream.next().await {
                let line: adam_protocol::StoredSessionLine =
                    serde_json::from_slice(&bytes.unwrap()).unwrap();
                if let adam_protocol::StoredSessionLine::Commit(line) = line {
                    for fact in line.facts {
                        let Some(id) = fact["data"]["deliveryId"]
                            .as_str()
                            .filter(|id| expected.contains(*id))
                        else {
                            continue;
                        };
                        if fact["type"] == "delivery.admitted" {
                            admitted.insert(id.to_string());
                        }
                        if fact["type"] == "delivery.settled" {
                            settled.insert(
                                id.to_string(),
                                fact["data"]["outcome"].as_str().unwrap().to_string(),
                            );
                        }
                    }
                }
                if expected.iter().all(|id| settled.contains_key(id)) {
                    assert!(expected.is_subset(&admitted));
                    return settled;
                }
            }
            panic!("native line stream ended without actual registered delivery settlements")
        })
        .await
    })
}
fn drain(host: &Fixture) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        host.state.wait_until_tracker.close();
        bounded(host.state.wait_until_tracker.wait()).await;
        host.state.wait_until_tracker.reopen();
    })
}
fn settlement_pair<'a>(host: &'a Fixture, id: &'a str, key: &'a str) -> BoxFuture<'a, Vec<String>> {
    Box::pin(async move {
        let ids = registrations(host, id, key).await;
        assert!(
            ids.len() >= 2,
            "two real native registered sources required"
        );
        let settled = outcomes(host, id, &ids).await;
        assert_eq!(
            settled
                .values()
                .filter(|outcome| outcome.as_str() == "handled")
                .count(),
            1
        );
        assert!(settled.values().any(|outcome| outcome == "ignored"));
        ids
    })
}
fn generic_race<'a>(
    host: &'a Fixture,
    calls: &'a Calls,
    slack: &'a SlackService,
) -> BoxFuture<'a, String> {
    Box::pin(async move {
        assert!(
            !request(host, "bad-signature", false)
                .await
                .status()
                .is_success()
        );
        drain(host).await;
        assert_eq!(calls.entered.load(Ordering::SeqCst), 0);
        host.control.hold_effect.store(true, Ordering::SeqCst);
        let effects = host.control.effects.lock().unwrap().len();
        let before = host.session_ids().await;
        let posted = posts(slack);
        let (left, right) = futures::join!(
            request(host, "signed-domain-event-A", true),
            request(host, "signed-domain-event-B", true)
        );
        assert!(left.status().is_success() && right.status().is_success());
        let sent = calls.wait(2).await;
        assert_eq!(
            calls.entered.load(Ordering::SeqCst),
            2,
            "distinct event IDs reach actual generic handler twice"
        );
        let owner = sent[0].clone().unwrap();
        assert!(
            !host
                .database
                .get_run(&owner)
                .await
                .unwrap()
                .attributes
                .contains_key(adam_channel::invocation::SESSION_OWNER_ATTRIBUTE),
            "generic Slack auth is not an invented Eve HTTP audience owner"
        );
        assert_eq!(sent[1].as_ref().unwrap(), &owner);
        bounded(host.control.effect_entered.notified()).await;
        assert_eq!(posts(slack), posted);
        assert_eq!(host.control.effects.lock().unwrap().len(), effects);
        assert_eq!(host.session_ids().await.len(), before.len() + 1);
        host.control.hold_effect.store(false, Ordering::SeqCst);
        host.control.effect_release.notify_one();
        host.native_settled(&owner).await;
        settlement_pair(host, &owner, "generic-key").await;
        assert_eq!(host.control.effects.lock().unwrap().len(), effects + 1);
        assert_eq!(posts(slack), posted + 1);
        let completed = calls.count();
        assert!(
            request(host, "signed-domain-event-A", true)
                .await
                .status()
                .is_success()
        );
        drain(host).await;
        assert_eq!(
            calls.count(),
            completed,
            "same provider event-ID cache remains independent"
        );
        assert_eq!(generic(host, calls, "new-event-after-alias").await, owner);
        settlement_pair(host, &owner, "generic-key").await;
        assert_eq!(posts(slack), posted + 1);
        let models = host
            .control
            .models
            .lock()
            .unwrap()
            .iter()
            .filter(|model| model.session_id == owner)
            .count();
        assert_eq!(
            models, 2,
            "one actual tool-producing and one completion model call"
        );
        let run = host.database.get_run(&owner).await.unwrap();
        let context = &run.input["serializedContext"];
        assert!(context.get("eve.scheduleOccurrence").is_none());
        assert!(context.get("eve.scheduleId").is_none());
        owner
    })
}
fn generic_controls<'a>(
    host: &'a Fixture,
    calls: &'a Calls,
    slack: &'a SlackService,
    owner: &'a str,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let effects = host.control.effects.lock().unwrap().len();
        let original = host.database.get_run(owner).await.unwrap().input;
        let mut changed = Spec::keyed("generic-key");
        changed.text = message("changed explicit content");
        calls.set(changed);
        assert_eq!(generic(host, calls, "changed-work-new-event").await, owner);
        settlement_pair(host, owner, "generic-key").await;
        assert_eq!(host.control.effects.lock().unwrap().len(), effects);
        let mut bob = Spec::keyed("generic-key");
        bob.principal = "bob".into();
        calls.set(bob);
        let before = host.session_ids().await;
        let count = calls.count();
        assert!(
            request(host, "new-current-bob", true)
                .await
                .status()
                .is_success()
        );
        let results = calls.wait(count + 1).await;
        if let Ok(id) = results.last().unwrap() {
            assert_eq!(id, owner);
            settlement_pair(host, owner, "generic-key").await;
        }
        assert_eq!(host.session_ids().await, before);
        assert_eq!(host.database.get_run(owner).await.unwrap().input, original);
        assert_eq!(
            host.control.effects.lock().unwrap().len(),
            effects,
            "current caller cannot acquire original caller's effect permission via key"
        );
        assert!(
            host.control
                .models
                .lock()
                .unwrap()
                .iter()
                .filter(|model| model.session_id == owner)
                .all(|model| model.auth.current.as_ref().unwrap().principal_id == "alice")
        );
        let mut invalid = Spec::keyed("");
        invalid.initial = true;
        calls.set(invalid);
        let before = host.session_ids().await;
        let posted = posts(slack);
        let count = calls.count();
        assert!(
            request(host, "invalid-key-before-initial-post", true)
                .await
                .status()
                .is_success()
        );
        assert!(calls.wait(count + 1).await.last().unwrap().is_err());
        assert_eq!(host.session_ids().await, before);
        assert_eq!(posts(slack), posted);
        calls.set(Spec::keyed("fresh-key"));
        let fresh = generic(host, calls, "fresh-key-new-event").await;
        assert_ne!(fresh, owner);
        host.native_settled(&fresh).await;
        let mut unkeyed = Spec::keyed("unused");
        unkeyed.key = None;
        calls.set(unkeyed.clone());
        let one = generic(host, calls, "unkeyed-event-A").await;
        host.native_settled(&one).await;
        let two = generic(host, calls, "unkeyed-event-B").await;
        host.native_settled(&two).await;
        assert_ne!(one, two);
        // Initial external posts create distinct real anchors before ordinary native send dedup.
        let mut initial = Spec::keyed("initial-message-key");
        initial.initial = true;
        calls.set(initial);
        let posted = posts(slack);
        let one = generic(host, calls, "initial-message-A").await;
        host.native_settled(&one).await;
        let two = generic(host, calls, "initial-message-B").await;
        host.native_settled(&two).await;
        assert_ne!(one, two);
        assert!(
            posts(slack) >= posted + 2,
            "pre-send external anchor posts are intentionally outside key dedup"
        );
        calls.set(Spec::keyed("generic-key"));
    })
}
fn static_dispatch<'a>(host: &'a Fixture) -> BoxFuture<'a, String> {
    Box::pin(async move {
        let declared = adam_host::cron::load_registrations(&host.state.manifest).unwrap();
        assert_eq!(declared.len(), 1);
        assert_eq!(declared[0].0.cron, CRON);
        assert!(declared[0].1.has_run);
        assert_eq!(declared[0].1.logical_path, "schedules/keyed_static.rs");
        let fired = bounded(adam_host::cron::dispatch_due(&host.state, Some(CRON)))
            .await
            .unwrap();
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].0, declared[0].0.schedule_id);
        assert_eq!(fired[0].1.len(), 1);
        fired[0].1[0].clone()
    })
}
fn static_proof<'a>(
    host: &'a Fixture,
    calls: &'a Calls,
    slack: &'a SlackService,
) -> BoxFuture<'a, String> {
    Box::pin(async move {
        host.control.hold_effect.store(true, Ordering::SeqCst);
        let before = host.session_ids().await;
        let effects = host.control.effects.lock().unwrap().len();
        let posted = posts(slack);
        let (left, right) = futures::join!(static_dispatch(host), static_dispatch(host));
        assert_eq!(left, right);
        bounded(host.control.effect_entered.notified()).await;
        assert_eq!(host.session_ids().await.len(), before.len() + 1);
        assert_eq!(posts(slack), posted);
        assert_eq!(host.control.effects.lock().unwrap().len(), effects);
        host.control.hold_effect.store(false, Ordering::SeqCst);
        host.control.effect_release.notify_one();
        host.native_settled(&left).await;
        settlement_pair(host, &left, "static-key").await;
        assert_eq!(host.control.effects.lock().unwrap().len(), effects + 1);
        let model = host
            .control
            .models
            .lock()
            .unwrap()
            .iter()
            .find(|model| model.session_id == left)
            .unwrap()
            .clone();
        assert!(
            model.context.contains_key("eve.scheduleId"),
            "real static schedule seeds its established context"
        );
        assert!(
            !model.context.contains_key("eve.scheduleOccurrence"),
            "ordinary static send has no invented collection occurrence"
        );
        assert_eq!(
            model.auth.current.as_ref().unwrap().principal_id,
            "alice",
            "auth is explicitly chosen by authored handler"
        );
        assert_eq!(static_dispatch(host).await, left);
        settlement_pair(host, &left, "static-key").await;
        let mut unkeyed = Spec::keyed("unused");
        unkeyed.key = None;
        calls.set(unkeyed);
        let one = static_dispatch(host).await;
        host.native_settled(&one).await;
        let two = static_dispatch(host).await;
        host.native_settled(&two).await;
        assert_ne!(one, two);
        calls.set(Spec::keyed("static-key"));
        left
    })
}
/// Only real signed ingress and existing cron source loading create the exercised sends.
pub fn run() -> BoxFuture<'static, ()> {
    Box::pin(async {
        let diagnostics = std::env::var_os("ADAM_SCHEDULE_COLLECTIONS_DIAGNOSTIC_OUTPUT");
        let mut builder = tempfile::Builder::new();
        builder.prefix("native-keyed-threadless-");
        let mut directory = match &diagnostics {
            Some(root) => builder.tempdir_in(root),
            None => builder.tempdir(),
        }
        .unwrap();
        if diagnostics.is_some() {
            directory.disable_cleanup(true);
            eprintln!(
                "native_keyed_threadless_SQLite_diagnostics={}",
                directory.path().display()
            );
        }
        let path = directory.path().join("sessions.sqlite");
        let service = Service::start().await;
        let slack = SlackService::start().await;
        let control = Control::new();
        let generic_calls = Calls::new();
        let static_calls = Calls::new();
        static_calls.set(Spec::keyed("static-key"));
        *control.extra_channel.lock().unwrap() = Some(channel(&slack, generic_calls.clone()));
        let schedule = static_schedule(control.clone(), static_calls.clone());
        let mut fixture =
            Some(Fixture::open_keyed(&path, &service, control.clone(), schedule.clone()).await);
        let result = AssertUnwindSafe(async {
            let host = fixture.as_ref().unwrap();
            let generic_owner = generic_race(host, &generic_calls, &slack).await;
            generic_controls(host, &generic_calls, &slack, &generic_owner).await;
            let static_owner = static_proof(host, &static_calls, &slack).await;
            let effects = control.effects.lock().unwrap().len();
            fixture.take().unwrap().close().await;
            fixture = Some(Fixture::open_keyed(&path, &service, control.clone(), schedule).await);
            let host = fixture.as_ref().unwrap();
            assert_eq!(
                generic(host, &generic_calls, "cold-new-domain-event").await,
                generic_owner
            );
            settlement_pair(host, &generic_owner, "generic-key").await;
            assert_eq!(static_dispatch(host).await, static_owner);
            settlement_pair(host, &static_owner, "static-key").await;
            assert_eq!(control.effects.lock().unwrap().len(), effects);
            host.native_end(&generic_owner).await;
            host.database
                .verify_session_terminal_publication(&generic_owner)
                .await
                .unwrap();
            let renewed = generic(host, &generic_calls, "after-native-end-release").await;
            assert_ne!(renewed, generic_owner);
            host.native_settled(&renewed).await;
        })
        .catch_unwind()
        .await;
        control.hold_effect.store(false, Ordering::SeqCst);
        control.effect_release.notify_waiters();
        control.effect_release.notify_one();
        if let Some(host) = fixture.take() {
            host.close().await;
        }
        slack.close().await;
        service.close().await;
        if let Err(panic) = result {
            eprintln!(
                "native_keyed_threadless_SQLite_diagnostics={}",
                directory.keep().display()
            );
            std::panic::resume_unwind(panic);
        }
    })
}
