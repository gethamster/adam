//! Producer → real Queue lease → creator revalidation → actual native keyed Session admission.
//! Public stream facts are assertions only; they are never used to construct send authority.
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::Ordering;

use adam_definitions::BoxFuture;
use adam_protocol::user_content::{FileData, UserContent, UserContentPart};
use adam_workflow::{EventData, WorldStore};
use futures::FutureExt;
use serde_json::{Value, json};

use super::host::{Fixture, bounded};
use super::model::{AuthDecision, Control, ScheduledSend, SendObservation};
use super::provider::{Record, Service};

fn send(recipient: &str, text: &str, key: Option<&str>) -> ScheduledSend {
    ScheduledSend {
        recipient: recipient.into(),
        message: UserContent::text(text),
        key: key.map(str::to_string),
        target: None,
        extra_channel: false,
    }
}
fn message(label: &str) -> String {
    format!("FIRE {}", json!({"mode":"effect","name":label}))
}
fn plan(control: &Control, values: Vec<ScheduledSend>) {
    *control.send_plan.lock().unwrap() = Some(values);
}
fn event(record: &Record, execution: Option<&str>) -> Value {
    let mut body = json!({"source":"dynamic","name":record.name,"namespace":record.namespace,"scheduleId":record.wire["scheduleId"],"payload":record.wire["payload"]});
    if let Some(execution) = execution {
        body["executionId"] = json!(execution);
    }
    body
}
fn create<'a>(host: &'a Fixture, service: &'a Service, label: &'a str) -> BoxFuture<'a, Record> {
    Box::pin(async move {
        host.manage("create",json!({"name":label,"expression":{"type":"cron","cron":"*/5 * * * *"},"payload":{"note":"idempotent send proof","mode":"effect"}})).await;
        service
            .records()
            .into_iter()
            .find(|record| record.name.starts_with(&format!("{label}--")))
            .unwrap()
    })
}
fn observations(control: &Control, start: usize) -> Vec<SendObservation> {
    control.sent.lock().unwrap()[start..].to_vec()
}
fn ids(values: &[SendObservation]) -> BTreeSet<String> {
    values
        .iter()
        .map(|value| value.session_id.clone())
        .collect()
}
fn by_recipient(values: &[SendObservation]) -> BTreeMap<String, BTreeSet<String>> {
    let mut map = BTreeMap::<_, BTreeSet<_>>::new();
    for value in values {
        map.entry(value.recipient.clone())
            .or_default()
            .insert(value.session_id.clone());
    }
    map
}
fn deliver<'a>(
    host: &'a Fixture,
    service: &'a Service,
    record: &'a Record,
    execution: &'a str,
) -> BoxFuture<'a, Vec<SendObservation>> {
    Box::pin(async move {
        let start = host.control.sent.lock().unwrap().len();
        let queue = service.enqueue("iad1", event(record, Some(execution)));
        assert!(host.poll("iad1").await.unwrap());
        assert!(service.acked(&queue));
        observations(&host.control, start)
    })
}
fn settle<'a>(host: &'a Fixture, values: &'a [SendObservation]) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        for id in ids(values) {
            host.settled(&id).await;
        }
    })
}
fn ingress<'a>(host: &'a Fixture, id: &'a str) -> BoxFuture<'a, Vec<Value>> {
    Box::pin(async move {
        adam_workflow::load_all_events(host.database.as_ref(), id)
            .await
            .unwrap()
            .into_iter()
            .filter_map(|event| match event.data {
                EventData::HookReceived { payload, .. } => {
                    Some(json!({"eventId":event.event_id,"payload":payload}))
                }
                _ => None,
            })
            .collect()
    })
}
fn race<'a>(
    host: &'a Fixture,
    service: &'a Service,
    record: &'a Record,
) -> BoxFuture<'a, Vec<SendObservation>> {
    Box::pin(async move {
        let text = message("race");
        plan(&host.control, vec![send("recipient-A", &text, None)]);
        host.control.hold_effect.store(true, Ordering::SeqCst);
        let start = host.control.sent.lock().unwrap().len();
        let effects = host.control.effects.lock().unwrap().len();
        let before = host.session_ids().await;
        let left = service.enqueue("iad1", event(record, Some("same-occurrence-race")));
        let right = service.enqueue("iad1", event(record, Some("same-occurrence-race")));
        let (a, b) = futures::join!(host.poll("iad1"), host.poll("iad1"));
        assert!(a.unwrap());
        assert!(b.unwrap());
        bounded(host.control.effect_entered.notified()).await;
        let admitted = observations(&host.control, start);
        assert_eq!(admitted.len(), 2);
        assert_eq!(ids(&admitted).len(), 1);
        assert!(service.acked(&left) && service.acked(&right));
        assert_eq!(
            host.control.effects.lock().unwrap().len(),
            effects,
            "race converges before first controlled effect"
        );
        let after = host.session_ids().await;
        assert_eq!(
            after.len(),
            before.len() + 1,
            "one actual atomic first native Session"
        );
        host.control.hold_effect.store(false, Ordering::SeqCst);
        host.control.effect_release.notify_one();
        settle(host, &admitted).await;
        assert_eq!(host.control.effects.lock().unwrap().len(), effects + 1);
        let owner = admitted[0].session_id.clone();
        let model_calls = host
            .control
            .models
            .lock()
            .unwrap()
            .iter()
            .filter(|model| model.session_id == owner)
            .count();
        assert_eq!(
            model_calls, 2,
            "one real tool-producing model response and one completed response"
        );
        let run = host.database.get_run(&owner).await.unwrap();
        assert!(
            !run.status.is_terminal(),
            "completed turn retains live Session owner"
        );
        let key = run.input["idempotencyKey"].as_str();
        assert!(
            key.is_some_and(|key| key.starts_with("eve-occurrence:")),
            "actual native initial input carries producer key"
        );
        let auth = host.control.auth_calls.lock().unwrap().len();
        let repeated = deliver(host, service, record, "same-occurrence-race").await;
        assert_eq!(ids(&repeated), ids(&admitted));
        assert_eq!(host.control.effects.lock().unwrap().len(), effects + 1);
        assert_eq!(
            host.control.auth_calls.lock().unwrap().len(),
            auth + 1,
            "cache hit never replaces current creator authorization"
        );
        assert_eq!(
            host.control
                .models
                .lock()
                .unwrap()
                .iter()
                .filter(|model| model.session_id == owner)
                .count(),
            model_calls,
            "ignored duplicate does not start another model response"
        );
        let raw = ingress(host, &owner).await;
        assert!(
            raw.len() >= 2,
            "actual conflict deliveries entered the original native inbox"
        );
        assert!(
            raw.iter()
                .all(|entry| entry["payload"].to_string().contains("eve-occurrence:"))
        );
        admitted
    })
}
fn fanout<'a>(host: &'a Fixture, service: &'a Service, record: &'a Record) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let text = message("fanout");
        plan(
            &host.control,
            vec![
                send("fanout-A", &text, None),
                send("fanout-B", &text, None),
                send("fanout-A", &text, None),
            ],
        );
        let first = deliver(host, service, record, "fanout").await;
        settle(host, &first).await;
        assert_eq!(
            by_recipient(&first)["fanout-A"].len(),
            2,
            "repeated identical message has separate synchronous repeat slots"
        );
        assert_eq!(by_recipient(&first)["fanout-B"].len(), 1);
        let effects = host.control.effects.lock().unwrap().len();
        host.control.reverse_poll.store(true, Ordering::SeqCst);
        plan(
            &host.control,
            vec![
                send("fanout-B", &text, None),
                send("fanout-A", &text, None),
                send("fanout-A", &text, None),
            ],
        );
        let reordered = deliver(host, service, record, "fanout").await;
        assert_eq!(
            by_recipient(&reordered),
            by_recipient(&first),
            "fanout and lazy polling order cannot change recipient/repeat identity"
        );
        assert_eq!(host.control.effects.lock().unwrap().len(), effects);
        host.control.reverse_poll.store(false, Ordering::SeqCst);
        plan(
            &host.control,
            vec![send("fanout-A", &message("changed text"), None)],
        );
        let changed = deliver(host, service, record, "fanout").await;
        settle(host, &changed).await;
        assert!(ids(&changed).is_disjoint(&ids(&first)));
        let occurrence = deliver(host, service, record, "different occurrence").await;
        settle(host, &occurrence).await;
        assert!(ids(&occurrence).is_disjoint(&ids(&changed)));
        let mut equivalent = send("equivalent", &text, None);
        equivalent.message = UserContent::Parts(vec![UserContentPart::Text {
            text: text.clone(),
            provider_options: None,
        }]);
        plan(&host.control, vec![send("equivalent", &text, None)]);
        let plain = deliver(host, service, record, "text forms").await;
        settle(host, &plain).await;
        plan(&host.control, vec![equivalent]);
        assert_eq!(
            ids(&deliver(host, service, record, "text forms").await),
            ids(&plain)
        );
        plan(
            &host.control,
            vec![send("explicit", &text, Some("authored-key"))],
        );
        let explicit = deliver(host, service, record, "explicit-first").await;
        settle(host, &explicit).await;
        plan(
            &host.control,
            vec![send(
                "explicit",
                &message("deliberately changed content"),
                Some("authored-key"),
            )],
        );
        let reused = deliver(host, service, record, "explicit-other-occurrence").await;
        assert_eq!(
            ids(&explicit),
            ids(&reused),
            "existing explicit key wins over occurrence/content changes"
        );
        assert_eq!(reused[0].key.as_deref(), Some("authored-key"));
        plan(
            &host.control,
            vec![send("explicit", &text, Some("another-key"))],
        );
        let distinct = deliver(host, service, record, "explicit-first").await;
        settle(host, &distinct).await;
        assert!(ids(&distinct).is_disjoint(&ids(&explicit)));
        plan(&host.control, vec![send("explicit", &text, Some(""))]);
        let before = host.session_ids().await;
        let queue = service.enqueue("iad1", event(record, Some("invalid-key")));
        assert!(host.poll("iad1").await.is_err());
        assert!(!service.acked(&queue));
        assert_eq!(
            host.session_ids().await,
            before,
            "invalid explicit key refuses before receive/admission"
        );
        host.control.set_auth(AuthDecision::Denied);
        service.expire_leases();
        assert!(host.poll("iad1").await.unwrap());
        host.control.set_auth(AuthDecision::Attributes);
    })
}
fn files<'a>(host: &'a Fixture, service: &'a Service, record: &'a Record) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let content = |bytes: FileData, name: &str, media: &str| {
            UserContent::Parts(vec![
                UserContentPart::Text {
                    text: message("file identity"),
                    provider_options: None,
                },
                UserContentPart::File {
                    data: bytes,
                    filename: Some(name.into()),
                    media_type: media.into(),
                    provider_options: None,
                },
            ])
        };
        let mut value = send("files", "", None);
        value.message = content(
            FileData::Bytes(vec![0, 1, 2, 255]),
            "a.bin",
            "application/octet-stream",
        );
        plan(&host.control, vec![value.clone()]);
        let first = deliver(host, service, record, "files").await;
        settle(host, &first).await;
        assert_eq!(
            ids(&deliver(host, service, record, "files").await),
            ids(&first)
        );
        for changed in [
            content(
                FileData::Bytes(vec![0, 1, 2, 254]),
                "a.bin",
                "application/octet-stream",
            ),
            content(
                FileData::Bytes(vec![0, 1, 2, 255]),
                "b.bin",
                "application/octet-stream",
            ),
            content(
                FileData::Bytes(vec![0, 1, 2, 255]),
                "a.bin",
                "application/x-fixture",
            ),
            content(
                FileData::Text("AAEC/w==".into()),
                "a.bin",
                "application/octet-stream",
            ),
        ] {
            value.message = changed;
            plan(&host.control, vec![value.clone()]);
            let distinct = deliver(host, service, record, "files").await;
            settle(host, &distinct).await;
            assert!(
                ids(&distinct).is_disjoint(&ids(&first)),
                "raw bytes, type, filename and encoded text remain original fingerprint inputs"
            );
        }
    })
}
fn callback_failures<'a>(
    host: &'a Fixture,
    service: &'a Service,
    record: &'a Record,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        for dispatched in [false, true] {
            let execution = if dispatched {
                "notification-failure"
            } else {
                "callback-failure"
            };
            plan(
                &host.control,
                vec![send(execution, &message(execution), None)],
            );
            if dispatched {
                host.control.dispatched_failures.store(1, Ordering::SeqCst);
            } else {
                host.control.callback_failures.store(1, Ordering::SeqCst);
            }
            let start = host.control.sent.lock().unwrap().len();
            let queue = service.enqueue("iad1", event(record, Some(execution)));
            assert!(host.poll("iad1").await.is_err());
            assert!(!service.acked(&queue));
            let first = observations(&host.control, start);
            assert_eq!(first.len(), 1);
            settle(host, &first).await;
            let effects = host.control.effects.lock().unwrap().len();
            let auth = host.control.auth_calls.lock().unwrap().len();
            service.expire_leases();
            let start = host.control.sent.lock().unwrap().len();
            assert!(host.poll("iad1").await.unwrap());
            assert!(service.acked(&queue));
            assert_eq!(ids(&observations(&host.control, start)), ids(&first));
            assert_eq!(host.control.effects.lock().unwrap().len(), effects);
            assert_eq!(host.control.auth_calls.lock().unwrap().len(), auth + 1);
        }
    })
}
fn creator_collision<'a>(
    host: &'a Fixture,
    service: &'a Service,
    record: &'a Record,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        plan(
            &host.control,
            vec![send(
                "creator-collision",
                &message("alice collision"),
                Some("shared-explicit-key"),
            )],
        );
        let alice = deliver(host, service, record, "alice collision").await;
        settle(host, &alice).await;
        let original = host
            .database
            .get_run(&alice[0].session_id)
            .await
            .unwrap()
            .input;
        host.control.allow_bob_scope.store(true, Ordering::SeqCst);
        let (bob,pending)=host.begin_as("bob","MANAGE","create",json!({"name":"bob-owned","expression":{"type":"cron","cron":"*/5 * * * *"},"payload":{"note":"real Bob creator","mode":"effect"}})).await;
        host.approve(&bob, &pending.input_requests[0].request_id)
            .await;
        let bob_record = service
            .records()
            .into_iter()
            .find(|r| r.name.starts_with("bob-owned--"))
            .unwrap();
        assert_eq!(
            bob_record.wire["payload"]["payload"]["principal"]["principalId"],
            "bob"
        );
        let effects = host.control.effects.lock().unwrap().len();
        let before = host.session_ids().await;
        let start = host.control.sent.lock().unwrap().len();
        let queue = service.enqueue("iad1", event(&bob_record, Some("bob collision")));
        // A receiver cannot pass Alice's existing handle off as Bob's owned admission.
        *host.control.foreign_receive.lock().unwrap() = Some(
            (host.state.attach_session)(&alice[0].session_id)
                .follow_delivery(adam_protocol::DeliveryReceipt {
                    session_id: alice[0].session_id.clone(),
                    delivery_id: "foreign-receipt".into(),
                })
                .unwrap(),
        );
        assert!(host.poll("iad1").await.is_err());
        assert!(!service.acked(&queue));
        assert!(observations(&host.control, start).is_empty());
        assert_eq!(host.session_ids().await, before);
        assert_eq!(host.control.effects.lock().unwrap().len(), effects);
        assert_eq!(
            host.database
                .get_run(&alice[0].session_id)
                .await
                .unwrap()
                .input,
            original
        );
        *host.control.foreign_receive.lock().unwrap() = None;
        service.expire_leases();
        assert!(host.poll("iad1").await.unwrap());
        assert!(service.acked(&queue));
        let returned = observations(&host.control, start);
        assert_eq!(returned.len(), 1);
        assert!(ids(&returned).is_disjoint(&ids(&alice)));
        host.settled_as(&returned[0].session_id, "bob").await;
        let bob_input = host
            .database
            .get_run(&returned[0].session_id)
            .await
            .unwrap()
            .input;
        assert_eq!(
            bob_input["serializedContext"]["eve.initiatorAuth"]["principalId"],
            "bob"
        );
        assert_eq!(
            bob_input["serializedContext"]["eve.auth"]["principalId"],
            "bob"
        );
        assert_ne!(
            bob_input["serializedContext"]["eve.scheduleOccurrence"]["scheduleId"],
            original["serializedContext"]["eve.scheduleOccurrence"]["scheduleId"]
        );
        assert_eq!(host.session_ids().await.len(), before.len() + 1);
        assert_eq!(host.control.effects.lock().unwrap().len(), effects + 1);
        let bob_effect = host.control.effects.lock().unwrap().last().unwrap().clone();
        assert_eq!(bob_effect.current.as_ref().unwrap().principal_id, "bob");
        assert_eq!(
            host.database
                .get_run(&alice[0].session_id)
                .await
                .unwrap()
                .input,
            original
        );
        host.control.allow_bob_scope.store(false, Ordering::SeqCst);
    })
}
fn physical_faults<'a>(
    host: &'a Fixture,
    service: &'a Service,
    record: &'a Record,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let observed = host.observed.as_ref().unwrap();
        for after in [false, true] {
            let execution = if after {
                "start-after-commit"
            } else {
                "start-before-commit"
            };
            plan(
                &host.control,
                vec![send(execution, &message(execution), None)],
            );
            let predicate = |entry: &super::host::observed_store::Observed| {
                entry.kind == "run_created"
                    && entry.payload.as_ref().is_some_and(|input| {
                        input["serializedContext"]
                            .get("eve.scheduleOccurrence")
                            .is_some()
                    })
            };
            if after {
                observed.fail_after_when("schedule actual initial start ACK lost", predicate);
            } else {
                observed.fail_when("schedule actual initial start not committed", predicate);
            }
            let before = host.session_ids().await;
            let log_start = observed.log().len();
            let start = host.control.sent.lock().unwrap().len();
            let queue = service.enqueue("iad1", event(record, Some(execution)));
            let result = host.poll("iad1").await;
            if after {
                assert!(
                    result.unwrap(),
                    "exact attempted run readback reconciles a physically committed start"
                );
                assert_eq!(host.session_ids().await.len(), before.len() + 1);
            } else {
                assert!(result.is_err());
                assert!(!service.acked(&queue));
                assert_eq!(host.session_ids().await, before);
            }
            assert!(
                observed.log()[log_start..]
                    .iter()
                    .any(|entry| predicate(entry) && (entry.faulted || after)),
                "actual store seam was exercised"
            );
            observed.disarm();
            if !after {
                service.expire_leases();
                assert!(host.poll("iad1").await.unwrap());
            }
            let admitted = observations(&host.control, start);
            assert_eq!(ids(&admitted).len(), 1);
            settle(host, &admitted).await;
        }
        plan(
            &host.control,
            vec![send("conflict-fault", &message("conflict-fault"), None)],
        );
        let initial = deliver(host, service, record, "conflict-fault").await;
        settle(host, &initial).await;
        let owner = initial[0].session_id.clone();
        for mode in 0..3 {
            let id = owner.clone();
            if mode == 0 {
                observed.fail_when("conflict not committed", move |entry| {
                    entry.kind == "hook_received" && entry.run_id.as_deref() == Some(id.as_str())
                });
            } else if mode == 1 {
                observed.fail_after_when("conflict committed ACK lost", move |entry| {
                    entry.kind == "hook_received" && entry.run_id.as_deref() == Some(id.as_str())
                });
            } else {
                observed.fail_after_hook_not_found_when(move |entry| {
                    entry.kind == "hook_received" && entry.run_id.as_deref() == Some(id.as_str())
                });
            }
            let before = host.session_ids().await;
            let log_start = observed.log().len();
            let effects = host.control.effects.lock().unwrap().len();
            let queue = service.enqueue("iad1", event(record, Some("conflict-fault")));
            assert!(
                host.poll("iad1").await.is_err(),
                "unknown/custom/typed post-write outcomes cannot trigger fallback"
            );
            assert!(!service.acked(&queue));
            assert_eq!(host.session_ids().await, before);
            assert_eq!(
                observed.log()[log_start..]
                    .iter()
                    .filter(|entry| entry.kind == "hook_received"
                        && entry.run_id.as_deref() == Some(owner.as_str()))
                    .count(),
                1,
                "one real attempted inbox append, with no blind token/id retry"
            );
            observed.disarm();
            service.expire_leases();
            let start = host.control.sent.lock().unwrap().len();
            assert!(host.poll("iad1").await.unwrap());
            assert_eq!(ids(&observations(&host.control, start)), ids(&initial));
            assert_eq!(host.control.effects.lock().unwrap().len(), effects);
        }
    })
}
#[cfg(feature = "channel-slack")]
fn slack<'a>(
    host: &'a Fixture,
    service: &'a Service,
    record: &'a Record,
    slack: &'a super::host::SlackService,
) -> BoxFuture<'a, Vec<SendObservation>> {
    Box::pin(async move {
        let mut value = send("slack-A", &message("slack"), None);
        value.extra_channel = true;
        value.target = Some(json!({"channelId":"C-fixture"}));
        plan(&host.control, vec![value]);
        host.control.hold_effect.store(true, Ordering::SeqCst);
        let start = host.control.sent.lock().unwrap().len();
        service.enqueue("iad1", event(record, Some("slack-keyed")));
        service.enqueue("iad1", event(record, Some("slack-keyed")));
        let (a, b) = futures::join!(host.poll("iad1"), host.poll("iad1"));
        assert!(a.unwrap() && b.unwrap());
        bounded(host.control.effect_entered.notified()).await;
        let first = observations(&host.control, start);
        assert_eq!(first.len(), 2);
        assert_eq!(ids(&first).len(), 1);
        assert!(
            !slack
                .posts
                .lock()
                .unwrap()
                .iter()
                .any(|request| request["operation"] == "chat.postMessage"),
            "same-key threadless native race converges before the first actual reply post"
        );
        host.control.hold_effect.store(false, Ordering::SeqCst);
        host.control.effect_release.notify_one();
        settle(host, &first).await;
        let posted = slack
            .posts
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request["operation"] == "chat.postMessage")
            .count();
        assert_eq!(posted, 1);
        let retry = deliver(host, service, record, "slack-keyed").await;
        assert_eq!(ids(&retry), ids(&first));
        assert_eq!(
            slack
                .posts
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request["operation"] == "chat.postMessage")
                .count(),
            posted,
            "output alias preserves old keyed recipient ownership"
        );
        first
    })
}
/// All proof paths use one actual app at a time, including a joined cold replacement.
pub fn run() -> BoxFuture<'static, ()> {
    Box::pin(async {
        let diagnostics = std::env::var_os("ADAM_SCHEDULE_COLLECTIONS_DIAGNOSTIC_OUTPUT");
        let mut builder = tempfile::Builder::new();
        builder.prefix("native-schedule-idempotent-");
        let mut directory = match &diagnostics {
            Some(root) => builder.tempdir_in(root),
            None => builder.tempdir(),
        }
        .unwrap();
        if diagnostics.is_some() {
            directory.disable_cleanup(true);
            eprintln!(
                "native_schedule_idempotent_SQLite_diagnostics={}",
                directory.path().display()
            );
        }
        let path = directory.path().join("sessions.sqlite");
        let service = Service::start().await;
        let control = Control::new();
        #[cfg(feature = "channel-slack")]
        let slack_service = super::host::SlackService::start().await;
        #[cfg(feature = "channel-slack")]
        {
            *control.extra_channel.lock().unwrap() = Some(slack_service.channel());
        }
        let mut fixture = Some(Fixture::open_observed(&path, &service, control.clone()).await);
        let outcome = AssertUnwindSafe(async {
            let host = fixture.as_ref().unwrap();
            let record = create(host, &service, "idempotent").await;
            // An existing ordinary live conversation stays separate from occurrence-scoped sends.
            let ordinary = host
                .client(Some("alice"))
                .sessions
                .create(message("ordinary").into(), Default::default())
                .await
                .unwrap();
            bounded(ordinary.response.result::<Value>()).await.unwrap();
            let ordinary_id = ordinary.session.session_id().to_owned();
            let ordinary_history = host.history(&ordinary_id).await;
            let raced = race(host, &service, &record).await;
            assert!(!ids(&raced).contains(&ordinary_id));
            assert_eq!(host.history(&ordinary_id).await, ordinary_history);
            fanout(host, &service, &record).await;
            files(host, &service, &record).await;
            callback_failures(host, &service, &record).await;
            physical_faults(host, &service, &record).await;
            creator_collision(host, &service, &record).await;
            #[cfg(feature = "channel-slack")]
            let slack_ids = slack(host, &service, &record, &slack_service).await;
            // Retry a failed callback from the SAME opaque Queue message without executionId.
            plan(
                &control,
                vec![send("opaque-message", &message("opaque"), None)],
            );
            control.callback_failures.store(1, Ordering::SeqCst);
            let start = control.sent.lock().unwrap().len();
            let queue = service.enqueue("iad1", event(&record, None));
            assert!(host.poll("iad1").await.is_err());
            let opaque = observations(&control, start);
            settle(host, &opaque).await;
            let auth = control.auth_calls.lock().unwrap().len();
            fixture.take().unwrap().close().await;
            service.expire_leases();
            fixture = Some(Fixture::open_observed(&path, &service, control.clone()).await);
            let host = fixture.as_ref().unwrap();
            let start = control.sent.lock().unwrap().len();
            assert!(host.poll("iad1").await.unwrap());
            assert!(service.acked(&queue));
            assert_eq!(ids(&observations(&control, start)), ids(&opaque));
            assert_eq!(control.auth_calls.lock().unwrap().len(), auth + 1);
            #[cfg(feature = "channel-slack")]
            {
                let mut value = send("slack-A", &message("slack"), None);
                value.extra_channel = true;
                value.target = Some(json!({"channelId":"C-fixture"}));
                plan(&control, vec![value]);
                assert_eq!(
                    ids(&deliver(host, &service, &record, "slack-keyed").await),
                    ids(&slack_ids)
                );
            }
            // A current denial/live-resource outage is still checked on a known key.
            plan(&control, vec![send("recipient-A", &message("race"), None)]);
            control.set_auth(AuthDecision::Denied);
            let start = control.sent.lock().unwrap().len();
            let queue = service.enqueue("iad1", event(&record, Some("same-occurrence-race")));
            assert!(host.poll("iad1").await.unwrap());
            assert!(service.acked(&queue));
            assert!(observations(&control, start).is_empty());
            control.set_auth(AuthDecision::Attributes);
            service.fail_get(true);
            let queue = service.enqueue("iad1", event(&record, Some("same-occurrence-race")));
            assert!(host.poll("iad1").await.is_err());
            assert!(!service.acked(&queue));
            service.fail_get(false);
            service.expire_leases();
            let start = control.sent.lock().unwrap().len();
            assert!(host.poll("iad1").await.unwrap());
            assert_eq!(ids(&observations(&control, start)), ids(&raced));
            // Explicit End releases this token's native live-owner horizon; retained history is not an eternal tombstone.
            host.end(&raced[0].session_id).await;
            host.database
                .verify_session_terminal_publication(&raced[0].session_id)
                .await
                .unwrap();
            let renewed = deliver(host, &service, &record, "same-occurrence-race").await;
            settle(host, &renewed).await;
            assert!(ids(&renewed).is_disjoint(&ids(&raced)));
        })
        .catch_unwind()
        .await;
        control.hold_effect.store(false, Ordering::SeqCst);
        control.effect_release.notify_waiters();
        control.effect_release.notify_one();
        if let Some(host) = fixture.take() {
            host.close().await;
        }
        #[cfg(feature = "channel-slack")]
        slack_service.close().await;
        service.close().await;
        if let Err(panic) = outcome {
            eprintln!(
                "native_schedule_idempotent_SQLite_diagnostics={}",
                directory.keep().display()
            );
            std::panic::resume_unwind(panic);
        }
    })
}
