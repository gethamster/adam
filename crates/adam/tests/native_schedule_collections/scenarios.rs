use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use adam_client::types::RespondTurnOptions;
use adam_definitions::BoxFuture;
use adam_definitions::schedule_collection::ScheduleOperation;
use adam_protocol::InputResponse;
use adam_workflow::WorldStore;
use futures::FutureExt;
use serde_json::{Value, json};

use super::host::{Fixture, bounded};
use super::model::{AuthDecision, Control};
use super::provider::{Record, Service};

fn create(name: &str, mode: &str) -> Value {
    json!({"name":name,"expression":{"type":"cron","cron":"*/5 * * * *","timezone":"UTC"},"payload":{"note":"owned reminder","mode":mode}})
}
fn occurrence(record: &Record) -> Value {
    // The producer owns this service event. IDs and stored envelope came from the real
    // HTTP creation response/service record, never from a native checkpoint edit.
    json!({"source":"dynamic","name":record.name,"namespace":record.namespace,"scheduleId":record.wire["scheduleId"],
        "payload":record.wire["payload"]})
}
fn writes(service: &Service) -> usize {
    service
        .requests()
        .iter()
        .filter(|request| request.path.contains("/v1/schedules") && request.method != "GET")
        .count()
}
fn no_new_work(control: &Control, before: (usize, usize, usize)) {
    assert_eq!(
        (
            control.runs.lock().unwrap().len(),
            control.models.lock().unwrap().len(),
            control.effects.lock().unwrap().len()
        ),
        before
    );
}
fn work(control: &Control) -> (usize, usize, usize) {
    (
        control.runs.lock().unwrap().len(),
        control.models.lock().unwrap().len(),
        control.effects.lock().unwrap().len(),
    )
}
fn management<'a>(fixture: &'a Fixture, service: &'a Service) -> BoxFuture<'a, Record> {
    Box::pin(async move {
        let (session, pending) = fixture
            .begin("MANAGE", "create", create("alarm", "effect"))
            .await;
        assert_eq!(
            pending.input_requests.len(),
            1,
            "actual native human approval precedes remote create"
        );
        assert!(service.records().is_empty());
        let request = &pending.input_requests[0];
        assert_eq!(request.action.tool_name, "schedule__reminders__create");
        assert_eq!(
            serde_json::to_value(request).unwrap()["action"]["input"],
            create("alarm", "effect"),
            "the public human prompt retains the original model arguments"
        );
        let policy_input = fixture
            .control
            .approval_inputs
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(operation, _)| *operation == ScheduleOperation::Create)
            .map(|(_, input)| input.clone())
            .expect("the real request policy observed the prepared create");
        assert_eq!(policy_input["payload"]["preparedRevision"], 0);
        assert_eq!(policy_input["payload"]["note"], "owned reminder");
        // The turn reports its request before the step holding the prepared snapshot commits,
        // so the snapshot can trail the turn result briefly. A bounded wait in the test.
        #[allow(clippy::disallowed_methods)]
        let prepared = tokio::time::timeout(std::time::Duration::from_secs(15), async {
            loop {
                let steps = fixture
                    .database
                    .list_steps(session.session_id())
                    .await
                    .unwrap();
                if serde_json::to_string(&steps)
                    .unwrap()
                    .contains("schedulePreparedWrites")
                {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await;
        assert!(
            prepared.is_ok(),
            "prepared snapshot is in real SQLite native step state"
        );
        for caller in [Some("bob"), None] {
            let foreign = fixture
                .client(caller)
                .sessions
                .attach(session.session_id(), None)
                .unwrap();
            let denied = bounded(foreign.respond(
                vec![InputResponse {
                    request_id: request.request_id.clone(),
                    option_id: Some("approve".into()),
                    text: None,
                }],
                RespondTurnOptions::default(),
            ))
            .await;
            assert!(
                denied.is_err(),
                "HTTP caller must own actual pinned Session"
            );
            assert!(service.records().is_empty());
        }
        let settled = fixture.approve(&session, &request.request_id).await;
        assert!(settled.input_requests.is_empty());
        let record = service
            .records()
            .into_iter()
            .find(|r| r.name.starts_with("alarm--"))
            .unwrap();
        let stored = &record.wire["payload"];
        assert_eq!(stored["eve"]["version"], 1);
        assert_eq!(stored["eve"]["collection"], "reminders");
        assert_eq!(stored["payload"]["version"], 3);
        assert_eq!(stored["payload"]["principal"]["principalId"], "alice");
        assert_eq!(stored["payload"]["payload"]["preparedRevision"], 0);
        let serialized = serde_json::to_string(stored).unwrap();
        for forbidden in [
            "attributes",
            "captured-admin",
            "NOT-A-REAL-CREDENTIAL",
            "schedule-fixture-backend",
        ] {
            assert!(
                !serialized.contains(forbidden),
                "stored envelope leaked {forbidden}"
            );
        }
        assert!(
            settled
                .events
                .iter()
                .filter_map(|event| serde_json::to_value(event).ok())
                .filter(|event| event["type"] == "action.result")
                .all(|event| !event.to_string().contains("principalId")),
            "public management output is metadata only"
        );
        // Approval is a prepared-value contract, not permission to mutate a later value.
        let before = writes(service);
        let (changed, waiting) = fixture
            .begin("MANAGE", "create", create("changed", "effect"))
            .await;
        fixture.control.revision.fetch_add(1, Ordering::SeqCst);
        fixture
            .approve(&changed, &waiting.input_requests[0].request_id)
            .await;
        assert_eq!(
            writes(service),
            before,
            "changed prepared payload refuses before HTTP mutation"
        );
        assert!(
            !service
                .records()
                .iter()
                .any(|r| r.name.starts_with("changed--"))
        );
        let before = writes(service);
        let mut oversized = create("oversized", "effect");
        oversized["payload"]["note"] = json!("x".repeat(65 * 1024));
        let (_, refused) = fixture.begin("MANAGE", "create", oversized).await;
        assert!(refused.input_requests.is_empty());
        assert_eq!(
            writes(service),
            before,
            "oversized prepared write refuses before remote mutation"
        );
        super::model::verify_code_client_references(fixture, service, &record).await;
        // Every declared code-client operation must call its current scope guard.
        for operation in ScheduleOperation::ALL {
            fixture.control.denied.lock().unwrap().insert(operation);
            let before = service.requests().len();
            let scopes = fixture.control.scopes.lock().unwrap().len();
            let (_, result) = fixture
                .begin("PROBE", operation.as_str(), create("alarm", "effect"))
                .await;
            assert!(result.input_requests.is_empty());
            assert_eq!(
                service.requests().len(),
                before,
                "{operation:?} escaped its denied scope"
            );
            assert!(
                fixture.control.scopes.lock().unwrap()[scopes..].contains(&operation),
                "scope callback for {operation:?}: {:?}",
                result.events
            );
            fixture.control.denied.lock().unwrap().remove(&operation);
        }
        // Reads have no default prompt; mutating tools traverse real approval and HTTP.
        for operation in ["get", "list", "disable", "enable", "invoke"] {
            let result = fixture
                .manage(
                    operation,
                    if operation == "list" {
                        json!({})
                    } else {
                        json!({"name":record.name})
                    },
                )
                .await;
            assert!(result.input_requests.is_empty());
        }
        let before = service.record(&record.namespace, &record.name).wire["payload"].clone();
        fixture.manage("update",json!({"name":record.name,"expression":{"type":"single","at":"2027-01-01T12:00","timezone":"UTC"}})).await;
        assert_eq!(
            service.record(&record.namespace, &record.name).wire["payload"],
            before,
            "timing-only update retains original creator and prepared payload"
        );
        fixture
            .manage(
                "update",
                json!({"name":record.name,"payload":{"note":"replacement","mode":"effect"}}),
            )
            .await;
        assert_eq!(
            service.record(&record.namespace, &record.name).wire["payload"]["payload"]["payload"]["preparedRevision"],
            1
        );
        fixture
            .manage("create", create("delete-me", "effect"))
            .await;
        let deleting = service
            .records()
            .into_iter()
            .find(|r| r.name.starts_with("delete-me--"))
            .unwrap();
        fixture
            .manage("delete", json!({"name":deleting.name}))
            .await;
        assert!(
            !service
                .records()
                .iter()
                .any(|r| r.name.starts_with("delete-me--"))
        );
        service.record(&record.namespace, &record.name)
    })
}
fn dispatch<'a>(
    fixture: &'a Fixture,
    service: &'a Service,
    record: &'a Record,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let count = fixture.control.dispatched.lock().unwrap().len();
        let effects = fixture.control.effects.lock().unwrap().len();
        let id = service.enqueue("iad1", occurrence(record));
        assert!(
            !fixture.poll("sfo1").await.unwrap(),
            "explicitly wrong region sees no lease"
        );
        service.rotate_token();
        assert!(fixture.poll("iad1").await.unwrap());
        assert!(service.acked(&id));
        let sessions = fixture.control.wait_dispatched(count + 1).await;
        let events = fixture.settled(sessions.last().unwrap()).await;
        assert!(
            events
                .iter()
                .all(|event| event["type"] != "input.requested")
        );
        let observations = fixture.control.scheduled_models();
        let model = observations
            .iter()
            .find(|model| model.session_id == *sessions.last().unwrap())
            .expect("actual scheduled Session model");
        assert!(
            !model.can_request_input,
            "scheduled work cannot manufacture a human capability"
        );
        for auth in [&model.auth.current, &model.auth.initiator] {
            let auth = auth.as_ref().unwrap();
            assert_eq!(auth.principal_id, "alice");
            assert_eq!(
                serde_json::to_value(&auth.attributes).unwrap(),
                json!({"role":"current-reader","revision":"2"})
            );
        }
        assert_eq!(
            fixture.control.effects.lock().unwrap().len(),
            effects + 1,
            "one actual inline effect in this admitted scheduled Session"
        );
        assert_eq!(
            fixture.control.effects.lock().unwrap().last().unwrap(),
            &model.auth
        );
        let context = serde_json::to_value(&model.context).unwrap();
        let serialized = context.to_string();
        assert!(serialized.contains(record.wire["scheduleId"].as_str().unwrap()));
        assert!(
            serialized.contains(&id),
            "service message identity is the fallback occurrence identity"
        );
        assert!(serialized.contains("reminders"));
        assert!(!serialized.contains("mallory"));
        let requests = service.requests();
        let receive = requests
            .iter()
            .rev()
            .find(|request| request.method == "POST" && request.path.contains("/api/v3/topic/"))
            .unwrap();
        assert_eq!(
            receive.headers["authorization"],
            format!("Bearer {}", service.token())
        );
        assert_eq!(receive.headers["vqs-visibility-timeout-seconds"], "300");
        assert!(!receive.headers.contains_key("vqs-deployment-id"));
        assert!(receive.path.ends_with("/consumer/native-schedule-creators"));
    })
}
fn refusals<'a>(
    fixture: &'a Fixture,
    service: &'a Service,
    record: &'a Record,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        for decision in [
            AuthDecision::Denied,
            AuthDecision::WrongField("type"),
            AuthDecision::WrongField("authenticator"),
            AuthDecision::WrongField("issuer"),
            AuthDecision::WrongField("principalId"),
            AuthDecision::WrongField("subject"),
            AuthDecision::WrongField("malformed"),
        ] {
            fixture.control.set_auth(decision);
            let before = work(&fixture.control);
            let id = service.enqueue("iad1", occurrence(record));
            assert!(fixture.poll("iad1").await.unwrap());
            assert!(service.acked(&id));
            no_new_work(&fixture.control, before);
        }
        let valid = occurrence(record);
        for (path, bad) in [
            ("source", json!("cron")),
            ("scheduleId", json!("foreign-resource")),
            ("name", json!("missing")),
            ("namespace", json!("foreign-namespace")),
        ] {
            let mut body = valid.clone();
            body[path] = bad;
            let before = work(&fixture.control);
            let id = service.enqueue("iad1", body);
            assert!(fixture.poll("iad1").await.unwrap());
            assert!(service.acked(&id));
            no_new_work(&fixture.control, before);
        }
        for body in [
            json!({}),
            {
                let mut v = valid.clone();
                v["payload"]["eve"]["application"] = json!("foreign-app");
                v
            },
            {
                let mut v = valid.clone();
                v["payload"]["eve"]["collection"] = json!("undeployed");
                v
            },
            {
                let mut v = valid.clone();
                v["payload"]["payload"]["version"] = json!(2);
                v
            },
        ] {
            let before = work(&fixture.control);
            let id = service.enqueue("iad1", body);
            assert!(fixture.poll("iad1").await.unwrap());
            assert!(service.acked(&id));
            no_new_work(&fixture.control, before);
        }
        // A temporary failure must preserve the actual receipt for service redelivery.
        fixture.control.set_auth(AuthDecision::Temporary);
        let before = work(&fixture.control);
        let id = service.enqueue("iad1", valid.clone());
        assert!(fixture.poll("iad1").await.is_err());
        assert!(!service.acked(&id));
        no_new_work(&fixture.control, before);
        service.expire_leases();
        fixture.control.set_auth(AuthDecision::Denied);
        assert!(fixture.poll("iad1").await.unwrap());
        assert!(service.acked(&id));
        no_new_work(&fixture.control, before);
        fixture.control.set_auth(AuthDecision::Attributes);
        service.fail_get(true);
        let id = service.enqueue("iad1", valid);
        let auth = fixture.control.auth_calls.lock().unwrap().len();
        assert!(fixture.poll("iad1").await.is_err());
        assert!(!service.acked(&id));
        assert_eq!(
            fixture.control.auth_calls.lock().unwrap().len(),
            auth,
            "live resource verification precedes creator callback"
        );
        service.fail_get(false);
        service.expire_leases();
        fixture.control.set_auth(AuthDecision::Denied);
        assert!(fixture.poll("iad1").await.unwrap());
        assert!(service.acked(&id));
    })
}
fn lease_protocol<'a>(service: &'a Service, record: &'a Record) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        use adam_definitions::CancelToken;
        use adam_runtime::schedules::vercel_queue::QueuePullClient;
        let token = service.state.clone();
        let resolver: adam_runtime::schedules::vercel::ScheduleTokenResolver =
            Arc::new(move || {
                let token = token.clone();
                Box::pin(async move { Ok(token.token()) })
            });
        let client = QueuePullClient::new(
            format!("{}/queue/iad1", service.origin),
            "iad1".into(),
            "native-receipt-control".into(),
            resolver.clone(),
            Some("fixture-deployment".into()),
        )
        .unwrap();
        let topic = record.wire["target"]["topic"].as_str().unwrap();
        let id = service.enqueue("iad1", occurrence(record));
        let abort = CancelToken::new();
        let delivery = client.receive(topic, &abort).await.unwrap().unwrap();
        let foreign = QueuePullClient::new(
            format!("{}/queue/iad1", service.origin),
            "iad1".into(),
            "native-receipt-control".into(),
            resolver,
            None,
        )
        .unwrap();
        let before = service.requests().len();
        assert!(foreign.acknowledge(&delivery, &abort).await.is_err());
        assert_eq!(
            service.requests().len(),
            before,
            "receipt capability cannot be reconstructed by a lookalike client"
        );
        service.fail_renew(true);
        assert!(client.renew(&delivery, &abort).await.is_err());
        assert!(!service.acked(&id));
        service.fail_renew(false);
        service.rotate_token();
        client.clone().renew(&delivery, &abort).await.unwrap();
        client.clone().acknowledge(&delivery, &abort).await.unwrap();
        assert!(service.acked(&id));
        let requests = service.requests();
        for request in requests
            .iter()
            .filter(|request| request.path.contains("native-receipt-control"))
        {
            assert_eq!(request.headers["vqs-deployment-id"], "fixture-deployment");
            if request.method == "PATCH" {
                assert_eq!(request.body, json!({"visibilityTimeoutSeconds":300}));
            }
        }
    })
}
fn bound_handles<'a>(
    fixture: &'a Fixture,
    service: &'a Service,
    original: &'a Record,
) -> BoxFuture<'a, Record> {
    Box::pin(async move {
        fixture.manage("create", create("sibling", "effect")).await;
        let sibling = service
            .records()
            .into_iter()
            .find(|r| r.name.starts_with("sibling--"))
            .unwrap();
        *fixture.control.scope.lock().unwrap() = "successor-scope".into();
        fixture.manage("create", create("alarm", "effect")).await;
        let successor = service
            .records()
            .into_iter()
            .find(|r| r.name.starts_with("alarm--") && r.namespace != original.namespace)
            .unwrap();
        let successor = service.alias(&successor, &original.name).await;
        let scopes = fixture.control.scopes.lock().unwrap().len();
        let before = work(&fixture.control);
        fixture.control.set_auth(AuthDecision::DisableThenDeny);
        let id = service.enqueue("iad1", occurrence(original));
        assert!(fixture.poll("iad1").await.unwrap());
        assert!(service.acked(&id));
        assert_eq!(
            service.record(&original.namespace, &original.name).wire["state"],
            "inactive"
        );
        assert_eq!(
            service.record(&successor.namespace, &successor.name).wire["state"],
            "active"
        );
        assert_eq!(
            service.record(&sibling.namespace, &sibling.name).wire,
            sibling.wire
        );
        fixture.control.set_auth(AuthDecision::DeleteThenDeny);
        let id = service.enqueue("iad1", occurrence(original));
        assert!(fixture.poll("iad1").await.unwrap());
        assert!(service.acked(&id));
        assert!(
            !service
                .records()
                .iter()
                .any(|r| r.name == original.name && r.namespace == original.namespace)
        );
        assert_eq!(
            service.record(&successor.namespace, &successor.name).wire,
            successor.wire
        );
        assert_eq!(
            fixture.control.scopes.lock().unwrap().len(),
            scopes,
            "delivered handles never resolve mutable management scope"
        );
        no_new_work(&fixture.control, before);
        successor
    })
}
fn scheduled_approval<'a>(fixture: &'a Fixture, service: &'a Service) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        fixture
            .manage("create", create("needs-human", "approval"))
            .await;
        let record = service
            .records()
            .into_iter()
            .find(|r| r.name.starts_with("needs-human--"))
            .unwrap();
        fixture.control.set_auth(AuthDecision::Attributes);
        let before = writes(service);
        let count = fixture.control.dispatched.lock().unwrap().len();
        let id = service.enqueue("iad1", occurrence(&record));
        assert!(fixture.poll("iad1").await.unwrap());
        assert!(service.acked(&id));
        let sessions = fixture.control.wait_dispatched(count + 1).await;
        fixture
            .assert_unapproved_failure(
                sessions.last().unwrap(),
                &id,
                &record.name,
                record.wire["scheduleId"].as_str().unwrap(),
            )
            .await;
        assert_eq!(
            writes(service),
            before,
            "no unapproved scheduled management mutation"
        );
        assert_eq!(
            service.record(&record.namespace, &record.name).wire["state"],
            "active"
        );
        let native = fixture.history(sessions.last().unwrap()).await;
        let text = serde_json::to_string(&native).unwrap();
        assert!(
            text.contains("schedule__reminders__disable"),
            "real native model requested the mutator"
        );
        assert!(!text.contains("\"outcome\":\"approved\""));
    })
}
fn renewal_and_stop<'a>(
    fixture: &'a Fixture,
    service: &'a Service,
    record: &'a Record,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        use adam_host::schedule_collections::ScheduleConsumers;
        fixture.control.set_auth(AuthDecision::Denied);
        fixture.control.hold_auth.store(true, Ordering::SeqCst);
        let id = service.enqueue("iad1", occurrence(record));
        let renewals = service
            .requests()
            .iter()
            .filter(|request| request.method == "PATCH" && request.path.contains("/lease/"))
            .count();
        let consumers = ScheduleConsumers::start(fixture.state.clone()).unwrap();
        // Block the actual auth callback, leaving the actual remote lease active, and observe a
        // real renewal of it (on the fixture's 1-second cadence rather than production's 60).
        let renewed = service.wait_request("PATCH", "/lease/", renewals + 1).await;
        assert_eq!(
            renewed.last().unwrap().body,
            json!({"visibilityTimeoutSeconds":300})
        );
        assert!(!service.acked(&id));
        consumers.stop();
        // Another region may already have an HTTP receive in flight when stop is sent.
        let receives = service
            .requests()
            .iter()
            .filter(|r| r.method == "POST" && r.path.contains("/queue/iad1/api/v3/topic/"))
            .count();
        fixture.control.hold_auth.store(false, Ordering::SeqCst);
        fixture.control.release_run.notify_one();
        consumers.shutdown().await;
        assert!(
            service.acked(&id),
            "in-flight handler drains to real receipt settlement"
        );
        let after = service.requests();
        assert_eq!(
            after
                .iter()
                .filter(|r| r.method == "POST" && r.path.contains("/queue/iad1/api/v3/topic/"))
                .count(),
            receives,
            "stop prevents a new iad1 receive after its held handler drains"
        );
        let last_ack = after
            .iter()
            .rposition(|r| r.method == "DELETE" && r.path.contains("/lease/"))
            .unwrap();
        assert!(
            after[last_ack + 1..]
                .iter()
                .all(|r| !(r.method == "PATCH" && r.path.contains("/lease/"))),
            "settled handler leaves no renewing task"
        );
    })
}
fn ack_failures<'a>(
    fixture: &'a Fixture,
    service: &'a Service,
    record: &'a Record,
) -> BoxFuture<'a, String> {
    Box::pin(async move {
        fixture.control.set_auth(AuthDecision::Denied);
        let before = work(&fixture.control);
        service.fail_ack(false, true);
        let committed = service.enqueue("iad1", occurrence(record));
        assert!(
            fixture.poll("iad1").await.is_err(),
            "unknown ACK outcome propagates"
        );
        assert!(
            service.acked(&committed),
            "service really committed before losing the response"
        );
        service.fail_ack(false, false);
        assert!(
            !fixture.poll("iad1").await.unwrap(),
            "no blind handler/ACK retry after lost acknowledgment"
        );
        service.fail_ack(true, false);
        let uncommitted = service.enqueue("iad1", occurrence(record));
        assert!(fixture.poll("iad1").await.is_err());
        assert!(!service.acked(&uncommitted));
        service.fail_ack(false, false);
        no_new_work(&fixture.control, before);
        uncommitted
    })
}
/// One isolated TestRuntime at a time. Cold reopening joins the old worker and closes
/// its SQLite pool before acquiring TestRuntime's process-wide application lock again.
pub fn run() -> BoxFuture<'static, ()> {
    Box::pin(async {
        let diagnostics = std::env::var_os("ADAM_SCHEDULE_COLLECTIONS_DIAGNOSTIC_OUTPUT");
        let mut builder = tempfile::Builder::new();
        builder.prefix("native-schedule-collections-");
        let mut directory = match &diagnostics {
            Some(root) => builder.tempdir_in(root),
            None => builder.tempdir(),
        }
        .unwrap();
        if diagnostics.is_some() {
            directory.disable_cleanup(true);
            eprintln!(
                "native_schedule_collections_SQLite_diagnostics={}",
                directory.path().display()
            );
        }
        let path = directory.path().join("native.sqlite");
        let service = Service::start().await;
        let control = Control::new();
        let mut fixture = Some(Fixture::open(&path, &service, control.clone()).await);
        let outcome = AssertUnwindSafe(async {
            let host = fixture.as_ref().unwrap();
            let original = management(host, &service).await;
            control.set_auth(AuthDecision::Attributes);
            dispatch(host, &service, &original).await;
            control.set_auth(AuthDecision::Identity);
            dispatch(host, &service, &original).await;
            refusals(host, &service, &original).await;
            scheduled_approval(host, &service).await;
            let successor = bound_handles(host, &service, &original).await;
            lease_protocol(&service, &successor).await;
            renewal_and_stop(host, &service, &successor).await;
            let unacked = ack_failures(host, &service, &successor).await;
            // Leave a genuine prepared management approval durable across a cold engine.
            let (pending, waiting) = host
                .begin("MANAGE", "create", create("cold-approved", "effect"))
                .await;
            let session_id = pending.session_id().to_string();
            let request = waiting.input_requests[0].request_id.clone();
            drop(pending);
            let auth_count = control.auth_calls.lock().unwrap().len();
            fixture.take().unwrap().close().await;
            service.expire_leases();
            fixture = Some(Fixture::open(&path, &service, control.clone()).await);
            let host = fixture.as_ref().unwrap();
            control.set_auth(AuthDecision::Denied);
            assert!(host.poll("iad1").await.unwrap());
            assert!(service.acked(&unacked));
            assert_eq!(
                control.auth_calls.lock().unwrap().len(),
                auth_count + 1,
                "fresh Engine redelivery revalidates creator instead of caching permission"
            );
            let pinned = host
                .client(Some("alice"))
                .sessions
                .attach(&session_id, None)
                .unwrap();
            host.approve(&pinned, &request).await;
            assert_eq!(
                service
                    .records()
                    .iter()
                    .filter(|r| r.name.starts_with("cold-approved--"))
                    .count(),
                1,
                "actual prepared approval survives cold source reconstruction"
            );
            control.set_auth(AuthDecision::Attributes);
            dispatch(host, &service, &successor).await;
            // A changed live target cannot be substituted merely by echoing a valid envelope.
            service.mutate_record(&successor.namespace, &successor.name, |wire| {
                wire["target"]["topic"] = json!("foreign-topic")
            });
            let before = work(&control);
            let id = service.enqueue("iad1", occurrence(&successor));
            assert!(host.poll("iad1").await.unwrap());
            assert!(service.acked(&id));
            no_new_work(&control, before);
        })
        .catch_unwind()
        .await;
        if let Some(host) = fixture.take() {
            host.close().await;
        }
        service.close().await;
        if let Err(panic) = outcome {
            let retained = directory.keep();
            eprintln!(
                "native_schedule_collections_SQLite_diagnostics={}",
                retained.display()
            );
            std::panic::resume_unwind(panic);
        }
    })
}
