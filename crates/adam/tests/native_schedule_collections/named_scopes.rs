//! Actual named-root compilation, approval and configured HTTP Queue/SQLite journeys.
//! The mounted-callback control uses the production namespace scope wrapper; disk package
//! discovery is exercised by the existing compiler mount fixtures, not fabricated here.
use std::collections::{BTreeMap, BTreeSet};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use adam_compiler::namespace::ModuleNamespace;
use adam_compiler::source_graph::ProgrammaticAgentModule;
use adam_definitions::approval::{Approval, ApprovalResponseDecision};
use adam_definitions::extension::{
    BoundExtensionConfig, ExtensionCapabilityRequirements, ExtensionPackage,
};
use adam_definitions::extension_scope::ExtensionConfigScope;
use adam_definitions::schedule_collection::*;
use adam_definitions::{BoxFuture, Export};
use adam_model::mock::{MockModelRequest, MockModelResponse, MockModelToolCall};
use adam_workflow::WorldStore;
use futures::FutureExt;
use serde_json::{Value, json};

use super::host::Fixture;
use super::model::Control;
use super::provider::{Record, Service};

static PACKAGE: ExtensionPackage = ExtensionPackage {
    package_name: "@fixture/named-scopes",
    discovery_json: "{}",
    format_version: 1,
    requires: ExtensionCapabilityRequirements {
        extension: 1,
        tool: 1,
    },
    nodes: &[],
    config_schema: None,
};
#[derive(Default)]
pub struct NamedControl {
    calls: Mutex<Vec<Value>>,
    denied: Mutex<BTreeSet<(String, ScheduleOperation)>>,
    revision: AtomicUsize,
    scope_epoch: AtomicUsize,
    rename_shared: AtomicBool,
    remove_channel: AtomicBool,
}
impl NamedControl {
    fn log(&self, phase: &str, name: Option<&str>, collection: &str, value: Value) {
        let config = PACKAGE
            .config::<Value>()
            .expect("production mounted callback retains its source scope");
        assert_eq!(config["label"], "mounted-live-scope");
        self.calls.lock().unwrap().push(json!({"phase":phase,"scope":name,"collection":collection,"value":value,"mount":config["label"]}));
    }
}
pub fn module(root: Arc<DynamicSchedulesDefinition>) -> ProgrammaticAgentModule {
    let mounted =
        adam::__private::mount_with_config(&PACKAGE, json!({"label":"mounted-live-scope"}));
    let scope = ExtensionConfigScope::default().with_mount(
        "named-fixture".into(),
        PACKAGE.package_name.into(),
        BoundExtensionConfig {
            package_name: PACKAGE.package_name.into(),
            config_json: mounted.config_json,
            config: mounted.config,
        },
    );
    ProgrammaticAgentModule::default_export("schedules/reminders.rs", move || {
        let root = root.clone();
        let namespace = ModuleNamespace::default_factory(Arc::new(move || {
            Ok(Export::DynamicSchedules(root.clone()))
        }))
        .scoped(scope.clone());
        namespace.get("default").unwrap().materialize()
    })
}
fn resolve(control: Arc<NamedControl>, name: String) -> ScheduleScopeFn {
    Arc::new(move |ctx| {
        let control = control.clone();
        let name = name.clone();
        Box::pin(async move {
            assert_eq!(ctx.scope_name.as_deref(), Some(name.as_str()));
            control.log(
                "resolve",
                Some(&name),
                &ctx.collection,
                json!({"operation":ctx.operation,"auth":ctx.auth}),
            );
            if control
                .denied
                .lock()
                .unwrap()
                .contains(&(name.clone(), ctx.operation))
            {
                return Ok(None);
            }
            // Deliberately equal resolved values: child IDs and approval namespaces must isolate them.
            Ok(Some(ScheduleScope::Key(format!(
                "equal-owner-{}",
                control.scope_epoch.load(Ordering::SeqCst)
            ))))
        })
    })
}
fn policy(control: Arc<NamedControl>, name: &'static str, once: bool) -> Approval {
    let request = if once {
        Approval::once()
    } else {
        Approval::always()
    }
    .request_policy()
    .clone();
    Approval::Policy(Arc::new(move |ctx| {
        control.log(
            "approval",
            Some(name),
            "reminders",
            ctx.tool_input.clone().unwrap_or(Value::Null),
        );
        request(ctx)
    }))
}
fn run_overlay(
    control: Arc<NamedControl>,
    name: &'static str,
    run: DynamicSchedulesRunFn,
) -> DynamicSchedulesRunFn {
    Arc::new(move |args| {
        control.log(
            "run",
            Some(name),
            &args.occurrence.collection,
            args.payload.clone(),
        );
        run(args)
    })
}
pub fn configure(root: &mut DynamicSchedulesDefinition, control: Arc<NamedControl>) {
    root.scope = None;
    root.description =
        Some("Manage the declared personal, channel and shared schedule scopes.".into());
    let base_run = root.run.clone();
    root.run = run_overlay(control.clone(), "inherited", base_run.clone());
    let base_prepare = root.prepare_payload.clone().unwrap();
    let observed = control.clone();
    root.prepare_payload = Some(Arc::new(move |payload, ctx| {
        observed.log(
            "prepare",
            ctx.caller.scope_name.as_deref(),
            &ctx.caller.collection,
            payload.clone(),
        );
        base_prepare(payload, ctx)
    }));
    let auth = root.auth.clone();
    let observed = control.clone();
    root.auth = Arc::new(move |args| {
        observed.log(
            "auth",
            None,
            &args.occurrence.collection,
            json!({"principal":args.principal}),
        );
        auth(args)
    });
    let mut scopes = BTreeMap::new();
    for name in ["personal", "channel", "shared", "nullfree"] {
        if name == "channel" && control.remove_channel.load(Ordering::SeqCst) {
            continue;
        }
        let selected = if name == "shared" && control.rename_shared.load(Ordering::SeqCst) {
            "renamed"
        } else {
            name
        };
        let mut entry = ScheduleNamedScope::new(resolve(control.clone(), selected.into()));
        entry.description = Some(format!("The {selected} ownership domain."));
        if name == "shared" {
            entry.id = Some("prior-reminders".into());
            if selected == "renamed" {
                entry.run = Some(run_overlay(control.clone(), "renamed", base_run.clone()));
            }
        }
        if name == "personal" || name == "channel" {
            let observed = control.clone();
            entry.prepare_payload = Some(Arc::new(move |mut payload, ctx| {
                assert_eq!(ctx.caller.scope_name.as_deref(), Some(name));
                observed.log(
                    "prepare",
                    Some(name),
                    &ctx.caller.collection,
                    payload.clone(),
                );
                payload["preparedScope"] = json!(name);
                payload["revision"] = json!(observed.revision.load(Ordering::SeqCst));
                Box::pin(async move { Ok(payload) })
            }));
            entry.run = Some(run_overlay(control.clone(), name, base_run.clone()));
        }
        for operation in [
            ScheduleOperation::Create,
            ScheduleOperation::Update,
            ScheduleOperation::Disable,
        ] {
            if name == "personal" {
                entry
                    .approval
                    .insert(operation, policy(control.clone(), "personal", true));
            }
            if name == "channel" {
                let request = policy(control.clone(), "channel", true)
                    .request_policy()
                    .clone();
                let observed = control.clone();
                entry.approval.insert(operation,Approval::Configured{request,response:Some(Arc::new(move|ctx| {observed.log("response",Some("channel"),"reminders",json!({"requester":ctx.request.principal,"responder":ctx.responder,"input":ctx.request.tool_input}));Box::pin(async move {Ok(if ctx.responder.principal_id=="bob" {ApprovalResponseDecision::Allowed}else {ApprovalResponseDecision::Rejected{reason:"Channel policy requires Bob.".into()}})})}))});
            }
        }
        scopes.insert(selected.into(), entry);
    }
    root.scopes = Some(scopes);
}
pub fn respond(request: MockModelRequest, control: &NamedControl) -> MockModelResponse {
    let tools = request
        .tools
        .iter()
        .filter(|tool| tool.name.starts_with("schedule__reminders__"))
        .collect::<Vec<_>>();
    assert_eq!(tools.len(), 8, "one shared generated family");
    for tool in tools {
        let schema = tool.input_schema.as_ref().unwrap();
        assert!(
            schema["required"]
                .as_array()
                .unwrap()
                .contains(&json!("scope"))
        );
        let values = schema["properties"]["scope"]["enum"].as_array().unwrap();
        assert!(values.contains(&json!("personal")));
        assert!(
            values.contains(&json!(if control.rename_shared.load(Ordering::SeqCst) {
                "renamed"
            } else {
                "shared"
            }))
        );
    }

    if request
        .messages
        .iter()
        .rfind(|message| message.role == "user" || message.role == "tool")
        .is_some_and(|message| message.role == "tool")
    {
        return MockModelResponse::from("NAMED-DONE");
    }
    let text = request
        .user_messages
        .iter()
        .rev()
        .find(|text| {
            text.starts_with("MANAGE ") || text.starts_with("PROBE ") || text.starts_with("FIRE ")
        })
        .unwrap();
    let (tool, input) = if let Some(text) = text.strip_prefix("MANAGE ") {
        let value: Value = serde_json::from_str(text).unwrap();
        (
            format!(
                "schedule__reminders__{}",
                value["operation"].as_str().unwrap()
            ),
            value["input"].clone(),
        )
    } else if let Some(text) = text.strip_prefix("PROBE ") {
        ("scope_probe".into(), serde_json::from_str(text).unwrap())
    } else {
        ("effect".into(), json!({}))
    };
    MockModelResponse {
        tool_calls: vec![MockModelToolCall {
            name: tool,
            input: Some(input),
            id: Some(format!("named-call-{}", request.user_message_count)),
        }],
        ..Default::default()
    }
}
fn create(scope: &str, label: &str) -> Value {
    json!({"scope":scope,"name":label,"expression":{"type":"cron","cron":"*/5 * * * *"},"payload":{"note":label,"mode":"effect"}})
}
fn requests(result: &adam_client::types::MessageResult) -> String {
    assert_eq!(
        result.input_requests.len(),
        1,
        "one real selected-scope approval"
    );
    result.input_requests[0].request_id.clone()
}
fn writes(service: &Service) -> usize {
    service
        .requests()
        .iter()
        .filter(|request| request.path.contains("/v1/schedules") && request.method != "GET")
        .count()
}
fn output(result: &adam_client::types::MessageResult) -> Value {
    serde_json::to_value(&result.events)
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|event| event["type"] == "action.result")
        .expect("actual native tool result")["data"]["result"]["output"]
        .clone()
}
fn record(service: &Service, label: &str) -> Record {
    service
        .records()
        .into_iter()
        .find(|record| record.name.starts_with(&format!("{label}--")))
        .unwrap()
}
fn occurrence(record: &Record) -> Value {
    json!({"source":"dynamic","name":record.name,"namespace":record.namespace,"scheduleId":record.wire["scheduleId"],"payload":record.wire["payload"]})
}
fn settled<'a>(host: &'a Fixture, service: &'a Service, record: &'a Record) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let count = host.control.dispatched.lock().unwrap().len();
        let queue = service.enqueue("iad1", occurrence(record));
        assert!(host.poll("iad1").await.unwrap());
        assert!(service.acked(&queue));
        let ids = host.control.wait_dispatched(count + 1).await;
        host.settled(ids.last().unwrap()).await;
    })
}
fn policies<'a>(
    host: &'a Fixture,
    service: &'a Service,
) -> BoxFuture<'a, (String, Record, Record, Record, Record)> {
    Box::pin(async move {
        let (session, waiting) = host
            .begin("MANAGE", "create", create("personal", "personal-one"))
            .await;
        let id = session.session_id().to_string();
        let request = requests(&waiting);
        let before = writes(service);
        for caller in [Some("bob"), None] {
            host.refused_answer_as(&id, &request, caller).await;
            assert_eq!(
                writes(service),
                before,
                "selected requester default and outer auth gate forbid wrong/anonymous responder"
            );
        }
        host.answer_as(&id, &request, Some("alice")).await.unwrap();
        let personal = record(service, "personal-one");
        assert_eq!(
            personal.wire["payload"]["eve"]["collection"],
            "reminders/personal"
        );
        assert_eq!(
            personal.wire["payload"]["payload"]["payload"]["preparedScope"],
            "personal"
        );
        let automatic = host
            .followup(&id, "MANAGE", "create", create("personal", "personal-two"))
            .await;
        assert!(automatic.input_requests.is_empty());
        record(service, "personal-two");
        let waiting = host
            .followup(&id, "MANAGE", "create", create("channel", "channel-one"))
            .await;
        let request = requests(&waiting);
        let before = writes(service);
        host.refused_answer_as(&id, &request, Some("alice")).await;
        assert_eq!(
            writes(service),
            before,
            "channel override requires Bob despite personal once consent"
        );
        host.answer_as(&id, &request, Some("bob")).await.unwrap();
        let channel = record(service, "channel-one");
        assert_ne!(
            channel.namespace, personal.namespace,
            "equal resolver values still isolate child namespaces"
        );
        assert_eq!(
            channel.wire["payload"]["eve"]["collection"],
            "reminders/channel"
        );
        assert_eq!(
            channel.wire["payload"]["payload"]["principal"]["principalId"],
            "alice"
        );
        let inherited = host.manage("create", create("shared", "shared-one")).await;
        assert!(inherited.input_requests.is_empty());
        let shared = record(service, "shared-one");
        assert_eq!(
            shared.wire["payload"]["eve"]["collection"],
            "prior-reminders"
        );
        assert!(
            shared.wire["payload"]["payload"]["payload"]
                .get("preparedScope")
                .is_none()
        );
        assert_eq!(
            shared.wire["payload"]["payload"]["payload"]["preparedRevision"],
            0
        );
        host.manage("create", create("nullfree", "null-existing"))
            .await;
        let nullfree = record(service, "null-existing");
        let policy_calls = host
            .control
            .named
            .as_ref()
            .unwrap()
            .calls
            .lock()
            .unwrap()
            .clone();
        assert!(policy_calls.iter().any(|call| call["phase"] == "approval"
            && call["scope"] == "personal"
            && call["value"].to_string().contains("preparedScope")));
        assert!(policy_calls.iter().any(|call| call["phase"] == "response"
            && call["value"]["responder"]["principalId"] == "bob"));
        (id, personal, channel, shared, nullfree)
    })
}
fn guards<'a>(
    host: &'a Fixture,
    service: &'a Service,
    personal: &'a Record,
    channel: &'a Record,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let named = host.control.named.as_ref().unwrap();
        for scope in ["personal", "channel"] {
            for operation in ScheduleOperation::ALL {
                named
                    .denied
                    .lock()
                    .unwrap()
                    .insert((scope.into(), operation));
                let before = service.requests().len();
                let (_, result) = host
                    .begin(
                        "PROBE",
                        operation.as_str(),
                        create(scope, "denied-operation"),
                    )
                    .await;
                assert!(result.input_requests.is_empty());
                assert_eq!(
                    service.requests().len(),
                    before,
                    "every code-client operation checks its selected scope before provider access"
                );
                named
                    .denied
                    .lock()
                    .unwrap()
                    .remove(&(scope.into(), operation));
            }
        }
        let (_, wrong) = host
            .begin(
                "PROBE",
                "get",
                json!({"scope":"channel","name":personal.name}),
            )
            .await;
        assert_eq!(output(&wrong), Value::Null);
        for (scope, record) in [("personal", personal), ("channel", channel)] {
            let (_, result) = host.begin("PROBE", "list", json!({"scope":scope})).await;
            let list = output(&result);
            assert!(
                list["data"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|item| item["scheduleId"] == record.wire["scheduleId"])
            );
            assert!(list.to_string().contains(record.name.as_str()));
        }
        for scope in [Some("unknown"), Some("constructor"), Some("toString"), None] {
            let before = service.requests().len();
            let mut input = json!({"name":personal.name});
            if let Some(scope) = scope {
                input["scope"] = json!(scope);
            }
            let (_, result) = host.begin("PROBE", "get", input).await;
            assert!(
                serde_json::to_value(result.events)
                    .unwrap()
                    .to_string()
                    .contains("isError")
            );
            assert_eq!(service.requests().len(), before);
        }
        let before = service.requests().len();
        host.begin(
            "PROBE",
            "get",
            json!({"scope":"personal","name":personal.name,"reference":"lookalike"}),
        )
        .await;
        assert_eq!(service.requests().len(), before);
        let (_, actual) = host
            .begin(
                "PROBE",
                "get",
                json!({"scope":"personal","name":personal.name,"reference":"mutated"}),
            )
            .await;
        assert_eq!(output(&actual)["scheduleId"], personal.wire["scheduleId"]);
    })
}
fn changed_approvals<'a>(host: &'a Fixture, service: &'a Service) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let named = host.control.named.as_ref().unwrap();
        for mode in 0..3 {
            let scope = if mode == 2 { "channel" } else { "personal" };
            let label = format!("changed-{mode}");
            let (session, pending) = host.begin("MANAGE", "create", create(scope, &label)).await;
            let request = requests(&pending);
            let before = writes(service);
            if mode == 0 {
                named.revision.store(1, Ordering::SeqCst);
            } else if mode == 1 {
                named.scope_epoch.store(1, Ordering::SeqCst);
            } else {
                named
                    .denied
                    .lock()
                    .unwrap()
                    .insert((scope.into(), ScheduleOperation::Create));
            }
            let _ = host
                .answer_as(
                    session.session_id(),
                    &request,
                    Some(if mode == 2 { "bob" } else { "alice" }),
                )
                .await;
            assert_eq!(
                writes(service),
                before,
                "changed preparation/current resolver/denied scope never reuses another approved snapshot"
            );
            assert!(
                !service
                    .records()
                    .iter()
                    .any(|record| record.name.starts_with(&label))
            );
            named.revision.store(0, Ordering::SeqCst);
            named.scope_epoch.store(0, Ordering::SeqCst);
            named.denied.lock().unwrap().clear();
        }
    })
}
fn response_defaults<'a>(
    host: &'a Fixture,
    service: &'a Service,
    personal: &'a Record,
    nullfree: &'a Record,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let (session, pending) = host
            .begin(
                "MANAGE",
                "disable",
                json!({"scope":"personal","name":personal.name}),
            )
            .await;
        host.answer_as(
            session.session_id(),
            &requests(&pending),
            Some("alice-subject"),
        )
        .await
        .unwrap();
        assert_eq!(
            service.record(&personal.namespace, &personal.name).wire["state"],
            "inactive",
            "named framework requester match ignores subject"
        );
        let (anonymous, pending) = host
            .begin_as(
                "anonymous",
                "MANAGE",
                "disable",
                json!({"scope":"nullfree","name":nullfree.name}),
            )
            .await;
        let request = requests(&pending);
        // The step publishes the request, which resolves the turn, before it commits the
        // checkpoint that holds the batch, so the checkpoint can trail the turn result briefly.
        // A bounded wall-clock wait in the test, not workflow-body time.
        #[allow(clippy::disallowed_methods)]
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        #[allow(clippy::disallowed_methods)]
        let batch = loop {
            let steps = host
                .database
                .list_steps(anonymous.session_id())
                .await
                .unwrap();
            let found = steps
                .into_iter()
                .filter_map(|step| step.output)
                .filter_map(|output| {
                    serde_json::from_value::<
                        adam_session::session::turn_step_types::DurableStepResult,
                    >(output)
                    .ok()
                })
                .flat_map(|result| {
                    adam_harness::pending_input_batches::get_pending_input_batches(
                        result.fields.session_state.session().state.as_ref(),
                    )
                })
                .find(|batch| batch.request_ids().any(|id| id == request));
            match found {
                Some(batch) => break batch,
                None if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                }
                None => panic!("actual checkpoint contains anonymous pending batch"),
            }
        };
        assert!(batch.requester.is_none());
        assert!(
            batch.requires_response_auth(&request),
            "one named response override enables the existing shared outer auth gate"
        );
        let before = writes(service);
        host.refused_answer_as(anonymous.session_id(), &request, None)
            .await;
        assert_eq!(
            writes(service),
            before,
            "a null requester is not anonymous gated permission"
        );
        host.answer_as(anonymous.session_id(), &request, Some("bob"))
            .await
            .unwrap();
        assert_eq!(
            service.record(&nullfree.namespace, &nullfree.name).wire["state"],
            "inactive"
        );
        assert_eq!(
            service.record(&nullfree.namespace, &nullfree.name).wire["payload"],
            nullfree.wire["payload"],
            "anonymous disable never invents or rewrites creator"
        );
    })
}
pub fn run() -> BoxFuture<'static, ()> {
    Box::pin(async {
        let diagnostics = std::env::var_os("ADAM_SCHEDULE_COLLECTIONS_DIAGNOSTIC_OUTPUT");
        let mut builder = tempfile::Builder::new();
        builder.prefix("native-named-schedules-");
        let mut directory = match &diagnostics {
            Some(root) => builder.tempdir_in(root),
            None => builder.tempdir(),
        }
        .unwrap();
        if diagnostics.is_some() {
            directory.disable_cleanup(true);
            eprintln!(
                "native_named_schedules_SQLite_diagnostics={}",
                directory.path().display()
            );
        }
        let path = directory.path().join("sessions.sqlite");
        let service = Service::start().await;
        let named = Arc::new(NamedControl::default());
        let control = Arc::new(Control {
            named: Some(named.clone()),
            ..Control::default()
        });
        let mut fixture = Some(Fixture::open(&path, &service, control.clone()).await);
        let result = AssertUnwindSafe(async {
            let host = fixture.as_ref().unwrap();
            let (consent_id, personal, channel, shared, nullfree) = policies(host, &service).await;
            guards(host, &service, &personal, &channel).await;
            changed_approvals(host, &service).await;
            response_defaults(host, &service, &personal, &nullfree).await;
            for record in [&personal, &channel, &shared] {
                settled(host, &service, record).await;
            }
            for (collection, selected) in [
                ("reminders/personal", "personal"),
                ("reminders/channel", "channel"),
                ("prior-reminders", "inherited"),
            ] {
                assert!(
                    named
                        .calls
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|call| call["phase"] == "run"
                            && call["collection"] == collection
                            && call["scope"] == selected)
                );
            }
            let auth = control.auth_calls.lock().unwrap().len();
            let before = control.runs.lock().unwrap().len();
            control.set_auth(super::model::AuthDecision::Denied);
            let queue = service.enqueue("iad1", occurrence(&channel));
            assert!(host.poll("iad1").await.unwrap());
            assert!(service.acked(&queue));
            assert_eq!(control.runs.lock().unwrap().len(), before);
            assert_eq!(control.auth_calls.lock().unwrap().len(), auth + 1);
            control.set_auth(super::model::AuthDecision::Attributes);
            let (cold, pending) = host
                .begin("MANAGE", "create", create("personal", "cold-approved"))
                .await;
            let cold_id = cold.session_id().to_string();
            let request = requests(&pending);
            drop(cold);
            fixture.take().unwrap().close().await;
            fixture = Some(Fixture::open(&path, &service, control.clone()).await);
            let host = fixture.as_ref().unwrap();
            host.answer_as(&cold_id, &request, Some("alice"))
                .await
                .unwrap();
            record(&service, "cold-approved");
            let repeat = host
                .followup(
                    &consent_id,
                    "MANAGE",
                    "create",
                    create("personal", "personal-after-cold"),
                )
                .await;
            assert!(repeat.input_requests.is_empty());
            record(&service, "personal-after-cold");
            // Explicit ID retains the old service namespace while a renamed declaration loads
            // current callback policy; removal must never retarget stale channel work.
            named.rename_shared.store(true, Ordering::SeqCst);
            named.remove_channel.store(true, Ordering::SeqCst);
            fixture.take().unwrap().close().await;
            fixture = Some(Fixture::open(&path, &service, control.clone()).await);
            let host = fixture.as_ref().unwrap();
            let (_, same) = host
                .begin(
                    "PROBE",
                    "get",
                    json!({"scope":"renamed","name":shared.name}),
                )
                .await;
            assert_eq!(output(&same)["scheduleId"], shared.wire["scheduleId"]);
            settled(host, &service, &shared).await;
            assert!(
                named
                    .calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|call| call["phase"] == "run"
                        && call["scope"] == "renamed"
                        && call["collection"] == "prior-reminders")
            );
            let runs = control.runs.lock().unwrap().len();
            let queue = service.enqueue("iad1", occurrence(&channel));
            assert!(host.poll("iad1").await.unwrap());
            assert!(service.acked(&queue));
            assert_eq!(control.runs.lock().unwrap().len(), runs);
            assert!(
                named
                    .calls
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|call| call["mount"] == "mounted-live-scope")
            );
        })
        .catch_unwind()
        .await;
        if let Some(host) = fixture.take() {
            host.close().await;
        }
        service.close().await;
        if let Err(panic) = result {
            eprintln!(
                "native_named_schedules_SQLite_diagnostics={}",
                directory.keep().display()
            );
            std::panic::resume_unwind(panic);
        }
    })
}
