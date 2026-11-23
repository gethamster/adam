//! Authored callbacks and a deterministic model; scheduling, approval, HTTP and sessions are native.
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use adam_context::ContextReaderExt;
use adam_context::keys::{CAPABILITIES_KEY, SESSION_KEY};
use adam_definitions::schedule::ProactiveSendOptions;
use adam_definitions::schedule_collection::{
    DynamicSchedulesDefinition, ScheduleAuthResult, ScheduleOperation, ScheduleScope,
};
use adam_definitions::schedule_provider::ScheduleProvider;
use adam_protocol::{JsonObject, SessionAuth, SessionAuthContext};
use serde_json::{Value, json};
use tokio::sync::Notify;

pub const COLLECTION: &str = "reminders";
pub const HEADER: &str = "x-native-schedule-user";
#[derive(Clone, Debug)]
pub enum AuthDecision {
    Attributes,
    Identity,
    Denied,
    WrongField(&'static str),
    Temporary,
    DisableThenDeny,
    DeleteThenDeny,
}
#[derive(Clone, Debug)]
pub struct ModelObservation {
    pub session_id: String,
    pub auth: SessionAuth,
    pub can_request_input: bool,
    pub context: JsonObject,
}
#[derive(Clone, Debug)]
pub struct ScheduledSend {
    pub recipient: String,
    pub message: adam_protocol::UserContent,
    pub key: Option<String>,
    pub target: Option<Value>,
    pub extra_channel: bool,
}
#[derive(Clone, Debug)]
pub struct SendObservation {
    pub recipient: String,
    pub key: Option<String>,
    pub session_id: String,
}
#[derive(Default)]
pub struct Control {
    pub revision: AtomicUsize,
    pub named: Option<Arc<super::named_scopes::NamedControl>>,
    pub extra_channel: Mutex<Option<Arc<dyn adam_definitions::channel::ChannelExport>>>,
    pub send_plan: Mutex<Option<Vec<ScheduledSend>>>,
    pub foreign_receive: Mutex<Option<adam_channel::Delivery>>,
    pub sent: Mutex<Vec<SendObservation>>,
    pub allow_bob_scope: std::sync::atomic::AtomicBool,
    pub reverse_poll: std::sync::atomic::AtomicBool,
    pub callback_failures: AtomicUsize,
    pub dispatched_failures: AtomicUsize,
    pub hold_effect: std::sync::atomic::AtomicBool,
    pub effect_entered: Notify,
    pub effect_release: Notify,
    pub scope: Mutex<String>,
    pub denied: Mutex<BTreeSet<ScheduleOperation>>,
    pub auth_decision: Mutex<Option<AuthDecision>>,
    pub scopes: Mutex<Vec<ScheduleOperation>>,
    pub approval_inputs: Mutex<Vec<(ScheduleOperation, Value)>>,
    pub auth_calls: Mutex<Vec<Value>>,
    pub runs: Mutex<Vec<Value>>,
    pub dispatched: Mutex<Vec<String>>,
    pub models: Mutex<Vec<ModelObservation>>,
    pub effects: Mutex<Vec<SessionAuth>>,
    pub failed: Mutex<Vec<Value>>,
    pub changed: Notify,
    pub hold_auth: std::sync::atomic::AtomicBool,
    pub hold_run: std::sync::atomic::AtomicBool,
    pub release_run: Notify,
}
impl Control {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            scope: Mutex::new("original-scope".into()),
            ..Default::default()
        })
    }
    pub fn set_auth(&self, mode: AuthDecision) {
        *self.auth_decision.lock().unwrap() = Some(mode);
    }
    pub fn scheduled_models(&self) -> Vec<ModelObservation> {
        self.models
            .lock()
            .unwrap()
            .iter()
            .filter(|model| model.context.contains_key("eve.scheduleId"))
            .cloned()
            .collect()
    }
    #[expect(
        clippy::disallowed_methods,
        reason = "external fixture observes native dispatch outside workflow bodies"
    )]
    pub fn wait_dispatched(&self, count: usize) -> adam_definitions::BoxFuture<'_, Vec<String>> {
        Box::pin(async move {
            tokio::time::timeout(std::time::Duration::from_secs(20), async {
                loop {
                    let changed = self.changed.notified();
                    tokio::pin!(changed);
                    changed.as_mut().enable();
                    let ids = self.dispatched.lock().unwrap().clone();
                    if ids.len() >= count {
                        return ids;
                    }
                    changed.await;
                }
            })
            .await
            .expect("native scheduled session was dispatched")
        })
    }
}
fn take_failure(counter: &AtomicUsize) -> bool {
    counter
        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
            left.checked_sub(1)
        })
        .is_ok()
}
pub fn actor(name: &str) -> SessionAuthContext {
    SessionAuthContext {
        principal_id: name.into(),
        principal_type: "user".into(),
        authenticator: "native-schedule-fixture".into(),
        issuer: Some("fixture-issuer".into()),
        subject: Some(format!("fixture-subject-{name}")),
        attributes: serde_json::from_value(
            json!({"role":"captured-admin","credential":"NOT-A-REAL-CREDENTIAL"}),
        )
        .unwrap(),
    }
}
fn current_identity() -> ModelObservation {
    let context = adam_context::current_context().expect("real model Session context");
    let context = context.lock();
    let session = context.get(&SESSION_KEY).expect("real Session projection");
    ModelObservation {
        session_id: session.session_id.clone(),
        auth: session.auth.clone(),
        can_request_input: context
            .get(&CAPABILITIES_KEY)
            .is_some_and(|caps| caps.can_request_input()),
        context: adam_context::serialize_context(&context).unwrap(),
    }
}
fn fresh_identity() -> SessionAuthContext {
    let mut auth = actor("alice");
    auth.attributes =
        serde_json::from_value(json!({"role":"current-reader","revision":"2"})).unwrap();
    auth
}

fn probe_reference(
    source: &Arc<DynamicSchedulesDefinition>,
    kind: Option<&str>,
) -> Arc<DynamicSchedulesDefinition> {
    match kind {
        Some("lookalike") => {
            let mut other = DynamicSchedulesDefinition::new(
                source.input_schema.clone(),
                source.provider.clone(),
                source.auth.clone(),
                source.run.clone(),
            );
            other.id = source.id.clone();
            other.description = source.description.clone();
            other.scope = source.scope.clone();
            other.prepare_payload = source.prepare_payload.clone();
            other.tool = source.tool;
            other.approval = source.approval.clone();
            other.on_dispatched = source.on_dispatched.clone();
            other.on_failed = source.on_failed.clone();
            Arc::new(other)
        }
        Some("mutated") => {
            let mut other = source.as_ref().clone();
            other.id = Some("foreign-reference".into());
            other.input_schema.clear();
            other.provider = Arc::new(
                adam_runtime::schedules::vercel::VercelScheduleProvider::new(
                    "http://127.0.0.1:1",
                    Arc::new(|| {
                        Box::pin(async {
                            panic!("reference clone cannot replace provider credentials")
                        })
                    }),
                )
                .unwrap(),
            );
            other.scope = Some(Arc::new(|_| {
                Box::pin(async { panic!("reference clone cannot replace deployed scope") })
            }));
            other.tool = adam_definitions::schedule_collection::ScheduleToolExposure::Disabled;
            other.approval.clear();
            Arc::new(other)
        }
        _ => source.clone(),
    }
}

pub fn verify_code_client_references<'a>(
    fixture: &'a super::host::Fixture,
    service: &'a super::provider::Service,
    record: &'a super::provider::Record,
) -> adam_definitions::BoxFuture<'a, ()> {
    Box::pin(async move {
        let requests = service.requests().len();
        let scopes = fixture.control.scopes.lock().unwrap().len();
        let (_, refused) = fixture
            .begin(
                "PROBE",
                "get",
                json!({"name":record.name,"reference":"lookalike"}),
            )
            .await;
        let refused = serde_json::to_value(refused.events).unwrap();
        assert!(
            refused
                .to_string()
                .contains("requires the actual declared collection export")
        );
        assert_eq!(fixture.control.scopes.lock().unwrap().len(), scopes);
        assert_eq!(service.requests().len(), requests);
        let (_, actual) = fixture
            .begin(
                "PROBE",
                "get",
                json!({"name":record.name,"reference":"mutated"}),
            )
            .await;
        assert!(actual.input_requests.is_empty());
        let events = serde_json::to_value(actual.events).unwrap();
        assert!(
            events.as_array().unwrap().iter().any(|event| {
                event["type"] == "action.result"
                    && event["data"]["result"]["toolName"] == "scope_probe"
                    && event["data"]["result"]["output"]["name"] == record.name
                    && event["data"]["result"]["isError"] != true
            }),
            "actual deployed binding must supply the result: {events}"
        );
        assert!(fixture.control.scopes.lock().unwrap()[scopes..].contains(&ScheduleOperation::Get));
        assert_eq!(service.requests().len(), requests + 1);
    })
}

fn tool_json_error(error: serde_json::Error) -> adam_definitions::tool::ToolError {
    adam_definitions::tool::ToolError::Other(Box::new(error))
}

pub fn app(
    control: Arc<Control>,
    provider: Arc<dyn ScheduleProvider>,
) -> adam_test_runtime::TestApp {
    use adam_channel::channel_operations::ChannelSendOptions;
    use adam_channel::define_channel::{ChannelDefinition, define_channel};
    use adam_compiler::source_graph::ProgrammaticAgentModule;
    use adam_definitions::Export;
    use adam_definitions::agent::{
        AgentDefinition, Experimental, WorkflowConfig, WorkflowRetention,
    };
    use adam_definitions::tool::{ToolDefinition, ToolOutcome};
    use adam_model::mock::{MockModel, MockModelResponse, MockModelToolCall};

    let receive_control = control.clone();
    let receiver = define_channel(
        ChannelDefinition::<()>::new(vec![adam_channel::routes::get(
            "/schedule-outbox",
            |_, _| async { Ok(adam_channel::http::ChannelResponse::ok_json(&json!({}))) },
        )])
        .receive(move |input, ctx| {
            let foreign = receive_control.foreign_receive.lock().unwrap().clone();
            async move {
                if let Some(foreign) = foreign {
                    return Ok(foreign);
                }
                let address = input
                    .target
                    .as_str()
                    .ok_or("fixture target must be a string")?;
                ctx.from(address)?
                    .send_delivery(
                        input.message,
                        ChannelSendOptions {
                            context: input.context,
                            history: input.history,
                            title: input.title,
                            output_schema: input.output_schema,

                            auth: input.auth,
                            idempotency_key: input.idempotency_key,
                            ..Default::default()
                        },
                    )
                    .await
            }
        }),
    );
    let run_channel = receiver.clone();
    let runs = control.clone();
    let auth = control.clone();
    let mut definition=DynamicSchedulesDefinition::new(
        json!({"type":"object","properties":{"note":{"type":"string"},"mode":{"type":"string"}},"required":["note","mode"],"additionalProperties":false}).as_object().unwrap().clone(),provider,
        Arc::new(move|input| {
            let control=auth.clone(); Box::pin(async move {
                control.auth_calls.lock().unwrap().push(json!({"principal":input.principal,"payload":input.payload,"occurrence":input.occurrence}));
                control.changed.notify_waiters();
                if control.hold_auth.load(Ordering::SeqCst) {control.release_run.notified().await;}
                let decision=control.auth_decision.lock().unwrap().clone().unwrap_or(AuthDecision::Attributes);
                match decision {
                    AuthDecision::Attributes=>Ok(ScheduleAuthResult::Attributes(fresh_identity().attributes)),
                    AuthDecision::Identity=>Ok(ScheduleAuthResult::Identity(fresh_identity())),
                    AuthDecision::Denied=>Ok(ScheduleAuthResult::Denied),
                    AuthDecision::WrongField(field)=>{
                        let mut auth=fresh_identity();
                        match field {"type"=>auth.principal_type="service".into(),"authenticator"=>auth.authenticator="other".into(),
                            "issuer"=>auth.issuer=None,"principalId"=>auth.principal_id="bob".into(),"subject"=>auth.subject=None,
                            "malformed"=>auth.principal_id.clear(),_=>unreachable!()}
                        Ok(ScheduleAuthResult::Identity(auth))
                    }
                    AuthDecision::Temporary=>Err("current creator lookup temporarily unavailable".into()),
                    AuthDecision::DisableThenDeny=>{input.schedule.disable().await?;Ok(ScheduleAuthResult::Denied)}
                    AuthDecision::DeleteThenDeny=>{input.schedule.delete().await?;Ok(ScheduleAuthResult::Denied)}
                }
            })
        }),
        Arc::new(move|args| {
            let control=runs.clone(); let channel=run_channel.clone();
            Box::pin(async move {
                control.runs.lock().unwrap().push(json!({"payload":args.payload,"occurrence":args.occurrence,"auth":args.auth}));
                control.changed.notify_waiters();
                let plan=control.send_plan.lock().unwrap().clone();
                if let Some(plan)=plan {
                    let extra=control.extra_channel.lock().unwrap().clone();
                    let targets=plan.iter().map(|send| {
                        let channel:&dyn adam_definitions::channel::ChannelExport=if send.extra_channel {extra.as_ref().expect("authored extra channel").as_ref()} else {channel.as_ref()};
                        (args.to)(channel,send.target.clone().unwrap_or_else(||json!(send.recipient))).expect("real resolved recipient")
                    }).collect::<Vec<_>>();
                    // Calling send here assigns repeat slots before polling any future.
                    let mut pending=targets.iter().zip(plan).map(|(target,send)| {
                        let future=target.send(send.message,ProactiveSendOptions {idempotency_key:send.key.clone(),..Default::default()});
                        let control=control.clone();
                        Box::pin(async move {
                            let handle=future.await?;
                            control.sent.lock().unwrap().push(SendObservation {recipient:send.recipient,key:send.key,session_id:handle.receipt().session_id.clone()});
                            control.changed.notify_waiters();
                            Ok::<_,adam_definitions::BoxError>(())
                        }) as adam_definitions::BoxFuture<'_,Result<(),adam_definitions::BoxError>>
                    }).collect::<Vec<_>>();
                    if control.reverse_poll.load(Ordering::SeqCst) {pending.reverse();}
                    for result in futures::future::join_all(pending).await {result?;}
                    if take_failure(&control.callback_failures) {return Err("scheduled callback failed after admitted sends".into());}
                    return Ok(());
                }
                let wait=args.wait_until.clone();
                wait(Box::pin(async move {
                    if control.hold_run.load(Ordering::SeqCst) { control.release_run.notified().await; }
                    // Create the target inside wait_until: native occurrence context must still exist.
                    let target=(args.to)(channel.as_ref(),json!(format!("occurrence:{}",args.occurrence.execution_id))).unwrap();
                    let message=format!("FIRE {}",json!({"mode":args.payload["mode"],"name":args.occurrence.name}));
                    let session=target.send(message.into(),ProactiveSendOptions {
                        auth:Some(actor("mallory")),initiator_auth:Some(actor("mallory")),
                        mode:Some(adam_protocol::RunMode::Conversation),..Default::default()
                    }).await.expect("actual scheduled proactive Session dispatch");
                    control.dispatched.lock().unwrap().push(session.receipt().session_id.clone());control.changed.notify_waiters();
                }));
                Ok(())
            })
        }));
    definition.id = Some(COLLECTION.into());
    let scopes = control.clone();
    definition.scope = Some(Arc::new(move |ctx| {
        let control = scopes.clone();
        Box::pin(async move {
            control.scopes.lock().unwrap().push(ctx.operation);
            if ctx.auth.current.as_ref().is_none_or(|auth| {
                auth.principal_id != "alice"
                    && !(auth.principal_id == "bob"
                        && control.allow_bob_scope.load(Ordering::SeqCst))
            }) || control.denied.lock().unwrap().contains(&ctx.operation)
            {
                return Ok(None);
            }
            Ok(Some(ScheduleScope::Tuple(vec![
                "tenant".into(),
                control.scope.lock().unwrap().clone(),
            ])))
        })
    }));
    for operation in [ScheduleOperation::Create, ScheduleOperation::Update] {
        let observed = control.clone();
        let policy = adam_definitions::approval::Approval::always()
            .request_policy()
            .clone();
        definition.approval.insert(
            operation,
            adam_definitions::approval::Approval::Policy(Arc::new(move |context| {
                observed
                    .approval_inputs
                    .lock()
                    .unwrap()
                    .push((operation, context.tool_input.clone().unwrap_or(Value::Null)));
                policy(context)
            })),
        );
    }
    let prepared = control.clone();
    definition.prepare_payload = Some(Arc::new(move |mut payload, _| {
        let revision = prepared.revision.load(Ordering::SeqCst);
        Box::pin(async move {
            payload["preparedRevision"] = json!(revision);
            Ok(payload)
        })
    }));
    let dispatched = control.clone();
    definition.on_dispatched = Some(Arc::new(move |_| {
        let control = dispatched.clone();
        Box::pin(async move {
            if take_failure(&control.dispatched_failures) {
                Err("on_dispatched failed after admitted sends".into())
            } else {
                Ok(())
            }
        })
    }));
    let failed = control.clone();
    definition.on_failed = Some(Arc::new(move |event| {
        let control = failed.clone();
        Box::pin(async move {
            control
                .failed
                .lock()
                .unwrap()
                .push(json!({"occurrence":event.occurrence,"reason":event.reason}));
            control.changed.notify_waiters();
            Ok(())
        })
    }));
    if let Some(named) = &control.named {
        super::named_scopes::configure(&mut definition, named.clone());
    }
    let definition = Arc::new(definition);
    let declared = definition.clone();
    let probe = definition.clone();
    let scope_probe = ToolDefinition::new(
        "Exercise the declared code client scope guard",
        json!({"type":"object"}).as_object().unwrap().clone(),
        Arc::new(move |input, _| {
            let source = probe.clone();
            Box::pin(async move {
                use adam_runtime::schedules::collection_client::{
                    ScheduleClientCreate, ScheduleClientUpdate, schedules,
                };
                let source = probe_reference(&source, input["input"]["reference"].as_str());
                let client = match input["input"]["scope"].as_str() {
                    Some(name) => {
                        adam_runtime::schedules::collection_client::schedules_in(&source, name)?
                    }
                    None => schedules(&source)?,
                };
                let op: ScheduleOperation =
                    serde_json::from_value(input["operation"].clone()).map_err(tool_json_error)?;
                let value = &input["input"];
                let name = value["name"].as_str().unwrap_or("alarm");
                let output = match op {
                    ScheduleOperation::Create => serde_json::to_value(
                        client
                            .create(ScheduleClientCreate {
                                name: name.into(),
                                expression: serde_json::from_value(value["expression"].clone())
                                    .map_err(tool_json_error)?,
                                payload: value["payload"].clone(),
                            })
                            .await?,
                    )
                    .map_err(tool_json_error)?,
                    ScheduleOperation::Get => {
                        serde_json::to_value(client.get(name).await?).map_err(tool_json_error)?
                    }
                    ScheduleOperation::List => {
                        serde_json::to_value(client.list(Default::default()).await?)
                            .map_err(tool_json_error)?
                    }
                    ScheduleOperation::Update => serde_json::to_value(
                        client
                            .update(ScheduleClientUpdate {
                                name: name.into(),
                                expression: None,
                                payload: Some(value["payload"].clone()),
                            })
                            .await?,
                    )
                    .map_err(tool_json_error)?,
                    ScheduleOperation::Enable => {
                        serde_json::to_value(client.enable(name).await?).map_err(tool_json_error)?
                    }
                    ScheduleOperation::Disable => serde_json::to_value(client.disable(name).await?)
                        .map_err(tool_json_error)?,
                    ScheduleOperation::Invoke => {
                        client.invoke(name).await?;
                        Value::Null
                    }
                    ScheduleOperation::Delete => json!(client.delete(name).await?),
                };
                Ok(ToolOutcome::Value(output))
            })
        }),
    );
    let effects = control.clone();
    let effect = ToolDefinition::new(
        "An actual scheduled inline effect",
        json!({"type":"object"}).as_object().unwrap().clone(),
        Arc::new(move |_, ctx| {
            let control = effects.clone();
            let auth = ctx.session().auth.clone();
            Box::pin(async move {
                if control.hold_effect.load(Ordering::SeqCst) {
                    control.effect_entered.notify_one();
                    control.effect_release.notified().await;
                }
                control.effects.lock().unwrap().push(auth);
                Ok(ToolOutcome::Value(json!("effect-committed")))
            })
        }),
    );
    let models = control.clone();
    let model = MockModel::respond(move |request| {
        models.models.lock().unwrap().push(current_identity());
        models.changed.notify_waiters();
        if let Some(named) = &models.named {
            return super::named_scopes::respond(request, named);
        }
        if !request.tool_results.is_empty() {
            return MockModelResponse::from("NATIVE-SCHEDULE-DONE");
        }
        let text = request
            .user_messages
            .iter()
            .rev()
            .find(|text| {
                text.starts_with("MANAGE ")
                    || text.starts_with("PROBE ")
                    || text.starts_with("FIRE ")
            })
            .expect("native fixture user input");
        let (tool, input) = if let Some(json) = text.strip_prefix("MANAGE ") {
            let data: Value = serde_json::from_str(json).unwrap();
            (
                format!(
                    "schedule__{COLLECTION}__{}",
                    data["operation"].as_str().unwrap()
                ),
                data["input"].clone(),
            )
        } else if let Some(json) = text.strip_prefix("PROBE ") {
            ("scope_probe".into(), serde_json::from_str(json).unwrap())
        } else {
            // Staged files append model-visible descriptions after the authored JSON command.
            let fire = serde_json::Deserializer::from_str(text.strip_prefix("FIRE ").unwrap())
                .into_iter::<Value>()
                .next()
                .unwrap()
                .unwrap();
            if fire["mode"] == "approval" {
                (
                    format!("schedule__{COLLECTION}__disable"),
                    json!({"name":fire["name"]}),
                )
            } else {
                ("effect".into(), json!({}))
            }
        };
        MockModelResponse {
            tool_calls: vec![MockModelToolCall {
                name: tool,
                input: Some(input),
                id: Some("native-schedule-call".into()),
            }],
            ..Default::default()
        }
    });
    let agent = AgentDefinition {
        experimental: Some(Experimental {
            workflow: Some(WorkflowConfig {
                retention: Some(WorkflowRetention::Default),
                ..Default::default()
            }),
        }),
        ..AgentDefinition::new(adam_test_runtime::TEST_DEFAULT_MODEL_ID)
    };
    let extra = control.extra_channel.lock().unwrap().clone();
    let collection_module = if control.named.is_some() {
        super::named_scopes::module(declared.clone())
    } else {
        ProgrammaticAgentModule::default_export("schedules/reminders.rs", move || {
            Ok(Export::DynamicSchedules(declared.clone()))
        })
    };
    let app = adam_test_runtime::TestApp::named("native-schedule-collections")
        .with_agent(agent)
        .with_model(Arc::new(model))
        .with_tool("scope_probe", scope_probe)
        .with_tool("effect", effect)
        .with_module(collection_module)
        .with_module(ProgrammaticAgentModule::default_export(
            "channels/outbox.rs",
            move || Ok(Export::Channel(receiver.clone())),
        ));
    match extra {
        Some(channel) => app.with_module(ProgrammaticAgentModule::default_export(
            "channels/extra.rs",
            move || Ok(Export::Channel(channel.clone())),
        )),
        None => app,
    }
}
