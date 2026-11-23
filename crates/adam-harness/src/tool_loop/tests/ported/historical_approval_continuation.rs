//! Eve #3564 / e110eb2: durable partial answers must not become runnable work.
//! Actual harness execution creates every pending request; old completed-turn checkpoint
//! shape is then loaded explicitly, since current approval producers retain their turn.

use super::*;
use crate::pending_input_batches::get_pending_input_batches;
use adam_protocol::{InputRequest, SessionAuthContext};
use std::collections::VecDeque;

mod approval_resource_origin;
mod authorization;
mod batches;
mod clear;
mod ordinary;
mod questions;
mod response_lifecycle;
mod runtime;
mod scenarios;
mod scheduling;
mod settlements;

struct Fixture {
    harness: ToolLoopHarness,
    model: StdArc<ScriptedModel>,
    script: StdArc<PlMutex<VecDeque<Vec<ModelStreamPart>>>>,
    executions: StdArc<PlMutex<Vec<String>>>,
    authorizations: StdArc<PlMutex<Vec<(String, String)>>>,
    collector: StdArc<EventCollector>,
    session: HarnessSession,
    next_call: usize,
}

fn actor(id: &str) -> SessionAuthContext {
    serde_json::from_value(json!({
        "attributes":{}, "authenticator":"fixture", "issuer":"fixture",
        "principalId":id, "principalType":"user"
    }))
    .unwrap()
}

fn tool(
    name: &str,
    executions: &StdArc<PlMutex<Vec<String>>>,
    authorizations: &StdArc<PlMutex<Vec<(String, String)>>>,
    authorized: bool,
) -> HarnessToolDefinition {
    let mut tool = HarnessToolDefinition::new(
        name,
        name,
        object(json!({
            "type":"object", "properties":{"n":{"type":"number"}}, "required":["n"]
        })),
    );
    if name.starts_with("gate") {
        tool.approval = Some(if authorized {
            let authorizations = authorizations.clone();
            Approval::Configured {
                request: Approval::always().request_policy().clone(),
                response: Some(Arc::new(move |ctx| {
                    authorizations
                        .lock()
                        .push((ctx.responder.principal_id.clone(), ctx.session.turn.id));
                    Box::pin(async move {
                        Ok(if ctx.responder.principal_id == "allowed" {
                            adam_definitions::approval::ApprovalResponseDecision::Allowed
                        } else {
                            adam_definitions::approval::ApprovalResponseDecision::Rejected {
                                reason: "Wrong responder".into(),
                            }
                        })
                    })
                })),
            }
        } else {
            Approval::always()
        });
    }
    let executions = executions.clone();
    let name = name.to_string();
    tool.execute = Some(HarnessToolDefinition::execute_fn(move |_, _| {
        let executions = executions.clone();
        let name = name.clone();
        async move {
            executions.lock().push(name.clone());
            if name == "fail" {
                return Err(adam_definitions::tool::ToolError::message(
                    "Recoverable tool failure",
                ));
            }
            Ok(ToolOutcome::Value(
                json!({"marker":format!("{name}-RESULT")}),
            ))
        }
    }));
    tool
}

impl Fixture {
    fn new(name: &str, authorized: bool) -> Self {
        let script = StdArc::new(PlMutex::new(VecDeque::new()));
        let responses = script.clone();
        let model = ScriptedModel::new(move |_, _| {
            responses
                .lock()
                .pop_front()
                .ok_or_else(|| ModelError::other("Unexpected extra model call"))
        });
        let executions = StdArc::new(PlMutex::new(Vec::new()));
        let authorizations = StdArc::new(PlMutex::new(Vec::new()));
        let mut tools: Vec<_> = ["gateA", "gateB", "read", "write", "fail"]
            .iter()
            .map(|name| tool(name, &executions, &authorizations, authorized))
            .collect();
        tools.push(question_tool());
        tools.extend(runtime::tools());
        let collector = EventCollector::new();
        let mut config = request_input_config(RunMode::Conversation, tools, &model, &collector);
        // These cases intentionally join new work into a wait owned by an earlier call.
        config.approval_wait_message_policy = crate::types::ApprovalWaitMessagePolicy::Join;
        let harness = ToolLoopHarness::new(config);
        let mut session = test_session();
        session.session_id = name.into();
        session.continuation_token = name.into();
        Self {
            harness,
            model,
            script,
            executions,
            authorizations,
            collector,
            session,
            next_call: 0,
        }
    }

    fn calls(&mut self, names: &[&str]) {
        let calls: Vec<_> = names.iter().map(|name| (*name, if *name == "ask_question" {
            json!({"prompt":"Choose a color","options":[{"id":"red","label":"Red"},{"id":"blue","label":"Blue"}]})
        } else {json!({"n":1})})).collect();
        self.calls_with_input(calls);
    }

    fn calls_with_input(&mut self, calls: Vec<(&str, JsonValue)>) {
        let mut parts: Vec<_> = calls
            .into_iter()
            .enumerate()
            .map(|(index, (name, input))| {
                tool_call(&format!("call-{}-{index}", self.next_call), name, input)
            })
            .collect();
        parts.push(finish(FinishReason::ToolCalls, usage(1, 1)));
        self.script.lock().push_back(parts);
        self.next_call += 1;
    }

    fn answer(&mut self, text: &str) {
        let mut parts = text_parts(text);
        parts.push(finish(FinishReason::Stop, usage(1, 1)));
        self.script.lock().push_back(parts);
        self.next_call += 1;
    }

    fn pending(&self) -> Vec<InputRequest> {
        get_pending_input_batches(self.session.state.as_ref())
            .into_iter()
            .flat_map(|batch| batch.requests)
            .collect()
    }

    fn response(&self, tool: &str, option: &str) -> StepInput {
        let request = self
            .pending()
            .into_iter()
            .find(|r| r.action.tool_name == tool)
            .unwrap_or_else(|| panic!("Missing pending {tool}"));
        StepInput {
            input_responses: Some(vec![InputResponse {
                request_id: request.request_id,
                option_id: Some(option.into()),
                text: None,
            }]),
            ..Default::default()
        }
    }

    async fn step(&mut self, input: Option<StepInput>) -> StepResult {
        self.step_as(input, None).await
    }

    async fn step_as(
        &mut self,
        input: Option<StepInput>,
        responder: Option<SessionAuthContext>,
    ) -> StepResult {
        let emission = get_harness_emission_state(self.session.state.as_ref());
        let session_id = self.session.session_id.clone();
        let ctx = context_with(|ctx| {
            ctx.set(&adam_context::keys::AUTH_KEY, responder.clone());
            ctx.set(&adam_context::keys::SESSION_ID_KEY, session_id.clone());
            ctx.set(
                &crate::background_tools::BACKGROUND_TOOL_EXECUTOR_KEY,
                Arc::new(runtime::AdmissionExecutor(self.executions.clone()))
                    as Arc<dyn crate::background_tools::BackgroundToolExecutor>,
            );
            ctx.set(
                &adam_context::keys::SESSION_KEY,
                adam_context::keys::Session {
                    auth: adam_protocol::SessionAuth {
                        current: responder,
                        initiator: None,
                    },
                    parent: None,
                    session_id,
                    turn: adam_protocol::SessionTurn {
                        id: active_turn_id(&emission),
                        sequence: emission.sequence,
                    },
                },
            );
        });
        let mut result =
            adam_context::scoped(ctx, self.harness.run_step(self.session.clone(), input))
                .await
                .unwrap();
        if result.next.is_park() {
            result.session = legacy_completed_approval_snapshot(result.session);
        }
        // Recover from the public durable encoding at every boundary, not an in-memory alias.
        self.session =
            serde_json::from_value(serde_json::to_value(&result.session).unwrap()).unwrap();
        result
    }

    async fn drive(&mut self, input: Option<StepInput>) -> StepResult {
        Box::pin(self.drive_as(input, None)).await
    }

    async fn drive_as(
        &mut self,
        input: Option<StepInput>,
        responder: Option<SessionAuthContext>,
    ) -> StepResult {
        let mut result = Box::pin(self.step_as(input, responder)).await;
        for _ in 0..10 {
            if !result.next.is_continue() {
                return result;
            }
            result = Box::pin(self.step(None)).await;
        }
        panic!("Continuation did not settle within ten steps");
    }

    async fn gate(&mut self, names: &[&str]) {
        self.calls(names);
        let result = self.drive(Some(user_input("Prepare changes"))).await;
        assert!(result.next.is_park());
        assert!(self.executions.lock().is_empty());
        assert_eq!(self.pending().len(), names.len());
    }
}

fn assert_answer(result: &StepResult, text: &str) {
    assert_eq!(
        result.settled_turn.as_ref().map(|t| t.output.clone()),
        Some(json!(text))
    );
    assert!(result.next.is_park());
}
