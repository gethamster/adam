//! A real LanguageModel stream supplies separately observed paid summary Finish receipts.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use adam_context::ContextReaderExt;
use adam_context::keys::{RuntimeModelReference, SESSION_ID_KEY};
use adam_definitions::BoxFuture;
use adam_definitions::agent::{ModelInstance, SessionUsage};
use adam_model::resolve::ModelResolver;
use adam_model::{
    FinishReason, LanguageModel, ModelRequest, ModelStream, ModelStreamPart, ModelUsage,
};
use serde_json::json;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scenario {
    Normal,
    Blank,
    HookError,
    TwoSummaries,
    Limit,
    KnownFault,
    UnknownFault,
    AutoSingle,
    AutoBatch,
    ApprovedRetry,
    MemoryAuto,
    MemoryRetry,
    OpeningBefore,
    OpeningAfter,
    OpeningUnknown,
    HeldTyped,
    HeldStructured,
    HeldCancel,
    HeldCancelFault,
    HeldBackgroundCancel,
}
impl Scenario {
    pub fn name(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Blank => "blank",
            Self::HookError => "hook-error",
            Self::TwoSummaries => "two-summaries",
            Self::Limit => "limit",
            Self::KnownFault => "known-fault",
            Self::UnknownFault => "unknown-fault",
            Self::AutoSingle => "auto-single",
            Self::AutoBatch => "auto-batch",
            Self::ApprovedRetry => "approved-retry",
            Self::MemoryAuto => "memory-auto",
            Self::MemoryRetry => "memory-retry",
            Self::OpeningBefore => "opening-before",
            Self::OpeningAfter => "opening-after",
            Self::OpeningUnknown => "opening-unknown",
            Self::HeldTyped => "held-typed",
            Self::HeldStructured => "held-structured",
            Self::HeldCancel => "held-cancel",
            Self::HeldCancelFault => "held-cancel-fault",
            Self::HeldBackgroundCancel => "held-background-cancel",
        }
    }
    pub fn held_budget(self) -> bool {
        matches!(
            self,
            Self::HeldTyped
                | Self::HeldStructured
                | Self::HeldCancel
                | Self::HeldCancelFault
                | Self::HeldBackgroundCancel
        )
    }
    pub fn automatic(self) -> bool {
        matches!(self, Self::AutoSingle | Self::AutoBatch)
    }
}

#[derive(Clone, Debug)]
pub struct Observation {
    pub scenario: Scenario,
    pub ordinary: usize,
    pub summaries: usize,
    pub effects: usize,
    pub completed_hooks: usize,
    pub later_hooks: usize,
    pub ineligible: usize,
    pub prompts: Vec<Vec<adam_protocol::ModelMessage>>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct MemoryObservation {
    pub phase: &'static str,
    pub id: String,
    pub turn: Option<String>,
    pub sequence: Option<u64>,
    pub scope: adam_definitions::memory::MemoryScope,
    pub slot: String,
    pub principal: Option<String>,
    pub messages: String,
}
#[derive(Default)]
pub struct Model {
    memory: Mutex<BTreeMap<String, Vec<MemoryObservation>>>,
    observations: Mutex<BTreeMap<String, Observation>>,
}
impl Model {
    pub fn memory(&self, id: &str) -> Vec<MemoryObservation> {
        self.memory
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .unwrap_or_default()
    }
    pub fn record_memory(
        &self,
        operation: &adam_definitions::memory::MemoryOperationContext,
        phase: &'static str,
        turn: Option<&adam_definitions::memory::MemoryTurnContext>,
    ) -> usize {
        let mut observations = self.memory.lock().unwrap();
        let records = observations
            .entry(operation.session.session().id.clone())
            .or_default();
        records.push(MemoryObservation {
            phase,
            id: operation.operation_id.clone(),
            turn: turn.map(|turn| turn.id.clone()),
            sequence: turn.map(|turn| turn.sequence),
            scope: operation.scope.clone(),
            slot: operation.slot.clone(),
            principal: operation
                .session
                .session()
                .auth
                .current
                .as_ref()
                .map(|actor| actor.principal_id.clone()),
            messages: serde_json::to_string(&operation.messages).unwrap(),
        });
        records
            .iter()
            .filter(|record| record.phase == phase)
            .map(|record| &record.id)
            .collect::<std::collections::BTreeSet<_>>()
            .len()
    }
    pub fn observation(&self, id: &str) -> Observation {
        self.observations.lock().unwrap()[id].clone()
    }
    pub fn budget_reached(&self, usage: SessionUsage) -> Result<bool, adam_definitions::BoxError> {
        let context =
            adam_context::current_context().ok_or("budget fixture has no Session context")?;
        let id = context
            .lock()
            .get(&SESSION_ID_KEY)
            .cloned()
            .ok_or("budget fixture has no Session ID")?;
        let observations = self.observations.lock().unwrap();
        let observed = observations
            .get(&id)
            .ok_or("nonempty budget window has no paid model observation")?;
        Ok(match observed.scenario {
            Scenario::Limit | Scenario::AutoSingle => {
                usage.window.cost_usd.unwrap_or_default() >= 0.3
            }
            Scenario::AutoBatch => usage.window.cost_usd.unwrap_or_default() >= 0.4,
            Scenario::ApprovedRetry => usage.window.input_tokens >= 10,
            scenario if scenario.held_budget() => usage.window.input_tokens >= 10,
            _ => false,
        })
    }
    pub fn effect(&self, id: &str) {
        self.observations
            .lock()
            .unwrap()
            .get_mut(id)
            .unwrap()
            .effects += 1;
    }
    pub fn hook(&self, id: &str, later: bool, ineligible: bool) {
        let mut state = self.observations.lock().unwrap();
        let entry = state.get_mut(id).unwrap();
        if later {
            entry.later_hooks += 1;
        } else {
            entry.completed_hooks += 1;
        }
        entry.ineligible += usize::from(ineligible);
    }
    fn admit(&self, id: &str, request: &ModelRequest, summary: bool) -> Observation {
        let mut state = self.observations.lock().unwrap();
        let entry = state.entry(id.into()).or_insert_with(|| {
            let input = serde_json::to_string(&request.messages).unwrap();
            let scenario = [
                Scenario::Normal,
                Scenario::Blank,
                Scenario::HookError,
                Scenario::TwoSummaries,
                Scenario::Limit,
                Scenario::KnownFault,
                Scenario::UnknownFault,
                Scenario::AutoSingle,
                Scenario::AutoBatch,
                Scenario::ApprovedRetry,
                Scenario::MemoryAuto,
                Scenario::MemoryRetry,
                Scenario::OpeningBefore,
                Scenario::OpeningAfter,
                Scenario::OpeningUnknown,
                Scenario::HeldTyped,
                Scenario::HeldStructured,
                Scenario::HeldCancel,
                Scenario::HeldCancelFault,
                Scenario::HeldBackgroundCancel,
            ]
            .into_iter()
            .find(|scenario| input.contains(&format!("CASE:{} ", scenario.name())))
            .expect("first actual model request must carry the authored case input");
            assert!(
                !summary,
                "a new session must first produce real conversation history"
            );
            Observation {
                scenario,
                ordinary: 0,
                summaries: 0,
                effects: 0,
                completed_hooks: 0,
                later_hooks: 0,
                ineligible: 0,
                prompts: Vec::new(),
            }
        });
        if summary {
            entry.summaries += 1;
        } else {
            entry.ordinary += 1;
            if entry.scenario.held_budget() {
                entry.prompts.push(request.messages.clone());
            }
        }
        entry.clone()
    }
}
impl LanguageModel for Model {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "manual-compaction-paid"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(&self, request: ModelRequest) -> BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let id = adam_context::current_context()
            .unwrap()
            .lock()
            .get(&SESSION_ID_KEY)
            .cloned()
            .unwrap();
        let summary = serde_json::to_string(&request.system)
            .unwrap()
            .contains(&adam_harness::compaction_prompt::COMPACTION_SYSTEM_PROMPT[..40]);
        let observed = self.admit(&id, &request, summary);
        let mut parts = vec![ModelStreamPart::StreamStart { warnings: vec![] }];
        let background = observed.scenario == Scenario::HeldBackgroundCancel
            && !summary
            && observed.ordinary == 1;
        let held_effect = observed.scenario.held_budget() && !summary && observed.ordinary == 2;
        let tool = !summary
            && ((observed.scenario == Scenario::AutoBatch && observed.ordinary == 2)
                || (observed.scenario == Scenario::MemoryAuto
                    && (2..=3).contains(&observed.ordinary))
                || background
                || held_effect);
        if tool {
            parts.push(ModelStreamPart::ToolCall {
                tool_call_id: if background {
                    "held-budget-worker".into()
                } else if held_effect {
                    "held-budget-effect".into()
                } else {
                    format!("paid-batch-effect-{}", observed.ordinary)
                },
                tool_name: if background { "worker" } else { "effect" }.into(),
                input: json!({}),
                raw_input: "{}".into(),
                provider_executed: false,
                invalid: None,
                provider_metadata: None,
            });
        } else {
            let text = if summary {
                match observed.scenario {
                    Scenario::Blank => String::new(),
                    Scenario::TwoSummaries if observed.summaries == 1 => {
                        "oversized ".repeat(80_000)
                    }
                    _ => "A paid summary of the real earlier conversation.".into(),
                }
            } else {
                format!("ACTUAL-REPLY-{}", observed.ordinary)
            };
            parts.extend([
                ModelStreamPart::TextStart {
                    id: "text".into(),
                    provider_metadata: None,
                },
                ModelStreamPart::TextDelta {
                    id: "text".into(),
                    delta: text,
                },
                ModelStreamPart::TextEnd {
                    id: "text".into(),
                    provider_metadata: None,
                },
            ]);
        }
        let usage = if summary {
            ModelUsage {
                input_tokens: 11,
                output_tokens: 3,
                cache_read_tokens: 2,
                cache_write_tokens: 1,
                ..Default::default()
            }
        } else {
            let fills_window = (observed.scenario == Scenario::AutoSingle
                && observed.ordinary == 1)
                || (observed.scenario == Scenario::AutoBatch && observed.ordinary == 2)
                || (observed.scenario == Scenario::MemoryAuto
                    && (2..=3).contains(&observed.ordinary));
            ModelUsage {
                input_tokens: if observed.scenario == Scenario::ApprovedRetry {
                    10
                } else if observed.scenario.held_budget() {
                    if observed.ordinary == 1 { 10 } else { 1 }
                } else if fills_window {
                    120_000
                } else {
                    7
                },
                output_tokens: if observed.scenario == Scenario::ApprovedRetry
                    || observed.scenario.held_budget()
                {
                    0
                } else {
                    2
                },
                ..Default::default()
            }
        };
        parts.push(ModelStreamPart::Finish {
            finish_reason: if tool {
                FinishReason::ToolCalls
            } else {
                FinishReason::Stop
            },
            usage,
            provider_metadata: Some(
                json!({"gateway":{"cost":if summary {0.25} else {0.125}}})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        });
        Box::pin(async move {
            Ok(Box::pin(futures::stream::iter(parts.into_iter().map(Ok))) as ModelStream)
        })
    }
}

pub struct Resolver(pub Arc<Model>);
impl ModelResolver for Resolver {
    fn resolve(
        &self,
        _: &RuntimeModelReference,
        _: Option<&ModelInstance>,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(model as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _: &str,
    ) -> BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(model as adam_model::SharedModel) })
    }
}
