//! An actual native LanguageModel yields content followed by a separately observed paid Finish.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_context::keys::RuntimeModelReference;
use adam_definitions::agent::ModelInstance;
use adam_model::resolve::ModelResolver;
use adam_model::{FinishReason, LanguageModel, ModelRequest, ModelStream, ModelStreamPart};

#[derive(Default)]
pub struct PaidModel {
    pub calls: AtomicUsize,
}

impl LanguageModel for PaidModel {
    fn provider(&self) -> &str {
        "fixture"
    }
    fn model_id(&self) -> &str {
        "native-abandoned-retry"
    }
    fn is_mock(&self) -> bool {
        true
    }
    fn stream(
        &self,
        _request: ModelRequest,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<ModelStream>> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst) as u64 + 1;
        Box::pin(async move {
            let parts = vec![
                ModelStreamPart::TextStart {
                    id: "reply".into(),
                    provider_metadata: None,
                },
                ModelStreamPart::TextDelta {
                    id: "reply".into(),
                    delta: "The native answer.".into(),
                },
                ModelStreamPart::TextEnd {
                    id: "reply".into(),
                    provider_metadata: None,
                },
                ModelStreamPart::Finish {
                    finish_reason: FinishReason::Stop,
                    usage: adam_model::ModelUsage {
                        input_tokens: call * 10,
                        output_tokens: call * 2,
                        ..Default::default()
                    },
                    provider_metadata: Some(
                        serde_json::json!({"gateway":{"cost":call as f64 / 8.0}})
                            .as_object()
                            .unwrap()
                            .clone(),
                    ),
                },
            ];
            Ok(Box::pin(futures::stream::iter(parts.into_iter().map(Ok))) as ModelStream)
        })
    }
}

pub struct Resolver(pub Arc<PaidModel>);
impl ModelResolver for Resolver {
    fn resolve(
        &self,
        _reference: &RuntimeModelReference,
        _instance: Option<&ModelInstance>,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(model as adam_model::SharedModel) })
    }
    fn resolve_id(
        &self,
        _id: &str,
    ) -> adam_definitions::BoxFuture<'_, adam_model::ModelResult<adam_model::SharedModel>> {
        let model = self.0.clone();
        Box::pin(async move { Ok(model as adam_model::SharedModel) })
    }
}
