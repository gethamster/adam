//! Native request-scoped convertJsonResponseToolStream for Groq and Google (#21989).
use crate::{FinishReason, ModelError, ModelStream, ModelStreamPart};
use adam_definitions::context::CancelToken;
use futures::StreamExt;
use std::collections::{BTreeSet, VecDeque};

pub(super) fn convert(
    stream: ModelStream,
    name: Option<String>,
    warnings: Vec<String>,
    abort: Option<CancelToken>,
) -> ModelStream {
    let state = Converter {
        name,
        ..Default::default()
    };
    Box::pin(futures::stream::unfold(
        (stream, state, VecDeque::new(), warnings, false),
        move |(mut stream, mut state, mut queue, mut warnings, mut done)| {
            let abort = abort.clone();
            async move {
                loop {
                    if done {
                        return None;
                    }
                    if abort.as_ref().is_some_and(CancelToken::is_cancelled) {
                        done = true;
                        return Some((
                            Err(ModelError::Aborted),
                            (stream, state, queue, warnings, done),
                        ));
                    }
                    if let Some(part) = queue.pop_front() {
                        return Some((Ok(part), (stream, state, queue, warnings, done)));
                    }
                    let part = stream.next().await?;
                    match part {
                        Err(error) => {
                            done = true;
                            return Some((Err(error), (stream, state, queue, warnings, done)));
                        }
                        Ok(ModelStreamPart::StreamStart {
                            warnings: mut existing,
                        }) => {
                            existing.append(&mut warnings);
                            queue.push_back(ModelStreamPart::StreamStart { warnings: existing });
                        }
                        Ok(part) => queue.extend(state.project(part)),
                    }
                }
            }
        },
    ))
}
#[derive(Default)]
struct Converter {
    name: Option<String>,
    ids: BTreeSet<String>,
    deltas: BTreeSet<String>,
    response: bool,
    application: bool,
}
impl Converter {
    fn project(&mut self, part: ModelStreamPart) -> Vec<ModelStreamPart> {
        let Some(name) = &self.name else {
            return vec![part];
        };
        match part {
            ModelStreamPart::TextStart { .. }
            | ModelStreamPart::TextDelta { .. }
            | ModelStreamPart::TextEnd { .. } => vec![],
            ModelStreamPart::ToolInputStart { id, tool_name, .. } if &tool_name == name => {
                self.ids.insert(id.clone());
                vec![ModelStreamPart::TextStart {
                    id,
                    provider_metadata: None,
                }]
            }
            ModelStreamPart::ToolInputDelta { id, delta } if self.ids.contains(&id) => {
                if !delta.is_empty() {
                    self.deltas.insert(id.clone());
                }
                vec![ModelStreamPart::TextDelta { id, delta }]
            }
            ModelStreamPart::ToolInputEnd { id } if self.ids.contains(&id) => vec![],
            ModelStreamPart::ToolCall {
                tool_call_id: id,
                tool_name,
                raw_input,
                provider_metadata,
                ..
            } if &tool_name == name => {
                let mut parts = Vec::new();
                // Defensive support for complete calls without input-start, retaining ordered text.
                if self.ids.insert(id.clone()) {
                    parts.push(ModelStreamPart::TextStart {
                        id: id.clone(),
                        provider_metadata: provider_metadata.clone(),
                    });
                }
                if !self.deltas.contains(&id) {
                    parts.push(ModelStreamPart::TextDelta {
                        id: id.clone(),
                        delta: raw_input,
                    });
                }
                parts.push(ModelStreamPart::TextEnd {
                    id,
                    provider_metadata,
                });
                self.response = true;
                parts
            }
            ModelStreamPart::ToolCall {
                provider_executed, ..
            } => {
                if !provider_executed {
                    self.application = true;
                }
                vec![part]
            }
            ModelStreamPart::Finish {
                finish_reason: FinishReason::ToolCalls,
                usage,
                provider_metadata,
            } if self.response && !self.application => vec![ModelStreamPart::Finish {
                finish_reason: FinishReason::Stop,
                usage,
                provider_metadata,
            }],
            _ => vec![part],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::JsonObject;
    use serde_json::json;
    fn call(name: &str, provider_executed: bool) -> ModelStreamPart {
        ModelStreamPart::ToolCall {
            tool_call_id: name.into(),
            tool_name: name.into(),
            input: json!({}),
            raw_input: "{}".into(),
            provider_executed,
            invalid: None,
            provider_metadata: Some(JsonObject::from_iter([(
                "opaque".into(),
                json!({"signature":"retained"}),
            )])),
        }
    }
    #[tokio::test]
    async fn complete_input_fallback_metadata_provider_execution_and_errors_survive_projection() {
        let mut converter = Converter {
            name: Some("json".into()),
            ..Default::default()
        };
        let start = converter.project(ModelStreamPart::ToolInputStart {
            id: "json".into(),
            tool_name: "json".into(),
            provider_executed: false,
        });
        assert!(matches!(&start[..],[ModelStreamPart::TextStart{id,..}]if id=="json"));
        converter.project(ModelStreamPart::ToolInputDelta {
            id: "json".into(),
            delta: String::new(),
        });
        let result = converter.project(call("json", false));
        assert!(
            matches!(&result[..],[ModelStreamPart::TextDelta{delta,..},ModelStreamPart::TextEnd{provider_metadata:Some(metadata),..}] if delta=="{}" && metadata["opaque"]["signature"]=="retained")
        );
        assert_eq!(
            converter.project(call("hosted", true)),
            vec![call("hosted", true)]
        );
        let finish = ModelStreamPart::Finish {
            finish_reason: FinishReason::ToolCalls,
            usage: Default::default(),
            provider_metadata: None,
        };
        assert!(matches!(
            &converter.project(finish)[..],
            [ModelStreamPart::Finish {
                finish_reason: FinishReason::Stop,
                ..
            }]
        ));
        let stream: ModelStream = Box::pin(futures::stream::iter([
            Ok(ModelStreamPart::ReasoningDelta {
                id: "r".into(),
                delta: "think".into(),
            }),
            Err(ModelError::Other("provider error".into())),
        ]));
        let result: Vec<_> = convert(stream, Some("json".into()), vec![], None)
            .collect()
            .await;
        assert!(
            matches!(&result[..],[Ok(ModelStreamPart::ReasoningDelta{..}),Err(ModelError::Other(message))]if message=="provider error")
        );
    }
    #[tokio::test]
    async fn queued_projection_never_emits_after_cancellation() {
        let token = CancelToken::new();
        let stream: ModelStream = Box::pin(futures::stream::iter([Ok(call("json", false))]));
        let mut stream = convert(stream, Some("json".into()), vec![], Some(token.clone()));
        assert!(matches!(
            stream.next().await,
            Some(Ok(ModelStreamPart::TextStart { .. }))
        ));
        token.cancel();
        assert!(matches!(
            stream.next().await,
            Some(Err(ModelError::Aborted))
        ));
        assert!(stream.next().await.is_none());
    }
}
