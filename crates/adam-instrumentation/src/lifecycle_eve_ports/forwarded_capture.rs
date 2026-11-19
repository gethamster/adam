//! Provider-local policy intersected with upstream content bounds, without any exporter.
use super::*;
use crate::dispatch::InstrumentationTraceBindingOptions;
use adam_protocol::instrumentation::TraceContentCeiling;

type ProviderObservation = (String, bool, bool, InstrumentationEvent);

#[tokio::test]
async fn forwarded_ceiling_narrows_every_provider_group_before_snapshot_and_projection() {
    for (inputs, outputs) in [(false, false), (false, true), (true, false), (true, true)] {
        let observed: Arc<Mutex<Vec<ProviderObservation>>> = Arc::default();
        let mut groups = [Vec::new(), Vec::new(), Vec::new()];
        for (group_index, group) in groups.iter_mut().enumerate() {
            for (index, local) in [(true, true), (true, false), (false, true), (false, false)]
                .into_iter()
                .enumerate()
            {
                let name = format!("ceiling-{inputs}-{outputs}-{group_index}-{index}");
                let sink = observed.clone();
                let owner = name.clone();
                let handler = sync(move |event, _| {
                    sink.lock().push((owner.clone(), local.0, local.1, event))
                });
                group.push(with_policy(
                    provider(
                        &name,
                        vec![
                            (K::ModelCallStarted, handler.clone()),
                            (K::ModelCallCompleted, handler.clone()),
                            (K::ModelCallFailed, handler),
                        ],
                    ),
                    emit(local.0, local.1),
                ));
            }
            let sink = observed.clone();
            let name = format!("drop-{group_index}");
            let owner = name.clone();
            group.push(with_policy(
                provider(
                    &name,
                    vec![(
                        K::ModelCallStarted,
                        sync(move |event, _| sink.lock().push((owner.clone(), true, true, event))),
                    )],
                ),
                Arc::new(|_| Ok(TracePolicyDecision::Drop)),
            ));
        }
        let [serial_before, parallel, serial_after] = groups;
        let hooks = unbound(
            InstrumentationDispatchGroups {
                serial_before,
                parallel,
                serial_after,
            },
            None,
        )
        .for_trace(
            trace_context("ceiling-agent", ChannelAudience::Public),
            InstrumentationTraceBindingOptions {
                ceiling: Some(TraceContentCeiling {
                    record_inputs: inputs,
                    record_outputs: outputs,
                }),
            },
        )
        .unwrap();
        assert_eq!(hooks.captures_inputs, Some(inputs));
        assert_eq!(hooks.captures_outputs, Some(outputs));
        assert_eq!(hooks.captures_content, inputs || outputs);
        hooks.publish(event(json!({"idempotencyKey":"ceiling-model","input":{"instructions":"private prompt","messages":[]},"model":{"modelId":"test","provider":"test"},"scope":scope_json(),"type":"model.call.started"}))).await;
        hooks.publish(event(json!({"idempotencyKey":"ceiling-model","content":[{"text":"private answer","type":"text"}],"finishReason":"stop","usage":{},"scope":scope_json(),"type":"model.call.completed"}))).await;
        hooks.publish(event(json!({"idempotencyKey":"ceiling-failed","error":{"message":"private error"},"scope":scope_json(),"type":"model.call.failed"}))).await;
        let rows = observed.lock();
        assert_eq!(
            rows.len(),
            36,
            "metadata still reaches all twelve Record providers even when both directions are declined"
        );
        for (owner, local_input, local_output, event) in rows.iter() {
            let value = wire(event);
            match event {
                InstrumentationEvent::ModelCallStarted(_) => assert_eq!(
                    value.get("input").is_some_and(|value| !value.is_null()),
                    inputs && *local_input,
                    "{owner}"
                ),
                InstrumentationEvent::ModelCallCompleted(_) => assert_eq!(
                    value.get("content").is_some_and(|value| !value.is_null()),
                    outputs && *local_output,
                    "{owner}"
                ),
                InstrumentationEvent::ModelCallFailed(_) => assert_eq!(
                    value.get("error").is_some_and(|value| !value.is_null()),
                    outputs && *local_output,
                    "{owner}"
                ),
                _ => panic!("unexpected provider event"),
            }
        }
    }
}

#[test]
fn forwarded_capture_cannot_grant_a_default_or_locally_declined_direction() {
    for options in [
        InstrumentationTraceBindingOptions::default(),
        InstrumentationTraceBindingOptions {
            ceiling: Some(TraceContentCeiling {
                record_inputs: true,
                record_outputs: true,
            }),
        },
    ] {
        let default = unbound(vec![provider("default", Vec::new())], None)
            .for_trace(trace_context("agent", ChannelAudience::Private), options)
            .unwrap();
        assert_eq!(default.captures_inputs, Some(false));
        assert_eq!(default.captures_outputs, Some(false));
        let input_only = unbound(
            vec![with_policy(
                provider("input-only", Vec::new()),
                emit(true, false),
            )],
            None,
        )
        .for_trace(trace_context("agent", ChannelAudience::Private), options)
        .unwrap();
        assert_eq!(input_only.captures_inputs, Some(true));
        assert_eq!(input_only.captures_outputs, Some(false));
    }
}

#[tokio::test]
async fn already_bound_capture_only_narrows_its_retained_publisher_without_policy_reexecution() {
    let (rows, handler) = recorder();
    let evaluations = Arc::new(AtomicUsize::new(0));
    let policy_calls = evaluations.clone();
    let root = unbound(
        vec![with_policy(
            provider(
                "prebound",
                vec![
                    (K::ModelCallStarted, handler.clone()),
                    (K::ModelCallCompleted, handler),
                ],
            ),
            Arc::new(move |_| {
                policy_calls.fetch_add(1, Ordering::SeqCst);
                Ok(TracePolicyDecision::Emit {
                    record_inputs: true,
                    record_outputs: true,
                })
            }),
        )],
        None,
    );
    let original = root
        .for_trace(
            trace_context("original", ChannelAudience::Public),
            Default::default(),
        )
        .unwrap();
    let input_denied = original
        .for_trace(
            trace_context("receiver", ChannelAudience::Private),
            InstrumentationTraceBindingOptions {
                ceiling: Some(TraceContentCeiling {
                    record_inputs: false,
                    record_outputs: true,
                }),
            },
        )
        .unwrap();
    let both_denied = input_denied
        .for_trace(
            trace_context("receiver", ChannelAudience::Public),
            InstrumentationTraceBindingOptions {
                ceiling: Some(TraceContentCeiling {
                    record_inputs: true,
                    record_outputs: false,
                }),
            },
        )
        .unwrap();
    let cannot_widen = both_denied
        .for_trace(
            trace_context("another", ChannelAudience::Public),
            InstrumentationTraceBindingOptions {
                ceiling: Some(TraceContentCeiling {
                    record_inputs: true,
                    record_outputs: true,
                }),
            },
        )
        .unwrap();
    assert!(
        cannot_widen
            .for_trace(
                trace_context("none", ChannelAudience::Public),
                Default::default()
            )
            .is_none()
    );
    assert_eq!(cannot_widen.captures_inputs, Some(false));
    assert_eq!(cannot_widen.captures_outputs, Some(false));
    cannot_widen.publish(model_started("prebound-model")).await;
    cannot_widen.publish(event(json!({"type":"model.call.completed","idempotencyKey":"prebound-model","scope":scope_json(),"content":[{"type":"text","text":"declined response"}],"finishReason":"stop","usage":{"inputTokens":5,"outputTokens":7}}))).await;
    let rows = rows.lock();
    assert_eq!(rows.len(), 2);
    assert!(wire(&rows[0]).get("input").is_none());
    assert!(wire(&rows[1]).get("content").is_none());
    assert_eq!(
        wire(&rows[1])["usage"],
        json!({"inputTokens":5,"outputTokens":7})
    );
    assert_eq!(evaluations.load(Ordering::SeqCst), 1);
    assert_eq!(original.captures_inputs, Some(true));
    assert_eq!(original.captures_outputs, Some(true));
}
