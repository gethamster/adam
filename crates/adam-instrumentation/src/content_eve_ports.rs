//! 1:1 ports of eve's `instrumentation/content.test.ts` (`withInstrumentationDecision`) and
//! `instrumentation/content-policy.test.ts` (`instrumentationEventForTraceDecision`). Events are
//! eve's wire JSON; projections are compared as JSON, where eve's `undefined` is an absent key.
//! eve's `new Error("failed")` is its serialized `{ message }` form.

use adam_protocol::ChannelAudience;
use adam_protocol::conversation::ConversationEnvironment;
use adam_protocol::instrumentation::{InstrumentationContentContext, InstrumentationDecision};
use serde_json::{Value, json};

use crate::content::{RecordDecision, with_instrumentation_decision};
use crate::content_policy::{
    InstrumentationEventForTraceDecisionOptions, instrumentation_event_for_trace_decision,
};
use crate::lifecycle::InstrumentationEvent;

fn scope() -> Value {
    json!({
        "attemptId": "attempt-1",
        "attemptIndex": 0,
        "sessionId": "session-1",
        "stepIndex": 0,
        "turnId": "turn-1",
    })
}

fn event(value: Value) -> InstrumentationEvent {
    serde_json::from_value(value.clone()).unwrap_or_else(|error| panic!("{value}: {error}"))
}

fn to_json(event: InstrumentationEvent) -> Value {
    serde_json::to_value(event).unwrap()
}

fn project(value: Value, record_inputs: bool, record_outputs: bool) -> Value {
    to_json(with_instrumentation_decision(
        event(value),
        RecordDecision {
            record_inputs,
            record_outputs,
        },
    ))
}

fn input_requested() -> Value {
    json!({
        "action": { "callId": "call-1", "name": "approve" },
        "idempotencyKey": "request-1",
        "kind": "tool-approval",
        "request": { "prompt": "Approve?" },
        "requestId": "request-1",
        "scope": scope(),
        "type": "input.requested",
    })
}

fn input_resolved(outcome: &str, text: &str) -> Value {
    json!({
        "error": { "message": "failed" },
        "idempotencyKey": "request-1",
        "kind": "tool-approval",
        "outcome": outcome,
        "requestId": "request-1",
        "response": { "text": text },
        "scope": scope(),
        "type": "input.resolved",
    })
}

// -- content.test.ts -----------------------------------------------------------

#[test]
fn treats_the_session_title_as_input_content() {
    let projected = project(
        json!({
            "agentName": "general",
            "channelAudience": "public",
            "idempotencyKey": "session:session-1",
            "rootSessionId": "session-1",
            "scheduleId": "daily-report",
            "sessionId": "session-1",
            "title": "Private title",
            "type": "session.started",
        }),
        false,
        true,
    );
    assert_eq!(projected["scheduleId"], "daily-report");
    assert!(projected.get("title").is_none());
}

#[test]
fn treats_input_requests_as_outputs_and_user_responses_as_inputs() {
    let requested = project(input_requested(), true, false);
    let resolved = project(input_resolved("approved", "yes"), true, false);
    assert!(requested.get("request").is_none());
    assert!(resolved.get("error").is_none());
    assert_eq!(resolved["response"], json!({ "text": "yes" }));
}

#[test]
fn keeps_output_side_requests_and_errors_while_removing_user_responses() {
    assert_eq!(project(input_requested(), false, true), input_requested());
    let resolved = project(input_resolved("failed", "no"), false, true);
    assert_eq!(resolved["error"], json!({ "message": "failed" }));
    assert!(resolved.get("response").is_none());
}

#[test]
fn treats_recalled_memory_records_as_inputs() {
    let completed = json!({
        "idempotencyKey": "memory-1",
        "operationName": "search_memory",
        "outputRecords": [{ "content": "The user prefers dark mode.", "id": "preference" }],
        "phase": "turn.started",
        "recordCount": 1,
        "rootSessionId": "session-1",
        "sessionId": "session-1",
        "slot": "profile",
        "storeId": "memscope1_scope",
        "turnId": "turn-1",
        "type": "memory.operation.completed",
    });
    assert_eq!(
        project(completed.clone(), true, false),
        to_json(event(completed.clone()))
    );
    assert!(
        project(completed, false, true)
            .get("outputRecords")
            .is_none()
    );
}

#[test]
fn reduces_provider_metadata_to_structural_output_when_outputs_are_disabled() {
    let projected = project(
        json!({
            "idempotencyKey": "attempt-1",
            "providerMetadata": {
                "gateway": { "cost": "0.01", "generationId": "gen-1", "secret": "hidden" },
                "secret": "hidden",
            },
            "scope": scope(),
            "type": "step.attempt.metadata",
        }),
        true,
        false,
    );
    assert_eq!(
        projected["providerMetadata"],
        json!({ "gateway": { "cost": "0.01", "generationId": "gen-1" } })
    );
}

// -- content-policy.test.ts ----------------------------------------------------

fn model_call_started() -> Value {
    json!({
        "idempotencyKey": "model:session-1:turn-1:0:0:0",
        "input": { "instructions": "private prompt", "messages": [] },
        "model": { "modelId": "test", "provider": "test" },
        "scope": {
            "attemptId": "session-1:turn-1:0:0",
            "attemptIndex": 0,
            "sessionId": "session-1",
            "stepIndex": 0,
            "turnId": "turn-1",
        },
        "type": "model.call.started",
    })
}

fn content_context(audience: ChannelAudience) -> InstrumentationContentContext {
    InstrumentationContentContext {
        audience,
        environment: ConversationEnvironment::Production,
    }
}

fn record(record_inputs: bool, record_outputs: bool) -> InstrumentationDecision {
    InstrumentationDecision::Record {
        record_inputs,
        record_outputs,
    }
}

fn for_trace(
    value: Value,
    decision: InstrumentationDecision,
    audience: ChannelAudience,
    options: InstrumentationEventForTraceDecisionOptions,
) -> Value {
    to_json(instrumentation_event_for_trace_decision(
        event(value),
        decision,
        content_context(audience),
        options,
    ))
}

#[test]
fn applies_directional_otel_content_decisions() {
    let projected = for_trace(
        model_call_started(),
        record(false, true),
        ChannelAudience::Public,
        Default::default(),
    );
    assert!(projected.get("input").is_none());
}

#[test]
fn classifies_approval_requests_as_outputs_and_responses_as_inputs() {
    let scope = model_call_started()["scope"].clone();
    let requested = for_trace(
        json!({
            "action": { "callId": "call-1", "name": "weather" },
            "idempotencyKey": "input-1",
            "kind": "tool-approval",
            "request": { "prompt": "Approve weather?" },
            "requestId": "request-1",
            "scope": scope,
            "type": "input.requested",
        }),
        record(false, true),
        ChannelAudience::Public,
        Default::default(),
    );
    assert_eq!(
        requested["request"],
        json!({ "prompt": "Approve weather?" })
    );
    let resolved = for_trace(
        json!({
            "idempotencyKey": "input-1",
            "kind": "tool-approval",
            "outcome": "approved",
            "requestId": "request-1",
            "response": { "optionId": "approve" },
            "scope": scope,
            "type": "input.resolved",
        }),
        record(false, true),
        ChannelAudience::Public,
        Default::default(),
    );
    assert!(resolved.get("response").is_none());
}

#[test]
fn applies_the_otel_audience_ceiling() {
    let projected = for_trace(
        model_call_started(),
        record(true, true),
        ChannelAudience::Private,
        Default::default(),
    );
    assert!(projected.get("input").is_none());
}

#[test]
fn uses_an_already_intersected_forwarded_decision_without_reapplying_origin_audience() {
    let projected = for_trace(
        model_call_started(),
        record(true, false),
        ChannelAudience::Private,
        InstrumentationEventForTraceDecisionOptions {
            apply_audience_ceiling: Some(false),
        },
    );
    assert_eq!(projected["input"]["instructions"], "private prompt");
}

#[test]
fn removes_content_from_dropped_otel_traces() {
    let projected = for_trace(
        model_call_started(),
        InstrumentationDecision::Drop,
        ChannelAudience::Public,
        Default::default(),
    );
    assert!(projected.get("input").is_none());
}
