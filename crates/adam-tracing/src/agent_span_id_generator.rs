//! Deterministic, replay-stable span/trace ids (`tracing/agent-span-id-generator.ts`).
//!
//! A span whose lifetime crosses durable worker boundaries (`invoke_agent`) is emitted at its
//! terminal; priming the next span id lets that span carry the pre-allocated id its descendants
//! already parented to.

use std::sync::Mutex;

use adam_instrumentation::lifecycle::action_idempotency_key;
use opentelemetry::trace::{SpanId, TraceId};
use rand::RngCore;
use sha2::{Digest, Sha256};

fn is_all_zero(hex: &str) -> bool {
    hex.bytes().all(|b| b == b'0')
}

/// Derives one span id for a replay-stable instrumentation event.
pub fn derive_agent_span_id(key: &str) -> String {
    let digest = Sha256::digest(key.as_bytes());
    let hex = hex::encode(digest);
    let span_id = &hex[..16];
    if is_all_zero(span_id) {
        "0000000000000001".to_string()
    } else {
        span_id.to_string()
    }
}

pub fn derive_agent_trace_id(key: &str) -> String {
    let digest = Sha256::digest(key.as_bytes());
    let hex = hex::encode(digest);
    let trace_id = &hex[..32];
    if is_all_zero(trace_id) {
        "00000000000000000000000000000001".to_string()
    } else {
        trace_id.to_string()
    }
}

pub fn derive_agent_action_span_id(session_id: &str, turn_id: &str, call_id: &str) -> String {
    derive_agent_span_id(&format!(
        "action:{}",
        action_idempotency_key(session_id, turn_id, call_id)
    ))
}

const HEX_DIGITS: &[u8] = b"0123456789abcdef";

// `rand::rng()` reads OS entropy on every call, not wall-clock/env state, so it is exempt from
// the workflow-determinism `disallowed-methods` rule this crate otherwise honors (see `lib.rs`);
// it is listed there anyway because the crate-level allow already covers every wall-clock call
// this OTel integration makes.
fn random_hex_id(length: usize) -> String {
    loop {
        let mut id = String::with_capacity(length);
        let mut rng = rand::rng();
        for _ in 0..length {
            let index = (rng.next_u32() % 16) as usize;
            id.push(HEX_DIGITS[index] as char);
        }
        if id.bytes().any(|b| b != b'0') {
            return id;
        }
    }
}

/// Id generator shared by `otel()`'s registration and the agent OTel provider.
#[derive(Debug)]
pub struct AgentSpanIdGenerator {
    primed_span_id: Mutex<Option<String>>,
    primed_trace_id: Mutex<Option<String>>,
}

impl Default for AgentSpanIdGenerator {
    fn default() -> Self {
        Self::new()
    }
}

impl AgentSpanIdGenerator {
    pub fn new() -> Self {
        Self {
            primed_span_id: Mutex::new(None),
            primed_trace_id: Mutex::new(None),
        }
    }

    /// Reserves a span id for a span emitted later via [`Self::with_span_id`].
    pub fn allocate_span_id(&self) -> String {
        random_hex_id(16)
    }

    pub fn derive_span_id(&self, key: &str) -> String {
        derive_agent_span_id(key)
    }

    pub fn derive_trace_id(&self, key: &str) -> String {
        derive_agent_trace_id(key)
    }

    pub fn generate_span_id(&self) -> String {
        let mut primed = self.primed_span_id.lock().expect("not poisoned");
        primed.take().unwrap_or_else(|| random_hex_id(16))
    }

    pub fn generate_trace_id(&self) -> String {
        let mut primed = self.primed_trace_id.lock().expect("not poisoned");
        primed.take().unwrap_or_else(|| random_hex_id(32))
    }

    /// Runs `start_span` so the next span started carries `span_id`.
    pub fn with_span_id<T>(&self, span_id: impl Into<String>, start_span: impl FnOnce() -> T) -> T {
        *self.primed_span_id.lock().expect("not poisoned") = Some(span_id.into());
        let result = start_span();
        *self.primed_span_id.lock().expect("not poisoned") = None;
        result
    }

    pub fn with_trace_id<T>(
        &self,
        trace_id: impl Into<String>,
        start_span: impl FnOnce() -> T,
    ) -> T {
        *self.primed_trace_id.lock().expect("not poisoned") = Some(trace_id.into());
        let result = start_span();
        *self.primed_trace_id.lock().expect("not poisoned") = None;
        result
    }
}

impl opentelemetry_sdk::trace::IdGenerator for AgentSpanIdGenerator {
    fn new_trace_id(&self) -> TraceId {
        TraceId::from_hex(&self.generate_trace_id()).unwrap_or(TraceId::INVALID)
    }

    fn new_span_id(&self) -> SpanId {
        SpanId::from_hex(&self.generate_span_id()).unwrap_or(SpanId::INVALID)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_the_same_span_id_for_the_same_key() {
        assert_eq!(derive_agent_span_id("k"), derive_agent_span_id("k"));
        assert_ne!(derive_agent_span_id("k1"), derive_agent_span_id("k2"));
        assert_eq!(derive_agent_span_id("k").len(), 16);
    }

    #[test]
    fn derives_the_same_trace_id_for_the_same_key() {
        assert_eq!(derive_agent_trace_id("k").len(), 32);
        assert_eq!(derive_agent_trace_id("k"), derive_agent_trace_id("k"));
    }

    #[test]
    fn priming_a_span_id_is_consumed_exactly_once() {
        let generator = AgentSpanIdGenerator::new();
        let primed = generator.with_span_id("aaaaaaaaaaaaaaaa", || generator.generate_span_id());
        assert_eq!(primed, "aaaaaaaaaaaaaaaa");
        // The prime is consumed: the next call falls back to a fresh random id.
        assert_ne!(generator.generate_span_id(), "aaaaaaaaaaaaaaaa");
    }

    #[test]
    fn random_span_ids_are_never_all_zero() {
        for _ in 0..50 {
            let id = random_hex_id(16);
            assert!(!is_all_zero(&id));
        }
    }
}
