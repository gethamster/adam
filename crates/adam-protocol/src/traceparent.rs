//! W3C trace context helpers (`protocol/traceparent.ts`) plus a minimal `tracestate` model that
//! reproduces the OpenTelemetry JS `TraceState` semantics eve relies on.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceparentContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_remote: Option<bool>,
    pub span_id: String,
    pub trace_flags: u32,
    pub trace_id: String,
}

const EVE_TRACESTATE_KEY: &str = "eve";
const MAX_TRACESTATE_ENTRIES: usize = 32;
const MAX_TRACESTATE_LENGTH: usize = 512;

fn valid_id(value: &str, length: usize) -> bool {
    value.len() == length
        && value.bytes().all(|b| b.is_ascii_hexdigit())
        && !value.bytes().all(|b| b == b'0')
}

/// Formats a W3C version-00 traceparent, or omits an invalid context.
pub fn format_traceparent(context: Option<&TraceparentContext>) -> Option<String> {
    let context = context?;
    if !valid_id(&context.trace_id, 32)
        || !valid_id(&context.span_id, 16)
        || context.trace_flags > 0xff
    {
        return None;
    }
    Some(format!(
        "00-{}-{}-{:02x}",
        context.trace_id.to_ascii_lowercase(),
        context.span_id.to_ascii_lowercase(),
        context.trace_flags
    ))
}

/// Parses a W3C version-00 traceparent without rejecting the containing request.
pub fn parse_traceparent(value: Option<&str>) -> Option<TraceparentContext> {
    let value = value?.trim();
    let mut parts = value.split('-');
    let version = parts.next()?;
    let trace_id = parts.next()?;
    let span_id = parts.next()?;
    let flags = parts.next()?;
    if parts.next().is_some()
        || version != "00"
        || flags.len() != 2
        || !flags.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    if trace_id.len() != 32 || span_id.len() != 16 {
        return None;
    }
    let trace_id = trace_id.to_ascii_lowercase();
    let span_id = span_id.to_ascii_lowercase();
    if !valid_id(&trace_id, 32) || !valid_id(&span_id, 16) {
        return None;
    }
    Some(TraceparentContext {
        is_remote: Some(true),
        span_id,
        trace_flags: u32::from_str_radix(flags, 16).ok()?,
        trace_id,
    })
}

/// Restores the eve caller span preserved in W3C `tracestate`.
pub fn read_agent_dispatch_trace_context(
    value: Option<&str>,
    transport: Option<&TraceparentContext>,
) -> Option<TraceparentContext> {
    let value = value?;
    let transport = transport?;
    let state = TraceState::parse(value);
    let encoded = state.get(EVE_TRACESTATE_KEY)?;
    if encoded.len() != 16
        || !encoded.bytes().all(|b| b.is_ascii_hexdigit())
        || !valid_id(encoded, 16)
    {
        return None;
    }
    Some(TraceparentContext {
        span_id: encoded.to_string(),
        ..transport.clone()
    })
}

/// Writes eve's prior-parent vendor entry while preserving other valid `tracestate` members and
/// W3C size limits.
pub fn write_agent_dispatch_tracestate(
    value: Option<&str>,
    context: Option<&TraceparentContext>,
) -> Option<String> {
    let state = TraceState::parse(value.unwrap_or(""));
    match context {
        Some(context) if format_traceparent(Some(context)).is_some() => {
            bounded_tracestate(state.set(EVE_TRACESTATE_KEY, &context.span_id.to_ascii_lowercase()))
        }
        _ => bounded_tracestate(state.unset(EVE_TRACESTATE_KEY)),
    }
}

fn bounded_tracestate(initial: TraceState) -> Option<String> {
    let mut state = initial;
    let mut serialized = state.serialize();
    let mut entries: Vec<String> = serialized
        .split(',')
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    while entries.len() > MAX_TRACESTATE_ENTRIES || serialized.len() > MAX_TRACESTATE_LENGTH {
        let last = entries.last()?.clone();
        let key = match last.find('=') {
            Some(i) => last[..i].to_string(),
            None => last.clone(),
        };
        state = state.unset(&key);
        serialized = state.serialize();
        entries = serialized
            .split(',')
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
    }
    if serialized.is_empty() {
        None
    } else {
        Some(serialized)
    }
}

/// A W3C `tracestate` list with OpenTelemetry JS `TraceState` semantics: `set` moves a key to the
/// front, invalid members are dropped on parse, and at most 32 members are kept.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TraceState {
    /// Stored newest-first (the order `serialize` emits).
    entries: Vec<(String, String)>,
}

const MAX_TRACE_STATE_ITEMS: usize = 32;
const MAX_TRACE_STATE_LEN: usize = 512;

impl TraceState {
    pub fn parse(raw: &str) -> Self {
        let mut state = TraceState::default();
        if raw.len() > MAX_TRACE_STATE_LEN {
            return state;
        }
        // OTel JS: iterate members in reverse so an earlier duplicate key wins, then keep the
        // first 32 in original order.
        let mut internal: Vec<(String, String)> = Vec::new(); // insertion order = reversed member order
        for part in raw.split(',').rev() {
            let member = part.trim();
            let Some(i) = member.find('=') else { continue };
            let key = &member[..i];
            let value = &member[i + 1..];
            if validate_key(key) && validate_value(value) {
                match internal.iter_mut().find(|(k, _)| k == key) {
                    Some(entry) => entry.1 = value.to_string(),
                    None => internal.push((key.to_string(), value.to_string())),
                }
            }
        }
        // Map insertion order is [mN-1, ..., m0]; `_keys()` reverses it back to header order.
        let mut original: Vec<(String, String)> = internal.into_iter().rev().collect();
        if original.len() > MAX_TRACE_STATE_ITEMS {
            // OTel JS rebuilds the Map from the first 32 header-order members, then `_keys()`
            // reverses that insertion order, so the serialized order flips for oversized input.
            original.truncate(MAX_TRACE_STATE_ITEMS);
            original.reverse();
        }
        state.entries = original;
        state
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    /// Returns a copy with `key` set and moved to the front.
    pub fn set(&self, key: &str, value: &str) -> Self {
        let mut entries: Vec<(String, String)> = self
            .entries
            .iter()
            .filter(|(k, _)| k != key)
            .cloned()
            .collect();
        entries.insert(0, (key.to_string(), value.to_string()));
        TraceState { entries }
    }

    pub fn unset(&self, key: &str) -> Self {
        TraceState {
            entries: self
                .entries
                .iter()
                .filter(|(k, _)| k != key)
                .cloned()
                .collect(),
        }
    }

    pub fn serialize(&self) -> String {
        self.entries
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(",")
    }
}

fn validate_key(key: &str) -> bool {
    // ^([a-z][_0-9a-z\-*/]{0,255}|[a-z0-9][_0-9a-z\-*/]{0,240}@[a-z][_0-9a-z\-*/]{0,13})$
    fn tail_ok(s: &str) -> bool {
        s.bytes().all(|b| {
            b == b'_'
                || b.is_ascii_digit()
                || b.is_ascii_lowercase()
                || b == b'-'
                || b == b'*'
                || b == b'/'
        })
    }
    let bytes = key.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    match key.find('@') {
        None => bytes[0].is_ascii_lowercase() && key.len() <= 256 && tail_ok(&key[1..]),
        Some(at) => {
            let (vendor, system) = (&key[..at], &key[at + 1..]);
            let vb = vendor.as_bytes();
            let sb = system.as_bytes();
            !vb.is_empty()
                && (vb[0].is_ascii_lowercase() || vb[0].is_ascii_digit())
                && vendor.len() <= 241
                && tail_ok(&vendor[1..])
                && !sb.is_empty()
                && sb[0].is_ascii_lowercase()
                && system.len() <= 14
                && tail_ok(&system[1..])
        }
    }
}

fn validate_value(value: &str) -> bool {
    // ^[ -~]{0,255}[!-~]$ and no ',' or '='
    let bytes = value.as_bytes();
    if bytes.is_empty() || bytes.len() > 256 {
        return false;
    }
    if !bytes.iter().all(|b| (0x20..=0x7e).contains(b)) {
        return false;
    }
    let last = *bytes.last().unwrap();
    (0x21..=0x7e).contains(&last) && !value.contains(',') && !value.contains('=')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn trace_id() -> String {
        "1".repeat(32)
    }
    fn span_id() -> String {
        "2".repeat(16)
    }

    #[test]
    fn round_trips_a_remote_sampled_context() {
        let header = format_traceparent(Some(&TraceparentContext {
            is_remote: None,
            span_id: span_id(),
            trace_flags: 1,
            trace_id: trace_id(),
        }))
        .unwrap();
        assert_eq!(header, format!("00-{}-{}-01", trace_id(), span_id()));
        assert_eq!(
            parse_traceparent(Some(&header)),
            Some(TraceparentContext {
                is_remote: Some(true),
                span_id: span_id(),
                trace_flags: 1,
                trace_id: trace_id()
            })
        );
    }

    #[test]
    fn ignores_malformed_input() {
        for value in [
            None,
            Some(String::new()),
            Some(format!("01-{}-{}-01", trace_id(), span_id())),
            Some(format!("00-{}-{}-01", "0".repeat(32), span_id())),
            Some(format!("00-{}-{}-01", trace_id(), "0".repeat(16))),
            Some(format!("00-{}-{}-0g", trace_id(), span_id())),
            Some(format!(
                "00-{t}-{s}-01,00-{t}-{s}-01",
                t = trace_id(),
                s = span_id()
            )),
        ] {
            assert_eq!(parse_traceparent(value.as_deref()), None, "{value:?}");
        }
    }

    #[test]
    fn omits_invalid_outbound_contexts() {
        assert_eq!(
            format_traceparent(Some(&TraceparentContext {
                is_remote: None,
                span_id: "0".repeat(16),
                trace_flags: 1,
                trace_id: trace_id()
            })),
            None
        );
        assert_eq!(
            format_traceparent(Some(&TraceparentContext {
                is_remote: None,
                span_id: span_id(),
                trace_flags: 256,
                trace_id: trace_id()
            })),
            None
        );
    }

    fn transport() -> TraceparentContext {
        TraceparentContext {
            is_remote: Some(true),
            span_id: "3".repeat(16),
            trace_flags: 1,
            trace_id: trace_id(),
        }
    }

    #[test]
    fn preserves_and_restores_the_prior_eve_parent() {
        let ctx = TraceparentContext {
            is_remote: None,
            span_id: span_id(),
            trace_flags: 1,
            trace_id: trace_id(),
        };
        let value = write_agent_dispatch_tracestate(Some("vendor=opaque"), Some(&ctx)).unwrap();
        assert_eq!(value, format!("eve={},vendor=opaque", span_id()));
        assert_eq!(
            read_agent_dispatch_trace_context(Some(&value), Some(&transport())),
            Some(TraceparentContext {
                span_id: span_id(),
                ..transport()
            })
        );
    }

    #[test]
    fn removes_authored_eve_state_without_a_valid_caller() {
        assert_eq!(
            write_agent_dispatch_tracestate(
                Some(&format!("eve={},vendor=opaque", span_id())),
                None
            ),
            Some("vendor=opaque".into())
        );
    }

    #[test]
    fn ignores_unusable_state() {
        for value in [
            None,
            Some("vendor=opaque"),
            Some("eve=malformed"),
            Some("eve=0000000000000000"),
        ] {
            assert_eq!(
                read_agent_dispatch_trace_context(value, Some(&transport())),
                None
            );
        }
        assert_eq!(
            read_agent_dispatch_trace_context(Some(&format!("eve={}", span_id())), None),
            None
        );
    }

    #[test]
    fn evicts_the_least_recent_member_to_retain_entry_limits() {
        let ctx = TraceparentContext {
            is_remote: None,
            span_id: span_id(),
            trace_flags: 1,
            trace_id: trace_id(),
        };
        let members: Vec<String> = (0..32).map(|i| format!("v{i}=a")).collect();
        let value = write_agent_dispatch_tracestate(Some(&members.join(",")), Some(&ctx)).unwrap();
        assert_eq!(value.split(',').count(), 32);
        assert!(value.starts_with(&format!("eve={},v0=a", span_id())));
        assert!(!value.contains("v31=a"));
    }

    #[test]
    fn evicts_the_least_recent_member_to_retain_the_length_limit() {
        let ctx = TraceparentContext {
            is_remote: None,
            span_id: span_id(),
            trace_flags: 1,
            trace_id: trace_id(),
        };
        let members: Vec<String> = (0..20)
            .map(|i| format!("v{i}={}", "a".repeat(21)))
            .collect();
        let value = write_agent_dispatch_tracestate(Some(&members.join(",")), Some(&ctx)).unwrap();
        assert!(value.len() <= 512);
        assert!(value.starts_with(&format!("eve={},v0=", span_id())));
        assert!(!value.contains("v19="));
    }
}
