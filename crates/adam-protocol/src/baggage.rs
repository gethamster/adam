//! W3C baggage helpers for forwarded audience and parent lineage (`protocol/baggage.ts`).

use crate::channel_audience::ChannelAudience;
use crate::instrumentation::{
    ForwardedTraceAssertion, TraceContentCeiling, format_trace_content_ceiling,
};
use crate::routes::encode_uri_component;
use crate::session::{SessionParent, SessionTurn};

const EVE_AUDIENCE_KEY: &str = "eve.audience";
const EVE_PARENT_SESSION_KEY: &str = "eve.parent_session";
const CEILING_PROPERTY_KEY: &str = "ceiling";
const MAX_BAGGAGE_BYTES: usize = 8192;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BaggageProperty {
    pub key: String,
    pub value: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BaggageMember {
    pub value: String,
    pub properties: Vec<BaggageProperty>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BaggageRead<T> {
    Absent,
    Malformed,
    Value(T),
}

pub type ForwardedTraceBaggage = BaggageRead<ForwardedTraceAssertion>;
pub type ForwardedParentSessionBaggage = BaggageRead<SessionParent>;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("Cannot forward baggage: header exceeds 8192 bytes. Reduce remote.headers.baggage.")]
pub struct BaggageOverflow;

/// Reads remote parent lineage without trusting the caller that supplied it.
pub fn read_forwarded_parent_session_baggage(value: Option<&str>) -> ForwardedParentSessionBaggage {
    let member = match read_baggage_member(value, EVE_PARENT_SESSION_KEY) {
        BaggageRead::Absent => return BaggageRead::Absent,
        BaggageRead::Malformed => return BaggageRead::Malformed,
        BaggageRead::Value(m) => m,
    };
    if !member.properties.is_empty() {
        return BaggageRead::Malformed;
    }
    let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&member.value) else {
        return BaggageRead::Malformed;
    };
    let Some(parent) = parsed.as_object() else {
        return BaggageRead::Malformed;
    };
    let non_empty = |key: &str| {
        parent
            .get(key)
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
    };
    let (Some(call_id), Some(root_session_id), Some(session_id)) = (
        non_empty("callId"),
        non_empty("rootSessionId"),
        non_empty("sessionId"),
    ) else {
        return BaggageRead::Malformed;
    };
    let Some(turn) = parent.get("turn").and_then(serde_json::Value::as_object) else {
        return BaggageRead::Malformed;
    };
    let Some(turn_id) = turn
        .get("id")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return BaggageRead::Malformed;
    };
    let Some(sequence) = turn
        .get("sequence")
        .and_then(serde_json::Value::as_u64)
        .filter(|s| *s <= 9_007_199_254_740_991)
    else {
        return BaggageRead::Malformed;
    };
    BaggageRead::Value(SessionParent {
        call_id,
        root_session_id,
        session_id,
        turn: SessionTurn {
            id: turn_id.to_string(),
            sequence,
        },
    })
}

/// Replaces eve's remote parent lineage while preserving unrelated baggage.
pub fn write_forwarded_parent_session_baggage(
    value: Option<&str>,
    parent: Option<&SessionParent>,
) -> Result<Option<String>, BaggageOverflow> {
    let member =
        parent.map(|p| encode_uri_component(&serde_json::to_string(p).expect("parent serializes")));
    replace_baggage_member(value, EVE_PARENT_SESSION_KEY, member.as_deref())
}

/// Reads eve's audience member without interpreting unrelated baggage.
pub fn read_forwarded_audience_baggage(value: Option<&str>) -> ForwardedTraceBaggage {
    let member = match read_baggage_member(value, EVE_AUDIENCE_KEY) {
        BaggageRead::Absent => return BaggageRead::Absent,
        BaggageRead::Malformed => return BaggageRead::Malformed,
        BaggageRead::Value(m) => m,
    };
    let Some(origin_audience) = ChannelAudience::parse(&member.value) else {
        return BaggageRead::Malformed;
    };
    if member.properties.len() != 1 || member.properties[0].key != CEILING_PROPERTY_KEY {
        return BaggageRead::Malformed;
    }
    let Some(ceiling) = member.properties[0]
        .value
        .as_deref()
        .and_then(parse_ceiling)
    else {
        return BaggageRead::Malformed;
    };
    BaggageRead::Value(ForwardedTraceAssertion {
        ceiling,
        origin_audience,
    })
}

/// Replaces any authored eve audience member while preserving unrelated baggage entries.
pub fn write_forwarded_audience_baggage(
    value: Option<&str>,
    assertion: Option<&ForwardedTraceAssertion>,
) -> Result<Option<String>, BaggageOverflow> {
    let member = assertion.map(|a| {
        format!(
            "{};{CEILING_PROPERTY_KEY}={}",
            a.origin_audience.as_str(),
            format_trace_content_ceiling(a.ceiling)
        )
    });
    replace_baggage_member(value, EVE_AUDIENCE_KEY, member.as_deref())
}

/// Recognized members are singular; malformed or oversized input fails closed.
pub fn read_baggage_member(value: Option<&str>, key: &str) -> BaggageRead<BaggageMember> {
    let Some(value) = value else {
        return BaggageRead::Absent;
    };
    if value.len() > MAX_BAGGAGE_BYTES {
        return BaggageRead::Malformed;
    }
    let members: Vec<&str> = baggage_members(value)
        .into_iter()
        .filter(|m| baggage_key(m) == key)
        .collect();
    if members.is_empty() {
        return BaggageRead::Absent;
    }
    if members.len() != 1 {
        return BaggageRead::Malformed;
    }
    let mut segments = members[0].split(';');
    let head = segments.next().unwrap_or("");
    let Some(pair) = parse_pair(head) else {
        return BaggageRead::Malformed;
    };
    let Some(value) = pair.value else {
        return BaggageRead::Malformed;
    };
    let mut properties = Vec::new();
    for segment in segments {
        match parse_pair(segment) {
            Some(property) => properties.push(property),
            None => return BaggageRead::Malformed,
        }
    }
    BaggageRead::Value(BaggageMember { value, properties })
}

/// Replaces a member with an encoded value and optional properties; `None` removes it.
pub fn replace_baggage_member(
    value: Option<&str>,
    key: &str,
    member: Option<&str>,
) -> Result<Option<String>, BaggageOverflow> {
    let retained: Vec<&str> = baggage_members(value.unwrap_or(""))
        .into_iter()
        .filter(|m| baggage_key(m) != key)
        .collect();
    match member {
        Some(member) => {
            let mut parts: Vec<String> = retained.iter().map(|s| s.to_string()).collect();
            parts.push(format!("{key}={member}"));
            let result = parts.join(",");
            if result.len() > MAX_BAGGAGE_BYTES {
                return Err(BaggageOverflow);
            }
            Ok(Some(result))
        }
        None => {
            let result = retained.join(",");
            Ok(if result.is_empty() {
                None
            } else {
                Some(result)
            })
        }
    }
}

fn baggage_members(value: &str) -> Vec<&str> {
    value
        .split(',')
        .map(trim_ows)
        .filter(|m| !m.is_empty())
        .collect()
}

fn is_token_char(c: char) -> bool {
    matches!(
        c,
        '!' | '#' | '$' | '%' | '&' | '\'' | '*' | '+' | '-' | '.' | '^' | '_' | '`' | '|' | '~'
    ) || c.is_ascii_alphanumeric()
}

fn parse_pair(segment: &str) -> Option<BaggageProperty> {
    let separator = segment.find('=');
    let key = trim_ows(match separator {
        Some(i) => &segment[..i],
        None => segment,
    });
    if key.is_empty() || !key.chars().all(is_token_char) {
        return None;
    }
    let Some(i) = separator else {
        return Some(BaggageProperty {
            key: key.to_string(),
            value: None,
        });
    };
    let value = trim_ows(&segment[i + 1..]);
    let allowed = |b: u8| {
        b == 0x21
            || (0x23..=0x2b).contains(&b)
            || (0x2d..=0x3a).contains(&b)
            || (0x3c..=0x5b).contains(&b)
            || (0x5d..=0x7e).contains(&b)
    };
    if !value.bytes().all(allowed) {
        return None;
    }
    // Reject '%' not followed by two hex digits.
    let bytes = value.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len()
                || !bytes[i + 1].is_ascii_hexdigit()
                || !bytes[i + 2].is_ascii_hexdigit()
            {
                return None;
            }
            i += 3;
        } else {
            i += 1;
        }
    }
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            decoded.push(u8::from_str_radix(&value[i + 1..i + 3], 16).expect("validated hex"));
            i += 3;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    Some(BaggageProperty {
        key: key.to_string(),
        value: Some(String::from_utf8_lossy(&decoded).into_owned()),
    })
}

fn parse_ceiling(value: &str) -> Option<TraceContentCeiling> {
    let bytes = value.as_bytes();
    if bytes.len() != 4 || bytes[0] != b'i' || bytes[2] != b'o' {
        return None;
    }
    let flag = |b: u8| match b {
        b'0' => Some(false),
        b'1' => Some(true),
        _ => None,
    };
    Some(TraceContentCeiling {
        record_inputs: flag(bytes[1])?,
        record_outputs: flag(bytes[3])?,
    })
}

fn trim_ows(value: &str) -> &str {
    value.trim_matches(|c| c == '\t' || c == ' ')
}

fn baggage_key(member: &str) -> &str {
    let pair = member.split(';').next().unwrap_or("");
    let key = match pair.find('=') {
        Some(i) => &pair[..i],
        None => pair,
    };
    key.trim()
}

// ---------------------------------------------------------------------------------------------
// Conversation id baggage (`tracing/conversation-context.ts`)
// ---------------------------------------------------------------------------------------------

const CONVERSATION_ID_BAGGAGE_KEY: &str = "eve.conversation.id";
const MAX_CONVERSATION_ID_BYTES: usize = 1024;

/// Validates an indexed correlation id: non-empty, at most 1024 bytes, no control or line
/// separator characters.
pub fn read_conversation_id(value: Option<&str>) -> Option<String> {
    let value = value?;
    if value.is_empty() || value.len() > MAX_CONVERSATION_ID_BYTES {
        return None;
    }
    let has_forbidden = value
        .chars()
        .any(|c| matches!(c as u32, 0x0000..=0x001f | 0x007f..=0x009f | 0x2028 | 0x2029));
    if has_forbidden {
        return None;
    }
    Some(value.to_string())
}

/// Reads the `eve.conversation.id` baggage member.
pub fn read_conversation_baggage(value: Option<&str>) -> Option<String> {
    match read_baggage_member(value, CONVERSATION_ID_BAGGAGE_KEY) {
        BaggageRead::Value(member) => read_conversation_id(Some(&member.value)),
        _ => None,
    }
}

/// Writes the `eve.conversation.id` baggage member, leaving `value` untouched when the id is
/// invalid or the baggage would overflow.
pub fn write_conversation_baggage(
    value: Option<&str>,
    conversation_id: Option<&str>,
) -> Option<String> {
    match read_conversation_id(conversation_id) {
        None => value.map(str::to_string),
        Some(id) => replace_baggage_member(
            value,
            CONVERSATION_ID_BAGGAGE_KEY,
            Some(&crate::routes::encode_uri_component(&id)),
        )
        .unwrap_or_else(|_| value.map(str::to_string)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn public_outputs() -> ForwardedTraceAssertion {
        ForwardedTraceAssertion {
            ceiling: TraceContentCeiling {
                record_inputs: false,
                record_outputs: true,
            },
            origin_audience: ChannelAudience::Public,
        }
    }
    fn parent() -> SessionParent {
        SessionParent {
            call_id: "call-1".into(),
            root_session_id: "root-session".into(),
            session_id: "parent-session".into(),
            turn: SessionTurn {
                id: "turn-1".into(),
                sequence: 2,
            },
        }
    }

    #[test]
    fn uses_the_same_wire_rules_for_every_key() {
        for key in ["eve.audience", "eve.conversation.id"] {
            assert_eq!(
                read_baggage_member(
                    Some(&format!("{key} = public%2Fone+two ; flag ; source=a%3Db")),
                    key
                ),
                BaggageRead::Value(BaggageMember {
                    value: "public/one+two".into(),
                    properties: vec![
                        BaggageProperty {
                            key: "flag".into(),
                            value: None
                        },
                        BaggageProperty {
                            key: "source".into(),
                            value: Some("a=b".into())
                        }
                    ],
                })
            );
            assert_eq!(
                read_baggage_member(Some(&format!("{key}=a,{key}=a")), key),
                BaggageRead::Malformed
            );
            assert_eq!(
                read_baggage_member(Some(&format!("{key}=%ZZ")), key),
                BaggageRead::Malformed
            );
            assert_eq!(
                read_baggage_member(Some(&format!("{key}=value\n")), key),
                BaggageRead::Malformed
            );
            assert_eq!(
                read_baggage_member(
                    Some(&format!("{key}=value,vendor={}", "a".repeat(8192))),
                    key
                ),
                BaggageRead::Malformed
            );
            assert_eq!(
                read_baggage_member(Some(&format!("{key}=%FF")), key),
                BaggageRead::Value(BaggageMember {
                    value: "\u{fffd}".into(),
                    properties: vec![]
                })
            );
            assert_eq!(
                read_baggage_member(Some(&format!("{key}=%EF%BB%BFvalue")), key),
                BaggageRead::Value(BaggageMember {
                    value: "\u{feff}value".into(),
                    properties: vec![]
                })
            );
        }
    }

    #[test]
    fn decodes_audience_and_property_values_before_applying_the_policy_schema() {
        assert_eq!(
            read_forwarded_audience_baggage(Some("eve.audience=%70ublic;ceiling=%691o0")),
            BaggageRead::Value(ForwardedTraceAssertion {
                origin_audience: ChannelAudience::Public,
                ceiling: TraceContentCeiling {
                    record_inputs: true,
                    record_outputs: false
                },
            })
        );
    }

    #[test]
    fn reads_an_origin_audience_with_its_ceiling() {
        for (audience, inputs, outputs) in [
            (ChannelAudience::Public, true, true),
            (ChannelAudience::Private, true, false),
            (ChannelAudience::Unknown, false, false),
        ] {
            let header = format!(
                "vendor=value,eve.audience={};ceiling=i{}o{}",
                audience.as_str(),
                u8::from(inputs),
                u8::from(outputs)
            );
            assert_eq!(
                read_forwarded_audience_baggage(Some(&header)),
                BaggageRead::Value(ForwardedTraceAssertion {
                    ceiling: TraceContentCeiling {
                        record_inputs: inputs,
                        record_outputs: outputs
                    },
                    origin_audience: audience
                })
            );
        }
        assert_eq!(
            read_forwarded_audience_baggage(Some(
                "vendor=value\t,\t eve.audience \t=\t private \t;\t ceiling \t=\t i1o0 \t"
            )),
            BaggageRead::Value(ForwardedTraceAssertion {
                ceiling: TraceContentCeiling {
                    record_inputs: true,
                    record_outputs: false
                },
                origin_audience: ChannelAudience::Private
            })
        );
        for value in [None, Some("vendor=value"), Some("eve.capture=i1o1")] {
            assert_eq!(read_forwarded_audience_baggage(value), BaggageRead::Absent);
        }
        for value in [
            "eve.audience=public",
            "eve.audience=private",
            "eve.audience=public,eve.audience=public;ceiling=i1o1",
            "eve.audience=public;ceiling=i1o1,eve.audience=private;ceiling=i0o0",
            "eve.audience=public;ceiling=i1o1;vendor=yes",
            "eve.audience=public;vendor=yes",
            "eve.audience=public;ceiling=i1o1;ceiling=i0o0",
            "eve.audience=public;ceiling=i2o1",
            "eve.audience=public;ceiling=o1i1",
            "eve.audience=public;ceiling=drop",
            "eve.audience=everyone;ceiling=i1o1",
            "eve.audience=public;ceiling",
            "eve.audience=public;bad property=i1o1",
            "eve.audience",
            "eve.audience=public;ceiling=i1o1\n",
            "eve.audience=public;\u{000b}ceiling=i1o1",
            "eve.audience=public;\u{000c}ceiling=i1o1",
            "eve.audience=public;\u{00a0}ceiling=i1o1",
        ] {
            assert_eq!(
                read_forwarded_audience_baggage(Some(value)),
                BaggageRead::Malformed,
                "{value:?}"
            );
        }
    }

    #[test]
    fn preserves_the_assertion_at_the_byte_limit_and_rejects_overflow() {
        let assertion = "eve.audience=public;ceiling=i0o1";
        let baggage = format!(
            "vendor={}",
            "a".repeat(8192 - assertion.len() - "vendor=,".len())
        );
        let result = write_forwarded_audience_baggage(Some(&baggage), Some(&public_outputs()))
            .unwrap()
            .unwrap();
        assert_eq!(result.len(), 8192);
        assert_eq!(
            read_forwarded_audience_baggage(Some(&result)),
            BaggageRead::Value(public_outputs())
        );
        assert_eq!(
            write_forwarded_audience_baggage(Some(&format!("{baggage}a")), Some(&public_outputs())),
            Err(BaggageOverflow)
        );
        assert_eq!(
            write_forwarded_audience_baggage(
                Some(&format!("{baggage}\u{e9}")),
                Some(&public_outputs())
            ),
            Err(BaggageOverflow)
        );
    }

    #[test]
    fn preserves_unrelated_entries_and_replaces_authored_eve_assertions() {
        assert_eq!(
            write_forwarded_audience_baggage(
                Some("first=1,eve.audience=private;ceiling=i1o1,second=2"),
                Some(&public_outputs())
            )
            .unwrap(),
            Some("first=1,second=2,eve.audience=public;ceiling=i0o1".into())
        );
        assert_eq!(
            write_forwarded_audience_baggage(
                Some("eve.audience=public,eve.capture=i1o1"),
                Some(&public_outputs())
            )
            .unwrap(),
            Some("eve.capture=i1o1,eve.audience=public;ceiling=i0o1".into())
        );
        assert_eq!(
            write_forwarded_audience_baggage(
                Some("eve.audience,vendor=value"),
                Some(&public_outputs())
            )
            .unwrap(),
            Some("vendor=value,eve.audience=public;ceiling=i0o1".into())
        );
        assert_eq!(
            write_forwarded_audience_baggage(
                Some("eve.audience;property=x,vendor=value"),
                Some(&public_outputs())
            )
            .unwrap(),
            Some("vendor=value,eve.audience=public;ceiling=i0o1".into())
        );
        assert_eq!(
            write_forwarded_audience_baggage(
                Some("eve.audience=public;ceiling=i1o1,vendor=value"),
                None
            )
            .unwrap(),
            Some("vendor=value".into())
        );
        assert_eq!(
            write_forwarded_audience_baggage(Some("eve.audience=public;ceiling=i1o1"), None)
                .unwrap(),
            None
        );
    }

    #[test]
    fn round_trips_lineage_while_preserving_unrelated_members() {
        let baggage = write_forwarded_parent_session_baggage(Some("vendor=value"), Some(&parent()))
            .unwrap()
            .unwrap();
        assert!(baggage.contains("vendor=value"));
        assert_eq!(
            read_forwarded_parent_session_baggage(Some(&baggage)),
            BaggageRead::Value(parent())
        );
        for value in [None, Some("vendor=value")] {
            assert_eq!(
                read_forwarded_parent_session_baggage(value),
                BaggageRead::Absent
            );
        }
        let encoded =
            |v: serde_json::Value| encode_uri_component(&serde_json::to_string(&v).unwrap());
        let mut empty_call = serde_json::to_value(parent()).unwrap();
        empty_call["callId"] = serde_json::Value::String(String::new());
        let mut no_sequence = serde_json::to_value(parent()).unwrap();
        no_sequence["turn"] = serde_json::json!({"id": "turn-1"});
        for value in [
            "eve.parent_session=not-json".to_string(),
            format!("eve.parent_session={}", encoded(empty_call)),
            format!("eve.parent_session={}", encoded(no_sequence)),
            format!(
                "eve.parent_session={};extra=yes",
                encoded(serde_json::to_value(parent()).unwrap())
            ),
        ] {
            assert_eq!(
                read_forwarded_parent_session_baggage(Some(&value)),
                BaggageRead::Malformed,
                "{value}"
            );
        }
    }
}
