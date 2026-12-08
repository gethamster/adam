//! Stream the existing journal envelope without buffering its private byte arrays as Serde Content.
//!
//! New `Publication` records are written in a compact binary frame (`COMPACT_MAGIC`) that stores
//! raw `binding`, `transition` (deduplicated when its `source` matches `binding`), and `appends`
//! chunks directly instead of expanding every byte into a JSON array of decimal integers (~3.6x
//! bloat). Legacy JSON records (starting with `{`) continue to decode through the strict JSON
//! deserializer.
use super::{
    PublicationKey, PublicationReceipt, PublicationRecord, PublicationStoredAppend,
    SessionJournalRecord, SessionNativePublicationRecord,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde::de::{MapAccess, Visitor, value::MapAccessDeserializer};

const COMPACT_MAGIC: &[u8; 8] = b"\x00ADAMJR1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CompactPublicationHeader {
    version: u32,
    key: PublicationKey,
    close: Vec<String>,
    receipt: PublicationReceipt,
    append_names: Vec<String>,
}

fn push_len_prefixed(out: &mut Vec<u8>, slice: &[u8]) -> Result<(), String> {
    let len = u32::try_from(slice.len()).map_err(|_| "journal field exceeds u32".to_string())?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(slice);
    Ok(())
}

fn read_u32(bytes: &[u8], cursor: &mut usize) -> Result<usize, String> {
    let end = cursor
        .checked_add(4)
        .filter(|&end| end <= bytes.len())
        .ok_or_else(|| "truncated compact journal header".to_string())?;
    let val = u32::from_le_bytes(bytes[*cursor..end].try_into().unwrap()) as usize;
    *cursor = end;
    Ok(val)
}

fn read_slice<'a>(bytes: &'a [u8], cursor: &mut usize) -> Result<&'a [u8], String> {
    let len = read_u32(bytes, cursor)?;
    let end = cursor
        .checked_add(len)
        .filter(|&end| end <= bytes.len())
        .ok_or_else(|| "truncated compact journal payload".to_string())?;
    let slice = &bytes[*cursor..end];
    *cursor = end;
    Ok(slice)
}

/// Detects the exact canonical `{"terminal":<T>,"source":<binding>}` layout produced by
/// `SessionPublicationTransition` so `<binding>` is not stored twice on disk.
fn split_dedup_transition<'a>(transition: &'a [u8], binding: &[u8]) -> Option<&'a [u8]> {
    const PREFIX: &[u8] = b"{\"terminal\":";
    const MID: &[u8] = b",\"source\":";
    const SUFFIX: &[u8] = b"}";
    let rest = transition.strip_prefix(PREFIX)?;
    let rest = rest.strip_suffix(SUFFIX)?;
    let rest = rest.strip_suffix(binding)?;
    rest.strip_suffix(MID)
}

pub(super) fn encode(record: &SessionJournalRecord) -> Result<Bytes, String> {
    let SessionJournalRecord::Publication(pub_rec) = record else {
        return serde_json::to_vec(record)
            .map(Bytes::from)
            .map_err(|e| e.to_string());
    };
    let header = CompactPublicationHeader {
        version: pub_rec.version,
        key: pub_rec.key.clone(),
        close: pub_rec.close.clone(),
        receipt: pub_rec.receipt.clone(),
        append_names: pub_rec.appends.iter().map(|a| a.name.clone()).collect(),
    };
    let header_bytes = serde_json::to_vec(&header).map_err(|e| e.to_string())?;
    let dedup_terminal = split_dedup_transition(&pub_rec.transition, &pub_rec.binding);
    let transition_stored_len = dedup_terminal.map_or(pub_rec.transition.len(), |t| t.len());
    let appends_len: usize = pub_rec
        .appends
        .iter()
        .map(|a| 4 + a.chunks.iter().map(|c| 4 + c.len()).sum::<usize>())
        .sum();
    let mut out = Vec::with_capacity(
        COMPACT_MAGIC.len()
            + 4
            + header_bytes.len()
            + 4
            + pub_rec.binding.len()
            + 1
            + 4
            + transition_stored_len
            + appends_len,
    );
    out.extend_from_slice(COMPACT_MAGIC);
    push_len_prefixed(&mut out, &header_bytes)?;
    push_len_prefixed(&mut out, &pub_rec.binding)?;
    if let Some(terminal_slice) = dedup_terminal {
        out.push(1u8);
        push_len_prefixed(&mut out, terminal_slice)?;
    } else {
        out.push(0u8);
        push_len_prefixed(&mut out, &pub_rec.transition)?;
    }
    for append in &pub_rec.appends {
        let count = u32::try_from(append.chunks.len())
            .map_err(|_| "append chunk count exceeds u32".to_string())?;
        out.extend_from_slice(&count.to_le_bytes());
        for chunk in &append.chunks {
            push_len_prefixed(&mut out, chunk)?;
        }
    }
    Ok(Bytes::from(out))
}

fn decode_compact(bytes: &[u8]) -> Result<SessionJournalRecord, String> {
    let mut cursor = COMPACT_MAGIC.len();
    let header_bytes = read_slice(bytes, &mut cursor)?;
    let header: CompactPublicationHeader =
        serde_json::from_slice(header_bytes).map_err(|e| e.to_string())?;
    let binding = read_slice(bytes, &mut cursor)?.to_vec();
    if cursor >= bytes.len() {
        return Err("truncated compact journal transition flag".into());
    }
    let dedup_flag = bytes[cursor];
    cursor += 1;
    let transition_raw = read_slice(bytes, &mut cursor)?;
    let transition = match dedup_flag {
        0 => transition_raw.to_vec(),
        1 => {
            let mut full =
                Vec::with_capacity(12 + transition_raw.len() + 10 + binding.len() + 1);
            full.extend_from_slice(b"{\"terminal\":");
            full.extend_from_slice(transition_raw);
            full.extend_from_slice(b",\"source\":");
            full.extend_from_slice(&binding);
            full.push(b'}');
            full
        }
        other => return Err(format!("unknown compact journal transition flag {other}")),
    };
    let mut appends = Vec::with_capacity(header.append_names.len());
    for name in header.append_names {
        let count = read_u32(bytes, &mut cursor)?;
        let mut chunks = Vec::with_capacity(count);
        for _ in 0..count {
            chunks.push(read_slice(bytes, &mut cursor)?.to_vec());
        }
        appends.push(PublicationStoredAppend { name, chunks });
    }
    if cursor != bytes.len() {
        return Err("trailing bytes in compact journal record".into());
    }
    Ok(SessionJournalRecord::Publication(PublicationRecord {
        version: header.version,
        key: header.key,
        binding,
        transition,
        appends,
        close: header.close,
        receipt: header.receipt,
    }))
}

struct StreamingRecord(SessionJournalRecord);
impl<'de> Deserialize<'de> for StreamingRecord {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Envelope;
        impl<'de> Visitor<'de> for Envelope {
            type Value = StreamingRecord;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a Session journal record with its discriminator first")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                if map.next_key::<String>()?.as_deref() != Some("recordKind") {
                    return Err(serde::de::Error::custom(
                        "journal discriminator is not first",
                    ));
                }
                let kind: String = map.next_value()?;
                let fields = MapAccessDeserializer::new(map);
                let record = match kind.as_str() {
                    "publication" => {
                        SessionJournalRecord::Publication(PublicationRecord::deserialize(fields)?)
                    }
                    "native-start" => SessionJournalRecord::NativeStart(
                        SessionNativePublicationRecord::deserialize(fields)?,
                    ),
                    "native-ingress" => SessionJournalRecord::NativeIngress(
                        SessionNativePublicationRecord::deserialize(fields)?,
                    ),
                    "native-terminal" => SessionJournalRecord::NativeTerminal(
                        SessionNativePublicationRecord::deserialize(fields)?,
                    ),
                    _ => {
                        return Err(serde::de::Error::unknown_variant(
                            &kind,
                            &[
                                "publication",
                                "native-start",
                                "native-ingress",
                                "native-terminal",
                            ],
                        ));
                    }
                };
                Ok(StreamingRecord(record))
            }
        }
        deserializer.deserialize_map(Envelope)
    }
}

pub(super) fn decode(bytes: &[u8]) -> Result<SessionJournalRecord, String> {
    if bytes.starts_with(COMPACT_MAGIC) {
        return decode_compact(bytes);
    }
    // The owning encoder writes the discriminator first. Arbitrary JSON field order and
    // malformed-input behavior still use the same canonical strict deserializer.
    match serde_json::from_slice::<StreamingRecord>(bytes) {
        Ok(record) => Ok(record.0),
        Err(_) => serde_json::from_slice(bytes).map_err(|e| e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn streaming_preserves_all_families_field_order_and_strict_rejections() {
        let key = json!({"step_id":"step","attempt":1,"ordinal":0});
        let mut values = vec![
            json!({"recordKind":"publication","version":1,"key":key,"binding":[0,255],"transition":[1,254],"appends":[],"close":[],"receipt":{"key":key,"committed_attempt":1,"receipt_index":0,"ranges":[]}}),
        ];
        for kind in ["native-start", "native-ingress", "native-terminal"] {
            values.push(json!({"recordKind":kind,"version":1,"event_id":"event","event_slot":1,"receipt_index":0,"registered":[],"appends":[],"ranges":[],"close":[]}));
        }
        for value in values {
            let canonical: SessionJournalRecord = serde_json::from_value(value).unwrap();
            let bytes = serde_json::to_vec(&canonical).unwrap();
            assert_eq!(decode(&bytes).unwrap(), canonical);
            // A reordered current-format record must keep the same accepted meaning.
            let value = serde_json::to_value(&canonical).unwrap();
            let mut fields = value.as_object().unwrap().clone();
            let kind = fields.remove("recordKind").unwrap();
            let body = serde_json::to_string(&fields).unwrap();
            let reordered = format!("{},\"recordKind\":{}}}", &body[..body.len() - 1], kind);
            assert_eq!(decode(reordered.as_bytes()).unwrap(), canonical);
            for suffix in [
                ",\"unexpected\":0}",
                ",\"version\":1}",
                ",\"recordKind\":\"publication\"}",
                "} trailing",
            ] {
                let mut bad = bytes[..bytes.len() - 1].to_vec();
                bad.extend_from_slice(suffix.as_bytes());
                assert!(serde_json::from_slice::<SessionJournalRecord>(&bad).is_err());
                assert!(decode(&bad).is_err());
            }
        }
        for invalid in [
            b"null".as_slice(),
            b"{}",
            b"{\"recordKind\":7}",
            b"{\"recordKind\":\"unknown\"}",
            b"{\"recordKind\":\"publication\",\"binding\":[256]}",
        ] {
            assert!(decode(invalid).is_err());
        }
    }

    #[test]
    fn compact_publication_framing_round_trips_and_deduplicates_transition_source() {
        let key = PublicationKey {
            step_id: "step-1".into(),
            attempt: Some(1),
            ordinal: 3,
        };
        let binding = format!("{{\"schema\":1,\"payload\":\"{}\"}}", "x".repeat(4096)).into_bytes();
        let mut transition = Vec::new();
        transition.extend_from_slice(b"{\"terminal\":{\"started\":true},\"source\":");
        transition.extend_from_slice(&binding);
        transition.push(b'}');
        let record = SessionJournalRecord::Publication(PublicationRecord {
            version: 1,
            key: key.clone(),
            binding: binding.clone(),
            transition,
            appends: vec![PublicationStoredAppend {
                name: "default".into(),
                chunks: vec![b"chunk-a".to_vec(), b"chunk-b".to_vec()],
            }],
            close: vec!["default".into()],
            receipt: PublicationReceipt {
                key,
                committed_attempt: 1,
                receipt_index: 0,
                ranges: vec![],
            },
        });
        let encoded = encode(&record).unwrap();
        assert!(encoded.starts_with(COMPACT_MAGIC));
        assert!(
            encoded.len() < binding.len() + 512,
            "expected deduplicated compact frame, got {} bytes for {} byte binding",
            encoded.len(),
            binding.len()
        );
        assert_eq!(decode(&encoded).unwrap(), record);
    }
}
