//! Stream the existing journal envelope without buffering its private byte arrays as Serde Content.
use super::{PublicationRecord, SessionJournalRecord, SessionNativePublicationRecord};
use serde::Deserialize;
use serde::de::{MapAccess, Visitor, value::MapAccessDeserializer};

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

pub(super) fn decode(bytes: &[u8]) -> Result<SessionJournalRecord, serde_json::Error> {
    // The owning encoder writes the discriminator first. Arbitrary JSON field order and
    // malformed-input behavior still use the same canonical strict deserializer.
    match serde_json::from_slice::<StreamingRecord>(bytes) {
        Ok(record) => Ok(record.0),
        Err(_) => serde_json::from_slice(bytes),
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
}
