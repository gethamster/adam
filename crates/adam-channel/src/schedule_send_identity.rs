//! Send keys allocated by one verified occurrence, before its send futures are polled.

use std::collections::BTreeMap;

use adam_protocol::JsonValue;
use adam_protocol::user_content::{FileData, TaggedFileData, UserContent, UserContentPart};
use parking_lot::Mutex;
use sha2::{Digest, Sha256};

use crate::BoxError;

pub(super) struct OccurrenceSendKeys {
    execution_id: String,
    repeats: Mutex<BTreeMap<(String, String, String), u64>>,
}

impl OccurrenceSendKeys {
    pub(super) fn new(execution_id: String) -> Self {
        Self {
            execution_id,
            repeats: Mutex::new(BTreeMap::new()),
        }
    }

    pub(super) fn next(
        &self,
        channel: &str,
        target: &JsonValue,
        message: &UserContent,
    ) -> Result<String, BoxError> {
        let digest = message_digest(message);
        let slot = (
            channel.to_string(),
            serde_json::to_string(target)?,
            digest.clone(),
        );
        let repeat = {
            let mut repeats = self.repeats.lock();
            let repeat = repeats.get(&slot).copied().unwrap_or(0);
            let next = repeat
                .checked_add(1)
                .ok_or("Schedule send repeat ordinal overflow.")?;
            repeats.insert(slot, next);
            repeat
        };
        Ok(format!(
            "eve-occurrence:{}",
            hex::encode(Sha256::digest(serde_json::to_vec(&(
                &self.execution_id,
                digest,
                repeat
            ))?))
        ))
    }
}

pub(super) fn scheduled_token(
    schedule_id: &str,
    channel_token: Option<&str>,
    key: &str,
) -> Result<String, BoxError> {
    Ok(format!(
        "eve-scheduled-send:{}",
        hex::encode(Sha256::digest(serde_json::to_vec(&(
            schedule_id,
            channel_token,
            key
        ))?))
    ))
}

fn field(hash: &mut Sha256, bytes: &[u8]) {
    hash.update(bytes.len().to_string().as_bytes());
    hash.update(b":");
    hash.update(bytes);
}

fn file_data(hash: &mut Sha256, data: &FileData) {
    match data {
        FileData::Bytes(bytes) => {
            field(hash, b"bytes");
            field(hash, bytes);
        }
        FileData::Url(url) => {
            field(hash, b"url");
            field(hash, url.as_str().as_bytes());
        }
        FileData::Text(text) => {
            field(hash, b"encoded");
            field(hash, text.as_bytes());
        }
        // Native tagged values retain their type instead of passing through the wire serializer,
        // which would otherwise collapse raw bytes and encoded strings into the same value.
        FileData::Tagged(TaggedFileData::Data { data }) => {
            field(hash, b"data");
            file_data(hash, data);
        }
        FileData::Tagged(TaggedFileData::Text { text }) => {
            field(hash, b"text");
            field(hash, text.as_bytes());
        }
        FileData::Tagged(TaggedFileData::Url { url }) => {
            field(hash, b"tagged-url");
            field(hash, url.as_bytes());
        }
        FileData::Tagged(TaggedFileData::Reference { reference }) => {
            field(hash, b"reference");
            field(hash, reference.to_string().as_bytes());
        }
    }
}

fn text(hash: &mut Sha256, value: &str) {
    field(hash, b"text");
    field(hash, value.as_bytes());
}

fn message_digest(message: &UserContent) -> String {
    let mut hash = Sha256::new();
    match message {
        UserContent::Text(value) => text(&mut hash, value),
        UserContent::Parts(parts) => {
            for part in parts {
                match part {
                    UserContentPart::Text { text: value, .. } => text(&mut hash, value),
                    UserContentPart::File {
                        data,
                        filename,
                        media_type,
                        ..
                    } => {
                        field(&mut hash, b"file");
                        field(&mut hash, media_type.as_bytes());
                        field(&mut hash, filename.as_deref().unwrap_or("").as_bytes());
                        file_data(&mut hash, data);
                    }
                    UserContentPart::Image {
                        image, media_type, ..
                    } => {
                        field(&mut hash, b"image");
                        field(&mut hash, media_type.as_deref().unwrap_or("").as_bytes());
                        file_data(&mut hash, image);
                    }
                }
            }
        }
    }
    hex::encode(hash.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn file(data: FileData) -> UserContent {
        UserContent::Parts(vec![UserContentPart::File {
            data,
            filename: Some("report.pdf".into()),
            media_type: "application/pdf".into(),
            provider_options: None,
        }])
    }

    #[test]
    fn retry_fanout_order_does_not_change_target_slots_but_repeated_sends_are_distinct() {
        let first = OccurrenceSendKeys::new("occurrence".into());
        let a = first
            .next("outbox", &json!({"id":"A"}), &UserContent::text("digest"))
            .unwrap();
        let b = first
            .next("outbox", &json!({"id":"B"}), &UserContent::text("digest"))
            .unwrap();
        let repeat = first
            .next("outbox", &json!({"id":"A"}), &UserContent::text("digest"))
            .unwrap();
        let retry = OccurrenceSendKeys::new("occurrence".into());
        assert_eq!(
            b,
            retry
                .next("outbox", &json!({"id":"B"}), &UserContent::text("digest"))
                .unwrap()
        );
        assert_eq!(
            a,
            retry
                .next("outbox", &json!({"id":"A"}), &UserContent::text("digest"))
                .unwrap()
        );
        assert_eq!(
            repeat,
            retry
                .next("outbox", &json!({"id":"A"}), &UserContent::text("digest"))
                .unwrap()
        );
        assert_ne!(a, repeat);
        assert_ne!(
            a,
            OccurrenceSendKeys::new("other".into())
                .next("outbox", &json!({"id":"A"}), &UserContent::text("digest"))
                .unwrap()
        );
        assert_ne!(
            scheduled_token("schedule", Some("outbox:A"), &a).unwrap(),
            scheduled_token("schedule", Some("outbox:B"), &a).unwrap()
        );
        assert_ne!(
            scheduled_token("schedule", Some("outbox:A"), &a).unwrap(),
            scheduled_token("other", Some("outbox:A"), &a).unwrap()
        );
    }

    #[test]
    fn native_keys_match_the_frozen_utf8_and_recipient_vectors() {
        assert_eq!(
            message_digest(&UserContent::text("héllo")),
            "ded038644dfdd999d2fe6fbac0ce71150d54e64f47260d06dc218f08cd5ae435"
        );
        assert_eq!(
            OccurrenceSendKeys::new("occurrence".into())
                .next("outbox", &json!("A"), &UserContent::text("héllo"))
                .unwrap(),
            "eve-occurrence:ab88fe60c0fffb2e62ed0d58df22db6fbf88237d1e48a3a0a8f75cf74c9a72df"
        );
        assert_eq!(
            scheduled_token("schedule", Some("outbox:A"), "explicit").unwrap(),
            "eve-scheduled-send:e9098fea53fffa2955db6404f0a48c722f4caa57df3975f5e9226aae168e45cf"
        );
    }

    #[test]
    fn message_identity_preserves_original_bytes_and_length_boundaries() {
        assert_eq!(
            message_digest(&UserContent::text("héllo")),
            message_digest(&UserContent::Parts(vec![UserContentPart::Text {
                text: "héllo".into(),
                provider_options: None
            }]))
        );
        assert_ne!(
            message_digest(&file(FileData::Bytes(vec![1, 2, 3]))),
            message_digest(&file(FileData::Bytes(vec![1, 2, 4])))
        );
        assert_ne!(
            message_digest(&file(FileData::Text("AQID".into()))),
            message_digest(&file(FileData::Bytes(b"AQID".to_vec())))
        );
        assert_ne!(
            message_digest(&UserContent::Parts(vec![
                UserContentPart::Text {
                    text: "ab".into(),
                    provider_options: None
                },
                UserContentPart::Text {
                    text: "c".into(),
                    provider_options: None
                }
            ])),
            message_digest(&UserContent::Parts(vec![
                UserContentPart::Text {
                    text: "a".into(),
                    provider_options: None
                },
                UserContentPart::Text {
                    text: "bc".into(),
                    provider_options: None
                }
            ]))
        );
    }
}
