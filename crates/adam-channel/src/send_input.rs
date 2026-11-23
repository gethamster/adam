//! Shorthand input normalization (`channel/send-input.ts`).

use adam_protocol::attachments::serialize_url_file_part;
use adam_protocol::{FileData, InputResponse, JsonObject, UserContent, UserContentPart};

/// Payload accepted by channel-address `deliver` and route-level sends (`SendPayload`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SendPayload {
    pub message: Option<UserContent>,
    pub input_responses: Option<Vec<InputResponse>>,
    /// Context strings contributed by the channel; each is appended as a user message before
    /// the delivery message and persisted across the session.
    pub context: Option<Vec<String>>,
    pub history: Option<Vec<adam_protocol::SessionHistoryMessage>>,
    /// Run-scoped JSON schema the turn's result must match.
    pub output_schema: Option<JsonObject>,
    /// Channel-specific extra fields forwarded to the adapter's `deliver` hook.
    pub extra: JsonObject,
}

/// Shorthand input forms accepted by channel and session sends.
#[derive(Clone, Debug, PartialEq)]
pub enum SendInput {
    Text(String),
    Content(UserContent),
    Payload(SendPayload),
}

impl From<&str> for SendInput {
    fn from(value: &str) -> Self {
        SendInput::Text(value.to_string())
    }
}
impl From<String> for SendInput {
    fn from(value: String) -> Self {
        SendInput::Text(value)
    }
}
impl From<UserContent> for SendInput {
    fn from(value: UserContent) -> Self {
        SendInput::Content(value)
    }
}
impl From<SendPayload> for SendInput {
    fn from(value: SendPayload) -> Self {
        SendInput::Payload(value)
    }
}

/// Normalizes the shorthand input forms (`normalizeSendInput`).
pub fn normalize_send_input(input: impl Into<SendInput>) -> SendPayload {
    match input.into() {
        SendInput::Text(text) => SendPayload {
            message: Some(UserContent::text(text)),
            ..Default::default()
        },
        SendInput::Content(content) => SendPayload {
            message: Some(content),
            ..Default::default()
        },
        SendInput::Payload(payload) => payload,
    }
}

/// Serializes non-data URL file parts before input crosses the durable boundary
/// (`serializeUrlFilePartsInMessage`).
pub fn serialize_url_file_parts_in_message(message: UserContent) -> UserContent {
    match message {
        UserContent::Text(text) => UserContent::Text(text),
        UserContent::Parts(parts) => UserContent::Parts(
            parts
                .into_iter()
                .map(|part| match part {
                    UserContentPart::File {
                        data: FileData::Url(url),
                        filename,
                        media_type,
                        provider_options,
                    } if url.scheme() != "data" => UserContentPart::File {
                        data: FileData::Text(serialize_url_file_part(&url)),
                        filename,
                        media_type,
                        provider_options,
                    },
                    other => other,
                })
                .collect(),
        ),
    }
}

/// `serialize_url_file_parts_in_message` over an optional message.
pub fn serialize_url_file_parts_in_optional_message(
    message: Option<UserContent>,
) -> Option<UserContent> {
    message.map(serialize_url_file_parts_in_message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_shorthand_forms() {
        assert_eq!(
            normalize_send_input("hi").message,
            Some(UserContent::text("hi"))
        );
        let payload = SendPayload {
            context: Some(vec!["c".into()]),
            ..Default::default()
        };
        assert_eq!(normalize_send_input(payload.clone()), payload);
    }

    #[test]
    fn serializes_remote_url_file_parts_only() {
        let message = UserContent::Parts(vec![
            UserContentPart::File {
                data: FileData::Url(url::Url::parse("https://example.com/a.png").unwrap()),
                filename: None,
                media_type: "image/png".into(),
                provider_options: None,
            },
            UserContentPart::File {
                data: FileData::Url(url::Url::parse("data:text/plain;base64,aGk=").unwrap()),
                filename: None,
                media_type: "text/plain".into(),
                provider_options: None,
            },
        ]);
        let UserContent::Parts(parts) = serialize_url_file_parts_in_message(message) else {
            panic!("parts");
        };
        assert!(
            matches!(&parts[0], UserContentPart::File { data: FileData::Text(t), .. } if t == "eve-url:https://example.com/a.png")
        );
        assert!(matches!(
            &parts[1],
            UserContentPart::File {
                data: FileData::Url(_),
                ..
            }
        ));
    }
}
