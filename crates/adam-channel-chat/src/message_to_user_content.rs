//! Converts a Chat SDK [`Message`] into the input shape `chat_channel().send` accepts
//! (`public/channels/chat-sdk/messageToUserContent.ts`).

use adam_chat_adapter::Message;
use adam_protocol::user_content::{FileData, UserContent, UserContentPart};
use url::Url;

/// Returns `message.text` when the message has no attachments. When attachments are present,
/// returns a `UserContent::Parts` array: the text (when non-empty) followed by one `file` part
/// per attachment that exposes a URL. Attachments without a URL are skipped, and a message whose
/// only attachments lack URLs falls back to `message.text`.
pub fn message_to_user_content(message: &Message) -> UserContent {
    if message.attachments.is_empty() {
        return UserContent::Text(message.text.clone());
    }

    let mut parts = Vec::new();
    if !message.text.is_empty() {
        parts.push(UserContentPart::Text {
            text: message.text.clone(),
            provider_options: None,
        });
    }
    for attachment in &message.attachments {
        let Some(url) = attachment.url.as_deref() else {
            continue;
        };
        let Ok(url) = Url::parse(url) else { continue };
        parts.push(UserContentPart::File {
            data: FileData::Url(url),
            filename: attachment.name.clone(),
            media_type: attachment
                .mime_type
                .clone()
                .unwrap_or_else(|| "application/octet-stream".to_string()),
            provider_options: None,
        });
    }
    if parts.is_empty() {
        UserContent::Text(message.text.clone())
    } else {
        UserContent::Parts(parts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_chat_adapter::{Attachment, AttachmentType};

    fn message(text: &str, attachments: Vec<Attachment>) -> Message {
        Message {
            text: text.to_string(),
            attachments,
            ..Default::default()
        }
    }

    #[test]
    fn returns_plain_text_when_there_are_no_attachments() {
        assert_eq!(
            message_to_user_content(&message("just text", vec![])),
            UserContent::Text("just text".into())
        );
    }

    #[test]
    fn builds_text_and_file_parts_when_attachments_have_urls() {
        let content = message_to_user_content(&message(
            "see attached",
            vec![Attachment {
                kind: AttachmentType::File,
                name: Some("a.pdf".into()),
                mime_type: Some("application/pdf".into()),
                size: None,
                url: Some("https://example.com/a.pdf".into()),
            }],
        ));
        let UserContent::Parts(parts) = content else {
            panic!("expected parts");
        };
        assert_eq!(parts.len(), 2);
        assert!(matches!(&parts[0], UserContentPart::Text { text, .. } if text == "see attached"));
        assert!(
            matches!(&parts[1], UserContentPart::File { filename: Some(name), .. } if name == "a.pdf")
        );
    }

    #[test]
    fn skips_attachments_without_a_url_keeping_the_text_part() {
        let content = message_to_user_content(&message(
            "no url",
            vec![Attachment {
                kind: AttachmentType::Image,
                name: Some("pasted".into()),
                mime_type: None,
                size: None,
                url: None,
            }],
        ));
        assert_eq!(
            content,
            UserContent::Parts(vec![UserContentPart::Text {
                text: "no url".into(),
                provider_options: None,
            }])
        );
    }

    #[test]
    fn falls_back_to_text_when_there_are_no_usable_parts() {
        let content = message_to_user_content(&message(
            "",
            vec![Attachment {
                kind: AttachmentType::Image,
                name: Some("pasted".into()),
                mime_type: None,
                size: None,
                url: None,
            }],
        ));
        assert_eq!(content, UserContent::Text(String::new()));
    }
}
