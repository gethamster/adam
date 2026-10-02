//! Transcript formatting and attachment media types (`evals/session-content.ts`).

use adam_protocol::message::{StreamEvent, StreamEventBody};

/// Formats the user and assistant messages observed in one eval session.
pub fn format_eval_transcript(events: &[StreamEvent]) -> String {
    let mut messages: Vec<String> = Vec::new();
    for event in events {
        match &event.body {
            StreamEventBody::MessageReceived(data) => {
                messages.push(format!("User:\n{}", data.message));
            }
            StreamEventBody::MessageCompleted(data) => {
                if let Some(message) = &data.message {
                    messages.push(format!("Assistant:\n{message}"));
                }
            }
            _ => {}
        }
    }
    messages.join("\n\n")
}

/// Infers the media type used when an eval attaches a local file.
pub fn infer_media_type(file_path: &str) -> String {
    let extension = file_path
        .rsplit_once('.')
        .map(|(_, extension)| extension.to_ascii_lowercase())
        .unwrap_or_default();
    match extension.as_str() {
        "gif" => "image/gif",
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "webp" => "image/webp",
        _ => "application/octet-stream",
    }
    .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::message::{
        AssistantStepFinishReason, EventMeta, MessageCompletedData, MessageReceivedData,
    };

    fn event(body: StreamEventBody) -> StreamEvent {
        StreamEvent {
            body,
            meta: Some(EventMeta {
                at: "2026-01-01T00:00:00.000Z".into(),
                id: None,
                delivery_ids: None,
            }),
        }
    }

    #[test]
    fn formats_the_conversation_in_turn_order() {
        let events = vec![
            event(StreamEventBody::MessageReceived(MessageReceivedData {
                author_id: None,
                kind: None,
                message: "hi".into(),
                parts: None,
                sequence: 1,
                turn_id: "t1".into(),
            })),
            event(StreamEventBody::MessageCompleted(MessageCompletedData {
                finish_reason: AssistantStepFinishReason::Stop,
                message: Some("hello".into()),
                sequence: 2,
                step_index: 0,
                turn_id: "t1".into(),
            })),
            event(StreamEventBody::MessageCompleted(MessageCompletedData {
                finish_reason: AssistantStepFinishReason::Stop,
                message: None,
                sequence: 3,
                step_index: 1,
                turn_id: "t1".into(),
            })),
        ];
        assert_eq!(
            format_eval_transcript(&events),
            "User:\nhi\n\nAssistant:\nhello"
        );
    }

    #[test]
    fn infers_image_media_types() {
        assert_eq!(infer_media_type("a/b.PNG"), "image/png");
        assert_eq!(infer_media_type("a/b.jpeg"), "image/jpeg");
        assert_eq!(infer_media_type("a/b.gif"), "image/gif");
        assert_eq!(infer_media_type("a/b.webp"), "image/webp");
        assert_eq!(infer_media_type("a/b.bin"), "application/octet-stream");
        assert_eq!(infer_media_type("noext"), "application/octet-stream");
    }
}
