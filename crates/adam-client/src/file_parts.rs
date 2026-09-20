//! Builds `UserContent` file attachments (`client/file-parts.ts`).

use adam_protocol::user_content::{FileData, UserContent, UserContentPart};

/// Creates a `file` content part whose data is an inline `data:` URL... in eve's TS client. adam
/// keeps the payload as raw bytes (`FileData::Bytes`); adam-protocol's own wire serialization
/// already base64-encodes it, so no intermediate `data:` URL string is built here.
pub fn create_data_url_file_part(
    bytes: Vec<u8>,
    media_type: impl Into<String>,
    filename: Option<String>,
) -> UserContentPart {
    UserContentPart::File {
        data: FileData::Bytes(bytes),
        filename: filename.filter(|f| !f.is_empty()),
        media_type: media_type.into(),
        provider_options: None,
    }
}

/// Builds one user turn containing text plus an inline file attachment.
pub fn create_text_with_file_content(
    text: impl Into<String>,
    bytes: Vec<u8>,
    media_type: impl Into<String>,
    filename: Option<String>,
) -> UserContent {
    UserContent::Parts(vec![
        UserContentPart::Text {
            text: text.into(),
            provider_options: None,
        },
        create_data_url_file_part(bytes, media_type, filename),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_a_text_and_file_turn() {
        let content = create_text_with_file_content(
            "hello",
            vec![1, 2, 3],
            "image/png",
            Some("a.png".into()),
        );
        match content {
            UserContent::Parts(parts) => {
                assert_eq!(parts.len(), 2);
                assert!(matches!(&parts[0], UserContentPart::Text { text, .. } if text == "hello"));
                assert!(
                    matches!(&parts[1], UserContentPart::File { media_type, .. } if media_type == "image/png")
                );
            }
            UserContent::Text(_) => panic!("expected structured content"),
        }
    }
}
