//! Message stream schema versions (`protocol/message-version.ts`, `client/stream-version.ts`).

use crate::message::EVE_STREAM_VERSION_HEADER;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum MessageStreamVersion {
    V21,
    V22,
    V23,
    V24,
    V25,
}

impl MessageStreamVersion {
    pub const CURRENT: MessageStreamVersion = MessageStreamVersion::V25;

    pub fn as_str(self) -> &'static str {
        match self {
            MessageStreamVersion::V21 => "21",
            MessageStreamVersion::V22 => "22",
            MessageStreamVersion::V23 => "23",
            MessageStreamVersion::V24 => "24",
            MessageStreamVersion::V25 => "25",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "21" => Some(Self::V21),
            "22" => Some(Self::V22),
            "23" => Some(Self::V23),
            "24" => Some(Self::V24),
            "25" => Some(Self::V25),
            _ => None,
        }
    }

    pub fn is_legacy(self) -> bool {
        self != Self::CURRENT
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum StreamVersionError {
    #[error("Missing {EVE_STREAM_VERSION_HEADER} response header.")]
    Missing,
    #[error("Unsupported message stream version: {0}.")]
    Unsupported(String),
}

/// Reads and validates the schema version declared by a message stream response header.
pub fn read_message_stream_version(
    header: Option<&str>,
) -> Result<MessageStreamVersion, StreamVersionError> {
    match header {
        None => Err(StreamVersionError::Missing),
        Some(value) => MessageStreamVersion::parse(value)
            .ok_or_else(|| StreamVersionError::Unsupported(value.to_string())),
    }
}

/// eve `client/stream-version.test.ts`.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_stream_version() {
        for version in ["21", "22", "23", "24", "25"] {
            assert_eq!(
                read_message_stream_version(Some(version)).map(MessageStreamVersion::as_str),
                Ok(version)
            );
        }
    }

    #[test]
    fn rejects_a_missing_version() {
        let error = read_message_stream_version(None).unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("Missing {EVE_STREAM_VERSION_HEADER} response header.")
        );
    }

    #[test]
    fn rejects_an_unsupported_version() {
        let error = read_message_stream_version(Some("26")).unwrap_err();
        assert_eq!(error.to_string(), "Unsupported message stream version: 26.");
    }
}
