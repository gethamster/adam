//! Who can observe the conversation on its originating channel (`shared/channel-audience.ts`).

use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ChannelAudience {
    Public,
    Private,
    #[default]
    Unknown,
}

pub const CHANNEL_AUDIENCES: [ChannelAudience; 3] = [
    ChannelAudience::Public,
    ChannelAudience::Private,
    ChannelAudience::Unknown,
];

impl ChannelAudience {
    pub fn as_str(self) -> &'static str {
        match self {
            ChannelAudience::Public => "public",
            ChannelAudience::Private => "private",
            ChannelAudience::Unknown => "unknown",
        }
    }
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "public" => Some(ChannelAudience::Public),
            "private" => Some(ChannelAudience::Private),
            "unknown" => Some(ChannelAudience::Unknown),
            _ => None,
        }
    }
}

/// Normalizes an untrusted value to an audience, treating anything unrecognized as `unknown`.
pub fn normalize_channel_audience(value: Option<&serde_json::Value>) -> ChannelAudience {
    value
        .and_then(serde_json::Value::as_str)
        .and_then(ChannelAudience::parse)
        .unwrap_or(ChannelAudience::Unknown)
}
