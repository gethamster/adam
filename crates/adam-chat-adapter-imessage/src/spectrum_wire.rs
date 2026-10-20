//! Native protobuf fields transcribed from @photon-ai/advanced-imessage 1.0.0's
//! proto/photon/imessage/v1/{message_service,message_types,chat_service,chat_types}.proto.
//! Unknown fields remain forward compatible; this subset does not advertise complete SDK parity.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct SendText {
    #[prost(string, tag = "1")]
    pub chat_guid: String,
    #[prost(string, tag = "2")]
    pub text: String,
    #[prost(message, repeated, tag = "8")]
    pub formatting: Vec<TextFormat>,
    #[prost(string, optional, tag = "100")]
    pub client_message_id: Option<String>,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct TextFormat {
    #[prost(string, tag = "1")]
    pub r#type: String,
    #[prost(int32, tag = "2")]
    pub start: i32,
    #[prost(int32, tag = "3")]
    pub length: i32,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Target {
    #[prost(string, tag = "1")]
    pub chat_guid: String,
    #[prost(string, tag = "2")]
    pub message_guid: String,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Edit {
    #[prost(message, optional, tag = "1")]
    pub target: Option<Target>,
    #[prost(string, tag = "2")]
    pub new_text: String,
    #[prost(string, optional, tag = "100")]
    pub client_message_id: Option<String>,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct GetMessage {
    #[prost(string, tag = "2")]
    pub message_guid: String,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct MessageResponse {
    #[prost(message, optional, tag = "1")]
    pub message: Option<Message>,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Message {
    #[prost(string, tag = "1")]
    pub guid: String,
    #[prost(message, optional, tag = "2")]
    pub content: Option<Content>,
    #[prost(message, optional, tag = "10")]
    pub date_created: Option<prost_types::Timestamp>,
    #[prost(message, optional, tag = "20")]
    pub sender: Option<Sender>,
    #[prost(bool, tag = "21")]
    pub is_from_me: bool,
    #[prost(int32, tag = "34")]
    pub send_error_code: i32,
    #[prost(string, optional, tag = "74")]
    pub reply_target_guid: Option<String>,
    #[prost(string, repeated, tag = "92")]
    pub chat_guids: Vec<String>,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Content {
    #[prost(string, optional, tag = "1")]
    pub text: Option<String>,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Sender {
    #[prost(string, tag = "1")]
    pub address: String,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ChatTarget {
    #[prost(string, tag = "1")]
    pub chat_guid: String,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct ChatResponse {
    #[prost(message, optional, tag = "1")]
    pub chat: Option<Chat>,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Chat {
    #[prost(string, tag = "1")]
    pub guid: String,
    #[prost(string, optional, tag = "4")]
    pub display_name: Option<String>,
    #[prost(bool, tag = "5")]
    pub is_group: bool,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct SetTyping {
    #[prost(string, tag = "1")]
    pub chat_guid: String,
    #[prost(bool, tag = "2")]
    pub is_typing: bool,
}
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Empty {}
