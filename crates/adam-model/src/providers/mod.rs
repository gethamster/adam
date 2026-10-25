//! Provider clients.

pub mod anthropic;
mod anthropic_compaction;
mod anthropic_custom;
mod anthropic_files;
mod anthropic_history;
mod anthropic_reasoning;
mod anthropic_safeguards;
mod anthropic_stream;
mod anthropic_system;
pub mod azure;
mod azure_completion;
mod azure_projection;
mod azure_transport;
mod chat_completion;
mod chat_tool_content;
mod chat_tool_tracker;
pub mod convert;
pub mod deepseek;
mod deepseek_tool_content;
mod deepseek_usage;
pub mod gateway;
pub mod gateway_evaluation;
mod gateway_options;
pub mod google;
mod google_messages;
mod google_options;
mod google_stream;
pub mod groq;
mod groq_json;
mod json_completion;
mod json_response_tool;
pub mod mistral;
mod mistral_sse;
mod mistral_transport;
mod moonshot_schema;
mod openai_capabilities;
pub mod openai_chat;
mod openai_chat_stream;
pub mod openai_files;
mod openai_files_multipart;
mod openai_function_output;
mod openai_reasoning;
pub mod openai_responses;
mod openai_responses_files;
mod openai_responses_tools;
mod openai_schema;
mod openai_shell;
pub(crate) mod openai_stream_error;
mod openai_web_search;
mod responses_completion;
mod tool_content_media;

pub use anthropic::AnthropicModel;
pub use azure::{
    AzureApi, AzureAuthentication, AzureLanguageModelSettings, AzureOpenAiModel,
    AzureOpenAiProvider, AzureProviderSettings,
};
pub use deepseek::DeepSeekModel;
pub use gateway::GatewayModel;
pub use gateway_evaluation::GatewayEvaluationModel;
pub use google::GoogleModel;
pub use groq::GroqModel;
pub use mistral::MistralChatModel;
pub use openai_chat::OpenAiChatModel;
pub use openai_responses::OpenAiResponsesModel;
