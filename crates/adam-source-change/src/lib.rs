//! AST-guided edits of `agent.rs` (`source-change/*.ts`).
//!
//! The editors locate the `adam::agent! { .. }` invocation, parse its `key: value` body with
//! spans, and splice literal replacements into the original text so formatting survives. Anything
//! computed (spreads, non-literal values, duplicate keys) bails with a reason and line instead of
//! writing.

mod agent_config_ast;
mod agent_config_string_path;
mod apply_agent_model_settings;
mod apply_model_selection;
mod static_source_change;

pub use agent_config_ast::{ParsedAgentConfig, check_agent_config_source, parse_agent_config};
pub use agent_config_string_path::{
    AgentConfigStringPathEdit, AgentConfigStringPathPatch, apply_agent_config_string_path,
};
pub use apply_agent_model_settings::{
    AgentModelSetting, AgentModelSettingsEdit, AgentModelSettingsPatch, FieldPatch,
    apply_agent_model_settings_to_source,
};
pub use apply_model_selection::{
    SourceEdit, apply_model_selection_to_source, read_model_selection_from_source,
};
pub use static_source_change::{
    ApplyModelSettingsResult, ApplyResult, BailLocation, StaticSourceChange,
};
