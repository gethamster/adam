//! Renders `agent/channels/<slug>.rs` (eve `setup/scaffold/update/channels.ts`'s per-provider
//! template renderers).
//!
//! eve's generated channel module default-exports one `defineChannel({...})` call built entirely
//! from data (adapter kind, event handlers wired to shared eve runtime helpers). adam's channel
//! construction is not that uniform: each channel (`adam::channels::slack`,
//! `adam::channels::discord`, ...) exposes its own `<provider>_channel(<Provider>ChannelConfig
//! { .. }) -> impl Into<adam::Export>` constructor with its own config shape (mirroring
//! `crates/adam/src/channels.rs`'s `eve_channel(EveChannelInput::new(..))` for the framework's
//! own channel) — there is no single struct every provider shares to template generically field
//! by field the way [`super::connections::render_connection`] can for
//! `McpClientConnectionDefinition`/`OpenApiConnectionDefinition`.
//!
//! [`render_channel`] is therefore the provider-agnostic *shape*: it assembles
//! `adam::export!({provider}::{constructor}({config_type} { field: value, .. })
//! .into_export())` from a field list the caller supplies. The caller — one integration's `setup.rs` (e.g.
//! `crate::integrations::slack::setup`) — is the one with authoritative knowledge of its own
//! channel's real config fields, so it builds that list; this module only guarantees the
//! emitted Rust is syntactically tidy and wrapped the way every generated channel needs to be.

use minijinja::Environment;

const CHANNEL_TEMPLATE: &str = include_str!("../../templates/channels/channel.rs.jinja");

/// One field of the provider's channel config struct literal. `value` is a Rust expression,
/// already valid syntax in the caller's context (a string literal, an `std::env::var(..)` call,
/// a nested struct literal, ...).
#[derive(Debug, Clone)]
pub struct ChannelField {
    pub name: String,
    pub value: String,
}

impl ChannelField {
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }
}

/// Inputs to [`render_channel`].
#[derive(Debug, Clone)]
pub struct ChannelCodegen {
    /// File name / channel name (eve `slug`).
    pub slug: String,
    /// The channel module path through the facade, e.g. `adam::channels::slack` (eve's
    /// `eve/channels/slack` import).
    pub provider_path: String,
    /// The provider's channel constructor, e.g. `slack_channel`.
    pub constructor: String,
    /// The provider's config type, e.g. `SlackChannelConfig`.
    pub config_type: String,
    pub fields: Vec<ChannelField>,
    /// Ends the struct literal with `..Default::default()`, for config types that implement
    /// `Default` and have fields `fields` leaves out. With no fields at all the module calls
    /// `<config_type>::default()` instead.
    pub struct_update: bool,
    /// Extra `use` lines the field expressions need, verbatim.
    pub imports: Vec<String>,
    /// Extra module doc lines, appended after the generated-file header.
    pub notes: Vec<String>,
}

/// Renders `agent/channels/<slug>.rs` from a provider-supplied config (eve's per-provider
/// `renderTemplate`, generalized; see the module doc for why the shape moved to the caller).
pub fn render_channel(codegen: &ChannelCodegen) -> Result<String, minijinja::Error> {
    let mut env = Environment::new();
    env.set_trim_blocks(true);
    env.add_template("channel", CHANNEL_TEMPLATE)?;
    let context = minijinja::context! {
        slug => codegen.slug,
        provider_path => codegen.provider_path,
        constructor => codegen.constructor,
        config_type => codegen.config_type,
        fields => codegen.fields.iter().map(|field| (field.name.clone(), field.value.clone())).collect::<Vec<_>>(),
        struct_update => codegen.struct_update,
        imports => codegen.imports,
        notes => codegen.notes,
    };
    env.get_template("channel")?.render(context)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_a_provider_channel_export() {
        let codegen = ChannelCodegen {
            slug: "slack".to_string(),
            provider_path: "adam::channels::slack".to_string(),
            constructor: "slack_channel".to_string(),
            config_type: "SlackChannelConfig".to_string(),
            fields: vec![
                ChannelField::new(
                    "bot_token_env",
                    "std::env::var(\"SLACK_BOT_TOKEN\").expect(\"SLACK_BOT_TOKEN must be set\")",
                ),
                ChannelField::new("app_id", "\"A0123\".to_string()"),
            ],
            struct_update: true,
            imports: vec!["use adam::channels::slack::SlackChannelConfig;".to_string()],
            notes: vec!["Credentials come from the environment.".to_string()],
        };
        let rendered = render_channel(&codegen).expect("renders");
        assert!(rendered.contains("use adam::channels::slack::SlackChannelConfig;"));
        assert!(
            rendered.contains(
                "adam::export!(adam::channels::slack::slack_channel(SlackChannelConfig {"
            )
        );
        assert!(rendered.contains("bot_token_env: std::env::var(\"SLACK_BOT_TOKEN\").expect(\"SLACK_BOT_TOKEN must be set\"),"));
        assert!(rendered.contains("app_id: \"A0123\".to_string(),"));
        assert!(rendered.contains("//! Credentials come from the environment.\n"));
        assert!(
            rendered
                .trim_end()
                .ends_with("    ..Default::default()\n})\n.into_export());")
        );
        assert!(!rendered.contains("\n\n\n"), "{rendered}");
    }

    #[test]
    fn renders_an_empty_config_without_dangling_commas() {
        let codegen = ChannelCodegen {
            slug: "web".to_string(),
            provider_path: "adam_channel_web".to_string(),
            constructor: "web_channel".to_string(),
            config_type: "WebChannelConfig".to_string(),
            fields: Vec::new(),
            struct_update: true,
            imports: Vec::new(),
            notes: Vec::new(),
        };
        let rendered = render_channel(&codegen).expect("renders");
        assert!(rendered.contains(
            "adam::export!(adam_channel_web::web_channel(WebChannelConfig::default())\n.into_export());"
        ));
    }
}
