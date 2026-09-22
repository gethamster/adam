//! Port of eve's `extension/tools/toolkit_lookup.ts`.
//!
//! eve reads the mounted extension's config through its own default export (`import extension
//! from "../extension"; const { apiKey, tier } = extension.config;`); this crate's equivalent
//! handle is `crate::extension::config()`, which reads the config the runtime bound for the mount.

use adam::prelude::*;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub account: String,
}

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Output {
    pub account: String,
    pub api_key: String,
    pub tier: String,
}

/// Look up an account in the toolkit CRM. Returns the resolved account plus the toolkit config the
/// extension was mounted with. Call when asked to look up an account.
#[adam::tool]
pub async fn toolkit_lookup(
    input: Input,
    _ctx: &dyn ToolContext,
) -> Result<Output, anyhow::Error> {
    let config = crate::extension::config()?;
    Ok(Output {
        account: input.account,
        api_key: config.api_key.clone(),
        tier: config.tier.clone(),
    })
}
