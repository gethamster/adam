//! Reads `e2e/matrix.toml`: the model/world registry `xtask e2e` and `xtask conformance` select
//! from (ported from eve's `e2e/matrix.json`; see that file's `$comment` and this one's header).

use std::path::Path;

use anyhow::{Context, Result};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct Matrix {
    #[serde(default)]
    pub models: Vec<ModelEntry>,
    #[serde(default)]
    pub worlds: Vec<WorldEntry>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ModelEntry {
    pub name: String,
    /// The provider-qualified model id (`anthropic/claude-opus-5`); absent for `mock`. Not yet
    /// read anywhere (no fixture is wired to a live provider yet — see the `e2e`/`conformance`
    /// doc comments); kept so `e2e/matrix.toml` round-trips and a future real-model runner has
    /// it ready to read.
    #[serde(default)]
    #[allow(dead_code)]
    pub id: Option<String>,
    #[serde(default)]
    pub default: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WorldEntry {
    pub name: String,
    /// An environment variable that must be set (non-empty) for this world to be available.
    /// Absent means always available (the `sqlite` default).
    #[serde(default)]
    pub env: Option<String>,
    /// Documents the world eve's own default entry (`vercel`, unconditionally available) maps
    /// to; `available_worlds` decides availability from `env` alone, so this is not yet read.
    #[serde(default)]
    #[allow(dead_code)]
    pub default: bool,
}

impl Matrix {
    pub fn load(workspace_root: &Path) -> Result<Self> {
        let path = workspace_root.join("e2e").join("matrix.toml");
        let text = std::fs::read_to_string(&path)
            .with_context(|| format!("reading {}", path.display()))?;
        toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))
    }

    pub fn default_model(&self) -> &str {
        self.models
            .iter()
            .find(|model| model.default)
            .map(|model| model.name.as_str())
            .unwrap_or("mock")
    }

    /// Worlds available to run right now given the current process environment: every entry
    /// with no `env` gate, plus any entry whose gate variable is set and non-empty.
    pub fn available_worlds(&self) -> Vec<&WorldEntry> {
        self.worlds
            .iter()
            .filter(|world| world_is_available(world))
            .collect()
    }

    /// Not yet called anywhere (kept for a future real-model runner); silences dead-code past
    /// the struct-field allows above by giving the type at least one live consumer path.
    #[allow(dead_code)]
    pub fn model(&self, name: &str) -> Option<&ModelEntry> {
        self.models.iter().find(|model| model.name == name)
    }

    pub fn world(&self, name: &str) -> Option<&WorldEntry> {
        self.worlds.iter().find(|world| world.name == name)
    }
}

pub fn world_is_available(world: &WorldEntry) -> bool {
    match &world.env {
        None => true,
        Some(var) => std::env::var(var).is_ok_and(|value| !value.trim().is_empty()),
    }
}
