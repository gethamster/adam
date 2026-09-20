//! Authored skill access for `load_skill`.

use std::sync::Arc;

use adam_context::context_key;

/// One authored skill of the resolved agent as `load_skill` sees it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthoredSkill {
    pub name: String,
    pub description: String,
    pub markdown: String,
}

context_key!(
    transient
    /// The resolved agent's authored skills, bound by the runtime for every step.
    pub static AUTHORED_SKILLS_KEY: Arc<Vec<AuthoredSkill>> = "eve.internal.authoredSkills"
);
