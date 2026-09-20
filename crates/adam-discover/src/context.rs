//! The read context every discovery function threads: the project source plus the module grammar.

use crate::module_grammar::ModuleGrammar;
use crate::project_source::ProjectSource;

/// Shared read context for one discovery run.
#[derive(Clone, Copy)]
pub struct DiscoverContext<'a> {
    pub source: &'a dyn ProjectSource,
    pub grammar: &'a ModuleGrammar,
}

impl<'a> DiscoverContext<'a> {
    pub fn new(source: &'a dyn ProjectSource, grammar: &'a ModuleGrammar) -> Self {
        Self { source, grammar }
    }
}
