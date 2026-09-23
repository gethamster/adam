//! A tiny compiled app for the sandbox prewarm scenario tests (eve's
//! `execution/sandbox/prewarm.scenario.test.ts`, whose scenario apps eve writes and compiles
//! per test).
//!
//! `agent/` is linked by `adam-build` like any agent crate: a root agent with a skill and a
//! bootstrap sandbox, and a `researcher` subagent with its own skill and sandbox. Each test
//! copies the subset of `agent/` its eve scenario app has into a temporary app root, edits the
//! data files it varies (skill bodies, instructions, the sandbox source text), and compiles that
//! root against [`ADAM_MANIFEST`]. What eve varies in code (the root bootstrap command and its
//! `revalidationKey` expression) is set through [`control`] before compiling.

include!(concat!(env!("OUT_DIR"), "/adam_modules.rs"));

/// The per-test knobs the linked root sandbox reads.
pub mod control {
    use std::sync::Mutex;

    use adam::SandboxRevalidationKeyFn;

    /// The root sandbox's `revalidationKey`.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub enum RevalidationKey {
        /// No `revalidationKey` field at all.
        Omitted,
        /// `() => "<value>"`.
        Value(String),
        /// A function that throws, which prewarm must never call.
        Throws,
    }

    /// The root sandbox variant the next compile and prewarm see.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub struct Control {
        pub root_bootstrap_command: String,
        pub root_revalidation_key: RevalidationKey,
    }

    impl Default for Control {
        /// eve's `createScenarioAppRoot` root sandbox.
        fn default() -> Self {
            Self {
                root_bootstrap_command: "echo root-bootstrap".to_string(),
                root_revalidation_key: RevalidationKey::Value("root-bootstrap-v1".to_string()),
            }
        }
    }

    static CONTROL: Mutex<Option<Control>> = Mutex::new(None);

    /// Sets the variant (tests serialize around it).
    pub fn set(control: Control) {
        *CONTROL.lock().unwrap_or_else(|error| error.into_inner()) = Some(control);
    }

    /// The current variant.
    pub fn current() -> Control {
        CONTROL
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
            .unwrap_or_default()
    }

    /// The authored `revalidation_key` field for `key`.
    pub fn revalidation_key(key: RevalidationKey) -> Option<SandboxRevalidationKeyFn> {
        match key {
            RevalidationKey::Omitted => None,
            RevalidationKey::Value(value) => Some(std::sync::Arc::new(move || Ok(value.clone()))),
            RevalidationKey::Throws => Some(std::sync::Arc::new(|| {
                Err("revalidationKey should not run during prewarm".into())
            })),
        }
    }
}
