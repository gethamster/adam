//! `adam-setup` — the interactive and headless setup wizard.
//!
//! A port of eve's `setup/` tier (`packages/eve/src/setup/*`), with the
//! Vercel-specific flows replaced by the self-host equivalents the adam plan
//! calls for: deploy targets (docker, systemd, fly, ssh), `link` binding a
//! target in `adam.toml [deploy]`, and integration provisioning that generates
//! Rust `connections/*.rs` / `channels/*.rs` sources from minijinja templates
//! instead of TypeScript.
//!
//! The architecture is eve's, unchanged:
//!
//! - a [`step::SetupBox`] has three faces — `gather` (ask), `perform` (the only
//!   side effect) and `apply` (the only state transition);
//! - [`runner::run_interactive`] and [`runner::run_headless`] walk a list of
//!   boxes, so interactive and headless execution cannot drift;
//! - boxes only ever see an [`ask::Asker`]; the resolution ladder
//!   (pre-supplied answers, requiredness, detected/recommended policy) is a
//!   stack of decorators the *flow* composes around an interactive or headless
//!   base;
//! - [`prompter::Prompter`] is the rendering seam: [`prompter::PlainPrompter`]
//!   here, [`prompter::HeadlessPrompter`] for CI, and `adam-tui`'s repainting
//!   panel behind its `SetupBridge`.

#![forbid(unsafe_code)]

pub mod agent_instructions;
pub mod api;
pub mod ask;
pub mod boxes;
pub mod build_agent;
pub mod channel_add_conflicts;
pub mod cli;
pub mod codegen;
pub mod connect_provisioning;
pub mod connection_connector;
pub mod credentials;
pub mod deploy;
pub mod deploy_failure;
pub mod env;
pub mod env_file;
pub mod error;
pub mod flows;
pub mod human_action;
pub mod init_recovery;
pub mod integrations;
pub mod model_auth_store;
pub mod models;
pub mod package_manager;
pub mod path_exists;
pub mod primitives;
pub mod project_name;
pub mod project_resolution;
pub mod prompter;
pub mod provider_settings;
pub mod registry_setup;
pub mod runner;
pub mod scaffold;
pub mod setup_answers;
pub mod slack;
pub mod state;
pub mod step;
pub mod toolchain;
pub mod verified_remote;

pub use agent_instructions::{
    init_agent_dev_handoff, init_agent_instructions, init_agent_ready_summary,
    init_agent_repl_prompt, init_extension_handoff, init_extension_instructions,
};
pub use api::{
    DeployRequest, InitRequest, IntegrationRequest, IntegrationSummary, LinkRequest, SetupServices,
    deploy, headless_event_for, init, integration_add, integration_list, link, link_targets,
};
pub use ask::{
    AnswerPolicy, Asker, AskerEvents, EditableSelectAnswer, EditableSelectQuestion,
    MultiSelectQuestion, Question, QuestionKind, Resolution, ResolutionSource, SelectOption,
    SharedAsker, headless_asker, interactive_asker, with_answers, with_policy, with_required,
};
pub use deploy::{DeployResolution, DeployState, DeployTargetKind, DeploymentInfo};
pub use env::{Clock, Env, FixedClock, MapEnv, SharedClock, SharedEnv, SystemClock, SystemEnv};
pub use error::{SetupError, SetupPrerequisite, SetupResult};
pub use human_action::HumanAction;
pub use init_recovery::{InitFailurePolicy, cleanup_fresh_init_target, workspace_failure_note};
pub use prompter::{
    HeadlessEvent, HeadlessPrompter, NoteTone, PlainPrompter, Prompter, PrompterLog,
    format_headless_event,
};
pub use runner::{RunResult, RunnerOptions, run_headless, run_interactive};
pub use state::{
    ChannelKind, ChatPreference, ConnectionPlan, ProvisioningMode, ResolvedCredential,
    ResolvedDeployTarget, SetupMode, SetupState, WiringMode, create_default_setup_state,
    has_deploy_target, require_project_path, snapshot_setup_state,
};
pub use step::{
    AnySetupBox, GatherCtx, OutputSink, PerformCtx, RecordingSink, SetupBox, Signal, erase,
};
