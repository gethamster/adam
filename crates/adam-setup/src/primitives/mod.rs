//! Subprocess and package-manager primitives (eve
//! `setup/primitives/index.ts`).

pub mod cargo;
pub mod coding_agent_env;
pub mod install_diagnostics;
pub mod open_url;
pub mod process_abort;
pub mod process_output;
pub mod process_result;
pub mod run;

pub use cargo::{
    CargoStrategy, PackageManagerConfigurationOptions, PackageManagerConfigurationResult,
    PackageManagerInstallOptions, PackageManagerInvocation, PackageManagerStrategy,
    get_package_manager_strategy, has_ancestor_workspace, workspace_claims_project,
    workspace_membership_arguments,
};
pub use coding_agent_env::{
    CODING_AGENT_ENV_MARKERS, in_coding_agent, without_coding_agent_markers,
};
pub use install_diagnostics::{InstallDiagnostics, InstallDiagnosticsResult};
pub use open_url::{open_url, open_url_for_user, parse_web_url};
pub use process_abort::{ABORT_KILL_GRACE, AbortableExit, terminate, wait_with_abort};
pub use process_output::{
    ProcessOutputBuffer, ProcessOutputHandler, ProcessOutputLine, ProcessOutputStream,
};
pub use process_result::{
    PackageManagerCommand, PackageManagerProcessResult, PackageManagerProcessTermination,
    PackageProcessStdoutCollector, result_succeeded,
};
pub use run::{
    PackageManagerInstallResult, RunInstallOptions, RunPackageManagerOptions, adam_dev_arguments,
    package_manager_install_failure_message, package_manager_install_succeeded, run_cargo_install,
    run_package_manager_install, spawn_cargo, spawn_package_manager,
};
