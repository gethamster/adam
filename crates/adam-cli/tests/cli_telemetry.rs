//! 1:1 port of eve's `cli/telemetry/index.test.ts` (`canonicalCommand`, `createEveCliTelemetry`).
//!
//! eve mocks `node:child_process.spawn` and the identity / preference modules with `vi.mock`;
//! here a recording [`FakeHost`] implements [`TelemetryHost`] with the same canned answers
//! (`installation_123` / `project_salt_123`, project id `project_123`, preference enabled and not
//! notified). Adapted: adam requires `EVE_TELEMETRY_ENDPOINT` before it spawns a flush child or
//! shows the first-run notice (it ships no collector), so the cases that exercise delivery or the
//! notice set it; the notice names `adam telemetry disable`; the debug line is prefixed
//! `[adam telemetry]`; and a spawn failure is synchronous in Rust (eve's asynchronous child
//! `error` event), so "ignores asynchronous child-process errors" fails the spawn.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use adam_cli::telemetry::identity::TelemetryIdentity;
use adam_cli::telemetry::preference::TelemetryPreference;
use adam_cli::telemetry::{
    CliTelemetry, CommandOutcome, DevTarget, DevUi, SetupFailureCode, SetupFlow, SetupStep,
    SetupStepEvent, SetupTerminalEvent, SetupTerminalResult, TelemetryHost, canonical_command,
    disable_with, enable_with, status_with,
};
use parking_lot::Mutex;
use serde_json::Value;

const ENDPOINT: &str = "https://telemetry.example.test/events";

/// One recorded flush spawn: arguments and environment overrides.
type SpawnCall = (Vec<String>, Vec<(String, String)>);

struct FakeHost {
    env: BTreeMap<String, String>,
    preference: TelemetryPreference,
    identity_fails: bool,
    ephemeral: bool,
    spawn_fails: bool,
    stderr_is_tty: bool,
    read_preference_calls: AtomicUsize,
    identity_calls: AtomicUsize,
    create_identity_calls: AtomicUsize,
    mark_notified_calls: AtomicUsize,
    project_id_identities: Mutex<Vec<TelemetryIdentity>>,
    stderr: Mutex<Vec<String>>,
    spawns: Mutex<Vec<SpawnCall>>,
    ids: AtomicUsize,
    preference_enabled_calls: Mutex<Vec<bool>>,
}

impl Default for FakeHost {
    fn default() -> Self {
        Self {
            env: BTreeMap::new(),
            preference: TelemetryPreference {
                enabled: true,
                notified: false,
            },
            identity_fails: false,
            ephemeral: false,
            spawn_fails: false,
            stderr_is_tty: false,
            read_preference_calls: AtomicUsize::new(0),
            identity_calls: AtomicUsize::new(0),
            create_identity_calls: AtomicUsize::new(0),
            mark_notified_calls: AtomicUsize::new(0),
            project_id_identities: Mutex::default(),
            stderr: Mutex::default(),
            spawns: Mutex::default(),
            ids: AtomicUsize::new(0),
            preference_enabled_calls: Mutex::default(),
        }
    }
}

impl FakeHost {
    fn with_env(mut self, key: &str, value: &str) -> Self {
        self.env.insert(key.into(), value.into());
        self
    }
    /// eve's `vi.stubEnv("EVE_TELEMETRY_DEBUG", "1")`.
    fn debug(self) -> Self {
        self.with_env("EVE_TELEMETRY_DEBUG", "1")
    }
    fn delivering(self) -> Self {
        self.with_env("EVE_TELEMETRY_ENDPOINT", ENDPOINT)
    }
    /// The events printed by the debug path.
    fn debug_events(&self) -> Vec<Value> {
        let stderr = self.stderr.lock();
        let line = stderr.first().expect("a debug line");
        let json = line
            .trim_end()
            .strip_prefix("[adam telemetry] ")
            .expect("debug prefix");
        serde_json::from_str(json).expect("events JSON")
    }
}

impl TelemetryHost for FakeHost {
    fn env(&self, key: &str) -> Option<String> {
        self.env.get(key).cloned()
    }
    fn read_preference(&self) -> TelemetryPreference {
        self.read_preference_calls.fetch_add(1, Ordering::SeqCst);
        self.preference
    }
    fn set_preference_enabled(&self, enabled: bool) -> anyhow::Result<()> {
        self.preference_enabled_calls.lock().push(enabled);
        Ok(())
    }
    fn read_or_create_identity(&self) -> anyhow::Result<TelemetryIdentity> {
        self.identity_calls.fetch_add(1, Ordering::SeqCst);
        if self.identity_fails {
            anyhow::bail!("read-only config");
        }
        Ok(TelemetryIdentity {
            installation_id: "installation_123".into(),
            project_salt: "project_salt_123".into(),
        })
    }
    fn create_identity(&self) -> TelemetryIdentity {
        self.create_identity_calls.fetch_add(1, Ordering::SeqCst);
        TelemetryIdentity {
            installation_id: "ephemeral_installation_123".into(),
            project_salt: "ephemeral_project_salt_123".into(),
        }
    }
    fn is_ephemeral(&self) -> bool {
        self.ephemeral
    }
    fn resolve_project_id(&self, identity: &TelemetryIdentity) -> String {
        self.project_id_identities.lock().push(identity.clone());
        "project_123".into()
    }
    fn mark_notified(&self) -> anyhow::Result<()> {
        self.mark_notified_calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn stdin_is_tty(&self) -> bool {
        false
    }
    fn stderr_is_tty(&self) -> bool {
        self.stderr_is_tty
    }
    fn write_stderr(&self, text: &str) {
        self.stderr.lock().push(text.to_string());
    }
    fn spawn_flush(&self, args: Vec<String>, env: Vec<(String, String)>) -> anyhow::Result<()> {
        self.spawns.lock().push((args, env));
        if self.spawn_fails {
            anyhow::bail!("spawn failed");
        }
        Ok(())
    }
    fn now_ms(&self) -> i64 {
        1_700_000_000_000
    }
    fn random_id(&self) -> String {
        format!("id-{}", self.ids.fetch_add(1, Ordering::SeqCst))
    }
    fn platform(&self) -> &'static str {
        "darwin"
    }
    fn arch(&self) -> &'static str {
        "arm64"
    }
}

fn telemetry(host: &Arc<FakeHost>) -> CliTelemetry {
    CliTelemetry::with_host("1.0.0", host.clone())
}

fn has(events: &[Value], key: &str, value: &str) -> bool {
    events
        .iter()
        .any(|event| event["key"] == key && event["value"] == value)
}

fn argv(args: &[&str]) -> Vec<String> {
    args.iter().map(|arg| arg.to_string()).collect()
}

fn step(flow: SetupFlow, step: SetupStep) -> SetupStepEvent {
    SetupStepEvent {
        flow,
        step,
        registry_selected_count: None,
    }
}

fn terminal(
    flow: SetupFlow,
    step: SetupStep,
    result: SetupTerminalResult,
    failure_code: Option<SetupFailureCode>,
) -> SetupTerminalEvent {
    SetupTerminalEvent {
        flow,
        step,
        result,
        failure_code,
    }
}

// canonicalCommand

#[test]
fn records_default_and_nested_command_paths_without_user_supplied_values() {
    assert_eq!(canonical_command(&argv(&[])), "dev");
    assert_eq!(
        canonical_command(&argv(&["dev", "https://agent.example"])),
        "dev"
    );
    assert_eq!(
        canonical_command(&argv(&["registry", "search", "private-query"])),
        "registry:search"
    );
    assert_eq!(canonical_command(&argv(&["logs"])), "logs:show");
    assert_eq!(canonical_command(&argv(&["traces"])), "traces:show");
}

#[test]
fn records_root_help_and_version_separately_from_the_default_command() {
    assert_eq!(canonical_command(&argv(&["--help"])), "help");
    assert_eq!(canonical_command(&argv(&["-h"])), "help");
    assert_eq!(canonical_command(&argv(&["--version"])), "version");
    assert_eq!(canonical_command(&argv(&["-V"])), "version");
}

#[test]
fn records_supported_top_level_commands_and_buckets_unknown_commands() {
    assert_eq!(
        canonical_command(&argv(&["set", "--model", "private/model"])),
        "set"
    );
    assert_eq!(
        canonical_command(&argv(&["not-a-command", "private-argument"])),
        "unknown"
    );
}

// createEveCliTelemetry

#[test]
fn does_not_spawn_a_flush_process_when_the_environment_override_disables_telemetry() {
    let host = Arc::new(
        FakeHost::default()
            .delivering()
            .with_env("EVE_TELEMETRY_DISABLED", "1"),
    );
    let mut telemetry = telemetry(&host);
    telemetry.track_command("info");
    telemetry.flush();
    assert!(host.spawns.lock().is_empty());
    assert_eq!(host.read_preference_calls.load(Ordering::SeqCst), 0);
    assert_eq!(host.identity_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn does_not_spawn_a_flush_process_when_the_durable_preference_disables_telemetry() {
    let host = Arc::new(FakeHost {
        preference: TelemetryPreference {
            enabled: false,
            notified: true,
        },
        ..FakeHost::default().delivering()
    });
    let mut telemetry = telemetry(&host);
    telemetry.track_command("info");
    telemetry.flush();
    assert!(host.spawns.lock().is_empty());
    assert_eq!(host.identity_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn prints_and_persists_the_first_run_notice_on_an_interactive_terminal() {
    let host = Arc::new(FakeHost {
        stderr_is_tty: true,
        ..FakeHost::default().delivering()
    });
    let mut logged = Vec::new();
    telemetry(&host).notify(&mut |message| logged.push(message.to_string()));
    assert_eq!(logged.len(), 1);
    assert!(
        logged[0].contains("adam telemetry disable"),
        "{}",
        logged[0]
    );
    assert!(logged[0].contains("EVE_TELEMETRY_DISABLED=1"));
    assert_eq!(host.mark_notified_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn records_resolved_dev_context_without_inspecting_command_arguments() {
    let host = Arc::new(FakeHost::default().debug());
    let mut telemetry = telemetry(&host);
    telemetry.track_command("dev");
    telemetry.track_dev_context(DevTarget::Remote, DevUi::Headless);
    telemetry.flush();
    let events = host.debug_events();
    assert!(has(&events, "target", "remote"));
    assert!(has(&events, "ui", "headless"));
    assert!(has(&events, "identity_kind", "persistent"));
    assert!(has(&events, "installation_id", "installation_123"));
    assert!(has(&events, "project_id", "project_123"));
    assert_eq!(
        *host.project_id_identities.lock(),
        vec![TelemetryIdentity {
            installation_id: "installation_123".into(),
            project_salt: "project_salt_123".into(),
        }]
    );
    assert!(host.spawns.lock().is_empty());
}

#[test]
fn records_timestamped_connection_readiness_and_first_response_without_content() {
    let host = Arc::new(FakeHost::default().debug());
    let mut telemetry = telemetry(&host);
    telemetry.track_command("dev");
    telemetry.track_setup_step(step(SetupFlow::Onboarding, SetupStep::ConnectionReady));
    telemetry.track_setup_terminal(terminal(
        SetupFlow::Onboarding,
        SetupStep::ModelProvider,
        SetupTerminalResult::Completed,
        None,
    ));
    telemetry.track_setup_step(step(SetupFlow::Onboarding, SetupStep::FirstResponse));
    telemetry.flush();
    let events = host.debug_events();
    for value in ["connection_ready", "first_response"] {
        assert!(
            events.iter().any(|event| event["key"] == "setup_step"
                && event["value"] == value
                && event["event_time"].is_number()),
            "{value}"
        );
    }
}

#[test]
fn records_the_furthest_init_stage_without_error_details() {
    let host = Arc::new(FakeHost::default().debug());
    let mut telemetry = telemetry(&host);
    telemetry.track_command("init");
    telemetry.track_setup_step(step(SetupFlow::Init, SetupStep::ResolveTarget));
    telemetry.track_setup_step(step(SetupFlow::Init, SetupStep::InstallDependencies));
    telemetry.flush();
    let events = host.debug_events();
    assert!(has(&events, "setup_step", "install_dependencies"));
    assert!(has(&events, "setup_step", "resolve_target"));
}

#[test]
fn records_the_final_onboarding_stage_without_user_selections() {
    let host = Arc::new(FakeHost::default().debug());
    let mut telemetry = telemetry(&host);
    telemetry.track_command("dev");
    telemetry.track_setup_step(step(SetupFlow::Onboarding, SetupStep::ModelProvider));
    telemetry.track_setup_terminal(terminal(
        SetupFlow::Onboarding,
        SetupStep::RegistryInstall,
        SetupTerminalResult::Error,
        None,
    ));
    telemetry.flush();
    let events = host.debug_events();
    assert!(has(&events, "setup_terminal_step", "registry_install"));
    assert!(has(&events, "setup_step", "model_provider"));
    assert!(has(
        &events,
        "setup_failure_code",
        "dependency_installation"
    ));
}

#[test]
fn records_an_explicit_bounded_setup_failure_category() {
    let host = Arc::new(FakeHost::default().debug());
    let mut telemetry = telemetry(&host);
    telemetry.track_command("init");
    telemetry.track_setup_step(step(SetupFlow::Init, SetupStep::ResolveTarget));
    telemetry.track_setup_terminal(terminal(
        SetupFlow::Init,
        SetupStep::ResolveTarget,
        SetupTerminalResult::Error,
        Some(SetupFailureCode::TargetResolution),
    ));
    telemetry.flush();
    assert!(has(
        &host.debug_events(),
        "setup_failure_code",
        "target_resolution"
    ));
}

#[test]
fn skips_telemetry_when_identity_initialization_fails() {
    let host = Arc::new(FakeHost {
        identity_fails: true,
        ..FakeHost::default().delivering()
    });
    let mut telemetry = telemetry(&host);
    telemetry.track_command("info");
    telemetry.flush();
    assert!(host.spawns.lock().is_empty());
}

#[test]
fn uses_an_in_memory_identity_in_an_ephemeral_environment() {
    let host = Arc::new(FakeHost {
        ephemeral: true,
        ..FakeHost::default().debug()
    });
    let mut telemetry = telemetry(&host);
    telemetry.track_command("info");
    telemetry.flush();
    assert_eq!(host.identity_calls.load(Ordering::SeqCst), 0);
    assert_eq!(host.create_identity_calls.load(Ordering::SeqCst), 1);
    let events = host.debug_events();
    assert!(has(&events, "identity_kind", "ephemeral"));
    assert!(has(
        &events,
        "installation_id",
        "ephemeral_installation_123"
    ));
}

#[test]
fn flushes_an_allowlisted_outcome_through_a_telemetry_disabled_child_process() {
    // An empty override does not disable telemetry (eve reads it as falsy).
    let host = Arc::new(
        FakeHost::default()
            .delivering()
            .with_env("EVE_TELEMETRY_DISABLED", ""),
    );
    let mut telemetry = telemetry(&host);
    telemetry.track_command("info");
    telemetry.track_outcome(CommandOutcome::UsageError);
    telemetry.flush();
    let spawns = host.spawns.lock();
    assert_eq!(spawns.len(), 1);
    let (args, env) = &spawns[0];
    assert_eq!(&args[..2], ["telemetry", "flush"]);
    assert!(env.contains(&("EVE_TELEMETRY_DISABLED".to_string(), "1".to_string())));
    let payload: Value = serde_json::from_str(&args[2]).expect("payload JSON");
    let events = payload["events"].as_array().expect("events");
    assert!(payload["sessionId"].is_string());
    assert!(has(events, "outcome", "usage_error"));
    assert!(!events.iter().any(|event| event["key"] == "error_code"));
    assert!(!events.iter().any(|event| event["key"] == "error_status"));
}

#[test]
fn ignores_asynchronous_child_process_errors() {
    let host = Arc::new(FakeHost {
        spawn_fails: true,
        ..FakeHost::default().delivering()
    });
    let mut telemetry = telemetry(&host);
    telemetry.track_command("info");
    telemetry.flush();
    assert_eq!(host.spawns.lock().len(), 1);
}

// Port of `cli/telemetry/command.test.ts`.

#[test]
fn reports_the_durable_preference() {
    let host = FakeHost {
        preference: TelemetryPreference {
            enabled: false,
            notified: true,
        },
        ..FakeHost::default()
    };
    let mut lines = Vec::new();
    status_with(&host, &mut |line| lines.push(line.to_string())).expect("status");
    assert_eq!(lines, vec!["Telemetry status: Disabled".to_string()]);
}

#[test]
fn updates_the_durable_preference() {
    let host = FakeHost::default();
    let mut lines = Vec::new();
    enable_with(&host, &mut |line| lines.push(line.to_string())).expect("enable");
    disable_with(&host, &mut |line| lines.push(line.to_string())).expect("disable");
    assert_eq!(*host.preference_enabled_calls.lock(), vec![true, false]);
}
