//! Port of eve's `test/default-backend.test.ts` ("selectDefaultSandbox", "defaultSandbox").
//!
//! eve's `selectDefaultSandbox(options, probes)` takes injected availability probes; adam's
//! [`default_backend`] walks the backends linked crates registered (decision 10's
//! docker → microvm → shell chain), each with its own availability probe. This binary registers
//! stub backends under those names whose probes read per-test switches, so each case sets which
//! backends are "available" and counts the probes. eve's `microsandbox` and `just-bash` fallbacks
//! are adam's `microvm` and `shell`.
//!
//! eve's `defaultSandbox({ docker })` is the authored helper for an explicit default; adam's
//! counterpart is a [`define_sandbox`] backend factory that selects through [`default_backend`],
//! which the definition wraps lazily.
//!
//! Adapted (no adam equivalent), by eve title:
//! - "prefers Vercel Sandbox when deploying on Vercel, before any local probe": adam has no
//!   Vercel Sandbox backend.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use adam_definitions::BoxFuture;
use adam_definitions::sandbox::{
    SandboxBackend, SandboxBackendCreateInput, SandboxBackendHandle, SandboxBackendPrewarmInput,
    SandboxBackendPrewarmResult, SandboxBackendSource, SandboxDefinition,
};
use adam_sandbox::backend_registry::{
    DOCKER_PRIORITY, MICROVM_PRIORITY, SHELL_PRIORITY, SandboxBackendProvider, default_backend,
};
use adam_sandbox::definition::{DefineSandboxInput, define_sandbox};
use adam_sandbox::env::SandboxEnv;

/// The registry is process-wide, so cases run one at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

static DOCKER_AVAILABLE: AtomicBool = AtomicBool::new(false);
static MICROVM_AVAILABLE: AtomicBool = AtomicBool::new(false);
static PROBES: AtomicUsize = AtomicUsize::new(0);

struct StubBackend(&'static str);

impl SandboxBackend for StubBackend {
    fn name(&self) -> &str {
        self.0
    }
    fn create(
        &self,
        _input: SandboxBackendCreateInput,
    ) -> BoxFuture<'_, Result<Box<dyn SandboxBackendHandle>, adam_definitions::BoxError>> {
        Box::pin(async { Err("unused".into()) })
    }
    fn prewarm(
        &self,
        _input: SandboxBackendPrewarmInput,
    ) -> BoxFuture<'_, Result<SandboxBackendPrewarmResult, adam_definitions::BoxError>> {
        Box::pin(async { Ok(SandboxBackendPrewarmResult { reused: false }) })
    }
}

inventory::submit! {
    SandboxBackendProvider {
        name: "docker",
        priority: DOCKER_PRIORITY,
        is_available: || {
            PROBES.fetch_add(1, Ordering::SeqCst);
            DOCKER_AVAILABLE.load(Ordering::SeqCst)
        },
        build: || Arc::new(StubBackend("docker")),
    }
}
inventory::submit! {
    SandboxBackendProvider {
        name: "microvm",
        priority: MICROVM_PRIORITY,
        is_available: || {
            PROBES.fetch_add(1, Ordering::SeqCst);
            MICROVM_AVAILABLE.load(Ordering::SeqCst)
        },
        build: || Arc::new(StubBackend("microvm")),
    }
}
inventory::submit! {
    SandboxBackendProvider {
        name: "shell",
        priority: SHELL_PRIORITY,
        is_available: || {
            PROBES.fetch_add(1, Ordering::SeqCst);
            true
        },
        build: || Arc::new(StubBackend("shell")),
    }
}

/// A production environment (no `ADAM_SANDBOX`, not `adam dev`).
struct ProductionEnv;

impl SandboxEnv for ProductionEnv {
    fn var(&self, _key: &str) -> Option<String> {
        None
    }
}

/// eve's `probes(overrides)`: every probe off unless overridden.
fn probes(docker: bool, microvm: bool) -> std::sync::MutexGuard<'static, ()> {
    let guard = SERIAL.lock().unwrap_or_else(|error| error.into_inner());
    DOCKER_AVAILABLE.store(docker, Ordering::SeqCst);
    MICROVM_AVAILABLE.store(microvm, Ordering::SeqCst);
    PROBES.store(0, Ordering::SeqCst);
    guard
}

fn selected_name() -> String {
    default_backend(&ProductionEnv).unwrap().name().to_string()
}

#[test]
fn picks_docker_when_a_compatible_daemon_is_available() {
    let _serial = probes(true, true);
    assert_eq!(selected_name(), "docker");
}

#[test]
fn falls_back_to_microsandbox_on_supported_hosts_without_docker() {
    let _serial = probes(false, true);
    assert_eq!(selected_name(), "microvm");
}

#[test]
fn falls_back_to_just_bash_when_nothing_else_is_available() {
    let _serial = probes(false, false);
    assert_eq!(selected_name(), "shell");
}

#[test]
fn constructs_a_lazy_backend_without_probing_at_construction_time() {
    let _serial = probes(true, false);
    let definition = define_sandbox(DefineSandboxInput {
        backend: Some(SandboxBackendSource::Factory(Arc::new(|| {
            default_backend(&ProductionEnv).unwrap()
        }))),
        ..Default::default()
    })
    .unwrap();
    // Constructing must not touch the host: probing happens on first use.
    assert_eq!(PROBES.load(Ordering::SeqCst), 0);
    let SandboxDefinition::Own(own) = definition else {
        panic!("expected an own sandbox definition");
    };
    let Some(SandboxBackendSource::Value(backend)) = own.backend else {
        panic!("expected the factory to be wrapped as a lazy backend value");
    };
    assert_eq!(PROBES.load(Ordering::SeqCst), 0);
    assert_eq!(backend.name(), "docker");
    assert!(PROBES.load(Ordering::SeqCst) > 0);
    let probed = PROBES.load(Ordering::SeqCst);
    assert_eq!(backend.name(), "docker");
    assert_eq!(
        PROBES.load(Ordering::SeqCst),
        probed,
        "the selection is memoized"
    );
}
