//! Early dispatch for sandbox workers that re-execute their containing binary.
//!
//! Embedders with a custom `main` can call [`try_run_worker`] before initializing
//! configuration, telemetry, runtimes, or application state, and exit with its
//! returned code when present. A normal invocation enables re-execution of the
//! current binary. Without that early hook, the shell backend needs an installed
//! `adam-shell-worker` helper instead. Merely linking a backend does not
//! opt a custom entry point into re-execution.

use std::sync::atomic::{AtomicBool, Ordering};

const WORKER_COMMAND: &str = "__adam-sandbox-worker";
static REEXEC_ENABLED: AtomicBool = AtomicBool::new(false);

/// A worker entry point supplied by a linked sandbox backend.
#[derive(Debug)]
pub struct SandboxWorkerProvider {
    /// The backend name accepted after the hidden worker command.
    pub name: &'static str,
    /// Runs the worker synchronously and returns its process exit code.
    pub run: fn() -> i32,
}

inventory::collect!(SandboxWorkerProvider);

/// Handles worker arguments, excluding the executable name, before application startup.
///
/// Returns `None` for normal arguments and enables re-execution of this binary.
/// Worker invocations always return an exit code, including malformed requests
/// and requests for a backend not linked into the binary. Callers must exit with
/// that code instead of continuing into application startup.
pub fn try_run_worker(args: &[String]) -> Option<i32> {
    if args.first().map(String::as_str) != Some(WORKER_COMMAND) {
        REEXEC_ENABLED.store(true, Ordering::Relaxed);
        return None;
    }

    let [_, name] = args else {
        eprintln!("usage: <binary> {WORKER_COMMAND} <backend>");
        return Some(2);
    };
    let Some(provider) =
        inventory::iter::<SandboxWorkerProvider>().find(|provider| provider.name == name)
    else {
        eprintln!("sandbox worker `{name}` is not linked into this binary");
        return Some(2);
    };
    Some((provider.run)())
}

/// Whether this process entered through an early worker-aware startup hook.
pub fn reexec_enabled() -> bool {
    REEXEC_ENABLED.load(Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    use super::*;

    inventory::submit! {
        SandboxWorkerProvider {
            name: "test-sandbox-worker",
            run: || 37,
        }
    }

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn normal_startup_enables_reexecution() {
        for values in [vec![], vec!["serve"], vec!["serve", WORKER_COMMAND]] {
            assert_eq!(try_run_worker(&args(&values)), None);
        }
        assert!(reexec_enabled());
    }

    #[test]
    fn dispatches_exact_worker_invocation() {
        assert_eq!(
            try_run_worker(&args(&[WORKER_COMMAND, "test-sandbox-worker"])),
            Some(37)
        );
    }

    #[test]
    fn unlinked_worker_does_not_fall_through_to_application() {
        assert_eq!(
            try_run_worker(&args(&[WORKER_COMMAND, "missing-sandbox-worker"])),
            Some(2)
        );
    }

    #[test]
    fn malformed_worker_invocation_does_not_run_provider_or_application() {
        for values in [
            vec![WORKER_COMMAND],
            vec![WORKER_COMMAND, "test-sandbox-worker", "unexpected"],
        ] {
            assert_eq!(try_run_worker(&args(&values)), Some(2));
        }
    }
}
