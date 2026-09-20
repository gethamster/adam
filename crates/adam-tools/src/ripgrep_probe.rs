//! Memoized `rg` availability probe per sandbox session (`execution/sandbox/ripgrep-probe.ts`).

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use adam_definitions::sandbox::{SandboxRunOptions, SandboxSession};
use parking_lot::Mutex;
use tokio::sync::OnceCell;

const RIPGREP_PROBE_COMMAND: &str = "command -v rg >/dev/null 2>&1 || exit 127; rg --line-number --color=never --hidden --glob '!.git/*' --max-count 1 -- '__eve_ripgrep_probe_never_matches__' /workspace";

type Probes = Mutex<HashMap<String, Arc<OnceCell<bool>>>>;
static PROBES: LazyLock<Probes> = LazyLock::new(|| Mutex::new(HashMap::new()));

/// Returns `true` when `rg` is on PATH and supports the options eve uses. Cached per session; a
/// probe that itself fails is treated as unavailable and retried on the next call.
pub async fn ripgrep_is_available(session: &dyn SandboxSession) -> bool {
    let cell = PROBES
        .lock()
        .entry(session.id().to_string())
        .or_insert_with(|| Arc::new(OnceCell::new()))
        .clone();
    let probe = cell
        .get_or_try_init(|| async {
            let result = session
                .run(SandboxRunOptions::shell(RIPGREP_PROBE_COMMAND))
                .await?;
            Ok::<bool, adam_definitions::BoxError>(
                (result.exit_code == 0 || result.exit_code == 1) && result.stderr.trim().is_empty(),
            )
        })
        .await;
    match probe {
        Ok(available) => *available,
        Err(_) => {
            PROBES.lock().remove(session.id());
            false
        }
    }
}

/// Forgets the cached probe for a session (tests and session teardown).
pub fn forget_ripgrep_probe(session_id: &str) {
    PROBES.lock().remove(session_id);
}
