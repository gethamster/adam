use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use adam::prelude::*;
use tokio::sync::Notify;

const EXPECTED_CONCURRENT_CALLS: usize = 10;
const BARRIER_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Deserialize, JsonSchema)]
pub struct Input {
    pub label: String,
}

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Output {
    pub concurrent_calls_at_release: usize,
    pub label: String,
}

#[derive(Default)]
struct Counters {
    arrived: usize,
    departed: usize,
    released: bool,
}

struct BarrierState {
    counters: Mutex<Counters>,
    notify: Notify,
}

static ACTIVE_BARRIER: OnceLock<Mutex<Option<Arc<BarrierState>>>> = OnceLock::new();

fn active_barrier_slot() -> &'static Mutex<Option<Arc<BarrierState>>> {
    ACTIVE_BARRIER.get_or_init(|| Mutex::new(None))
}

/// Joins the process-wide fanout barrier, creating it if no round is in progress.
fn join_barrier() -> Result<Arc<BarrierState>, anyhow::Error> {
    let mut slot = active_barrier_slot().lock().unwrap();
    let barrier = slot
        .get_or_insert_with(|| {
            Arc::new(BarrierState {
                counters: Mutex::new(Counters::default()),
                notify: Notify::new(),
            })
        })
        .clone();
    drop(slot);

    let mut counters = barrier.counters.lock().unwrap();
    if counters.arrived >= EXPECTED_CONCURRENT_CALLS {
        anyhow::bail!("fanout-barrier received more than ten concurrent calls");
    }
    counters.arrived += 1;
    let just_released = counters.arrived == EXPECTED_CONCURRENT_CALLS;
    if just_released {
        counters.released = true;
    }
    drop(counters);
    if just_released {
        barrier.notify.notify_waiters();
    }
    Ok(barrier)
}

/// Test-only tool: waits for ten concurrent calls before releasing them. Only call when the
/// user explicitly asks to use `fanout-barrier`.
#[adam::tool]
pub async fn fanout_barrier(input: Input, _ctx: &dyn ToolContext) -> Result<Output, anyhow::Error> {
    let barrier = join_barrier()?;

    let concurrent_calls_at_release = loop {
        // Registering `notified()` before re-checking the condition is the documented-safe
        // tokio idiom: any `notify_waiters()` call racing with this one is still observed.
        let notified = barrier.notify.notified();
        {
            let counters = barrier.counters.lock().unwrap();
            if counters.released {
                break counters.arrived;
            }
        }
        if tokio::time::timeout(BARRIER_TIMEOUT, notified)
            .await
            .is_err()
        {
            anyhow::bail!("fanout-barrier timed out waiting for ten concurrent calls");
        }
    };

    let mut counters = barrier.counters.lock().unwrap();
    counters.departed += 1;
    let done = counters.departed == counters.arrived;
    drop(counters);
    if done {
        let mut slot = active_barrier_slot().lock().unwrap();
        if let Some(current) = slot.as_ref()
            && Arc::ptr_eq(current, &barrier)
        {
            *slot = None;
        }
    }

    Ok(Output {
        concurrent_calls_at_release,
        label: input.label,
    })
}
