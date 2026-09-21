//! Playful spinner copy for the slow network waits in setup (eve `setup/cli/whimsy.ts`).
//!
//! Pools are keyed by task on purpose: every message still names the step it
//! belongs to, so when a wait hangs the preceding line tells the user which
//! step is stuck. `{detail}` is replaced by the call site's specifics, e.g. a
//! target name.
//!
//! eve's default picker is `Math.random`; the workspace has no `rand`
//! dependency and the brief forbids adding one, so the default picker here
//! draws one word of OS entropy through `std::collections::hash_map::RandomState`
//! (already how libstd itself seeds `HashMap`) instead of a disallowed clock
//! read.

use std::collections::HashMap;
use std::sync::Mutex;

/// The task a spinner is waiting on (eve `WhimsyTask`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WhimsyTask {
    Auth,
    Targets,
    Resources,
    ResourceName,
    ResourceDetect,
}

fn pools() -> &'static HashMap<WhimsyTask, &'static [&'static str]> {
    static POOLS: std::sync::OnceLock<HashMap<WhimsyTask, &'static [&'static str]>> =
        std::sync::OnceLock::new();
    POOLS.get_or_init(|| {
        let mut map = HashMap::new();
        map.insert(
            WhimsyTask::Auth,
            &[
                "Knocking on the deploy target's door...",
                "Checking your login...",
                "Making sure the target remembers you...",
                "Flashing your badge...",
                "Whispering the secret handshake...",
                "Confirming you are who the target thinks you are...",
            ][..],
        );
        map.insert(
            WhimsyTask::Targets,
            &[
                "Rounding up your deploy targets...",
                "Summoning your deploy targets...",
                "Asking which targets you run with...",
                "Counting heads across your deploy targets...",
                "Taking attendance of your deploy targets...",
                "Mapping out your deploy targets...",
            ][..],
        );
        map.insert(
            WhimsyTask::Resources,
            &[
                "Leafing through the resources in {detail}...",
                "Fetching the resources in {detail}...",
                "Seeing what {detail} has been building...",
                "Dusting off the resources in {detail}...",
                "Taking inventory of {detail}'s resources...",
                "Peeking into {detail}'s resource shelf...",
            ][..],
        );
        map.insert(
            WhimsyTask::ResourceName,
            &[
                "Checking that name against {detail}...",
                "Making sure {detail} has room for that name...",
                "Seeing if that name is taken in {detail}...",
                "Calling dibs on that name in {detail}...",
                "Scanning {detail} for name collisions...",
            ][..],
        );
        map.insert(
            WhimsyTask::ResourceDetect,
            &[
                "Checking the current deploy target...",
                "Seeing which deploy target lives here...",
                "Sniffing out the deploy target in this directory...",
                "Reading this directory's deployment papers...",
                "Looking up who deploys this directory...",
            ][..],
        );
        map
    })
}

/// Last pick per task, so consecutive calls in one process never repeat the
/// same line — repeats read as a glitch, and back-to-back waits on the same
/// task (e.g. a retry) are exactly when variety matters.
fn last_pick() -> &'static Mutex<HashMap<WhimsyTask, usize>> {
    static LAST_PICK: std::sync::OnceLock<Mutex<HashMap<WhimsyTask, usize>>> =
        std::sync::OnceLock::new();
    LAST_PICK.get_or_init(|| Mutex::new(HashMap::new()))
}

/// A non-cryptographic source of one `[0, 1)` float, seeded from
/// [`std::collections::hash_map::RandomState`]'s OS-derived entropy rather
/// than a clock (see the module doc comment).
fn random_unit() -> f64 {
    use std::collections::hash_map::RandomState;
    use std::hash::{BuildHasher, Hasher};
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u8(0);
    let bits = hasher.finish();
    // Top 53 bits give a double with full mantissa precision, matching the
    // usual `u64 -> f64 in [0, 1)` construction.
    (bits >> 11) as f64 * (1.0 / (1u64 << 53) as f64)
}

/// Picks one message from the task's pool, never the same one twice in a
/// row. `pick` is injectable so tests (or deterministic contexts) can pin
/// the choice; the default rolls per call.
pub fn whimsy_for(task: WhimsyTask, detail: Option<&str>) -> String {
    whimsy_for_with(task, detail, random_unit)
}

/// [`whimsy_for`] with an injectable picker, for deterministic tests.
pub fn whimsy_for_with(task: WhimsyTask, detail: Option<&str>, pick: impl Fn() -> f64) -> String {
    let pool = pools()[&task];
    let apply_detail = |message: &str| match detail {
        Some(detail) => message.replace("{detail}", detail),
        None => message.to_string(),
    };
    if pool.len() <= 1 {
        return apply_detail(pool.first().copied().unwrap_or(""));
    }
    let mut guard = last_pick()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let previous = guard.get(&task).copied();
    // Roll over the pool minus the previous pick, then skip past it.
    let size = match previous {
        Some(_) => pool.len() - 1,
        None => pool.len(),
    };
    let mut index = ((pick() * size as f64) as usize).min(size - 1);
    if let Some(previous) = previous
        && index >= previous
    {
        index += 1;
    }
    guard.insert(task, index);
    apply_detail(pool.get(index).or(pool.first()).copied().unwrap_or(""))
}

/// Exposed so tests can assert membership instead of pinning one phrasing.
pub fn whimsy_pool(task: WhimsyTask) -> &'static [&'static str] {
    pools()[&task]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn substitutes_detail_into_the_chosen_message() {
        let message = whimsy_for_with(WhimsyTask::Resources, Some("prod"), || 0.0);
        assert!(message.contains("prod"));
        assert!(!message.contains("{detail}"));
    }

    #[test]
    fn never_repeats_the_previous_pick_in_a_row() {
        let mut previous = whimsy_for_with(WhimsyTask::Auth, None, || 0.0);
        for step in 1..20 {
            let pick_value = (step as f64) / 20.0;
            let next = whimsy_for_with(WhimsyTask::Auth, None, move || pick_value);
            assert_ne!(next, previous);
            previous = next;
        }
    }

    #[test]
    fn every_message_belongs_to_its_pool() {
        let message = whimsy_for_with(WhimsyTask::Targets, None, || 0.5);
        assert!(whimsy_pool(WhimsyTask::Targets).contains(&message.as_str()));
    }
}
