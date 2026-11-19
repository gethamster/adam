//! Identifier formats shared with eve's workflow world: `wrun_<ulid>` run ids and slot-addressed
//! event ids.

use adam_protocol::ulid::create_ulid;

pub const RUN_ID_PREFIX: &str = "wrun_";
pub const EVENT_ID_PREFIX: &str = "evnt_";
const EVENT_SLOT_DIGITS: usize = 26;

/// Mints a new run id (`wrun_` + ULID).
pub fn create_run_id() -> String {
    format!("{RUN_ID_PREFIX}{}", create_ulid())
}

/// The reserved hook correlation committed with a run's initial address.
pub fn start_hook_id(run_id: &str) -> String {
    format!("hook_start_{run_id}")
}

/// Formats a 1-based event slot as its event id (`slotToEventId`).
pub fn slot_to_event_id(slot: u64) -> String {
    format!("{EVENT_ID_PREFIX}{slot:0width$}", width = EVENT_SLOT_DIGITS)
}

/// Reads the slot out of an event id, or `None` when the id is not slot-shaped.
pub fn event_id_to_slot(event_id: &str) -> Option<u64> {
    let digits = event_id.strip_prefix(EVENT_ID_PREFIX)?;
    if digits.len() != EVENT_SLOT_DIGITS || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// Mints a worker id.
pub fn create_worker_id() -> String {
    format!("wrkr_{}", create_ulid())
}

/// Mints an opaque hook token when the workflow did not supply one.
pub fn create_hook_token() -> String {
    format!("hook_{}", create_ulid())
}

/// Mints an unguessable framework callback capability, retained by the hook creation journal.
pub(crate) fn create_callback_hook_token() -> String {
    format!("hk_{}", hex::encode(rand::random::<[u8; 32]>()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_ids_are_dense_slots() {
        assert_eq!(slot_to_event_id(1), "evnt_00000000000000000000000001");
        assert_eq!(
            event_id_to_slot("evnt_00000000000000000000000042"),
            Some(42)
        );
        assert_eq!(event_id_to_slot("evnt_1"), None);
        assert!(create_run_id().starts_with("wrun_"));
    }
}
