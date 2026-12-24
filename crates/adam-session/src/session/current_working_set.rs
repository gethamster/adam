//! Bounded current reads: unfinished work plus entries belonging to running native owners.
//! Completed history is fetched only by an explicit key, never by a full-group scan.
use super::{SessionResult, invalid};
use adam_protocol::JsonValue;
use adam_workflow::{SharedStore, store::SessionProjectionEntry};
use std::collections::BTreeMap;

/// The records that settled an approval as approved while its call has not started. A session
/// that waits for the other answers of a batch settles each approval at once, and the call then
/// starts in a later step, which must still prove the approval.
pub(crate) const APPROVED_CALL_SOURCE: &str = "approval-settled-source";

pub(crate) async fn entry(
    store: &SharedStore,
    run: &str,
    group: &str,
    key: &str,
) -> SessionResult<Option<(SessionProjectionEntry, JsonValue)>> {
    let Some(entry) = store.session_projection_entry(run, group, key).await? else {
        return Ok(None);
    };
    if entry.group != group || entry.key != key {
        return Err(invalid());
    }
    let value = store.get_journal_value(run, &entry.value).await?;
    Ok(Some((entry, value)))
}

pub(crate) async fn entries(
    store: &SharedStore,
    run: &str,
    group: &str,
    partitions: &[String],
) -> SessionResult<Vec<(SessionProjectionEntry, JsonValue)>> {
    let mut entries = BTreeMap::<String, (SessionProjectionEntry, JsonValue)>::new();
    let queries = std::iter::once((None, true))
        .chain(partitions.iter().map(|key| (Some(key.as_str()), false)));
    for (partition, active) in queries {
        let mut after = None;
        loop {
            let page = store
                .session_projection_entries(run, group, partition, active, after.as_deref(), 128)
                .await?;
            if page.is_empty() {
                break;
            }
            let references = page
                .iter()
                .map(|entry| entry.value.clone())
                .collect::<Vec<_>>();
            let values = store.get_journal_values(run, &references).await?;
            if values.len() != page.len() {
                return Err(invalid());
            }
            for (entry, value) in page.into_iter().zip(values) {
                if entry.group != group
                    || partition.is_some_and(|p| p != entry.partition)
                    || (active && !entry.active)
                    || after.as_ref().is_some_and(|key| key >= &entry.key)
                {
                    return Err(invalid());
                }
                after = Some(entry.key.clone());
                if let Some((prior, old_value)) = entries.get(&entry.key)
                    && (prior != &entry || old_value != &value)
                {
                    return Err(invalid());
                }
                entries.insert(entry.key.clone(), (entry, value));
            }
        }
    }
    Ok(entries.into_values().collect())
}
