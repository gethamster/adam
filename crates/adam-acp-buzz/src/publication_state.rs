//! File-lock-based idempotent publication reservations
//! (`eve-buzz-acp-adapter/src/publication-state.ts`).
//!
//! Buzz gives no delivery guarantee stronger than "the CLI process exited", and the proxy itself
//! can restart mid-turn, so a triggering event's reply is published at most once by racing every
//! local connector process on an exclusive lock file named after the event, backed by three
//! terminal marker files (`.published`, `.unknown`) it commits to on the way out.

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use sha2::{Digest, Sha256};

use crate::types::BuzzRoute;

/// A reservation held for one triggering event's publication attempt.
pub struct PublicationReservation {
    lock_path: PathBuf,
    published_path: PathBuf,
    unknown_path: PathBuf,
}

/// The outcome of attempting to reserve a publication.
pub enum PublicationState {
    /// A fresh reservation: the caller may attempt delivery and must call exactly one of
    /// [`PublicationReservation::commit`], [`PublicationReservation::mark_unknown`], or
    /// [`PublicationReservation::release`].
    Reserved(PublicationReservation),
    /// A previous attempt already published successfully; do not retry.
    Published,
    /// A previous attempt's delivery status could not be confirmed; do not retry automatically.
    Unknown,
}

/// The idempotency key for a triggering event: its channel and event id, ignoring the reply
/// anchor (a reply-to choice never changes which event the reply is *for*), matching eve's
/// `publicationKey`.
pub fn publication_key(route: &BuzzRoute) -> String {
    let mut hasher = Sha256::new();
    hasher.update(route.channel_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(route.triggering_event_id.as_bytes());
    hex::encode(hasher.finalize())
}

/// Reserves `key` for publication under `directory`, matching eve's `reservePublication`:
/// returns the terminal state if one is already recorded, otherwise takes an exclusive lock (via
/// `O_EXCL` create) and returns a live [`PublicationReservation`] — or, if the lock is already
/// held by another process and is not older than `stale_after`, an error.
pub async fn reserve_publication(
    directory: &Path,
    key: &str,
    stale_after: std::time::Duration,
) -> Result<PublicationState, crate::BoxError> {
    tokio::fs::create_dir_all(directory).await?;
    let lock_path = directory.join(format!("{key}.lock"));
    let published_path = directory.join(format!("{key}.published"));
    let unknown_path = directory.join(format!("{key}.unknown"));

    if tokio::fs::metadata(&published_path).await.is_ok() {
        return Ok(PublicationState::Published);
    }
    if tokio::fs::metadata(&unknown_path).await.is_ok() {
        return Ok(PublicationState::Unknown);
    }

    match create_exclusive(&lock_path).await {
        Ok(()) => Ok(PublicationState::Reserved(PublicationReservation {
            lock_path,
            published_path,
            unknown_path,
        })),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            if tokio::fs::metadata(&published_path).await.is_ok() {
                return Ok(PublicationState::Published);
            }
            if tokio::fs::metadata(&unknown_path).await.is_ok() {
                return Ok(PublicationState::Unknown);
            }
            let age = match tokio::fs::metadata(&lock_path).await {
                Ok(metadata) => lock_age(&metadata),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    return Box::pin(reserve_publication(directory, key, stale_after)).await;
                }
                Err(error) => return Err(error.into()),
            };
            if age < stale_after {
                return Err("A Buzz reply for this event is already being published".into());
            }
            let _ = tokio::fs::remove_file(&lock_path).await;
            Box::pin(reserve_publication(directory, key, stale_after)).await
        }
        Err(error) => Err(error.into()),
    }
}

impl PublicationReservation {
    /// Records this publication as successfully delivered.
    pub async fn commit(self) -> Result<(), crate::BoxError> {
        tokio::fs::rename(&self.lock_path, &self.published_path).await?;
        Ok(())
    }

    /// Records this publication's delivery status as unknown, blocking future automatic retries.
    pub async fn mark_unknown(self) -> Result<(), crate::BoxError> {
        tokio::fs::rename(&self.lock_path, &self.unknown_path).await?;
        Ok(())
    }

    /// Releases the lock without recording a terminal outcome, allowing a later retry.
    pub async fn release(self) -> Result<(), crate::BoxError> {
        let _ = tokio::fs::remove_file(&self.lock_path).await;
        Ok(())
    }
}

async fn create_exclusive(path: &Path) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt;
    let mut file = tokio::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .await?;
    let payload = format!(
        "{{\"pid\":{},\"createdAt\":\"{}\"}}",
        std::process::id(),
        chrono::Utc::now().to_rfc3339()
    );
    file.write_all(payload.as_bytes()).await?;
    Ok(())
}

fn lock_age(metadata: &std::fs::Metadata) -> std::time::Duration {
    let modified = metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH);
    SystemTime::now()
        .duration_since(modified)
        .unwrap_or(std::time::Duration::ZERO)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn route() -> BuzzRoute {
        BuzzRoute {
            channel_id: "8bdf2680-5c6d-52e6-be27-8c688fb81262".to_string(),
            triggering_event_id: "a".repeat(64),
            reply_to: Some("c".repeat(64)),
        }
    }

    #[test]
    fn uses_the_selected_channel_and_triggering_event_as_its_idempotency_key() {
        let first = publication_key(&route());
        let mut other = route();
        other.triggering_event_id = "b".repeat(64);
        let second = publication_key(&other);
        let mut same_event_at_top_level = route();
        same_event_at_top_level.reply_to = None;
        let same_event_at_top_level = publication_key(&same_event_at_top_level);

        assert_ne!(first, second);
        assert_eq!(first, same_event_at_top_level);
    }

    #[tokio::test]
    async fn permits_exactly_one_successful_publication_for_a_triggering_event() {
        let directory = tempfile::tempdir().unwrap();
        let reservation = reserve_publication(directory.path(), "event", Duration::from_secs(1))
            .await
            .unwrap();
        let PublicationState::Reserved(reservation) = reservation else {
            panic!("expected a fresh reservation");
        };

        let conflict = reserve_publication(directory.path(), "event", Duration::from_secs(1)).await;
        assert!(conflict.is_err());

        reservation.commit().await.unwrap();
        let published = reserve_publication(directory.path(), "event", Duration::from_secs(1))
            .await
            .unwrap();
        assert!(matches!(published, PublicationState::Published));
    }

    #[tokio::test]
    async fn blocks_retries_whose_delivery_status_is_unknown() {
        let directory = tempfile::tempdir().unwrap();
        let reservation = reserve_publication(directory.path(), "event", Duration::from_secs(1))
            .await
            .unwrap();
        let PublicationState::Reserved(reservation) = reservation else {
            panic!("expected a fresh reservation");
        };
        reservation.mark_unknown().await.unwrap();

        let retry = reserve_publication(directory.path(), "event", Duration::ZERO)
            .await
            .unwrap();
        assert!(matches!(retry, PublicationState::Unknown));
    }

    #[tokio::test]
    async fn releases_a_failed_publication_for_a_later_retry() {
        let directory = tempfile::tempdir().unwrap();
        let reservation = reserve_publication(directory.path(), "event", Duration::from_secs(1))
            .await
            .unwrap();
        let PublicationState::Reserved(reservation) = reservation else {
            panic!("expected a fresh reservation");
        };
        reservation.release().await.unwrap();

        let retry = reserve_publication(directory.path(), "event", Duration::from_secs(1))
            .await
            .unwrap();
        assert!(matches!(retry, PublicationState::Reserved(_)));
    }

    #[tokio::test]
    async fn reclaims_an_abandoned_reservation_after_its_lease_expires() {
        let directory = tempfile::tempdir().unwrap();
        let first = reserve_publication(directory.path(), "event", Duration::ZERO)
            .await
            .unwrap();
        assert!(matches!(first, PublicationState::Reserved(_)));
        // Give the filesystem's mtime resolution a moment to pass so age > 0.
        tokio::time::sleep(Duration::from_millis(10)).await;
        let reclaimed = reserve_publication(directory.path(), "event", Duration::ZERO)
            .await
            .unwrap();
        assert!(matches!(reclaimed, PublicationState::Reserved(_)));
    }
}
