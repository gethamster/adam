//! Replaying conversations from before each speaker's messages waited for their own turn.
//!
//! Earlier builds took the message of anyone who speaks for the conversation's principal into the
//! turn that ran. A session without a saved position replays all of its history, and that history
//! must be read the way it was written. Where the two orders differ, a mark in history says that
//! the messages were kept apart; without it the recorded choice is repeated, and the first choice
//! history does not hold yet keeps them apart.

use std::sync::atomic::{AtomicBool, Ordering};

use adam_workflow::WorkflowCtx;

use super::turn_principal::Speakers;
use crate::error::SessionResult;
use crate::session_inbox::SessionInbox;

/// Marks in history that another speaker's message was kept out of the turn it arrived in.
const KEPT_APART: &str = "keepSpeakersApart";

/// The order a choice follows between two positions a session can be resumed from. One mark
/// covers them all, and nothing is stored while the two orders agree.
#[derive(Debug, Default)]
pub(super) struct SpeakerOrder {
    marked: AtomicBool,
}

impl SpeakerOrder {
    /// The next choice after a position the session can be resumed from asks history again.
    pub(super) fn reset(&self) {
        self.marked.store(false, Ordering::Relaxed);
    }

    /// Call only for a choice that the two orders make differently.
    pub(super) async fn choose(
        &self,
        ctx: &WorkflowCtx,
        inbox: &SessionInbox,
    ) -> SessionResult<Speakers> {
        if self.marked.load(Ordering::Relaxed) {
            return Ok(Speakers::Apart);
        }
        let Some(mark) = ctx.order_mark(KEPT_APART) else {
            return Ok(Speakers::Together);
        };
        inbox.with_pump(mark).await?;
        self.marked.store(true, Ordering::Relaxed);
        Ok(Speakers::Apart)
    }
}
