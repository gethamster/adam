//! Port of eve's `cli/dev/tui/turn-clock.ts`.
//!
//! One turn's wall clock and summed token flow. "When did this turn start" is a single fact;
//! this object is its single representation — armed once per turn (a prompt submit, or an
//! `--input` turn arming itself), fed by step usage reports, and consumed exactly once by the
//! end-of-turn coda. Multi-pass turns (question answers, connection authorizations) re-stream
//! without re-arming, so one turn gets one coda.

use std::sync::Arc;

use crate::env::Clock;

/// The summed token flow for a turn.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TurnUsage {
    /// Prompt tokens.
    pub input_tokens: u64,
    /// Response tokens.
    pub output_tokens: u64,
}

/// What [`TurnClock::settle`] hands the coda.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SettledTurn {
    /// Wall time from arm to settle.
    pub elapsed_ms: i64,
    /// Prompt tokens summed over the turn.
    pub input_tokens: u64,
    /// Response tokens summed over the turn.
    pub output_tokens: u64,
}

/// eve's `TurnClock`.
pub struct TurnClock {
    clock: Arc<dyn Clock>,
    started_at_ms: Option<i64>,
    usage: TurnUsage,
}

impl std::fmt::Debug for TurnClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TurnClock")
            .field("started_at_ms", &self.started_at_ms)
            .field("usage", &self.usage)
            .finish()
    }
}

impl TurnClock {
    /// A clock reading time from `clock`.
    #[must_use]
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            started_at_ms: None,
            usage: TurnUsage::default(),
        }
    }

    /// Starts the turn: resets the summed flow and stamps the clock.
    pub fn arm(&mut self) {
        self.started_at_ms = Some(self.clock.now_ms());
        self.usage = TurnUsage::default();
    }

    /// Whether a turn is in flight.
    #[must_use]
    pub fn armed(&self) -> bool {
        self.started_at_ms.is_some()
    }

    /// When the turn started.
    #[must_use]
    pub fn started_at_ms(&self) -> Option<i64> {
        self.started_at_ms
    }

    /// The summed flow so far.
    #[must_use]
    pub fn usage(&self) -> TurnUsage {
        self.usage
    }

    /// Adds one step's reported usage.
    pub fn add_usage(&mut self, input_tokens: Option<u64>, output_tokens: Option<u64>) {
        self.usage.input_tokens += input_tokens.unwrap_or(0);
        self.usage.output_tokens += output_tokens.unwrap_or(0);
    }

    /// Consumes the armed clock, returning the turn's elapsed time and summed flow — or `None`
    /// when no turn was armed (the coda's "already settled" signal).
    ///
    /// The flow survives the settle so a repaint between the coda and the next arm still reads
    /// the last turn's numbers.
    pub fn settle(&mut self) -> Option<SettledTurn> {
        let started_at_ms = self.started_at_ms.take()?;
        Some(SettledTurn {
            elapsed_ms: self.clock.now_ms() - started_at_ms,
            input_tokens: self.usage.input_tokens,
            output_tokens: self.usage.output_tokens,
        })
    }

    /// Drops the clock without a coda (conversation boundaries).
    pub fn reset(&mut self) {
        self.started_at_ms = None;
        self.usage = TurnUsage::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::FixedClock;

    #[test]
    fn one_turn_settles_once_and_keeps_its_flow() {
        let clock = Arc::new(FixedClock::new(1_000));
        let mut turn = TurnClock::new(clock.clone());
        assert!(!turn.armed());
        assert_eq!(turn.settle(), None);

        turn.arm();
        assert!(turn.armed());
        turn.add_usage(Some(10), Some(4));
        turn.add_usage(None, Some(6));
        clock.advance(250);

        assert_eq!(
            turn.settle(),
            Some(SettledTurn {
                elapsed_ms: 250,
                input_tokens: 10,
                output_tokens: 10,
            })
        );
        assert!(!turn.armed());
        // The flow survives the settle.
        assert_eq!(
            turn.usage(),
            TurnUsage {
                input_tokens: 10,
                output_tokens: 10
            }
        );
        assert_eq!(turn.settle(), None);
    }

    #[test]
    fn arming_again_clears_the_flow_and_reset_drops_the_coda() {
        let clock = Arc::new(FixedClock::new(0));
        let mut turn = TurnClock::new(clock);
        turn.arm();
        turn.add_usage(Some(5), Some(5));
        turn.arm();
        assert_eq!(turn.usage(), TurnUsage::default());
        turn.add_usage(Some(1), None);
        turn.reset();
        assert!(!turn.armed());
        assert_eq!(turn.usage(), TurnUsage::default());
        assert_eq!(turn.settle(), None);
    }
}
