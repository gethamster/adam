//! ULID generation with eve's exact encoding and monotonic semantics (`shared/ulid.ts`).
//!
//! Ids lead with a 48-bit millisecond timestamp then 80 bits of randomness in Crockford base32.
//! Ordering holds within one generator: ids minted in the same millisecond increment the random
//! tail, and a backwards clock pins to the last millisecond observed.
//!
//! `shared/ulid.test.ts`'s "throws when Web Crypto is unavailable" is **adapted**: eve's
//! `createUlidFactory` reads `globalThis.crypto.getRandomValues`, which a test can stub away;
//! [`SystemUlidSource`] always has OS randomness through the `rand` crate, so there is no
//! "unavailable" state to throw on.

use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use rand::RngCore;

// Crockford base32: omits I, L, O, and U, and sorts in raw-bit order.
const ENCODING: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const TIME_CHARS: usize = 10;
const TIME_MAX: u64 = (1u64 << 48) - 1;
const RANDOM_BYTES: usize = 10;
const RANDOM_CHARS: usize = 16;

/// Character count of a ULID: a 10-char timestamp then a 16-char random tail.
pub const ULID_LENGTH: usize = TIME_CHARS + RANDOM_CHARS;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum UlidError {
    #[error("Cannot mint a ULID: timestamp must be an integer from 0 to {TIME_MAX}.")]
    TimestampOutOfRange,
    #[error("Cannot mint a ULID: random component overflowed at the maximum timestamp.")]
    RandomOverflow,
}

/// Clock and entropy source for a [`UlidFactory`]. Tests substitute deterministic sources.
pub trait UlidSource {
    /// Current wall-clock time in milliseconds since the Unix epoch.
    fn now_ms(&mut self) -> u64;
    /// Fills `target` with random bytes.
    fn fill_random(&mut self, target: &mut [u8; RANDOM_BYTES]);
}

/// System clock + OS randomness.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemUlidSource;

impl UlidSource for SystemUlidSource {
    #[allow(clippy::disallowed_methods)] // the one legitimate wall-clock read: id minting
    fn now_ms(&mut self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }
    fn fill_random(&mut self, target: &mut [u8; RANDOM_BYTES]) {
        rand::rng().fill_bytes(target);
    }
}

/// An independent ULID generator with its own monotonic state (`createUlidFactory`).
#[derive(Debug)]
pub struct UlidFactory<S: UlidSource = SystemUlidSource> {
    last_time_ms: Option<u64>,
    last_random: [u8; RANDOM_BYTES],
    source: S,
}

impl Default for UlidFactory<SystemUlidSource> {
    fn default() -> Self {
        Self::with_source(SystemUlidSource)
    }
}

impl<S: UlidSource> UlidFactory<S> {
    pub fn with_source(source: S) -> Self {
        Self {
            last_time_ms: None,
            last_random: [0; RANDOM_BYTES],
            source,
        }
    }

    /// Mints one ULID.
    pub fn mint(&mut self) -> Result<String, UlidError> {
        let now = self.source.now_ms();
        if now > TIME_MAX {
            return Err(UlidError::TimestampOutOfRange);
        }
        match self.last_time_ms {
            Some(last) if now <= last => {
                if !increment_random(&mut self.last_random) {
                    // 2^80 ids in one millisecond: advance the logical clock rather than block.
                    if last == TIME_MAX {
                        return Err(UlidError::RandomOverflow);
                    }
                    self.last_time_ms = Some(last + 1);
                    self.source.fill_random(&mut self.last_random);
                }
            }
            _ => {
                self.last_time_ms = Some(now);
                self.source.fill_random(&mut self.last_random);
            }
        }
        let time = self.last_time_ms.expect("set above");
        let mut out = String::with_capacity(ULID_LENGTH);
        out.push_str(&encode_time(time));
        out.push_str(&encode_random(&self.last_random));
        Ok(out)
    }
}

static GLOBAL: Mutex<Option<UlidFactory>> = Mutex::new(None);

/// Mints a ULID from the process-wide generator (`createUlid`).
///
/// Panics only if the clock is outside the 48-bit range, which mirrors eve throwing rather than
/// weakening the randomness.
pub fn create_ulid() -> String {
    let mut guard = GLOBAL.lock().unwrap_or_else(|e| e.into_inner());
    let factory = guard.get_or_insert_with(UlidFactory::default);
    factory.mint().expect("ULID mint failed")
}

/// Returns true when `value` is shaped like a ULID: 26 Crockford base32 characters whose leading
/// character is `0`-`7`. Shape-only; does not prove the value was minted here.
pub fn is_ulid(value: &str) -> bool {
    if value.len() != ULID_LENGTH {
        return false;
    }
    let bytes = value.as_bytes();
    match ENCODING.iter().position(|c| *c == bytes[0]) {
        Some(index) if index <= 7 => {}
        _ => return false,
    }
    bytes.iter().all(|b| ENCODING.contains(b))
}

fn encode_time(time_ms: u64) -> String {
    let mut remaining = time_ms;
    let mut encoded = [0u8; TIME_CHARS];
    for slot in encoded.iter_mut().rev() {
        *slot = ENCODING[(remaining % 32) as usize];
        remaining /= 32;
    }
    String::from_utf8(encoded.to_vec()).expect("ascii")
}

/// Encodes 80 bits as 16 five-bit groups: an exact fit, so no padding.
fn encode_random(bytes: &[u8; RANDOM_BYTES]) -> String {
    let mut buffer: u32 = 0;
    let mut buffered_bits = 0u32;
    let mut encoded = String::with_capacity(RANDOM_CHARS);
    for byte in bytes {
        buffer = (buffer << 8) | u32::from(*byte);
        buffered_bits += 8;
        while buffered_bits >= 5 {
            buffered_bits -= 5;
            encoded.push(ENCODING[((buffer >> buffered_bits) & 31) as usize] as char);
        }
        buffer &= (1 << buffered_bits) - 1;
    }
    encoded
}

/// Adds one to a big-endian counter in place. Returns false on overflow.
fn increment_random(bytes: &mut [u8; RANDOM_BYTES]) -> bool {
    for index in (0..bytes.len()).rev() {
        if bytes[index] < 0xff {
            bytes[index] += 1;
            for later in bytes.iter_mut().skip(index + 1) {
                *later = 0;
            }
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Stub {
        now: u64,
        random: [u8; RANDOM_BYTES],
    }
    impl UlidSource for Stub {
        fn now_ms(&mut self) -> u64 {
            self.now
        }
        fn fill_random(&mut self, target: &mut [u8; RANDOM_BYTES]) {
            *target = self.random;
        }
    }
    fn factory(now: u64, random: [u8; RANDOM_BYTES]) -> UlidFactory<Stub> {
        UlidFactory::with_source(Stub { now, random })
    }
    fn ms(iso: &str) -> u64 {
        chrono::DateTime::parse_from_rfc3339(iso)
            .unwrap()
            .timestamp_millis() as u64
    }

    #[test]
    fn produces_a_26_character_crockford_value() {
        let id = create_ulid();
        assert_eq!(id.len(), ULID_LENGTH);
        assert!(is_ulid(&id));
        assert!(matches!(id.as_bytes()[0], b'0'..=b'7'));
    }

    #[test]
    fn draws_from_the_process_wide_generator_without_repeating() {
        let ids: std::collections::HashSet<_> = (0..1000).map(|_| create_ulid()).collect();
        assert_eq!(ids.len(), 1000);
    }

    #[test]
    fn matches_the_ulid_spec_canonical_full_encoding() {
        let mut f = factory(
            1_469_922_850_259,
            [0xd6, 0x76, 0x4c, 0x61, 0xef, 0xb9, 0x93, 0x02, 0xbd, 0x5b],
        );
        assert_eq!(f.mint().unwrap(), "01ARZ3NDEKTSV4RRFFQ69G5FAV");
    }

    #[test]
    fn encodes_the_timestamp_exactly_as_the_spec_does() {
        let mut f = factory(0, [0; 10]);
        assert_eq!(&f.mint().unwrap()[..10], "0000000000");
        f.source.now = ms("2026-07-27T00:00:00.000Z");
        assert_eq!(&f.mint().unwrap()[..10], "01KYGDY300");
        f.source.now = ms("2030-01-01T00:00:00.000Z");
        assert_eq!(&f.mint().unwrap()[..10], "01Q3DCBD00");
    }

    #[test]
    fn accepts_the_largest_timestamp_and_rejects_overflow() {
        let mut f = factory(TIME_MAX, [0; 10]);
        assert_eq!(f.mint().unwrap(), "7ZZZZZZZZZ0000000000000000");
        let mut f = factory(TIME_MAX + 1, [0; 10]);
        assert_eq!(f.mint(), Err(UlidError::TimestampOutOfRange));
    }

    #[test]
    fn throws_when_the_random_component_overflows_at_the_maximum_timestamp() {
        let mut f = factory(TIME_MAX, [0xff; 10]);
        assert_eq!(f.mint().unwrap(), "7ZZZZZZZZZZZZZZZZZZZZZZZZZ");
        assert_eq!(f.mint(), Err(UlidError::RandomOverflow));
        assert_eq!(f.mint(), Err(UlidError::RandomOverflow));
    }

    #[test]
    fn sorts_in_emission_order_within_one_millisecond() {
        let mut f = factory(ms("2026-07-27T00:00:00.000Z"), [0; 10]);
        let ids: Vec<_> = (0..500).map(|_| f.mint().unwrap()).collect();
        let mut sorted = ids.clone();
        sorted.sort();
        assert_eq!(ids, sorted);
        assert_eq!(
            ids.iter().collect::<std::collections::HashSet<_>>().len(),
            ids.len()
        );
    }

    /// eve: "sorts later timestamps after earlier ones" and, hand-checked as also covered here,
    /// "stays monotonic when the clock moves backwards".
    #[test]
    fn sorts_later_timestamps_after_earlier_ones_and_stays_monotonic_backwards() {
        let mut f = factory(ms("2026-07-27T00:00:00.000Z"), [0; 10]);
        let earlier = f.mint().unwrap();
        f.source.now = ms("2026-07-27T00:00:01.000Z");
        let later = f.mint().unwrap();
        assert!(earlier < later);
        f.source.now = ms("2026-07-27T00:00:00.000Z");
        let pinned = f.mint().unwrap();
        assert!(later < pinned);
    }

    /// eve: "isolates each generator's state from the others".
    #[test]
    fn isolates_each_generators_state_from_the_others() {
        let mut settled = factory(ms("2026-07-27T00:00:05.000Z"), [0; 10]);
        settled.mint().unwrap();

        let mut fresh = factory(ms("2026-07-27T00:00:00.000Z"), [0; 10]);
        assert!(fresh.mint().unwrap() < settled.mint().unwrap());
    }

    /// eve: "accepts values this module mints".
    #[test]
    fn accepts_values_this_module_mints() {
        assert!(is_ulid(&create_ulid()));
    }

    #[test]
    fn is_ulid_rejects_wrong_length_or_non_crockford() {
        let id = create_ulid();
        assert!(!is_ulid(&id[1..]));
        assert!(!is_ulid(&format!("{id}0")));
        assert!(!is_ulid(&format!("8{}", "0".repeat(25))));
        assert!(!is_ulid(&format!("U{}", &id[1..])));
    }
}
