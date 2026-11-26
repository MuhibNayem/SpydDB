//! Deterministic pseudo-random harness shared by the property tests.
//!
//! The generator is a xorshift64* with a fixed seed per test so that every
//! failure is reproducible from the test name alone.

#![allow(dead_code)]

use std::sync::mpsc;
use std::thread;
use std::time::Duration;

/// Run `work` on a separate thread and fail the test when it does not finish
/// within `limit`.
///
/// A concurrency bug that deadlocks would otherwise hang the whole suite, so
/// every concurrent test is given an explicit budget.
pub fn with_timeout<T: Send + 'static>(
    limit: Duration,
    work: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (sender, receiver) = mpsc::channel();
    thread::spawn(move || {
        let _ = sender.send(work());
    });

    match receiver.recv_timeout(limit) {
        Ok(value) => value,
        Err(_) => panic!("operation did not complete within {limit:?}"),
    }
}

/// A deterministic xorshift64* pseudo-random generator.
pub struct Rng {
    state: u64,
}

impl Rng {
    /// Create a generator with the given seed. A zero seed is remapped so that
    /// the generator never degenerates.
    pub fn new(seed: u64) -> Self {
        Self { state: seed | 1 }
    }

    /// Produce the next 64-bit value.
    pub fn next_u64(&mut self) -> u64 {
        let mut value = self.state;
        value ^= value >> 12;
        value ^= value << 25;
        value ^= value >> 27;
        self.state = value;
        value.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    /// Produce the next 32-bit value.
    pub fn next_u32(&mut self) -> u32 {
        self.next_u64() as u32
    }

    /// Produce a value in `[0, bound)`, or zero when the bound is zero.
    pub fn below(&mut self, bound: usize) -> usize {
        if bound == 0 {
            return 0;
        }
        (self.next_u64() % bound as u64) as usize
    }

    /// Produce a boolean.
    pub fn boolean(&mut self) -> bool {
        self.next_u64() & 1 == 0
    }

    /// Produce a buffer of `len` pseudo-random bytes.
    pub fn bytes(&mut self, len: usize) -> Vec<u8> {
        let mut buffer = Vec::with_capacity(len);
        while buffer.len() < len {
            buffer.extend_from_slice(&self.next_u64().to_le_bytes());
        }
        buffer.truncate(len);
        buffer
    }

    /// Produce a byte string of a random length between zero and `max_len`.
    pub fn byte_string(&mut self, max_len: usize) -> Vec<u8> {
        let len = self.below(max_len + 1);
        self.bytes(len)
    }
}

/// A key drawn from a small alphabet, which produces many prefix collisions
/// and therefore exercises the binary search hard.
pub fn adversarial_key(rng: &mut Rng, len: usize) -> Vec<u8> {
    (0..len).map(|_| b"ab"[rng.below(2)]).collect()
}

/// A key drawn from a wide alphabet, which produces mostly distinct keys.
pub fn distinct_key(rng: &mut Rng, len: usize) -> Vec<u8> {
    rng.bytes(len)
}

/// The offset just behind the last complete record of a log segment.
///
/// Segments are zero-filled ahead of the writer, so the end of the records
/// is found by reading them, not from the length of the file; a crash or a
/// damaged byte lands there, not at the end of the zeros.
#[allow(dead_code)]
pub fn logical_end(segment: &std::path::Path) -> usize {
    use spyd_storage::wal::segment::{SEGMENT_HEADER_SIZE, SegmentRead, SegmentReader};
    let mut end = SEGMENT_HEADER_SIZE;
    let mut reader = SegmentReader::open(segment).unwrap();
    while let SegmentRead::Record(frame) = reader.read_record().unwrap() {
        end += frame.len();
    }
    end
}
