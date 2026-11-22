//! Deterministic fingerprints of benchmark results.
//!
//! A timing is a property of the host and of the moment; the rows a workload
//! returns are a property of the source tree, the build, and the parameters.
//! The harness hashes those rows with FNV-1a so a published report can prove
//! that a later build still produces the same logical result.
//!
//! FNV-1a is specified in full by the two constants below, so the digest needs
//! no dependency and cannot drift with a dependency upgrade. A fingerprint is
//! **not** a checksum of the store format and carries no claim about the
//! durability or the correctness of the engine beyond "the same parameters
//! produced the same returned rows".

use sonic_core::types::datum::Value;

/// The FNV-1a 64-bit offset basis.
const OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;

/// The FNV-1a 64-bit prime.
const PRIME: u64 = 0x0000_0100_0000_01b3;

/// An incremental FNV-1a 64-bit digest of measured results.
#[derive(Debug, Clone, Copy)]
pub struct Fingerprint {
    state: u64,
}

impl Default for Fingerprint {
    fn default() -> Self {
        Self::new()
    }
}

impl Fingerprint {
    /// Start a digest.
    pub fn new() -> Self {
        Self {
            state: OFFSET_BASIS,
        }
    }

    /// Mix raw bytes into the digest.
    pub fn bytes(&mut self, bytes: &[u8]) -> &mut Self {
        for byte in bytes {
            self.state ^= u64::from(*byte);
            self.state = self.state.wrapping_mul(PRIME);
        }
        self
    }

    /// Mix text into the digest.
    pub fn text(&mut self, text: &str) -> &mut Self {
        self.bytes(text.as_bytes())
    }

    /// Mix an unsigned integer in a fixed byte order.
    pub fn number(&mut self, value: u64) -> &mut Self {
        self.bytes(&value.to_be_bytes())
    }

    /// Mix one value.
    pub fn value(&mut self, value: &Value) -> &mut Self {
        // The display form covers every variant the workloads return, and the
        // NUL terminator keeps `Null` distinct from the string `"NULL"` in all
        // but the empty-string case, which a value cannot produce.
        self.text(&value.to_string());
        self.bytes(&[0])
    }

    /// Mix one result row, terminated so that row boundaries stay distinct.
    pub fn row(&mut self, row: &[Value]) -> &mut Self {
        self.number(row.len() as u64);
        for value in row {
            self.value(value);
        }
        self.bytes(&[0xff])
    }

    /// Mix a complete result set.
    pub fn rows(&mut self, rows: &[Vec<Value>]) -> &mut Self {
        self.number(rows.len() as u64);
        for row in rows {
            self.row(row);
        }
        self
    }

    /// The digest as sixteen lower-case hexadecimal characters.
    pub fn finish(&self) -> String {
        format!("{:016x}", self.state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_digest_is_the_offset_basis() {
        assert_eq!(Fingerprint::new().finish(), "cbf29ce484222325");
    }

    #[test]
    fn known_answer_vectors_match_the_fnv1a_specification() {
        let mut fingerprint = Fingerprint::new();
        fingerprint.text("a");
        assert_eq!(fingerprint.finish(), "af63dc4c8601ec8c");

        let mut fingerprint = Fingerprint::new();
        fingerprint.text("foobar");
        assert_eq!(fingerprint.finish(), "85944171f73967e8");
    }

    #[test]
    fn integers_are_mixed_in_a_fixed_byte_order() {
        let mut big_endian = Fingerprint::new();
        big_endian.number(0x0102_0304_0506_0708);
        let mut bytes = Fingerprint::new();
        bytes.bytes(&[1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(big_endian.finish(), bytes.finish());
    }

    #[test]
    fn row_order_and_boundaries_change_the_digest() {
        let first = vec![vec![Value::U64(1)], vec![Value::U64(2)]];
        let second = vec![vec![Value::U64(2)], vec![Value::U64(1)]];
        let mut left = Fingerprint::new();
        left.rows(&first);
        let mut right = Fingerprint::new();
        right.rows(&second);
        assert_ne!(left.finish(), right.finish());

        // One row of two values and two rows of one value are different
        // results even though they hold the same bytes in sequence.
        let wide = vec![vec![Value::U64(1), Value::U64(2)]];
        let tall = vec![vec![Value::U64(1)], vec![Value::U64(2)]];
        let mut left = Fingerprint::new();
        left.rows(&wide);
        let mut right = Fingerprint::new();
        right.rows(&tall);
        assert_ne!(left.finish(), right.finish());
    }

    #[test]
    fn repeated_runs_of_the_same_rows_agree() {
        let rows = vec![
            vec![Value::U64(7), Value::Text("r3".into())],
            vec![Value::U64(9), Value::Text("r4".into())],
        ];
        let mut first = Fingerprint::new();
        first.rows(&rows);
        let mut second = Fingerprint::new();
        second.rows(&rows);
        assert_eq!(first.finish(), second.finish());
    }
}
