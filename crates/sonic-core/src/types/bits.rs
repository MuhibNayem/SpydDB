//! Bit strings: `bit(n)` and `bit varying(n)`.
//!
//! A bit string is a length in bits and that many bits, packed most
//! significant bit first. The two types differ only in what the schema allows:
//! a `bit(n)` column holds exactly `n` bits, and a `bit varying(n)` column
//! holds at most `n`.
//!
//! # Text
//!
//! The text is the bits as `0` and `1`, which is the form that PostgreSQL
//! prints and accepts for a bit string:
//!
//! ```text
//! 1010        B'1010'::bit(4)
//! 00110011    B'00110011'::bit(8)
//! ```
//!
//! # Order
//!
//! Two bit strings compare bit by bit, and a string that is a prefix of
//! another sorts before it: `00` sorts before `001`, exactly as `00` sorts
//! before `01`. The packed bytes compare in that order already, because the
//! unused bits of the last byte are always zero and a prefix is therefore a
//! prefix of the bytes as well; when the bytes are equal the length decides.
//! That is the same order that PostgreSQL defines for `bit` and `varbit`, so a
//! range of bits is a range of keys.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

/// The largest number of bits a value may hold: eight million, one mebibyte
/// packed.
pub const MAX_BITS: u32 = 8 * 1024 * 1024;

/// A string of bits, packed most significant bit first.
///
/// The bits beyond [`BitString::len`] in the last byte are always zero, so
/// that two equal bit strings have equal bytes and the derived order is the
/// order of the values.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct BitString {
    bytes: Arc<[u8]>,
    len: u32,
}

impl BitString {
    /// The bit string of `len` bits read from `bytes`, which must be exactly
    /// `ceil(len / 8)` long with every bit beyond `len` zero.
    pub fn from_packed(bytes: Vec<u8>, len: u32) -> Option<BitString> {
        if len > MAX_BITS || bytes.len() != packed_len(len) {
            return None;
        }
        if !padding_is_zero(&bytes, len) {
            return None;
        }
        Some(BitString {
            bytes: Arc::from(bytes),
            len,
        })
    }

    /// The bit string that `bits` describes, or `None` when it is not one.
    pub fn parse(bits: &str) -> Option<BitString> {
        let len = u32::try_from(bits.len()).ok()?;
        if len > MAX_BITS {
            return None;
        }
        let mut bytes = vec![0u8; packed_len(len)];
        for (index, byte) in bits.bytes().enumerate() {
            match byte {
                b'0' => {}
                b'1' => bytes[index / 8] |= 1 << (7 - (index % 8)),
                _ => return None,
            }
        }
        Some(BitString {
            bytes: Arc::from(bytes),
            len,
        })
    }

    /// The bit string of `len` bits whose every bit is `value`.
    pub fn repeat(value: bool, len: u32) -> Option<BitString> {
        if len > MAX_BITS {
            return None;
        }
        let bytes = if value {
            let mut bytes = vec![0xFFu8; packed_len(len)];
            if let Some(last) = bytes.last_mut() {
                let keep = len % 8;
                if keep != 0 {
                    *last &= 0xFF << (8 - keep);
                }
            }
            bytes
        } else {
            vec![0u8; packed_len(len)]
        };
        Some(BitString {
            bytes: Arc::from(bytes),
            len,
        })
    }

    /// The number of bits.
    #[inline]
    pub fn len(&self) -> u32 {
        self.len
    }

    /// Whether the string holds no bits at all.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The bits packed most significant bit first, with the unused bits of the
    /// last byte zero.
    #[inline]
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// One bit, or `None` when the index is past the end.
    #[inline]
    pub fn bit(&self, index: u32) -> Option<bool> {
        if index >= self.len {
            return None;
        }
        let byte = self.bytes[(index / 8) as usize];
        Some(byte & (1 << (7 - (index % 8))) != 0)
    }

    /// The text of the bits, as `0` and `1`.
    pub fn text(&self) -> String {
        let mut out = String::with_capacity(self.len as usize);
        for index in 0..self.len {
            out.push(if self.bit(index).expect("in range") {
                '1'
            } else {
                '0'
            });
        }
        out
    }
}

impl Ord for BitString {
    /// Bit by bit, and a prefix before the longer string that starts with it.
    fn cmp(&self, other: &Self) -> Ordering {
        // The packed bytes compare as the bits do up to the shorter length;
        // equal bytes leave the length to decide, which is the prefix rule.
        self.bytes.cmp(&other.bytes).then(self.len.cmp(&other.len))
    }
}

impl PartialOrd for BitString {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Debug for BitString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BitString({})", self.text())
    }
}

impl fmt::Display for BitString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text())
    }
}

/// The number of bytes that hold `bits` bits.
#[inline]
pub fn packed_len(bits: u32) -> usize {
    usize::try_from(bits.div_ceil(8)).expect("a bit length fits")
}

/// Whether every bit past `len` in the last byte is zero.
fn padding_is_zero(bytes: &[u8], len: u32) -> bool {
    let used = len % 8;
    match bytes.last() {
        Some(last) if used != 0 => last & (0xFF << (8 - used)) == *last,
        _ => true,
    }
}

impl TryFrom<String> for BitString {
    type Error = String;

    fn try_from(text: String) -> Result<BitString, String> {
        BitString::parse(&text).ok_or_else(|| format!("\"{text}\" is not a bit string"))
    }
}

impl From<BitString> for String {
    fn from(value: BitString) -> String {
        value.text()
    }
}

impl serde::Serialize for BitString {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.text())
    }
}

impl<'de> serde::Deserialize<'de> for BitString {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<BitString, D::Error> {
        let text = String::deserialize(deserializer)?;
        BitString::parse(&text).ok_or_else(|| serde::de::Error::custom("a bit string is expected"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bits(text: &str) -> BitString {
        BitString::parse(text).unwrap_or_else(|| panic!("{text:?} was refused"))
    }

    #[test]
    fn bits_pack_most_significant_first_and_print_back() {
        let value = bits("1010");
        assert_eq!(value.len(), 4);
        assert_eq!(value.bytes(), &[0b1010_0000]);
        assert_eq!(value.text(), "1010");
        assert_eq!(value.bit(0), Some(true));
        assert_eq!(value.bit(1), Some(false));
        assert_eq!(value.bit(3), Some(false));
        assert_eq!(value.bit(4), None);

        let value = bits("00110011");
        assert_eq!(value.bytes(), &[0b0011_0011]);
        assert_eq!(value.text(), "00110011");

        assert_eq!(bits("").len(), 0);
        assert!(bits("").is_empty());
        assert_eq!(bits("").bytes(), &[] as &[u8]);
    }

    #[test]
    fn text_that_is_not_bits_is_refused() {
        for text in ["2", "0102", " ", "1 0", "B'1010'", "b1010", "0x10", "é"] {
            assert_eq!(BitString::parse(text), None, "{text:?} was accepted");
        }
    }

    #[test]
    fn a_value_with_a_set_bit_beyond_its_length_is_refused() {
        // Four bits that hold a one in the unused half of the byte.
        assert_eq!(BitString::from_packed(vec![0b1010_1000], 4), None);
        assert_eq!(
            BitString::from_packed(vec![0b1010_0000], 4),
            Some(bits("1010"))
        );
        // A length that does not match the bytes it is given.
        assert_eq!(BitString::from_packed(vec![0xFF], 9), None);
        assert_eq!(
            BitString::from_packed(vec![0xFF, 0x80], 9),
            Some(bits("111111111"))
        );
        assert_eq!(BitString::from_packed(vec![], 1), None);
        assert_eq!(BitString::from_packed(vec![], 0), Some(bits("")));
    }

    #[test]
    fn bits_order_bit_by_bit_and_a_prefix_first() {
        let sample = [
            "", "0", "00", "000", "001", "01", "010", "1", "10", "100", "11", "11111111",
        ];
        for (index, left) in sample.iter().enumerate() {
            for right in &sample[index + 1..] {
                let (left, right) = (bits(left), bits(right));
                assert_eq!(left.cmp(&right), Ordering::Less, "{left} < {right}");
                assert!(left < right, "{left} < {right}");
            }
        }
    }

    #[test]
    fn every_short_bit_string_orders_as_its_bits_do() {
        // Every string of up to seven bits, compared with every other, against
        // the order defined on the bits themselves.
        let all: Vec<BitString> = (0..=u32::from(7u8))
            .flat_map(|len| (0u32..1 << len).map(move |value| (len, value)))
            .map(|(len, value)| {
                let text: String = (0..len)
                    .map(|index| {
                        if value & (1 << (len - 1 - index)) != 0 {
                            '1'
                        } else {
                            '0'
                        }
                    })
                    .collect();
                bits(&text)
            })
            .collect();
        for left in &all {
            for right in &all {
                let expected = match (left.len(), right.len()) {
                    (a, b) if a == b => left.text().cmp(&right.text()),
                    (a, b) => {
                        let common = a.min(b) as usize;
                        let (x, y) = (&left.text()[..common], &right.text()[..common]);
                        match x.cmp(y) {
                            Ordering::Equal => a.cmp(&b),
                            other => other,
                        }
                    }
                };
                assert_eq!(left.cmp(right), expected, "{left} vs {right}");
            }
        }
    }

    #[test]
    fn a_repeated_bit_string_has_its_padding_cleared() {
        let value = BitString::repeat(true, 5).unwrap();
        assert_eq!(value.text(), "11111");
        assert_eq!(value.bytes(), &[0b1111_1000]);
        assert_eq!(BitString::repeat(false, 5).unwrap().text(), "00000");
        assert_eq!(BitString::repeat(true, 0).unwrap().text(), "");
        assert_eq!(BitString::repeat(true, MAX_BITS + 1), None);
    }

    #[test]
    fn bits_keep_their_value_through_json() {
        let value = bits("0110");
        let text = serde_json::to_string(&value).unwrap();
        assert_eq!(text, "\"0110\"");
        assert_eq!(serde_json::from_str::<BitString>(&text).unwrap(), value);
        assert!(serde_json::from_str::<BitString>("\"0102\"").is_err());
        assert!(serde_json::from_str::<BitString>("1010").is_err());
    }
}
