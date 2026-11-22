//! Canonical UUID text.
//!
//! A UUID is sixteen bytes and nothing else: the type holds the bytes, compares
//! them byte by byte, and orders them the way the bytes sort. This module is
//! only the boundary that a person reads and writes: the canonical
//! hyphenated, lowercase form
//!
//! ```text
//! 550e8400-e29b-41d4-a716-446655440000
//! ```
//!
//! and the same form back. Parsing is strict on purpose. A value written with
//! braces, without hyphens, or with the `urn:uuid:` scheme has a second spelling
//! for the same sixteen bytes, and two spellings that a key does not share would
//! make two equal values look different; the parser refuses everything but the
//! one form that [`format`] writes, so that text that a database reports can
//! always be written back. The hex digits may be written in either case,
//! because that is a difference of the same form rather than a different form.

/// The number of bytes of a UUID.
pub const BYTES: usize = 16;

/// The length of the canonical hyphenated text of a UUID.
pub const TEXT_LEN: usize = 36;

/// The canonical hyphenated lowercase text of `bytes`.
pub fn format(bytes: &[u8; BYTES]) -> String {
    let mut out = String::with_capacity(TEXT_LEN);
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        const HEX: &[u8; 16] = b"0123456789abcdef";
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0F)]));
    }
    out
}

/// The sixteen bytes that `text` spells, or `None` when it is not a canonical
/// UUID.
pub fn parse(text: &str) -> Option<[u8; BYTES]> {
    let bytes = text.as_bytes();
    if bytes.len() != TEXT_LEN {
        return None;
    }
    let mut out = [0u8; BYTES];
    let mut written = 0;
    let mut high: Option<u8> = None;
    for (index, &byte) in bytes.iter().enumerate() {
        if matches!(index, 8 | 13 | 18 | 23) {
            if byte != b'-' {
                return None;
            }
            continue;
        }
        let digit = hex_digit(byte)?;
        match high {
            Some(high_byte) => {
                out[written] = (high_byte << 4) | digit;
                written += 1;
                high = None;
            }
            None => high = Some(digit),
        }
    }
    (written == BYTES).then_some(out)
}

/// The value of one hexadecimal digit, in either case.
fn hex_digit(byte: u8) -> Option<u8> {
    Some(match byte {
        b'0'..=b'9' => byte - b'0',
        b'a'..=b'f' => byte - b'a' + 10,
        b'A'..=b'F' => byte - b'A' + 10,
        _ => return None,
    })
}

/// The serde form of a UUID: its canonical text where a person reads the
/// document, and its sixteen bytes where a machine does.
pub mod serde_bytes {
    use serde::de::{Error, Visitor};
    use serde::{Deserializer, Serializer};

    /// Write a UUID as canonical text, or as its sixteen bytes in a format
    /// that is not for people.
    pub fn serialize<S: Serializer>(bytes: &[u8; 16], serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            serializer.serialize_str(&super::format(bytes))
        } else {
            serializer.serialize_bytes(bytes)
        }
    }

    /// Read a UUID from its canonical text, or from its sixteen bytes.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<[u8; 16], D::Error> {
        struct UuidVisitor;

        impl<'de> Visitor<'de> for UuidVisitor {
            type Value = [u8; 16];

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a UUID as 36 characters of canonical text or as 16 bytes")
            }

            fn visit_str<E: Error>(self, text: &str) -> Result<[u8; 16], E> {
                super::parse(text)
                    .ok_or_else(|| E::invalid_value(serde::de::Unexpected::Str(text), &self))
            }

            fn visit_bytes<E: Error>(self, bytes: &[u8]) -> Result<[u8; 16], E> {
                bytes
                    .try_into()
                    .map_err(|_| E::invalid_value(serde::de::Unexpected::Bytes(bytes), &self))
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut sequence: A,
            ) -> Result<[u8; 16], A::Error> {
                let mut out = [0u8; 16];
                for byte in &mut out {
                    *byte = sequence
                        .next_element()?
                        .ok_or_else(|| A::Error::invalid_length(0, &self))?;
                }
                if sequence.next_element::<u8>()?.is_some() {
                    return Err(A::Error::invalid_length(17, &self));
                }
                Ok(out)
            }
        }

        if deserializer.is_human_readable() {
            deserializer.deserialize_str(UuidVisitor)
        } else {
            deserializer.deserialize_bytes(UuidVisitor)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: [u8; 16] = [
        0x55, 0x0e, 0x84, 0x00, 0xe2, 0x9b, 0x41, 0xd4, 0xa7, 0x16, 0x44, 0x66, 0x55, 0x44, 0x00,
        0x00,
    ];

    #[test]
    fn text_round_trips_through_the_canonical_form() {
        assert_eq!(format(&SAMPLE), "550e8400-e29b-41d4-a716-446655440000");
        assert_eq!(parse("550e8400-e29b-41d4-a716-446655440000"), Some(SAMPLE));
        assert_eq!(format(&[0u8; 16]), "00000000-0000-0000-0000-000000000000");
        assert_eq!(
            format(&[0xFFu8; 16]),
            "ffffffff-ffff-ffff-ffff-ffffffffffff"
        );
    }

    #[test]
    fn hex_digits_may_be_written_in_either_case() {
        assert_eq!(parse("550E8400-E29B-41D4-A716-446655440000"), Some(SAMPLE));
        assert_eq!(parse("550e8400-E29B-41d4-A716-446655440000"), Some(SAMPLE));
    }

    #[test]
    fn text_that_is_not_the_canonical_form_is_refused() {
        for text in [
            "",
            "550e8400e29b41d4a716446655440000",       // no hyphens
            "{550e8400-e29b-41d4-a716-446655440000}", // braces
            "urn:uuid:550e8400-e29b-41d4-a716-446655440000",
            "550e8400-e29b-41d4-a716-44665544000", // one digit short
            "550e8400-e29b-41d4-a716-4466554400000", // one digit long
            "550e8400-e29b-41d4-a716-44665544000g", // not hex
            "550e8400_e29b_41d4_a716_446655440000", // wrong separators
            "550e8400-e29b-41d4-a716-446655440000 ", // trailing space
            " 550e8400-e29b-41d4-a716-446655440000",
        ] {
            assert_eq!(parse(text), None, "{text:?} was accepted");
        }
    }

    #[test]
    fn a_uuid_keeps_its_value_through_json() {
        #[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Debug)]
        struct Holder(#[serde(with = "serde_bytes")] [u8; 16]);

        let holder = Holder(SAMPLE);
        let text = serde_json::to_string(&holder).unwrap();
        assert_eq!(text, "\"550e8400-e29b-41d4-a716-446655440000\"");
        assert_eq!(serde_json::from_str::<Holder>(&text).unwrap(), holder);
        assert!(serde_json::from_str::<Holder>("\"not a uuid\"").is_err());
        assert!(serde_json::from_str::<Holder>("\"550e8400e29b41d4a716446655440000\"").is_err());
    }

    #[test]
    fn bytes_that_are_not_sixteen_are_refused() {
        #[derive(serde::Deserialize)]
        struct Holder(
            #[serde(with = "serde_bytes")]
            #[allow(dead_code)]
            [u8; 16],
        );

        assert!(serde_json::from_str::<Holder>("[1, 2, 3]").is_err());
        assert!(
            serde_json::from_str::<Holder>(
                "[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17]"
            )
            .is_err()
        );
    }
}
