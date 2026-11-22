//! Internet addresses: `inet`, `cidr`, and `macaddr`.
//!
//! A network address is its bytes and its prefix length, and nothing else. The
//! engine stores the address exactly as it was written, compares two addresses
//! by their family, their bytes, and then their prefix length, and prints the
//! canonical text from the same bytes, so that text read from a row can always
//! be written back:
//!
//! ```text
//! 192.168.0.1        10.0.0.0/8        2001:db8::1        fe80::/10
//! 08:00:2b:01:02:03
//! ```
//!
//! # Two types, one representation
//!
//! An [`Inet`] is a host address that may carry a network prefix, and it keeps
//! every bit it was given: `192.168.1.5/24` is stored, printed, and compared as
//! `192.168.1.5/24`. A [`Cidr`] is a network, so a bit set beyond the prefix
//! describes a host rather than a network and is refused: `192.168.1.5/24` is
//! not a network, and `192.168.1.0/24` is.
//!
//! PostgreSQL compares two `inet` values by the bits that both prefixes cover,
//! so `192.168.1.5/24` and `192.168.1.0/24` are one value there. This engine
//! keeps them apart: they print differently, they are stored differently, and
//! two values are equal exactly when their bytes and their prefixes are. That
//! is what [`Inet`] means here, and the difference is stated in
//! `docs/OMNI_FEATURE_MATRIX.md`.
//!
//! # Parsing is strict
//!
//! Text that has a second spelling for the same address is refused rather than
//! accepted into a key: an IPv4 part with a leading zero (`192.168.001.001`),
//! an IPv6 zone identifier (`fe80::1%eth0`), and a prefix written with a sign
//! or a space are all refused. Hex digits in an IPv6 address may be written in
//! either case, because that is one form written two ways rather than two
//! forms.

use std::fmt;

use serde::{Deserialize, Serialize};

/// The length of an IPv4 address in bytes.
pub const IPV4_BYTES: usize = 4;

/// The length of an IPv6 address in bytes.
pub const IPV6_BYTES: usize = 16;

/// The number of bits of an IPv4 address.
pub const IPV4_BITS: u8 = 32;

/// The number of bits of an IPv6 address.
pub const IPV6_BITS: u8 = 128;

/// The length of a MAC address in bytes.
pub const MAC_BYTES: usize = 6;

/// The family of an internet address.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Family {
    /// An IPv4 address, four bytes.
    V4,
    /// An IPv6 address, sixteen bytes.
    V6,
}

impl Family {
    /// The number of bits of an address of this family.
    #[inline]
    pub fn bits(self) -> u8 {
        match self {
            Family::V4 => IPV4_BITS,
            Family::V6 => IPV6_BITS,
        }
    }

    /// The number of bytes of an address of this family.
    #[inline]
    pub fn bytes(self) -> usize {
        match self {
            Family::V4 => IPV4_BYTES,
            Family::V6 => IPV6_BYTES,
        }
    }

    /// The one byte that names this family in a stored value.
    #[inline]
    pub fn tag(self) -> u8 {
        match self {
            Family::V4 => 1,
            Family::V6 => 2,
        }
    }

    /// The family that a stored tag names, or `None` for any other byte.
    #[inline]
    pub fn from_tag(tag: u8) -> Option<Family> {
        match tag {
            1 => Some(Family::V4),
            2 => Some(Family::V6),
            _ => None,
        }
    }
}

/// An address of either family and its prefix length.
///
/// An IPv4 address occupies the first four bytes and the rest are zero, so
/// that the derived order is the order of (family, address, prefix), which is
/// the order of the values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Network {
    family: Family,
    address: [u8; IPV6_BYTES],
    prefix: u8,
}

impl Network {
    /// The network that `address` describes, with its prefix.
    ///
    /// `address` holds an IPv4 address in its first four bytes when the family
    /// is [`Family::V4`]; the remaining bytes are ignored here and stored as
    /// zero.
    pub fn new(family: Family, address: &[u8], prefix: u8) -> Option<Network> {
        if prefix > family.bits() || address.len() != family.bytes() {
            return None;
        }
        let mut full = [0u8; IPV6_BYTES];
        full[..address.len()].copy_from_slice(address);
        Some(Network {
            family,
            address: full,
            prefix,
        })
    }

    /// The family of the address.
    #[inline]
    pub fn family(&self) -> Family {
        self.family
    }

    /// The prefix length in bits.
    #[inline]
    pub fn prefix(&self) -> u8 {
        self.prefix
    }

    /// The bytes of the address, four or sixteen of them.
    #[inline]
    pub fn address(&self) -> &[u8] {
        &self.address[..self.family.bytes()]
    }

    /// Whether every bit beyond the prefix is zero, which is what makes an
    /// address a network rather than a host on one.
    pub fn is_network(&self) -> bool {
        let bits = self.family.bits();
        let mut index = usize::from(self.prefix);
        while index < usize::from(bits) {
            let byte = index / 8;
            let bit = 7 - (index % 8);
            if self.address[byte] & (1 << bit) != 0 {
                return false;
            }
            index += 1;
        }
        true
    }

    /// The canonical text of the address with `with_prefix` always written.
    ///
    /// An `inet` writes the prefix only when it is not the length of the whole
    /// address, because `192.168.0.1` and `192.168.0.1/32` would otherwise be
    /// two spellings of one value. A `cidr` always writes it.
    pub fn format(&self, with_prefix: bool) -> String {
        let mut out = match self.family {
            Family::V4 => format!(
                "{}.{}.{}.{}",
                self.address[0], self.address[1], self.address[2], self.address[3]
            ),
            Family::V6 => format_ipv6(&self.address),
        };
        if with_prefix || self.prefix != self.family.bits() {
            out.push('/');
            out.push_str(&self.prefix.to_string());
        }
        out
    }

    /// Read the address and the optional prefix of `text`.
    ///
    /// The prefix is checked against the family, and a missing prefix means
    /// the whole address, as it does in PostgreSQL.
    pub fn parse(text: &str) -> Option<Network> {
        let (address, prefix) = match text.split_once('/') {
            Some((address, prefix)) => (address, Some(prefix)),
            None => (text, None),
        };
        if address.contains('/') {
            return None;
        }
        let (family, bytes) = if address.contains(':') {
            (Family::V6, parse_ipv6(address)?)
        } else {
            (Family::V4, {
                let address = parse_ipv4(address)?;
                let mut full = [0u8; IPV6_BYTES];
                full[..IPV4_BYTES].copy_from_slice(&address);
                full
            })
        };
        let prefix = match prefix {
            Some(prefix) => parse_prefix(prefix, family.bits())?,
            None => family.bits(),
        };
        Some(Network {
            family,
            address: bytes,
            prefix,
        })
    }
}

/// Read a prefix length that is a whole number no longer than `bits`.
fn parse_prefix(text: &str, bits: u8) -> Option<u8> {
    if text.is_empty() || text.len() > 3 {
        return None;
    }
    let mut value = 0u16;
    for byte in text.bytes() {
        if !byte.is_ascii_digit() {
            return None;
        }
        value = value.checked_mul(10)?.checked_add(u16::from(byte - b'0'))?;
    }
    if value > u16::from(bits) {
        return None;
    }
    Some(value as u8)
}

/// The four bytes that an IPv4 address in decimal notation spells.
fn parse_ipv4(text: &str) -> Option<[u8; IPV4_BYTES]> {
    let mut out = [0u8; IPV4_BYTES];
    let mut parts = 0;
    for part in text.split('.') {
        if parts == IPV4_BYTES || part.is_empty() || part.len() > 3 {
            return None;
        }
        let mut value = 0u16;
        for (index, byte) in part.bytes().enumerate() {
            if !byte.is_ascii_digit() {
                return None;
            }
            if index == 0 && byte == b'0' && part.len() > 1 {
                // `010` is octal in some readers and ten in others. One
                // spelling, one value: the leading zero is refused.
                return None;
            }
            value = value * 10 + u16::from(byte - b'0');
        }
        if value > 255 {
            return None;
        }
        out[parts] = value as u8;
        parts += 1;
    }
    (parts == IPV4_BYTES).then_some(out)
}

/// The sixteen bytes that an IPv6 address spells.
fn parse_ipv6(text: &str) -> Option<[u8; IPV6_BYTES]> {
    let (head, tail) = match text.split_once("::") {
        Some((head, tail)) => {
            if tail.contains("::") {
                return None;
            }
            (head, Some(tail))
        }
        None => (text, None),
    };
    let head = parse_groups(head)?;
    match tail {
        None => {
            if head.len() != 8 {
                return None;
            }
            Some(pack_groups(&head)?)
        }
        Some(tail) => {
            let tail = parse_groups(tail)?;
            let written = head.len() + tail.len();
            // `::` stands for at least one group of zeros, so the groups that
            // are written leave one out.
            if written >= 8 {
                return None;
            }
            let mut groups = Vec::with_capacity(8);
            groups.extend_from_slice(&head);
            groups.resize(8 - tail.len(), 0);
            groups.extend_from_slice(&tail);
            pack_groups(&groups)
        }
    }
}

/// The sixteen-bit groups that a run of IPv6 groups spells.
///
/// The last group may be an IPv4 address written in decimal, which stands for
/// two groups.
fn parse_groups(text: &str) -> Option<Vec<u16>> {
    let mut groups = Vec::new();
    if text.is_empty() {
        return Some(groups);
    }
    let parts: Vec<&str> = text.split(':').collect();
    for (index, part) in parts.iter().enumerate() {
        let last = index + 1 == parts.len();
        if last && part.contains('.') {
            let address = parse_ipv4(part)?;
            groups.push(u16::from_be_bytes([address[0], address[1]]));
            groups.push(u16::from_be_bytes([address[2], address[3]]));
            continue;
        }
        if part.is_empty() || part.len() > 4 {
            return None;
        }
        let mut value = 0u16;
        for byte in part.bytes() {
            value = value
                .checked_mul(16)?
                .checked_add(u16::from(hex_digit(byte)?))?;
        }
        groups.push(value);
    }
    Some(groups)
}

fn pack_groups(groups: &[u16]) -> Option<[u8; IPV6_BYTES]> {
    if groups.len() != 8 {
        return None;
    }
    let mut out = [0u8; IPV6_BYTES];
    for (index, group) in groups.iter().enumerate() {
        out[index * 2..index * 2 + 2].copy_from_slice(&group.to_be_bytes());
    }
    Some(out)
}

fn hex_digit(byte: u8) -> Option<u8> {
    Some(match byte {
        b'0'..=b'9' => byte - b'0',
        b'a'..=b'f' => byte - b'a' + 10,
        b'A'..=b'F' => byte - b'A' + 10,
        _ => return None,
    })
}

/// The canonical text of an IPv6 address, as RFC 5952 writes it.
fn format_ipv6(address: &[u8; IPV6_BYTES]) -> String {
    let mut groups = [0u16; 8];
    for (index, group) in groups.iter_mut().enumerate() {
        *group = u16::from_be_bytes([address[index * 2], address[index * 2 + 1]]);
    }
    // The longest run of at least two zero groups becomes `::`, and the first
    // of two equally long runs wins, as RFC 5952 requires.
    let mut best: Option<(usize, usize)> = None;
    let mut index = 0;
    while index < groups.len() {
        if groups[index] == 0 {
            let start = index;
            while index < groups.len() && groups[index] == 0 {
                index += 1;
            }
            let length = index - start;
            if length >= 2 && best.is_none_or(|(_, longest)| length > longest) {
                best = Some((start, length));
            }
        } else {
            index += 1;
        }
    }
    let mut out = String::new();
    let Some((start, length)) = best else {
        for (index, group) in groups.iter().enumerate() {
            if index > 0 {
                out.push(':');
            }
            out.push_str(&format!("{group:x}"));
        }
        return out;
    };
    for (index, group) in groups[..start].iter().enumerate() {
        if index > 0 {
            out.push(':');
        }
        out.push_str(&format!("{group:x}"));
    }
    out.push_str("::");
    for (index, group) in groups[start + length..].iter().enumerate() {
        if index > 0 {
            out.push(':');
        }
        out.push_str(&format!("{group:x}"));
    }
    out
}

/// A host address of either family, with an optional network prefix.
///
/// The value keeps every bit it was written with, so `192.168.1.5/24` and
/// `192.168.1.0/24` are two values that print differently and compare
/// differently.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Inet(Network);

impl Inet {
    /// Read an `inet` from its text, or `None` when it is not one.
    pub fn parse(text: &str) -> Option<Inet> {
        Network::parse(text).map(Inet)
    }

    /// The host address that `network` describes, with every bit it holds.
    #[inline]
    pub fn from_network(network: Network) -> Inet {
        Inet(network)
    }

    /// The network that this host address describes.
    #[inline]
    pub fn network(&self) -> Network {
        self.0
    }

    /// The canonical text: the prefix is written only when it is shorter than
    /// the whole address.
    pub fn text(&self) -> String {
        self.0.format(false)
    }
}

impl fmt::Display for Inet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text())
    }
}

impl TryFrom<String> for Inet {
    type Error = String;

    fn try_from(text: String) -> Result<Inet, String> {
        Inet::parse(&text).ok_or_else(|| format!("\"{text}\" is not an inet address"))
    }
}

impl From<Inet> for String {
    fn from(value: Inet) -> String {
        value.text()
    }
}

impl Serialize for Inet {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.text())
    }
}

impl<'de> Deserialize<'de> for Inet {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Inet, D::Error> {
        let text = String::deserialize(deserializer)?;
        Inet::parse(&text).ok_or_else(|| serde::de::Error::custom("an inet address is expected"))
    }
}

/// A network of either family: every bit beyond the prefix is zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Cidr(Network);

impl Cidr {
    /// Read a `cidr` from its text.
    ///
    /// A bit set beyond the prefix describes a host on a network rather than
    /// the network, so it is refused.
    pub fn parse(text: &str) -> Option<Cidr> {
        let network = Network::parse(text)?;
        Cidr::from_network(network)
    }

    /// The network that `network` describes, or `None` when a bit is set
    /// beyond its prefix.
    #[inline]
    pub fn from_network(network: Network) -> Option<Cidr> {
        network.is_network().then_some(Cidr(network))
    }

    /// The network, whose host bits are all zero.
    #[inline]
    pub fn network(&self) -> Network {
        self.0
    }

    /// The canonical text, always with the prefix.
    pub fn text(&self) -> String {
        self.0.format(true)
    }
}

impl fmt::Display for Cidr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text())
    }
}

impl TryFrom<String> for Cidr {
    type Error = String;

    fn try_from(text: String) -> Result<Cidr, String> {
        Cidr::parse(&text).ok_or_else(|| format!("\"{text}\" is not a cidr network"))
    }
}

impl From<Cidr> for String {
    fn from(value: Cidr) -> String {
        value.text()
    }
}

impl Serialize for Cidr {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.text())
    }
}

impl<'de> Deserialize<'de> for Cidr {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Cidr, D::Error> {
        let text = String::deserialize(deserializer)?;
        Cidr::parse(&text).ok_or_else(|| serde::de::Error::custom("a cidr network is expected"))
    }
}

/// A 48-bit IEEE 802 MAC address.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Macaddr([u8; MAC_BYTES]);

impl Macaddr {
    /// Read a MAC address from its canonical colon-separated text.
    ///
    /// The six groups are two hexadecimal digits each, in either case:
    /// `08:00:2b:01:02:03`. Further spellings exist in the wild
    /// (`0800.2b01.0203`, `08-00-2b-01-02-03`); they are refused here so that
    /// one address has one text.
    pub fn parse(text: &str) -> Option<Macaddr> {
        let parts: Vec<&str> = text.split(':').collect();
        if parts.len() != MAC_BYTES {
            return None;
        }
        let mut bytes = [0u8; MAC_BYTES];
        for (index, part) in parts.iter().enumerate() {
            if part.len() != 2 {
                return None;
            }
            let bytes_of_part = part.as_bytes();
            let high = hex_digit(bytes_of_part[0])?;
            let low = hex_digit(bytes_of_part[1])?;
            bytes[index] = (high << 4) | low;
        }
        Some(Macaddr(bytes))
    }

    /// The address that `bytes` spells.
    #[inline]
    pub fn from_bytes(bytes: [u8; MAC_BYTES]) -> Macaddr {
        Macaddr(bytes)
    }

    /// The six bytes of the address.
    #[inline]
    pub fn bytes(&self) -> &[u8; MAC_BYTES] {
        &self.0
    }

    /// The canonical lowercase text.
    pub fn text(&self) -> String {
        self.0
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<Vec<_>>()
            .join(":")
    }
}

impl fmt::Display for Macaddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text())
    }
}

impl TryFrom<String> for Macaddr {
    type Error = String;

    fn try_from(text: String) -> Result<Macaddr, String> {
        Macaddr::parse(&text).ok_or_else(|| format!("\"{text}\" is not a mac address"))
    }
}

impl From<Macaddr> for String {
    fn from(value: Macaddr) -> String {
        value.text()
    }
}

impl Serialize for Macaddr {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.text())
    }
}

impl<'de> Deserialize<'de> for Macaddr {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Macaddr, D::Error> {
        let text = String::deserialize(deserializer)?;
        Macaddr::parse(&text).ok_or_else(|| serde::de::Error::custom("a mac address is expected"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inet(text: &str) -> Inet {
        Inet::parse(text).unwrap_or_else(|| panic!("{text:?} was refused"))
    }

    #[test]
    fn ipv4_text_round_trips() {
        for (text, canonical) in [
            ("0.0.0.0", "0.0.0.0"),
            ("127.0.0.1", "127.0.0.1"),
            ("255.255.255.255", "255.255.255.255"),
            ("192.168.0.1/24", "192.168.0.1/24"),
            ("192.168.0.1/32", "192.168.0.1"),
            ("10.0.0.1/8", "10.0.0.1/8"),
            ("1.2.3.4/0", "1.2.3.4/0"),
        ] {
            let parsed = inet(text);
            assert_eq!(parsed.text(), canonical, "{text}");
            assert_eq!(inet(canonical), parsed, "{canonical}");
        }
    }

    #[test]
    fn ipv6_text_round_trips_through_the_canonical_compression() {
        for (text, canonical) in [
            ("::", "::"),
            ("::1", "::1"),
            ("1::", "1::"),
            ("2001:db8::1", "2001:db8::1"),
            ("2001:0db8:0000:0000:0000:0000:0000:0001", "2001:db8::1"),
            ("2001:db8:0:0:1:0:0:1", "2001:db8::1:0:0:1"),
            ("::ffff:192.168.0.1", "::ffff:c0a8:1"),
            ("2001:db8::1/64", "2001:db8::1/64"),
            ("2001:db8::1/128", "2001:db8::1"),
            ("fe80:0000:0000:0000:0000:0000:0000:0001", "fe80::1"),
        ] {
            let parsed = inet(text);
            assert_eq!(parsed.text(), canonical, "{text}");
            assert_eq!(inet(canonical), parsed, "{canonical}");
        }
    }

    #[test]
    fn text_that_is_not_an_address_is_refused() {
        for text in [
            "",
            " ",
            "192.168.0",
            "192.168.0.1.2",
            "192.168.0.256",
            "192.168.0.-1",
            "192.168.000.001",
            " 192.168.0.1",
            "192.168.0.1 ",
            "192.168.0.1/33",
            "192.168.0.1/-1",
            "192.168.0.1/ 24",
            "192.168.0.1/24/8",
            "192.168.0.1/+24",
            "192.168.0.1/",
            "not an address",
            ":",
            ":::",
            "1::2::3",
            "1:2:3:4:5:6:7",
            "1:2:3:4:5:6:7:8:9",
            "12345::",
            "g::1",
            "fe80::1%eth0",
            "::ffff:192.168.0.256",
            "::1/129",
        ] {
            assert_eq!(Inet::parse(text), None, "{text:?} was accepted");
        }
    }

    #[test]
    fn a_cidr_refuses_a_host_bit_beyond_its_prefix() {
        assert_eq!(
            Cidr::parse("192.168.1.0/24").unwrap().text(),
            "192.168.1.0/24"
        );
        assert_eq!(Cidr::parse("10.0.0.1/8"), None);
        // A bare address is the network of one host, as it is in PostgreSQL.
        assert_eq!(Cidr::parse("10.0.0.1").unwrap().text(), "10.0.0.1/32");
        assert_eq!(
            Cidr::parse("192.168.1.5/32").unwrap().text(),
            "192.168.1.5/32"
        );
        assert_eq!(
            Cidr::parse("2001:db8::/32").unwrap().text(),
            "2001:db8::/32"
        );
        assert_eq!(Cidr::parse("2001:db8::1/32"), None);
        assert_eq!(Cidr::parse("::/0").unwrap().text(), "::/0");
        assert_eq!(Cidr::parse("0.0.0.0/0").unwrap().text(), "0.0.0.0/0");
    }

    #[test]
    fn addresses_order_by_family_then_bytes_then_prefix() {
        let sample = [
            "0.0.0.0/0",
            "0.0.0.1",
            "10.0.0.1/8",
            "10.0.0.1/16",
            "10.0.0.1",
            "192.168.0.1",
            "255.255.255.255",
            "::",
            "::1",
            "2001:db8::1/64",
            "2001:db8::1",
        ];
        for pair in sample.windows(2) {
            let (left, right) = (inet(pair[0]), inet(pair[1]));
            assert!(left < right, "{} < {}", left, right);
            assert!(right > left, "{} > {}", right, left);
            assert_ne!(left, right);
        }
    }

    #[test]
    fn a_mac_address_prints_as_six_lowercase_groups() {
        let address = Macaddr::parse("08:00:2B:01:02:03").unwrap();
        assert_eq!(address.text(), "08:00:2b:01:02:03");
        assert_eq!(address.bytes(), &[0x08, 0x00, 0x2b, 0x01, 0x02, 0x03]);
        assert_eq!(Macaddr::parse(&address.text()), Some(address));
        for text in [
            "",
            "08:00:2b:01:02",
            "08:00:2b:01:02:03:04",
            "08:00:2b:01:02:0",
            "0800.2b01.0203",
            "08-00-2b-01-02-03",
            "08:00:2b:01:02:03 ",
            "zz:00:2b:01:02:03",
        ] {
            assert_eq!(Macaddr::parse(text), None, "{text:?} was accepted");
        }
    }

    #[test]
    fn addresses_keep_their_value_through_json() {
        #[derive(serde::Serialize, serde::Deserialize, PartialEq, Eq, Debug)]
        struct Holder {
            inet: Inet,
            cidr: Cidr,
            mac: Macaddr,
        }

        let holder = Holder {
            inet: inet("192.168.0.1/24"),
            cidr: Cidr::parse("10.0.0.0/8").unwrap(),
            mac: Macaddr::parse("08:00:2b:01:02:03").unwrap(),
        };
        let text = serde_json::to_string(&holder).unwrap();
        assert_eq!(
            text,
            "{\"inet\":\"192.168.0.1/24\",\"cidr\":\"10.0.0.0/8\",\
             \"mac\":\"08:00:2b:01:02:03\"}"
        );
        assert_eq!(serde_json::from_str::<Holder>(&text).unwrap(), holder);
        assert!(serde_json::from_str::<Inet>("\"not an address\"").is_err());
        assert!(serde_json::from_str::<Cidr>("\"10.0.0.1/8\"").is_err());
        assert!(serde_json::from_str::<Macaddr>("\"08:00:2b\"").is_err());
    }

    #[test]
    fn the_family_tag_names_one_family_and_nothing_else() {
        assert_eq!(Family::from_tag(1), Some(Family::V4));
        assert_eq!(Family::from_tag(2), Some(Family::V6));
        for tag in [0u8, 3, 0x7F, 0xFF] {
            assert_eq!(Family::from_tag(tag), None);
        }
    }
}
