//! Range types: a contiguous span of values of an ordered subtype.
//!
//! A range is either empty or a lower bound and an upper bound, either of
//! which may be unbounded. A bound is a value and whether the value belongs
//! to the range. Four kinds are defined, each over a subtype that the engine
//! already stores:
//!
//! | kind        | subtype           | bounds                                   |
//! |-------------|-------------------|------------------------------------------|
//! | `int4range` | `i32`             | discrete; canonical `[lower, upper)`     |
//! | `int8range` | `i64`             | discrete; canonical `[lower, upper)`     |
//! | `daterange` | `date` (i32 days) | discrete; canonical `[lower, upper)`     |
//! | `tsrange`   | `timestamp` (µs)  | continuous; every bound keeps its kind   |
//!
//! # Canonical form
//!
//! A discrete range is stored with an inclusive lower bound and an exclusive
//! upper bound, so that one set of values has one representation: `[1,10]`,
//! `[1,11)`, and `(0,10]` all become `[1,11)`. Canonicalization runs in a
//! wider integer than the subtype, so `int8range(1, 9223372036854775807,
//! '[]')` is `[1,)`: there is no value above the largest one, so the
//! exclusive bound means "unbounded" rather than overflowing.
//!
//! A continuous range keeps every bound as it was written: `[t0,t1)` and
//! `[t0,t1]` are different spans of time and neither is rewritten.
//!
//! An empty range has no bounds at all. `[1,1)` and `(5,5]` are empty, and so
//! is any span whose lower bound lies above its upper one after
//! canonicalization.
//!
//! # Order
//!
//! Ranges are totally ordered so that they can be a key, a group, and an
//! index entry. An empty range sorts before every range that is not empty;
//! two ranges then compare by their lower bounds, an unbounded lower bound
//! first, and then by their upper bounds, an unbounded upper bound last. A
//! bound that does not include its value sorts before one that does at the
//! lower end, and after it at the upper end, which is the order of the sets:
//! a range that starts lower reaches further down the number line.
//!
//! [`RangeValue::write_canonical`] writes exactly that order, byte by byte,
//! so an index over a range column and a scan agree.

use std::cmp::Ordering;
use std::fmt;

use chrono::{DateTime, NaiveDate, NaiveDateTime};
use serde::{Deserialize, Serialize};

use crate::types::datum::{DataType, Value};
use crate::{SonicError, SonicResult};

/// The largest number of bytes the canonical encoding of a range takes: its
/// kind, a marker, and two bounds of sixteen bytes each, each with its own
/// markers.
pub const MAX_CANONICAL_LEN: usize = 38;

/// A kind of range: what its bounds are values of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum RangeKind {
    /// A span of 32-bit integers, `int4range`.
    Int4,
    /// A span of 64-bit integers, `int8range`.
    Int8,
    /// A span of calendar dates, counted in days from the epoch, `daterange`.
    Date,
    /// A span of instants, counted in microseconds from the epoch, `tsrange`.
    Timestamp,
}

impl RangeKind {
    /// The name that the type is written with.
    pub fn name(self) -> &'static str {
        match self {
            RangeKind::Int4 => "int4range",
            RangeKind::Int8 => "int8range",
            RangeKind::Date => "daterange",
            RangeKind::Timestamp => "tsrange",
        }
    }

    /// The kind that `name` spells, in any case.
    pub fn from_name(name: &str) -> Option<RangeKind> {
        match name.to_ascii_lowercase().as_str() {
            "int4range" => Some(RangeKind::Int4),
            "int8range" => Some(RangeKind::Int8),
            "daterange" => Some(RangeKind::Date),
            "tsrange" => Some(RangeKind::Timestamp),
            _ => None,
        }
    }

    /// Every kind, in the order that the engine reports them.
    pub fn all() -> [RangeKind; 4] {
        [
            RangeKind::Int4,
            RangeKind::Int8,
            RangeKind::Date,
            RangeKind::Timestamp,
        ]
    }

    /// Whether the subtype is discrete, so that a range of it has a canonical
    /// form of `[lower, upper)`.
    pub fn is_discrete(self) -> bool {
        match self {
            RangeKind::Int4 | RangeKind::Int8 | RangeKind::Date => true,
            RangeKind::Timestamp => false,
        }
    }

    /// The smallest value the subtype holds.
    pub fn min(self) -> i128 {
        match self {
            RangeKind::Int4 | RangeKind::Date => i128::from(i32::MIN),
            RangeKind::Int8 | RangeKind::Timestamp => i128::from(i64::MIN),
        }
    }

    /// The largest value the subtype holds.
    pub fn max(self) -> i128 {
        match self {
            RangeKind::Int4 | RangeKind::Date => i128::from(i32::MAX),
            RangeKind::Int8 | RangeKind::Timestamp => i128::from(i64::MAX),
        }
    }

    /// Whether `value` is a value of the subtype.
    pub fn holds(self, value: i128) -> bool {
        (self.min()..=self.max()).contains(&value)
    }

    /// The type of the bounds: the type that `lower` and `upper` report.
    pub fn bound_type(self) -> DataType {
        match self {
            RangeKind::Int4 => DataType::I32,
            RangeKind::Int8 => DataType::I64,
            RangeKind::Date => DataType::Date,
            RangeKind::Timestamp => DataType::Timestamp,
        }
    }

    /// The value of a bound of this kind.
    pub fn bound_value(self, value: i128) -> Value {
        match self {
            RangeKind::Int4 => Value::I32(value as i32),
            RangeKind::Int8 => Value::I64(value as i64),
            RangeKind::Date => Value::Date(value as i32),
            RangeKind::Timestamp => Value::Timestamp(value as i64),
        }
    }

    /// The value that a value of the bound type holds, if it is a value of
    /// this kind.
    pub fn value_of(self, value: &Value) -> Option<i128> {
        match (self, value) {
            (RangeKind::Int4, Value::I32(value)) => Some(i128::from(*value)),
            (RangeKind::Int8, Value::I64(value)) => Some(i128::from(*value)),
            (RangeKind::Date, Value::Date(value)) => Some(i128::from(*value)),
            (RangeKind::Timestamp, Value::Timestamp(value)) => Some(i128::from(*value)),
            _ => None,
        }
    }

    /// The byte that names the kind in a stored or a keyed range.
    pub fn tag(self) -> u8 {
        match self {
            RangeKind::Int4 => 1,
            RangeKind::Int8 => 2,
            RangeKind::Date => 3,
            RangeKind::Timestamp => 4,
        }
    }

    /// The kind with the tag `tag`.
    pub fn from_tag(tag: u8) -> Option<RangeKind> {
        match tag {
            1 => Some(RangeKind::Int4),
            2 => Some(RangeKind::Int8),
            3 => Some(RangeKind::Date),
            4 => Some(RangeKind::Timestamp),
            _ => None,
        }
    }

    /// The text of a bound value: a number, a date, or an instant.
    pub fn format_bound(self, value: i128) -> String {
        match self {
            RangeKind::Int4 | RangeKind::Int8 => value.to_string(),
            RangeKind::Date => {
                let days = value as i32;
                let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("the epoch");
                epoch
                    .checked_add_signed(chrono::Duration::days(i64::from(days)))
                    .map_or_else(|| format!("INVALID_DATE({days})"), |date| date.to_string())
            }
            RangeKind::Timestamp => DateTime::from_timestamp_micros(value as i64).map_or_else(
                || format!("INVALID_TS({value})"),
                |instant| instant.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string(),
            ),
        }
    }

    /// The value of the bound text `text`, in the form that
    /// [`RangeKind::format_bound`] writes.
    pub fn parse_bound(self, text: &str) -> SonicResult<i128> {
        let text = text.trim();
        let error = || -> SonicError {
            SonicError::Query(crate::error::QueryError::TypeError(format!(
                "\"{text}\" is not a value of {}; write one as {}",
                self.name(),
                self.example()
            )))
        };
        let value = match self {
            RangeKind::Int4 | RangeKind::Int8 => {
                text.parse::<i64>().map(i128::from).map_err(|_| error())?
            }
            RangeKind::Date => {
                let date = NaiveDate::parse_from_str(text, "%Y-%m-%d").map_err(|_| error())?;
                let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).expect("the epoch");
                i128::from(i32::try_from((date - epoch).num_days()).map_err(|_| error())?)
            }
            RangeKind::Timestamp => i128::from(parse_instant(text).ok_or_else(error)?),
        };
        if !self.holds(value) {
            return Err(SonicError::Query(crate::error::QueryError::TypeError(
                format!("{text} is outside the range of {}", self.name()),
            )));
        }
        Ok(value)
    }

    /// An example of a value of the kind, for a message.
    fn example(self) -> &'static str {
        match self {
            RangeKind::Int4 | RangeKind::Int8 => "1",
            RangeKind::Date => "2026-10-27",
            RangeKind::Timestamp => "2026-10-27T08:30:00Z",
        }
    }
}

impl fmt::Display for RangeKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The microseconds since the epoch of an ISO 8601 instant, such as
/// `2026-10-27`, `2026-10-27T08:30:00`, or `2026-10-27T08:30:00.5+06:00`.
///
/// A date is the instant at its midnight in UTC, which is the rule that the
/// `timestamp` type follows when it reads one.
fn parse_instant(text: &str) -> Option<i64> {
    if let Ok(instant) = DateTime::parse_from_rfc3339(text) {
        return Some(instant.timestamp_micros());
    }
    for format in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M",
    ] {
        if let Ok(instant) = NaiveDateTime::parse_from_str(text, format) {
            return Some(instant.and_utc().timestamp_micros());
        }
    }
    if let Ok(date) = NaiveDate::parse_from_str(text, "%Y-%m-%d") {
        return Some(
            date.and_hms_opt(0, 0, 0)
                .expect("midnight")
                .and_utc()
                .timestamp_micros(),
        );
    }
    None
}

/// One bound of a range: its value and whether the value belongs to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RangeBound {
    /// The value of the bound, in the units of the kind of the range.
    pub value: i128,
    /// Whether the range holds the value itself.
    pub inclusive: bool,
}

impl RangeBound {
    /// An inclusive bound at `value`.
    pub fn inclusive(value: i128) -> RangeBound {
        RangeBound {
            value,
            inclusive: true,
        }
    }

    /// An exclusive bound at `value`.
    pub fn exclusive(value: i128) -> RangeBound {
        RangeBound {
            value,
            inclusive: false,
        }
    }
}

/// A value of a range type: an empty span, or a lower and an upper bound.
///
/// The value is canonical: a discrete range holds an inclusive lower bound
/// and an exclusive upper bound, and an empty range holds no bound at all.
/// Two ranges that hold the same values are therefore equal, and compare and
/// hash the same way.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RangeValue {
    /// What the bounds are values of.
    kind: RangeKind,
    /// The lower and the upper bound, or `None` when the range is empty. A
    /// bound that is `None` is unbounded.
    bounds: Option<(Option<RangeBound>, Option<RangeBound>)>,
}

impl RangeValue {
    /// The empty range of `kind`.
    pub fn empty(kind: RangeKind) -> RangeValue {
        RangeValue { kind, bounds: None }
    }

    /// The range that holds every value of `kind`.
    pub fn all(kind: RangeKind) -> RangeValue {
        RangeValue {
            kind,
            bounds: Some((None, None)),
        }
    }

    /// The range with the given bounds, canonicalized.
    ///
    /// A bound that is `None` is unbounded. The bounds are checked: a lower
    /// bound above the upper one is refused, a value outside the subtype is
    /// refused, and a discrete range is rewritten to `[lower, upper)` so that
    /// one set of values has one representation.
    pub fn new(
        kind: RangeKind,
        lower: Option<RangeBound>,
        upper: Option<RangeBound>,
    ) -> SonicResult<RangeValue> {
        for bound in [lower, upper].into_iter().flatten() {
            if !kind.holds(bound.value) {
                return Err(SonicError::Query(crate::error::QueryError::TypeError(
                    format!(
                        "{} is outside the range of {}, which holds {} to {}",
                        kind.format_bound(bound.value),
                        kind.name(),
                        kind.format_bound(kind.min()),
                        kind.format_bound(kind.max())
                    ),
                )));
            }
        }
        if let (Some(lower), Some(upper)) = (lower, upper)
            && lower.value > upper.value
        {
            return Err(SonicError::Query(crate::error::QueryError::TypeError(
                format!(
                    "the lower bound {} is above the upper bound {}; a range is written lower \
                     bound first",
                    kind.format_bound(lower.value),
                    kind.format_bound(upper.value)
                ),
            )));
        }
        // Two equal bounds hold their value only when both include it.
        if let (Some(lower), Some(upper)) = (lower, upper)
            && lower.value == upper.value
            && !(lower.inclusive && upper.inclusive)
        {
            return Ok(RangeValue::empty(kind));
        }
        if !kind.is_discrete() {
            return Ok(RangeValue {
                kind,
                bounds: Some((lower, upper)),
            });
        }
        // A discrete range is `[lower, upper)`. A bound past the largest
        // value of the subtype means "no more values", which is unbounded.
        let lower = lower
            .map(|bound| bound.value + i128::from(!bound.inclusive))
            .filter(|value| *value > kind.min())
            .map(RangeBound::inclusive);
        let upper = upper
            .map(|bound| bound.value + i128::from(bound.inclusive))
            .filter(|value| *value <= kind.max())
            .map(RangeBound::exclusive);
        if let (Some(lower), Some(upper)) = (lower, upper)
            && lower.value >= upper.value
        {
            return Ok(RangeValue::empty(kind));
        }
        Ok(RangeValue {
            kind,
            bounds: Some((lower, upper)),
        })
    }

    /// The range with an inclusive lower bound and an inclusive upper bound,
    /// which a discrete range canonicalizes.
    pub fn inclusive(kind: RangeKind, lower: i128, upper: i128) -> SonicResult<RangeValue> {
        RangeValue::new(
            kind,
            Some(RangeBound::inclusive(lower)),
            Some(RangeBound::inclusive(upper)),
        )
    }

    /// The kind of the range.
    pub fn kind(&self) -> RangeKind {
        self.kind
    }

    /// Whether the range holds no value at all.
    pub fn is_empty(&self) -> bool {
        self.bounds.is_none()
    }

    /// The lower bound, or `None` when the range is empty or unbounded below.
    pub fn lower(&self) -> Option<RangeBound> {
        self.bounds.and_then(|(lower, _)| lower)
    }

    /// The upper bound, or `None` when the range is empty or unbounded above.
    pub fn upper(&self) -> Option<RangeBound> {
        self.bounds.and_then(|(_, upper)| upper)
    }

    /// Whether the range reaches down without a bound.
    pub fn is_unbounded_lower(&self) -> bool {
        matches!(self.bounds, Some((None, _)))
    }

    /// Whether the range reaches up without a bound.
    pub fn is_unbounded_upper(&self) -> bool {
        matches!(self.bounds, Some((_, None)))
    }

    /// The value of the lower bound as a value of the bound type, or `None`
    /// when the range is empty or has no lower bound.
    pub fn lower_value(&self) -> Option<Value> {
        self.lower().map(|bound| self.kind.bound_value(bound.value))
    }

    /// The value of the upper bound as a value of the bound type, or `None`
    /// when the range is empty or has no upper bound.
    pub fn upper_value(&self) -> Option<Value> {
        self.upper().map(|bound| self.kind.bound_value(bound.value))
    }

    /// Whether the range holds `value`.
    ///
    /// The value is in the units of the kind; see [`RangeKind::value_of`].
    pub fn contains(&self, value: i128) -> bool {
        let Some((lower, upper)) = self.bounds else {
            return false;
        };
        let above = match lower {
            None => true,
            Some(bound) if bound.inclusive => value >= bound.value,
            Some(bound) => value > bound.value,
        };
        let below = match upper {
            None => true,
            Some(bound) if bound.inclusive => value <= bound.value,
            Some(bound) => value < bound.value,
        };
        above && below
    }

    /// Whether two ranges of the same kind hold at least one value in common.
    ///
    /// Ranges of different kinds share no value, so they do not overlap.
    pub fn overlaps(&self, other: &RangeValue) -> bool {
        if self.kind != other.kind {
            return false;
        }
        let (Some((lower, upper)), Some((other_lower, other_upper))) = (self.bounds, other.bounds)
        else {
            return false;
        };
        // The two ranges are disjoint exactly when one ends before the other
        // begins. Two bounds that meet overlap only when both include the
        // value they meet at; a canonical discrete range holds its lower
        // bound and not its upper one, so meeting values never overlap there.
        let starts_after_other_ends = match (lower, other_upper) {
            (Some(lower), Some(other_upper)) => {
                if self.kind.is_discrete() || !lower.inclusive || !other_upper.inclusive {
                    lower.value >= other_upper.value
                } else {
                    lower.value > other_upper.value
                }
            }
            _ => false,
        };
        let other_starts_after_this_ends = match (other_lower, upper) {
            (Some(other_lower), Some(upper)) => {
                if self.kind.is_discrete() || !other_lower.inclusive || !upper.inclusive {
                    other_lower.value >= upper.value
                } else {
                    other_lower.value > upper.value
                }
            }
            _ => false,
        };
        !starts_after_other_ends && !other_starts_after_this_ends
    }

    /// The order of two ranges of the same kind; `None` for different kinds.
    pub fn compare(&self, other: &RangeValue) -> Option<Ordering> {
        if self.kind != other.kind {
            return None;
        }
        match (self.bounds, other.bounds) {
            (None, None) => Some(Ordering::Equal),
            (None, Some(_)) => Some(Ordering::Less),
            (Some(_), None) => Some(Ordering::Greater),
            (Some((lower, upper)), Some((other_lower, other_upper))) => Some(
                compare_lower(lower, other_lower).then_with(|| compare_upper(upper, other_upper)),
            ),
        }
    }

    /// Append the bytes that order the range and that are equal exactly for
    /// ranges that compare equal.
    ///
    /// The encoding is prefix-free: it ends with the upper bound or with the
    /// marker of an empty range, so the key of one range is never the start
    /// of the key of another.
    pub fn write_canonical(&self, out: &mut Vec<u8>) {
        out.push(self.kind.tag());
        let Some((lower, upper)) = self.bounds else {
            out.push(0x00);
            return;
        };
        out.push(0x01);
        match lower {
            None => out.push(0x00),
            Some(bound) => {
                out.push(0x01);
                write_ordered(out, bound.value);
                out.push(u8::from(bound.inclusive));
            }
        }
        match upper {
            Some(bound) => {
                out.push(0x01);
                write_ordered(out, bound.value);
                out.push(u8::from(!bound.inclusive));
            }
            None => out.push(0x02),
        }
    }

    /// Read the canonical encoding that [`RangeValue::write_canonical`]
    /// wrote, and check that it is a range of `kind`.
    pub fn read_canonical(kind: RangeKind, input: &mut &[u8]) -> SonicResult<RangeValue> {
        RangeValue::read_canonical_from(kind, &mut SliceReader { input })
    }

    /// Read the canonical encoding of a range of `kind` from `reader`.
    ///
    /// A key that stores a range reads it through a reader that understands
    /// the order of the key, which is why the bytes come from a reader rather
    /// than from a slice.
    pub fn read_canonical_from<R: CanonicalReader>(
        kind: RangeKind,
        reader: &mut R,
    ) -> SonicResult<RangeValue> {
        let tag = reader.next_byte()?;
        if tag != kind.tag() {
            return Err(corrupt(format!(
                "a range of {} holds the kind tag {tag}",
                kind.name()
            )));
        }
        let lower = match reader.next_byte()? {
            0x00 => {
                return Ok(RangeValue::empty(kind));
            }
            0x01 => match reader.next_byte()? {
                0x00 => None,
                0x01 => {
                    let value = read_ordered(reader)?;
                    let inclusive = reader.next_flag()?;
                    if kind.is_discrete() && !inclusive {
                        return Err(corrupt(
                            "a discrete range has an exclusive lower bound, which its canonical \
                             form never writes",
                        ));
                    }
                    Some(RangeBound { value, inclusive })
                }
                marker => {
                    return Err(corrupt(format!(
                        "a range has the lower bound marker 0x{marker:02X}"
                    )));
                }
            },
            marker => {
                return Err(corrupt(format!("a range has the marker 0x{marker:02X}")));
            }
        };
        let upper = match reader.next_byte()? {
            0x01 => {
                let value = read_ordered(reader)?;
                let inclusive = !reader.next_flag()?;
                if kind.is_discrete() && inclusive {
                    return Err(corrupt(
                        "a discrete range has an inclusive upper bound, which its canonical form \
                         never writes",
                    ));
                }
                Some(RangeBound { value, inclusive })
            }
            0x02 => None,
            marker => {
                return Err(corrupt(format!(
                    "a range has the upper bound marker 0x{marker:02X}"
                )));
            }
        };
        // A range that a damaged key holds out of the subtype, or above its
        // own upper bound, is refused rather than widened.
        let value = RangeValue {
            kind,
            bounds: Some((lower, upper)),
        };
        match RangeValue::new(kind, lower, upper) {
            Ok(canonical) if canonical == value => Ok(value),
            Ok(_) => Err(corrupt(
                "a stored range is not in the canonical form of its kind",
            )),
            Err(error) => Err(corrupt(format!("a stored range is not valid: {error}"))),
        }
    }

    /// The range that `text` spells, such as `[1,10)`, `(,5]`, or `empty`.
    pub fn parse(kind: RangeKind, text: &str) -> SonicResult<RangeValue> {
        let text = text.trim();
        if text.eq_ignore_ascii_case("empty") {
            return Ok(RangeValue::empty(kind));
        }
        let invalid = || -> SonicError {
            SonicError::Query(crate::error::QueryError::TypeError(format!(
                "\"{text}\" is not a {}; write one as [1,10), (1,10], (,10], or empty",
                kind.name()
            )))
        };
        let mut characters = text.chars();
        let lower_inclusive = match characters.next() {
            Some('[') => true,
            Some('(') => false,
            _ => return Err(invalid()),
        };
        let upper_inclusive = match text.chars().next_back() {
            Some(']') => true,
            Some(')') => false,
            _ => return Err(invalid()),
        };
        if text.chars().count() < 3 || !text.is_char_boundary(text.len() - 1) {
            return Err(invalid());
        }
        let inner = &text[1..text.len() - 1];
        let Some((lower_text, upper_text)) = inner.split_once(',') else {
            return Err(invalid());
        };
        if upper_text.contains(',') {
            return Err(invalid());
        }
        let lower = match lower_text.trim() {
            "" => None,
            value => Some(RangeBound {
                value: kind.parse_bound(value)?,
                inclusive: lower_inclusive,
            }),
        };
        let upper = match upper_text.trim() {
            "" => None,
            value => Some(RangeBound {
                value: kind.parse_bound(value)?,
                inclusive: upper_inclusive,
            }),
        };
        RangeValue::new(kind, lower, upper)
    }
}

impl fmt::Display for RangeValue {
    /// The canonical text of the range: `[1,10)`, `(,5]`, or `empty`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Some((lower, upper)) = self.bounds else {
            return f.write_str("empty");
        };
        f.write_str(match lower {
            None => "(",
            Some(bound) if bound.inclusive => "[",
            Some(_) => "(",
        })?;
        if let Some(bound) = lower {
            f.write_str(&self.kind.format_bound(bound.value))?;
        }
        f.write_str(",")?;
        if let Some(bound) = upper {
            f.write_str(&self.kind.format_bound(bound.value))?;
        }
        f.write_str(match upper {
            None => ")",
            Some(bound) if bound.inclusive => "]",
            Some(_) => ")",
        })
    }
}

/// The order of two lower bounds: unbounded first, then by value, and a
/// bound that excludes its value before one that includes it.
fn compare_lower(left: Option<RangeBound>, right: Option<RangeBound>) -> Ordering {
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(left), Some(right)) => left
            .value
            .cmp(&right.value)
            .then_with(|| left.inclusive.cmp(&right.inclusive)),
    }
}

/// The order of two upper bounds: by value, a bound that includes its value
/// before one that excludes it, and an unbounded bound last.
fn compare_upper(left: Option<RangeBound>, right: Option<RangeBound>) -> Ordering {
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some(left), Some(right)) => left
            .value
            .cmp(&right.value)
            .then_with(|| right.inclusive.cmp(&left.inclusive)),
    }
}

/// Write a signed 128-bit integer big-endian with its sign bit flipped, so
/// that the bytes sort as the numbers do.
fn write_ordered(out: &mut Vec<u8>, value: i128) {
    out.extend_from_slice(&((value as u128) ^ (1 << 127)).to_be_bytes());
}

fn read_ordered<R: CanonicalReader>(reader: &mut R) -> SonicResult<i128> {
    let mut bytes = [0u8; 16];
    for byte in &mut bytes {
        *byte = reader.next_byte()?;
    }
    Ok((u128::from_be_bytes(bytes) ^ (1 << 127)) as i128)
}

/// A source of the bytes of a canonical range.
///
/// The key of a range is read through a reader that knows the direction of
/// the column, so the bytes of a range are taken one at a time rather than
/// read from a slice.
pub trait CanonicalReader {
    /// The next byte of the range.
    fn next_byte(&mut self) -> SonicResult<u8>;

    /// The next byte, which has to be a flag: zero or one.
    fn next_flag(&mut self) -> SonicResult<bool> {
        match self.next_byte()? {
            0 => Ok(false),
            1 => Ok(true),
            marker => Err(corrupt(format!(
                "a range has the flag {marker}, which is neither 0 nor 1"
            ))),
        }
    }
}

/// A reader over a slice, which holds the bytes of a range as they are.
struct SliceReader<'a, 'b> {
    input: &'a mut &'b [u8],
}

impl CanonicalReader for SliceReader<'_, '_> {
    fn next_byte(&mut self) -> SonicResult<u8> {
        let (&first, rest) = self
            .input
            .split_first()
            .ok_or_else(|| corrupt("a range ends inside its encoding"))?;
        *self.input = rest;
        Ok(first)
    }
}

fn corrupt(what: impl Into<String>) -> SonicError {
    SonicError::Corruption(format!("range: {}", what.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bound(value: i128, inclusive: bool) -> RangeBound {
        RangeBound { value, inclusive }
    }

    fn range_of(
        kind: RangeKind,
        lower: Option<(i128, bool)>,
        upper: Option<(i128, bool)>,
    ) -> RangeValue {
        RangeValue::new(
            kind,
            lower.map(|(value, inclusive)| bound(value, inclusive)),
            upper.map(|(value, inclusive)| bound(value, inclusive)),
        )
        .expect("a range")
    }

    #[test]
    fn a_discrete_range_is_canonical() {
        let cases = [
            (Some((1, true)), Some((10, true)), "[1,11)"),
            (Some((1, true)), Some((11, false)), "[1,11)"),
            (Some((0, false)), Some((10, true)), "[1,11)"),
            (Some((1, true)), Some((10, false)), "[1,10)"),
        ];
        for (lower, upper, expected) in cases {
            assert_eq!(
                range_of(RangeKind::Int8, lower, upper).to_string(),
                expected,
                "{lower:?} {upper:?}"
            );
        }
        assert_eq!(
            range_of(RangeKind::Int4, Some((1, true)), Some((4, true))).to_string(),
            "[1,5)"
        );
        assert_eq!(
            range_of(RangeKind::Date, Some((0, true)), Some((1, true))).to_string(),
            "[1970-01-01,1970-01-03)"
        );
    }

    #[test]
    fn a_continuous_range_keeps_its_bounds() {
        assert_eq!(
            range_of(
                RangeKind::Timestamp,
                Some((1_000_000, true)),
                Some((2_000_000, true))
            )
            .to_string(),
            "[1970-01-01T00:00:01.000000Z,1970-01-01T00:00:02.000000Z]"
        );
        assert_ne!(
            range_of(
                RangeKind::Timestamp,
                Some((1_000_000, true)),
                Some((2_000_000, true))
            ),
            range_of(
                RangeKind::Timestamp,
                Some((1_000_000, true)),
                Some((2_000_000, false))
            )
        );
    }

    #[test]
    fn an_empty_range_has_no_bounds() {
        for (lower, upper) in [
            (Some((1, true)), Some((1, false))),
            (Some((1, false)), Some((1, true))),
            (Some((1, false)), Some((1, false))),
        ] {
            let empty = range_of(RangeKind::Int8, lower, upper);
            assert!(empty.is_empty(), "{lower:?} {upper:?}");
            assert_eq!(empty.lower(), None);
            assert_eq!(empty.upper(), None);
            assert_eq!(empty.to_string(), "empty");
        }
        // A range whose lower bound is above its upper one is refused.
        assert!(
            RangeValue::new(RangeKind::Int8, Some(bound(2, true)), Some(bound(1, true))).is_err()
        );
    }

    #[test]
    fn the_largest_value_of_a_discrete_subtype_makes_the_upper_bound_unbounded() {
        let range = range_of(
            RangeKind::Int8,
            Some((1, true)),
            Some((i128::from(i64::MAX), true)),
        );
        assert_eq!(range.to_string(), "[1,)");
        assert!(range.is_unbounded_upper());
        assert!(range.contains(i128::from(i64::MAX)));
        // The smallest value of the subtype makes the lower bound unbounded.
        let range = range_of(
            RangeKind::Int8,
            Some((i128::from(i64::MIN), true)),
            Some((0, false)),
        );
        assert_eq!(range.to_string(), "(,0)");
        assert!(range.is_unbounded_lower());
        assert!(range.contains(i128::from(i64::MIN)));
    }

    #[test]
    fn bounds_outside_the_subtype_are_refused() {
        assert!(
            RangeValue::new(
                RangeKind::Int4,
                Some(bound(i128::from(i32::MAX) + 1, true)),
                None
            )
            .is_err()
        );
        assert!(
            RangeValue::new(
                RangeKind::Timestamp,
                Some(bound(i128::from(i64::MAX) + 1, true)),
                None
            )
            .is_err()
        );
    }

    #[test]
    fn a_range_holds_and_overlaps_the_values_it_covers() {
        let range = range_of(RangeKind::Int8, Some((1, true)), Some((5, false)));
        for (value, expected) in [(0, false), (1, true), (4, true), (5, false), (6, false)] {
            assert_eq!(range.contains(value), expected, "{value}");
        }
        let inclusive = range_of(RangeKind::Int8, Some((1, true)), Some((5, true)));
        assert!(inclusive.contains(5));
        let unbounded = RangeValue::all(RangeKind::Int8);
        assert!(unbounded.contains(i128::from(i64::MIN)));
        assert!(unbounded.contains(i128::from(i64::MAX)));
        assert!(!RangeValue::empty(RangeKind::Int8).contains(1));

        let a = range_of(RangeKind::Int8, Some((1, true)), Some((3, false)));
        let b = range_of(RangeKind::Int8, Some((3, true)), Some((5, false)));
        let c = range_of(RangeKind::Int8, Some((2, true)), Some((4, false)));
        assert!(!a.overlaps(&b), "a range that ends at 3 does not hold 3");
        assert!(a.overlaps(&c));
        assert!(
            range_of(RangeKind::Int8, Some((1, true)), Some((3, true))).overlaps(&b),
            "a range that holds 3 overlaps one that starts at 3"
        );
        assert!(!a.overlaps(&RangeValue::empty(RangeKind::Int8)));
        assert!(!a.overlaps(&range_of(
            RangeKind::Int4,
            Some((1, true)),
            Some((3, false))
        )));

        // A continuous range holds the instant it includes and not the one it
        // excludes.
        let span = range_of(RangeKind::Timestamp, Some((10, true)), Some((20, false)));
        assert!(span.contains(10));
        assert!(span.contains(19));
        assert!(!span.contains(20));
        assert!(
            !range_of(RangeKind::Timestamp, Some((20, true)), Some((30, false))).overlaps(&span)
        );
        assert!(
            range_of(RangeKind::Timestamp, Some((19, true)), Some((30, false))).overlaps(&span)
        );
    }

    #[test]
    fn ranges_compare_in_the_order_of_their_bounds() {
        // A continuous kind keeps every bound, so the order of an inclusive
        // and an exclusive bound is visible here.
        let values = [
            RangeValue::empty(RangeKind::Timestamp),
            range_of(RangeKind::Timestamp, None, Some((5, true))),
            range_of(RangeKind::Timestamp, None, Some((5, false))),
            range_of(RangeKind::Timestamp, Some((0, true)), Some((5, true))),
            range_of(RangeKind::Timestamp, Some((0, true)), Some((5, false))),
            range_of(RangeKind::Timestamp, Some((0, true)), None),
            range_of(RangeKind::Timestamp, Some((1, true)), Some((5, false))),
        ];
        for (index, a) in values.iter().enumerate() {
            for (other, b) in values.iter().enumerate() {
                assert_eq!(a.compare(b), Some(index.cmp(&other)), "{a} vs {b}");
            }
        }
        assert_eq!(
            RangeValue::empty(RangeKind::Int8).compare(&RangeValue::empty(RangeKind::Int8)),
            Some(Ordering::Equal)
        );
        assert_eq!(
            RangeValue::empty(RangeKind::Int8).compare(&RangeValue::empty(RangeKind::Int4)),
            None
        );
    }

    #[test]
    fn the_canonical_encoding_sorts_as_the_comparison_does() {
        let values = [
            RangeValue::empty(RangeKind::Timestamp),
            range_of(RangeKind::Timestamp, None, Some((5, true))),
            range_of(RangeKind::Timestamp, None, Some((5, false))),
            range_of(RangeKind::Timestamp, Some((-1, false)), Some((5, false))),
            range_of(RangeKind::Timestamp, Some((0, true)), Some((5, true))),
            range_of(RangeKind::Timestamp, Some((0, true)), Some((5, false))),
            range_of(RangeKind::Timestamp, Some((0, true)), None),
            range_of(RangeKind::Timestamp, Some((1, true)), Some((5, false))),
        ];
        let mut keys: Vec<Vec<u8>> = Vec::new();
        for value in &values {
            let mut key = Vec::new();
            value.write_canonical(&mut key);
            assert!(key.len() <= MAX_CANONICAL_LEN);
            keys.push(key);
        }
        for (index, key) in keys.iter().enumerate() {
            for (other, other_key) in keys.iter().enumerate() {
                assert_eq!(
                    key.cmp(other_key),
                    index.cmp(&other),
                    "{} vs {}",
                    values[index],
                    values[other]
                );
                // One key is never the start of another, which a unique index
                // needs in order to find a range by the prefix of its entry.
                if index != other {
                    assert!(!other_key.starts_with(key));
                }
                let mut input = key.as_slice();
                let decoded = RangeValue::read_canonical(RangeKind::Timestamp, &mut input).unwrap();
                assert!(input.is_empty());
                assert_eq!(&decoded, &values[index]);
            }
        }
    }

    #[test]
    fn a_damaged_canonical_encoding_is_refused() {
        let value = range_of(RangeKind::Int8, Some((1, true)), Some((5, false)));
        let mut key = Vec::new();
        value.write_canonical(&mut key);
        for length in 0..key.len() {
            let mut input = &key[..length];
            assert!(RangeValue::read_canonical(RangeKind::Int8, &mut input).is_err());
        }
        for index in 0..key.len() {
            for flip in [0x01u8, 0x80, 0xFF] {
                let mut damaged = key.clone();
                damaged[index] ^= flip;
                let mut input = damaged.as_slice();
                let _ = RangeValue::read_canonical(RangeKind::Int8, &mut input);
            }
        }
    }

    #[test]
    fn a_range_reads_its_text() {
        assert_eq!(
            RangeValue::parse(RangeKind::Int8, "[1,10)")
                .unwrap()
                .to_string(),
            "[1,10)"
        );
        assert_eq!(
            RangeValue::parse(RangeKind::Int8, "[1,10]")
                .unwrap()
                .to_string(),
            "[1,11)"
        );
        assert_eq!(
            RangeValue::parse(RangeKind::Int8, "(1,10]")
                .unwrap()
                .to_string(),
            "[2,11)"
        );
        assert_eq!(
            RangeValue::parse(RangeKind::Int8, "empty")
                .unwrap()
                .to_string(),
            "empty"
        );
        assert_eq!(
            RangeValue::parse(RangeKind::Int8, "(,5]")
                .unwrap()
                .to_string(),
            "(,6)"
        );
        assert_eq!(
            RangeValue::parse(RangeKind::Timestamp, "[2026-10-27,2026-10-28)")
                .unwrap()
                .to_string(),
            "[2026-10-27T00:00:00.000000Z,2026-10-28T00:00:00.000000Z)"
        );
        for text in [
            "", "[", "[1]", "[1,2", "1,2)", "[a,b)", "[2,1]", "[1,2,3)", "[]",
        ] {
            assert!(
                RangeValue::parse(RangeKind::Int8, text).is_err(),
                "{text:?} was read"
            );
        }
    }

    #[test]
    fn a_range_kind_names_its_type_and_its_bound_type() {
        assert_eq!(RangeKind::Int4.name(), "int4range");
        assert_eq!(RangeKind::from_name("INT8RANGE"), Some(RangeKind::Int8));
        assert_eq!(RangeKind::from_name("daterange"), Some(RangeKind::Date));
        assert_eq!(RangeKind::Int4.bound_type(), DataType::I32);
        assert_eq!(RangeKind::Int8.bound_type(), DataType::I64);
        assert_eq!(RangeKind::Date.bound_type(), DataType::Date);
        assert_eq!(RangeKind::Timestamp.bound_type(), DataType::Timestamp);
        for kind in RangeKind::all() {
            assert_eq!(RangeKind::from_tag(kind.tag()), Some(kind));
        }
        assert_eq!(RangeKind::from_tag(0), None);
        assert!(RangeKind::Int8.is_discrete());
        assert!(!RangeKind::Timestamp.is_discrete());
    }
}
