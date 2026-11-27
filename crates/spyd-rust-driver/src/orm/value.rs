//! Typed value wrappers, conversions, and SpydQL quoting helpers.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use spyd_core::types::datum::Value;

use crate::Error;

/// Maximum fixed-point decimal precision supported by SpydDB.
pub const MAX_DECIMAL_PRECISION: u8 = 38;

#[inline]
pub(crate) fn spyd_str(s: &str) -> Value {
    Value::String(Arc::<str>::from(s))
}

/// Fixed-point decimal (`mantissa * 10^(-scale)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Decimal {
    /// Scaled integer mantissa.
    pub mantissa: i128,
    /// Number of decimal places (`0..=38`).
    pub scale: u8,
}

impl Decimal {
    /// Construct a validated decimal value.
    pub fn new(mantissa: i128, scale: u8) -> Result<Self, Error> {
        if scale > MAX_DECIMAL_PRECISION {
            return Err(Error::Value(format!(
                "decimal scale {scale} exceeds maximum {MAX_DECIMAL_PRECISION}"
            )));
        }
        Ok(Self { mantissa, scale })
    }

    /// Parse a decimal string (`"-12.34"`, `"42"`, `"0.005"`), validating precision and scale bounds.
    pub fn parse_bounded(input: &str, max_precision: u8, max_scale: u8) -> Result<Self, Error> {
        let trimmed = input.trim();
        let parsed: Self = trimmed.parse()?;
        if parsed.scale > max_scale {
            return Err(Error::Value(format!(
                "decimal `{trimmed}` has scale {} which exceeds limit {max_scale}",
                parsed.scale
            )));
        }
        let digits = decimal_digit_count(parsed.mantissa);
        if digits > usize::from(max_precision) {
            return Err(Error::Value(format!(
                "decimal `{trimmed}` has {digits} significant digits which exceeds precision {max_precision}"
            )));
        }
        Ok(parsed)
    }

    /// Validate that this decimal fits within `(precision, scale)`.
    pub fn validate(&self, max_precision: u8, max_scale: u8) -> Result<(), Error> {
        if self.scale > max_scale {
            return Err(Error::Value(format!(
                "decimal scale {} exceeds column scale {max_scale}",
                self.scale
            )));
        }
        let digits = decimal_digit_count(self.mantissa);
        if digits > usize::from(max_precision) {
            return Err(Error::Value(format!(
                "decimal digit count {digits} exceeds column precision {max_precision}"
            )));
        }
        Ok(())
    }
}

fn decimal_digit_count(mantissa: i128) -> usize {
    if mantissa == 0 {
        return 1;
    }
    let mut mag = mantissa.unsigned_abs();
    let mut count = 0;
    while mag > 0 {
        mag /= 10;
        count += 1;
    }
    count
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.mantissa < 0 {
            f.write_str("-")?;
        }
        let digits = self.mantissa.unsigned_abs().to_string();
        let scale = usize::from(self.scale);
        if scale == 0 {
            return f.write_str(&digits);
        }
        if digits.len() <= scale {
            f.write_str("0.")?;
            for _ in 0..(scale - digits.len()) {
                f.write_str("0")?;
            }
            return f.write_str(&digits);
        }
        let split = digits.len() - scale;
        f.write_str(&digits[..split])?;
        f.write_str(".")?;
        f.write_str(&digits[split..])
    }
}

impl FromStr for Decimal {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return Err(Error::Value("empty decimal literal".to_owned()));
        }
        let (neg, rest) = if let Some(r) = trimmed.strip_prefix('-') {
            (true, r)
        } else if let Some(r) = trimmed.strip_prefix('+') {
            (false, r)
        } else {
            (false, trimmed)
        };
        let (int_part, frac_part) = match rest.split_once('.') {
            Some((a, b)) => (a, b),
            None => (rest, ""),
        };
        if int_part.is_empty() && frac_part.is_empty() {
            return Err(Error::Value(format!("invalid decimal `{trimmed}`")));
        }
        if !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(Error::Value(format!("invalid decimal `{trimmed}`")));
        }
        if frac_part.len() > usize::from(MAX_DECIMAL_PRECISION) {
            return Err(Error::Value(format!(
                "decimal `{trimmed}` scale exceeds maximum {MAX_DECIMAL_PRECISION}"
            )));
        }
        let scale = frac_part.len() as u8;
        let combined = format!("{int_part}{frac_part}");
        let unsigned: u128 = combined
            .parse()
            .map_err(|_| Error::Value(format!("decimal `{trimmed}` overflows i128")))?;
        let mantissa = if neg {
            let max_neg = (i128::MAX as u128) + 1;
            if unsigned > max_neg {
                return Err(Error::Value(format!("decimal `{trimmed}` underflows i128")));
            }
            if unsigned == max_neg {
                i128::MIN
            } else {
                -(unsigned as i128)
            }
        } else {
            i128::try_from(unsigned)
                .map_err(|_| Error::Value(format!("decimal `{trimmed}` overflows i128")))?
        };
        Ok(Self { mantissa, scale })
    }
}

/// UTC timestamp in microseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Timestamp(pub i64);

impl Timestamp {
    /// Current UTC wall-clock time as microseconds since Unix epoch.
    pub fn now_utc() -> Self {
        let micros = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros();
        Self(i64::try_from(micros).unwrap_or(i64::MAX))
    }
}

/// Calendar date in days since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Date(pub i32);

/// Fixed-dimension f32 embedding vector.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Vector(pub Vec<f32>);

/// WGS-84 geographic coordinate.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct GeoPoint {
    /// Latitude in degrees (`-90.0..=90.0`).
    pub lat: f64,
    /// Longitude in degrees (`-180.0..=180.0`).
    pub lng: f64,
}

/// Zero-based enum variant ordinal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct EnumOrdinal(pub u16);

/// 16-byte RFC 9562 UUID wrapper.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct UuidBytes(pub [u8; 16]);

/// Conversion from Rust values into SpydWire [`Value`].
pub trait IntoSpydValue {
    /// Encode into a SpydWire [`Value`], failing closed on non-finite floats or invalid bounds.
    fn into_spyd_value(self) -> Result<Value, Error>;
}

/// Conversion from SpydWire [`Value`] references into typed Rust values.
pub trait FromSpydValue: Sized {
    /// Decode from `&Value`, failing closed on `Null` (for non-`Option`) or mismatched/overflowing types.
    fn from_spyd_value(value: &Value) -> Result<Self, Error>;
}

impl IntoSpydValue for Value {
    fn into_spyd_value(self) -> Result<Value, Error> {
        Ok(self)
    }
}

impl FromSpydValue for Value {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        Ok(value.clone())
    }
}

impl<T: IntoSpydValue> IntoSpydValue for Option<T> {
    fn into_spyd_value(self) -> Result<Value, Error> {
        match self {
            Some(inner) => inner.into_spyd_value(),
            None => Ok(Value::Null),
        }
    }
}

impl<T: FromSpydValue> FromSpydValue for Option<T> {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::Null => Ok(None),
            other => T::from_spyd_value(other).map(Some),
        }
    }
}

impl IntoSpydValue for bool {
    fn into_spyd_value(self) -> Result<Value, Error> {
        Ok(Value::Bool(self))
    }
}

impl FromSpydValue for bool {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::Bool(b) => Ok(*b),
            other => Err(Error::Value(format!("expected bool, got {other:?}"))),
        }
    }
}

fn value_as_i128(value: &Value) -> Result<i128, Error> {
    match value {
        Value::U8(v) => Ok(i128::from(*v)),
        Value::U16(v) => Ok(i128::from(*v)),
        Value::U32(v) => Ok(i128::from(*v)),
        Value::U64(v) => Ok(i128::from(*v)),
        Value::I8(v) => Ok(i128::from(*v)),
        Value::I16(v) => Ok(i128::from(*v)),
        Value::I32(v) => Ok(i128::from(*v)),
        Value::I64(v) => Ok(i128::from(*v)),
        other => Err(Error::Value(format!("expected integer, got {other:?}"))),
    }
}

macro_rules! impl_int_conv {
    ($($ty:ty => $variant:ident),* $(,)?) => {
        $(
            impl IntoSpydValue for $ty {
                fn into_spyd_value(self) -> Result<Value, Error> {
                    Ok(Value::$variant(self))
                }
            }

            impl FromSpydValue for $ty {
                fn from_spyd_value(value: &Value) -> Result<Self, Error> {
                    let wide = value_as_i128(value)?;
                    <$ty>::try_from(wide).map_err(|_| {
                        Error::Value(format!(
                            "integer {wide} out of range for {}",
                            stringify!($ty)
                        ))
                    })
                }
            }
        )*
    };
}

impl_int_conv!(
    u8 => U8,
    u16 => U16,
    u32 => U32,
    u64 => U64,
    i8 => I8,
    i16 => I16,
    i32 => I32,
    i64 => I64,
);

impl IntoSpydValue for f32 {
    fn into_spyd_value(self) -> Result<Value, Error> {
        if !self.is_finite() {
            return Err(Error::Value(
                "SpydDB cannot store NaN or infinity".to_owned(),
            ));
        }
        Ok(Value::F32(self))
    }
}

impl FromSpydValue for f32 {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::F32(v) if v.is_finite() => Ok(*v),
            Value::F64(v) if v.is_finite() => {
                let narrowed = *v as f32;
                if narrowed.is_finite() {
                    Ok(narrowed)
                } else {
                    Err(Error::Value(format!("f64 {v} overflows f32")))
                }
            }
            other => Err(Error::Value(format!("expected finite f32, got {other:?}"))),
        }
    }
}

impl IntoSpydValue for f64 {
    fn into_spyd_value(self) -> Result<Value, Error> {
        if !self.is_finite() {
            return Err(Error::Value(
                "SpydDB cannot store NaN or infinity".to_owned(),
            ));
        }
        Ok(Value::F64(self))
    }
}

impl FromSpydValue for f64 {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::F64(v) if v.is_finite() => Ok(*v),
            Value::F32(v) if v.is_finite() => Ok(f64::from(*v)),
            other => match value_as_i128(other) {
                Ok(n) => Ok(n as f64),
                Err(_) => Err(Error::Value(format!("expected finite f64, got {other:?}"))),
            },
        }
    }
}

impl IntoSpydValue for String {
    fn into_spyd_value(self) -> Result<Value, Error> {
        Ok(Value::String(Arc::<str>::from(self)))
    }
}

impl IntoSpydValue for &str {
    fn into_spyd_value(self) -> Result<Value, Error> {
        Ok(Value::String(Arc::<str>::from(self)))
    }
}

impl FromSpydValue for String {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::String(s) | Value::Text(s) => Ok(s.to_string()),
            other => Err(Error::Value(format!("expected string/text, got {other:?}"))),
        }
    }
}

impl IntoSpydValue for Vec<u8> {
    fn into_spyd_value(self) -> Result<Value, Error> {
        Ok(Value::Bytes(Arc::<[u8]>::from(self)))
    }
}

impl IntoSpydValue for &[u8] {
    fn into_spyd_value(self) -> Result<Value, Error> {
        Ok(Value::Bytes(Arc::<[u8]>::from(self)))
    }
}

impl FromSpydValue for Vec<u8> {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::Bytes(b) => Ok(b.to_vec()),
            other => Err(Error::Value(format!("expected bytes, got {other:?}"))),
        }
    }
}

impl IntoSpydValue for Decimal {
    fn into_spyd_value(self) -> Result<Value, Error> {
        if self.scale > MAX_DECIMAL_PRECISION {
            return Err(Error::Value(format!(
                "decimal scale {} exceeds maximum {MAX_DECIMAL_PRECISION}",
                self.scale
            )));
        }
        Ok(Value::Decimal {
            mantissa: self.mantissa,
            scale: self.scale,
        })
    }
}

impl FromSpydValue for Decimal {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::Decimal { mantissa, scale } => Decimal::new(*mantissa, *scale),
            Value::String(s) | Value::Text(s) => s.parse(),
            other => Err(Error::Value(format!("expected decimal, got {other:?}"))),
        }
    }
}

impl IntoSpydValue for Timestamp {
    fn into_spyd_value(self) -> Result<Value, Error> {
        Ok(Value::Timestamp(self.0))
    }
}

impl FromSpydValue for Timestamp {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::Timestamp(us) => Ok(Self(*us)),
            other => Err(Error::Value(format!("expected timestamp, got {other:?}"))),
        }
    }
}

impl IntoSpydValue for Date {
    fn into_spyd_value(self) -> Result<Value, Error> {
        Ok(Value::Date(self.0))
    }
}

impl FromSpydValue for Date {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::Date(d) => Ok(Self(*d)),
            other => Err(Error::Value(format!("expected date, got {other:?}"))),
        }
    }
}

impl IntoSpydValue for Vector {
    fn into_spyd_value(self) -> Result<Value, Error> {
        if self.0.iter().any(|x| !x.is_finite()) {
            return Err(Error::Value(
                "vector cannot contain NaN or infinity".to_owned(),
            ));
        }
        Ok(Value::Vector(Arc::<[f32]>::from(self.0)))
    }
}

impl FromSpydValue for Vector {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::Vector(v) => Ok(Self(v.to_vec())),
            other => Err(Error::Value(format!("expected vector, got {other:?}"))),
        }
    }
}

impl IntoSpydValue for GeoPoint {
    fn into_spyd_value(self) -> Result<Value, Error> {
        if !self.lat.is_finite() || !self.lng.is_finite() {
            return Err(Error::Value(
                "geo_point cannot contain NaN or infinity".to_owned(),
            ));
        }
        if !(-90.0..=90.0).contains(&self.lat) || !(-180.0..=180.0).contains(&self.lng) {
            return Err(Error::Value(format!(
                "geo_point ({}, {}) out of WGS-84 bounds",
                self.lat, self.lng
            )));
        }
        Ok(Value::GeoPoint {
            lat: self.lat,
            lng: self.lng,
        })
    }
}

impl FromSpydValue for GeoPoint {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::GeoPoint { lat, lng } => Ok(Self {
                lat: *lat,
                lng: *lng,
            }),
            other => Err(Error::Value(format!("expected geo_point, got {other:?}"))),
        }
    }
}

impl IntoSpydValue for EnumOrdinal {
    fn into_spyd_value(self) -> Result<Value, Error> {
        Ok(Value::Enum(self.0))
    }
}

impl FromSpydValue for EnumOrdinal {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::Enum(ord) => Ok(Self(*ord)),
            other => Err(Error::Value(format!("expected enum, got {other:?}"))),
        }
    }
}

impl IntoSpydValue for UuidBytes {
    fn into_spyd_value(self) -> Result<Value, Error> {
        Ok(Value::Uuid(self.0))
    }
}

impl FromSpydValue for UuidBytes {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::Uuid(b) => Ok(Self(*b)),
            other => Err(Error::Value(format!("expected uuid, got {other:?}"))),
        }
    }
}

impl IntoSpydValue for serde_json::Value {
    fn into_spyd_value(self) -> Result<Value, Error> {
        Ok(Value::Json(self))
    }
}

impl FromSpydValue for serde_json::Value {
    fn from_spyd_value(value: &Value) -> Result<Self, Error> {
        match value {
            Value::Json(doc) => Ok(doc.clone()),
            other => Err(Error::Value(format!("expected json, got {other:?}"))),
        }
    }
}

/// Quote a collection, field, or index identifier safely for SpydQL.
pub fn quote_identifier(name: &str) -> Result<String, Error> {
    if name.is_empty() {
        return Err(Error::Value("an identifier cannot be empty".to_owned()));
    }
    if name.len() > 255 {
        return Err(Error::Value(format!(
            "the identifier `{name}` exceeds 255 bytes"
        )));
    }
    if name.bytes().any(|b| b < 0x20) {
        return Err(Error::Value(
            "an identifier cannot contain control characters".to_owned(),
        ));
    }
    Ok(format!("`{}`", name.replace('`', "``")))
}

/// Quote a string literal safely for SpydQL DDL clauses.
pub fn quote_string(value: &str) -> Result<String, Error> {
    if value.contains('\n') || value.contains('\r') {
        return Err(Error::Value(
            "a SpydQL string literal cannot span lines".to_owned(),
        ));
    }
    let escaped = value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\t', "\\t")
        .replace('\0', "\\0");
    Ok(format!("\"{escaped}\""))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_parse_and_display_roundtrip() {
        let d: Decimal = "-19.99".parse().unwrap();
        assert_eq!(d.mantissa, -1999);
        assert_eq!(d.scale, 2);
        assert_eq!(d.to_string(), "-19.99");

        let tiny: Decimal = "0.0042".parse().unwrap();
        assert_eq!(tiny.mantissa, 42);
        assert_eq!(tiny.scale, 4);
        assert_eq!(tiny.to_string(), "0.0042");

        assert!(Decimal::new(1, 39).is_err());
        assert!(
            "12.345"
                .parse::<Decimal>()
                .unwrap()
                .validate(10, 2)
                .is_err()
        );
    }

    #[test]
    fn value_conversions_fail_closed() {
        assert!(f64::NAN.into_spyd_value().is_err());
        assert!(f32::INFINITY.into_spyd_value().is_err());
        assert!(u64::from_spyd_value(&Value::Null).is_err());
        assert!(
            Option::<u64>::from_spyd_value(&Value::Null)
                .unwrap()
                .is_none()
        );
        assert!(u8::from_spyd_value(&Value::U64(300)).is_err());
        assert_eq!(u64::from_spyd_value(&Value::I64(42)).unwrap(), 42);
        assert!(
            GeoPoint {
                lat: 91.0,
                lng: 0.0,
            }
            .into_spyd_value()
            .is_err()
        );
    }

    #[test]
    fn identifier_and_string_quoting_rejects_injection() {
        assert_eq!(quote_identifier("users").unwrap(), "`users`");
        assert_eq!(quote_identifier("a`b").unwrap(), "`a``b`");
        assert!(quote_identifier("").is_err());
        assert!(quote_identifier("bad\nid").is_err());
        assert!(quote_string("line1\nline2").is_err());
        assert_eq!(quote_string(r#"a"b\c"#).unwrap(), r#""a\"b\\c""#);
    }
}
