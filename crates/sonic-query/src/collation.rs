//! Collations: how the text values of a field compare.
//!
//! A collation is a property of a field, declared where the field is defined:
//!
//! ```text
//! create collection users {
//!   id: u64 primary,
//!   name: text collation nocase,
//! }
//! ```
//!
//! `binary`, which every field has unless it says otherwise, compares the
//! bytes of the UTF-8 encoding: that is the order that a key of the row store
//! sorts, so a binary field keeps every index, key, and constraint that a
//! field of any other orderable type keeps.
//!
//! `nocase` folds the case of both texts before it compares them, so that
//! `Alice`, `alice`, and `ALICE` are one value: they are equal, they sort
//! together, they fall into one group, and they are one distinct row. The
//! folding is Unicode-aware: it lowercases every code point with the tables of
//! the Unicode character database, so `É` and `é` are equal, `Σ` and `σ` are
//! equal, and `ß` is not `ss` (full case folding, which maps one code point to
//! several, is a different operation and is not this one).
//!
//! The built-in ICU locales (`en-US`, `de-DE`, `fr-FR`, and the rest of
//! [`LOCALES`]) compare text by the language rules of the locale. Their
//! comparison and group keys come from the same ICU collator, so sorting,
//! equality, grouping, distinct, and joins agree. A locale is represented by a
//! compact stable id, which keeps [`Collation`] `Copy`.
//!
//! A non-binary field cannot be part of a key, because a key is encoded as
//! bytes that sort like their values and the encoding of the store is binary.
//! A non-binary primary key, unique index, foreign key, exclusion constraint,
//! or blind index is therefore refused where it is defined, rather than
//! accepted and enforced as something that it is not. Such a field is read by
//! a scan, and its comparisons, order, grouping, and joins all use the same
//! collation, so every path gives the same answer. See `P2-06`.
//!
//! The collation of a comparison is the collation of the text columns that it
//! reads: a comparison that reads a nocase column is evaluated with the
//! folding, and every other comparison is binary. Two nocase columns and a
//! nocase column against a literal therefore agree. A function of a column,
//! such as `lower(name)`, has the binary collation, because the result of a
//! function is a new value rather than a value of the field, which is the rule
//! that PostgreSQL follows for an expression.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use icu_collator::options::CollatorOptions;
use icu_collator::{Collator, CollatorBorrowed, CollatorPreferences};
use icu_locale::Locale;
use serde::{Deserialize, Serialize};

/// How the text values of a field compare.
///
/// The order of the variants is the order of the encodings: [`Collation::Binary`]
/// is the default, and a catalog written before collations existed reads back
/// with it.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Collation {
    /// Compare the bytes of the UTF-8 encoding.
    #[default]
    Binary,
    /// Fold the case of both texts, then compare the bytes of the folding.
    Nocase,
    /// Compare with the language rules of a built-in ICU locale. The value is
    /// a compact index into [`Collation::LOCALES`], not an owned string, so the
    /// type stays `Copy` and travels through plans and catalog entries.
    Locale(u16),
}

/// The built-in locale collations. The index is stable and is part of the
/// catalog's persisted value; append new locales at the end.
pub const LOCALES: &[&str] = &[
    "en-US", "de-DE", "fr-FR", "es-ES", "it-IT", "pt-BR", "sv-SE", "pl-PL", "tr-TR", "ja-JP",
    "zh-CN", "ru-RU",
];

const LOCALE_BASE: u16 = 2;

fn locale_index(id: u16) -> Option<usize> {
    (id >= LOCALE_BASE)
        .then(|| usize::from(id - LOCALE_BASE))
        .filter(|index| *index < LOCALES.len())
}

fn locale_id(index: usize) -> u16 {
    LOCALE_BASE + index as u16
}

fn locale_tag(id: u16) -> Option<&'static str> {
    locale_index(id).and_then(|index| LOCALES.get(index).copied())
}

static COLLATORS: OnceLock<Mutex<HashMap<u16, CollatorBorrowed<'static>>>> = OnceLock::new();

fn with_locale_collator<T>(id: u16, f: impl FnOnce(&CollatorBorrowed<'static>) -> T) -> Option<T> {
    let tag = locale_tag(id)?;
    let cache = COLLATORS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut cache = cache.lock().ok()?;
    if let std::collections::hash_map::Entry::Vacant(entry) = cache.entry(id) {
        let locale = Locale::try_from_str(tag).ok()?;
        let collator = Collator::try_new(
            CollatorPreferences::from(&locale),
            CollatorOptions::default(),
        )
        .ok()?;
        // `try_new` returns a borrowed collator whose data is compiled into
        // this binary, so the borrow is `'static` in practice.
        entry.insert(collator);
    }
    cache.get(&id).map(f)
}

impl Collation {
    /// Every collation, in the order in which they are documented.
    pub const ALL: [Collation; 2] = [Collation::Binary, Collation::Nocase];

    /// Every collation that this build can name, including the locales.
    pub fn catalog() -> Vec<Collation> {
        let mut all = Collation::ALL.to_vec();
        all.extend((0..LOCALES.len()).map(|index| Collation::Locale(locale_id(index))));
        all
    }

    /// The name of the collation in SonicQL.
    pub fn as_str(self) -> &'static str {
        match self {
            Collation::Binary => "binary",
            Collation::Nocase => "nocase",
            Collation::Locale(id) => locale_tag(id).unwrap_or("binary"),
        }
    }

    /// The collation that `text` names, if any.
    pub fn parse(text: &str) -> Option<Collation> {
        let lower = text.to_ascii_lowercase();
        if lower == "binary" {
            return Some(Collation::Binary);
        }
        if lower == "nocase" {
            return Some(Collation::Nocase);
        }
        LOCALES
            .iter()
            .position(|locale| locale.eq_ignore_ascii_case(text))
            .map(|index| Collation::Locale(locale_id(index)))
    }

    /// The collation of a comparison that reads both `self` and `other`.
    ///
    /// A comparison that reads a nocase column is evaluated with the folding:
    /// the case-insensitive side decides, so that `name = 'Alice'` and
    /// `'Alice' = name` agree, and so does a comparison of two columns that
    /// differ.
    pub fn combine(self, other: Collation) -> Collation {
        match (self, other) {
            (Collation::Binary, other) => other,
            (other, Collation::Binary) => other,
            (Collation::Nocase, _) | (_, Collation::Nocase) => Collation::Nocase,
            (Collation::Locale(a), Collation::Locale(b)) => Collation::Locale(a.min(b)),
        }
    }

    /// Whether this collation folds case.
    pub fn is_nocase(self) -> bool {
        self == Collation::Nocase
    }

    /// Whether a field with this collation can be part of a key or an index.
    ///
    /// The key encoding of the row store is binary, so only a collation that
    /// compares the binary encoding has a key. A nocase field is read by a
    /// scan and cannot be a key.
    pub fn is_key_capable(self) -> bool {
        matches!(self, Collation::Binary)
    }

    /// The rules that this collation applies, for the collation catalogue.
    pub fn rules(self) -> &'static str {
        match self {
            Collation::Binary => "bytewise",
            Collation::Nocase => "unicode-case-fold",
            Collation::Locale(_) => "icu-locale",
        }
    }

    /// Compare two texts under a locale collation.
    pub fn compare_locale(self, left: &str, right: &str) -> Option<std::cmp::Ordering> {
        let Collation::Locale(id) = self else {
            return None;
        };
        with_locale_collator(id, |collator| collator.compare(left, right))
    }

    /// The ICU sort key of a text under a locale collation. The key is
    /// byte-comparable in the same order as [`Collation::compare_locale`].
    pub fn locale_sort_key(self, text: &str) -> Option<Vec<u8>> {
        let Collation::Locale(id) = self else {
            return None;
        };
        with_locale_collator(id, |collator| {
            let mut key = Vec::new();
            collator.write_sort_key_to(text, &mut key).ok()?;
            Some(key)
        })?
    }
}

impl std::fmt::Display for Collation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The form of `text` that a nocase comparison compares.
///
/// The folding is the Unicode lowercase mapping of the whole string, which
/// applies the final-sigma rule of the standard: `ΑΣ` folds to `ας`. The
/// string is borrowed when it is already folded, which is the case for every
/// lower-case ASCII text.
pub fn fold(text: &str) -> Cow<'_, str> {
    if text.is_ascii() {
        if text.bytes().any(|byte| byte.is_ascii_uppercase()) {
            Cow::Owned(text.to_ascii_lowercase())
        } else {
            Cow::Borrowed(text)
        }
    } else {
        Cow::Owned(text.to_lowercase())
    }
}

/// Compare two texts with case folding, in the order of their folded forms.
///
/// Two texts are equal exactly when their folded forms are equal, which is
/// what [`fold`] produces and what a nocase group key stores.
pub fn compare_nocase(left: &str, right: &str) -> std::cmp::Ordering {
    if left.is_ascii() && right.is_ascii() {
        // The folding of ASCII is a byte-wise mapping, and the byte order of
        // ASCII is the code point order.
        return left
            .bytes()
            .map(|byte| byte.to_ascii_lowercase())
            .cmp(right.bytes().map(|byte| byte.to_ascii_lowercase()));
    }
    fold(left).as_bytes().cmp(fold(right).as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cmp::Ordering;

    #[test]
    fn names_round_trip_and_unknown_ones_are_refused() {
        for collation in Collation::ALL {
            assert_eq!(Collation::parse(collation.as_str()), Some(collation));
            assert_eq!(
                Collation::parse(&collation.as_str().to_ascii_uppercase()),
                Some(collation)
            );
            assert_eq!(collation.to_string(), collation.as_str());
        }
        assert_eq!(Collation::parse("case_insensitive"), None);
        assert_eq!(Collation::parse(""), None);
        assert!(Collation::Binary.is_key_capable());
        assert!(!Collation::Nocase.is_key_capable());
        assert_eq!(Collation::Binary.rules(), "bytewise");
        assert_eq!(Collation::Nocase.rules(), "unicode-case-fold");
    }

    #[test]
    fn locale_collations_are_registered_and_compare_with_icu() {
        let german = Collation::parse("de-DE").expect("a built-in locale");
        assert_eq!(german.as_str(), "de-DE");
        assert_eq!(Collation::parse("DE-de"), Some(german));
        assert!(!german.is_key_capable());
        assert_eq!(
            german.compare_locale("ä", "z"),
            Some(Ordering::Less),
            "German places an umlaut near its base letter"
        );
        assert_eq!(
            Collation::Binary.compare_locale("ä", "z"),
            None,
            "binary comparison is not an ICU locale"
        );
        assert!(Collation::catalog().contains(&german));
        assert_ne!(
            key_bytes("ä", german),
            key_bytes("z", german),
            "a locale key orders the two texts differently"
        );
    }

    #[test]
    fn nocase_folds_ascii_and_unicode() {
        assert_eq!(compare_nocase("Alice", "alice"), Ordering::Equal);
        assert_eq!(compare_nocase("ALICE", "alice"), Ordering::Equal);
        assert_eq!(compare_nocase("alice", "ALICE"), Ordering::Equal);
        assert_eq!(compare_nocase("É", "é"), Ordering::Equal);
        assert_eq!(compare_nocase("Σ", "σ"), Ordering::Equal);
        assert_eq!(compare_nocase("İ", "i̇"), Ordering::Equal);
        assert_eq!(compare_nocase("a", "b"), Ordering::Less);
        assert_eq!(compare_nocase("b", "a"), Ordering::Greater);
        // The folding never makes a longer text equal to a shorter one that
        // is not a prefix of it.
        assert_eq!(compare_nocase("a", "aa"), Ordering::Less);
        assert_eq!(compare_nocase("", "a"), Ordering::Less);
        assert_eq!(compare_nocase("", ""), Ordering::Equal);
        // A NUL is a byte like any other.
        assert_eq!(compare_nocase("a\0b", "A\0B"), Ordering::Equal);
        assert_eq!(compare_nocase("a\0b", "a\0c"), Ordering::Less);
    }

    #[test]
    fn the_folding_agrees_with_the_comparison() {
        let samples = [
            "", "a", "A", "aa", "AA", "Ab", "aB", "é", "É", "Éa", "éA", "Σ", "σ", "ς", "İ", "i̇",
            "ß", "SS", "\0", "a\0b", "A\0B", "z", "Z",
        ];
        for left in samples {
            for right in samples {
                assert_eq!(
                    compare_nocase(left, right),
                    fold(left).as_bytes().cmp(fold(right).as_bytes()),
                    "{left:?} vs {right:?}"
                );
            }
        }
    }

    #[test]
    fn the_folding_is_idempotent() {
        for text in ["", "a", "A", "Éa", "Σ", "İ", "ß", "a\0B"] {
            let once = fold(text).into_owned();
            let twice = fold(&once).into_owned();
            assert_eq!(once, twice, "{text:?}");
        }
    }

    #[test]
    fn a_comparison_takes_the_nocase_side() {
        assert_eq!(
            Collation::Binary.combine(Collation::Nocase),
            Collation::Nocase
        );
        assert_eq!(
            Collation::Nocase.combine(Collation::Binary),
            Collation::Nocase
        );
        assert_eq!(
            Collation::Binary.combine(Collation::Binary),
            Collation::Binary
        );
        assert_eq!(
            Collation::Nocase.combine(Collation::Nocase),
            Collation::Nocase
        );
    }
}

/// The bytes of `text` as a key under `collation`.
///
/// A binary key is the UTF-8 text; a nocase key is the folded text. Both are
/// length-prefixed so that one key is never the prefix of another. Callers
/// must use this for every write and every read of a key column, and must
/// version the key format before enabling a nocase key.
pub fn key_bytes(text: &str, collation: Collation) -> Vec<u8> {
    if let Some(key) = collation.locale_sort_key(text) {
        let mut out = Vec::with_capacity(4 + key.len());
        out.extend_from_slice(&(key.len() as u32).to_be_bytes());
        out.extend_from_slice(&key);
        return out;
    }
    let text = match collation {
        Collation::Binary | Collation::Locale(_) => Cow::Borrowed(text),
        Collation::Nocase => fold(text),
    };
    let mut out = Vec::with_capacity(4 + text.len());
    out.extend_from_slice(&(text.len() as u32).to_be_bytes());
    out.extend_from_slice(text.as_bytes());
    out
}

#[cfg(test)]
mod key_tests {
    use super::*;

    #[test]
    fn binary_keys_keep_case_and_nocase_keys_fold_it() {
        assert_ne!(
            key_bytes("Alice", Collation::Binary),
            key_bytes("alice", Collation::Binary)
        );
        assert_eq!(
            key_bytes("Alice", Collation::Nocase),
            key_bytes("alice", Collation::Nocase)
        );
        assert_eq!(
            key_bytes("É", Collation::Nocase),
            key_bytes("é", Collation::Nocase)
        );
    }

    #[test]
    fn key_bytes_are_prefix_free() {
        assert_ne!(
            key_bytes("a", Collation::Binary),
            key_bytes("ab", Collation::Binary)
        );
        assert_ne!(
            key_bytes("a", Collation::Nocase),
            key_bytes("ab", Collation::Nocase)
        );
    }
}
