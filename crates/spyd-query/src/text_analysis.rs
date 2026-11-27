//! Natural-language text normalization, stemming, diacritic folding, and
//! bounded typo-tolerant string matching.
//!
//! All normalization and distance functions are deterministic, allocation-light,
//! and dependency-free so index writes, index probes, full scans, and result
//! highlighters agree on every token without drift.

/// Maximum Levenshtein / Damerau-Levenshtein edit distance allowed for fuzzy
/// queries. Keeps prefix/skip-scan budgets predictable even on large vocabularies.
pub const MAX_FUZZY_DISTANCE: usize = 2;

fn fold_char_into(ch: char, out: &mut String) {
    for lower in ch.to_lowercase() {
        if is_combining_diacritic(lower) {
            continue;
        }
        match fold_latin_char(lower) {
            Some(replacement) => out.push_str(replacement),
            None => out.push(lower),
        }
    }
}

/// Fold Unicode text to lowercase ASCII/base letters by stripping combining
/// diacritical marks and transliterating accented Latin letters and ligatures.
///
/// Non-Latin scripts (Cyrillic, Greek, Arabic, CJK, etc.) are lowercased with
/// combining marks removed so exact Unicode terms stay intact.
pub fn fold_diacritics(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        fold_char_into(ch, &mut out);
    }
    out
}

/// Folded text paired with exact source byte spans for every folded byte and character.
#[derive(Debug, Clone)]
pub struct FoldedWithOffsets {
    pub folded: String,
    byte_orig_spans: Vec<(usize, usize)>,
    char_orig_spans: Vec<(usize, usize)>,
}

impl FoldedWithOffsets {
    /// Map a valid byte range `[start, end)` inside `self.folded` back to the enclosing
    /// valid UTF-8 byte span `(orig_start, orig_end)` inside the original word.
    pub fn orig_span_for_bytes(&self, start: usize, end: usize) -> Option<(usize, usize)> {
        if start >= end || end > self.byte_orig_spans.len() {
            return None;
        }
        Some((
            self.byte_orig_spans[start].0,
            self.byte_orig_spans[end - 1].1,
        ))
    }

    /// Map a character range `[start, end)` inside `self.folded` back to the enclosing
    /// valid UTF-8 byte span `(orig_start, orig_end)` inside the original word.
    pub fn orig_span_for_chars(&self, start: usize, end: usize) -> Option<(usize, usize)> {
        if start >= end || end > self.char_orig_spans.len() {
            return None;
        }
        Some((
            self.char_orig_spans[start].0,
            self.char_orig_spans[end - 1].1,
        ))
    }
}

/// Identical normalization to [`fold_diacritics`], while preserving lossless mapping back to
/// source UTF-8 byte boundaries (including NFD combining marks and multi-char ligatures).
pub fn fold_diacritics_with_offsets(input: &str) -> FoldedWithOffsets {
    let mut folded = String::with_capacity(input.len());
    let mut byte_orig_spans: Vec<(usize, usize)> = Vec::with_capacity(input.len());
    let mut char_orig_spans: Vec<(usize, usize)> = Vec::with_capacity(input.len());
    let mut scratch = String::with_capacity(8);

    for (orig_start, ch) in input.char_indices() {
        let orig_end = orig_start + ch.len_utf8();
        scratch.clear();
        fold_char_into(ch, &mut scratch);

        if scratch.is_empty() {
            // Combining diacritic in decomposed (NFD) text: extend the immediately
            // preceding base character's span so highlighting never splits a grapheme.
            for span in byte_orig_spans.iter_mut().rev() {
                if span.1 == orig_start {
                    span.1 = orig_end;
                } else {
                    break;
                }
            }
            for span in char_orig_spans.iter_mut().rev() {
                if span.1 == orig_start {
                    span.1 = orig_end;
                } else {
                    break;
                }
            }
            continue;
        }

        folded.push_str(&scratch);
        for _ in scratch.bytes() {
            byte_orig_spans.push((orig_start, orig_end));
        }
        for _ in scratch.chars() {
            char_orig_spans.push((orig_start, orig_end));
        }
    }

    debug_assert_eq!(folded.len(), byte_orig_spans.len());
    debug_assert_eq!(folded.chars().count(), char_orig_spans.len());
    FoldedWithOffsets {
        folded,
        byte_orig_spans,
        char_orig_spans,
    }
}

/// Normalize a token for prefix and fuzzy matching: lowercased and diacritic-folded,
/// without stemming so partial prefixes (`databas*` vs `database`) and typo edit
/// distances reflect what the user actually wrote.
pub fn normalize_folded(raw: &str) -> String {
    fold_diacritics(raw)
}

/// Normalize a token for natural-language inverted indexing and matching:
/// lowercased, diacritic-folded, and English Porter2-stemmed.
pub fn normalize_natural(raw: &str) -> String {
    let folded = fold_diacritics(raw);
    stem_english(&folded)
}

/// Automatic edit-distance rule (`fuzziness: "AUTO"` semantics):
/// - `0..=2` characters: `0` edits (exact only)
/// - `3..=5` characters: `1` edit
/// - `6+` characters: `2` edits
pub fn auto_fuzziness(char_len: usize) -> usize {
    match char_len {
        0..=2 => 0,
        3..=5 => 1,
        _ => 2,
    }
}

/// Optimal string alignment (restricted Damerau-Levenshtein) distance between
/// `a` and `b`, returning `None` immediately when the distance exceeds `max_dist`.
///
/// Adjacent transpositions (such as `databse` <-> `database`) count as distance `1`.
pub fn damerau_levenshtein_bounded(a: &str, b: &str, max_dist: usize) -> Option<usize> {
    if a == b {
        return Some(0);
    }
    if max_dist == 0 {
        return None;
    }
    let ac: Vec<char> = a.chars().collect();
    let bc: Vec<char> = b.chars().collect();
    let (a, b) = if ac.len() <= bc.len() {
        (&ac[..], &bc[..])
    } else {
        (&bc[..], &ac[..])
    };
    let n = a.len();
    let m = b.len();
    if m - n > max_dist {
        return None;
    }
    if n == 0 {
        return (m <= max_dist).then_some(m);
    }

    let width = m + 1;
    let inf = max_dist + 1;
    let mut prev2 = vec![inf; width];
    let mut prev1: Vec<usize> = (0..=m).collect();
    let mut curr = vec![inf; width];

    for i in 1..=n {
        curr.fill(inf);
        curr[0] = i;
        let low = i.saturating_sub(max_dist + 1).max(1);
        let high = (i + max_dist + 1).min(m);
        let mut row_min = curr[0];

        for j in low..=high {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            let mut d = (prev1[j] + 1).min(curr[j - 1] + 1).min(prev1[j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                d = d.min(prev2[j - 2] + 1);
            }
            if d > inf {
                d = inf;
            }
            curr[j] = d;
            if d < row_min {
                row_min = d;
            }
        }
        if row_min > max_dist {
            return None;
        }
        std::mem::swap(&mut prev2, &mut prev1);
        std::mem::swap(&mut prev1, &mut curr);
    }

    let dist = prev1[m];
    (dist <= max_dist).then_some(dist)
}

#[inline]
pub(crate) fn is_combining_diacritic(ch: char) -> bool {
    matches!(
        ch as u32,
        0x0300..=0x036F
            | 0x1AB0..=0x1AFF
            | 0x1DC0..=0x1DFF
            | 0x20D0..=0x20FF
            | 0xFE20..=0xFE2F
    )
}

fn fold_latin_char(ch: char) -> Option<&'static str> {
    let mapped = match ch {
        'à' | 'á' | 'â' | 'ã' | 'ä' | 'å' | 'ā' | 'ă' | 'ą' => "a",
        'æ' | 'ǣ' => "ae",
        'ç' | 'ć' | 'ĉ' | 'ċ' | 'č' => "c",
        'ď' | 'đ' | 'ð' => "d",
        'è' | 'é' | 'ê' | 'ë' | 'ē' | 'ĕ' | 'ė' | 'ę' | 'ě' => "e",
        'ĝ' | 'ğ' | 'ġ' | 'ģ' => "g",
        'ĥ' | 'ħ' => "h",
        'ì' | 'í' | 'î' | 'ï' | 'ĩ' | 'ī' | 'ĭ' | 'į' | 'ı' => "i",
        'ĳ' => "ij",
        'ĵ' => "j",
        'ķ' => "k",
        'ĺ' | 'ļ' | 'ľ' | 'ŀ' | 'ł' => "l",
        'ñ' | 'ń' | 'ņ' | 'ň' | 'ŋ' => "n",
        'ò' | 'ó' | 'ô' | 'õ' | 'ö' | 'ø' | 'ō' | 'ŏ' | 'ő' => "o",
        'œ' => "oe",
        'ŕ' | 'ŗ' | 'ř' => "r",
        'ś' | 'ŝ' | 'ş' | 'š' | 'ș' => "s",
        'ß' => "ss",
        'ţ' | 'ť' | 'ŧ' | 'ț' => "t",
        'þ' => "th",
        'ù' | 'ú' | 'û' | 'ü' | 'ũ' | 'ū' | 'ŭ' | 'ů' | 'ű' | 'ų' => "u",
        'ŵ' => "w",
        'ý' | 'ÿ' | 'ŷ' => "y",
        'ź' | 'ż' | 'ž' => "z",
        _ => return None,
    };
    Some(mapped)
}

// ------------------------------------------------------------------ Porter2 English Stemmer

/// Deterministic Porter2 (Snowball English) stemmer operating on a lowercased
/// ASCII/Unicode word. Words of length `<= 2`, numeric strings, and words
/// containing non-ASCII characters are returned unchanged.
pub fn stem_english(word: &str) -> String {
    if word.len() <= 2 || !word.is_ascii() || !word.bytes().any(|b| b.is_ascii_alphabetic()) {
        return word.to_owned();
    }
    if word.bytes().all(|b| b.is_ascii_digit()) {
        return word.to_owned();
    }

    // Special invariant / irregular exceptions defined by Snowball Porter2.
    if let Some(exc) = exception_before(word) {
        return exc.to_owned();
    }

    let mut b: Vec<u8> = word.as_bytes().to_vec();

    // Trim leading apostrophe if present.
    if b.first() == Some(&b'\'') {
        b.remove(0);
    }
    if b.len() <= 2 {
        return String::from_utf8(b).unwrap_or_else(|_| word.to_owned());
    }

    // Mark consonant `y` as `'Y'`.
    if b[0] == b'y' {
        b[0] = b'Y';
    }
    for i in 1..b.len() {
        if b[i] == b'y' && is_vowel(b[i - 1]) {
            b[i] = b'Y';
        }
    }

    let (mut r1, mut r2) = compute_r1_r2(&b);

    // Step 0: apostrophes.
    if ends_with(&b, b"'s'") {
        b.truncate(b.len() - 3);
    } else if ends_with(&b, b"'s") {
        b.truncate(b.len() - 2);
    } else if ends_with(&b, b"'") {
        b.truncate(b.len() - 1);
    }
    clamp_regions(&b, &mut r1, &mut r2);

    // Step 1a.
    if ends_with(&b, b"sses") {
        b.truncate(b.len() - 2);
    } else if ends_with(&b, b"ied") || ends_with(&b, b"ies") {
        if b.len() > 4 {
            b.truncate(b.len() - 2);
        } else {
            b.truncate(b.len() - 1);
        }
    } else if ends_with(&b, b"us") || ends_with(&b, b"ss") {
        // do nothing
    } else if ends_with(&b, b"s") && b.len() >= 3 && b[..b.len() - 2].iter().any(|&c| is_vowel(c)) {
        b.truncate(b.len() - 1);
    }
    clamp_regions(&b, &mut r1, &mut r2);

    // Second exception table checked right after Step 1a.
    let s_after_1a = String::from_utf8(b.clone()).unwrap_or_default();
    if let Some(exc) = exception_after_1a(&s_after_1a) {
        return exc.to_owned();
    }

    // Step 1b.
    if ends_with(&b, b"eedly") {
        if b.len() - 5 >= r1 {
            b.truncate(b.len() - 3);
        }
    } else if ends_with(&b, b"eed") {
        if b.len() - 3 >= r1 {
            b.truncate(b.len() - 1);
        }
    } else {
        let trimmed = [b"ingly".as_slice(), b"edly", b"ing", b"ed"]
            .into_iter()
            .find_map(|sfx| {
                if ends_with(&b, sfx) {
                    let prefix_len = b.len() - sfx.len();
                    if b[..prefix_len].iter().any(|&c| is_vowel(c)) {
                        return Some(prefix_len);
                    }
                }
                None
            });
        if let Some(prefix_len) = trimmed {
            b.truncate(prefix_len);
            if ends_with(&b, b"at") || ends_with(&b, b"bl") || ends_with(&b, b"iz") {
                b.push(b'e');
            } else if ends_with_double(&b) {
                b.pop();
            } else if is_short(&b, r1) {
                b.push(b'e');
            }
        }
    }
    clamp_regions(&b, &mut r1, &mut r2);

    // Step 1c.
    if b.len() > 2 && matches!(b.last(), Some(b'y' | b'Y')) && !is_vowel(b[b.len() - 2]) {
        let last = b.len() - 1;
        b[last] = b'i';
    }

    // Step 2.
    step2(&mut b, r1);
    clamp_regions(&b, &mut r1, &mut r2);

    // Step 3.
    step3(&mut b, r1, r2);
    clamp_regions(&b, &mut r1, &mut r2);

    // Step 4.
    step4(&mut b, r2);
    clamp_regions(&b, &mut r1, &mut r2);

    // Step 5.
    if ends_with(&b, b"e") {
        let stem_len = b.len() - 1;
        if stem_len >= r2 || (stem_len >= r1 && !ends_with_short_syllable(&b[..stem_len])) {
            b.pop();
        }
    } else if ends_with(&b, b"l") && b.len() > r2 && b.len() >= 2 && b[b.len() - 2] == b'l' {
        b.pop();
    }

    // Restore `Y` -> `y`.
    for byte in &mut b {
        if *byte == b'Y' {
            *byte = b'y';
        }
    }
    String::from_utf8(b).unwrap_or_else(|_| word.to_owned())
}

#[inline]
fn is_vowel(c: u8) -> bool {
    matches!(c, b'a' | b'e' | b'i' | b'o' | b'u' | b'y')
}

#[inline]
fn ends_with(b: &[u8], suffix: &[u8]) -> bool {
    b.len() >= suffix.len() && &b[b.len() - suffix.len()..] == suffix
}

#[inline]
fn replace_suffix(b: &mut Vec<u8>, suffix_len: usize, repl: &[u8]) {
    b.truncate(b.len() - suffix_len);
    b.extend_from_slice(repl);
}

fn ends_with_double(b: &[u8]) -> bool {
    if b.len() < 2 {
        return false;
    }
    let last = b[b.len() - 1];
    last == b[b.len() - 2]
        && matches!(
            last,
            b'b' | b'd' | b'f' | b'g' | b'm' | b'n' | b'p' | b'r' | b't'
        )
}

fn ends_with_short_syllable(b: &[u8]) -> bool {
    match b.len() {
        0 | 1 => false,
        2 => is_vowel(b[0]) && !is_vowel(b[1]),
        _ => {
            let n = b.len();
            !is_vowel(b[n - 3])
                && is_vowel(b[n - 2])
                && !is_vowel(b[n - 1])
                && !matches!(b[n - 1], b'w' | b'x' | b'Y')
        }
    }
}

fn is_short(b: &[u8], r1: usize) -> bool {
    r1 >= b.len() && ends_with_short_syllable(b)
}

fn find_region(b: &[u8], start: usize) -> usize {
    let mut i = start;
    while i < b.len() && !is_vowel(b[i]) {
        i += 1;
    }
    while i < b.len() && is_vowel(b[i]) {
        i += 1;
    }
    i.min(b.len())
}

fn compute_r1_r2(b: &[u8]) -> (usize, usize) {
    let r1 = if b.starts_with(b"gener") || b.starts_with(b"arsen") {
        5
    } else if b.starts_with(b"commun") {
        6
    } else {
        find_region(b, 0)
    };
    let r2 = find_region(b, r1);
    (r1.min(b.len()), r2.min(b.len()))
}

#[inline]
fn clamp_regions(b: &[u8], r1: &mut usize, r2: &mut usize) {
    *r1 = (*r1).min(b.len());
    *r2 = (*r2).min(b.len());
}

fn step2(b: &mut Vec<u8>, r1: usize) {
    const TABLE: &[(&[u8], &[u8])] = &[
        (b"ational", b"ate"),
        (b"tional", b"tion"),
        (b"enci", b"ence"),
        (b"anci", b"ance"),
        (b"abli", b"able"),
        (b"entli", b"ent"),
        (b"izer", b"ize"),
        (b"ization", b"ize"),
        (b"ation", b"ate"),
        (b"ator", b"ate"),
        (b"alism", b"al"),
        (b"aliti", b"al"),
        (b"alli", b"al"),
        (b"fulness", b"ful"),
        (b"ousli", b"ous"),
        (b"ousness", b"ous"),
        (b"iveness", b"ive"),
        (b"iviti", b"ive"),
        (b"biliti", b"ble"),
        (b"bli", b"ble"),
        (b"fulli", b"ful"),
        (b"lessli", b"less"),
    ];
    for &(sfx, repl) in TABLE {
        if ends_with(b, sfx) {
            if b.len() - sfx.len() >= r1 {
                replace_suffix(b, sfx.len(), repl);
            }
            return;
        }
    }
    if ends_with(b, b"ogi") {
        let base = b.len() - 3;
        if base >= r1 && base >= 1 && b[base - 1] == b'l' {
            replace_suffix(b, 3, b"og");
        }
        return;
    }
    if ends_with(b, b"li") {
        let base = b.len() - 2;
        if base >= r1
            && base >= 1
            && matches!(
                b[base - 1],
                b'c' | b'd' | b'e' | b'g' | b'h' | b'k' | b'm' | b'n' | b'r' | b't'
            )
        {
            b.truncate(base);
        }
    }
}

fn step3(b: &mut Vec<u8>, r1: usize, r2: usize) {
    const TABLE: &[(&[u8], &[u8])] = &[
        (b"ational", b"ate"),
        (b"tional", b"tion"),
        (b"alize", b"al"),
        (b"icate", b"ic"),
        (b"iciti", b"ic"),
        (b"ical", b"ic"),
        (b"ful", b""),
        (b"ness", b""),
    ];
    for &(sfx, repl) in TABLE {
        if ends_with(b, sfx) {
            if b.len() - sfx.len() >= r1 {
                replace_suffix(b, sfx.len(), repl);
            }
            return;
        }
    }
    if ends_with(b, b"ative") && b.len() - 5 >= r2 {
        b.truncate(b.len() - 5);
    }
}

fn step4(b: &mut Vec<u8>, r2: usize) {
    const TABLE: &[&[u8]] = &[
        b"ement", b"ment", b"ance", b"ence", b"able", b"ible", b"ant", b"ent", b"ism", b"ate",
        b"iti", b"ous", b"ive", b"ize", b"al", b"er", b"ic",
    ];
    for &sfx in TABLE {
        if ends_with(b, sfx) {
            if b.len() - sfx.len() >= r2 {
                b.truncate(b.len() - sfx.len());
            }
            return;
        }
    }
    if ends_with(b, b"ion") {
        let base = b.len() - 3;
        if base >= r2 && base >= 1 && matches!(b[base - 1], b's' | b't') {
            b.truncate(base);
        }
    }
}

fn exception_before(word: &str) -> Option<&'static str> {
    match word {
        "skis" => Some("ski"),
        "skies" => Some("sky"),
        "dying" => Some("die"),
        "lying" => Some("lie"),
        "tying" => Some("tie"),
        "idly" => Some("idl"),
        "gently" => Some("gentl"),
        "ugly" => Some("ugli"),
        "early" => Some("earli"),
        "only" => Some("onli"),
        "singly" => Some("singl"),
        "sky" | "news" | "howe" | "atlas" | "cosmos" | "bias" | "andes" => {
            Some(invariant_word(word))
        }
        _ => None,
    }
}

fn invariant_word(word: &str) -> &'static str {
    match word {
        "sky" => "sky",
        "news" => "news",
        "howe" => "howe",
        "atlas" => "atlas",
        "cosmos" => "cosmos",
        "bias" => "bias",
        "andes" => "andes",
        _ => unreachable!(),
    }
}

fn exception_after_1a(word: &str) -> Option<&'static str> {
    match word {
        "inning" => Some("inning"),
        "outing" => Some("outing"),
        "canning" => Some("canning"),
        "herring" => Some("herring"),
        "earring" => Some("earring"),
        "proceed" => Some("proceed"),
        "exceed" => Some("exceed"),
        "succeed" => Some("succeed"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn diacritic_folding_handles_precomposed_decomposed_and_ligatures() {
        assert_eq!(fold_diacritics("Café crème"), "cafe creme");
        assert_eq!(fold_diacritics("cafe\u{0301}"), "cafe");
        assert_eq!(
            fold_diacritics("Straße Über Æther Œuvre"),
            "strasse uber aether oeuvre"
        );
        assert_eq!(fold_diacritics("Søren Łódź Dvořák"), "soren lodz dvorak");
        assert_eq!(fold_diacritics("İSTANBUL"), "istanbul");
        // Non-Latin characters stay intact (lowercased).
        assert_eq!(fold_diacritics("Москва 東京"), "москва 東京");
    }

    #[test]
    fn fold_diacritics_with_offsets_preserves_utf8_and_nfd_spans() {
        for sample in [
            "Database",
            "Café",
            "Cafe\u{0301}",
            "Straße",
            "Æther",
            "İstan",
        ] {
            let mapped = fold_diacritics_with_offsets(sample);
            assert_eq!(mapped.folded, fold_diacritics(sample));
            for char_idx in 0..mapped.folded.chars().count() {
                let (s, e) = mapped.orig_span_for_chars(char_idx, char_idx + 1).unwrap();
                assert!(sample.is_char_boundary(s), "bad start {s} for {sample:?}");
                assert!(sample.is_char_boundary(e), "bad end {e} for {sample:?}");
                assert!(s < e);
            }
        }
        // NFD "Cafe\u{0301}" maps folded "afe" (1..4) onto bytes 1..6 ("afe\u{0301}"),
        // keeping combining acute accent inside the span rather than splitting it.
        let nfd = "Cafe\u{0301}";
        let mapped_nfd = fold_diacritics_with_offsets(nfd);
        let (s, e) = mapped_nfd.orig_span_for_bytes(1, 4).unwrap();
        assert_eq!(&nfd[s..e], "afe\u{0301}");

        // Ligature "Straße": folding "strasse" covers "Straß" via bytes 0..5.
        let strasse = "Straße";
        let mapped_de = fold_diacritics_with_offsets(strasse);
        let (s, e) = mapped_de.orig_span_for_bytes(0, 5).unwrap();
        assert_eq!(&strasse[s..e], "Straß");

        let aether = "Æther";
        let mapped_ae = fold_diacritics_with_offsets(aether);
        let (s, e) = mapped_ae.orig_span_for_bytes(0, 4).unwrap();
        assert_eq!(&aether[s..e], "Æth");
    }

    #[test]
    fn english_stemmer_conflates_inflections_and_derivations() {
        assert_eq!(stem_english("running"), stem_english("runs"));
        assert_eq!(stem_english("running"), "run");
        assert_eq!(stem_english("databases"), stem_english("database"));
        assert_eq!(stem_english("cars"), stem_english("car"));
        assert_eq!(stem_english("connected"), stem_english("connecting"));
        assert_eq!(stem_english("connection"), stem_english("connected"));
        assert_eq!(stem_english("searching"), stem_english("searched"));
        assert_eq!(stem_english("indexes"), stem_english("indexed"));
        assert_eq!(stem_english("queries"), stem_english("query"));
        assert_eq!(stem_english("happily"), "happili");
        assert_eq!(stem_english("news"), "news");
        assert_eq!(stem_english("42"), "42");
    }

    #[test]
    fn natural_normalization_combines_folding_and_stemming() {
        assert_eq!(normalize_natural("Résumés"), normalize_natural("resume"));
        assert_eq!(normalize_natural("Naïvely"), normalize_natural("naively"));
        assert_eq!(normalize_folded("Databases"), "databases");
    }

    #[test]
    fn bounded_damerau_levenshtein_checks_transpositions_and_bounds() {
        assert_eq!(
            damerau_levenshtein_bounded("database", "database", 2),
            Some(0)
        );
        assert_eq!(
            damerau_levenshtein_bounded("databse", "database", 1),
            Some(1)
        );
        assert_eq!(damerau_levenshtein_bounded("engne", "engine", 1), Some(1));
        assert_eq!(
            damerau_levenshtein_bounded("algortihm", "algorithm", 2),
            Some(1)
        );
        assert_eq!(
            damerau_levenshtein_bounded("algrithm", "algorithm", 1),
            Some(1)
        );
        assert_eq!(damerau_levenshtein_bounded("serch", "search", 2), Some(1));
        assert_eq!(damerau_levenshtein_bounded("xyzabc", "algorithm", 2), None);
        assert_eq!(damerau_levenshtein_bounded("databse", "database", 0), None);
        assert_eq!(damerau_levenshtein_bounded("café", "cafe", 1), Some(1));
    }

    #[test]
    fn auto_fuzziness_scales_with_token_length() {
        assert_eq!(auto_fuzziness(1), 0);
        assert_eq!(auto_fuzziness(2), 0);
        assert_eq!(auto_fuzziness(3), 1);
        assert_eq!(auto_fuzziness(5), 1);
        assert_eq!(auto_fuzziness(6), 2);
        assert_eq!(auto_fuzziness(12), 2);
    }
}
