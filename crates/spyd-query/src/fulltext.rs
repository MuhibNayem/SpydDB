//! Full-text: text analysis, inverted postings, rich query parsing, phrase/proximity,
//! typo-tolerant fuzzy matching, prefix wildcards, and BM25 scoring.
//!
//! Both exact (`0x01`) and natural-language (`0x02` folded + stemmed, and `0x04`
//! per-field for multi-field indexes) postings live in the same transactional data
//! namespace as the collection rows. Writes update rows, postings, and corpus
//! statistics in a single atomic batch, so readers and writers never disagree.

use std::collections::{HashMap, HashSet};

use spyd_core::error::QueryError;
use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult};
use spyd_storage::BatchOperation;

use crate::catalog::IndexSchema;
use crate::exec::RowCodec;
use crate::row::{read_varint, write_varint};
use crate::store::Store;
use crate::text_analysis::{
    self, MAX_FUZZY_DISTANCE, auto_fuzziness, damerau_levenshtein_bounded, normalize_folded,
    normalize_natural,
};

/// Largest term, in bytes, that the tokenizer keeps.
pub const MAX_TOKEN_BYTES: usize = 64;

/// Largest number of terms that one field value contributes.
pub const MAX_TOKENS_PER_VALUE: usize = 4_096;

/// Largest number of postings that one query reads before it is refused.
pub const MAX_POSTINGS_PER_QUERY: usize = 1_000_000;

/// Maximum number of clauses allowed in a parsed full-text query.
pub const MAX_QUERY_CLAUSES: usize = 64;

/// Maximum parenthesis nesting depth in a full-text query.
pub const MAX_QUERY_DEPTH: usize = 8;

/// Maximum number of terms inside a quoted phrase.
pub const MAX_PHRASE_TERMS: usize = 16;

/// Maximum phrase slop (`"a b"~N`).
pub const MAX_PHRASE_SLOP: u32 = 64;

/// Maximum distinct matching terms expanded for a single fuzzy clause.
pub const MAX_FUZZY_EXPANSIONS: usize = 64;

/// Maximum distinct vocabulary terms visited during a single fuzzy skip-scan.
pub const MAX_FUZZY_TERMS_SCANNED: usize = 50_000;

/// Maximum distinct trigram keys emitted per indexed field value (`0x08`/`0x09`).
pub const MAX_TRIGRAMS_PER_VALUE: usize = 8_192;

/// Maximum distinct matching terms expanded for a single prefix (`foo*`) clause.
pub const MAX_PREFIX_EXPANSIONS: usize = 128;

/// BM25 term-frequency saturation.
const BM25_K1: f64 = 1.2;

/// BM25 document-length normalization.
const BM25_B: f64 = 0.75;

/// The tag of the corpus entry under the prefix of an index.
const CORPUS_TAG: u8 = 0x00;
/// Legacy exact-lowercased postings entry tag (`term_len || term || pk`).
const POSTINGS_TAG: u8 = 0x01;
/// Natural-language (diacritic-folded + stemmed) postings tag (`term || 0x00 || pk`).
pub const NATURAL_POSTINGS_TAG: u8 = 0x02;
/// Marker tag indicating natural-language (`0x02`/`0x04`/`0x06`/`0x07`/`0x08`/`0x09`) postings are populated.
pub const NATURAL_READY_TAG: u8 = 0x03;
/// Per-field natural postings tag for multi-field indexes (`field_ord || term || 0x00 || pk`).
pub const FIELD_POSTINGS_TAG: u8 = 0x04;
/// Per-field corpus entry tag for multi-field indexes (`field_ord`).
pub const FIELD_CORPUS_TAG: u8 = 0x05;
/// Folded unstemmed postings tag for 1-field fuzzy/prefix queries (`folded || 0x00 || pk`).
pub const FOLDED_POSTINGS_TAG: u8 = 0x06;
/// Per-field folded unstemmed postings tag for multi-field fuzzy/prefix (`ord || folded || 0x00 || pk`).
pub const FIELD_FOLDED_POSTINGS_TAG: u8 = 0x07;
/// Folded character-trigram postings tag for 1-field substring/wildcard queries (`tri || 0x00 || pk`).
pub const TRIGRAM_POSTINGS_TAG: u8 = 0x08;
/// Per-field folded character-trigram postings tag for multi-field substring/wildcard (`ord || tri || 0x00 || pk`).
pub const FIELD_TRIGRAM_POSTINGS_TAG: u8 = 0x09;
/// Marker key indicating that character-trigram (`0x08`/`0x09`) postings are populated.
pub const TRIGRAM_READY_TAG: u8 = 0x0a;

/// Version of the encoding of a posting.
const POSTINGS_FORMAT: u8 = 1;
/// Version of the encoding of a corpus.
const CORPUS_FORMAT: u8 = 1;

/// A term of a text, and the place it holds among the terms of that text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    /// The term.
    pub term: String,
    /// The place of the term, counting from zero.
    pub position: u32,
}

/// A text, analyzed into its distinct terms and their positions.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Analyzed {
    /// How many terms the text holds, counting repetitions.
    pub length: u32,
    /// The distinct terms, in the order in which they first appear, each
    /// with the ascending positions at which it appears.
    pub terms: Vec<(String, Vec<u32>)>,
}

impl Analyzed {
    /// The term called `term`, if the text holds it.
    pub fn term(&self, term: &str) -> Option<&[u32]> {
        self.terms
            .iter()
            .find(|(candidate, _)| candidate == term)
            .map(|(_, positions)| positions.as_slice())
    }
}

/// Turn `text` into its exact lowercased Unicode alphanumeric terms.
///
/// Kept intact for exact matching and backward compatibility with `0x01` postings.
pub fn tokenize(text: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut overflow = false;
    let mut position = 0u32;
    for character in text.chars() {
        if character.is_alphanumeric() {
            if overflow {
                continue;
            }
            for lower in character.to_lowercase() {
                if current.len() + lower.len_utf8() > MAX_TOKEN_BYTES {
                    overflow = true;
                    current.clear();
                    break;
                }
                current.push(lower);
            }
        } else {
            if !current.is_empty() {
                tokens.push(Token {
                    term: std::mem::take(&mut current),
                    position,
                });
                position = position.saturating_add(1);
                if tokens.len() >= MAX_TOKENS_PER_VALUE {
                    return tokens;
                }
            }
            overflow = false;
        }
    }
    if !current.is_empty() && tokens.len() < MAX_TOKENS_PER_VALUE {
        tokens.push(Token {
            term: current,
            position,
        });
    }
    tokens
}

/// Turn `text` into natural-language tokens (lowercased, diacritic-folded,
/// and English Porter2-stemmed) while preserving exact word positions (`0, 1, 2...`).
pub fn tokenize_natural(text: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut raw = String::new();
    let mut overflow = false;
    let mut position = 0u32;

    let push_word = |raw: &mut String, position: &mut u32, tokens: &mut Vec<Token>| {
        if raw.is_empty() {
            return;
        }
        let word = std::mem::take(raw);
        let term = normalize_natural(&word);
        if !term.is_empty() && term.len() <= MAX_TOKEN_BYTES && !term.contains('\0') {
            tokens.push(Token {
                term,
                position: *position,
            });
            *position = position.saturating_add(1);
        }
    };

    for character in text.chars() {
        if character.is_alphanumeric()
            || (!raw.is_empty() && text_analysis::is_combining_diacritic(character))
        {
            if overflow {
                continue;
            }
            if raw.len() + character.len_utf8() > MAX_TOKEN_BYTES {
                overflow = true;
                raw.clear();
                continue;
            }
            raw.push(character);
        } else {
            push_word(&mut raw, &mut position, &mut tokens);
            if tokens.len() >= MAX_TOKENS_PER_VALUE {
                return tokens;
            }
            overflow = false;
        }
    }
    if tokens.len() < MAX_TOKENS_PER_VALUE {
        push_word(&mut raw, &mut position, &mut tokens);
    }
    tokens
}

fn build_analyzed(tokens: Vec<Token>) -> Analyzed {
    let mut analyzed = Analyzed::default();
    let mut seen: HashMap<String, usize> = HashMap::new();
    for token in tokens {
        analyzed.length = analyzed.length.saturating_add(1);
        match seen.get(&token.term) {
            Some(&index) => analyzed.terms[index].1.push(token.position),
            None => {
                seen.insert(token.term.clone(), analyzed.terms.len());
                analyzed.terms.push((token.term, vec![token.position]));
            }
        }
    }
    analyzed
}

/// Analyze `text` into its distinct exact terms, their positions, and its length.
pub fn analyze(text: &str) -> Analyzed {
    build_analyzed(tokenize(text))
}

/// Analyze `text` into its distinct natural (folded + stemmed) terms, preserving
/// exact word positions and total length.
pub fn analyze_natural(text: &str) -> Analyzed {
    build_analyzed(tokenize_natural(text))
}

/// The terms of a query, without repetitions, in the order in which they
/// first appear (exact mode).
pub fn query_terms(query: &str) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut terms = Vec::new();
    for token in tokenize(query) {
        if seen.insert(token.term.clone()) {
            terms.push(token.term);
        }
    }
    terms
}

// ------------------------------------------------------------------ Rich query AST & parser

/// A parsed full-text search query tree.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryNode {
    /// A single search term (carries both raw folded and natural stemmed forms).
    Term {
        raw: String,
        natural: String,
        boost: f64,
    },
    /// An ordered/proximity phrase over stemmed terms (`"a b"` or `"a b"~N`).
    Phrase {
        terms: Vec<String>,
        slop: u32,
        boost: f64,
    },
    /// Typo-tolerant Damerau-Levenshtein match over folded terms (`term~` / `term~1` / `term~2`).
    Fuzzy {
        term: String,
        max_distance: usize,
        boost: f64,
    },
    /// Prefix wildcard match over folded terms (`term*`).
    Prefix { prefix: String, boost: f64 },
    /// Arbitrary `*` (0+ chars) and `?` (1 char) glob wildcard over folded terms.
    Wildcard { pattern: String, boost: f64 },
    /// Tiered partial match (`exact/stem > prefix >= 2 chars > infix substring >= 3 chars`).
    Partial {
        raw: String,
        natural: String,
        boost: f64,
    },
    /// Logical conjunction (all clauses must match).
    And(Vec<QueryNode>),
    /// Logical disjunction (at least one clause must match).
    Or(Vec<QueryNode>),
    /// Disjunction with an explicit `minimum_should_match` threshold (`1..=clauses.len()`).
    Should {
        clauses: Vec<QueryNode>,
        min_should_match: usize,
    },
    /// Logical negation (`-term` or `NOT term`).
    Not(Box<QueryNode>),
}

impl QueryNode {
    /// Scale the boost of every positive leaf under this node by `factor`.
    pub fn scaled(&self, factor: f64) -> QueryNode {
        match self {
            QueryNode::Term {
                raw,
                natural,
                boost,
            } => QueryNode::Term {
                raw: raw.clone(),
                natural: natural.clone(),
                boost: boost * factor,
            },
            QueryNode::Phrase { terms, slop, boost } => QueryNode::Phrase {
                terms: terms.clone(),
                slop: *slop,
                boost: boost * factor,
            },
            QueryNode::Fuzzy {
                term,
                max_distance,
                boost,
            } => QueryNode::Fuzzy {
                term: term.clone(),
                max_distance: *max_distance,
                boost: boost * factor,
            },
            QueryNode::Prefix { prefix, boost } => QueryNode::Prefix {
                prefix: prefix.clone(),
                boost: boost * factor,
            },
            QueryNode::Wildcard { pattern, boost } => QueryNode::Wildcard {
                pattern: pattern.clone(),
                boost: boost * factor,
            },
            QueryNode::Partial {
                raw,
                natural,
                boost,
            } => QueryNode::Partial {
                raw: raw.clone(),
                natural: natural.clone(),
                boost: boost * factor,
            },
            QueryNode::And(items) => {
                QueryNode::And(items.iter().map(|i| i.scaled(factor)).collect())
            }
            QueryNode::Or(items) => QueryNode::Or(items.iter().map(|i| i.scaled(factor)).collect()),
            QueryNode::Should {
                clauses,
                min_should_match,
            } => QueryNode::Should {
                clauses: clauses.iter().map(|i| i.scaled(factor)).collect(),
                min_should_match: *min_should_match,
            },
            QueryNode::Not(inner) => QueryNode::Not(inner.clone()),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum QTok {
    LParen,
    RParen,
    And,
    Or,
    Not,
    Minus,
    Leaf(QueryNode),
}

fn query_err(message: impl Into<String>) -> SpydError {
    QueryError::TypeError(message.into()).into()
}

/// Fold a glob pattern (`*` and `?` preserved, literal runs NFKC/case/diacritic-folded),
/// collapsing repeated `*` wildcards.
pub fn fold_wildcard_pattern(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut lit = String::new();
    let flush = |lit: &mut String, out: &mut String| {
        if !lit.is_empty() {
            out.push_str(&normalize_folded(lit));
            lit.clear();
        }
    };
    for ch in raw.chars() {
        if ch == '*' || ch == '?' {
            flush(&mut lit, &mut out);
            if ch == '*' && out.ends_with('*') {
                continue;
            }
            out.push(ch);
        } else if ch.is_alphanumeric() {
            lit.push(ch);
        }
    }
    flush(&mut lit, &mut out);
    out
}

fn wildcard_matches_chars(p: &[char], c: &[char]) -> bool {
    let (mut pi, mut ci) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ci = 0usize;
    while ci < c.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == c[ci]) {
            pi += 1;
            ci += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_ci = ci;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ci += 1;
            ci = star_ci;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Whether `candidate` matches `pattern` (`*` matches 0+ chars, `?` matches 1 char).
pub fn wildcard_matches(pattern: &str, candidate: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let c: Vec<char> = candidate.chars().collect();
    wildcard_matches_chars(&p, &c)
}

/// Return folded-character `(char_start, char_end)` spans inside `candidate` that match
/// the non-wildcard core of `pattern` (`*engine` -> suffix span, `*base*` -> infix span,
/// `r?st` -> whole token span). Returns empty when `candidate` does not match `pattern`.
pub fn wildcard_match_spans(pattern: &str, candidate: &str) -> Vec<(usize, usize)> {
    let c: Vec<char> = candidate.chars().collect();
    let p_all: Vec<char> = pattern.chars().collect();
    if !wildcard_matches_chars(&p_all, &c) {
        return Vec::new();
    }
    let leading_star = pattern.starts_with('*');
    let trailing_star = pattern.ends_with('*');
    let core = pattern.trim_matches('*');
    if core.is_empty() {
        return Vec::new();
    }
    let p: Vec<char> = core.chars().collect();
    if !leading_star && !trailing_star {
        return if c.is_empty() {
            Vec::new()
        } else {
            vec![(0, c.len())]
        };
    }
    if !leading_star && trailing_star {
        for end in 1..=c.len() {
            if wildcard_matches_chars(&p, &c[0..end]) {
                return vec![(0, end)];
            }
        }
        return Vec::new();
    }
    if leading_star && !trailing_star {
        for start in (0..c.len()).rev() {
            if wildcard_matches_chars(&p, &c[start..c.len()]) {
                return vec![(start, c.len())];
            }
        }
        return Vec::new();
    }
    let mut spans = Vec::new();
    for start in 0..c.len() {
        for end in (start + 1)..=c.len() {
            if wildcard_matches_chars(&p, &c[start..end]) {
                spans.push((start, end));
                break;
            }
        }
    }
    spans
}

/// Distinct 3-character trigrams of a folded token (empty if fewer than 3 chars).
pub fn trigrams_of(folded_term: &str) -> Vec<String> {
    let chars: Vec<char> = folded_term.chars().collect();
    if chars.len() < 3 {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(chars.len() - 2);
    let mut seen = HashSet::with_capacity(chars.len() - 2);
    for win in chars.windows(3) {
        let tri: String = win.iter().collect();
        if seen.insert(tri.clone()) {
            out.push(tri);
        }
    }
    out
}

/// Distinct 3-character trigrams extracted from literal runs of `pattern`.
pub fn wildcard_literal_trigrams(pattern: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for seg in pattern.split(['*', '?']) {
        for tri in trigrams_of(seg) {
            if seen.insert(tri.clone()) {
                out.push(tri);
            }
        }
    }
    out
}

fn parse_boost(bytes: &[u8], pos: &mut usize) -> SpydResult<f64> {
    if *pos >= bytes.len() || bytes[*pos] != b'^' {
        return Ok(1.0);
    }
    *pos += 1;
    let start = *pos;
    while *pos < bytes.len() && (bytes[*pos].is_ascii_digit() || bytes[*pos] == b'.') {
        *pos += 1;
    }
    if *pos == start {
        return Err(query_err("expected a positive number after `^` boost"));
    }
    let slice =
        std::str::from_utf8(&bytes[start..*pos]).map_err(|_| query_err("invalid boost weight"))?;
    let val: f64 = slice
        .parse()
        .map_err(|_| query_err(format!("invalid boost `{slice}`")))?;
    if !val.is_finite() || val <= 0.0 || val > 1000.0 {
        return Err(query_err(format!(
            "boost `{slice}` must be finite and in (0, 1000]"
        )));
    }
    Ok(val)
}

fn parse_uint_suffix(bytes: &[u8], pos: &mut usize) -> SpydResult<Option<u32>> {
    let start = *pos;
    while *pos < bytes.len() && bytes[*pos].is_ascii_digit() {
        *pos += 1;
    }
    if *pos == start {
        return Ok(None);
    }
    let slice = std::str::from_utf8(&bytes[start..*pos])
        .map_err(|_| query_err("invalid numeric modifier"))?;
    let val: u32 = slice
        .parse()
        .map_err(|_| query_err(format!("modifier number `{slice}` is out of range")))?;
    Ok(Some(val))
}

fn lex_fulltext_query(input: &str) -> SpydResult<Vec<QTok>> {
    let bytes = input.as_bytes();
    let mut pos = 0usize;
    let mut out = Vec::new();
    let mut clauses = 0usize;

    let bump_clause = |clauses: &mut usize| -> SpydResult<()> {
        *clauses += 1;
        if *clauses > MAX_QUERY_CLAUSES {
            return Err(query_err(format!(
                "full-text query has more than {MAX_QUERY_CLAUSES} clauses"
            )));
        }
        Ok(())
    };

    while pos < bytes.len() {
        // Skip whitespace
        let ch = input[pos..].chars().next().expect("pos < len");
        if ch.is_whitespace() {
            pos += ch.len_utf8();
            continue;
        }
        match ch {
            '(' => {
                out.push(QTok::LParen);
                pos += 1;
            }
            ')' => {
                out.push(QTok::RParen);
                pos += 1;
            }
            '-' => {
                // Unary negation only when starting or preceded by whitespace or `(`.
                let at_clause_start = pos == 0
                    || input[..pos]
                        .chars()
                        .next_back()
                        .is_some_and(|prev| prev.is_whitespace() || prev == '(');
                pos += 1;
                if at_clause_start {
                    out.push(QTok::Minus);
                }
            }
            '"' => {
                pos += 1;
                let mut inner = String::new();
                let mut closed = false;
                while pos < bytes.len() {
                    let c = input[pos..].chars().next().expect("pos < len");
                    pos += c.len_utf8();
                    if c == '\\' && pos < bytes.len() {
                        let escaped = input[pos..].chars().next().expect("pos < len");
                        pos += escaped.len_utf8();
                        inner.push(escaped);
                    } else if c == '"' {
                        closed = true;
                        break;
                    } else {
                        inner.push(c);
                    }
                }
                if !closed {
                    return Err(query_err("unterminated quoted phrase in full-text query"));
                }
                let mut slop = 0u32;
                let mut boost = 1.0f64;
                // Accept optional `~N` and `^boost` in either order right after `"..."`
                for _ in 0..2 {
                    if pos < bytes.len() && bytes[pos] == b'~' {
                        pos += 1;
                        if let Some(n) = parse_uint_suffix(bytes, &mut pos)? {
                            if n > MAX_PHRASE_SLOP {
                                return Err(query_err(format!(
                                    "phrase slop {n} exceeds maximum {MAX_PHRASE_SLOP}"
                                )));
                            }
                            slop = n;
                        } else {
                            slop = 1;
                        }
                    } else if pos < bytes.len() && bytes[pos] == b'^' {
                        boost = parse_boost(bytes, &mut pos)?;
                    } else {
                        break;
                    }
                }
                let tokens = tokenize_natural(&inner);
                if tokens.is_empty() {
                    continue;
                }
                if tokens.len() > MAX_PHRASE_TERMS {
                    return Err(query_err(format!(
                        "phrase has {} terms, exceeding maximum {MAX_PHRASE_TERMS}",
                        tokens.len()
                    )));
                }
                bump_clause(&mut clauses)?;
                if tokens.len() == 1 && slop == 0 {
                    let raw = tokens[0].term.clone();
                    out.push(QTok::Leaf(QueryNode::Term {
                        raw: raw.clone(),
                        natural: raw,
                        boost,
                    }));
                } else {
                    out.push(QTok::Leaf(QueryNode::Phrase {
                        terms: tokens.into_iter().map(|t| t.term).collect(),
                        slop,
                        boost,
                    }));
                }
            }
            _ => {
                // Consume a word or glob token (`*` and `?` supported anywhere) until
                // whitespace, `(`, `)`, `"`, or `~`/`^` modifiers.
                let start = pos;
                let mut word = String::new();
                while pos < bytes.len() {
                    let c = input[pos..].chars().next().expect("pos < len");
                    if c.is_alphanumeric() || c == '*' || c == '?' {
                        word.push(c);
                        pos += c.len_utf8();
                    } else {
                        break;
                    }
                }
                if word.is_empty() {
                    // Skip isolated punctuation characters (like `,`, `.`, `!`, `-`).
                    pos = start + ch.len_utf8();
                    continue;
                }
                let raw_word = &input[start..pos];
                let has_glob = raw_word.contains('*') || raw_word.contains('?');

                // Boolean keywords only when written in uppercase without modifiers (`~`, `^`, `*`, `?`).
                let has_modifier =
                    has_glob || (pos < bytes.len() && matches!(bytes[pos], b'~' | b'^'));
                if !has_modifier {
                    match raw_word {
                        "AND" => {
                            out.push(QTok::And);
                            continue;
                        }
                        "OR" => {
                            out.push(QTok::Or);
                            continue;
                        }
                        "NOT" => {
                            out.push(QTok::Not);
                            continue;
                        }
                        _ => {}
                    }
                }

                // Trailing modifiers `~[N]`, `^boost` (and optional trailing `*` if after `^`? No, `*` is already in word).
                let mut fuzzy_dist: Option<usize> = None;
                let mut boost = 1.0f64;
                for _ in 0..2 {
                    if pos < bytes.len() && bytes[pos] == b'~' {
                        pos += 1;
                        let explicit = parse_uint_suffix(bytes, &mut pos)?;
                        let dist = match explicit {
                            Some(n) => {
                                let d = n as usize;
                                if d > MAX_FUZZY_DISTANCE {
                                    return Err(query_err(format!(
                                        "fuzzy edit distance {d} exceeds maximum {MAX_FUZZY_DISTANCE}"
                                    )));
                                }
                                d
                            }
                            None => auto_fuzziness(normalize_folded(&word).chars().count()),
                        };
                        fuzzy_dist = Some(dist);
                    } else if pos < bytes.len() && bytes[pos] == b'^' {
                        boost = parse_boost(bytes, &mut pos)?;
                    } else {
                        break;
                    }
                }

                if !raw_word.chars().any(char::is_alphanumeric) {
                    continue;
                }

                if has_glob {
                    let pattern = fold_wildcard_pattern(raw_word);
                    if pattern.len() > MAX_TOKEN_BYTES
                        || !pattern.chars().any(|c| c != '*' && c != '?')
                    {
                        continue;
                    }
                    bump_clause(&mut clauses)?;
                    if let Some(prefix) = pattern.strip_suffix('*')
                        && !prefix.contains('*')
                        && !prefix.contains('?')
                        && !prefix.is_empty()
                    {
                        out.push(QTok::Leaf(QueryNode::Prefix {
                            prefix: prefix.to_owned(),
                            boost,
                        }));
                    } else {
                        out.push(QTok::Leaf(QueryNode::Wildcard { pattern, boost }));
                    }
                    continue;
                }

                let folded = normalize_folded(&word);
                if folded.is_empty() || word.len() > MAX_TOKEN_BYTES {
                    continue;
                }
                if folded.len() > MAX_TOKEN_BYTES {
                    continue;
                }
                bump_clause(&mut clauses)?;
                if let Some(max_distance) = fuzzy_dist {
                    if max_distance == 0 {
                        let natural = normalize_natural(&word);
                        if natural.is_empty() || natural.len() > MAX_TOKEN_BYTES {
                            continue;
                        }
                        out.push(QTok::Leaf(QueryNode::Term {
                            raw: folded,
                            natural,
                            boost,
                        }));
                    } else {
                        out.push(QTok::Leaf(QueryNode::Fuzzy {
                            term: folded,
                            max_distance,
                            boost,
                        }));
                    }
                } else {
                    let natural = normalize_natural(&word);
                    if natural.is_empty() || natural.len() > MAX_TOKEN_BYTES {
                        continue;
                    }
                    out.push(QTok::Leaf(QueryNode::Term {
                        raw: folded,
                        natural,
                        boost,
                    }));
                }
            }
        }
    }

    Ok(out)
}

struct QueryParser {
    tokens: Vec<QTok>,
    pos: usize,
    depth: usize,
}

impl QueryParser {
    fn peek(&self) -> Option<&QTok> {
        self.tokens.get(self.pos)
    }

    fn parse_or(&mut self) -> SpydResult<Option<QueryNode>> {
        let Some(first) = self.parse_and()? else {
            return Ok(None);
        };
        let mut branches = vec![first];
        while matches!(self.peek(), Some(QTok::Or)) {
            self.pos += 1;
            let next = self
                .parse_and()?
                .ok_or_else(|| query_err("expected a search term after `OR`"))?;
            branches.push(next);
        }
        Ok(Some(if branches.len() == 1 {
            branches.pop().expect("len == 1")
        } else {
            QueryNode::Or(branches)
        }))
    }

    fn parse_and(&mut self) -> SpydResult<Option<QueryNode>> {
        let mut items = Vec::new();
        while let Some(tok) = self.peek() {
            if matches!(tok, QTok::RParen | QTok::Or) {
                break;
            }
            if matches!(tok, QTok::And) {
                if items.is_empty() {
                    return Err(query_err("`AND` must follow a search term"));
                }
                self.pos += 1;
                let rhs = self
                    .parse_unary()?
                    .ok_or_else(|| query_err("expected a search term after `AND`"))?;
                items.push(rhs);
                continue;
            }
            if let Some(node) = self.parse_unary()? {
                items.push(node);
            } else {
                break;
            }
        }
        if items.is_empty() {
            return Ok(None);
        }
        Ok(Some(if items.len() == 1 {
            items.pop().expect("len == 1")
        } else {
            QueryNode::And(items)
        }))
    }

    fn parse_unary(&mut self) -> SpydResult<Option<QueryNode>> {
        if matches!(self.peek(), Some(QTok::Not | QTok::Minus)) {
            self.pos += 1;
            let inner = self
                .parse_unary()?
                .ok_or_else(|| query_err("expected a search term after negation"))?;
            return Ok(Some(QueryNode::Not(Box::new(inner))));
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> SpydResult<Option<QueryNode>> {
        match self.peek().cloned() {
            Some(QTok::Leaf(node)) => {
                self.pos += 1;
                Ok(Some(node))
            }
            Some(QTok::LParen) => {
                self.pos += 1;
                self.depth += 1;
                if self.depth > MAX_QUERY_DEPTH {
                    return Err(query_err(format!(
                        "full-text query parentheses exceed depth limit {MAX_QUERY_DEPTH}"
                    )));
                }
                let inner = self
                    .parse_or()?
                    .ok_or_else(|| query_err("empty `()` group in full-text query"))?;
                if !matches!(self.peek(), Some(QTok::RParen)) {
                    return Err(query_err("missing closing `)` in full-text query"));
                }
                self.pos += 1;
                self.depth -= 1;
                Ok(Some(inner))
            }
            Some(QTok::RParen) => Err(query_err("unexpected `)` in full-text query")),
            Some(QTok::And) => Err(query_err("unexpected `AND` in full-text query")),
            Some(QTok::Or) => Err(query_err("unexpected `OR` in full-text query")),
            Some(QTok::Not | QTok::Minus) => unreachable!("handled in parse_unary"),
            None => Ok(None),
        }
    }
}

/// Parse an Elasticsearch-style full-text query string into a normalized [`QueryNode`].
///
/// Returns `Ok(None)` when the string contains no searchable terms (e.g. empty or punctuation).
pub fn parse_query(input: &str) -> SpydResult<Option<QueryNode>> {
    let tokens = lex_fulltext_query(input)?;
    if tokens.is_empty() {
        return Ok(None);
    }
    let mut parser = QueryParser {
        tokens,
        pos: 0,
        depth: 0,
    };
    let node = parser.parse_or()?;
    if parser.pos != parser.tokens.len() {
        return Err(query_err("unexpected trailing token in full-text query"));
    }
    Ok(node)
}

/// Parse `input` and, if `min_should_match` is given, convert top-level positive
/// conjuncts into a `Should` node with that `minimum_should_match` threshold,
/// while preserving any `-negated` exclusions as mandatory conjunctions.
pub fn parse_query_with_min_match(
    input: &str,
    min_should_match: Option<usize>,
) -> SpydResult<Option<QueryNode>> {
    let Some(parsed) = parse_query(input)? else {
        return Ok(None);
    };
    let Some(min_match) = min_should_match else {
        return Ok(Some(parsed));
    };
    if min_match == 0 {
        return Err(query_err("`min_should_match` must be at least 1"));
    }
    Ok(Some(apply_min_should_match(parsed, min_match)))
}

/// Convert plain unquoted `Term` leaves into `Partial` leaves while keeping phrases,
/// fuzzy terms, and explicit wildcards/prefixes intact.
pub fn to_partial_node(node: QueryNode) -> QueryNode {
    match node {
        QueryNode::Term {
            raw,
            natural,
            boost,
        } => QueryNode::Partial {
            raw,
            natural,
            boost,
        },
        QueryNode::And(items) => QueryNode::And(items.into_iter().map(to_partial_node).collect()),
        QueryNode::Or(items) => QueryNode::Or(items.into_iter().map(to_partial_node).collect()),
        QueryNode::Should {
            clauses,
            min_should_match,
        } => QueryNode::Should {
            clauses: clauses.into_iter().map(to_partial_node).collect(),
            min_should_match,
        },
        QueryNode::Not(inner) => QueryNode::Not(Box::new(to_partial_node(*inner))),
        other => other,
    }
}

/// Parse a full-text query using partial/substring matching for unquoted terms.
pub fn parse_partial_query(input: &str) -> SpydResult<Option<QueryNode>> {
    Ok(parse_query(input)?.map(to_partial_node))
}

/// Parse a partial full-text query with optional top-level `min_should_match`.
pub fn parse_partial_query_with_min_match(
    input: &str,
    min_should_match: Option<usize>,
) -> SpydResult<Option<QueryNode>> {
    Ok(parse_query_with_min_match(input, min_should_match)?.map(to_partial_node))
}

fn apply_min_should_match(node: QueryNode, min_match: usize) -> QueryNode {
    let items = match node {
        QueryNode::And(items) => items,
        QueryNode::Not(_) => return node,
        other => vec![other],
    };
    let mut positives = Vec::new();
    let mut negatives = Vec::new();
    for item in items {
        if matches!(item, QueryNode::Not(_)) {
            negatives.push(item);
        } else {
            positives.push(item);
        }
    }
    if positives.is_empty() {
        return if negatives.len() == 1 {
            negatives.pop().expect("len == 1")
        } else {
            QueryNode::And(negatives)
        };
    }
    let threshold = min_match.min(positives.len()).max(1);
    let positive_node = if positives.len() == 1 {
        positives.pop().expect("len == 1")
    } else {
        QueryNode::Should {
            clauses: positives,
            min_should_match: threshold,
        }
    };
    if negatives.is_empty() {
        positive_node
    } else {
        let mut combined = Vec::with_capacity(1 + negatives.len());
        combined.push(positive_node);
        combined.extend(negatives);
        QueryNode::And(combined)
    }
}

// ------------------------------------------------------------------ Phrase & proximity matching

/// Count distinct phrase matches across sorted term position slices and collect
/// all starting match positions (and every participating word position).
pub fn phrase_matched_positions(positions: &[&[u32]], slop: u32) -> (u32, HashSet<u32>) {
    let k = positions.len();
    if k == 0 || positions.iter().any(|slice| slice.is_empty()) {
        return (0, HashSet::new());
    }
    if k == 1 {
        let set: HashSet<u32> = positions[0].iter().copied().collect();
        return (positions[0].len() as u32, set);
    }

    let mut count = 0u32;
    let mut marked = HashSet::new();

    if slop == 0 {
        // Exact consecutive alignment: anchor[i] = p + i.
        for &start in positions[0] {
            let mut matched = true;
            for (offset, slice) in positions.iter().enumerate().skip(1) {
                if slice.binary_search(&(start + offset as u32)).is_err() {
                    matched = false;
                    break;
                }
            }
            if matched {
                count = count.saturating_add(1);
                for offset in 0..k {
                    marked.insert(start + offset as u32);
                }
            }
        }
        return (count, marked);
    }

    // Proximity matching with bounded slop (`slop > 0`).
    // Anchor on the rarest term to minimize candidate windows cleanly.
    let anchor_idx = positions
        .iter()
        .enumerate()
        .min_by_key(|(_, slice)| slice.len())
        .map(|(i, _)| i)
        .unwrap_or(0);
    let max_span = (k as u32 - 1).saturating_add(slop);
    let mut chosen = vec![0u32; k];
    let mut visited_anchors = 0usize;

    for &anchor_pos in positions[anchor_idx] {
        visited_anchors += 1;
        if visited_anchors > MAX_POSTINGS_PER_QUERY {
            break;
        }
        let win_lo = anchor_pos.saturating_sub(max_span);
        let win_hi = anchor_pos.saturating_add(max_span);
        let mut best: Option<Vec<u32>> = None;

        chosen[anchor_idx] = anchor_pos;
        if find_phrase_assignment(
            positions,
            0,
            anchor_idx,
            win_lo,
            win_hi,
            slop,
            &mut chosen,
            &mut best,
        ) && let Some(matched_vec) = best
        {
            count = count.saturating_add(1);
            marked.extend(matched_vec);
        }
    }

    (count, marked)
}

#[allow(clippy::too_many_arguments)]
fn find_phrase_assignment(
    positions: &[&[u32]],
    depth: usize,
    anchor_idx: usize,
    win_lo: u32,
    win_hi: u32,
    slop: u32,
    chosen: &mut Vec<u32>,
    best: &mut Option<Vec<u32>>,
) -> bool {
    if depth == positions.len() {
        let min_p = *chosen.iter().min().unwrap_or(&0);
        let max_p = *chosen.iter().max().unwrap_or(&0);
        let span_gap = (max_p - min_p + 1).saturating_sub(chosen.len() as u32);
        if span_gap > slop {
            return false;
        }
        let mut inversions = 0u32;
        for i in 0..chosen.len() {
            for j in (i + 1)..chosen.len() {
                if chosen[i] > chosen[j] {
                    inversions = inversions.saturating_add(1);
                }
            }
        }
        // Each adjacent swap takes 2 edit moves (matching Lucene's phrase slop model).
        let used = span_gap.saturating_add(inversions.saturating_mul(2));
        if used <= slop {
            *best = Some(chosen.clone());
            return true;
        }
        return false;
    }

    if depth == anchor_idx {
        return find_phrase_assignment(
            positions,
            depth + 1,
            anchor_idx,
            win_lo,
            win_hi,
            slop,
            chosen,
            best,
        );
    }

    let slice = positions[depth];
    let lo_idx = slice.partition_point(|&p| p < win_lo);
    let hi_idx = slice.partition_point(|&p| p <= win_hi);
    // Bound branching inside extremely dense windows.
    for &p in slice[lo_idx..hi_idx].iter().take(64) {
        if chosen[..depth].contains(&p) || (depth < anchor_idx && p == chosen[anchor_idx]) {
            continue;
        }
        chosen[depth] = p;
        if find_phrase_assignment(
            positions,
            depth + 1,
            anchor_idx,
            win_lo,
            win_hi,
            slop,
            chosen,
            best,
        ) {
            return true;
        }
    }
    false
}

/// Number of times `terms` appears inside `positions` within `slop`.
pub fn phrase_occurrences(positions: &[&[u32]], slop: u32) -> u32 {
    phrase_matched_positions(positions, slop).0
}

// ------------------------------------------------------------------ Row-level / unindexed evaluation

/// A document analyzed for both natural matching and folded prefix/fuzzy matching.
#[derive(Debug, Clone, Default)]
pub struct RichAnalyzed {
    pub length: u32,
    /// Map of natural (folded + stemmed) term -> sorted positions.
    pub natural_positions: HashMap<String, Vec<u32>>,
    /// Map of diacritic-folded term (unstemmed) -> term frequency in document.
    pub folded_counts: HashMap<String, u32>,
}

/// Analyze `text` into both natural-stemmed positional entries and folded vocabulary
/// counts in a single pass.
pub fn analyze_rich(text: &str) -> RichAnalyzed {
    let mut out = RichAnalyzed::default();
    let mut raw = String::new();
    let mut overflow = false;
    let mut position = 0u32;

    let push_word = |raw: &mut String, position: &mut u32, out: &mut RichAnalyzed| {
        if raw.is_empty() {
            return;
        }
        let word = std::mem::take(raw);
        let folded = normalize_folded(&word);
        let natural = text_analysis::stem_english(&folded);
        if !natural.is_empty() && natural.len() <= MAX_TOKEN_BYTES && !natural.contains('\0') {
            out.natural_positions
                .entry(natural)
                .or_default()
                .push(*position);
            if !folded.is_empty() && folded.len() <= MAX_TOKEN_BYTES && !folded.contains('\0') {
                *out.folded_counts.entry(folded).or_insert(0) += 1;
            }
            out.length = out.length.saturating_add(1);
            *position = position.saturating_add(1);
        }
    };

    for character in text.chars() {
        if character.is_alphanumeric()
            || (!raw.is_empty() && text_analysis::is_combining_diacritic(character))
        {
            if overflow {
                continue;
            }
            if raw.len() + character.len_utf8() > MAX_TOKEN_BYTES {
                overflow = true;
                raw.clear();
                continue;
            }
            raw.push(character);
        } else {
            push_word(&mut raw, &mut position, &mut out);
            if out.length as usize >= MAX_TOKENS_PER_VALUE {
                return out;
            }
            overflow = false;
        }
    }
    if (out.length as usize) < MAX_TOKENS_PER_VALUE {
        push_word(&mut raw, &mut position, &mut out);
    }
    out
}

/// Evaluate whether `analyzed` satisfies `node`, returning `(matched, weighted_tf_score)`.
pub fn eval_rich_analyzed(analyzed: &RichAnalyzed, node: &QueryNode) -> (bool, f64) {
    match node {
        QueryNode::Term { natural, boost, .. } => {
            if let Some(pos) = analyzed.natural_positions.get(natural) {
                let tf = pos.len() as f64;
                let sat = tf * (BM25_K1 + 1.0)
                    / (tf
                        + BM25_K1
                            * (1.0 - BM25_B + BM25_B * (analyzed.length.max(1) as f64 / 12.0)));
                (true, sat * boost)
            } else {
                (false, 0.0)
            }
        }
        QueryNode::Phrase { terms, slop, boost } => {
            let mut slices: Vec<&[u32]> = Vec::with_capacity(terms.len());
            for term in terms {
                let Some(pos) = analyzed.natural_positions.get(term) else {
                    return (false, 0.0);
                };
                slices.push(pos.as_slice());
            }
            let freq = phrase_occurrences(&slices, *slop);
            if freq == 0 {
                (false, 0.0)
            } else {
                let tf = f64::from(freq);
                let sat = tf * (BM25_K1 + 1.0)
                    / (tf
                        + BM25_K1
                            * (1.0 - BM25_B + BM25_B * (analyzed.length.max(1) as f64 / 12.0)));
                (true, sat * boost * 1.5)
            }
        }
        QueryNode::Prefix { prefix, boost } => {
            let mut tf_sum = 0u32;
            for (cand, &freq) in &analyzed.folded_counts {
                if cand.starts_with(prefix.as_str()) {
                    tf_sum = tf_sum.saturating_add(freq);
                }
            }
            if tf_sum == 0 {
                (false, 0.0)
            } else {
                let tf = f64::from(tf_sum);
                let sat = tf * (BM25_K1 + 1.0) / (tf + BM25_K1);
                (true, sat * boost)
            }
        }
        QueryNode::Fuzzy {
            term,
            max_distance,
            boost,
        } => {
            let mut best_score = 0.0f64;
            let mut matched = false;
            for (cand, &freq) in &analyzed.folded_counts {
                if let Some(dist) = damerau_levenshtein_bounded(cand, term, *max_distance) {
                    matched = true;
                    let sim = 1.0 / (1.0 + dist as f64);
                    let tf = f64::from(freq);
                    let s = sim * tf * (BM25_K1 + 1.0) / (tf + BM25_K1);
                    if s > best_score {
                        best_score = s;
                    }
                }
            }
            (matched, best_score * boost)
        }
        QueryNode::And(items) => {
            let mut total = 0.0f64;
            for item in items {
                let (ok, s) = eval_rich_analyzed(analyzed, item);
                if !ok {
                    return (false, 0.0);
                }
                total += s;
            }
            (true, total)
        }
        QueryNode::Or(items) => {
            let mut any = false;
            let mut total = 0.0f64;
            for item in items {
                let (ok, s) = eval_rich_analyzed(analyzed, item);
                if ok {
                    any = true;
                    total += s;
                }
            }
            (any, total)
        }
        QueryNode::Should {
            clauses,
            min_should_match,
        } => {
            let mut hits = 0usize;
            let mut total = 0.0f64;
            for clause in clauses {
                let (ok, s) = eval_rich_analyzed(analyzed, clause);
                if ok {
                    hits += 1;
                    total += s;
                }
            }
            if hits >= *min_should_match {
                (true, total)
            } else {
                (false, 0.0)
            }
        }
        QueryNode::Not(inner) => {
            let (ok, _) = eval_rich_analyzed(analyzed, inner);
            (!ok, 0.0)
        }
        QueryNode::Wildcard { pattern, boost } => {
            let mut best_tf = 0u32;
            let mut matched = false;
            for (cand, &freq) in &analyzed.folded_counts {
                if wildcard_matches(pattern, cand) {
                    matched = true;
                    best_tf = best_tf.saturating_add(freq);
                }
            }
            if !matched {
                (false, 0.0)
            } else {
                let tf = f64::from(best_tf.max(1));
                let sat = tf * (BM25_K1 + 1.0)
                    / (tf
                        + BM25_K1
                            * (1.0 - BM25_B + BM25_B * (analyzed.length.max(1) as f64 / 12.0)));
                (true, sat * boost * 0.7)
            }
        }
        QueryNode::Partial {
            raw,
            natural,
            boost,
        } => {
            let raw_chars = raw.chars().count();
            let mut best_weight = 0.0f64;
            let mut best_tf = 0.0f64;

            if let Some(pos) = analyzed.natural_positions.get(natural) {
                best_weight = 1.0;
                best_tf = pos.len() as f64;
            } else if let Some(&freq) = analyzed.folded_counts.get(raw) {
                best_weight = 1.0;
                best_tf = f64::from(freq);
            }

            if raw_chars >= 2 {
                let mut prefix_tf = 0u32;
                let mut prefix_ratio = 0.0f64;
                let mut sub_tf = 0u32;
                let mut sub_ratio = 0.0f64;
                for (cand, &freq) in &analyzed.folded_counts {
                    if cand == raw {
                        continue;
                    }
                    let cand_chars = cand.chars().count().max(raw_chars);
                    let ratio = ((raw_chars as f64) / (cand_chars as f64)).powf(0.25);
                    if cand.starts_with(raw.as_str()) {
                        prefix_tf = prefix_tf.saturating_add(freq);
                        if ratio > prefix_ratio {
                            prefix_ratio = ratio;
                        }
                    } else if raw_chars >= 3 && cand.contains(raw.as_str()) {
                        sub_tf = sub_tf.saturating_add(freq);
                        if ratio > sub_ratio {
                            sub_ratio = ratio;
                        }
                    }
                }
                if prefix_tf > 0 {
                    let w = 0.75 * prefix_ratio;
                    if w > best_weight {
                        best_weight = w;
                        best_tf = f64::from(prefix_tf);
                    }
                }
                if sub_tf > 0 {
                    let w = 0.45 * sub_ratio;
                    if w > best_weight {
                        best_weight = w;
                        best_tf = f64::from(sub_tf);
                    }
                }
            }

            if best_weight <= 0.0 {
                (false, 0.0)
            } else {
                let sat = best_tf * (BM25_K1 + 1.0)
                    / (best_tf
                        + BM25_K1
                            * (1.0 - BM25_B + BM25_B * (analyzed.length.max(1) as f64 / 12.0)));
                (true, sat * best_weight * boost)
            }
        }
    }
}

/// Whether `text` satisfies `query` under tiered partial/substring + wildcard matching.
pub fn matches_partial(text: &str, query: &str) -> bool {
    let Ok(Some(parsed)) = parse_partial_query(query) else {
        return false;
    };
    let analyzed = analyze_rich(text);
    eval_rich_analyzed(&analyzed, &parsed).0
}

/// Whether `text` matches `query` (evaluated via the rich query parser, supporting
/// natural stemming, diacritic folding, `"phrases"~slop`, `fuzzy~`, `prefix*`,
/// booleans, and `-exclusions`).
pub fn matches(text: &str, query: &str) -> bool {
    let Ok(Some(parsed)) = parse_query(query) else {
        return false;
    };
    let analyzed = analyze_rich(text);
    eval_rich_analyzed(&analyzed, &parsed).0
}

/// Whether `text` matches `query` requiring at least `min_should_match` positive clauses.
pub fn matches_with_min(text: &str, query: &str, min_should_match: usize) -> SpydResult<bool> {
    let Some(parsed) = parse_query_with_min_match(query, Some(min_should_match))? else {
        return Ok(false);
    };
    let analyzed = analyze_rich(text);
    Ok(eval_rich_analyzed(&analyzed, &parsed).0)
}

/// Whether `text` contains the phrase `phrase` within `slop` tokens (stemmed + folded).
pub fn matches_phrase(text: &str, phrase: &str, slop: u32) -> SpydResult<bool> {
    if slop > MAX_PHRASE_SLOP {
        return Err(query_err(format!(
            "phrase slop {slop} exceeds maximum {MAX_PHRASE_SLOP}"
        )));
    }
    let terms: Vec<String> = tokenize_natural(phrase)
        .into_iter()
        .map(|t| t.term)
        .collect();
    if terms.is_empty() {
        return Ok(false);
    }
    if terms.len() > MAX_PHRASE_TERMS {
        return Err(query_err(format!(
            "phrase has {} terms, exceeding maximum {MAX_PHRASE_TERMS}",
            terms.len()
        )));
    }
    let node = QueryNode::Phrase {
        terms,
        slop,
        boost: 1.0,
    };
    let analyzed = analyze_rich(text);
    Ok(eval_rich_analyzed(&analyzed, &node).0)
}

/// Whether `text` matches `query` under typo-tolerant fuzzy matching (every query
/// word matched within `max_distance`, or `auto_fuzziness` when `None`).
pub fn matches_fuzzy(text: &str, query: &str, max_distance: Option<usize>) -> SpydResult<bool> {
    if let Some(d) = max_distance
        && d > MAX_FUZZY_DISTANCE
    {
        return Err(query_err(format!(
            "fuzzy edit distance {d} exceeds maximum {MAX_FUZZY_DISTANCE}"
        )));
    }
    let node = build_fuzzy_query_node(query, max_distance)?;
    let Some(node) = node else {
        return Ok(false);
    };
    let analyzed = analyze_rich(text);
    Ok(eval_rich_analyzed(&analyzed, &node).0)
}

/// Parse `query` into a [`QueryNode`] whose terms are `Fuzzy` (useful for
/// `fuzzy_match(field, query [, max_dist])` on both row scans and inverted indexes).
pub fn build_fuzzy_query_node(
    query: &str,
    max_distance: Option<usize>,
) -> SpydResult<Option<QueryNode>> {
    if let Some(d) = max_distance
        && d > MAX_FUZZY_DISTANCE
    {
        return Err(query_err(format!(
            "fuzzy edit distance {d} exceeds maximum {MAX_FUZZY_DISTANCE}"
        )));
    }
    let raw_words = tokenize(query);
    let mut clauses = Vec::new();
    let mut seen = HashSet::new();
    for tok in raw_words {
        let folded = normalize_folded(&tok.term);
        if folded.is_empty() || folded.len() > MAX_TOKEN_BYTES || !seen.insert(folded.clone()) {
            continue;
        }
        let d = max_distance.unwrap_or_else(|| auto_fuzziness(folded.chars().count()));
        if d == 0 {
            let natural = normalize_natural(&tok.term);
            clauses.push(QueryNode::Term {
                raw: folded,
                natural,
                boost: 1.0,
            });
        } else {
            clauses.push(QueryNode::Fuzzy {
                term: folded,
                max_distance: d,
                boost: 1.0,
            });
        }
        if clauses.len() > MAX_QUERY_CLAUSES {
            return Err(query_err(format!(
                "fuzzy query has more than {MAX_QUERY_CLAUSES} terms"
            )));
        }
    }
    Ok(match clauses.len() {
        0 => None,
        1 => clauses.pop(),
        _ => Some(QueryNode::And(clauses)),
    })
}

/// Compute a deterministic local relevance score for `text` against `query`.
pub fn score_text_query(text: &str, query: &QueryNode) -> f64 {
    let analyzed = analyze_rich(text);
    eval_rich_analyzed(&analyzed, query).1
}

/// Evaluate a parsed `QueryNode` across multiple `(analyzed, boost)` fields of one
/// document so `AND` / `NOT` / `OR` / `Should` span across fields.
///
/// Returns `Some((total_weighted_score, best_field_index))` if satisfied.
pub fn eval_cross_field_rich(
    fields: &[(&RichAnalyzed, f64)],
    node: &QueryNode,
) -> Option<(f64, usize)> {
    match node {
        QueryNode::And(items) => {
            let mut total = 0.0f64;
            let mut best_idx = 0usize;
            let mut best_field_score = -1.0f64;
            for item in items {
                let (s, idx) = eval_cross_field_rich(fields, item)?;
                total += s;
                if s > best_field_score {
                    best_field_score = s;
                    best_idx = idx;
                }
            }
            Some((total, best_idx))
        }
        QueryNode::Or(items) => {
            let mut any = false;
            let mut total = 0.0f64;
            let mut best_idx = 0usize;
            let mut best_field_score = -1.0f64;
            for item in items {
                if let Some((s, idx)) = eval_cross_field_rich(fields, item) {
                    any = true;
                    total += s;
                    if s > best_field_score {
                        best_field_score = s;
                        best_idx = idx;
                    }
                }
            }
            any.then_some((total, best_idx))
        }
        QueryNode::Should {
            clauses,
            min_should_match,
        } => {
            let mut hits = 0usize;
            let mut total = 0.0f64;
            let mut best_idx = 0usize;
            let mut best_field_score = -1.0f64;
            for clause in clauses {
                if let Some((s, idx)) = eval_cross_field_rich(fields, clause) {
                    hits += 1;
                    total += s;
                    if s > best_field_score {
                        best_field_score = s;
                        best_idx = idx;
                    }
                }
            }
            (hits >= *min_should_match).then_some((total, best_idx))
        }
        QueryNode::Not(inner) => {
            for &(analyzed, _) in fields {
                if eval_rich_analyzed(analyzed, inner).0 {
                    return None;
                }
            }
            Some((0.0, 0))
        }
        leaf => {
            let mut total = 0.0f64;
            let mut best_idx = 0usize;
            let mut best_field_score = -1.0f64;
            let mut any = false;
            for (idx, &(analyzed, field_boost)) in fields.iter().enumerate() {
                let (ok, s) = eval_rich_analyzed(analyzed, leaf);
                if ok {
                    any = true;
                    let weighted = s * field_boost;
                    total += weighted;
                    if weighted > best_field_score {
                        best_field_score = weighted;
                        best_idx = idx;
                    }
                }
            }
            any.then_some((total, best_idx))
        }
    }
}

/// The text of a value, when the value is text.
pub fn text_of(value: &Value) -> Option<&str> {
    match value {
        Value::String(text) | Value::Text(text) => Some(text.as_ref()),
        _ => None,
    }
}

/// How many documents an index holds and how many terms they hold together.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Corpus {
    pub documents: u64,
    pub tokens: u64,
}

impl Corpus {
    /// The average number of terms of a document, never zero.
    pub fn average_length(&self) -> f64 {
        if self.documents == 0 {
            return 1.0;
        }
        (self.tokens as f64 / self.documents as f64).max(1.0)
    }

    /// The corpus after `delta` moves it, never below zero.
    pub fn apply(&self, delta: CorpusDelta) -> Corpus {
        Corpus {
            documents: add(self.documents, delta.documents),
            tokens: add(self.tokens, delta.tokens),
        }
    }
}

/// A change to the corpus of an index, from the rows that one write changes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CorpusDelta {
    pub documents: i64,
    pub tokens: i64,
}

impl CorpusDelta {
    /// The delta of replacing `old` with `new` in the index, either of which
    /// may be absent.
    pub fn between(old: Option<&Analyzed>, new: Option<&Analyzed>) -> CorpusDelta {
        let count = |analyzed: Option<&Analyzed>| -> CorpusDelta {
            match analyzed {
                Some(analyzed) => CorpusDelta {
                    documents: 1,
                    tokens: i64::from(analyzed.length),
                },
                None => CorpusDelta::default(),
            }
        };
        let old = count(old);
        let new = count(new);
        CorpusDelta {
            documents: new.documents - old.documents,
            tokens: new.tokens - old.tokens,
        }
    }

    /// Whether this delta changes anything.
    pub fn is_zero(&self) -> bool {
        self.documents == 0 && self.tokens == 0
    }

    /// Add `other` to this delta.
    pub fn merge(&mut self, other: CorpusDelta) {
        self.documents = self.documents.saturating_add(other.documents);
        self.tokens = self.tokens.saturating_add(other.tokens);
    }
}

// ------------------------------------------------------------------ Storage keys & corpus ops

/// Legacy exact postings prefix (`0x01`).
pub fn postings_prefix(codec: &RowCodec, index: &IndexSchema) -> Vec<u8> {
    let mut prefix = codec.index_prefix_of(index.id);
    prefix.push(POSTINGS_TAG);
    prefix
}

/// Natural postings prefix (`0x02`) for single-field indexes.
pub fn natural_postings_prefix(codec: &RowCodec, index: &IndexSchema) -> Vec<u8> {
    let mut prefix = codec.index_prefix_of(index.id);
    prefix.push(NATURAL_POSTINGS_TAG);
    prefix
}

/// Per-field natural postings prefix (`0x04 || field_ordinal`) for multi-field indexes.
pub fn field_postings_prefix(codec: &RowCodec, index: &IndexSchema, ordinal: u8) -> Vec<u8> {
    let mut prefix = codec.index_prefix_of(index.id);
    prefix.push(FIELD_POSTINGS_TAG);
    prefix.push(ordinal);
    prefix
}

/// Effective natural postings prefix for `index` and optional `field_ordinal`.
pub fn postings_prefix_for(
    codec: &RowCodec,
    index: &IndexSchema,
    field_ordinal: Option<u8>,
) -> Vec<u8> {
    match field_ordinal {
        Some(ord) => field_postings_prefix(codec, index, ord),
        None => natural_postings_prefix(codec, index),
    }
}

/// Folded unstemmed postings prefix (`0x06` for 1-field, `0x07 || ord` for multi-field).
pub fn folded_postings_prefix_for(
    codec: &RowCodec,
    index: &IndexSchema,
    field_ordinal: Option<u8>,
) -> Vec<u8> {
    let mut prefix = codec.index_prefix_of(index.id);
    match field_ordinal {
        Some(ord) => {
            prefix.push(FIELD_FOLDED_POSTINGS_TAG);
            prefix.push(ord);
        }
        None => prefix.push(FOLDED_POSTINGS_TAG),
    }
    prefix
}

/// Character-trigram postings prefix (`0x08` for 1-field, `0x09 || ord` for multi-field).
pub fn trigram_postings_prefix_for(
    codec: &RowCodec,
    index: &IndexSchema,
    field_ordinal: Option<u8>,
) -> Vec<u8> {
    let mut prefix = codec.index_prefix_of(index.id);
    match field_ordinal {
        Some(ord) => {
            prefix.push(FIELD_TRIGRAM_POSTINGS_TAG);
            prefix.push(ord);
        }
        None => prefix.push(TRIGRAM_POSTINGS_TAG),
    }
    prefix
}

/// Encode compact `(length, frequency)` posting for unstemmed folded (`0x06`/`0x07`) entries.
pub fn encode_summary_posting(length: u32, frequency: u32) -> Vec<u8> {
    let mut out = vec![POSTINGS_FORMAT];
    write_varint(&mut out, u64::from(length));
    write_varint(&mut out, u64::from(frequency));
    out
}

/// The key of the corpus entry of `index` (`0x00`).
pub fn corpus_key(codec: &RowCodec, index: &IndexSchema) -> Vec<u8> {
    let mut key = codec.index_prefix_of(index.id);
    key.push(CORPUS_TAG);
    key
}

/// The key of the per-field corpus entry of `index` (`0x05 || field_ordinal`).
pub fn field_corpus_key(codec: &RowCodec, index: &IndexSchema, ordinal: u8) -> Vec<u8> {
    let mut key = codec.index_prefix_of(index.id);
    key.push(FIELD_CORPUS_TAG);
    key.push(ordinal);
    key
}

/// Corpus key for `slot` (`None` -> single-field `0x00`, `Some(ord)` -> multi-field `0x05 || ord`).
pub fn corpus_key_for(codec: &RowCodec, index: &IndexSchema, slot: Option<u8>) -> Vec<u8> {
    match slot {
        Some(ord) => field_corpus_key(codec, index, ord),
        None => corpus_key(codec, index),
    }
}

/// Marker key indicating that natural/multi-field postings (`0x02`/`0x04`) are active.
pub fn natural_ready_key(codec: &RowCodec, index: &IndexSchema) -> Vec<u8> {
    let mut key = codec.index_prefix_of(index.id);
    key.push(NATURAL_READY_TAG);
    key
}

/// Whether `index` has populated `0x02`/`0x04` natural postings.
pub fn has_natural_postings(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
) -> SpydResult<bool> {
    Ok(store.get(&natural_ready_key(codec, index))?.is_some())
}

/// Marker key indicating that trigram (`0x08`/`0x09`) postings are active.
pub fn trigram_ready_key(codec: &RowCodec, index: &IndexSchema) -> Vec<u8> {
    let mut key = codec.index_prefix_of(index.id);
    key.push(TRIGRAM_READY_TAG);
    key
}

/// Whether `index` has populated `0x08`/`0x09` trigram postings.
pub fn has_trigram_postings(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
) -> SpydResult<bool> {
    Ok(store.get(&trigram_ready_key(codec, index))?.is_some())
}

/// Legacy posting key (`prefix || len_u8 || term || primary`).
pub fn posting_key(prefix: &[u8], term: &str, primary: &[u8]) -> Vec<u8> {
    debug_assert!(term.len() <= MAX_TOKEN_BYTES);
    let mut key = Vec::with_capacity(prefix.len() + 1 + term.len() + primary.len());
    key.extend_from_slice(prefix);
    key.push(term.len() as u8);
    key.extend_from_slice(term.as_bytes());
    key.extend_from_slice(primary);
    key
}

/// Legacy term scan prefix (`prefix || len_u8 || term`).
pub fn term_prefix(prefix: &[u8], term: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + 1 + term.len());
    key.extend_from_slice(prefix);
    key.push(term.len() as u8);
    key.extend_from_slice(term.as_bytes());
    key
}

/// Natural posting key (`prefix || term_utf8 || 0x00 || primary`).
pub fn natural_posting_key(prefix: &[u8], term: &str, primary: &[u8]) -> Vec<u8> {
    debug_assert!(term.len() <= MAX_TOKEN_BYTES && !term.contains('\0'));
    let mut key = Vec::with_capacity(prefix.len() + term.len() + 1 + primary.len());
    key.extend_from_slice(prefix);
    key.extend_from_slice(term.as_bytes());
    key.push(0x00);
    key.extend_from_slice(primary);
    key
}

/// Exact-term scan prefix in natural postings (`prefix || term_utf8 || 0x00`).
pub fn natural_term_prefix(prefix: &[u8], term: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + term.len() + 1);
    key.extend_from_slice(prefix);
    key.extend_from_slice(term.as_bytes());
    key.push(0x00);
    key
}

/// Prefix-wildcard scan start in natural postings (`prefix || term_prefix_utf8`).
pub fn natural_prefix_start(prefix: &[u8], term_prefix_str: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + term_prefix_str.len());
    key.extend_from_slice(prefix);
    key.extend_from_slice(term_prefix_str.as_bytes());
    key
}

/// Parse `(term, primary_key)` out of a natural (`0x02`) or per-field (`0x04`) posting key.
pub fn parse_natural_posting_key<'a>(
    key: &'a [u8],
    prefix: &[u8],
) -> SpydResult<(&'a str, &'a [u8])> {
    let rest = key
        .get(prefix.len()..)
        .ok_or_else(|| damaged("a natural posting is shorter than its prefix"))?;
    let sep = rest
        .iter()
        .position(|&b| b == 0x00)
        .ok_or_else(|| damaged("a natural posting lacks a term terminator"))?;
    if sep == 0 || sep > MAX_TOKEN_BYTES {
        return Err(damaged("a natural posting holds an out-of-range term"));
    }
    let term = std::str::from_utf8(&rest[..sep])
        .map_err(|_| damaged("a natural posting names a term that is not UTF-8"))?;
    let primary = &rest[sep + 1..];
    if primary.is_empty() {
        return Err(damaged("a natural posting names no row"));
    }
    Ok((term, primary))
}

/// The primary key of the row that a legacy (`0x01`) posting names, given the key
/// of the posting and the length of `prefix`.
pub fn posting_primary<'a>(key: &'a [u8], prefix: &[u8]) -> SpydResult<(String, &'a [u8])> {
    let rest = key
        .get(prefix.len()..)
        .ok_or_else(|| damaged("a posting is shorter than its prefix"))?;
    let (&length, rest) = rest
        .split_first()
        .ok_or_else(|| damaged("a posting has no term"))?;
    let length = usize::from(length);
    if length > MAX_TOKEN_BYTES {
        return Err(damaged("a posting names a term that is too long"));
    }
    let (term, primary) = rest
        .split_at_checked(length)
        .ok_or_else(|| damaged("a posting ends inside its term"))?;
    let term = std::str::from_utf8(term)
        .map_err(|_| damaged("a posting names a term that is not text"))?
        .to_owned();
    if primary.is_empty() {
        return Err(damaged("a posting names no row"));
    }
    Ok((term, primary))
}

/// The value of a posting: the length of the document, its frequency of the
/// term, and the positions of the term in the document.
pub fn encode_posting(length: u32, positions: &[u32]) -> Vec<u8> {
    let mut out = vec![POSTINGS_FORMAT];
    write_varint(&mut out, u64::from(length));
    write_varint(&mut out, positions.len() as u64);
    let mut previous = 0u32;
    for &position in positions {
        write_varint(&mut out, u64::from(position.saturating_sub(previous)));
        previous = position;
    }
    out
}

/// The length of a document, its frequency of the term, and the positions
/// of the term.
pub fn decode_posting(value: &[u8]) -> SpydResult<(u32, Vec<u32>)> {
    let (&format, rest) = value
        .split_first()
        .ok_or_else(|| damaged("a posting is empty"))?;
    if format != POSTINGS_FORMAT {
        return Err(damaged(
            "a posting has a version that this build does not read",
        ));
    }
    let mut rest = rest;
    let length = u32::try_from(read_varint(&mut rest)?)
        .map_err(|_| damaged("a posting names a document that is too long"))?;
    let frequency = usize::try_from(read_varint(&mut rest)?)
        .map_err(|_| damaged("a posting holds too many positions"))?;
    if frequency > MAX_TOKENS_PER_VALUE {
        return Err(damaged(
            "a posting holds more positions than a document may",
        ));
    }
    let mut positions = Vec::with_capacity(frequency);
    let mut position = 0u32;
    for _ in 0..frequency {
        let delta = u32::try_from(read_varint(&mut rest)?)
            .map_err(|_| damaged("a posting holds a position that is out of range"))?;
        position = position.saturating_add(delta);
        positions.push(position);
    }
    if !rest.is_empty() {
        return Err(damaged("a posting holds more than its positions"));
    }
    Ok((length, positions))
}

/// The length of the document and the frequency of the term in it, without
/// the positions.
pub fn posting_summary(value: &[u8]) -> SpydResult<(u32, u32)> {
    let (&format, rest) = value
        .split_first()
        .ok_or_else(|| damaged("a posting is empty"))?;
    if format != POSTINGS_FORMAT {
        return Err(damaged(
            "a posting has a version that this build does not read",
        ));
    }
    let mut rest = rest;
    let length = u32::try_from(read_varint(&mut rest)?)
        .map_err(|_| damaged("a posting names a document that is too long"))?;
    let frequency = u32::try_from(read_varint(&mut rest)?)
        .map_err(|_| damaged("a posting holds too many positions"))?;
    if frequency > MAX_TOKENS_PER_VALUE as u32 {
        return Err(damaged(
            "a posting holds more positions than a document may",
        ));
    }
    Ok((length, frequency))
}

/// The entry of the corpus of an index.
pub fn encode_corpus(corpus: Corpus) -> Vec<u8> {
    let mut out = vec![CORPUS_FORMAT];
    write_varint(&mut out, corpus.documents);
    write_varint(&mut out, corpus.tokens);
    out
}

/// The corpus that an entry of an index holds.
pub fn decode_corpus(value: &[u8]) -> SpydResult<Corpus> {
    let (&format, rest) = value
        .split_first()
        .ok_or_else(|| damaged("the corpus of an index is empty"))?;
    if format != CORPUS_FORMAT {
        return Err(damaged(
            "the corpus of an index has a version that this build does not read",
        ));
    }
    let mut rest = rest;
    let documents = read_varint(&mut rest)?;
    let tokens = read_varint(&mut rest)?;
    if !rest.is_empty() {
        return Err(damaged("the corpus of an index holds more than its counts"));
    }
    Ok(Corpus { documents, tokens })
}

/// The corpus that `index` holds (`0x00`), as the store has it.
pub fn read_corpus(store: &dyn Store, codec: &RowCodec, index: &IndexSchema) -> SpydResult<Corpus> {
    Ok(corpus_of(store, codec, index)?.unwrap_or_default())
}

/// The corpus that `index` holds (`0x00`), or `None` when absent.
pub fn corpus_of(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
) -> SpydResult<Option<Corpus>> {
    corpus_of_slot(store, codec, index, None)
}

/// The corpus that `(index, slot)` holds (`0x00` if `None`, `0x05 || ord` if `Some`), or `None`.
pub fn corpus_of_slot(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    slot: Option<u8>,
) -> SpydResult<Option<Corpus>> {
    match store.get(&corpus_key_for(codec, index, slot))? {
        Some(value) => decode_corpus(&value).map(Some),
        None => Ok(None),
    }
}

/// Add `delta` to the corpus of `(index, slot)` and append its write operation to `out`,
/// also marking `natural_ready_key` so readers know `0x02`/`0x04` postings exist.
pub fn apply_corpus_delta_for(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    slot: Option<u8>,
    delta: CorpusDelta,
    out: &mut Vec<BatchOperation>,
) -> SpydResult<()> {
    if delta.is_zero() {
        return Ok(());
    }
    let existing = corpus_of_slot(store, codec, index, slot)?.unwrap_or_default();
    let corpus = existing.apply(delta);
    let value = encode_corpus(corpus);
    if value.len() > spyd_storage::MAX_ENTRY_PAYLOAD {
        return Err(SpydError::Internal(
            "the corpus of a full-text index does not fit one entry".to_owned(),
        ));
    }
    out.push(BatchOperation::Put {
        key: corpus_key_for(codec, index, slot),
        value,
    });
    out.push(BatchOperation::Put {
        key: natural_ready_key(codec, index),
        value: Vec::new(),
    });
    out.push(BatchOperation::Put {
        key: trigram_ready_key(codec, index),
        value: Vec::new(),
    });
    Ok(())
}

/// Add `delta` to the primary corpus (`0x00`) of `index`.
pub fn apply_corpus_delta(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    delta: CorpusDelta,
    out: &mut Vec<BatchOperation>,
) -> SpydResult<()> {
    apply_corpus_delta_for(store, codec, index, None, delta, out)
}

fn add(value: u64, delta: i64) -> u64 {
    if delta >= 0 {
        value.saturating_add(delta as u64)
    } else {
        value.saturating_sub(delta.unsigned_abs())
    }
}

/// The text that `index` reads from its first field in `row`, if present.
pub fn indexed_text<'a>(
    codec: &RowCodec,
    index: &IndexSchema,
    row: &'a [Value],
) -> Option<&'a str> {
    let field = *index.fields.first()?;
    let position = codec.position(field);
    row.get(position).and_then(text_of)
}

/// The primary-key bytes of `row`.
pub fn primary_of(codec: &RowCodec, row: &[Value]) -> SpydResult<Vec<u8>> {
    let mut primary = Vec::new();
    codec.encode_primary(&mut primary, row)?;
    Ok(primary)
}

/// Every posting entry that `row` writes into `index`.
pub fn entries_for_row(
    codec: &RowCodec,
    index: &IndexSchema,
    row: &[Value],
) -> SpydResult<Vec<(Vec<u8>, Vec<u8>)>> {
    Ok(postings_and_analyses(codec, index, row)?.0)
}

/// Postings and corpus analysis for single-field full-text indexes.
#[allow(clippy::type_complexity)]
pub fn postings_for_row(
    codec: &RowCodec,
    index: &IndexSchema,
    row: &[Value],
) -> SpydResult<(Vec<(Vec<u8>, Vec<u8>)>, Option<Analyzed>)> {
    let (entries, analyses) = postings_and_analyses(codec, index, row)?;
    let first = analyses.into_iter().next().and_then(|(_, a)| a);
    Ok((entries, first))
}

fn push_trigram_postings(
    tri_prefix: &[u8],
    folded_counts: &HashMap<String, u32>,
    primary: &[u8],
    entries: &mut Vec<(Vec<u8>, Vec<u8>)>,
) {
    let mut unique_tris = HashSet::new();
    for term in folded_counts.keys() {
        for tri in trigrams_of(term) {
            if unique_tris.len() >= MAX_TRIGRAMS_PER_VALUE {
                return;
            }
            if unique_tris.insert(tri.clone()) {
                entries.push((natural_posting_key(tri_prefix, &tri, primary), Vec::new()));
            }
        }
    }
}

/// Postings and per-slot analyses for single-field (`slot = None`, emits `0x01` + `0x02`)
/// or multi-field (`slot = Some(ord)`, emits `0x04`) full-text indexes.
#[allow(clippy::type_complexity)]
pub fn postings_and_analyses(
    codec: &RowCodec,
    index: &IndexSchema,
    row: &[Value],
) -> SpydResult<(Vec<(Vec<u8>, Vec<u8>)>, Vec<(Option<u8>, Option<Analyzed>)>)> {
    let primary = primary_of(codec, row)?;

    if index.fields.len() <= 1 {
        let Some(text) = indexed_text(codec, index, row) else {
            return Ok((Vec::new(), vec![(None, None)]));
        };
        let exact = analyze(text);
        let natural = analyze_natural(text);
        let rich = analyze_rich(text);
        if exact.terms.is_empty() && natural.terms.is_empty() && rich.folded_counts.is_empty() {
            return Ok((Vec::new(), vec![(None, None)]));
        }
        let mut entries =
            Vec::with_capacity(exact.terms.len() + natural.terms.len() + rich.folded_counts.len());
        let exact_prefix = postings_prefix(codec, index);
        for (term, positions) in &exact.terms {
            entries.push((
                posting_key(&exact_prefix, term, &primary),
                encode_posting(exact.length, positions),
            ));
        }
        let nat_prefix = natural_postings_prefix(codec, index);
        for (term, positions) in &natural.terms {
            entries.push((
                natural_posting_key(&nat_prefix, term, &primary),
                encode_posting(natural.length, positions),
            ));
        }
        let folded_prefix = folded_postings_prefix_for(codec, index, None);
        for (term, &freq) in &rich.folded_counts {
            entries.push((
                natural_posting_key(&folded_prefix, term, &primary),
                encode_summary_posting(rich.length, freq),
            ));
        }
        let tri_prefix = trigram_postings_prefix_for(codec, index, None);
        push_trigram_postings(&tri_prefix, &rich.folded_counts, &primary, &mut entries);
        let analysis = if natural.terms.is_empty() {
            None
        } else {
            Some(natural)
        };
        return Ok((entries, vec![(None, analysis)]));
    }

    // Multi-field full-text index: separate `0x04 || field_ord`, `0x07 || field_ord`,
    // `0x09 || field_ord`, and `0x05 || field_ord` per-field corpus entries.
    let mut entries = Vec::new();
    let mut analyses = Vec::with_capacity(index.fields.len());
    for (ord_idx, &field_id) in index.fields.iter().enumerate() {
        let ord = u8::try_from(ord_idx)
            .map_err(|_| SpydError::Internal("full-text index has too many fields".to_owned()))?;
        let pos = codec.position(field_id);
        let Some(text) = row.get(pos).and_then(text_of) else {
            analyses.push((Some(ord), None));
            continue;
        };
        let natural = analyze_natural(text);
        let rich = analyze_rich(text);
        if natural.terms.is_empty() && rich.folded_counts.is_empty() {
            analyses.push((Some(ord), None));
            continue;
        }
        let prefix = field_postings_prefix(codec, index, ord);
        for (term, positions) in &natural.terms {
            entries.push((
                natural_posting_key(&prefix, term, &primary),
                encode_posting(natural.length, positions),
            ));
        }
        let folded_prefix = folded_postings_prefix_for(codec, index, Some(ord));
        for (term, &freq) in &rich.folded_counts {
            entries.push((
                natural_posting_key(&folded_prefix, term, &primary),
                encode_summary_posting(rich.length, freq),
            ));
        }
        let tri_prefix = trigram_postings_prefix_for(codec, index, Some(ord));
        push_trigram_postings(&tri_prefix, &rich.folded_counts, &primary, &mut entries);
        analyses.push((Some(ord), (!natural.terms.is_empty()).then_some(natural)));
    }
    Ok((entries, analyses))
}

/// The score of a row for a query: BM25 over the terms of the query.
pub fn bm25(
    corpus: Corpus,
    document_length: u32,
    frequency: &[u32],
    document_frequency: &[u64],
) -> f64 {
    if corpus.documents == 0 || frequency.len() != document_frequency.len() {
        return 0.0;
    }
    let documents = corpus.documents as f64;
    let average = corpus.average_length();
    let length = f64::from(document_length.max(1));
    let mut score = 0.0;
    for (&frequency, &document_frequency) in frequency.iter().zip(document_frequency) {
        if frequency == 0 {
            continue;
        }
        let frequency = f64::from(frequency);
        let document_frequency = (document_frequency.min(corpus.documents)) as f64;
        let idf = (1.0 + (documents - document_frequency + 0.5) / (document_frequency + 0.5)).ln();
        let saturation = frequency * (BM25_K1 + 1.0)
            / (frequency + BM25_K1 * (1.0 - BM25_B + BM25_B * length / average));
        score += idf.max(0.0) * saturation;
    }
    score
}

/// Single-term BM25 contribution for a document with term frequency `tf` and length `doc_len`.
#[inline]
pub fn bm25_term(corpus: Corpus, doc_len: u32, tf: u32, df: u64) -> f64 {
    if corpus.documents == 0 || tf == 0 || df == 0 {
        return 0.0;
    }
    bm25(corpus, doc_len, &[tf], &[df])
}

fn damaged(message: &str) -> SpydError {
    SpydError::Corruption(message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn words_are_unicode_alphanumeric_runs_lowercased() {
        let tokens = tokenize("Hello, WORLD!  Ünïcodé 42 straße");
        let terms: Vec<&str> = tokens.iter().map(|token| token.term.as_str()).collect();
        assert_eq!(terms, ["hello", "world", "ünïcodé", "42", "straße"]);
        let positions: Vec<u32> = tokens.iter().map(|token| token.position).collect();
        assert_eq!(positions, [0, 1, 2, 3, 4]);
    }

    #[test]
    fn uppercase_that_lowercases_to_several_characters_is_lowercased() {
        let tokens = tokenize("İSTANBUL");
        assert_eq!(tokens.len(), 1);
        assert_eq!(tokens[0].term, "i\u{307}stanbul");
    }

    #[test]
    fn a_word_that_is_too_long_is_dropped_on_both_sides() {
        let long = "a".repeat(MAX_TOKEN_BYTES + 1);
        let text = format!("kept {long} also");
        let tokens = tokenize(&text);
        let terms: Vec<&str> = tokens.iter().map(|token| token.term.as_str()).collect();
        assert_eq!(terms, ["kept", "also"]);
        assert!(!matches(&text, &long));
    }

    #[test]
    fn a_document_holds_at_most_the_bound_of_terms() {
        let text = (0..MAX_TOKENS_PER_VALUE + 10)
            .map(|index| format!("word{index}"))
            .collect::<Vec<_>>()
            .join(" ");
        let analyzed = analyze(&text);
        assert_eq!(analyzed.length as usize, MAX_TOKENS_PER_VALUE);
        assert_eq!(analyzed.terms.len(), MAX_TOKENS_PER_VALUE);
        assert!(!matches(&text, "word5000"));
    }

    #[test]
    fn analysis_keeps_positions_and_repetitions() {
        let analyzed = analyze("the cat and the hat and the cat");
        assert_eq!(analyzed.length, 8);
        assert_eq!(analyzed.term("the"), Some([0, 3, 6].as_slice()));
        assert_eq!(analyzed.term("cat"), Some([1, 7].as_slice()));
        assert_eq!(analyzed.term("dog"), None);
    }

    #[test]
    fn a_query_holds_each_term_once() {
        assert_eq!(query_terms("Cat cat DOG"), ["cat", "dog"]);
        assert!(query_terms("...").is_empty());
    }

    #[test]
    fn a_match_needs_every_term() {
        assert!(matches("the quick brown fox", "quick fox"));
        assert!(!matches("the quick brown fox", "quick cat"));
        assert!(!matches("the quick brown fox", ""));
    }

    #[test]
    fn natural_match_covers_stemming_and_diacritics() {
        assert!(matches("A Café serving fresh croissants", "cafe serve"));
        assert!(matches(
            "Distributed databases running queries",
            "database runs query"
        ));
        assert!(matches("Cars and trucks", "car"));
    }

    #[test]
    fn phrase_and_proximity_respect_positions_and_slop() {
        let text = "the quick brown fox jumps over the lazy dog";
        assert!(matches(text, "\"quick brown fox\""));
        assert!(!matches(text, "\"quick fox\""));
        assert!(matches(text, "\"quick fox\"~1"));
        assert!(!matches(text, "\"quick dog\"~2"));
        assert!(matches("fox quick", "\"quick fox\"~2"));
        assert!(!matches("fox quick", "\"quick fox\"~1"));
    }

    #[test]
    fn fuzzy_prefix_boolean_boost_and_min_should_match() {
        let doc = "Rust database engine for fast analytics";
        assert!(matches(doc, "databse~ engne~1"));
        assert!(matches(doc, "analyt*"));
        assert!(matches(doc, "(go OR rust) database -legacy"));
        assert!(!matches("Rust legacy engine", "rust -legacy"));
        assert!(matches(doc, "rust^4.5 database^1.0"));
        assert!(matches_with_min(doc, "rust go python", 1).unwrap());
        assert!(!matches_with_min(doc, "rust go python", 2).unwrap());
        assert!(parse_query("term~3").is_err());
        assert!(parse_query("(unclosed").is_err());
        assert!(parse_query("\"unclosed").is_err());
    }

    #[test]
    fn natural_posting_key_round_trips() {
        let prefix = vec![0x01, 0x00, 0x02];
        let pk = vec![0x10, 0x20, 0x30];
        let key = natural_posting_key(&prefix, "databas", &pk);
        let (term, out_pk) = parse_natural_posting_key(&key, &prefix).unwrap();
        assert_eq!(term, "databas");
        assert_eq!(out_pk, pk.as_slice());
    }

    #[test]
    fn a_posting_round_trips() {
        let value = encode_posting(12, &[0, 3, 7]);
        assert_eq!(decode_posting(&value).unwrap(), (12, vec![0, 3, 7]));
        assert_eq!(posting_summary(&value).unwrap(), (12, 3));
    }

    #[test]
    fn a_damaged_posting_is_refused() {
        for value in [
            Vec::new(),
            vec![POSTINGS_FORMAT],
            vec![POSTINGS_FORMAT, 2, 5, 0],
            vec![POSTINGS_FORMAT + 1, 2, 0],
        ] {
            assert!(decode_posting(&value).is_err(), "{value:?}");
        }
    }

    #[test]
    fn a_corpus_round_trips() {
        let corpus = Corpus {
            documents: 7,
            tokens: 1_234,
        };
        assert_eq!(decode_corpus(&encode_corpus(corpus)).unwrap(), corpus);
        assert_eq!(
            Corpus {
                documents: 0,
                tokens: 0
            }
            .average_length(),
            1.0
        );
    }

    #[test]
    fn the_score_grows_with_the_frequency_and_shrinks_with_the_length() {
        let corpus = Corpus {
            documents: 10,
            tokens: 100,
        };
        let rare = bm25(corpus, 10, &[3], &[1]);
        let common = bm25(corpus, 10, &[3], &[9]);
        assert!(rare > common, "{rare} !> {common}");
        let shorter = bm25(corpus, 2, &[3], &[1]);
        assert!(shorter > rare, "{shorter} !> {rare}");
        assert_eq!(bm25(corpus, 10, &[0], &[1]), 0.0);
    }
}
