//! Full-text: the tokenizer, the postings, and the score of a match.
//!
//! The same tokenizer turns the text of a field into the terms that the
//! inverted index stores and the text of a query into the terms that it
//! looks up. One tokenizer for both is what makes a scan and an index agree:
//! a word is a run of Unicode alphanumeric characters, lowercased, and a
//! term that does not fit [`MAX_TOKEN_BYTES`] is dropped on both sides.
//!
//! # The entries of an index
//!
//! A full-text index stores one entry for each pair of a term and a row:
//!
//! ```text
//! key   = <index prefix> 0x01 <term length> <term> <primary key>
//! value = 0x01 <document length> <frequency> <delta-coded positions>
//! ```
//!
//! The entries live under the prefix of their own index, in the data
//! namespace, so the store versions them with the rows and the writes of a
//! statement put them in the same batch as the row. Dropping or truncating a
//! collection frees them with the rows, because the reclaimer removes every
//! key under the prefix of the index.
//!
//! One more entry holds the corpus of the index, which the score needs: the
//! number of documents that the index holds and the number of tokens that
//! they hold together. It is updated in the same batch as the rows that move
//! those numbers, so a reader never sees a corpus that disagrees with the
//! postings it reads.
//!
//! # The score
//!
//! The score of a row for a query is BM25: for every term of the query, the
//! inverse document frequency of the term times the saturation of its
//! frequency in the row, adjusted by the length of the row against the
//! average length of a document. It is deterministic: the same rows and the
//! same query give the same score on every run.

use std::collections::{HashMap, HashSet};

use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};
use sonic_storage::BatchOperation;

use crate::catalog::IndexSchema;
use crate::exec::RowCodec;
use crate::row::{read_varint, write_varint};
use crate::store::Store;

/// Largest term, in bytes, that the tokenizer keeps.
///
/// A longer run of letters is not a word that a query is likely to name, and
/// dropping it bounds the key of a posting. The tokenizer drops it in a query
/// as well, so a term that the index does not hold never matches by accident.
pub const MAX_TOKEN_BYTES: usize = 64;

/// Largest number of terms that one field value contributes.
///
/// The bound applies to the value of a row and to the query that reads it, so
/// a match decides the same terms in both.
pub const MAX_TOKENS_PER_VALUE: usize = 4_096;

/// Largest number of postings that one query reads before it is refused.
///
/// A term that every document holds would otherwise read the whole index into
/// the memory of the query. The bound is generous for a query that names
/// words, and a query that crosses it is told to narrow itself rather than
/// being answered from part of the index.
pub const MAX_POSTINGS_PER_QUERY: usize = 1_000_000;

/// BM25 term-frequency saturation.
const BM25_K1: f64 = 1.2;

/// BM25 document-length normalization.
const BM25_B: f64 = 0.75;

/// The tag of the corpus entry under the prefix of an index.
const CORPUS_TAG: u8 = 0x00;
/// The tag of the postings entries under the prefix of an index.
const POSTINGS_TAG: u8 = 0x01;
/// Version of the encoding of a posting.
const POSTINGS_FORMAT: u8 = 1;
/// Version of the encoding of a corpus.
const CORPUS_FORMAT: u8 = 1;

/// A term of a text, and the place it holds among the terms of that text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    /// The term, lowercased.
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

/// Turn `text` into its terms.
///
/// A word is a run of Unicode alphanumeric characters, lowercased character
/// by character. Everything else separates words. A word that is longer than
/// [`MAX_TOKEN_BYTES`] is dropped whole rather than cut, so that no two long
/// words become one term.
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

/// Analyze `text` into its distinct terms, their positions, and its length.
pub fn analyze(text: &str) -> Analyzed {
    let mut analyzed = Analyzed::default();
    let mut seen: HashMap<String, usize> = HashMap::new();
    for token in tokenize(text) {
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

/// The terms of a query, without repetitions, in the order in which they
/// first appear.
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

/// Whether `text` holds every term of `query`.
///
/// The predicate and the index both read a text through this function, so a
/// scan and a scan through the postings always agree on what matches.
pub fn matches(text: &str, query: &str) -> bool {
    let terms = query_terms(query);
    if terms.is_empty() {
        return false;
    }
    let analyzed = analyze(text);
    terms.iter().all(|term| {
        analyzed
            .terms
            .iter()
            .any(|(candidate, _)| candidate == term)
    })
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

/// The postings prefix of `index`: every entry of the index starts with it.
pub fn postings_prefix(codec: &RowCodec, index: &IndexSchema) -> Vec<u8> {
    let mut prefix = codec.index_prefix_of(index.id);
    prefix.push(POSTINGS_TAG);
    prefix
}

/// The key of the corpus entry of `index`.
pub fn corpus_key(codec: &RowCodec, index: &IndexSchema) -> Vec<u8> {
    let mut key = codec.index_prefix_of(index.id);
    key.push(CORPUS_TAG);
    key
}

/// The key of the posting of `term` in the row whose primary key is
/// `primary`, under `prefix` as [`postings_prefix`] returns it.
pub fn posting_key(prefix: &[u8], term: &str, primary: &[u8]) -> Vec<u8> {
    debug_assert!(term.len() <= MAX_TOKEN_BYTES);
    let mut key = Vec::with_capacity(prefix.len() + 1 + term.len() + primary.len());
    key.extend_from_slice(prefix);
    key.push(term.len() as u8);
    key.extend_from_slice(term.as_bytes());
    key.extend_from_slice(primary);
    key
}

/// The prefix of every posting of `term` under `prefix`.
pub fn term_prefix(prefix: &[u8], term: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + 1 + term.len());
    key.extend_from_slice(prefix);
    key.push(term.len() as u8);
    key.extend_from_slice(term.as_bytes());
    key
}

/// The primary key of the row that a posting names, given the key of the
/// posting and the length of `prefix`.
pub fn posting_primary<'a>(key: &'a [u8], prefix: &[u8]) -> SonicResult<(String, &'a [u8])> {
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
pub fn decode_posting(value: &[u8]) -> SonicResult<(u32, Vec<u32>)> {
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
pub fn posting_summary(value: &[u8]) -> SonicResult<(u32, u32)> {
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
pub fn decode_corpus(value: &[u8]) -> SonicResult<Corpus> {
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

/// The corpus that `index` holds, as the store has it.
pub fn read_corpus(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
) -> SonicResult<Corpus> {
    Ok(corpus_of(store, codec, index)?.unwrap_or_default())
}

/// The corpus that `index` holds, or `None` when the store has no entry for
/// it.
///
/// An index that never held a document has no corpus, and that is also the
/// state of an index whose postings this build did not write. A reader that
/// tells the two apart refuses to answer from postings that may be missing,
/// rather than answering with a part of the collection.
pub fn corpus_of(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
) -> SonicResult<Option<Corpus>> {
    match store.get(&corpus_key(codec, index))? {
        Some(value) => decode_corpus(&value).map(Some),
        None => Ok(None),
    }
}

/// Add `delta` to the corpus of `index` and append the operation that stores
/// it to `out`, or append nothing when the delta is zero.
pub fn apply_corpus_delta(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    delta: CorpusDelta,
    out: &mut Vec<BatchOperation>,
) -> SonicResult<()> {
    if delta.is_zero() {
        return Ok(());
    }
    let corpus = read_corpus(store, codec, index)?.apply(delta);
    let value = encode_corpus(corpus);
    if value.len() > sonic_storage::MAX_ENTRY_PAYLOAD {
        return Err(SonicError::Internal(
            "the corpus of a full-text index does not fit one entry".to_owned(),
        ));
    }
    out.push(BatchOperation::Put {
        key: corpus_key(codec, index),
        value,
    });
    Ok(())
}

fn add(value: u64, delta: i64) -> u64 {
    if delta >= 0 {
        value.saturating_add(delta as u64)
    } else {
        value.saturating_sub(delta.unsigned_abs())
    }
}

/// The text that `index` reads from `row`, if the row holds one.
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
pub fn primary_of(codec: &RowCodec, row: &[Value]) -> SonicResult<Vec<u8>> {
    let mut primary = Vec::new();
    codec.encode_primary(&mut primary, row)?;
    Ok(primary)
}

/// The postings that the row writes into `index`, one for each of its terms.
///
/// A row whose field is null, or holds something that is not text, writes
/// none: it is not a document of the index.
pub fn entries_for_row(
    codec: &RowCodec,
    index: &IndexSchema,
    row: &[Value],
) -> SonicResult<Vec<(Vec<u8>, Vec<u8>)>> {
    Ok(postings_for_row(codec, index, row)?.0)
}

/// The postings that the row writes into `index`, and the analysis of its
/// text that the corpus of the index counts.
///
/// The analysis is `None` exactly when the row is not a document of the
/// index: its field is absent, holds something other than text, or holds no
/// word. One tokenization feeds both the postings and the corpus, so the two
/// cannot disagree about which rows the index holds.
#[allow(clippy::type_complexity)]
pub fn postings_for_row(
    codec: &RowCodec,
    index: &IndexSchema,
    row: &[Value],
) -> SonicResult<(Vec<(Vec<u8>, Vec<u8>)>, Option<Analyzed>)> {
    let Some(text) = indexed_text(codec, index, row) else {
        return Ok((Vec::new(), None));
    };
    let analyzed = analyze(text);
    if analyzed.terms.is_empty() {
        return Ok((Vec::new(), None));
    }
    let primary = primary_of(codec, row)?;
    let prefix = postings_prefix(codec, index);
    let mut entries = Vec::with_capacity(analyzed.terms.len());
    for (term, positions) in &analyzed.terms {
        let key = posting_key(&prefix, term, &primary);
        let value = encode_posting(analyzed.length, positions);
        entries.push((key, value));
    }
    Ok((entries, Some(analyzed)))
}

/// The score of a row for a query: BM25 over the terms of the query.
///
/// `frequency` and `document_frequency` hold one number for each term of the
/// query, in the same order. A term that the row does not hold contributes
/// nothing, so a row that holds every term scores the sum of the terms it
/// holds. The score is never negative: the inverse document frequency of a
/// term that every document holds is zero rather than negative, which keeps
/// a longer document from scoring below a shorter one because it holds a
/// common word.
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

fn damaged(message: &str) -> SonicError {
    SonicError::Corruption(message.to_owned())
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
        // The term past the bound is not in the document, and a query for it
        // does not match, exactly as the index would answer.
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
