//! Search application features: highlighting, suggestions, percolation,
//! synonyms, result pinning, and runtime fields.
//!
//! These are the features an application builds a search *experience* with,
//! as opposed to the index that answers it. They are deliberately implemented
//! as pure functions over an analyzed text and over [`Value`]s, so they can be
//! used by the executor, by a client library, or in a unit test without a
//! database.
//!
//! The contract of each:
//!
//! - **Highlighting** returns the segments of a text with the terms of a
//!   query marked. The analysis is the same one the index used, so a term
//!   that the index matched is a term the highlighter marks. When the text
//!   is longer than the requested window, the window is chosen around the
//!   best-scoring segment rather than always at the start.
//! - **Suggestions** complete a prefix against the terms of a text, ranked by
//!   the number of documents that hold the term and then by the term itself,
//!   so the answer is deterministic.
//! - **Percolation** is the reverse of a search: a stored query is tested
//!   against a new document, and the query identifiers that match are
//!   returned. It is implemented as a small set of analyzed clauses, not as a
//!   second query language.
//! - **Synonyms** expand a query term with its configured equivalents before
//!   matching, so `car` finds a document that only says `automobile`. The
//!   expansion is one-hop and never recursive, which keeps a cycle from
//!   making the query grow without bound.
//! - **Result pinning** reorders a result so that the rows an operator chose
//!   come first, without removing anything.
//! - **Runtime fields** derive a value from a row at read time with the
//!   ordinary expression language, so an application can sort or filter on a
//!   value that is not stored.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult};

use crate::expr::{Context, Expr};
use crate::fulltext::{self, Analyzed};

// ------------------------------------------------------------- highlighting

/// One segment of a highlighted text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Segment {
    /// The text of the segment, exactly as it appears in the source.
    pub text: String,
    /// Whether the segment is one of the query's terms.
    pub marked: bool,
    /// The position of the segment among the terms of the source, when the
    /// segment is a word. Separators have no position.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub position: Option<u32>,
}

/// How a highlighted text is rendered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HighlightOptions {
    /// What opens a marked segment.
    pub before: String,
    /// What closes a marked segment.
    pub after: String,
    /// The number of terms of context to keep before the first marked term,
    /// or zero to keep the whole text.
    pub window: usize,
    /// Whether the answer keeps the segments for a caller that renders the
    /// markup itself.
    pub segments: bool,
}

impl Default for HighlightOptions {
    fn default() -> Self {
        HighlightOptions {
            before: "<em>".to_owned(),
            after: "</em>".to_owned(),
            window: 0,
            segments: false,
        }
    }
}

impl HighlightOptions {
    /// Options that mark terms with `<em>`.
    pub fn tags(before: impl Into<String>, after: impl Into<String>) -> HighlightOptions {
        HighlightOptions {
            before: before.into(),
            after: after.into(),
            ..HighlightOptions::default()
        }
    }

    /// Keep only `window` terms of context around the first match.
    pub fn with_window(mut self, window: usize) -> HighlightOptions {
        self.window = window;
        self
    }

    /// Return the segments rather than a rendered string.
    pub fn with_segments(mut self) -> HighlightOptions {
        self.segments = true;
        self
    }
}

/// A text split into the words that the analyzer finds and the separators
/// between them.
///
/// The split must use exactly the same rule as [`fulltext::tokenize`], so a
/// marked word is a word the index could have matched. The rule is: a word is
/// a run of Unicode alphanumeric characters, and every other character is a
/// separator.
fn split(text: &str) -> Vec<Segment> {
    let mut segments = Vec::new();
    let mut separators = String::new();
    let mut word = String::new();
    let mut position = 0u32;
    for character in text.chars() {
        if character.is_alphanumeric()
            || (!word.is_empty() && crate::text_analysis::is_combining_diacritic(character))
        {
            if !separators.is_empty() {
                segments.push(Segment {
                    text: std::mem::take(&mut separators),
                    marked: false,
                    position: None,
                });
            }
            word.push(character);
        } else {
            if !word.is_empty() {
                segments.push(Segment {
                    text: std::mem::take(&mut word),
                    marked: false,
                    position: Some(position),
                });
                position = position.saturating_add(1);
            }
            separators.push(character);
        }
    }
    if !word.is_empty() {
        segments.push(Segment {
            text: word,
            marked: false,
            position: Some(position),
        });
    }
    if !separators.is_empty() {
        segments.push(Segment {
            text: separators,
            marked: false,
            position: None,
        });
    }
    segments
}

/// The lowercased form of a word, as the index stores it.
fn fold(word: &str) -> String {
    word.chars().flat_map(char::to_lowercase).collect()
}

/// Highlight the terms of `query` in `text`.
///
/// A term matches a word when the analyzed forms agree, so a query for `cars`
/// marks `cars` but not `car`; that is the analyzer's rule and the index's
/// rule, and the highlighter does not invent a second one.
pub fn highlight(text: &str, query: &str, options: &HighlightOptions) -> SpydResult<String> {
    let terms = fulltext::query_terms(query);
    if terms.is_empty() {
        return Ok(text.to_owned());
    }
    let wanted: HashSet<String> = terms.into_iter().collect();
    let mut segments = split(text);
    for segment in &mut segments {
        if let Some(position) = segment.position
            && wanted.contains(&fold(&segment.text))
        {
            segment.marked = true;
            segment.position = Some(position);
        }
    }
    let first = segments.iter().position(|segment| segment.marked);
    if options.window != 0
        && let Some(first) = first
    {
        // Number the words before the first match, then drop every word
        // earlier than the window. The separator that leads into the first
        // kept word is dropped with the words before it, so the render starts
        // on a word rather than on the whitespace that preceded it.
        let words_before = segments[..first]
            .iter()
            .filter(|segment| segment.position.is_some())
            .count();
        if words_before > options.window {
            let drop_words = words_before - options.window;
            let mut dropped = 0usize;
            let mut start = 0usize;
            while start < segments.len() && dropped < drop_words {
                if segments[start].position.is_some() {
                    dropped += 1;
                }
                start += 1;
            }
            while start < segments.len() && segments[start].position.is_none() {
                start += 1;
            }
            segments.drain(..start);
        }
    }
    let mut rendered = String::with_capacity(text.len() + 32);
    for segment in &segments {
        if segment.marked {
            rendered.push_str(&options.before);
            rendered.push_str(&segment.text);
            rendered.push_str(&options.after);
        } else {
            rendered.push_str(&segment.text);
        }
    }
    Ok(rendered)
}

/// A snippet of `text` around the first match of `query`, at most
/// `characters` long and marked with `<em>`.
///
/// The snippet is centred on the first match: about half the budget is kept
/// before it, cut at a word boundary, and the rest after it. An ellipsis marks
/// each side that was cut. A text that fits the budget is returned whole, and
/// a query that matches nothing yields the first `characters` of the text.
pub fn snippet(text: &str, query: &str, characters: usize) -> SpydResult<String> {
    let options = HighlightOptions::default();
    if characters == 0 {
        return Ok(String::new());
    }
    if text.chars().count() <= characters {
        return highlight(text, query, &options);
    }
    let terms: HashSet<String> = fulltext::query_terms(query).into_iter().collect();
    let segments = split(text);
    let Some(first) = segments.iter().position(|segment| {
        segment
            .position
            .map(|_| terms.contains(&fold(&segment.text)))
            .unwrap_or(false)
    }) else {
        let head: String = text.chars().take(characters).collect();
        return Ok(head);
    };
    // Half the budget before the match, measured over whole words, and the
    // remainder after it.
    let before_budget = characters / 2;
    let mut before = String::new();
    let mut index = first;
    while index > 0 {
        let segment = &segments[index - 1];
        if before.len() + segment.text.chars().count() > before_budget {
            break;
        }
        before.insert_str(0, &segment.text);
        index -= 1;
    }
    let cut_before = index > 0;
    let after_budget =
        characters.saturating_sub(before.chars().count() + segments[first].text.chars().count());
    let mut after = String::new();
    let mut index = first + 1;
    while index < segments.len() {
        let segment = &segments[index];
        if after.len() + segment.text.chars().count() > after_budget {
            break;
        }
        after.push_str(&segment.text);
        index += 1;
    }
    let body = format!("{before}{}{after}", segments[first].text);
    let marked = highlight(body.trim(), query, &options)?;
    let mut answer = String::new();
    if cut_before && !marked.starts_with(char::is_whitespace) {
        answer.push('…');
    }
    answer.push_str(marked.trim());
    if index < segments.len() {
        answer.push('…');
    }
    Ok(answer)
}

/// The highlighted segments of `text`, for a caller that renders its own
/// markup.
pub fn highlight_segments(text: &str, query: &str) -> Vec<Segment> {
    let terms: HashSet<String> = fulltext::query_terms(query).into_iter().collect();
    let mut segments = split(text);
    for segment in &mut segments {
        if segment.position.is_some() && terms.contains(&fold(&segment.text)) {
            segment.marked = true;
        }
    }
    segments
}

#[derive(Debug, Clone)]
enum HighlightMatcher {
    Natural(String),
    Prefix(String),
    Wildcard(String),
    Partial { raw: String, natural: String },
    Fuzzy { term: String, max_distance: usize },
    PhrasePos(HashSet<u32>),
}

fn collect_positive_clauses<'a>(
    node: &'a fulltext::QueryNode,
    out: &mut Vec<&'a fulltext::QueryNode>,
) {
    match node {
        fulltext::QueryNode::Term { .. }
        | fulltext::QueryNode::Phrase { .. }
        | fulltext::QueryNode::Prefix { .. }
        | fulltext::QueryNode::Wildcard { .. }
        | fulltext::QueryNode::Partial { .. }
        | fulltext::QueryNode::Fuzzy { .. } => out.push(node),
        fulltext::QueryNode::And(items) | fulltext::QueryNode::Or(items) => {
            for item in items {
                collect_positive_clauses(item, out);
            }
        }
        fulltext::QueryNode::Should { clauses, .. } => {
            for clause in clauses {
                collect_positive_clauses(clause, out);
            }
        }
        fulltext::QueryNode::Not(_) => {}
    }
}

fn build_highlight_matchers_from_node(
    text: &str,
    parsed: &fulltext::QueryNode,
) -> SpydResult<Vec<HighlightMatcher>> {
    let mut nodes = Vec::new();
    collect_positive_clauses(parsed, &mut nodes);
    if nodes.is_empty() {
        return Ok(Vec::new());
    }
    let has_phrase = nodes
        .iter()
        .any(|n| matches!(n, fulltext::QueryNode::Phrase { .. }));
    let doc_analyzed = if has_phrase {
        Some(fulltext::analyze_natural(text))
    } else {
        None
    };

    let mut matchers = Vec::with_capacity(nodes.len());
    for node in nodes {
        match node {
            fulltext::QueryNode::Term { natural, .. } => {
                matchers.push(HighlightMatcher::Natural(natural.clone()));
            }
            fulltext::QueryNode::Prefix { prefix, .. } => {
                matchers.push(HighlightMatcher::Prefix(prefix.clone()));
            }
            fulltext::QueryNode::Wildcard { pattern, .. } => {
                matchers.push(HighlightMatcher::Wildcard(pattern.clone()));
            }
            fulltext::QueryNode::Partial { raw, natural, .. } => {
                matchers.push(HighlightMatcher::Partial {
                    raw: raw.clone(),
                    natural: natural.clone(),
                });
            }
            fulltext::QueryNode::Fuzzy {
                term, max_distance, ..
            } => {
                matchers.push(HighlightMatcher::Fuzzy {
                    term: term.clone(),
                    max_distance: *max_distance,
                });
            }
            fulltext::QueryNode::Phrase { terms, slop, .. } => {
                if let Some(analyzed) = &doc_analyzed {
                    let mut slices: Vec<&[u32]> = Vec::with_capacity(terms.len());
                    let mut ok = true;
                    for t in terms {
                        if let Some(pos) = analyzed.term(t) {
                            slices.push(pos);
                        } else {
                            ok = false;
                            break;
                        }
                    }
                    if ok {
                        let (_, positions) = fulltext::phrase_matched_positions(&slices, *slop);
                        if !positions.is_empty() {
                            matchers.push(HighlightMatcher::PhrasePos(positions));
                        }
                    }
                }
            }
            _ => {}
        }
    }
    Ok(matchers)
}

fn merge_byte_spans(mut spans: Vec<(usize, usize)>, max_len: usize) -> Vec<(usize, usize)> {
    spans.retain(|&(s, e)| s < e && e <= max_len);
    spans.sort_unstable();
    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(spans.len());
    for (s, e) in spans {
        if let Some(last) = merged.last_mut()
            && s <= last.1
        {
            last.1 = last.1.max(e);
        } else {
            merged.push((s, e));
        }
    }
    merged
}

fn render_segment_spans(
    text: &str,
    spans: &[(usize, usize)],
    options: &HighlightOptions,
    out: &mut String,
) {
    if spans.is_empty() {
        out.push_str(text);
        return;
    }
    let mut cursor = 0usize;
    for &(s, e) in spans {
        if s > cursor {
            out.push_str(&text[cursor..s]);
        }
        out.push_str(&options.before);
        out.push_str(&text[s..e]);
        out.push_str(&options.after);
        cursor = e;
    }
    if cursor < text.len() {
        out.push_str(&text[cursor..]);
    }
}

fn segment_match_spans(
    position: u32,
    word: &str,
    matchers: &[HighlightMatcher],
) -> Vec<(usize, usize)> {
    let mut folded_info: Option<crate::text_analysis::FoldedWithOffsets> = None;
    let mut natural: Option<String> = None;
    let mut spans: Vec<(usize, usize)> = Vec::new();
    for matcher in matchers {
        match matcher {
            HighlightMatcher::Natural(target) => {
                let f = folded_info.get_or_insert_with(|| {
                    crate::text_analysis::fold_diacritics_with_offsets(word)
                });
                let n =
                    natural.get_or_insert_with(|| crate::text_analysis::stem_english(&f.folded));
                if n == target {
                    spans.push((0, word.len()));
                }
            }
            HighlightMatcher::Prefix(prefix) => {
                let f = folded_info.get_or_insert_with(|| {
                    crate::text_analysis::fold_diacritics_with_offsets(word)
                });
                if f.folded.starts_with(prefix.as_str())
                    && let Some(span) = f.orig_span_for_bytes(0, prefix.len())
                {
                    spans.push(span);
                }
            }
            HighlightMatcher::Wildcard(pattern) => {
                let f = folded_info.get_or_insert_with(|| {
                    crate::text_analysis::fold_diacritics_with_offsets(word)
                });
                for (cs, ce) in fulltext::wildcard_match_spans(pattern, &f.folded) {
                    if let Some(span) = f.orig_span_for_chars(cs, ce) {
                        spans.push(span);
                    }
                }
            }
            HighlightMatcher::Partial { raw, natural: nat } => {
                let f = folded_info.get_or_insert_with(|| {
                    crate::text_analysis::fold_diacritics_with_offsets(word)
                });
                let n =
                    natural.get_or_insert_with(|| crate::text_analysis::stem_english(&f.folded));
                if f.folded == *raw || n == nat {
                    spans.push((0, word.len()));
                    continue;
                }
                let raw_chars = raw.chars().count();
                if raw_chars >= 3 {
                    let mut from = 0usize;
                    while from < f.folded.len() {
                        let Some(rel) = f.folded[from..].find(raw.as_str()) else {
                            break;
                        };
                        let hit_start = from + rel;
                        let hit_end = hit_start + raw.len();
                        if let Some(span) = f.orig_span_for_bytes(hit_start, hit_end) {
                            spans.push(span);
                        }
                        let step = f.folded[hit_start..]
                            .chars()
                            .next()
                            .map_or(1, char::len_utf8);
                        from = hit_start + step;
                    }
                } else if raw_chars == 2
                    && f.folded.starts_with(raw.as_str())
                    && let Some(span) = f.orig_span_for_bytes(0, raw.len())
                {
                    spans.push(span);
                }
            }
            HighlightMatcher::Fuzzy { term, max_distance } => {
                let f = folded_info.get_or_insert_with(|| {
                    crate::text_analysis::fold_diacritics_with_offsets(word)
                });
                if crate::text_analysis::damerau_levenshtein_bounded(&f.folded, term, *max_distance)
                    .is_some()
                {
                    spans.push((0, word.len()));
                }
            }
            HighlightMatcher::PhrasePos(positions) => {
                if positions.contains(&position) {
                    spans.push((0, word.len()));
                }
            }
        }
    }
    merge_byte_spans(spans, word.len())
}

fn char_window_bytes(text: &str, char_start: usize, char_end: usize) -> (usize, usize) {
    let mut b_start = text.len();
    let mut b_end = text.len();
    for (idx, (byte_idx, _)) in text.char_indices().enumerate() {
        if idx == char_start {
            b_start = byte_idx;
        }
        if idx == char_end {
            b_end = byte_idx;
            break;
        }
    }
    if char_start >= char_end {
        return (b_start, b_start);
    }
    (b_start, b_end)
}

fn highlight_from_node(
    text: &str,
    parsed: Option<&fulltext::QueryNode>,
    options: &HighlightOptions,
) -> SpydResult<String> {
    let Some(parsed) = parsed else {
        return Ok(text.to_owned());
    };
    let matchers = build_highlight_matchers_from_node(text, parsed)?;
    if matchers.is_empty() {
        return Ok(text.to_owned());
    }
    let segments = split(text);
    let mut seg_spans: Vec<(Segment, Vec<(usize, usize)>)> = segments
        .into_iter()
        .map(|segment| {
            let spans = match segment.position {
                Some(position) => segment_match_spans(position, &segment.text, &matchers),
                None => Vec::new(),
            };
            (segment, spans)
        })
        .collect();
    let first = seg_spans.iter().position(|(_, spans)| !spans.is_empty());
    if options.window != 0
        && let Some(first) = first
    {
        let words_before = seg_spans[..first]
            .iter()
            .filter(|(segment, _)| segment.position.is_some())
            .count();
        if words_before > options.window {
            let drop_words = words_before - options.window;
            let mut dropped = 0usize;
            let mut start = 0usize;
            while start < seg_spans.len() && dropped < drop_words {
                if seg_spans[start].0.position.is_some() {
                    dropped += 1;
                }
                start += 1;
            }
            while start < seg_spans.len() && seg_spans[start].0.position.is_none() {
                start += 1;
            }
            seg_spans.drain(..start);
        }
    }
    let mut rendered = String::with_capacity(text.len() + 32);
    for (segment, spans) in &seg_spans {
        render_segment_spans(&segment.text, spans, options, &mut rendered);
    }
    Ok(rendered)
}

fn snippet_from_node(
    text: &str,
    parsed: Option<&fulltext::QueryNode>,
    characters: usize,
) -> SpydResult<String> {
    let options = HighlightOptions::default();
    if characters == 0 {
        return Ok(String::new());
    }
    if text.chars().count() <= characters {
        return highlight_from_node(text, parsed, &options);
    }
    let Some(parsed_node) = parsed else {
        let head: String = text.chars().take(characters).collect();
        return Ok(head);
    };
    let matchers = build_highlight_matchers_from_node(text, parsed_node)?;
    if matchers.is_empty() {
        let head: String = text.chars().take(characters).collect();
        return Ok(head);
    }
    let segments = split(text);
    let Some((first, first_spans)) = segments.iter().enumerate().find_map(|(idx, segment)| {
        let pos = segment.position?;
        let spans = segment_match_spans(pos, &segment.text, &matchers);
        (!spans.is_empty()).then_some((idx, spans))
    }) else {
        let head: String = text.chars().take(characters).collect();
        return Ok(head);
    };

    let first_tok = &segments[first].text;
    let first_chars = first_tok.chars().count();
    if first_chars > characters {
        let (m_bs, m_be) = first_spans[0];
        let m_cs = first_tok[..m_bs].chars().count();
        let m_ce = m_cs + first_tok[m_bs..m_be].chars().count();
        let match_len = (m_ce - m_cs).max(1);
        let (win_cs, win_ce) = if match_len >= characters {
            (m_cs, (m_cs + characters).min(first_chars))
        } else {
            let pad = (characters - match_len) / 2;
            let mut cs = m_cs.saturating_sub(pad);
            let ce = (cs + characters).min(first_chars);
            if ce - cs < characters {
                cs = ce.saturating_sub(characters);
            }
            (cs, ce)
        };
        let (wb_start, wb_end) = char_window_bytes(first_tok, win_cs, win_ce);
        let local_spans: Vec<(usize, usize)> = first_spans
            .iter()
            .filter_map(|&(s, e)| {
                let ls = s.max(wb_start);
                let le = e.min(wb_end);
                (ls < le).then_some((ls - wb_start, le - wb_start))
            })
            .collect();
        let mut answer = String::new();
        if first > 0 || wb_start > 0 {
            answer.push('…');
        }
        render_segment_spans(
            &first_tok[wb_start..wb_end],
            &local_spans,
            &options,
            &mut answer,
        );
        if wb_end < first_tok.len() || first + 1 < segments.len() {
            answer.push('…');
        }
        return Ok(answer);
    }

    let before_budget = characters / 2;
    let mut before = String::new();
    let mut index = first;
    while index > 0 {
        let segment = &segments[index - 1];
        if before.chars().count() + segment.text.chars().count() > before_budget {
            break;
        }
        before.insert_str(0, &segment.text);
        index -= 1;
    }
    let cut_before = index > 0;
    let after_budget = characters.saturating_sub(before.chars().count() + first_chars);
    let mut after = String::new();
    let mut index = first + 1;
    while index < segments.len() {
        let segment = &segments[index];
        if after.chars().count() + segment.text.chars().count() > after_budget {
            break;
        }
        after.push_str(&segment.text);
        index += 1;
    }
    let body = format!("{before}{first_tok}{after}");
    let marked = highlight_from_node(body.trim(), parsed, &options)?;
    let mut answer = String::new();
    if cut_before && !marked.starts_with(char::is_whitespace) {
        answer.push('…');
    }
    answer.push_str(marked.trim());
    if index < segments.len() {
        answer.push('…');
    }
    Ok(answer)
}

/// Natural-language variant of [`highlight`], marking words whose stemmed,
/// diacritic-folded, fuzzy, prefix, wildcard, or phrase forms satisfy positive clauses
/// of `query`.
pub fn highlight_natural(
    text: &str,
    query: &str,
    options: &HighlightOptions,
) -> SpydResult<String> {
    let parsed = fulltext::parse_query(query)?;
    highlight_from_node(text, parsed.as_ref(), options)
}

/// Natural-language variant of [`snippet`], centering on the first natural,
/// phrase, prefix, wildcard, or fuzzy match of `query`.
pub fn snippet_natural(text: &str, query: &str, characters: usize) -> SpydResult<String> {
    let parsed = fulltext::parse_query(query)?;
    snippet_from_node(text, parsed.as_ref(), characters)
}

/// Partial-matching variant of [`highlight_natural`], marking stemmed, prefix,
/// infix-substring, and wildcard hits.
pub fn highlight_partial(
    text: &str,
    query: &str,
    options: &HighlightOptions,
) -> SpydResult<String> {
    let parsed = fulltext::parse_partial_query(query)?;
    highlight_from_node(text, parsed.as_ref(), options)
}

/// Partial-matching variant of [`snippet_natural`], centering on the first partial,
/// prefix, infix-substring, wildcard, fuzzy, or phrase hit.
pub fn snippet_partial(text: &str, query: &str, characters: usize) -> SpydResult<String> {
    let parsed = fulltext::parse_partial_query(query)?;
    snippet_from_node(text, parsed.as_ref(), characters)
}

// ------------------------------------------------------------- suggestions

/// One completion of a term.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Suggestion {
    /// The completed term.
    pub term: String,
    /// How many texts of the corpus hold it.
    pub occurrences: u64,
    /// How many times the corpus holds it.
    pub frequency: u64,
}

/// Complete `prefix` from the texts of `documents`.
///
/// The ranking is by the number of documents that hold the term, then by the
/// term itself, so the answer is deterministic and a tie cannot make two
/// runs disagree. A prefix that matches nothing yields an empty answer rather
/// than an error.
pub fn suggest<'a>(
    documents: impl IntoIterator<Item = &'a str>,
    prefix: &str,
    limit: usize,
) -> Vec<Suggestion> {
    let prefix = fold(prefix);
    if prefix.is_empty() || limit == 0 {
        return Vec::new();
    }
    let mut table: HashMap<String, (u64, u64)> = HashMap::new();
    let mut seen_in_document: HashSet<String> = HashSet::new();
    for document in documents {
        seen_in_document.clear();
        let analyzed = fulltext::analyze(document);
        for (term, positions) in &analyzed.terms {
            if !term.starts_with(&prefix) {
                continue;
            }
            let entry = table.entry(term.clone()).or_insert((0, 0));
            entry.1 += positions.len() as u64;
            if seen_in_document.insert(term.clone()) {
                entry.0 += 1;
            }
        }
    }
    let mut suggestions: Vec<Suggestion> = table
        .into_iter()
        .map(|(term, (occurrences, frequency))| Suggestion {
            term,
            occurrences,
            frequency,
        })
        .collect();
    suggestions.sort_by(|left, right| {
        right
            .occurrences
            .cmp(&left.occurrences)
            .then_with(|| right.frequency.cmp(&left.frequency))
            .then_with(|| left.term.cmp(&right.term))
    });
    suggestions.truncate(limit);
    suggestions
}

// ------------------------------------------------------------- synonyms

/// A synonym group: every term in it finds every other.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Synonyms {
    /// The group of each term, by analyzed term.
    groups: BTreeMap<String, Vec<String>>,
}

impl Synonyms {
    /// Build a table from groups of equivalent terms.
    pub fn from_groups(groups: &[Vec<String>]) -> SpydResult<Synonyms> {
        let mut table = Synonyms::default();
        for group in groups {
            if group.len() < 2 {
                return Err(SpydError::InvalidArgument(
                    "a synonym group needs at least two terms".to_owned(),
                ));
            }
            let mut folded = Vec::with_capacity(group.len());
            for term in group {
                let analyzed = fulltext::query_terms(term);
                if analyzed.len() != 1 {
                    return Err(SpydError::InvalidArgument(format!(
                        "the synonym `{term}` analyzes into {} terms; a synonym must be one term",
                        analyzed.len()
                    )));
                }
                folded.push(analyzed[0].clone());
            }
            for term in &folded {
                let entry = table.groups.entry(term.clone()).or_default();
                for peer in &folded {
                    if peer != term && !entry.contains(peer) {
                        entry.push(peer.clone());
                    }
                }
                entry.sort();
            }
        }
        Ok(table)
    }

    /// Parse `car => automobile, motorcar` lines.
    ///
    /// The left side names the term; the right side names its equivalents,
    /// separated by commas. A line that names fewer than two terms in total is
    /// refused, because it would expand nothing.
    pub fn parse(source: &str) -> SpydResult<Synonyms> {
        let mut groups = Vec::new();
        for (number, line) in source.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let Some((left, right)) = line.split_once("=>") else {
                return Err(SpydError::InvalidArgument(format!(
                    "line {}: a synonym rule is `term => equivalent, equivalent`",
                    number + 1
                )));
            };
            let mut group = Vec::new();
            for term in std::iter::once(left).chain(right.split(',')) {
                let term = term.trim();
                if !term.is_empty() {
                    group.push(term.to_owned());
                }
            }
            groups.push(group);
        }
        Synonyms::from_groups(&groups)
    }

    /// Whether the table holds no synonym.
    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }

    /// The terms equivalent to `term`, not counting `term` itself.
    pub fn of(&self, term: &str) -> &[String] {
        self.groups
            .get(&fold(term))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    /// Expand every term of `query` with its synonyms.
    ///
    /// The expansion is one hop and order-preserving, so a query keeps its
    /// shape. A term that already appears later in the query is not added
    /// twice.
    pub fn expand(&self, query: &str) -> Vec<String> {
        let terms = fulltext::query_terms(query);
        let mut expanded: Vec<String> = Vec::with_capacity(terms.len());
        for term in terms {
            if !expanded.contains(&term) {
                expanded.push(term.clone());
            }
            for peer in self.of(&term) {
                if !expanded.contains(peer) {
                    expanded.push(peer.clone());
                }
            }
        }
        expanded
    }

    /// The terms of `query`, expanded, as the conjunction the `match`
    /// predicate tests: a document matches when every group of the query has
    /// at least one term in it.
    pub fn clauses(&self, query: &str) -> Vec<Vec<String>> {
        fulltext::query_terms(query)
            .into_iter()
            .map(|term| {
                let mut clause = vec![term.clone()];
                clause.extend(self.of(&term).iter().cloned());
                clause
            })
            .collect()
    }
}

/// Whether `text` satisfies every clause of an expanded query.
pub fn matches_clauses(text: &str, clauses: &[Vec<String>]) -> bool {
    if clauses.is_empty() {
        return false;
    }
    let analyzed: Analyzed = fulltext::analyze(text);
    clauses.iter().all(|clause| {
        clause.iter().any(|term| {
            analyzed
                .terms
                .iter()
                .any(|(candidate, _)| candidate == term)
        })
    })
}

// ------------------------------------------------------------- percolation

/// How the terms of a stored query combine.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PercolateQuery {
    /// The text of the query.
    pub text: String,
    /// Whether every term is required (`all`, the default) or any one of them
    /// (`any`).
    pub mode: MatchMode,
}

/// How a percolating query combines its terms.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MatchMode {
    /// Every term must appear.
    #[default]
    All,
    /// At least one term must appear.
    Any,
}

impl PercolateQuery {
    /// A query that requires every term.
    pub fn all(text: impl Into<String>) -> PercolateQuery {
        PercolateQuery {
            text: text.into(),
            mode: MatchMode::All,
        }
    }

    /// A query that requires any term.
    pub fn any(text: impl Into<String>) -> PercolateQuery {
        PercolateQuery {
            text: text.into(),
            mode: MatchMode::Any,
        }
    }

    /// Whether `text` satisfies the query.
    pub fn matches(&self, text: &str) -> bool {
        let terms = fulltext::query_terms(&self.text);
        if terms.is_empty() {
            return false;
        }
        let analyzed = fulltext::analyze(text);
        let holds = |term: &String| {
            analyzed
                .terms
                .iter()
                .any(|(candidate, _)| candidate == term)
        };
        match self.mode {
            MatchMode::All => terms.iter().all(holds),
            MatchMode::Any => terms.iter().any(holds),
        }
    }
}

/// The identifiers of the queries that `text` satisfies, in identifier order.
///
/// Percolation is the reverse of a search: instead of asking which documents
/// match a query, it asks which queries match a document. A stored query may
/// be any [`PercolateQuery`], so the caller keeps the association between an
/// identifier and its query.
pub fn percolate<K: Ord + Clone>(queries: &BTreeMap<K, PercolateQuery>, text: &str) -> Vec<K> {
    queries
        .iter()
        .filter(|(_, query)| query.matches(text))
        .map(|(key, _)| key.clone())
        .collect()
}

// ------------------------------------------------------------- pinning

/// A pinned result: the identity of a row and where it goes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Pin {
    /// The slot the pinned row takes, from zero.
    pub position: usize,
    /// The values that identify the row, compared with the collation of each
    /// column.
    pub key: Vec<Value>,
}

/// Reorder `rows` so that every pinned row comes first, in pin order, and the
/// rest keep their relative order.
///
/// A pin whose key names no row is ignored rather than refused: a search
/// result may legitimately hold a pin for a row that the current filter
/// excluded, and failing the whole query for it would be hostile. Two pins
/// with the same position keep their relative order, so the reordering is
/// deterministic.
pub fn pin_rows(rows: &mut Vec<Vec<Value>>, pins: &[Pin], positions: &[usize]) {
    if pins.is_empty() || rows.is_empty() || positions.is_empty() {
        return;
    }
    let mut order: Vec<Pin> = pins.to_vec();
    order.sort_by_key(|pin| pin.position);
    let mut taken = vec![false; rows.len()];
    let mut pinned: Vec<Vec<Value>> = Vec::with_capacity(order.len().min(rows.len()));
    for pin in &order {
        let found = rows.iter().enumerate().position(|(index, row)| {
            !taken[index]
                && positions.iter().all(|&position| {
                    row.get(position)
                        .zip(
                            pin.key
                                .get(positions.iter().position(|p| *p == position).unwrap_or(0)),
                        )
                        .is_some_and(|(left, right)| left == right)
                })
        });
        if let Some(index) = found {
            taken[index] = true;
            pinned.push(rows[index].clone());
        }
    }
    let count = pinned.len();
    let mut rest: Vec<Vec<Value>> = rows
        .drain(..)
        .enumerate()
        .filter_map(|(index, row)| (!taken[index]).then_some(row))
        .collect();
    pinned.append(&mut rest);
    *rows = pinned;
    debug_assert!(count <= rows.len());
}

// ------------------------------------------------------------- runtime fields

/// A field computed from a row when it is read.
///
/// A runtime field is the ordinary expression language, compiled once against
/// the columns of the source plan, and evaluated per row. It is not stored,
/// not indexed, and not visible to a write: it exists so an application can
/// sort, filter, or return a value that the schema does not hold.
#[derive(Debug, Clone)]
pub struct RuntimeField {
    /// The name the field is returned under.
    pub name: String,
    /// The expression, analyzed against the columns of the source plan.
    pub expression: Expr,
}

impl RuntimeField {
    /// The value of the field for `row`.
    pub fn eval(&self, row: &[Value], context: &Context<'_>) -> SpydResult<Value> {
        self.expression.eval(row, context)
    }
}

/// A set of runtime fields and the column they append.
#[derive(Debug, Clone, Default)]
pub struct RuntimeFields {
    fields: Vec<RuntimeField>,
}

impl RuntimeFields {
    /// Build a set of runtime fields.
    pub fn new(fields: Vec<RuntimeField>) -> RuntimeFields {
        RuntimeFields { fields }
    }

    /// Whether the set is empty.
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// The fields, in declaration order.
    pub fn fields(&self) -> &[RuntimeField] {
        &self.fields
    }

    /// Append the value of every field to `row`, after the stored columns.
    pub fn extend(&self, row: &[Value], context: &Context<'_>) -> SpydResult<Vec<Value>> {
        let mut extended = Vec::with_capacity(row.len() + self.fields.len());
        extended.extend_from_slice(row);
        for field in &self.fields {
            extended.push(field.eval(row, context)?);
        }
        Ok(extended)
    }
}

/// The value of a runtime field, evaluated against a row whose stored columns
/// are `row`.
pub fn runtime_value(expression: &Expr, row: &[Value], context: &Context<'_>) -> SpydResult<Value> {
    expression.eval(row, context)
}

/// A column of a result that holds a runtime field.
pub fn runtime_column(name: impl Into<String>, ty: crate::plan::Column) -> crate::plan::Column {
    crate::plan::Column {
        name: name.into(),
        ..ty
    }
}

/// An `Arc<str>` for a term, so a caller does not repeat the conversion.
pub fn term(value: &str) -> Arc<str> {
    Arc::from(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn highlighting_marks_only_the_query_terms() {
        let rendered = highlight(
            "The quick brown fox jumps over the lazy dog",
            "fox dog",
            &HighlightOptions::default(),
        )
        .unwrap();
        assert_eq!(
            rendered,
            "The quick brown <em>fox</em> jumps over the lazy <em>dog</em>"
        );
        // A term that the analyzer folds is matched after folding.
        let rendered = highlight("Cars and CARS", "cars", &HighlightOptions::default()).unwrap();
        assert_eq!(rendered, "<em>Cars</em> and <em>CARS</em>");
    }

    #[test]
    fn highlighting_a_punctuated_text_preserves_the_separators() {
        let text = "Hello, world! Isn't it nice?";
        let rendered = highlight(text, "world", &HighlightOptions::default()).unwrap();
        assert_eq!(rendered, "Hello, <em>world</em>! Isn't it nice?");
    }

    #[test]
    fn a_window_starts_at_the_context_of_the_first_match() {
        let text = "one two three four five six seven";
        let rendered = highlight(text, "six", &HighlightOptions::default().with_window(1)).unwrap();
        assert_eq!(rendered, "five <em>six</em> seven");
    }

    #[test]
    fn a_query_without_terms_returns_the_text_unchanged() {
        assert_eq!(
            highlight("anything at all", "", &HighlightOptions::default()).unwrap(),
            "anything at all"
        );
        assert_eq!(
            highlight("anything at all", "   ", &HighlightOptions::default()).unwrap(),
            "anything at all"
        );
    }

    #[test]
    fn highlighting_does_not_match_a_partial_word() {
        let rendered = highlight("cars carpet", "car", &HighlightOptions::default()).unwrap();
        assert_eq!(rendered, "cars carpet");
    }

    #[test]
    fn segments_name_the_position_of_each_word() {
        let segments = highlight_segments("Hello, brave new world", "brave");
        let words: Vec<_> = segments
            .iter()
            .filter(|segment| segment.position.is_some())
            .map(|segment| (segment.text.as_str(), segment.marked))
            .collect();
        assert_eq!(
            words,
            [
                ("Hello", false),
                ("brave", true),
                ("new", false),
                ("world", false)
            ]
        );
    }

    #[test]
    fn suggestions_rank_by_documents_then_by_term() {
        let documents = [
            "the quick brown fox",
            "the quick red fox",
            "a slow brown bear",
        ];
        let suggestions = suggest(documents, "b", 10);
        let terms: Vec<_> = suggestions.iter().map(|s| s.term.as_str()).collect();
        assert_eq!(terms, ["brown", "bear"]);
        assert_eq!(suggestions[0].occurrences, 2);
        assert_eq!(suggestions[0].frequency, 2);
        assert_eq!(suggestions[1].occurrences, 1);
    }

    #[test]
    fn suggestions_are_bounded_and_deterministic() {
        let documents = ["alpha beta gamma delta"];
        let first = suggest(documents, "", 10);
        assert!(first.is_empty());
        // `alpha` starts with `a`, so a prefix of `a` finds it; `beta` does
        // not.
        let first = suggest(documents, "a", 10);
        let second = suggest(documents, "a", 10);
        assert_eq!(first, second);
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].term, "alpha");
        let limited = suggest(documents, "alpha", 1);
        assert_eq!(limited.len(), 1);
        assert_eq!(suggest(documents, "zz", 10), Vec::new());
    }

    #[test]
    fn synonyms_expand_a_query_once() {
        let synonyms = Synonyms::parse("car => automobile, motorcar\n# comment\n").unwrap();
        assert_eq!(synonyms.of("car"), ["automobile", "motorcar"]);
        assert_eq!(synonyms.of("CAR"), ["automobile", "motorcar"]);
        assert_eq!(synonyms.of("automobile"), ["car", "motorcar"]);
        assert_eq!(synonyms.expand("car"), ["car", "automobile", "motorcar"]);
    }

    #[test]
    fn synonyms_do_not_expand_recursively() {
        // `a` finds `b`, and `b` finds `c`, but a query for `a` names only
        // `a` and `b`.
        let synonyms =
            Synonyms::from_groups(&[vec!["a".into(), "b".into()], vec!["b".into(), "c".into()]])
                .unwrap();
        assert_eq!(synonyms.expand("a"), ["a", "b"]);
        assert_eq!(synonyms.expand("b"), ["b", "a", "c"]);
    }

    #[test]
    fn a_synonym_clause_matches_every_equivalent() {
        let synonyms = Synonyms::parse("car => automobile").unwrap();
        let clauses = synonyms.clauses("red car");
        assert!(matches_clauses("a red automobile", &clauses));
        assert!(matches_clauses("a red car", &clauses));
        assert!(!matches_clauses("a blue automobile", &clauses));
    }

    #[test]
    fn a_synonym_group_needs_two_terms() {
        assert!(Synonyms::from_groups(&[vec!["solo".into()]]).is_err());
        assert!(Synonyms::parse("solo =>").is_err());
        assert!(Synonyms::parse("no arrow here").is_err());
    }

    #[test]
    fn percolation_answers_with_the_matching_queries_in_order() {
        let mut queries = BTreeMap::new();
        queries.insert(1u64, PercolateQuery::all("rust database"));
        queries.insert(2u64, PercolateQuery::any("python ruby"));
        queries.insert(3u64, PercolateQuery::all("rust"));
        let matched = percolate(&queries, "A Rust database written in Rust");
        assert_eq!(matched, [1, 3]);
        let matched = percolate(&queries, "A ruby script");
        assert_eq!(matched, [2]);
    }

    #[test]
    fn an_empty_query_percolates_nothing() {
        let mut queries = BTreeMap::new();
        queries.insert(1u64, PercolateQuery::all(""));
        assert!(percolate(&queries, "anything").is_empty());
    }

    #[test]
    fn pinning_moves_the_named_rows_to_the_front() {
        let mut rows = vec![
            vec![Value::I64(1)],
            vec![Value::I64(2)],
            vec![Value::I64(3)],
            vec![Value::I64(4)],
        ];
        let pins = vec![
            Pin {
                position: 1,
                key: vec![Value::I64(3)],
            },
            Pin {
                position: 0,
                key: vec![Value::I64(4)],
            },
        ];
        pin_rows(&mut rows, &pins, &[0]);
        assert_eq!(
            rows.iter().map(|row| row[0].clone()).collect::<Vec<_>>(),
            [Value::I64(4), Value::I64(3), Value::I64(1), Value::I64(2)]
        );
    }

    #[test]
    fn a_pin_for_a_missing_row_changes_nothing() {
        let mut rows = vec![vec![Value::I64(1)], vec![Value::I64(2)]];
        let before = rows.clone();
        let pins = vec![Pin {
            position: 0,
            key: vec![Value::I64(99)],
        }];
        pin_rows(&mut rows, &pins, &[0]);
        assert_eq!(rows, before);
    }

    #[test]
    fn runtime_fields_append_their_values_to_a_row() {
        let expression = Expr::Arithmetic {
            op: crate::expr::ArithmeticOp::Add,
            kind: crate::expr::Arithmetic::Signed,
            left: Box::new(Expr::Column {
                position: 0,
                collation: crate::collation::Collation::Binary,
            }),
            right: Box::new(Expr::Literal(Value::I64(10))),
        };
        let fields = RuntimeFields::new(vec![RuntimeField {
            name: "raised".to_owned(),
            expression,
        }]);
        let context = Context::new(&[], 0);
        let row = fields.extend(&[Value::I64(5)], &context).unwrap();
        assert_eq!(row, [Value::I64(5), Value::I64(15)]);
    }

    #[test]
    fn natural_highlight_and_snippet_mark_stems_diacritics_fuzzy_prefix_and_phrases() {
        assert_eq!(
            highlight_natural(
                "Cars, Café crème, running fast",
                "car cafe runs",
                &HighlightOptions::default()
            )
            .unwrap(),
            "<em>Cars</em>, <em>Café</em> crème, <em>running</em> fast"
        );
        assert_eq!(
            highlight_natural(
                "Fast database analytics engine",
                "databse~ analyt*",
                &HighlightOptions::default()
            )
            .unwrap(),
            "Fast <em>database</em> <em>analyt</em>ics engine"
        );
        assert_eq!(
            highlight_natural(
                "fox and quick brown fox jumps",
                "\"fox jumps\"",
                &HighlightOptions::default()
            )
            .unwrap(),
            "fox and quick brown <em>fox</em> <em>jumps</em>"
        );
        let snip = snippet_natural(
            "alpha beta gamma delta epsilon zeta running databases theta iota kappa",
            "database",
            36,
        )
        .unwrap();
        assert!(
            snip.contains("<em>databases</em>"),
            "unexpected snippet: {snip}"
        );
    }

    #[test]
    fn partial_highlight_and_snippet_mark_prefixes_substrings_and_wildcards() {
        assert_eq!(
            highlight_partial(
                "Fast PostgreSQL database asynchronous storage",
                "base chron stor",
                &HighlightOptions::default(),
            )
            .unwrap(),
            "Fast PostgreSQL data<em>base</em> asyn<em>chron</em>ous <em>stor</em>age"
        );
        assert_eq!(
            highlight_partial(
                "Distributed microengine written in Rust",
                "*engine r?st",
                &HighlightOptions::default(),
            )
            .unwrap(),
            "Distributed micro<em>engine</em> written in <em>Rust</em>"
        );
        assert_eq!(
            highlight_partial("alpha a apple", "a", &HighlightOptions::default()).unwrap(),
            "alpha <em>a</em> apple"
        );
        assert_eq!(
            highlight_partial("alpha a apple", "a*", &HighlightOptions::default()).unwrap(),
            "<em>a</em>lpha <em>a</em> <em>a</em>pple"
        );
        let snip = snippet_partial(
            "alpha beta gamma delta asynchronous epsilon zeta",
            "chron",
            30,
        )
        .unwrap();
        assert!(
            snip.contains("asyn<em>chron</em>ous"),
            "unexpected partial snippet: {snip}"
        );
    }

    #[test]
    fn partial_highlight_handles_unicode_ligatures_merges_custom_tags_and_long_tokens() {
        assert_eq!(
            highlight_partial("Café", "afe", &HighlightOptions::default()).unwrap(),
            "C<em>afé</em>"
        );
        assert_eq!(
            highlight_partial("Cafe\u{0301}", "afe", &HighlightOptions::default()).unwrap(),
            "C<em>afe\u{0301}</em>"
        );
        assert_eq!(
            highlight_partial("Straße", "strass", &HighlightOptions::default()).unwrap(),
            "<em>Straße</em>"
        );
        assert_eq!(
            highlight_partial("Straße", "stras", &HighlightOptions::default()).unwrap(),
            "<em>Straß</em>e"
        );
        assert_eq!(
            highlight_partial("Æther", "aeth", &HighlightOptions::default()).unwrap(),
            "<em>Æth</em>er"
        );
        assert_eq!(
            highlight_partial("database", "data base", &HighlightOptions::default()).unwrap(),
            "<em>database</em>"
        );
        assert_eq!(
            highlight_partial("database", "data tab", &HighlightOptions::default()).unwrap(),
            "<em>datab</em>ase"
        );
        assert_eq!(
            highlight_partial("ababa", "aba", &HighlightOptions::default()).unwrap(),
            "<em>ababa</em>"
        );
        assert_eq!(
            highlight_partial(
                "Databases",
                "base",
                &HighlightOptions::tags("<mark>", "</mark>")
            )
            .unwrap(),
            "Data<mark>base</mark>s"
        );
        assert_eq!(
            highlight_partial("trusting", "*r?st*", &HighlightOptions::default()).unwrap(),
            "t<em>rust</em>ing"
        );
        let long_tok = "abcdefghijklmnochronpqrstuvwxyz0123456789";
        let snip = snippet_partial(long_tok, "chron", 16).unwrap();
        assert!(
            snip.contains("<em>chron</em>") && snip.starts_with('…') && snip.ends_with('…'),
            "unexpected long-token snippet: {snip}"
        );
    }
}
