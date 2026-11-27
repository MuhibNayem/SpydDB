//! Cypher/GQL property-graph `MATCH` engine and `EXPLAIN MATCH`.
//!
//! Provides native pattern matching over collections acting as vertices and
//! directed/bidirectional edge collections (preferring `IndexKind::Graph`
//! bidirectional adjacency entries `DIR_OUT`/`DIR_IN` and falling back cleanly
//! when no graph index covers the columns or when row-level policies/masks apply).
//!
//! Supported grammar:
//! `[EXPLAIN] MATCH [p =] (a[:Coll] [{k: v, ...}])-[e[:Edge][*min..max]]->(b[:Coll] [{...}]) [, ...]
//!  [WHERE ...] RETURN [DISTINCT] <items> [ORDER BY ...] [SKIP|OFFSET n] [LIMIT n]`
//! with outgoing `->`, incoming `<-`, undirected `-[]-` / `--`, variable-length paths,
//! cycle/triangle closures, path functions `length(p)`, `hops(e)`, `nodes(p)`,
//! aggregates (`count`, `sum`, `min`, `max`, `avg`), selectivity-based anchor
//! selection, reverse-index traversal flipping (`DIR_IN`), O(1) primary-key
//! node hydration, RBAC authorization, RLS/mask enforcement, and query budgets.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use spyd_core::error::QueryError;
use spyd_core::types::datum::{DataType, Value};
use spyd_core::{SpydError, SpydResult};

use crate::analyzer::Parameters;
use crate::ast::Name;
use crate::catalog::{CollectionSchema, IndexSchema};
use crate::database::{QueryResult, ResultColumn};
use crate::exec::{Row, RowCodec, Runtime};
use crate::graph_index::PersistentGraphReader;
use crate::keys::{Direction, encode_value};
use crate::lexer::{MAX_IDENTIFIER_BYTES, MAX_QUERY_BYTES, MAX_TOKENS};
use crate::ml::GraphDirection;
use crate::plan::{Access, Plan, Scan};
use crate::token::{Parameter, Span};
use crate::types::{Number, coerce, compare, equals, sort_order, value_type};

// ------------------------------------------------------------------------- AST

#[derive(Debug, Clone, PartialEq)]
pub struct GraphMatchStatement {
    pub explain: bool,
    pub patterns: Vec<PathPattern>,
    pub where_clause: Option<MatchExpr>,
    pub distinct: bool,
    pub return_items: Vec<MatchReturnItem>,
    pub order_by: Vec<MatchSortItem>,
    pub skip: Option<MatchExpr>,
    pub limit: Option<MatchExpr>,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PathPattern {
    pub alias: Option<Name>,
    pub start: NodePattern,
    pub steps: Vec<(EdgePattern, NodePattern)>,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NodePattern {
    pub var: Option<Name>,
    pub label: Option<Name>,
    pub properties: Vec<(Name, MatchExpr)>,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub struct EdgePattern {
    pub var: Option<Name>,
    pub label: Option<Name>,
    pub min_hops: u32,
    pub max_hops: Option<u32>,
    pub var_length: bool,
    pub direction: GraphDirection,
    pub properties: Vec<(Name, MatchExpr)>,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MatchReturnItem {
    pub expr: MatchExpr,
    pub alias: Option<String>,
    pub header: String,
    pub span: Span,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MatchSortItem {
    pub expr: MatchExpr,
    pub descending: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum MatchExpr {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Param(Parameter, Span),
    Var(String, Span),
    Property(String, String, Span),
    Unary {
        op: MatchUnaryOp,
        expr: Box<MatchExpr>,
    },
    Binary {
        op: MatchBinOp,
        left: Box<MatchExpr>,
        right: Box<MatchExpr>,
    },
    IsNull {
        expr: Box<MatchExpr>,
        negated: bool,
    },
    InList {
        expr: Box<MatchExpr>,
        list: Vec<MatchExpr>,
        negated: bool,
    },
    Call {
        name: String,
        args: Vec<MatchExpr>,
        distinct: bool,
        star: bool,
        span: Span,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchUnaryOp {
    Neg,
    Not,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchBinOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Contains,
    StartsWith,
    EndsWith,
}

// ------------------------------------------------------------------ Lexical scan

/// Fast prefix check so normal SpydQL (`match | ...`) and SQL statements keep using
/// the standard pipeline parser without overhead.
pub(crate) fn looks_like_match(source: &str) -> bool {
    let mut rest = source.trim_start();
    // Skip leading `/* ... */` or `// ...` comments safely.
    loop {
        if let Some(after) = rest.strip_prefix("/*") {
            let Some(end) = after.find("*/") else {
                return false;
            };
            rest = after[end + 2..].trim_start();
        } else if let Some(after) = rest.strip_prefix("//") {
            rest = match after.find('\n') {
                Some(nl) => after[nl + 1..].trim_start(),
                None => "",
            };
        } else {
            break;
        }
    }
    let Some((first, tail)) = split_leading_word(rest) else {
        return false;
    };
    if first.eq_ignore_ascii_case("explain") {
        let tail = tail.trim_start();
        let Some((second, second_tail)) = split_leading_word(tail) else {
            return false;
        };
        return second.eq_ignore_ascii_case("match") && match_follows(second_tail);
    }
    first.eq_ignore_ascii_case("match") && match_follows(tail)
}

fn split_leading_word(s: &str) -> Option<(&str, &str)> {
    let end = s
        .bytes()
        .position(|b| !(b.is_ascii_alphanumeric() || b == b'_'))
        .unwrap_or(s.len());
    if end == 0 {
        None
    } else {
        Some((&s[..end], &s[end..]))
    }
}

fn match_follows(tail: &str) -> bool {
    let t = tail.trim_start();
    t.starts_with('(')
        || t.as_bytes()
            .first()
            .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_' || *b == b'`')
}

#[derive(Debug, Clone, PartialEq)]
enum MTokKind {
    Ident { name: String, quoted: bool },
    Int(u64),
    Float(String),
    Str(String),
    Param(Parameter),
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Comma,
    Colon,
    Dot,
    DotDot,
    Semi,
    Eq,
    EqEq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    End,
}

#[derive(Debug, Clone)]
struct MTok {
    kind: MTokKind,
    span: Span,
}

fn tokenize_match(source: &str) -> SpydResult<Vec<MTok>> {
    if source.len() > MAX_QUERY_BYTES {
        return Err(parse_err(
            source,
            0,
            format!(
                "query holds {} bytes, exceeding limit {MAX_QUERY_BYTES}",
                source.len()
            ),
        ));
    }
    let bytes = source.as_bytes();
    let mut pos = 0usize;
    let mut tokens = Vec::new();
    while pos < bytes.len() {
        let b = bytes[pos];
        if b.is_ascii_whitespace() {
            pos += 1;
            continue;
        }
        if b == b'/' && bytes.get(pos + 1) == Some(&b'/') {
            while pos < bytes.len() && bytes[pos] != b'\n' {
                pos += 1;
            }
            continue;
        }
        if b == b'/' && bytes.get(pos + 1) == Some(&b'*') {
            let start = pos;
            pos += 2;
            while pos + 1 < bytes.len() && !(bytes[pos] == b'*' && bytes[pos + 1] == b'/') {
                pos += 1;
            }
            if pos + 1 >= bytes.len() {
                return Err(parse_err(source, start, "unclosed block comment"));
            }
            pos += 2;
            continue;
        }
        let start = pos;
        let kind = match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                while pos < bytes.len()
                    && (bytes[pos].is_ascii_alphanumeric() || bytes[pos] == b'_')
                {
                    pos += 1;
                }
                let word = &source[start..pos];
                if word.len() > MAX_IDENTIFIER_BYTES {
                    return Err(parse_err(source, start, "identifier too long"));
                }
                MTokKind::Ident {
                    name: word.to_owned(),
                    quoted: false,
                }
            }
            b'`' => {
                pos += 1;
                let mut name = String::new();
                loop {
                    if pos >= bytes.len() || bytes[pos] == b'\n' {
                        return Err(parse_err(source, start, "unclosed backtick identifier"));
                    }
                    if bytes[pos] == b'`' {
                        if bytes.get(pos + 1) == Some(&b'`') {
                            name.push('`');
                            pos += 2;
                        } else {
                            pos += 1;
                            break;
                        }
                    } else {
                        let ch = source[pos..]
                            .chars()
                            .next()
                            .ok_or_else(|| parse_err(source, pos, "invalid utf-8"))?;
                        pos += ch.len_utf8();
                        name.push(ch);
                    }
                }
                if name.is_empty() || name.len() > MAX_IDENTIFIER_BYTES {
                    return Err(parse_err(source, start, "invalid quoted identifier"));
                }
                MTokKind::Ident { name, quoted: true }
            }
            b'\'' | b'"' => {
                let quote = b;
                pos += 1;
                let mut text = String::new();
                loop {
                    if pos >= bytes.len() {
                        return Err(parse_err(source, start, "unterminated string literal"));
                    }
                    if bytes[pos] == quote {
                        if bytes.get(pos + 1) == Some(&quote) && quote == b'\'' {
                            text.push('\'');
                            pos += 2;
                            continue;
                        }
                        pos += 1;
                        break;
                    }
                    if bytes[pos] == b'\\' {
                        pos += 1;
                        if pos >= bytes.len() {
                            return Err(parse_err(source, start, "unterminated escape"));
                        }
                        let ch = match bytes[pos] {
                            b'n' => '\n',
                            b'r' => '\r',
                            b't' => '\t',
                            b'0' => '\0',
                            b'\\' => '\\',
                            b'"' => '"',
                            b'\'' => '\'',
                            other => {
                                return Err(parse_err(
                                    source,
                                    pos,
                                    format!("unknown escape \\{}", other as char),
                                ));
                            }
                        };
                        pos += 1;
                        text.push(ch);
                    } else {
                        let ch = source[pos..]
                            .chars()
                            .next()
                            .ok_or_else(|| parse_err(source, pos, "invalid utf-8"))?;
                        pos += ch.len_utf8();
                        text.push(ch);
                    }
                }
                MTokKind::Str(text)
            }
            b'$' => {
                pos += 1;
                if pos < bytes.len() && bytes[pos].is_ascii_digit() {
                    let ds = pos;
                    while pos < bytes.len() && bytes[pos].is_ascii_digit() {
                        pos += 1;
                    }
                    let idx: u32 = source[ds..pos]
                        .parse()
                        .ok()
                        .filter(|v| (1..=65_535).contains(v))
                        .ok_or_else(|| parse_err(source, start, "invalid positional parameter"))?;
                    MTokKind::Param(Parameter::Positional(idx))
                } else if pos < bytes.len()
                    && (bytes[pos].is_ascii_alphabetic() || bytes[pos] == b'_')
                {
                    let ns = pos;
                    while pos < bytes.len()
                        && (bytes[pos].is_ascii_alphanumeric() || bytes[pos] == b'_')
                    {
                        pos += 1;
                    }
                    let name = &source[ns..pos];
                    if name.len() > MAX_IDENTIFIER_BYTES {
                        return Err(parse_err(source, start, "parameter name too long"));
                    }
                    MTokKind::Param(Parameter::Named(name.to_owned()))
                } else {
                    return Err(parse_err(
                        source,
                        start,
                        "expected parameter name or number",
                    ));
                }
            }
            b'0'..=b'9' => {
                let mut is_float = false;
                while pos < bytes.len() && bytes[pos].is_ascii_digit() {
                    pos += 1;
                }
                if bytes.get(pos) == Some(&b'.')
                    && bytes.get(pos + 1).is_some_and(u8::is_ascii_digit)
                {
                    is_float = true;
                    pos += 1;
                    while pos < bytes.len() && bytes[pos].is_ascii_digit() {
                        pos += 1;
                    }
                }
                if matches!(bytes.get(pos), Some(b'e' | b'E'))
                    && (bytes.get(pos + 1).is_some_and(u8::is_ascii_digit)
                        || (matches!(bytes.get(pos + 1), Some(b'+' | b'-'))
                            && bytes.get(pos + 2).is_some_and(u8::is_ascii_digit)))
                {
                    is_float = true;
                    pos += 1;
                    if matches!(bytes[pos], b'+' | b'-') {
                        pos += 1;
                    }
                    while pos < bytes.len() && bytes[pos].is_ascii_digit() {
                        pos += 1;
                    }
                }
                let raw = &source[start..pos];
                if is_float {
                    MTokKind::Float(raw.to_owned())
                } else {
                    let val: u64 = raw
                        .parse()
                        .map_err(|_| parse_err(source, start, "integer out of 64-bit range"))?;
                    MTokKind::Int(val)
                }
            }
            b'(' => {
                pos += 1;
                MTokKind::LParen
            }
            b')' => {
                pos += 1;
                MTokKind::RParen
            }
            b'[' => {
                pos += 1;
                MTokKind::LBracket
            }
            b']' => {
                pos += 1;
                MTokKind::RBracket
            }
            b'{' => {
                pos += 1;
                MTokKind::LBrace
            }
            b'}' => {
                pos += 1;
                MTokKind::RBrace
            }
            b',' => {
                pos += 1;
                MTokKind::Comma
            }
            b':' => {
                pos += 1;
                MTokKind::Colon
            }
            b';' => {
                pos += 1;
                MTokKind::Semi
            }
            b'.' => {
                if bytes.get(pos + 1) == Some(&b'.') {
                    pos += 2;
                    MTokKind::DotDot
                } else {
                    pos += 1;
                    MTokKind::Dot
                }
            }
            b'=' => {
                if bytes.get(pos + 1) == Some(&b'=') {
                    pos += 2;
                    MTokKind::EqEq
                } else {
                    pos += 1;
                    MTokKind::Eq
                }
            }
            b'!' if bytes.get(pos + 1) == Some(&b'=') => {
                pos += 2;
                MTokKind::Ne
            }
            b'<' => match bytes.get(pos + 1) {
                Some(b'=') => {
                    pos += 2;
                    MTokKind::Le
                }
                Some(b'>') => {
                    pos += 2;
                    MTokKind::Ne
                }
                _ => {
                    pos += 1;
                    MTokKind::Lt
                }
            },
            b'>' => {
                if bytes.get(pos + 1) == Some(&b'=') {
                    pos += 2;
                    MTokKind::Ge
                } else {
                    pos += 1;
                    MTokKind::Gt
                }
            }
            b'+' => {
                pos += 1;
                MTokKind::Plus
            }
            b'-' => {
                pos += 1;
                MTokKind::Minus
            }
            b'*' => {
                pos += 1;
                MTokKind::Star
            }
            b'/' => {
                pos += 1;
                MTokKind::Slash
            }
            b'%' => {
                pos += 1;
                MTokKind::Percent
            }
            other => {
                return Err(parse_err(
                    source,
                    start,
                    format!("unexpected character `{}` in MATCH query", other as char),
                ));
            }
        };
        tokens.push(MTok {
            kind,
            span: Span::new(start, pos),
        });
        if tokens.len() > MAX_TOKENS {
            return Err(parse_err(source, pos, "too many tokens in MATCH query"));
        }
    }
    tokens.push(MTok {
        kind: MTokKind::End,
        span: Span::new(source.len(), source.len()),
    });
    Ok(tokens)
}

fn parse_err(source: &str, position: usize, message: impl Into<String>) -> SpydError {
    let (line, col) = Span::new(position, position).line_and_column(source);
    QueryError::ParseError {
        position,
        message: format!("line {line}, column {col}: {}", message.into()),
    }
    .into()
}

// ---------------------------------------------------------------------- Parser

struct MatchParser<'a> {
    source: &'a str,
    tokens: Vec<MTok>,
    pos: usize,
    depth: usize,
}

impl<'a> MatchParser<'a> {
    fn peek(&self) -> &MTok {
        self.tokens
            .get(self.pos)
            .unwrap_or_else(|| self.tokens.last().expect("End token"))
    }

    fn peek_at(&self, offset: usize) -> &MTok {
        self.tokens
            .get(self.pos + offset)
            .unwrap_or_else(|| self.tokens.last().expect("End token"))
    }

    fn advance(&mut self) -> &MTok {
        let tok = &self.tokens[self.pos.min(self.tokens.len() - 1)];
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
        tok
    }

    fn at(&self, kind: &MTokKind) -> bool {
        &self.peek().kind == kind
    }

    fn eat(&mut self, kind: &MTokKind) -> bool {
        if self.at(kind) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn at_kw(&self, word: &str) -> bool {
        matches!(
            &self.peek().kind,
            MTokKind::Ident { name, quoted: false } if name.eq_ignore_ascii_case(word)
        )
    }

    fn eat_kw(&mut self, word: &str) -> bool {
        if self.at_kw(word) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, word: &str) -> SpydResult<Span> {
        if self.at_kw(word) {
            let s = self.peek().span;
            self.advance();
            Ok(s)
        } else {
            Err(parse_err(
                self.source,
                self.peek().span.start,
                format!("expected `{word}`"),
            ))
        }
    }

    fn expect(&mut self, kind: &MTokKind, what: &str) -> SpydResult<Span> {
        if self.at(kind) {
            let s = self.peek().span;
            self.advance();
            Ok(s)
        } else {
            Err(parse_err(
                self.source,
                self.peek().span.start,
                format!("expected {what}"),
            ))
        }
    }

    fn ident(&mut self, what: &str) -> SpydResult<Name> {
        match &self.peek().kind {
            MTokKind::Ident { name, .. } => {
                let name = name.clone();
                let span = self.peek().span;
                self.advance();
                Ok(Name::new(name, span))
            }
            _ => Err(parse_err(
                self.source,
                self.peek().span.start,
                format!("expected {what}"),
            )),
        }
    }

    fn object_name(&mut self, what: &str) -> SpydResult<Name> {
        let first = self.ident(what)?;
        if self.eat(&MTokKind::Dot) {
            let second = self.ident(what)?;
            let span = first.span.to(second.span);
            Ok(Name::qualified(first, second.value, span))
        } else {
            Ok(first)
        }
    }

    fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> SpydResult<T>) -> SpydResult<T> {
        if self.depth >= crate::parser::MAX_NESTING {
            return Err(parse_err(
                self.source,
                self.peek().span.start,
                "MATCH expression exceeds nesting limit",
            ));
        }
        self.depth += 1;
        let out = f(self);
        self.depth -= 1;
        out
    }

    fn statement(&mut self) -> SpydResult<GraphMatchStatement> {
        let start = self.peek().span;
        let explain = self.eat_kw("explain");
        self.expect_kw("match")?;

        let mut patterns = vec![self.path_pattern()?];
        while self.eat(&MTokKind::Comma) {
            patterns.push(self.path_pattern()?);
        }

        let where_clause = if self.eat_kw("where") {
            Some(self.expr()?)
        } else {
            None
        };

        self.expect_kw("return")?;
        let distinct = self.eat_kw("distinct");
        let mut return_items = vec![self.return_item()?];
        while self.eat(&MTokKind::Comma) {
            return_items.push(self.return_item()?);
        }

        let mut order_by = Vec::new();
        if self.eat_kw("order") {
            self.expect_kw("by")?;
            loop {
                let expr = self.expr()?;
                let descending = if self.eat_kw("desc") {
                    true
                } else {
                    let _ = self.eat_kw("asc");
                    false
                };
                order_by.push(MatchSortItem { expr, descending });
                if !self.eat(&MTokKind::Comma) {
                    break;
                }
            }
        }

        let mut skip = None;
        let mut limit = None;
        loop {
            if (self.eat_kw("skip") || self.eat_kw("offset")) && skip.is_none() {
                skip = Some(self.expr()?);
            } else if self.eat_kw("limit") && limit.is_none() {
                limit = Some(self.expr()?);
            } else {
                break;
            }
        }

        let _ = self.eat(&MTokKind::Semi);
        if !self.at(&MTokKind::End) {
            return Err(parse_err(
                self.source,
                self.peek().span.start,
                "unexpected trailing tokens after MATCH statement",
            ));
        }
        Ok(GraphMatchStatement {
            explain,
            patterns,
            where_clause,
            distinct,
            return_items,
            order_by,
            skip,
            limit,
            span: start.to(self.peek().span),
        })
    }

    fn path_pattern(&mut self) -> SpydResult<PathPattern> {
        let start_span = self.peek().span;
        let alias = if matches!(self.peek().kind, MTokKind::Ident { .. })
            && matches!(self.peek_at(1).kind, MTokKind::Eq)
        {
            let name = self.ident("path alias")?;
            self.advance();
            Some(name)
        } else {
            None
        };
        let start = self.node_pattern()?;
        let mut steps = Vec::new();
        while self.starts_edge() {
            let edge = self.edge_pattern()?;
            let node = self.node_pattern()?;
            steps.push((edge, node));
        }
        let end_span = steps.last().map_or(start.span, |(_, node)| node.span);
        Ok(PathPattern {
            alias,
            start,
            steps,
            span: start_span.to(end_span),
        })
    }

    fn starts_edge(&self) -> bool {
        matches!(self.peek().kind, MTokKind::Minus)
            || (matches!(self.peek().kind, MTokKind::Lt)
                && matches!(self.peek_at(1).kind, MTokKind::Minus))
    }

    fn node_pattern(&mut self) -> SpydResult<NodePattern> {
        let start = self.expect(&MTokKind::LParen, "`(` starting node pattern")?;
        let var = if matches!(self.peek().kind, MTokKind::Ident { .. }) {
            Some(self.ident("node variable")?)
        } else {
            None
        };
        let label = if self.eat(&MTokKind::Colon) {
            Some(self.object_name("collection label")?)
        } else {
            None
        };
        let properties = self.property_map()?;
        let end = self.expect(&MTokKind::RParen, "`)` closing node pattern")?;
        Ok(NodePattern {
            var,
            label,
            properties,
            span: start.to(end),
        })
    }

    fn property_map(&mut self) -> SpydResult<Vec<(Name, MatchExpr)>> {
        if !self.eat(&MTokKind::LBrace) {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        if !self.at(&MTokKind::RBrace) {
            loop {
                let key = self.ident("property name")?;
                self.expect(&MTokKind::Colon, "`:`")?;
                let val = self.expr()?;
                out.push((key, val));
                if !self.eat(&MTokKind::Comma) {
                    break;
                }
                if self.at(&MTokKind::RBrace) {
                    break;
                }
            }
        }
        self.expect(&MTokKind::RBrace, "`}`")?;
        Ok(out)
    }

    fn edge_pattern(&mut self) -> SpydResult<EdgePattern> {
        let start = self.peek().span;
        let has_left = self.eat(&MTokKind::Lt);
        self.expect(&MTokKind::Minus, "`-`")?;
        let mut var = None;
        let mut label = None;
        let mut min_hops = 1u32;
        let mut max_hops = Some(1u32);
        let mut var_length = false;
        let mut properties = Vec::new();
        if self.eat(&MTokKind::LBracket) {
            if matches!(self.peek().kind, MTokKind::Ident { .. }) {
                var = Some(self.ident("edge variable")?)
            }
            if self.eat(&MTokKind::Colon) {
                label = Some(self.object_name("edge collection label")?);
            }
            if self.eat(&MTokKind::Star) {
                var_length = true;
                if let MTokKind::Int(n) = self.peek().kind {
                    self.advance();
                    let min_v = u32::try_from(n).unwrap_or(u32::MAX);
                    min_hops = min_v;
                    if self.eat(&MTokKind::DotDot) {
                        if let MTokKind::Int(m) = self.peek().kind {
                            self.advance();
                            max_hops = Some(u32::try_from(m).unwrap_or(u32::MAX));
                        } else {
                            max_hops = None;
                        }
                    } else {
                        max_hops = Some(min_v);
                    }
                } else if self.eat(&MTokKind::DotDot) {
                    min_hops = 1;
                    if let MTokKind::Int(m) = self.peek().kind {
                        self.advance();
                        max_hops = Some(u32::try_from(m).unwrap_or(u32::MAX));
                    } else {
                        max_hops = None;
                    }
                } else {
                    min_hops = 1;
                    max_hops = None;
                }
            }
            properties = self.property_map()?;
            self.expect(&MTokKind::RBracket, "`]`")?;
        }
        self.expect(&MTokKind::Minus, "`-`")?;
        let has_right = self.eat(&MTokKind::Gt);
        let direction = match (has_left, has_right) {
            (true, false) => GraphDirection::Incoming,
            (false, true) => GraphDirection::Outgoing,
            (false, false) => GraphDirection::Both,
            (true, true) => {
                return Err(parse_err(
                    self.source,
                    start.start,
                    "bidirectional arrow `<-...->` is invalid; use `-...->`, `<-...-`, or `-...-`",
                ));
            }
        };
        let end = self.peek().span;
        Ok(EdgePattern {
            var,
            label,
            min_hops,
            max_hops,
            var_length,
            direction,
            properties,
            span: start.to(end),
        })
    }

    fn return_item(&mut self) -> SpydResult<MatchReturnItem> {
        let start = self.peek().span;
        let expr = self.expr()?;
        let default_header = self.source[start.start..self.peek().span.start]
            .trim()
            .to_owned();
        let alias = if self.eat_kw("as") {
            Some(self.ident("column alias")?.value)
        } else {
            None
        };
        let header = alias.clone().unwrap_or_else(|| match &expr {
            MatchExpr::Property(v, f, _) => format!("{v}.{f}"),
            MatchExpr::Var(v, _) => v.clone(),
            _ if !default_header.is_empty() => default_header,
            _ => "col".to_owned(),
        });
        Ok(MatchReturnItem {
            expr,
            alias,
            header,
            span: start.to(self.peek().span),
        })
    }

    fn expr(&mut self) -> SpydResult<MatchExpr> {
        self.nested(|p| p.or_expr())
    }

    fn or_expr(&mut self) -> SpydResult<MatchExpr> {
        let mut left = self.and_expr()?;
        while self.eat_kw("or") {
            let right = self.and_expr()?;
            left = MatchExpr::Binary {
                op: MatchBinOp::Or,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn and_expr(&mut self) -> SpydResult<MatchExpr> {
        let mut left = self.not_expr()?;
        while self.eat_kw("and") {
            let right = self.not_expr()?;
            left = MatchExpr::Binary {
                op: MatchBinOp::And,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn not_expr(&mut self) -> SpydResult<MatchExpr> {
        if self.eat_kw("not") {
            let inner = self.not_expr()?;
            Ok(MatchExpr::Unary {
                op: MatchUnaryOp::Not,
                expr: Box::new(inner),
            })
        } else {
            self.compare_expr()
        }
    }

    fn compare_expr(&mut self) -> SpydResult<MatchExpr> {
        let left = self.add_expr()?;
        if self.eat_kw("is") {
            let negated = self.eat_kw("not");
            self.expect_kw("null")?;
            return Ok(MatchExpr::IsNull {
                expr: Box::new(left),
                negated,
            });
        }
        if self.at_kw("not")
            && matches!(&self.peek_at(1).kind, MTokKind::Ident { name, quoted: false } if name.eq_ignore_ascii_case("in"))
        {
            self.advance();
            self.advance();
            let list = self.in_list()?;
            return Ok(MatchExpr::InList {
                expr: Box::new(left),
                list,
                negated: true,
            });
        }
        if self.eat_kw("in") {
            let list = self.in_list()?;
            return Ok(MatchExpr::InList {
                expr: Box::new(left),
                list,
                negated: false,
            });
        }
        let op = if self.eat(&MTokKind::EqEq) || self.eat(&MTokKind::Eq) {
            Some(MatchBinOp::Eq)
        } else if self.eat(&MTokKind::Ne) {
            Some(MatchBinOp::Ne)
        } else if self.eat(&MTokKind::Lt) {
            Some(MatchBinOp::Lt)
        } else if self.eat(&MTokKind::Le) {
            Some(MatchBinOp::Le)
        } else if self.eat(&MTokKind::Gt) {
            Some(MatchBinOp::Gt)
        } else if self.eat(&MTokKind::Ge) {
            Some(MatchBinOp::Ge)
        } else if self.eat_kw("contains") {
            Some(MatchBinOp::Contains)
        } else if self.eat_kw("starts") {
            self.expect_kw("with")?;
            Some(MatchBinOp::StartsWith)
        } else if self.eat_kw("ends") {
            self.expect_kw("with")?;
            Some(MatchBinOp::EndsWith)
        } else {
            None
        };
        if let Some(op) = op {
            let right = self.add_expr()?;
            Ok(MatchExpr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            })
        } else {
            Ok(left)
        }
    }

    fn in_list(&mut self) -> SpydResult<Vec<MatchExpr>> {
        self.expect(&MTokKind::LBracket, "`[`")?;
        let mut items = Vec::new();
        if !self.at(&MTokKind::RBracket) {
            loop {
                items.push(self.expr()?);
                if !self.eat(&MTokKind::Comma) {
                    break;
                }
            }
        }
        self.expect(&MTokKind::RBracket, "`]`")?;
        Ok(items)
    }

    fn add_expr(&mut self) -> SpydResult<MatchExpr> {
        let mut left = self.mul_expr()?;
        loop {
            let op = if self.eat(&MTokKind::Plus) {
                MatchBinOp::Add
            } else if self.eat(&MTokKind::Minus) {
                MatchBinOp::Sub
            } else {
                break;
            };
            let right = self.mul_expr()?;
            left = MatchExpr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn mul_expr(&mut self) -> SpydResult<MatchExpr> {
        let mut left = self.unary_expr()?;
        loop {
            let op = if self.eat(&MTokKind::Star) {
                MatchBinOp::Mul
            } else if self.eat(&MTokKind::Slash) {
                MatchBinOp::Div
            } else if self.eat(&MTokKind::Percent) {
                MatchBinOp::Mod
            } else {
                break;
            };
            let right = self.unary_expr()?;
            left = MatchExpr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn unary_expr(&mut self) -> SpydResult<MatchExpr> {
        if self.eat(&MTokKind::Minus) {
            let expr = self.unary_expr()?;
            Ok(MatchExpr::Unary {
                op: MatchUnaryOp::Neg,
                expr: Box::new(expr),
            })
        } else {
            self.primary()
        }
    }

    fn primary(&mut self) -> SpydResult<MatchExpr> {
        let tok = self.peek().clone();
        match &tok.kind {
            MTokKind::LParen => {
                self.advance();
                let inner = self.expr()?;
                self.expect(&MTokKind::RParen, "`)`")?;
                Ok(inner)
            }
            MTokKind::Int(v) => {
                let v = *v;
                self.advance();
                let signed = i64::try_from(v).map_err(|_| {
                    parse_err(
                        self.source,
                        tok.span.start,
                        "integer out of signed 64-bit range",
                    )
                })?;
                Ok(MatchExpr::Int(signed))
            }
            MTokKind::Float(s) => {
                let s = s.clone();
                self.advance();
                let f: f64 = s.parse().map_err(|_| {
                    parse_err(self.source, tok.span.start, "invalid floating literal")
                })?;
                Ok(MatchExpr::Float(f))
            }
            MTokKind::Str(s) => {
                let s = s.clone();
                self.advance();
                Ok(MatchExpr::Str(s))
            }
            MTokKind::Param(p) => {
                let p = p.clone();
                self.advance();
                Ok(MatchExpr::Param(p, tok.span))
            }
            MTokKind::Ident { name, quoted } => {
                let name = name.clone();
                let quoted = *quoted;
                self.advance();
                if !quoted && name.eq_ignore_ascii_case("null") {
                    return Ok(MatchExpr::Null);
                }
                if !quoted && name.eq_ignore_ascii_case("true") {
                    return Ok(MatchExpr::Bool(true));
                }
                if !quoted && name.eq_ignore_ascii_case("false") {
                    return Ok(MatchExpr::Bool(false));
                }
                if self.eat(&MTokKind::LParen) {
                    let mut star = false;
                    let mut distinct = false;
                    let mut args = Vec::new();
                    if self.eat(&MTokKind::Star) {
                        star = true;
                    } else if !self.at(&MTokKind::RParen) {
                        distinct = self.eat_kw("distinct");
                        loop {
                            args.push(self.expr()?);
                            if !self.eat(&MTokKind::Comma) {
                                break;
                            }
                        }
                    }
                    let end = self.expect(&MTokKind::RParen, "`)`")?;
                    return Ok(MatchExpr::Call {
                        name: name.to_ascii_lowercase(),
                        args,
                        distinct,
                        star,
                        span: tok.span.to(end),
                    });
                }
                if self.eat(&MTokKind::Dot) {
                    let field = self.ident("property name")?;
                    let span = tok.span.to(field.span);
                    return Ok(MatchExpr::Property(name, field.value, span));
                }
                Ok(MatchExpr::Var(name, tok.span))
            }
            _ => Err(parse_err(
                self.source,
                tok.span.start,
                "expected expression in MATCH clause",
            )),
        }
    }
}

/// Parse `[EXPLAIN] MATCH ...` source text into [`GraphMatchStatement`].
pub fn parse_match(source: &str) -> SpydResult<GraphMatchStatement> {
    let tokens = tokenize_match(source)?;
    let mut parser = MatchParser {
        source,
        tokens,
        pos: 0,
        depth: 0,
    };
    parser.statement()
}

// ------------------------------------------------------------------ Analyzed

#[derive(Debug, Clone)]
pub struct BoundGraphMatch {
    pub explain: bool,
    pub nodes: Vec<BoundNodeVar>,
    pub edges: Vec<BoundEdgeStep>,
    pub paths: Vec<BoundPathAlias>,
    pub where_predicates: Vec<BoundExpr>,
    pub distinct: bool,
    pub return_items: Vec<BoundReturnItem>,
    pub order_by: Vec<(BoundExpr, bool)>,
    pub skip: Option<BoundExpr>,
    pub limit: Option<BoundExpr>,
    pub plan_steps: Vec<ExecStep>,
    pub explain_rows: Vec<ExplainRow>,
    pub is_aggregate: bool,
}

#[derive(Debug, Clone)]
pub struct BoundNodeVar {
    pub var: String,
    pub collection: Arc<CollectionSchema>,
    pub scan: Scan,
    pub single_pk_pos: Option<usize>,
    pub pk_positions: Vec<usize>,
    pub has_policy: bool,
    pub local_preds: Vec<BoundExpr>,
    pub selectivity_tier: u8,
    pub selectivity_detail: String,
    /// Equality constraints on `pk` fields in order if `tier == 1`.
    pub pk_eq_exprs: Vec<(usize, BoundExpr)>,
    /// Leading indexed field equality if `tier == 2`.
    pub indexed_eq: Option<(IndexSchema, usize, BoundExpr)>,
}

#[derive(Debug, Clone)]
pub struct BoundEdgeStep {
    pub var: String,
    pub from_var_idx: usize,
    pub to_var_idx: usize,
    pub collection: Arc<CollectionSchema>,
    pub scan: Scan,
    pub has_policy: bool,
    pub graph_index: Option<IndexSchema>,
    pub from_pos: usize,
    pub to_pos: usize,
    pub weight_pos: Option<usize>,
    pub needs_full_row: bool,
    pub min_hops: u32,
    pub max_hops: Option<u32>,
    pub var_length: bool,
    pub direction: GraphDirection,
    pub local_preds: Vec<BoundExpr>,
}

#[derive(Debug, Clone)]
pub struct BoundPathAlias {
    pub alias: String,
    pub edge_indices: Vec<usize>,
    pub node_indices: Vec<usize>,
}

#[derive(Debug, Clone)]
pub struct BoundReturnItem {
    pub expr: BoundExpr,
    pub header: String,
    pub data_type: DataType,
}

#[derive(Debug, Clone)]
pub enum ExecStep {
    Anchor {
        node_idx: usize,
    },
    Expand {
        edge_idx: usize,
        from_bound_var: usize,
        target_var: usize,
        effective_dir: GraphDirection,
    },
    VerifyEdge {
        edge_idx: usize,
    },
}

#[derive(Debug, Clone)]
pub struct ExplainRow {
    pub step: u64,
    pub operation: String,
    pub target: String,
    pub direction: String,
    pub access: String,
    pub detail: String,
}

#[derive(Debug, Clone)]
pub enum BoundExpr {
    Literal(Value),
    Param {
        slot: usize,
    },
    NodeProp {
        node_idx: usize,
        field_pos: usize,
        data_type: DataType,
    },
    NodeSelf {
        node_idx: usize,
        pk_positions: Vec<usize>,
    },
    EdgeProp {
        edge_idx: usize,
        field_pos: usize,
    },
    EdgeHops {
        edge_idx: usize,
    },
    PathLength {
        path_idx: usize,
    },
    PathNodes {
        path_idx: usize,
    },
    Unary {
        op: MatchUnaryOp,
        expr: Box<BoundExpr>,
    },
    Binary {
        op: MatchBinOp,
        left: Box<BoundExpr>,
        right: Box<BoundExpr>,
    },
    IsNull {
        expr: Box<BoundExpr>,
        negated: bool,
    },
    InList {
        expr: Box<BoundExpr>,
        list: Vec<BoundExpr>,
        negated: bool,
    },
    ScalarCall {
        name: String,
        args: Vec<BoundExpr>,
    },
    Agg {
        kind: AggKind,
        arg: Option<Box<BoundExpr>>,
        distinct: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggKind {
    CountStar,
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

// ------------------------------------------------------------------ Analyzer

struct AnalyzeCtx<'a> {
    source: &'a str,
    nodes: &'a [BoundNodeVar],
    edges: &'a [BoundEdgeStep],
    paths: &'a [BoundPathAlias],
    parameters: &'a mut Parameters,
}

impl AnalyzeCtx<'_> {
    fn register_param(&mut self, p: &Parameter, span: Span) -> SpydResult<usize> {
        let slot = match p {
            Parameter::Positional(pos) => {
                if !self.parameters.named.is_empty() {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        "cannot mix named and positional parameters",
                    ));
                }
                let p = *pos as usize;
                if p == 0 {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        "parameter numbers start at $1",
                    ));
                }
                self.parameters.positional = self.parameters.positional.max(p);
                p - 1
            }
            Parameter::Named(name) => {
                if self.parameters.positional > 0 {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        "cannot mix named and positional parameters",
                    ));
                }
                if let Some(i) = self.parameters.named.iter().position(|n| n == name) {
                    i
                } else {
                    self.parameters.named.push(name.clone());
                    self.parameters.named.len() - 1
                }
            }
        };
        Ok(slot)
    }

    fn bind_expr(
        &mut self,
        expr: &MatchExpr,
        allow_agg: bool,
    ) -> SpydResult<(BoundExpr, DataType)> {
        match expr {
            MatchExpr::Null => Ok((BoundExpr::Literal(Value::Null), DataType::Bool)),
            MatchExpr::Bool(b) => Ok((BoundExpr::Literal(Value::Bool(*b)), DataType::Bool)),
            MatchExpr::Int(i) => Ok((BoundExpr::Literal(Value::I64(*i)), DataType::I64)),
            MatchExpr::Float(f) => Ok((BoundExpr::Literal(Value::F64(*f)), DataType::F64)),
            MatchExpr::Str(s) => Ok((
                BoundExpr::Literal(Value::Text(Arc::from(s.as_str()))),
                DataType::Text,
            )),
            MatchExpr::Param(p, span) => {
                let slot = self.register_param(p, *span)?;
                Ok((BoundExpr::Param { slot }, DataType::Text))
            }
            MatchExpr::Var(name, span) => {
                if let Some((idx, node)) =
                    self.nodes.iter().enumerate().find(|(_, n)| n.var == *name)
                {
                    let ty = if node.pk_positions.len() == 1 {
                        node.scan.columns[node.pk_positions[0]].ty.data_type()
                    } else {
                        DataType::Text
                    };
                    return Ok((
                        BoundExpr::NodeSelf {
                            node_idx: idx,
                            pk_positions: node.pk_positions.clone(),
                        },
                        ty,
                    ));
                }
                Err(parse_err(
                    self.source,
                    span.start,
                    format!("unknown variable `{name}` in MATCH expression"),
                ))
            }
            MatchExpr::Property(var, field, span) => {
                if let Some((idx, node)) =
                    self.nodes.iter().enumerate().find(|(_, n)| n.var == *var)
                {
                    let Some(pos) = node.scan.columns.iter().position(|c| c.name == *field) else {
                        return Err(parse_err(
                            self.source,
                            span.start,
                            format!("node `{}` has no field `{field}`", node.collection.name),
                        ));
                    };
                    let dt = node.scan.columns[pos].ty.data_type();
                    return Ok((
                        BoundExpr::NodeProp {
                            node_idx: idx,
                            field_pos: pos,
                            data_type: dt.clone(),
                        },
                        dt,
                    ));
                }
                if let Some((idx, edge)) =
                    self.edges.iter().enumerate().find(|(_, e)| e.var == *var)
                {
                    if edge.var_length {
                        return Err(parse_err(
                            self.source,
                            span.start,
                            format!(
                                "variable-length edge `{var}` has no single property `{field}`; use hops({var})"
                            ),
                        ));
                    }
                    let Some(pos) = edge.scan.columns.iter().position(|c| c.name == *field) else {
                        return Err(parse_err(
                            self.source,
                            span.start,
                            format!("edge `{}` has no field `{field}`", edge.collection.name),
                        ));
                    };
                    let dt = edge.scan.columns[pos].ty.data_type();
                    return Ok((
                        BoundExpr::EdgeProp {
                            edge_idx: idx,
                            field_pos: pos,
                        },
                        dt,
                    ));
                }
                Err(parse_err(
                    self.source,
                    span.start,
                    format!("unknown variable `{var}` in `{var}.{field}`"),
                ))
            }
            MatchExpr::Unary { op, expr } => {
                let (inner, ty) = self.bind_expr(expr, allow_agg)?;
                let out_ty = match op {
                    MatchUnaryOp::Not => DataType::Bool,
                    MatchUnaryOp::Neg => ty,
                };
                Ok((
                    BoundExpr::Unary {
                        op: *op,
                        expr: Box::new(inner),
                    },
                    out_ty,
                ))
            }
            MatchExpr::Binary { op, left, right } => {
                let (l, l_ty) = self.bind_expr(left, allow_agg)?;
                let (r, r_ty) = self.bind_expr(right, allow_agg)?;
                let out_ty = match op {
                    MatchBinOp::Eq
                    | MatchBinOp::Ne
                    | MatchBinOp::Lt
                    | MatchBinOp::Le
                    | MatchBinOp::Gt
                    | MatchBinOp::Ge
                    | MatchBinOp::And
                    | MatchBinOp::Or
                    | MatchBinOp::Contains
                    | MatchBinOp::StartsWith
                    | MatchBinOp::EndsWith => DataType::Bool,
                    MatchBinOp::Add
                    | MatchBinOp::Sub
                    | MatchBinOp::Mul
                    | MatchBinOp::Div
                    | MatchBinOp::Mod => {
                        if matches!(l_ty, DataType::F64 | DataType::F32)
                            || matches!(r_ty, DataType::F64 | DataType::F32)
                            || matches!(op, MatchBinOp::Div)
                        {
                            DataType::F64
                        } else {
                            l_ty
                        }
                    }
                };
                Ok((
                    BoundExpr::Binary {
                        op: *op,
                        left: Box::new(l),
                        right: Box::new(r),
                    },
                    out_ty,
                ))
            }
            MatchExpr::IsNull { expr, negated } => {
                let (inner, _) = self.bind_expr(expr, allow_agg)?;
                Ok((
                    BoundExpr::IsNull {
                        expr: Box::new(inner),
                        negated: *negated,
                    },
                    DataType::Bool,
                ))
            }
            MatchExpr::InList {
                expr,
                list,
                negated,
            } => {
                let (inner, _) = self.bind_expr(expr, allow_agg)?;
                let mut bound_list = Vec::with_capacity(list.len());
                for item in list {
                    bound_list.push(self.bind_expr(item, allow_agg)?.0);
                }
                Ok((
                    BoundExpr::InList {
                        expr: Box::new(inner),
                        list: bound_list,
                        negated: *negated,
                    },
                    DataType::Bool,
                ))
            }
            MatchExpr::Call {
                name,
                args,
                distinct,
                star,
                span,
            } => self.bind_call(name, args, *distinct, *star, *span, allow_agg),
        }
    }

    fn bind_call(
        &mut self,
        name: &str,
        args: &[MatchExpr],
        distinct: bool,
        star: bool,
        span: Span,
        allow_agg: bool,
    ) -> SpydResult<(BoundExpr, DataType)> {
        match name {
            "length" => {
                if args.len() != 1 || star {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        "`length(p)` expects 1 path variable",
                    ));
                }
                let MatchExpr::Var(p, s) = &args[0] else {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        "`length(p)` expects a path alias",
                    ));
                };
                let Some(path_idx) = self.paths.iter().position(|pa| pa.alias == *p) else {
                    return Err(parse_err(
                        self.source,
                        s.start,
                        format!("unknown path alias `{p}`"),
                    ));
                };
                Ok((BoundExpr::PathLength { path_idx }, DataType::U64))
            }
            "nodes" => {
                if args.len() != 1 || star {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        "`nodes(p)` expects 1 path variable",
                    ));
                }
                let MatchExpr::Var(p, s) = &args[0] else {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        "`nodes(p)` expects a path alias",
                    ));
                };
                let Some(path_idx) = self.paths.iter().position(|pa| pa.alias == *p) else {
                    return Err(parse_err(
                        self.source,
                        s.start,
                        format!("unknown path alias `{p}`"),
                    ));
                };
                let elem_ty = self.paths[path_idx]
                    .node_indices
                    .first()
                    .and_then(|&ni| {
                        self.nodes[ni]
                            .pk_positions
                            .first()
                            .map(|&p| self.nodes[ni].scan.columns[p].ty.data_type())
                    })
                    .unwrap_or(DataType::Text);
                Ok((
                    BoundExpr::PathNodes { path_idx },
                    DataType::Array {
                        element: Box::new(elem_ty),
                    },
                ))
            }
            "hops" => {
                if args.len() != 1 || star {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        "`hops(e)` expects 1 edge variable",
                    ));
                }
                let MatchExpr::Var(e, s) = &args[0] else {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        "`hops(e)` expects an edge variable",
                    ));
                };
                let Some(edge_idx) = self.edges.iter().position(|ed| ed.var == *e) else {
                    return Err(parse_err(
                        self.source,
                        s.start,
                        format!("unknown edge variable `{e}`"),
                    ));
                };
                Ok((BoundExpr::EdgeHops { edge_idx }, DataType::U64))
            }
            "count" => {
                if !allow_agg {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        "aggregate `count` is only allowed in RETURN or ORDER BY",
                    ));
                }
                if star {
                    return Ok((
                        BoundExpr::Agg {
                            kind: AggKind::CountStar,
                            arg: None,
                            distinct: false,
                        },
                        DataType::U64,
                    ));
                }
                if args.len() != 1 {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        "`count` expects `*` or 1 argument",
                    ));
                }
                let (arg, _) = self.bind_expr(&args[0], false)?;
                Ok((
                    BoundExpr::Agg {
                        kind: AggKind::Count,
                        arg: Some(Box::new(arg)),
                        distinct,
                    },
                    DataType::U64,
                ))
            }
            "sum" | "min" | "max" | "avg" => {
                if !allow_agg {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        format!("aggregate `{name}` is only allowed in RETURN or ORDER BY"),
                    ));
                }
                if star || args.len() != 1 {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        format!("`{name}` expects 1 argument"),
                    ));
                }
                let (arg, arg_ty) = self.bind_expr(&args[0], false)?;
                let kind = match name {
                    "sum" => AggKind::Sum,
                    "min" => AggKind::Min,
                    "max" => AggKind::Max,
                    _ => AggKind::Avg,
                };
                let out_ty = match kind {
                    AggKind::Avg => DataType::F64,
                    AggKind::Sum => DataType::F64,
                    _ => arg_ty,
                };
                Ok((
                    BoundExpr::Agg {
                        kind,
                        arg: Some(Box::new(arg)),
                        distinct,
                    },
                    out_ty,
                ))
            }
            "lower" | "upper" | "abs" | "coalesce" => {
                if star {
                    return Err(parse_err(
                        self.source,
                        span.start,
                        format!("`{name}` does not take `*`"),
                    ));
                }
                let mut bound_args = Vec::with_capacity(args.len());
                let mut first_ty = DataType::Text;
                for (i, a) in args.iter().enumerate() {
                    let (ba, bt) = self.bind_expr(a, allow_agg)?;
                    if i == 0 {
                        first_ty = bt;
                    }
                    bound_args.push(ba);
                }
                let out_ty = match name {
                    "abs" => first_ty,
                    "coalesce" => first_ty,
                    _ => DataType::Text,
                };
                Ok((
                    BoundExpr::ScalarCall {
                        name: name.to_owned(),
                        args: bound_args,
                    },
                    out_ty,
                ))
            }
            other => Err(parse_err(
                self.source,
                span.start,
                format!("unknown function `{other}` in MATCH query"),
            )),
        }
    }
}

pub(crate) enum MatchCollectionRef<'a> {
    ByName(&'a Name),
    Known(Arc<CollectionSchema>),
}

type SecuredResolver<'a> =
    dyn FnMut(MatchCollectionRef<'_>) -> SpydResult<(Arc<CollectionSchema>, Scan)> + 'a;

#[allow(clippy::too_many_arguments)]
fn register_match_node(
    pat: &NodePattern,
    source: &str,
    node_map: &mut HashMap<String, usize>,
    nodes: &mut Vec<BoundNodeVar>,
    anon_node_seq: &mut usize,
    resolve_secured: &mut SecuredResolver<'_>,
) -> SpydResult<usize> {
    let var = match &pat.var {
        Some(n) => n.value.clone(),
        None => {
            let v = format!("_node_{}", *anon_node_seq);
            *anon_node_seq += 1;
            v
        }
    };
    if let Some(&idx) = node_map.get(&var) {
        if let Some(label) = &pat.label {
            let (coll, _) = resolve_secured(MatchCollectionRef::ByName(label))?;
            if coll.id != nodes[idx].collection.id {
                return Err(parse_err(
                    source,
                    label.span.start,
                    format!(
                        "variable `{var}` cannot have both labels `{}` and `{}`",
                        nodes[idx].collection.name, coll.name
                    ),
                ));
            }
        }
        return Ok(idx);
    }
    let label = pat.label.as_ref().ok_or_else(|| {
        parse_err(
            source,
            pat.span.start,
            format!("node pattern `{var}` needs a collection label `(var:Collection)`"),
        )
    })?;
    let (collection, scan) = resolve_secured(MatchCollectionRef::ByName(label))?;
    let has_policy = scan.reads_every_row();
    let pk_positions: Vec<usize> = collection
        .primary_key
        .iter()
        .filter_map(|id| scan.field_ids.iter().position(|fid| fid == id))
        .collect();
    let single_pk_pos = (pk_positions.len() == 1).then(|| pk_positions[0]);
    let idx = nodes.len();
    node_map.insert(var.clone(), idx);
    nodes.push(BoundNodeVar {
        var,
        collection,
        scan,
        single_pk_pos,
        pk_positions,
        has_policy,
        local_preds: Vec::new(),
        selectivity_tier: 4,
        selectivity_detail: "full scan".to_owned(),
        pk_eq_exprs: Vec::new(),
        indexed_eq: None,
    });
    Ok(idx)
}

pub(crate) fn analyze_match_statement(
    stmt: &GraphMatchStatement,
    catalog: &crate::catalog::Catalog,
    source: &str,
    parameters: &mut Parameters,
    resolve_secured: &mut SecuredResolver<'_>,
) -> SpydResult<BoundGraphMatch> {
    let mut node_map: HashMap<String, usize> = HashMap::new();
    let mut nodes: Vec<BoundNodeVar> = Vec::new();
    let mut anon_node_seq = 0usize;
    let mut anon_edge_seq = 0usize;

    let mut edges: Vec<BoundEdgeStep> = Vec::new();
    let mut paths: Vec<BoundPathAlias> = Vec::new();
    let mut inline_node_props: Vec<(usize, Name, MatchExpr, Span)> = Vec::new();
    let mut inline_edge_props: Vec<(usize, Name, MatchExpr, Span)> = Vec::new();

    // Collect node variables + pattern steps.
    for path in &stmt.patterns {
        let start_idx = register_match_node(
            &path.start,
            source,
            &mut node_map,
            &mut nodes,
            &mut anon_node_seq,
            resolve_secured,
        )?;
        for (k, v) in &path.start.properties {
            inline_node_props.push((start_idx, k.clone(), v.clone(), path.start.span));
        }
        let mut path_edge_indices = Vec::new();
        let mut path_node_indices = vec![start_idx];
        let mut prev_idx = start_idx;

        for (edge_pat, next_node_pat) in &path.steps {
            let next_idx = register_match_node(
                next_node_pat,
                source,
                &mut node_map,
                &mut nodes,
                &mut anon_node_seq,
                resolve_secured,
            )?;
            for (k, v) in &next_node_pat.properties {
                inline_node_props.push((next_idx, k.clone(), v.clone(), next_node_pat.span));
            }
            let evar = match &edge_pat.var {
                Some(n) => n.value.clone(),
                None => {
                    let v = format!("_edge_{anon_edge_seq}");
                    anon_edge_seq += 1;
                    v
                }
            };
            let (edge_coll, edge_scan) = match &edge_pat.label {
                Some(lbl) => resolve_secured(MatchCollectionRef::ByName(lbl))?,
                None => {
                    let mut graph_colls: Vec<_> = catalog
                        .collections()
                        .filter(|c| c.indexes.iter().any(|idx| idx.kind.is_graph()))
                        .map(Arc::clone)
                        .collect();
                    if graph_colls.len() == 1 {
                        let coll = graph_colls.pop().expect("len == 1");
                        resolve_secured(MatchCollectionRef::Known(coll))?
                    } else {
                        return Err(parse_err(
                            source,
                            edge_pat.span.start,
                            "edge pattern requires an edge collection label `[:EdgeCollection]`",
                        ));
                    }
                }
            };
            let has_policy = edge_scan.reads_every_row();
            let (graph_index, from_pos, to_pos, weight_pos) = resolve_edge_schema_columns(
                &edge_coll,
                &edge_scan,
                has_policy,
                edge_pat.span,
                source,
            )?;
            let edge_idx = edges.len();
            for (k, v) in &edge_pat.properties {
                inline_edge_props.push((edge_idx, k.clone(), v.clone(), edge_pat.span));
            }
            edges.push(BoundEdgeStep {
                var: evar,
                from_var_idx: prev_idx,
                to_var_idx: next_idx,
                collection: edge_coll,
                scan: edge_scan,
                has_policy,
                graph_index,
                from_pos,
                to_pos,
                weight_pos,
                needs_full_row: false,
                min_hops: edge_pat.min_hops,
                max_hops: edge_pat.max_hops,
                var_length: edge_pat.var_length,
                direction: edge_pat.direction,
                local_preds: Vec::new(),
            });
            path_edge_indices.push(edge_idx);
            path_node_indices.push(next_idx);
            prev_idx = next_idx;
        }
        if let Some(alias) = &path.alias {
            paths.push(BoundPathAlias {
                alias: alias.value.clone(),
                edge_indices: path_edge_indices,
                node_indices: path_node_indices,
            });
        }
    }

    let mut ctx = AnalyzeCtx {
        source,
        nodes: &nodes,
        edges: &edges,
        paths: &paths,
        parameters,
    };

    // Bind inline `{k: val}` predicates on nodes & edges cleanly.
    let mut node_local_preds: Vec<Vec<BoundExpr>> = vec![Vec::new(); nodes.len()];
    for (node_idx, field_name, val_expr, span) in inline_node_props {
        let Some(field_pos) = nodes[node_idx]
            .scan
            .columns
            .iter()
            .position(|c| c.name == field_name.value)
        else {
            return Err(parse_err(
                source,
                field_name.span.start,
                format!(
                    "collection `{}` has no field `{}`",
                    nodes[node_idx].collection.name, field_name.value
                ),
            ));
        };
        let dt = nodes[node_idx].scan.columns[field_pos].ty.data_type();
        let (rhs, _) = ctx.bind_expr(&val_expr, false)?;
        let lhs = BoundExpr::NodeProp {
            node_idx,
            field_pos,
            data_type: dt,
        };
        if contains_agg(&rhs) {
            return Err(parse_err(
                source,
                span.start,
                "aggregates cannot appear inside pattern properties",
            ));
        }
        node_local_preds[node_idx].push(BoundExpr::Binary {
            op: MatchBinOp::Eq,
            left: Box::new(lhs),
            right: Box::new(rhs),
        });
    }

    let mut edge_local_preds: Vec<Vec<BoundExpr>> = vec![Vec::new(); edges.len()];
    for (edge_idx, field_name, val_expr, span) in inline_edge_props {
        if edges[edge_idx].var_length {
            return Err(parse_err(
                source,
                span.start,
                "variable-length edges do not support inline property filters",
            ));
        }
        let Some(field_pos) = edges[edge_idx]
            .scan
            .columns
            .iter()
            .position(|c| c.name == field_name.value)
        else {
            return Err(parse_err(
                source,
                field_name.span.start,
                format!(
                    "edge collection `{}` has no field `{}`",
                    edges[edge_idx].collection.name, field_name.value
                ),
            ));
        };
        let (rhs, _) = ctx.bind_expr(&val_expr, false)?;
        let lhs = BoundExpr::EdgeProp {
            edge_idx,
            field_pos,
        };
        edge_local_preds[edge_idx].push(BoundExpr::Binary {
            op: MatchBinOp::Eq,
            left: Box::new(lhs),
            right: Box::new(rhs),
        });
    }

    let mut where_predicates = Vec::new();
    if let Some(where_expr) = &stmt.where_clause {
        let (bound_where, _) = ctx.bind_expr(where_expr, false)?;
        split_and_exprs(bound_where, &mut where_predicates);
    }

    let mut return_items = Vec::with_capacity(stmt.return_items.len());
    let mut is_aggregate = false;
    for item in &stmt.return_items {
        let (expr, data_type) = ctx.bind_expr(&item.expr, true)?;
        if contains_agg(&expr) {
            is_aggregate = true;
        }
        return_items.push(BoundReturnItem {
            expr,
            header: item.header.clone(),
            data_type,
        });
    }

    let mut order_by = Vec::with_capacity(stmt.order_by.len());
    for item in &stmt.order_by {
        let (expr, _) = ctx.bind_expr(&item.expr, is_aggregate)?;
        order_by.push((expr, item.descending));
    }

    let skip = stmt
        .skip
        .as_ref()
        .map(|e| ctx.bind_expr(e, false).map(|(b, _)| b))
        .transpose()?;
    let limit = stmt
        .limit
        .as_ref()
        .map(|e| ctx.bind_expr(e, false).map(|(b, _)| b))
        .transpose()?;

    // Track which fixed-length edges need full row hydration beyond (from, to, weight).
    let mut edge_needs_full = vec![false; edges.len()];
    for pred in edge_local_preds.iter().flatten().chain(&where_predicates) {
        mark_edge_prop_needs(pred, &edges, &mut edge_needs_full);
    }
    for r in &return_items {
        mark_edge_prop_needs(&r.expr, &edges, &mut edge_needs_full);
    }
    for (o, _) in &order_by {
        mark_edge_prop_needs(o, &edges, &mut edge_needs_full);
    }
    for (idx, edge) in edges.iter_mut().enumerate() {
        edge.needs_full_row = edge_needs_full[idx];
        edge.local_preds = std::mem::take(&mut edge_local_preds[idx]);
    }

    // Partition single-node top-level WHERE conjuncts into local node predicates
    // to feed selectivity analysis & anchor filtering cleanly.
    let mut remaining_where = Vec::new();
    for pred in where_predicates {
        if let Some(only_node) = single_node_dependency(&pred) {
            node_local_preds[only_node].push(pred);
        } else {
            remaining_where.push(pred);
        }
    }

    for (idx, node) in nodes.iter_mut().enumerate() {
        node.local_preds = std::mem::take(&mut node_local_preds[idx]);
        score_node_selectivity(node);
    }

    let (plan_steps, explain_rows) = build_execution_plan(&nodes, &edges);

    Ok(BoundGraphMatch {
        explain: stmt.explain,
        nodes,
        edges,
        paths,
        where_predicates: remaining_where,
        distinct: stmt.distinct,
        return_items,
        order_by,
        skip,
        limit,
        plan_steps,
        explain_rows,
        is_aggregate,
    })
}

fn resolve_edge_schema_columns(
    coll: &CollectionSchema,
    scan: &Scan,
    has_policy: bool,
    span: Span,
    source: &str,
) -> SpydResult<(Option<IndexSchema>, usize, usize, Option<usize>)> {
    if let Some(index) = coll
        .indexes
        .iter()
        .find(|idx| !idx.building && idx.kind.is_graph())
        && index.fields.len() >= 2
        && let (Some(fp), Some(tp)) = (
            scan.field_ids.iter().position(|id| *id == index.fields[0]),
            scan.field_ids.iter().position(|id| *id == index.fields[1]),
        )
    {
        let wp = index
            .fields
            .get(2)
            .and_then(|wid| scan.field_ids.iter().position(|id| id == wid));
        let usable_idx = (!has_policy).then(|| index.clone());
        return Ok((usable_idx, fp, tp, wp));
    }
    for (fc, tc) in [
        ("from", "to"),
        ("from_id", "to_id"),
        ("src", "dst"),
        ("source", "target"),
    ] {
        if let (Some(fp), Some(tp)) = (
            scan.columns.iter().position(|c| c.name == fc),
            scan.columns.iter().position(|c| c.name == tc),
        ) {
            let wp = scan.columns.iter().position(|c| c.name == "weight");
            return Ok((None, fp, tp, wp));
        }
    }
    Err(parse_err(
        source,
        span.start,
        format!(
            "edge collection `{}` needs a `USING graph (from, to)` index or `(from, to)`/`(src, dst)` fields",
            coll.name
        ),
    ))
}

fn split_and_exprs(expr: BoundExpr, out: &mut Vec<BoundExpr>) {
    if let BoundExpr::Binary {
        op: MatchBinOp::And,
        left,
        right,
    } = expr
    {
        split_and_exprs(*left, out);
        split_and_exprs(*right, out);
    } else {
        out.push(expr);
    }
}

fn collect_expr_deps(
    expr: &BoundExpr,
    node_set: &mut BTreeSet<usize>,
    has_edge_or_path: &mut bool,
) {
    match expr {
        BoundExpr::Literal(_) | BoundExpr::Param { .. } => {}
        BoundExpr::NodeProp { node_idx, .. } | BoundExpr::NodeSelf { node_idx, .. } => {
            node_set.insert(*node_idx);
        }
        BoundExpr::EdgeProp { .. }
        | BoundExpr::EdgeHops { .. }
        | BoundExpr::PathLength { .. }
        | BoundExpr::PathNodes { .. } => {
            *has_edge_or_path = true;
        }
        BoundExpr::Unary { expr, .. } | BoundExpr::IsNull { expr, .. } => {
            collect_expr_deps(expr, node_set, has_edge_or_path);
        }
        BoundExpr::Binary { left, right, .. } => {
            collect_expr_deps(left, node_set, has_edge_or_path);
            collect_expr_deps(right, node_set, has_edge_or_path);
        }
        BoundExpr::InList { expr, list, .. } => {
            collect_expr_deps(expr, node_set, has_edge_or_path);
            for item in list {
                collect_expr_deps(item, node_set, has_edge_or_path);
            }
        }
        BoundExpr::ScalarCall { args, .. } => {
            for a in args {
                collect_expr_deps(a, node_set, has_edge_or_path);
            }
        }
        BoundExpr::Agg { arg, .. } => {
            *has_edge_or_path = true;
            if let Some(a) = arg {
                collect_expr_deps(a, node_set, has_edge_or_path);
            }
        }
    }
}

fn single_node_dependency(expr: &BoundExpr) -> Option<usize> {
    let mut nodes = BTreeSet::new();
    let mut other = false;
    collect_expr_deps(expr, &mut nodes, &mut other);
    if !other && nodes.len() == 1 {
        nodes.into_iter().next()
    } else {
        None
    }
}

fn mark_edge_prop_needs(expr: &BoundExpr, edges: &[BoundEdgeStep], out: &mut [bool]) {
    match expr {
        BoundExpr::EdgeProp {
            edge_idx,
            field_pos,
        } => {
            let e = &edges[*edge_idx];
            if *field_pos != e.from_pos
                && *field_pos != e.to_pos
                && Some(*field_pos) != e.weight_pos
            {
                out[*edge_idx] = true;
            }
        }
        BoundExpr::Unary { expr, .. } | BoundExpr::IsNull { expr, .. } => {
            mark_edge_prop_needs(expr, edges, out);
        }
        BoundExpr::Binary { left, right, .. } => {
            mark_edge_prop_needs(left, edges, out);
            mark_edge_prop_needs(right, edges, out);
        }
        BoundExpr::InList { expr, list, .. } => {
            mark_edge_prop_needs(expr, edges, out);
            for item in list {
                mark_edge_prop_needs(item, edges, out);
            }
        }
        BoundExpr::ScalarCall { args, .. } => {
            for a in args {
                mark_edge_prop_needs(a, edges, out);
            }
        }
        BoundExpr::Agg { arg: Some(a), .. } => mark_edge_prop_needs(a, edges, out),
        _ => {}
    }
}

fn contains_agg(expr: &BoundExpr) -> bool {
    match expr {
        BoundExpr::Agg { .. } => true,
        BoundExpr::Unary { expr, .. } | BoundExpr::IsNull { expr, .. } => contains_agg(expr),
        BoundExpr::Binary { left, right, .. } => contains_agg(left) || contains_agg(right),
        BoundExpr::InList { expr, list, .. } => contains_agg(expr) || list.iter().any(contains_agg),
        BoundExpr::ScalarCall { args, .. } => args.iter().any(contains_agg),
        _ => false,
    }
}

fn score_node_selectivity(node: &mut BoundNodeVar) {
    if node.has_policy {
        node.selectivity_tier = 3;
        node.selectivity_detail = "policy-enforced scan".to_owned();
        return;
    }
    let mut eqs: HashMap<usize, BoundExpr> = HashMap::new();
    for pred in &node.local_preds {
        if let BoundExpr::Binary {
            op: MatchBinOp::Eq,
            left,
            right,
        } = pred
        {
            match (left.as_ref(), right.as_ref()) {
                (BoundExpr::NodeProp { field_pos, .. }, other)
                | (other, BoundExpr::NodeProp { field_pos, .. })
                    if matches!(other, BoundExpr::Literal(_) | BoundExpr::Param { .. }) =>
                {
                    eqs.entry(*field_pos).or_insert_with(|| other.clone());
                }
                _ => {}
            }
        }
    }
    if !node.pk_positions.is_empty() && node.pk_positions.iter().all(|pos| eqs.contains_key(pos)) {
        node.pk_eq_exprs = node
            .pk_positions
            .iter()
            .map(|pos| (*pos, eqs[pos].clone()))
            .collect();
        node.selectivity_tier = 1;
        node.selectivity_detail = format!("primary key lookup on `{}`", node.collection.name);
        return;
    }
    for index in &node.collection.indexes {
        if index.building || !index.kind.is_keyed() {
            continue;
        }
        if let Some(&first_fid) = index.fields.first()
            && let Some(pos) = node.scan.field_ids.iter().position(|id| *id == first_fid)
            && let Some(val) = eqs.get(&pos)
        {
            node.indexed_eq = Some((index.clone(), pos, val.clone()));
            node.selectivity_tier = 2;
            node.selectivity_detail =
                format!("index seek `{}` on `{}`", index.name, node.collection.name);
            return;
        }
    }
    if !node.local_preds.is_empty() {
        node.selectivity_tier = 3;
        node.selectivity_detail = format!("filtered scan on `{}`", node.collection.name);
    } else {
        node.selectivity_tier = 4;
        node.selectivity_detail = format!("full scan on `{}`", node.collection.name);
    }
}

fn flip_direction(dir: GraphDirection) -> GraphDirection {
    match dir {
        GraphDirection::Outgoing => GraphDirection::Incoming,
        GraphDirection::Incoming => GraphDirection::Outgoing,
        GraphDirection::Both => GraphDirection::Both,
    }
}

fn dir_label(dir: GraphDirection) -> &'static str {
    match dir {
        GraphDirection::Outgoing => "out",
        GraphDirection::Incoming => "in",
        GraphDirection::Both => "both",
    }
}

fn edge_access_label(edge: &BoundEdgeStep, dir: GraphDirection) -> &'static str {
    if edge.has_policy || edge.graph_index.is_none() {
        "edge_scan"
    } else {
        match dir {
            GraphDirection::Outgoing => "graph_index_out",
            GraphDirection::Incoming => "graph_index_in",
            GraphDirection::Both => "graph_index_both",
        }
    }
}

fn build_execution_plan(
    nodes: &[BoundNodeVar],
    edges: &[BoundEdgeStep],
) -> (Vec<ExecStep>, Vec<ExplainRow>) {
    let mut bound = vec![false; nodes.len()];
    let mut used_edge = vec![false; edges.len()];
    let mut steps = Vec::new();
    let mut explain = Vec::new();

    while bound.iter().any(|&b| !b) {
        // Choose most selective unbound node as anchor for this connected component.
        let anchor_idx = (0..nodes.len())
            .filter(|&i| !bound[i])
            .min_by_key(|&i| (nodes[i].selectivity_tier, i))
            .expect("at least one unbound node");
        bound[anchor_idx] = true;
        steps.push(ExecStep::Anchor {
            node_idx: anchor_idx,
        });
        let anchor_access = match nodes[anchor_idx].selectivity_tier {
            1 => "pk_lookup",
            2 => "index_seek",
            3 if nodes[anchor_idx].has_policy => "policy_scan",
            3 => "filtered_scan",
            _ if nodes[anchor_idx].has_policy => "policy_scan",
            _ => "full_scan",
        };
        explain.push(ExplainRow {
            step: (explain.len() + 1) as u64,
            operation: format!("anchor ({})", nodes[anchor_idx].var),
            target: nodes[anchor_idx].collection.name.clone(),
            direction: "-".to_owned(),
            access: anchor_access.to_owned(),
            detail: nodes[anchor_idx].selectivity_detail.clone(),
        });

        // Expand/verify edges connected to bound variables.
        loop {
            // 1. Cycle / triangle verification when both endpoints are bound.
            if let Some(ei) = (0..edges.len()).find(|&i| {
                !used_edge[i] && bound[edges[i].from_var_idx] && bound[edges[i].to_var_idx]
            }) {
                used_edge[ei] = true;
                let e = &edges[ei];
                let access = edge_access_label(e, e.direction);
                steps.push(ExecStep::VerifyEdge { edge_idx: ei });
                explain.push(ExplainRow {
                    step: (explain.len() + 1) as u64,
                    operation: format!(
                        "verify ({})->({})",
                        nodes[e.from_var_idx].var, nodes[e.to_var_idx].var
                    ),
                    target: e.collection.name.clone(),
                    direction: dir_label(e.direction).to_owned(),
                    access: access.to_owned(),
                    detail: if e.var_length {
                        format!(
                            "var_length *{}..{}",
                            e.min_hops,
                            e.max_hops.map_or("inf".into(), |m| m.to_string())
                        )
                    } else {
                        "cycle/edge check".to_owned()
                    },
                });
                continue;
            }
            // 2. Frontier expansion from a bound node variable to an unbound node variable.
            let next_expand = (0..edges.len()).find_map(|i| {
                if used_edge[i] {
                    return None;
                }
                let e = &edges[i];
                if bound[e.from_var_idx] && !bound[e.to_var_idx] {
                    Some((i, e.from_var_idx, e.to_var_idx, e.direction))
                } else if bound[e.to_var_idx] && !bound[e.from_var_idx] {
                    Some((i, e.to_var_idx, e.from_var_idx, flip_direction(e.direction)))
                } else {
                    None
                }
            });
            let Some((ei, from_bound, target_var, effective_dir)) = next_expand else {
                break;
            };
            used_edge[ei] = true;
            bound[target_var] = true;
            let e = &edges[ei];
            let access = edge_access_label(e, effective_dir);
            let reversed = from_bound == e.to_var_idx;
            steps.push(ExecStep::Expand {
                edge_idx: ei,
                from_bound_var: from_bound,
                target_var,
                effective_dir,
            });
            explain.push(ExplainRow {
                step: (explain.len() + 1) as u64,
                operation: format!(
                    "expand ({})->({})",
                    nodes[from_bound].var, nodes[target_var].var
                ),
                target: e.collection.name.clone(),
                direction: dir_label(effective_dir).to_owned(),
                access: access.to_owned(),
                detail: format!(
                    "{}{}",
                    if reversed {
                        "reversed onto incoming index; "
                    } else {
                        ""
                    },
                    if e.var_length {
                        format!(
                            "hops *{}..{}",
                            e.min_hops,
                            e.max_hops.map_or("inf".into(), |m| m.to_string())
                        )
                    } else {
                        "single hop".to_owned()
                    }
                ),
            });
        }
    }
    (steps, explain)
}

// ------------------------------------------------------------------ Execution

struct BindingState {
    nodes: Vec<Option<Row>>,
    edges: Vec<Option<EdgeBind>>,
}

#[derive(Clone)]
struct EdgeBind {
    hops: u64,
    path_nodes: Vec<Value>,
    row: Option<Row>,
}

type ScannedEdgeTuple = (Vec<u8>, Value, Value, f64, Option<Row>);
type AdjacentEdgeTuple = (Vec<u8>, Value, Option<Row>);
type TraversalFrame = (Value, u32, Vec<Value>, Vec<Vec<u8>>);

struct AdjacencyTable {
    out_edges: BTreeMap<Vec<u8>, Vec<ScannedEdgeTuple>>,
    in_edges: BTreeMap<Vec<u8>, Vec<ScannedEdgeTuple>>,
}

struct NodeHydrator<'a> {
    node: &'a BoundNodeVar,
    codec: RowCodec,
    pk_cache: HashMap<Vec<u8>, Option<Row>>,
    full_scan_loaded: bool,
    all_rows: Vec<Row>,
}

impl<'a> NodeHydrator<'a> {
    fn new(node: &'a BoundNodeVar, runtime: &Runtime<'_>) -> Self {
        let codec = RowCodec::new(Arc::clone(&node.collection))
            .with_keyring(runtime.keyring.clone())
            .with_tenant(runtime.tenant);
        Self {
            node,
            codec,
            pk_cache: HashMap::new(),
            full_scan_loaded: false,
            all_rows: Vec::new(),
        }
    }

    fn seed_rows(&mut self, runtime: &Runtime<'_>) -> SpydResult<Vec<Row>> {
        if self.node.selectivity_tier == 1 && !self.node.has_policy {
            let mut primary = Vec::new();
            for (pos, expr) in &self.node.pk_eq_exprs {
                let raw = eval_standalone(expr, runtime)?;
                if matches!(raw, Value::Null) {
                    return Ok(Vec::new());
                }
                let dt = &self.node.scan.columns[*pos].ty.data_type();
                let coerced = coerce(&raw, dt)?;
                encode_value(&mut primary, &coerced, dt, Direction::Ascending)?;
            }
            let row_key = self.codec.row_key_from_primary(&primary)?;
            let Some(raw_val) = runtime.engine.get(&row_key)? else {
                return Ok(Vec::new());
            };
            let row = self
                .codec
                .decode_stored(runtime.engine, &row_key, &raw_val, None)?;
            if eval_pred_list(&self.node.local_preds, &row, self.node, runtime)? {
                return Ok(vec![row]);
            }
            return Ok(Vec::new());
        }

        // Index seek / policy scan / filtered / full scan: use the query planner + ScanOperator!
        let mut scan = self.node.scan.clone();
        if let Some((_, pos, expr)) = &self.node.indexed_eq {
            let raw = eval_standalone(expr, runtime)?;
            let col = &scan.columns[*pos];
            scan.filter = Some(crate::expr::Expr::Compare {
                op: crate::expr::CompareOp::Equal,
                left: Box::new(crate::expr::Expr::Column {
                    position: *pos,
                    collation: col.collation,
                }),
                right: Box::new(crate::expr::Expr::Literal(coerce(
                    &raw,
                    &col.ty.data_type(),
                )?)),
                collation: col.collation,
            });
            scan.access = Access::Full;
        }
        let optimized = Plan::Scan(Box::new(scan)).optimize();
        let mut op = crate::exec::open(&optimized, runtime)?;
        let mut rows = Vec::new();
        while let Some(row) = op.next()? {
            runtime.budget.check_deadline()?;
            if eval_pred_list(&self.node.local_preds, &row, self.node, runtime)? {
                runtime.budget.take(crate::exec::row_size(&row))?;
                rows.push(row);
            }
        }
        Ok(rows)
    }

    fn hydrate_by_key_val(
        &mut self,
        node_val: &Value,
        runtime: &Runtime<'_>,
    ) -> SpydResult<Option<Row>> {
        if !self.node.has_policy
            && let Some(pk_pos) = self.node.single_pk_pos
        {
            let pk_dt = self.node.scan.columns[pk_pos].ty.data_type();
            let coerced = coerce(node_val, &pk_dt)?;
            let mut primary = Vec::new();
            encode_value(&mut primary, &coerced, &pk_dt, Direction::Ascending)?;
            if let Some(cached) = self.pk_cache.get(&primary) {
                return Ok(cached.clone());
            }
            let row_key = self.codec.row_key_from_primary(&primary)?;
            let found = match runtime.engine.get(&row_key)? {
                Some(raw) => {
                    let row = self
                        .codec
                        .decode_stored(runtime.engine, &row_key, &raw, None)?;
                    if eval_pred_list(&self.node.local_preds, &row, self.node, runtime)? {
                        Some(row)
                    } else {
                        None
                    }
                }
                None => None,
            };
            self.pk_cache.insert(primary, found.clone());
            return Ok(found);
        }

        // Policy-enforced fallback: load policy-filtered rows once and probe by PK.
        if !self.full_scan_loaded {
            self.full_scan_loaded = true;
            let plan = Plan::Scan(Box::new(self.node.scan.clone())).optimize();
            let mut op = crate::exec::open(&plan, runtime)?;
            while let Some(row) = op.next()? {
                runtime.budget.check_deadline()?;
                if eval_pred_list(&self.node.local_preds, &row, self.node, runtime)? {
                    self.all_rows.push(row);
                }
            }
        }
        let Some(pk_pos) = self.node.single_pk_pos else {
            return Ok(None);
        };
        for row in &self.all_rows {
            if equals(&row[pk_pos], node_val) == Some(true) {
                return Ok(Some(row.clone()));
            }
        }
        Ok(None)
    }

    fn node_join_value(&self, row: &[Value]) -> Value {
        if let Some(pk_pos) = self.node.single_pk_pos {
            row.get(pk_pos).cloned().unwrap_or(Value::Null)
        } else {
            Value::Null
        }
    }
}

struct EdgeAccessor<'a> {
    edge: &'a BoundEdgeStep,
    codec: RowCodec,
    adjacency_cache: Option<AdjacencyTable>,
}

impl<'a> EdgeAccessor<'a> {
    fn new(edge: &'a BoundEdgeStep, runtime: &Runtime<'_>) -> Self {
        let codec = RowCodec::new(Arc::clone(&edge.collection))
            .with_keyring(runtime.keyring.clone())
            .with_tenant(runtime.tenant);
        Self {
            edge,
            codec,
            adjacency_cache: None,
        }
    }

    fn ensure_scanned(&mut self, runtime: &Runtime<'_>) -> SpydResult<&AdjacencyTable> {
        if self.adjacency_cache.is_none() {
            let plan = Plan::Scan(Box::new(self.edge.scan.clone())).optimize();
            let mut op = crate::exec::open(&plan, runtime)?;
            let mut out_edges: BTreeMap<Vec<u8>, Vec<ScannedEdgeTuple>> = BTreeMap::new();
            let mut in_edges: BTreeMap<Vec<u8>, Vec<ScannedEdgeTuple>> = BTreeMap::new();
            while let Some(row) = op.next()? {
                runtime.budget.check_deadline()?;
                let from = &row[self.edge.from_pos];
                let to = &row[self.edge.to_pos];
                if matches!(from, Value::Null) || matches!(to, Value::Null) {
                    continue;
                }
                let fk = crate::ml::key_of(from)?;
                let tk = crate::ml::key_of(to)?;
                let w = match self.edge.weight_pos {
                    Some(wp) => crate::ml::weight_of(&row[wp]).unwrap_or(1.0),
                    None => 1.0,
                };
                let kept_row = self.edge.needs_full_row.then(|| row.clone());
                out_edges.entry(fk.clone()).or_default().push((
                    tk.clone(),
                    to.clone(),
                    from.clone(),
                    w,
                    kept_row.clone(),
                ));
                in_edges
                    .entry(tk)
                    .or_default()
                    .push((fk, from.clone(), to.clone(), w, kept_row));
            }
            self.adjacency_cache = Some(AdjacencyTable {
                out_edges,
                in_edges,
            });
        }
        Ok(self.adjacency_cache.as_ref().expect("just loaded"))
    }

    fn neighbors(
        &mut self,
        node_val: &Value,
        direction: GraphDirection,
        runtime: &Runtime<'_>,
    ) -> SpydResult<Vec<AdjacentEdgeTuple>> {
        let from_dt = self.edge.scan.columns[self.edge.from_pos].ty.data_type();
        let coerced = match coerce(node_val, &from_dt) {
            Ok(v) => v,
            Err(_) => return Ok(Vec::new()),
        };
        let key = crate::ml::key_of(&coerced)?;
        if let Some(index) = &self.edge.graph_index
            && !self.edge.has_policy
        {
            let reader = PersistentGraphReader::new(runtime.engine, &self.codec, index);
            let raw_neighbors = reader.neighbors_by_key(&key, direction, runtime.budget)?;
            let mut out = Vec::with_capacity(raw_neighbors.len());
            for nbr in raw_neighbors {
                let edge_row = if self.edge.needs_full_row {
                    let row_key = self.codec.row_key_from_primary(&nbr.primary_key_suffix)?;
                    match runtime.engine.get(&row_key)? {
                        Some(raw) => {
                            Some(
                                self.codec
                                    .decode_stored(runtime.engine, &row_key, &raw, None)?,
                            )
                        }
                        None => None,
                    }
                } else if !self.edge.var_length {
                    // Synthesize lightweight edge row holding (from, to, weight) without touching base row!
                    let mut syn = vec![Value::Null; self.edge.scan.columns.len()];
                    if nbr.is_outgoing {
                        syn[self.edge.from_pos] = nbr.self_value.clone();
                        syn[self.edge.to_pos] = nbr.neighbor_value.clone();
                    } else {
                        syn[self.edge.from_pos] = nbr.neighbor_value.clone();
                        syn[self.edge.to_pos] = nbr.self_value.clone();
                    }
                    if let Some(wp) = self.edge.weight_pos {
                        syn[wp] = Value::F64(nbr.weight);
                    }
                    Some(syn)
                } else {
                    None
                };
                if !self.edge.local_preds.is_empty()
                    && let Some(er) = &edge_row
                    && !eval_edge_pred_list(&self.edge.local_preds, er, runtime)?
                {
                    continue;
                }
                out.push((nbr.neighbor_key, nbr.neighbor_value, edge_row));
            }
            return Ok(out);
        }

        // Row-scan fallback (RLS / masks / no graph index).
        let edge_step = self.edge;
        let table = self.ensure_scanned(runtime)?;
        let mut out = Vec::new();
        let needs_local_edge_check = !edge_step.local_preds.is_empty();
        let mut push_slice = |entries: &[ScannedEdgeTuple], is_out: bool| -> SpydResult<()> {
            for (nk, nv, sv, w, row_opt) in entries {
                let er = if row_opt.is_some() {
                    row_opt.clone()
                } else if needs_local_edge_check || !edge_step.var_length {
                    let mut syn = vec![Value::Null; edge_step.scan.columns.len()];
                    if is_out {
                        syn[edge_step.from_pos] = sv.clone();
                        syn[edge_step.to_pos] = nv.clone();
                    } else {
                        syn[edge_step.from_pos] = nv.clone();
                        syn[edge_step.to_pos] = sv.clone();
                    }
                    if let Some(wp) = edge_step.weight_pos {
                        syn[wp] = Value::F64(*w);
                    }
                    Some(syn)
                } else {
                    None
                };
                if needs_local_edge_check
                    && let Some(ref er_row) = er
                    && !eval_edge_pred_list(&edge_step.local_preds, er_row, runtime)?
                {
                    continue;
                }
                out.push((nk.clone(), nv.clone(), er));
            }
            Ok(())
        };
        if matches!(direction, GraphDirection::Outgoing | GraphDirection::Both)
            && let Some(entries) = table.out_edges.get(&key)
        {
            push_slice(entries, true)?;
        }
        if matches!(direction, GraphDirection::Incoming | GraphDirection::Both)
            && let Some(entries) = table.in_edges.get(&key)
        {
            push_slice(entries, false)?;
        }
        Ok(out)
    }

    fn traverse(
        &mut self,
        start_val: &Value,
        direction: GraphDirection,
        min_hops: u32,
        max_hops: Option<u32>,
        runtime: &Runtime<'_>,
    ) -> SpydResult<Vec<(Value, EdgeBind)>> {
        let effective_max = max_hops
            .map_or(runtime.graph_limits.max_hops, |m| {
                (m as usize).min(runtime.graph_limits.max_hops)
            })
            .max(min_hops as usize);
        if min_hops as usize > runtime.graph_limits.max_hops {
            return Err(SpydError::InvalidArgument(format!(
                "pattern min hops ({min_hops}) exceeds limit ({})",
                runtime.graph_limits.max_hops
            )));
        }

        if !self.edge.var_length && min_hops == 1 && max_hops == Some(1) {
            let nbrs = self.neighbors(start_val, direction, runtime)?;
            return Ok(nbrs
                .into_iter()
                .map(|(_, nv, er)| {
                    let bind = EdgeBind {
                        hops: 1,
                        path_nodes: vec![start_val.clone(), nv.clone()],
                        row: er,
                    };
                    (nv, bind)
                })
                .collect());
        }

        // Variable-length bounded BFS/DFS avoiding cycles inside a single path.
        let mut results = Vec::new();
        let start_key = crate::ml::key_of(start_val)?;
        let mut stack: Vec<TraversalFrame> = vec![(
            start_val.clone(),
            0,
            vec![start_val.clone()],
            vec![start_key],
        )];
        let mut visited_expansions = 0usize;
        while let Some((cur_val, depth, path_vals, path_keys)) = stack.pop() {
            runtime.budget.check_deadline()?;
            if depth >= min_hops {
                results.push((
                    cur_val.clone(),
                    EdgeBind {
                        hops: depth as u64,
                        path_nodes: path_vals.clone(),
                        row: None,
                    },
                ));
            }
            if depth as usize >= effective_max {
                continue;
            }
            visited_expansions += 1;
            if visited_expansions > runtime.graph_limits.max_visited {
                return Err(SpydError::InvalidArgument(format!(
                    "graph MATCH traversal visited more than {} nodes",
                    runtime.graph_limits.max_visited
                )));
            }
            for (nk, nv, _) in self.neighbors(&cur_val, direction, runtime)? {
                if path_keys.contains(&nk) {
                    continue;
                }
                let mut next_vals = path_vals.clone();
                next_vals.push(nv.clone());
                let mut next_keys = path_keys.clone();
                next_keys.push(nk);
                stack.push((nv, depth + 1, next_vals, next_keys));
            }
        }
        Ok(results)
    }
}

pub(crate) fn execute_graph_match(
    bound: &BoundGraphMatch,
    runtime: &Runtime<'_>,
    max_result_rows: usize,
) -> SpydResult<QueryResult> {
    if bound.explain {
        let columns = vec![
            ResultColumn {
                name: "step".into(),
                data_type: DataType::U64,
            },
            ResultColumn {
                name: "operation".into(),
                data_type: DataType::Text,
            },
            ResultColumn {
                name: "target".into(),
                data_type: DataType::Text,
            },
            ResultColumn {
                name: "direction".into(),
                data_type: DataType::Text,
            },
            ResultColumn {
                name: "access".into(),
                data_type: DataType::Text,
            },
            ResultColumn {
                name: "detail".into(),
                data_type: DataType::Text,
            },
        ];
        let rows = bound
            .explain_rows
            .iter()
            .map(|r| {
                vec![
                    Value::U64(r.step),
                    Value::Text(Arc::from(r.operation.as_str())),
                    Value::Text(Arc::from(r.target.as_str())),
                    Value::Text(Arc::from(r.direction.as_str())),
                    Value::Text(Arc::from(r.access.as_str())),
                    Value::Text(Arc::from(r.detail.as_str())),
                ]
            })
            .collect();
        return Ok(QueryResult {
            columns,
            rows,
            affected: 0,
            message: None,
        });
    }

    let mut hydrators: Vec<NodeHydrator<'_>> = bound
        .nodes
        .iter()
        .map(|n| NodeHydrator::new(n, runtime))
        .collect();
    let mut accessors: Vec<EdgeAccessor<'_>> = bound
        .edges
        .iter()
        .map(|e| EdgeAccessor::new(e, runtime))
        .collect();

    let mut bindings = vec![BindingState {
        nodes: vec![None; bound.nodes.len()],
        edges: vec![None; bound.edges.len()],
    }];

    for step in &bound.plan_steps {
        runtime.budget.check_deadline()?;
        let mut next_bindings = Vec::new();
        match step {
            ExecStep::Anchor { node_idx } => {
                let seeds = hydrators[*node_idx].seed_rows(runtime)?;
                if seeds.is_empty() {
                    bindings.clear();
                    break;
                }
                for st in bindings.drain(..) {
                    for seed in &seeds {
                        runtime.budget.check_deadline()?;
                        let mut nb = st.nodes.clone();
                        nb[*node_idx] = Some(seed.clone());
                        next_bindings.push(BindingState {
                            nodes: nb,
                            edges: st.edges.clone(),
                        });
                    }
                }
            }
            ExecStep::Expand {
                edge_idx,
                from_bound_var,
                target_var,
                effective_dir,
            } => {
                let e = &bound.edges[*edge_idx];
                let min_hops = e.min_hops;
                let max_hops = e.max_hops;
                for st in bindings.drain(..) {
                    runtime.budget.check_deadline()?;
                    let from_row = st.nodes[*from_bound_var]
                        .as_ref()
                        .expect("from_bound_var already bound");
                    let start_val = hydrators[*from_bound_var].node_join_value(from_row);
                    let reached = accessors[*edge_idx].traverse(
                        &start_val,
                        *effective_dir,
                        min_hops,
                        max_hops,
                        runtime,
                    )?;
                    for (target_val, edge_bind) in reached {
                        let Some(target_row) =
                            hydrators[*target_var].hydrate_by_key_val(&target_val, runtime)?
                        else {
                            continue;
                        };
                        let mut nb = st.nodes.clone();
                        nb[*target_var] = Some(target_row);
                        let mut eb = st.edges.clone();
                        eb[*edge_idx] = Some(edge_bind);
                        next_bindings.push(BindingState {
                            nodes: nb,
                            edges: eb,
                        });
                    }
                }
            }
            ExecStep::VerifyEdge { edge_idx } => {
                let e = &bound.edges[*edge_idx];
                let min_hops = e.min_hops;
                let max_hops = e.max_hops;
                let dir = e.direction;
                let from_idx = e.from_var_idx;
                let to_idx = e.to_var_idx;
                for st in bindings.drain(..) {
                    runtime.budget.check_deadline()?;
                    let from_val = hydrators[from_idx]
                        .node_join_value(st.nodes[from_idx].as_ref().expect("bound"));
                    let to_val = hydrators[to_idx]
                        .node_join_value(st.nodes[to_idx].as_ref().expect("bound"));
                    let target_key = crate::ml::key_of(&to_val)?;
                    let reached = accessors[*edge_idx]
                        .traverse(&from_val, dir, min_hops, max_hops, runtime)?;
                    for (rv, edge_bind) in reached {
                        if crate::ml::key_of(&rv)? == target_key {
                            let mut eb = st.edges.clone();
                            eb[*edge_idx] = Some(edge_bind);
                            next_bindings.push(BindingState {
                                nodes: st.nodes.clone(),
                                edges: eb,
                            });
                        }
                    }
                }
            }
        }
        bindings = next_bindings;
        if bindings.is_empty() {
            break;
        }
    }

    // Filter residual WHERE clauses across all bound variables.
    let mut filtered = Vec::new();
    for st in bindings {
        runtime.budget.check_deadline()?;
        let mut keep = true;
        for pred in &bound.where_predicates {
            let val = eval_bound_expr(pred, &st, bound, runtime)?;
            if !matches!(val, Value::Bool(true)) {
                keep = false;
                break;
            }
        }
        if keep {
            filtered.push(st);
        }
    }

    let columns: Vec<ResultColumn> = bound
        .return_items
        .iter()
        .map(|item| ResultColumn {
            name: item.header.clone(),
            data_type: item.data_type.clone(),
        })
        .collect();

    let mut out_rows: Vec<Row> = if bound.is_aggregate {
        aggregate_rows(bound, &filtered, runtime)?
    } else {
        let mut rows = Vec::with_capacity(filtered.len());
        for st in &filtered {
            let mut row = Vec::with_capacity(bound.return_items.len());
            for item in &bound.return_items {
                row.push(eval_bound_expr(&item.expr, st, bound, runtime)?);
            }
            rows.push(row);
        }
        rows
    };

    if bound.distinct {
        let mut deduped = Vec::with_capacity(out_rows.len());
        for row in out_rows {
            if !deduped
                .iter()
                .any(|existing: &Row| rows_equal(existing, &row))
            {
                deduped.push(row);
            }
        }
        out_rows = deduped;
    }

    if !bound.order_by.is_empty() {
        let sort_keys_vals: Vec<Vec<Value>> =
            if !bound.is_aggregate && filtered.len() == out_rows.len() {
                filtered
                    .iter()
                    .map(|st| {
                        bound
                            .order_by
                            .iter()
                            .map(|(expr, _)| eval_bound_expr(expr, st, bound, runtime))
                            .collect::<SpydResult<Vec<Value>>>()
                    })
                    .collect::<SpydResult<Vec<_>>>()?
            } else {
                out_rows
                    .iter()
                    .map(|row| {
                        bound
                            .order_by
                            .iter()
                            .map(|(expr, _)| {
                                if let Some(pos) = bound
                                    .return_items
                                    .iter()
                                    .position(|r| format!("{:?}", r.expr) == format!("{expr:?}"))
                                {
                                    Ok(row[pos].clone())
                                } else {
                                    eval_standalone(expr, runtime)
                                }
                            })
                            .collect::<SpydResult<Vec<Value>>>()
                    })
                    .collect::<SpydResult<Vec<_>>>()?
            };
        let mut indexed: Vec<usize> = (0..out_rows.len()).collect();
        indexed.sort_by(|&a, &b| {
            for (slot, (_, desc)) in bound.order_by.iter().enumerate() {
                let ord = sort_order(&sort_keys_vals[a][slot], &sort_keys_vals[b][slot]);
                let directed = if *desc { ord.reverse() } else { ord };
                if directed != Ordering::Equal {
                    return directed;
                }
            }
            a.cmp(&b)
        });
        out_rows = indexed
            .into_iter()
            .map(|i| std::mem::take(&mut out_rows[i]))
            .collect();
    }

    let skip_n = match &bound.skip {
        Some(e) => match Number::of(&eval_standalone(e, runtime)?) {
            Some(Number::Integer(n)) if n >= 0 => n as usize,
            _ => {
                return Err(
                    QueryError::TypeError("SKIP must be a non-negative integer".into()).into(),
                );
            }
        },
        None => 0,
    };
    let take_n = match &bound.limit {
        Some(e) => match Number::of(&eval_standalone(e, runtime)?) {
            Some(Number::Integer(n)) if n >= 0 => Some(n as usize),
            _ => {
                return Err(
                    QueryError::TypeError("LIMIT must be a non-negative integer".into()).into(),
                );
            }
        },
        None => None,
    };
    if skip_n > 0 {
        out_rows = out_rows.into_iter().skip(skip_n).collect();
    }
    if let Some(n) = take_n {
        out_rows.truncate(n);
    }
    if out_rows.len() > max_result_rows {
        return Err(QueryError::ResourceBudgetExceeded(format!(
            "MATCH returns more than {max_result_rows} rows"
        ))
        .into());
    }
    Ok(QueryResult {
        columns,
        rows: out_rows,
        affected: 0,
        message: None,
    })
}

fn aggregate_rows(
    bound: &BoundGraphMatch,
    bindings: &[BindingState],
    runtime: &Runtime<'_>,
) -> SpydResult<Vec<Row>> {
    // Identify group-by items (non-aggregate RETURN items).
    let group_positions: Vec<usize> = bound
        .return_items
        .iter()
        .enumerate()
        .filter(|(_, r)| !contains_agg(&r.expr))
        .map(|(i, _)| i)
        .collect();

    if group_positions.is_empty() {
        let mut row = Vec::with_capacity(bound.return_items.len());
        for item in &bound.return_items {
            row.push(eval_agg_expr(&item.expr, bindings, bound, runtime)?);
        }
        return Ok(vec![row]);
    }

    let mut groups: Vec<(Row, Vec<&BindingState>)> = Vec::new();
    for st in bindings {
        let mut gkey = Vec::with_capacity(group_positions.len());
        for &pos in &group_positions {
            gkey.push(eval_bound_expr(
                &bound.return_items[pos].expr,
                st,
                bound,
                runtime,
            )?);
        }
        if let Some((_, members)) = groups
            .iter_mut()
            .find(|(existing, _)| rows_equal(existing, &gkey))
        {
            members.push(st);
        } else {
            groups.push((gkey, vec![st]));
        }
    }

    let mut out = Vec::with_capacity(groups.len());
    for (gkey, members) in groups {
        let slice: Vec<BindingState> = members
            .into_iter()
            .map(|b| BindingState {
                nodes: b.nodes.clone(),
                edges: b.edges.clone(),
            })
            .collect();
        let mut row = Vec::with_capacity(bound.return_items.len());
        let mut gslot = 0usize;
        for item in &bound.return_items {
            if !contains_agg(&item.expr) {
                row.push(gkey[gslot].clone());
                gslot += 1;
            } else {
                row.push(eval_agg_expr(&item.expr, &slice, bound, runtime)?);
            }
        }
        out.push(row);
    }
    Ok(out)
}

fn eval_agg_expr(
    expr: &BoundExpr,
    bindings: &[BindingState],
    bound: &BoundGraphMatch,
    runtime: &Runtime<'_>,
) -> SpydResult<Value> {
    match expr {
        BoundExpr::Agg {
            kind,
            arg,
            distinct,
        } => match kind {
            AggKind::CountStar => Ok(Value::U64(bindings.len() as u64)),
            AggKind::Count => {
                let arg = arg.as_ref().expect("count arg");
                let mut seen: Vec<Value> = Vec::new();
                let mut count = 0u64;
                for st in bindings {
                    let v = eval_bound_expr(arg, st, bound, runtime)?;
                    if matches!(v, Value::Null) {
                        continue;
                    }
                    if *distinct && seen.iter().any(|prev| equals(prev, &v) == Some(true)) {
                        continue;
                    }
                    if *distinct {
                        seen.push(v);
                    }
                    count += 1;
                }
                Ok(Value::U64(count))
            }
            AggKind::Sum => {
                let arg = arg.as_ref().expect("sum arg");
                let mut sum = 0.0f64;
                let mut any = false;
                for st in bindings {
                    let v = eval_bound_expr(arg, st, bound, runtime)?;
                    if let Some(n) = Number::of(&v) {
                        sum += n.to_f64();
                        any = true;
                    }
                }
                Ok(if any { Value::F64(sum) } else { Value::Null })
            }
            AggKind::Avg => {
                let arg = arg.as_ref().expect("avg arg");
                let mut sum = 0.0f64;
                let mut count = 0u64;
                for st in bindings {
                    let v = eval_bound_expr(arg, st, bound, runtime)?;
                    if let Some(n) = Number::of(&v) {
                        sum += n.to_f64();
                        count += 1;
                    }
                }
                Ok(if count > 0 {
                    Value::F64(sum / count as f64)
                } else {
                    Value::Null
                })
            }
            AggKind::Min | AggKind::Max => {
                let arg = arg.as_ref().expect("minmax arg");
                let mut cur: Option<Value> = None;
                for st in bindings {
                    let v = eval_bound_expr(arg, st, bound, runtime)?;
                    if matches!(v, Value::Null) {
                        continue;
                    }
                    cur = Some(match cur {
                        None => v,
                        Some(prev) => {
                            let ord = compare(&v, &prev).ok_or_else(|| {
                                QueryError::TypeError("values are not comparable".into())
                            })?;
                            let better = if *kind == AggKind::Min {
                                ord == Ordering::Less
                            } else {
                                ord == Ordering::Greater
                            };
                            if better { v } else { prev }
                        }
                    });
                }
                Ok(cur.unwrap_or(Value::Null))
            }
        },
        BoundExpr::Unary { op, expr } => {
            let v = eval_agg_expr(expr, bindings, bound, runtime)?;
            eval_unary(*op, v)
        }
        BoundExpr::Binary { op, left, right } => {
            let l = eval_agg_expr(left, bindings, bound, runtime)?;
            let r = eval_agg_expr(right, bindings, bound, runtime)?;
            eval_binary(*op, l, r)
        }
        other => match bindings.first() {
            Some(st) => eval_bound_expr(other, st, bound, runtime),
            None => eval_standalone(other, runtime),
        },
    }
}

fn eval_standalone(expr: &BoundExpr, runtime: &Runtime<'_>) -> SpydResult<Value> {
    let empty = BindingState {
        nodes: Vec::new(),
        edges: Vec::new(),
    };
    let dummy_bound = BoundGraphMatch {
        explain: false,
        nodes: Vec::new(),
        edges: Vec::new(),
        paths: Vec::new(),
        where_predicates: Vec::new(),
        distinct: false,
        return_items: Vec::new(),
        order_by: Vec::new(),
        skip: None,
        limit: None,
        plan_steps: Vec::new(),
        explain_rows: Vec::new(),
        is_aggregate: false,
    };
    eval_bound_expr(expr, &empty, &dummy_bound, runtime)
}

fn eval_pred_list(
    preds: &[BoundExpr],
    row: &[Value],
    _node: &BoundNodeVar,
    runtime: &Runtime<'_>,
) -> SpydResult<bool> {
    for pred in preds {
        let v = eval_single_row_expr(pred, row, false, runtime)?;
        if !matches!(v, Value::Bool(true)) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn eval_edge_pred_list(
    preds: &[BoundExpr],
    row: &[Value],
    runtime: &Runtime<'_>,
) -> SpydResult<bool> {
    for pred in preds {
        let v = eval_single_row_expr(pred, row, true, runtime)?;
        if !matches!(v, Value::Bool(true)) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn eval_single_row_expr(
    expr: &BoundExpr,
    row: &[Value],
    is_edge: bool,
    runtime: &Runtime<'_>,
) -> SpydResult<Value> {
    match expr {
        BoundExpr::Literal(v) => Ok(v.clone()),
        BoundExpr::Param { slot } => Ok(runtime
            .context
            .parameters
            .get(*slot)
            .cloned()
            .unwrap_or(Value::Null)),
        BoundExpr::NodeProp { field_pos, .. } if !is_edge => {
            Ok(row.get(*field_pos).cloned().unwrap_or(Value::Null))
        }
        BoundExpr::EdgeProp { field_pos, .. } if is_edge => {
            Ok(row.get(*field_pos).cloned().unwrap_or(Value::Null))
        }
        BoundExpr::Unary { op, expr } => {
            let v = eval_single_row_expr(expr, row, is_edge, runtime)?;
            eval_unary(*op, v)
        }
        BoundExpr::Binary { op, left, right } => {
            if matches!(op, MatchBinOp::And) {
                let lv = eval_single_row_expr(left, row, is_edge, runtime)?;
                if matches!(lv, Value::Bool(false)) {
                    return Ok(Value::Bool(false));
                }
                let rv = eval_single_row_expr(right, row, is_edge, runtime)?;
                return Ok(Value::Bool(
                    matches!(lv, Value::Bool(true)) && matches!(rv, Value::Bool(true)),
                ));
            }
            if matches!(op, MatchBinOp::Or) {
                let lv = eval_single_row_expr(left, row, is_edge, runtime)?;
                if matches!(lv, Value::Bool(true)) {
                    return Ok(Value::Bool(true));
                }
                let rv = eval_single_row_expr(right, row, is_edge, runtime)?;
                return Ok(Value::Bool(matches!(rv, Value::Bool(true))));
            }
            let lv = eval_single_row_expr(left, row, is_edge, runtime)?;
            let rv = eval_single_row_expr(right, row, is_edge, runtime)?;
            eval_binary(*op, lv, rv)
        }
        BoundExpr::IsNull { expr, negated } => {
            let v = eval_single_row_expr(expr, row, is_edge, runtime)?;
            let is_n = matches!(v, Value::Null);
            Ok(Value::Bool(if *negated { !is_n } else { is_n }))
        }
        BoundExpr::InList {
            expr,
            list,
            negated,
        } => {
            let v = eval_single_row_expr(expr, row, is_edge, runtime)?;
            if matches!(v, Value::Null) {
                return Ok(Value::Null);
            }
            let mut matched = false;
            for item in list {
                let iv = eval_single_row_expr(item, row, is_edge, runtime)?;
                if equals(&v, &iv) == Some(true) {
                    matched = true;
                    break;
                }
            }
            Ok(Value::Bool(if *negated { !matched } else { matched }))
        }
        BoundExpr::ScalarCall { name, args } => {
            let vals: Vec<Value> = args
                .iter()
                .map(|a| eval_single_row_expr(a, row, is_edge, runtime))
                .collect::<SpydResult<_>>()?;
            eval_scalar_call(name, vals)
        }
        _ => Ok(Value::Null),
    }
}

fn eval_bound_expr(
    expr: &BoundExpr,
    st: &BindingState,
    bound: &BoundGraphMatch,
    runtime: &Runtime<'_>,
) -> SpydResult<Value> {
    match expr {
        BoundExpr::Literal(v) => Ok(v.clone()),
        BoundExpr::Param { slot } => Ok(runtime
            .context
            .parameters
            .get(*slot)
            .cloned()
            .unwrap_or(Value::Null)),
        BoundExpr::NodeProp {
            node_idx,
            field_pos,
            ..
        } => Ok(st
            .nodes
            .get(*node_idx)
            .and_then(|opt| opt.as_ref())
            .and_then(|row| row.get(*field_pos))
            .cloned()
            .unwrap_or(Value::Null)),
        BoundExpr::NodeSelf {
            node_idx,
            pk_positions,
        } => {
            let Some(Some(row)) = st.nodes.get(*node_idx) else {
                return Ok(Value::Null);
            };
            if pk_positions.len() == 1 {
                Ok(row.get(pk_positions[0]).cloned().unwrap_or(Value::Null))
            } else {
                let parts: Vec<String> = pk_positions
                    .iter()
                    .map(|p| crate::types::display(&row[*p]))
                    .collect();
                Ok(Value::Text(Arc::from(parts.join(":"))))
            }
        }
        BoundExpr::EdgeProp {
            edge_idx,
            field_pos,
        } => Ok(st
            .edges
            .get(*edge_idx)
            .and_then(|opt| opt.as_ref())
            .and_then(|eb| eb.row.as_ref())
            .and_then(|row| row.get(*field_pos))
            .cloned()
            .unwrap_or(Value::Null)),
        BoundExpr::EdgeHops { edge_idx } => Ok(st
            .edges
            .get(*edge_idx)
            .and_then(|opt| opt.as_ref())
            .map_or(Value::Null, |eb| Value::U64(eb.hops))),
        BoundExpr::PathLength { path_idx } => {
            let pa = &bound.paths[*path_idx];
            let mut total = 0u64;
            for &ei in &pa.edge_indices {
                if let Some(Some(eb)) = st.edges.get(ei) {
                    total = total.saturating_add(eb.hops);
                }
            }
            Ok(Value::U64(total))
        }
        BoundExpr::PathNodes { path_idx } => {
            let pa = &bound.paths[*path_idx];
            let mut list: Vec<Value> = Vec::new();
            if pa.edge_indices.is_empty() {
                if let Some(&ni) = pa.node_indices.first()
                    && let Some(Some(row)) = st.nodes.get(ni)
                {
                    let n = &bound.nodes[ni];
                    if let Some(pk) = n.single_pk_pos {
                        list.push(row[pk].clone());
                    }
                }
            } else {
                for (step_pos, &ei) in pa.edge_indices.iter().enumerate() {
                    if let Some(Some(eb)) = st.edges.get(ei) {
                        if step_pos == 0 {
                            list.extend(eb.path_nodes.iter().cloned());
                        } else if eb.path_nodes.len() > 1 {
                            list.extend(eb.path_nodes[1..].iter().cloned());
                        }
                    }
                }
            }
            Ok(Value::Array(list.into()))
        }
        BoundExpr::Unary { op, expr } => {
            let v = eval_bound_expr(expr, st, bound, runtime)?;
            eval_unary(*op, v)
        }
        BoundExpr::Binary { op, left, right } => {
            if matches!(op, MatchBinOp::And) {
                let lv = eval_bound_expr(left, st, bound, runtime)?;
                if matches!(lv, Value::Bool(false)) {
                    return Ok(Value::Bool(false));
                }
                let rv = eval_bound_expr(right, st, bound, runtime)?;
                return Ok(Value::Bool(
                    matches!(lv, Value::Bool(true)) && matches!(rv, Value::Bool(true)),
                ));
            }
            if matches!(op, MatchBinOp::Or) {
                let lv = eval_bound_expr(left, st, bound, runtime)?;
                if matches!(lv, Value::Bool(true)) {
                    return Ok(Value::Bool(true));
                }
                let rv = eval_bound_expr(right, st, bound, runtime)?;
                return Ok(Value::Bool(matches!(rv, Value::Bool(true))));
            }
            let lv = eval_bound_expr(left, st, bound, runtime)?;
            let rv = eval_bound_expr(right, st, bound, runtime)?;
            eval_binary(*op, lv, rv)
        }
        BoundExpr::IsNull { expr, negated } => {
            let v = eval_bound_expr(expr, st, bound, runtime)?;
            let is_n = matches!(v, Value::Null);
            Ok(Value::Bool(if *negated { !is_n } else { is_n }))
        }
        BoundExpr::InList {
            expr,
            list,
            negated,
        } => {
            let v = eval_bound_expr(expr, st, bound, runtime)?;
            if matches!(v, Value::Null) {
                return Ok(Value::Null);
            }
            let mut matched = false;
            for item in list {
                let iv = eval_bound_expr(item, st, bound, runtime)?;
                if equals(&v, &iv) == Some(true) {
                    matched = true;
                    break;
                }
            }
            Ok(Value::Bool(if *negated { !matched } else { matched }))
        }
        BoundExpr::ScalarCall { name, args } => {
            let vals: Vec<Value> = args
                .iter()
                .map(|a| eval_bound_expr(a, st, bound, runtime))
                .collect::<SpydResult<_>>()?;
            eval_scalar_call(name, vals)
        }
        BoundExpr::Agg { .. } => Err(SpydError::Internal(
            "aggregate evaluated outside aggregate pass".to_owned(),
        )),
    }
}

fn eval_unary(op: MatchUnaryOp, v: Value) -> SpydResult<Value> {
    if matches!(v, Value::Null) {
        return Ok(Value::Null);
    }
    match op {
        MatchUnaryOp::Not => Ok(Value::Bool(!matches!(v, Value::Bool(true)))),
        MatchUnaryOp::Neg => match v {
            Value::I64(n) => Ok(Value::I64(-n)),
            Value::F64(f) => Ok(Value::F64(-f)),
            other => match Number::of(&other) {
                Some(Number::Integer(i)) => Ok(Value::I64(-i as i64)),
                Some(n) => Ok(Value::F64(-n.to_f64())),
                None => Err(
                    QueryError::TypeError(format!("cannot negate {}", value_type(&other))).into(),
                ),
            },
        },
    }
}

fn eval_binary(op: MatchBinOp, l: Value, r: Value) -> SpydResult<Value> {
    if matches!(l, Value::Null) || matches!(r, Value::Null) {
        return Ok(Value::Null);
    }
    Ok(match op {
        MatchBinOp::Eq => Value::Bool(equals(&l, &r).unwrap_or(false)),
        MatchBinOp::Ne => Value::Bool(!equals(&l, &r).unwrap_or(false)),
        MatchBinOp::Lt => Value::Bool(
            compare(&l, &r)
                .ok_or_else(|| QueryError::TypeError("values are not comparable".into()))?
                == Ordering::Less,
        ),
        MatchBinOp::Le => Value::Bool(
            compare(&l, &r)
                .ok_or_else(|| QueryError::TypeError("values are not comparable".into()))?
                != Ordering::Greater,
        ),
        MatchBinOp::Gt => Value::Bool(
            compare(&l, &r)
                .ok_or_else(|| QueryError::TypeError("values are not comparable".into()))?
                == Ordering::Greater,
        ),
        MatchBinOp::Ge => Value::Bool(
            compare(&l, &r)
                .ok_or_else(|| QueryError::TypeError("values are not comparable".into()))?
                != Ordering::Less,
        ),
        MatchBinOp::And => {
            Value::Bool(matches!(l, Value::Bool(true)) && matches!(r, Value::Bool(true)))
        }
        MatchBinOp::Or => {
            Value::Bool(matches!(l, Value::Bool(true)) || matches!(r, Value::Bool(true)))
        }
        MatchBinOp::Contains | MatchBinOp::StartsWith | MatchBinOp::EndsWith => {
            let (Some(ls), Some(rs)) = (as_str(&l), as_str(&r)) else {
                return Err(QueryError::TypeError("string comparison requires text".into()).into());
            };
            let hit = match op {
                MatchBinOp::Contains => ls.contains(rs),
                MatchBinOp::StartsWith => ls.starts_with(rs),
                _ => ls.ends_with(rs),
            };
            Value::Bool(hit)
        }
        MatchBinOp::Add | MatchBinOp::Sub | MatchBinOp::Mul | MatchBinOp::Div | MatchBinOp::Mod => {
            let (Some(ln), Some(rn)) = (Number::of(&l), Number::of(&r)) else {
                return Err(QueryError::TypeError("arithmetic requires numbers".into()).into());
            };
            if let (Number::Integer(a), Number::Integer(b)) = (ln, rn)
                && !matches!(op, MatchBinOp::Div)
            {
                let res = match op {
                    MatchBinOp::Add => a.checked_add(b),
                    MatchBinOp::Sub => a.checked_sub(b),
                    MatchBinOp::Mul => a.checked_mul(b),
                    MatchBinOp::Mod => {
                        if b == 0 {
                            return Err(QueryError::Execution("division by zero".into()).into());
                        }
                        a.checked_rem(b)
                    }
                    _ => None,
                };
                if let Some(v) = res
                    && let Ok(i) = i64::try_from(v)
                {
                    return Ok(Value::I64(i));
                }
            }
            let (af, bf) = (ln.to_f64(), rn.to_f64());
            let f = match op {
                MatchBinOp::Add => af + bf,
                MatchBinOp::Sub => af - bf,
                MatchBinOp::Mul => af * bf,
                MatchBinOp::Div => {
                    if bf == 0.0 {
                        return Err(QueryError::Execution("division by zero".into()).into());
                    }
                    af / bf
                }
                MatchBinOp::Mod => {
                    if bf == 0.0 {
                        return Err(QueryError::Execution("division by zero".into()).into());
                    }
                    af % bf
                }
                _ => unreachable!(),
            };
            Value::F64(f)
        }
    })
}

fn eval_scalar_call(name: &str, args: Vec<Value>) -> SpydResult<Value> {
    match name {
        "lower" => match args.into_iter().next() {
            Some(Value::Null) | None => Ok(Value::Null),
            Some(v) => Ok(as_str(&v).map_or(Value::Null, |s| {
                Value::Text(Arc::from(s.to_ascii_lowercase()))
            })),
        },
        "upper" => match args.into_iter().next() {
            Some(Value::Null) | None => Ok(Value::Null),
            Some(v) => Ok(as_str(&v).map_or(Value::Null, |s| {
                Value::Text(Arc::from(s.to_ascii_uppercase()))
            })),
        },
        "abs" => match args.into_iter().next() {
            Some(Value::Null) | None => Ok(Value::Null),
            Some(Value::I64(i)) => Ok(Value::I64(i.saturating_abs())),
            Some(v) => match Number::of(&v) {
                Some(n) => Ok(Value::F64(n.to_f64().abs())),
                None => Err(QueryError::TypeError("`abs` expects a number".into()).into()),
            },
        },
        "coalesce" => Ok(args
            .into_iter()
            .find(|v| !matches!(v, Value::Null))
            .unwrap_or(Value::Null)),
        _ => Ok(Value::Null),
    }
}

fn as_str(v: &Value) -> Option<&str> {
    match v {
        Value::String(s) | Value::Text(s) => Some(s.as_ref()),
        _ => None,
    }
}

fn rows_equal(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| equals(x, y) == Some(true))
}
