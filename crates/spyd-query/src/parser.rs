//! The parser of SpydQL.
//!
//! The parser turns tokens into a [`Script`] by recursive descent. It reads
//! the text of a client, so it bounds the depth to which expressions and
//! pipelines may nest: a query that nested without limit would otherwise
//! exhaust the stack of the thread that parses it.
//!
//! Statements are separated by `;`, or simply follow each other: a pipeline
//! continues only with `|`, so the next statement starts where a pipeline
//! stops. Words that only mean something in one place, such as `filter` in a
//! policy or `system` as a source, are recognised there and remain usable as
//! names everywhere else.

use spyd_core::SpydResult;
use spyd_core::error::QueryError;
use spyd_core::types::datum::MAX_ARRAY_DEPTH;

use std::collections::BTreeMap;

use crate::ast::*;
use crate::lexer::tokenize;
use crate::token::{Keyword, Span, Token, TokenKind};

/// Deepest nesting of expressions, pipelines, arrays, and objects.
///
/// The deepest query takes about 220 KiB of stack to parse in an optimized
/// build, well within the stack of any thread that a server runs queries on.
pub const MAX_NESTING: usize = 64;

/// Parse every statement of `source`.
pub fn parse(source: &str) -> SpydResult<Script> {
    if crate::graph_match::looks_like_match(source) {
        let gm = crate::graph_match::parse_match(source)?;
        let span = gm.span;
        return Ok(Script {
            statements: vec![Statement {
                kind: StatementKind::GraphMatch(Box::new(gm)),
                span,
            }],
        });
    }
    let tokens = tokenize(source)?;
    let mut parser = Parser {
        source,
        tokens,
        position: 0,
        depth: 0,
    };
    parser.script()
}

/// Parse `source`, which has to hold exactly one expression, such as the
/// default of a field that the catalog stores as text.
pub fn parse_expression(source: &str) -> SpydResult<Expression> {
    let tokens = tokenize(source)?;
    let mut parser = Parser {
        source,
        tokens,
        position: 0,
        depth: 0,
    };
    let expression = parser.expression()?;
    if !parser.at(&TokenKind::End) {
        return parser.unexpected("the end of the expression");
    }
    Ok(expression)
}

/// Parse a procedure body: zero or more `let` variables and one pipeline,
/// loop, or `transaction { ... }` block.
pub fn parse_procedure_body(source: &str) -> SpydResult<ProcedureBody> {
    let tokens = tokenize(source)?;
    let mut parser = Parser {
        source,
        tokens,
        position: 0,
        depth: 0,
    };
    let body = parser.procedure_body()?;
    if !parser.at(&TokenKind::End) {
        return parser.unexpected("the end of the procedure body");
    }
    Ok(body)
}

/// Parse `source`, which has to hold exactly one statement.
pub fn parse_statement(source: &str) -> SpydResult<Statement> {
    let mut script = parse(source)?;
    match script.statements.len() {
        1 => Ok(script.statements.remove(0)),
        0 => Err(QueryError::ParseError {
            position: 0,
            message: "the text holds no statement".to_owned(),
        }
        .into()),
        count => {
            let position = script.statements[1].span.start;
            let (line, column) = Span::new(position, position).line_and_column(source);
            Err(QueryError::ParseError {
                position,
                message: format!(
                    "line {line}, column {column}: expected one statement, found {count}"
                ),
            }
            .into())
        }
    }
}

struct Parser<'a> {
    source: &'a str,
    tokens: Vec<Token>,
    position: usize,
    depth: usize,
}

type PrivilegeList = (Vec<Name>, BTreeMap<String, Vec<Name>>);

impl Parser<'_> {
    // ------------------------------------------------------------- tokens

    fn peek(&self) -> &Token {
        // The lexer always ends the tokens with `End`, and the parser never
        // moves past it.
        &self.tokens[self.position.min(self.tokens.len() - 1)]
    }

    fn peek_at(&self, offset: usize) -> &Token {
        &self.tokens[(self.position + offset).min(self.tokens.len() - 1)]
    }

    fn kind(&self) -> &TokenKind {
        &self.peek().kind
    }

    fn advance(&mut self) -> Token {
        let token = self.peek().clone();
        if token.kind != TokenKind::End {
            self.position += 1;
        }
        token
    }

    /// The span that ends with the token before the current one.
    fn since(&self, start: Span) -> Span {
        let end = if self.position == 0 {
            start.end
        } else {
            self.tokens[self.position - 1].span.end
        };
        Span::new(start.start, end.max(start.start))
    }

    fn at(&self, kind: &TokenKind) -> bool {
        self.kind() == kind
    }

    fn eat(&mut self, kind: &TokenKind) -> bool {
        if self.at(kind) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect(&mut self, kind: &TokenKind, what: &str) -> SpydResult<Token> {
        if self.at(kind) {
            Ok(self.advance())
        } else {
            self.unexpected(what)
        }
    }

    fn at_keyword(&self, keyword: Keyword) -> bool {
        self.kind() == &TokenKind::Keyword(keyword)
    }

    fn eat_keyword(&mut self, keyword: Keyword) -> bool {
        self.eat(&TokenKind::Keyword(keyword))
    }

    fn expect_keyword(&mut self, keyword: Keyword) -> SpydResult<Token> {
        self.expect(
            &TokenKind::Keyword(keyword),
            &format!("`{}`", keyword.as_str()),
        )
    }

    /// Whether the token is the unquoted word `word`, in any case.
    fn word_at(&self, offset: usize, word: &str) -> bool {
        matches!(
            &self.peek_at(offset).kind,
            TokenKind::Identifier { name, quoted: false } if name.eq_ignore_ascii_case(word)
        )
    }

    fn at_word(&self, word: &str) -> bool {
        self.word_at(0, word)
    }

    fn eat_word(&mut self, word: &str) -> bool {
        if self.at_word(word) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect_word(&mut self, word: &str) -> SpydResult<Token> {
        if self.at_word(word) {
            Ok(self.advance())
        } else {
            self.unexpected(&format!("`{word}`"))
        }
    }

    fn error_at(&self, span: Span, message: impl Into<String>) -> spyd_core::SpydError {
        let (line, column) = span.line_and_column(self.source);
        QueryError::ParseError {
            position: span.start,
            message: format!("line {line}, column {column}: {}", message.into()),
        }
        .into()
    }

    fn unexpected<T>(&self, what: &str) -> SpydResult<T> {
        let token = self.peek();
        Err(self.error_at(token.span, format!("expected {what}, found {}", token.kind)))
    }

    /// Run `parse` one level deeper, refusing to go past [`MAX_NESTING`].
    fn nested<T>(&mut self, parse: impl FnOnce(&mut Self) -> SpydResult<T>) -> SpydResult<T> {
        let depth = self.depth;
        self.charge()?;
        let result = parse(self);
        self.depth = depth;
        result
    }

    // -------------------------------------------------------------- names

    fn name(&mut self, what: &str) -> SpydResult<Name> {
        match self.kind().clone() {
            TokenKind::Identifier { name, .. } => {
                let token = self.advance();
                Ok(Name::new(name, token.span))
            }
            TokenKind::Keyword(keyword) => {
                let span = self.peek().span;
                Err(self.error_at(
                    span,
                    format!(
                        "expected {what}, found the reserved word `{}`; quote it as `{}` with backticks to use it as a name",
                        keyword.as_str(),
                        keyword.as_str()
                    ),
                ))
            }
            _ => self.unexpected(what),
        }
    }

    /// A name of an object that a schema holds, such as a collection, a view,
    /// a function, or a sequence: `name` or `schema.name`.
    ///
    /// A dot is part of the name only when a name follows it, so a pipeline
    /// that names a collection stays what it is.
    fn object_name(&mut self, what: &str) -> SpydResult<Name> {
        let first = self.name(what)?;
        if !self.at(&TokenKind::Dot)
            || !matches!(self.peek_at(1).kind, TokenKind::Identifier { .. })
        {
            return Ok(first);
        }
        self.advance();
        let second = self.name(what)?;
        let span = first.span.to(second.span);
        Ok(Name::qualified(first, second.value, span))
    }

    /// A collation name, written as an identifier or a quoted locale tag.
    fn collation_value(&mut self) -> SpydResult<(crate::collation::Collation, crate::token::Span)> {
        let (written, span) = match self.kind().clone() {
            TokenKind::Identifier { name, .. } => (name, self.peek().span),
            TokenKind::String(text) => (text, self.peek().span),
            _ => return self.unexpected("a collation"),
        };
        self.advance();
        let collation = crate::collation::Collation::parse(&written).ok_or_else(|| {
            self.error_at(
                span,
                format!(
                    "there is no collation `{written}`; write `binary`, `nocase`, or a built-in \
                     locale such as \"de-DE\""
                ),
            )
        })?;
        Ok((collation, span))
    }

    /// A name where any word, reserved or not, is accepted, such as a
    /// privilege or an audited action.
    fn word_name(&mut self, what: &str) -> SpydResult<Name> {
        match self.kind().clone() {
            TokenKind::Identifier { name, .. } => {
                let token = self.advance();
                Ok(Name::new(name, token.span))
            }
            TokenKind::Keyword(keyword) => {
                let token = self.advance();
                Ok(Name::new(keyword.as_str(), token.span))
            }
            _ => self.unexpected(what),
        }
    }

    fn name_list(&mut self, what: &str) -> SpydResult<Vec<Name>> {
        let mut names = vec![self.name(what)?];
        while self.eat(&TokenKind::Comma) {
            names.push(self.name(what)?);
        }
        Ok(names)
    }

    fn word_list(&mut self, what: &str) -> SpydResult<Vec<Name>> {
        let mut names = vec![self.word_name_or_star(what)?];
        while self.eat(&TokenKind::Comma) {
            names.push(self.word_name_or_star(what)?);
        }
        Ok(names)
    }

    fn word_name_or_star(&mut self, what: &str) -> SpydResult<Name> {
        if self.at(&TokenKind::Star) {
            let token = self.advance();
            return Ok(Name::new("*", token.span));
        }
        self.word_name(what)
    }

    fn parenthesized_word_names(&mut self, what: &str) -> SpydResult<Vec<Name>> {
        self.expect(&TokenKind::LeftParen, "`(`")?;
        let mut names = vec![self.word_name(what)?];
        while self.eat(&TokenKind::Comma) {
            names.push(self.word_name(what)?);
        }
        self.expect(&TokenKind::RightParen, "`)`")?;
        Ok(names)
    }

    /// The privileges of a role rule, and the fields named after each one:
    /// `select(email, name), update(phone)`.
    fn privilege_list(&mut self) -> SpydResult<PrivilegeList> {
        let mut privileges = Vec::new();
        let mut fields: BTreeMap<String, Vec<Name>> = BTreeMap::new();
        loop {
            let privilege = self.word_name("a privilege")?;
            if self.at(&TokenKind::LeftParen) {
                let names = self.parenthesized_word_names("a field")?;
                fields
                    .entry(privilege.value.clone())
                    .or_default()
                    .extend(names);
            }
            privileges.push(privilege);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        Ok((privileges, fields))
    }

    fn parenthesized_names(&mut self, what: &str) -> SpydResult<Vec<Name>> {
        self.expect(&TokenKind::LeftParen, "`(`")?;
        let names = self.name_list(what)?;
        self.expect(&TokenKind::RightParen, "`)`")?;
        Ok(names)
    }

    // --------------------------------------------------------- statements

    fn script(&mut self) -> SpydResult<Script> {
        let mut statements = Vec::new();
        loop {
            while self.eat(&TokenKind::Semicolon) {}
            if self.at(&TokenKind::End) {
                return Ok(Script { statements });
            }
            statements.push(self.statement()?);
            // Without a `;`, the next statement starts on a line of its own,
            // so that a stray word, as in `pick name email`, is an error and
            // not a statement.
            if !(self.at(&TokenKind::End)
                || self.at(&TokenKind::Semicolon)
                || (self.starts_statement() && self.on_new_line()))
            {
                return self.unexpected("`|`, `;`, or a new statement on a line of its own");
            }
        }
    }

    /// Whether a line break separates the current token from the one before.
    fn on_new_line(&self) -> bool {
        let Some(previous) = self
            .position
            .checked_sub(1)
            .map(|index| &self.tokens[index])
        else {
            return true;
        };
        self.source
            .get(previous.span.end..self.peek().span.start)
            .is_some_and(|between| between.contains('\n'))
    }

    /// Whether the current token can start a statement.
    fn starts_statement(&self) -> bool {
        matches!(
            self.kind(),
            TokenKind::Identifier { .. }
                | TokenKind::LeftParen
                | TokenKind::Keyword(
                    Keyword::Create | Keyword::Explain | Keyword::Policy | Keyword::Audit
                )
        )
    }

    fn statement(&mut self) -> SpydResult<Statement> {
        let start = self.peek().span;
        let kind = match self.kind() {
            TokenKind::Keyword(Keyword::Create) => self.create()?,
            TokenKind::Keyword(Keyword::Explain) => {
                self.advance();
                // `explain analyze | ...` reads a collection named `analyze`.
                let analyze = self.peek_at(1).kind != TokenKind::Pipe && self.eat_word("analyze");
                StatementKind::Explain {
                    analyze,
                    query: self.query()?,
                }
            }
            TokenKind::Keyword(Keyword::Policy) => StatementKind::Policy(self.collection_policy()?),
            TokenKind::Keyword(Keyword::Audit) => StatementKind::Audit(self.audit()?),
            _ if self.at_word("nextval") => {
                self.advance();
                StatementKind::NextVal {
                    name: self.object_name("a sequence")?,
                }
            }
            _ if self.at_merge() => StatementKind::Merge(Box::new(self.merge(Vec::new())?)),
            // A `with` block is followed by the statement that reads it: a
            // pipeline, or a merge whose source names a definition.
            _ if self.at_cte() => self.nested(|parser| {
                let ctes = parser.ctes()?;
                parser.expect(
                    &TokenKind::Pipe,
                    "`|` and the statement that reads the common table expressions",
                )?;
                if parser.at_merge() {
                    return Ok(StatementKind::Merge(Box::new(parser.merge(ctes)?)));
                }
                Ok(StatementKind::Query(
                    parser.pipeline_after_ctes(ctes, start)?,
                ))
            })?,
            _ if self.at_word("drop") && self.ddl_follows() => self.drop()?,
            _ if self.at_word("reindex")
                && (self.peek_at(1).kind == TokenKind::Keyword(Keyword::Index)
                    || self.peek_at(1).kind == TokenKind::Keyword(Keyword::Collection)) =>
            {
                self.reindex()?
            }
            _ if self.at_word("maintain") && self.peek_at(1).kind != TokenKind::Pipe => {
                self.advance();
                StatementKind::Maintain
            }
            _ if self.at_word("read") && self.word_at(1, "change") => {
                self.advance();
                self.advance();
                self.expect_word("stream")?;
                let name = self.object_name("a change stream")?;
                let limit = if self.eat_word("limit") {
                    Some(self.count("a limit")?)
                } else {
                    None
                };
                StatementKind::ReadChangeStream { name, limit }
            }
            _ if self.at_word("ack") && self.word_at(1, "change") => {
                self.advance();
                self.advance();
                self.expect_word("stream")?;
                let name = self.object_name("a change stream")?;
                let sequence = self.count("a sequence")?;
                StatementKind::AckChangeStream { name, sequence }
            }
            _ if self.at_word("run") && self.word_at(1, "stream") && self.word_at(2, "job") => {
                self.advance();
                self.advance();
                self.advance();
                StatementKind::RunStreamJob {
                    name: self.object_name("a stream job")?,
                }
            }
            _ if self.at_word("run") && self.word_at(1, "pipeline") => {
                self.advance();
                self.advance();
                StatementKind::RunPipeline {
                    name: self.object_name("a pipeline")?,
                }
            }
            _ if self.at_word("run") && self.word_at(1, "transform") => {
                self.advance();
                self.advance();
                StatementKind::RunTransform {
                    name: self.object_name("a transform")?,
                }
            }
            _ if self.at_word("refresh") && self.word_at(1, "materialized") => {
                self.advance();
                self.advance();
                self.expect_word("view")?;
                let name = self.object_name("a materialized view")?;
                StatementKind::RefreshMaterializedView {
                    name,
                    full: self.eat_word("full"),
                }
            }
            _ if self.at_procedure_call() => self.call_procedure()?,
            _ if self.at_word("alter")
                && self.peek_at(1).kind == TokenKind::Keyword(Keyword::Collection) =>
            {
                self.advance();
                self.advance();
                StatementKind::AlterCollection(self.alter_collection()?)
            }
            _ if self.at_word("truncate")
                && self.peek_at(1).kind == TokenKind::Keyword(Keyword::Collection) =>
            {
                self.advance();
                self.advance();
                StatementKind::TruncateCollection {
                    name: self.object_name("a collection")?,
                }
            }
            _ if self.at_word("search")
                && !matches!(
                    self.peek_at(1).kind,
                    TokenKind::Pipe | TokenKind::Dot | TokenKind::End | TokenKind::Semicolon
                ) =>
            {
                StatementKind::GlobalSearch(Box::new(self.global_search()?))
            }
            _ if self.at_word("suggest")
                && !matches!(
                    self.peek_at(1).kind,
                    TokenKind::Pipe | TokenKind::Dot | TokenKind::End | TokenKind::Semicolon
                ) =>
            {
                StatementKind::Suggest(self.suggest_statement()?)
            }
            _ if self.transaction_word().is_some() => {
                let kind = self.transaction_word().unwrap_or(StatementKind::Begin);
                self.advance();
                self.eat_word("transaction");
                kind
            }
            _ => StatementKind::Query(self.query()?),
        };
        Ok(Statement {
            kind,
            span: self.since(start),
        })
    }

    fn search_clause_expr(&mut self) -> SpydResult<Expression> {
        self.nested(|parser| parser.binary_expression(Power::Sum))
    }

    fn global_search(&mut self) -> SpydResult<GlobalSearchStatement> {
        let start = self.peek().span;
        self.advance(); // `search`
        let query = self.search_clause_expr()?;
        let mut targets = Vec::new();
        let mut saw_targets = false;
        let mut boosts = Vec::new();
        let mut saw_boosts = false;
        let mut min_match = None;
        let mut take = None;
        let mut skip = None;
        loop {
            if self.eat_keyword(Keyword::In) || self.eat_word("in") {
                if saw_targets {
                    return Err(
                        self.error_at(self.peek().span, "duplicate `in` clause in `search`")
                    );
                }
                saw_targets = true;
                targets = self.search_targets()?;
            } else if self.eat_word("boost") {
                if saw_boosts {
                    return Err(
                        self.error_at(self.peek().span, "duplicate `boost` clause in `search`")
                    );
                }
                saw_boosts = true;
                boosts = self.search_boosts()?;
            } else if self.eat_word("min_match") {
                if min_match.is_some() {
                    return Err(
                        self.error_at(self.peek().span, "duplicate `min_match` clause in `search`")
                    );
                }
                min_match = Some(self.search_clause_expr()?);
            } else if self.eat_keyword(Keyword::Take) || self.eat_word("limit") {
                if take.is_some() {
                    return Err(
                        self.error_at(self.peek().span, "duplicate `take` clause in `search`")
                    );
                }
                take = Some(self.search_clause_expr()?);
            } else if self.eat_keyword(Keyword::Skip) || self.eat_word("offset") {
                if skip.is_some() {
                    return Err(
                        self.error_at(self.peek().span, "duplicate `skip` clause in `search`")
                    );
                }
                skip = Some(self.search_clause_expr()?);
            } else {
                break;
            }
        }
        Ok(GlobalSearchStatement {
            query,
            targets,
            boosts,
            min_match,
            take,
            skip,
            span: self.since(start),
        })
    }

    fn suggest_statement(&mut self) -> SpydResult<SuggestStatement> {
        let start = self.peek().span;
        self.advance(); // `suggest`
        let prefix = self.search_clause_expr()?;
        let mut targets = Vec::new();
        let mut saw_targets = false;
        let mut take = None;
        loop {
            if self.eat_keyword(Keyword::In) || self.eat_word("in") {
                if saw_targets {
                    return Err(
                        self.error_at(self.peek().span, "duplicate `in` clause in `suggest`")
                    );
                }
                saw_targets = true;
                targets = self.search_targets()?;
            } else if self.eat_keyword(Keyword::Take) || self.eat_word("limit") {
                if take.is_some() {
                    return Err(
                        self.error_at(self.peek().span, "duplicate `take` clause in `suggest`")
                    );
                }
                take = Some(self.search_clause_expr()?);
            } else {
                break;
            }
        }
        Ok(SuggestStatement {
            prefix,
            targets,
            take,
            span: self.since(start),
        })
    }

    fn search_targets(&mut self) -> SpydResult<Vec<SearchTarget>> {
        self.expect(&TokenKind::LeftParen, "`(`")?;
        if self.at(&TokenKind::RightParen) {
            return self.unexpected("at least one collection name or pattern");
        }
        let mut targets = vec![self.search_target()?];
        while self.eat(&TokenKind::Comma) {
            targets.push(self.search_target()?);
        }
        self.expect(&TokenKind::RightParen, "`)`")?;
        Ok(targets)
    }

    fn search_target(&mut self) -> SpydResult<SearchTarget> {
        if let TokenKind::String(text) = self.kind().clone() {
            let span = self.advance().span;
            if text.is_empty() {
                return Err(self.error_at(span, "search target pattern must not be empty"));
            }
            let (schema, pattern) = if let Some((s, p)) = text.split_once('.') {
                if s.is_empty() || p.is_empty() || s.contains('*') {
                    return Err(self.error_at(span, format!("invalid search target `{text}`")));
                }
                (Some(s.to_owned()), p.to_owned())
            } else {
                (None, text)
            };
            let is_wildcard = pattern.contains('*');
            return Ok(SearchTarget {
                schema,
                pattern,
                is_wildcard,
                span,
            });
        }
        let start = self.peek().span;
        let Some(first) = self.search_target_fragment() else {
            return self.unexpected("a collection name or wildcard pattern");
        };
        let mut schema = None;
        let mut pattern = first;
        let mut last_end = self.tokens[self.position - 1].span.end;
        loop {
            let tok = self.peek();
            if tok.kind == TokenKind::Dot
                && schema.is_none()
                && !pattern.contains('*')
                && tok.span.start == last_end
            {
                schema = Some(std::mem::take(&mut pattern));
                self.advance();
                let Some(next) = self.search_target_fragment() else {
                    return self.unexpected("a collection name or wildcard pattern after `.`");
                };
                pattern.push_str(&next);
                last_end = self.tokens[self.position - 1].span.end;
                continue;
            }
            if tok.span.start != last_end {
                break;
            }
            let Some(frag) = self.search_target_fragment() else {
                break;
            };
            pattern.push_str(&frag);
            last_end = self.tokens[self.position - 1].span.end;
        }
        let is_wildcard = pattern.contains('*');
        Ok(SearchTarget {
            schema,
            pattern,
            is_wildcard,
            span: self.since(start),
        })
    }

    fn search_target_fragment(&mut self) -> Option<String> {
        let frag = match self.kind().clone() {
            TokenKind::Identifier { name, .. } => name,
            TokenKind::Keyword(kw) => kw.as_str().to_owned(),
            TokenKind::Star => "*".to_owned(),
            TokenKind::Minus => "-".to_owned(),
            TokenKind::Integer(n) => n.to_string(),
            _ => return None,
        };
        self.advance();
        Some(frag)
    }

    fn search_boosts(&mut self) -> SpydResult<Vec<SearchFieldBoost>> {
        self.expect(&TokenKind::LeftParen, "`(`")?;
        if self.at(&TokenKind::RightParen) {
            return self.unexpected("at least one `field: weight` entry");
        }
        let mut boosts = Vec::new();
        loop {
            let field = self.word_name("a field name")?;
            self.expect(&TokenKind::Colon, "`:`")?;
            let weight = self.expression()?;
            boosts.push(SearchFieldBoost { field, weight });
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RightParen, "`)`")?;
        Ok(boosts)
    }

    /// `begin`, `commit`, or `rollback` as a statement of its own, and not as
    /// the name of a collection that a pipeline reads.
    fn transaction_word(&self) -> Option<StatementKind> {
        let next = &self.peek_at(1).kind;
        if next == &TokenKind::Pipe {
            return None;
        }
        if self.at_word("begin") {
            Some(StatementKind::Begin)
        } else if self.at_word("commit") {
            Some(StatementKind::Commit)
        } else if self.at_word("rollback") {
            Some(StatementKind::Rollback)
        } else {
            None
        }
    }

    fn ddl_follows(&self) -> bool {
        let or_replace =
            self.peek_at(1).kind == TokenKind::Keyword(Keyword::Or) && self.word_at(2, "replace");
        if or_replace {
            return self.word_at(3, "procedure")
                || self.word_at(3, "function")
                || self.word_at(3, "aggregate")
                || self.word_at(3, "role")
                || self.peek_at(3).kind == TokenKind::Keyword(Keyword::Policy);
        }
        self.word_at(1, "view")
            || self.word_at(1, "role")
            || self.peek_at(1).kind == TokenKind::Keyword(Keyword::Policy)
            || self.word_at(1, "external")
            || self.word_at(1, "function")
            || self.word_at(1, "procedure")
            || self.word_at(1, "aggregate")
            || self.word_at(1, "type")
            || self.word_at(1, "trigger")
            || self.word_at(1, "sequence")
            || self.word_at(1, "schema")
            || self.word_at(1, "materialized")
            || (self.word_at(1, "change") && self.word_at(2, "stream"))
            || (self.word_at(1, "data") && self.word_at(2, "stream"))
            || self.word_at(1, "transform")
            || self.word_at(1, "archive")
            || self.word_at(1, "pipeline")
            || (self.word_at(1, "stream") && self.word_at(2, "job"))
            || matches!(
                self.peek_at(1).kind,
                TokenKind::Keyword(Keyword::Collection | Keyword::Index)
            )
    }

    /// Whether the tokens start `call name(...)` rather than a pipeline that
    /// reads a collection called `call`.
    fn at_procedure_call(&self) -> bool {
        if !self.at_word("call") || !matches!(self.peek_at(1).kind, TokenKind::Identifier { .. }) {
            return false;
        }
        self.peek_at(2).kind == TokenKind::LeftParen
            || (self.peek_at(2).kind == TokenKind::Dot
                && matches!(self.peek_at(3).kind, TokenKind::Identifier { .. })
                && self.peek_at(4).kind == TokenKind::LeftParen)
    }

    fn call_procedure(&mut self) -> SpydResult<StatementKind> {
        self.expect_word("call")?;
        let name = self.object_name("the name of the procedure")?;
        self.expect(
            &TokenKind::LeftParen,
            "`(` and the arguments of the procedure",
        )?;
        let mut arguments = Vec::new();
        if !self.at(&TokenKind::RightParen) {
            loop {
                arguments.push(self.expression()?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        self.expect(&TokenKind::RightParen, "`,` or `)`")?;
        Ok(StatementKind::CallProcedure { name, arguments })
    }

    fn eat_arrow(&mut self) -> bool {
        if self.at(&TokenKind::Minus)
            && self.peek_at(1).kind == TokenKind::Greater
            && self.peek().span.end == self.peek_at(1).span.start
        {
            self.advance();
            self.advance();
            true
        } else {
            false
        }
    }

    fn function_definition(&mut self, or_replace: bool) -> SpydResult<StatementKind> {
        let name = self.object_name("the name of the function")?;
        let mut parameters = Vec::new();
        if self.eat(&TokenKind::LeftParen) {
            if !self.at(&TokenKind::RightParen) {
                loop {
                    let start = self.peek().span;
                    let has_named_param =
                        matches!(self.peek_at(1).kind, TokenKind::Identifier { .. })
                            && self.peek_at(2).kind == TokenKind::Colon;
                    let mode = if has_named_param && self.eat_word("inout") {
                        crate::catalog::ParameterMode::InOut
                    } else if has_named_param && self.eat_word("out") {
                        crate::catalog::ParameterMode::Out
                    } else {
                        if has_named_param {
                            let _ = self.eat_keyword(Keyword::In);
                        }
                        crate::catalog::ParameterMode::In
                    };
                    let parameter = self.name("the name of a parameter")?;
                    self.expect(&TokenKind::Colon, "`:` and the type of the parameter")?;
                    let data_type = self.type_name()?;
                    parameters.push(ProcedureParameterDefinition {
                        mode,
                        name: parameter,
                        data_type,
                        span: self.since(start),
                    });
                    if !self.eat(&TokenKind::Comma) {
                        break;
                    }
                }
            }
            self.expect(&TokenKind::RightParen, "`,` or `)`")?;
        }
        let return_def = if self.eat_arrow() || self.eat_word("returns") {
            if self.at_word("table") && self.peek_at(1).kind == TokenKind::LeftParen {
                self.advance();
                self.advance();
                let mut columns = Vec::new();
                while !self.at(&TokenKind::RightParen) {
                    let col_start = self.peek().span;
                    let col_name = self.name("a column name")?;
                    self.expect(&TokenKind::Colon, "`:`")?;
                    let data_type = self.type_name()?;
                    columns.push(crate::ast::TypeFieldDefinition {
                        name: col_name,
                        data_type,
                        span: self.since(col_start),
                    });
                    if !self.eat(&TokenKind::Comma) {
                        break;
                    }
                }
                self.expect(&TokenKind::RightParen, "`)` after table columns")?;
                crate::ast::FunctionReturnDef::Table(columns)
            } else {
                crate::ast::FunctionReturnDef::Scalar(Some(self.type_name()?))
            }
        } else {
            crate::ast::FunctionReturnDef::Scalar(None)
        };
        let mut language = crate::catalog::FunctionLanguage::Spydql;
        let mut wasm_export: Option<String> = None;
        loop {
            if self.eat_word("language") {
                let lang_span = self.peek().span;
                let word =
                    self.word("function language (`spydql`, `sql`, `plpgsql`, or `wasm`)")?;
                language = match word.to_ascii_lowercase().as_str() {
                    "spydql" => crate::catalog::FunctionLanguage::Spydql,
                    "sql" => crate::catalog::FunctionLanguage::Sql,
                    "plpgsql" => crate::catalog::FunctionLanguage::Plpgsql,
                    "wasm" => crate::catalog::FunctionLanguage::Wasm,
                    _ => {
                        return Err(self.error_at(
                            lang_span,
                            format!("unsupported function language `{word}`"),
                        ));
                    }
                };
            } else if self.eat_word("entry") || self.eat_word("export") {
                match self.kind().clone() {
                    TokenKind::String(text) => {
                        self.advance();
                        wasm_export = Some(text);
                    }
                    TokenKind::Identifier { name, .. } => {
                        self.advance();
                        wasm_export = Some(name);
                    }
                    _ => return self.unexpected("export function name string"),
                }
            } else {
                break;
            }
        }
        self.expect_keyword(Keyword::As)?;
        let source = if language == crate::catalog::FunctionLanguage::Wasm {
            match self.kind().clone() {
                TokenKind::String(payload) => {
                    self.advance();
                    payload
                }
                _ => return self.unexpected("WebAssembly module payload string"),
            }
        } else if matches!(return_def, crate::ast::FunctionReturnDef::Table(_))
            || self.at(&TokenKind::LeftBrace)
            || self.at_word("let")
            || self.at_word("return")
            || self.at_word("while")
            || self.at_word("repeat")
            || (self.at_word("if") && self.peek_at(1).kind != TokenKind::Pipe)
        {
            let body = self.procedure_body()?;
            self.source
                .get(body.span.start..body.span.end)
                .ok_or_else(|| self.error_at(body.span, "the function source is out of range"))?
                .to_owned()
        } else {
            let expression = self.expression()?;
            self.source
                .get(expression.span.start..expression.span.end)
                .ok_or_else(|| {
                    self.error_at(expression.span, "the function source is out of range")
                })?
                .to_owned()
        };
        Ok(StatementKind::CreateFunction {
            name,
            parameters,
            return_def,
            language,
            wasm_export,
            or_replace,
            source,
        })
    }

    fn aggregate_definition(&mut self, or_replace: bool) -> SpydResult<StatementKind> {
        let name = self.object_name("the name of the aggregate")?;
        self.expect(&TokenKind::LeftParen, "`(` and the input type")?;
        let input_type = self.type_name()?;
        self.expect(&TokenKind::RightParen, "`)` after the input type")?;
        self.expect_word("state")?;
        let state_type = self.type_name()?;
        let _ = self.eat(&TokenKind::Comma);
        let return_type = if self.eat_arrow() || self.eat_word("returns") {
            let ty = self.type_name()?;
            let _ = self.eat(&TokenKind::Comma);
            Some(ty)
        } else {
            None
        };
        let mut init_source = None;
        let mut step_source = None;
        let mut combine_source = None;
        let mut final_source = None;
        loop {
            if self.eat_word("init") {
                let expr = self.expression()?;
                let s = self
                    .source
                    .get(expr.span.start..expr.span.end)
                    .ok_or_else(|| self.error_at(expr.span, "init expression out of range"))?
                    .to_owned();
                init_source = Some(s);
            } else if self.eat_word("step") {
                let expr = self.expression()?;
                let s = self
                    .source
                    .get(expr.span.start..expr.span.end)
                    .ok_or_else(|| self.error_at(expr.span, "step expression out of range"))?
                    .to_owned();
                step_source = Some(s);
            } else if self.eat_word("combine") {
                let expr = self.expression()?;
                let s = self
                    .source
                    .get(expr.span.start..expr.span.end)
                    .ok_or_else(|| self.error_at(expr.span, "combine expression out of range"))?
                    .to_owned();
                combine_source = Some(s);
            } else if self.eat_word("final") {
                let expr = self.expression()?;
                let s = self
                    .source
                    .get(expr.span.start..expr.span.end)
                    .ok_or_else(|| self.error_at(expr.span, "final expression out of range"))?
                    .to_owned();
                final_source = Some(s);
            } else {
                break;
            }
            let _ = self.eat(&TokenKind::Comma);
        }
        let init_source = init_source.ok_or_else(|| {
            self.error_at(name.span, "aggregate definition requires `init <expr>`")
        })?;
        let step_source = step_source.ok_or_else(|| {
            self.error_at(name.span, "aggregate definition requires `step <expr>`")
        })?;
        Ok(StatementKind::CreateAggregate {
            name,
            input_type,
            state_type,
            return_type,
            init_source,
            step_source,
            combine_source,
            final_source,
            or_replace,
        })
    }

    fn procedure_definition(&mut self, or_replace: bool) -> SpydResult<StatementKind> {
        let name = self.object_name("the name of the procedure")?;
        self.expect(
            &TokenKind::LeftParen,
            "`(` and the parameters of the procedure",
        )?;
        let mut parameters = Vec::new();
        if !self.at(&TokenKind::RightParen) {
            loop {
                let start = self.peek().span;
                let has_named_param = matches!(self.peek_at(1).kind, TokenKind::Identifier { .. })
                    && self.peek_at(2).kind == TokenKind::Colon;
                let mode = if has_named_param && self.eat_word("inout") {
                    crate::catalog::ParameterMode::InOut
                } else if has_named_param && self.eat_word("out") {
                    crate::catalog::ParameterMode::Out
                } else {
                    if has_named_param {
                        let _ = self.eat_keyword(Keyword::In);
                    }
                    crate::catalog::ParameterMode::In
                };
                let parameter = self.name("the name of a parameter")?;
                self.expect(&TokenKind::Colon, "`:` and the type of the parameter")?;
                let data_type = self.type_name()?;
                parameters.push(ProcedureParameterDefinition {
                    mode,
                    name: parameter,
                    data_type,
                    span: self.since(start),
                });
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
        }
        self.expect(&TokenKind::RightParen, "`,` or `)`")?;
        let security = if self.eat_word("security") {
            if self.eat_word("definer") {
                ProcedureSecurity::Definer
            } else if self.eat_word("invoker") {
                ProcedureSecurity::Invoker
            } else {
                return self.unexpected("`definer` or `invoker`");
            }
        } else {
            ProcedureSecurity::Invoker
        };
        self.expect_keyword(Keyword::As)?;
        let body = self.procedure_body()?;
        let source = self
            .source
            .get(body.span.start..body.span.end)
            .ok_or_else(|| self.error_at(body.span, "the procedure source is out of range"))?
            .to_owned();
        Ok(StatementKind::CreateProcedure {
            name,
            parameters,
            security,
            or_replace,
            source,
        })
    }

    fn at_procedure_block_statement(&self) -> bool {
        self.at(&TokenKind::LeftBrace)
            || (self.at_word("if") && self.peek_at(1).kind != TokenKind::Pipe)
            || self.at_keyword(Keyword::Case)
            || (self.at_word("try") && self.peek_at(1).kind == TokenKind::LeftBrace)
            || (self.at_word("cursor")
                && matches!(self.peek_at(1).kind, TokenKind::Identifier { .. })
                && self.peek_at(2).kind == TokenKind::Assign)
            || (self.at_word("fetch") && (self.word_at(1, "cursor") || self.word_at(1, "from")))
            || (self.at_word("close") && self.word_at(1, "cursor"))
            || (self.at_word("return") && self.peek_at(1).kind != TokenKind::Pipe)
            || (self.at_word("raise") && self.peek_at(1).kind != TokenKind::Pipe)
            || (self.at_word("savepoint")
                && matches!(self.peek_at(1).kind, TokenKind::Identifier { .. }))
            || (self.at_word("rollback") && self.word_at(1, "to"))
            || (self.at_word("release")
                && (self.word_at(1, "savepoint")
                    || matches!(self.peek_at(1).kind, TokenKind::Identifier { .. })))
            || self.at_procedure_call()
            || (self.at_word("break") && self.peek_at(1).kind != TokenKind::Pipe)
            || (self.at_word("continue") && self.peek_at(1).kind != TokenKind::Pipe)
            || (self.at_word("let") && matches!(self.peek_at(2).kind, TokenKind::Colon))
            || (self.at_word("for")
                && self.peek_at(2).kind == TokenKind::Keyword(Keyword::In)
                && self.word_at(3, "cursor"))
            || self.at_word("select_into")
    }

    fn procedure_block(&mut self) -> SpydResult<Vec<ProcedureStatement>> {
        self.expect(&TokenKind::LeftBrace, "`{` and procedural statements")?;
        let mut statements = Vec::new();
        while !self.at(&TokenKind::RightBrace) && !self.at(&TokenKind::End) {
            statements.push(self.procedure_statement()?);
            let _ = self.eat(&TokenKind::Semicolon);
        }
        self.expect(&TokenKind::RightBrace, "`}` after procedural block")?;
        Ok(statements)
    }

    fn procedure_statement(&mut self) -> SpydResult<ProcedureStatement> {
        let start = self.peek().span;
        if self.at_word("let") && matches!(self.peek_at(1).kind, TokenKind::Identifier { .. }) {
            self.advance();
            let name = self.name("the name of a variable")?;
            let data_type = if self.eat(&TokenKind::Colon) {
                Some(self.type_name()?)
            } else {
                None
            };
            self.expect(&TokenKind::Assign, "`=` and the variable expression")?;
            let expression = self.expression()?;
            let span = start.to(expression.span);
            return Ok(ProcedureStatement::Let {
                name,
                data_type,
                expression,
                span,
            });
        }
        if self.at_keyword(Keyword::Set)
            && matches!(self.peek_at(1).kind, TokenKind::Identifier { .. })
            && self.peek_at(2).kind == TokenKind::Assign
        {
            self.advance();
            let variable = self.name("the name of the variable")?;
            self.expect(&TokenKind::Assign, "`=`")?;
            let expression = self.expression()?;
            let span = start.to(expression.span);
            return Ok(ProcedureStatement::Set {
                variable,
                expression,
                span,
            });
        }
        if self.at_word("cursor")
            && matches!(self.peek_at(1).kind, TokenKind::Identifier { .. })
            && self.peek_at(2).kind == TokenKind::Assign
        {
            self.advance();
            let name = self.name("the cursor name")?;
            self.expect(&TokenKind::Assign, "`=` and the cursor query")?;
            let query = self.query()?;
            let span = start.to(query.span);
            return Ok(ProcedureStatement::DeclareCursor { name, query, span });
        }
        if self.at_word("fetch") && (self.word_at(1, "cursor") || self.word_at(1, "from")) {
            self.advance();
            let _ = self.eat_word("from");
            self.expect_word("cursor")?;
            let cursor = self.name("the cursor name")?;
            self.expect_word("into")?;
            let variable = self.name("the target variable")?;
            return Ok(ProcedureStatement::FetchCursor {
                cursor,
                variable,
                span: self.since(start),
            });
        }
        if self.at_word("close") && self.word_at(1, "cursor") {
            self.advance();
            self.advance();
            let cursor = self.name("the cursor name")?;
            return Ok(ProcedureStatement::CloseCursor {
                cursor,
                span: self.since(start),
            });
        }
        if self.at_word("try") && self.peek_at(1).kind == TokenKind::LeftBrace {
            self.advance();
            let try_body = self.procedure_block()?;
            self.expect_word("catch")?;
            let error_variable = if !self.at(&TokenKind::LeftBrace) {
                Some(self.name("the exception variable name")?)
            } else {
                None
            };
            let catch_body = self.procedure_block()?;
            return Ok(ProcedureStatement::TryCatch {
                try_body,
                error_variable,
                catch_body,
                span: self.since(start),
            });
        }
        if self.at_word("savepoint") {
            self.advance();
            let name = self.name("the savepoint name")?;
            return Ok(ProcedureStatement::Savepoint {
                name,
                span: self.since(start),
            });
        }
        if self.at_word("rollback") && self.word_at(1, "to") {
            self.advance();
            self.advance();
            let _ = self.eat_word("savepoint");
            let name = self.name("the savepoint name")?;
            return Ok(ProcedureStatement::RollbackToSavepoint {
                name,
                span: self.since(start),
            });
        }
        if self.at_word("release") {
            self.advance();
            let _ = self.eat_word("savepoint");
            let name = self.name("the savepoint name")?;
            return Ok(ProcedureStatement::ReleaseSavepoint {
                name,
                span: self.since(start),
            });
        }
        if self.at_word("if") && self.peek_at(1).kind != TokenKind::Pipe {
            self.advance();
            let mut branches = Vec::new();
            let cond = self.expression()?;
            let body = self.procedure_block()?;
            branches.push((cond, body));
            let mut otherwise = None;
            while self.eat_keyword(Keyword::Else) {
                if self.eat_word("if") {
                    let cond = self.expression()?;
                    let body = self.procedure_block()?;
                    branches.push((cond, body));
                } else {
                    otherwise = Some(self.procedure_block()?);
                    break;
                }
            }
            return Ok(ProcedureStatement::If {
                branches,
                otherwise,
                span: self.since(start),
            });
        }
        if self.at_keyword(Keyword::Case) {
            self.advance();
            let subject = if !self.at(&TokenKind::LeftBrace) && !self.at_keyword(Keyword::When) {
                Some(self.expression()?)
            } else {
                None
            };
            self.expect(&TokenKind::LeftBrace, "`{` and `when` branches")?;
            let mut branches = Vec::new();
            let mut otherwise = None;
            while self.eat_keyword(Keyword::When) {
                let cond = self.expression()?;
                let body = self.procedure_block()?;
                branches.push((cond, body));
            }
            if self.eat_keyword(Keyword::Else) {
                otherwise = Some(self.procedure_block()?);
            }
            self.expect(&TokenKind::RightBrace, "`}` after case statement")?;
            return Ok(ProcedureStatement::Case {
                subject,
                branches,
                otherwise,
                span: self.since(start),
            });
        }
        if self.at_word("while") && self.peek_at(1).kind != TokenKind::Pipe {
            self.advance();
            let condition = self.expression()?;
            let body = self.procedure_block()?;
            return Ok(ProcedureStatement::While {
                condition,
                body,
                span: self.since(start),
            });
        }
        if self.at_word("repeat") && self.peek_at(1).kind != TokenKind::Pipe {
            self.advance();
            let count = self.expression()?;
            let body = self.procedure_block()?;
            return Ok(ProcedureStatement::Repeat {
                count,
                body,
                span: self.since(start),
            });
        }
        if self.at_word("for") && self.peek_at(1).kind != TokenKind::Pipe {
            self.advance();
            let variable = self.name("the loop variable")?;
            self.expect_keyword(Keyword::In)?;
            if self.eat_word("cursor") {
                let cursor = self.name("the cursor name")?;
                let body = self.procedure_block()?;
                return Ok(ProcedureStatement::ForCursor {
                    variable,
                    cursor,
                    body,
                    span: self.since(start),
                });
            }
            self.expect(&TokenKind::LeftParen, "`(` or `cursor`")?;
            let source = self.query()?;
            self.expect(&TokenKind::RightParen, "`)` after the for source")?;
            let body = self.procedure_block()?;
            return Ok(ProcedureStatement::ForQuery {
                variable,
                source,
                body,
                span: self.since(start),
            });
        }
        if self.at_word("return") && self.peek_at(1).kind != TokenKind::Pipe {
            self.advance();
            if self.eat_word("next") {
                let mut expressions = Vec::new();
                if self.eat(&TokenKind::LeftParen) {
                    if !self.at(&TokenKind::RightParen) {
                        loop {
                            expressions.push(self.expression()?);
                            if !self.eat(&TokenKind::Comma) {
                                break;
                            }
                        }
                    }
                    self.expect(&TokenKind::RightParen, "`)`")?;
                } else {
                    loop {
                        expressions.push(self.expression()?);
                        if !self.eat(&TokenKind::Comma) {
                            break;
                        }
                    }
                }
                return Ok(ProcedureStatement::ReturnNext {
                    expressions,
                    span: self.since(start),
                });
            }
            if self.eat_word("query") {
                let query = self.query()?;
                return Ok(ProcedureStatement::ReturnQuery {
                    query,
                    span: self.since(start),
                });
            }
            let expression = if self.at(&TokenKind::Semicolon)
                || self.at(&TokenKind::RightBrace)
                || self.at(&TokenKind::End)
            {
                None
            } else {
                Some(self.expression()?)
            };
            return Ok(ProcedureStatement::Return {
                expression,
                span: self.since(start),
            });
        }
        if self.at_word("raise") && self.peek_at(1).kind != TokenKind::Pipe {
            self.advance();
            let message = self.expression()?;
            return Ok(ProcedureStatement::Raise {
                message,
                span: self.since(start),
            });
        }
        if self.at_word("break") && self.peek_at(1).kind != TokenKind::Pipe {
            self.advance();
            return Ok(ProcedureStatement::Break(self.since(start)));
        }
        if self.at_word("continue") && self.peek_at(1).kind != TokenKind::Pipe {
            self.advance();
            return Ok(ProcedureStatement::Continue(self.since(start)));
        }
        if self.at_procedure_call() {
            let StatementKind::CallProcedure { name, arguments } = self.call_procedure()? else {
                unreachable!()
            };
            return Ok(ProcedureStatement::Call {
                name,
                arguments,
                span: self.since(start),
            });
        }
        if self.at_word("transaction") && self.peek_at(1).kind == TokenKind::LeftBrace {
            self.advance();
            let statements = self.procedure_block()?;
            return Ok(ProcedureStatement::Transaction {
                statements,
                span: self.since(start),
            });
        }
        if self.at_word("select_into") {
            self.advance();
            let strict = self.eat_word("strict");
            self.expect(&TokenKind::LeftParen, "`(` and target variables")?;
            let mut variables = Vec::new();
            loop {
                variables.push(self.name("target variable")?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect(&TokenKind::RightParen, "`)`")?;
            self.expect_keyword(Keyword::As)?;
            let query = self.query()?;
            return Ok(ProcedureStatement::SelectInto {
                variables,
                query,
                strict,
                span: self.since(start),
            });
        }
        Ok(ProcedureStatement::Query(self.query()?))
    }

    fn procedure_body(&mut self) -> SpydResult<ProcedureBody> {
        let start = self.peek().span;
        let mut variables = Vec::new();
        while self.at_word("let") && !matches!(self.peek_at(2).kind, TokenKind::Colon) {
            let variable_start = self.peek().span;
            self.advance();
            let name = self.name("the name of a variable")?;
            self.expect(
                &TokenKind::Assign,
                "`=` and the value of the procedure variable",
            )?;
            let expression = self.expression()?;
            let span = variable_start.to(expression.span);
            self.expect(&TokenKind::Semicolon, "`;` after the procedure variable")?;
            variables.push(ProcedureVariableDefinition {
                name,
                expression,
                span,
            });
        }
        let kind = if self.at_procedure_block_statement() {
            let block_start = self.peek().span;
            let statements = if self.at(&TokenKind::LeftBrace) {
                self.procedure_block()?
            } else {
                let mut stmts = Vec::new();
                while !self.at(&TokenKind::End) {
                    stmts.push(self.procedure_statement()?);
                    let _ = self.eat(&TokenKind::Semicolon);
                }
                stmts
            };
            if statements.is_empty() {
                return Err(self.error_at(
                    block_start,
                    "a procedure block needs at least one statement",
                ));
            }
            ProcedureBodyKind::Block {
                statements,
                span: self.since(block_start),
            }
        } else if self.at_word("repeat") {
            let kind_start = self.peek().span;
            self.advance();
            let count = self.expression()?;
            self.expect(&TokenKind::LeftBrace, "`{` and the body of the repeat")?;
            let query = self.query()?;
            let end = self.expect(&TokenKind::RightBrace, "`}` after the body of the repeat")?;
            ProcedureBodyKind::Repeat {
                count,
                query,
                span: kind_start.to(end.span),
            }
        } else if self.at_word("for") {
            let kind_start = self.peek().span;
            self.advance();
            let variable = self.name("the name of the loop variable")?;
            self.expect_keyword(Keyword::In)?;
            self.expect(&TokenKind::LeftParen, "`(` and the source of the for loop")?;
            let source = self.query()?;
            self.expect(
                &TokenKind::RightParen,
                "`)` after the source of the for loop",
            )?;
            self.expect(&TokenKind::LeftBrace, "`{` and the body of the for loop")?;
            let body = self.query()?;
            let end = self.expect(&TokenKind::RightBrace, "`}` after the body of the for loop")?;
            ProcedureBodyKind::For {
                variable,
                source,
                body,
                span: kind_start.to(end.span),
            }
        } else if self.at_word("while") {
            let kind_start = self.peek().span;
            self.advance();
            let condition = self.expression()?;
            self.expect(&TokenKind::LeftBrace, "`{` and the body of the while")?;
            let mut assignments = Vec::new();
            loop {
                let start = self.peek().span;
                if !self.eat_keyword(Keyword::Set) {
                    break;
                }
                let variable = self.name("the name of the variable to set")?;
                self.expect(&TokenKind::Assign, "`=` and the value of the variable")?;
                let expression = self.expression()?;
                let span = start.to(expression.span);
                self.expect(&TokenKind::Semicolon, "`;` after the assignment")?;
                assignments.push(ProcedureAssignmentDefinition {
                    variable,
                    expression,
                    span,
                });
            }
            let query = self.query()?;
            let end = self.expect(&TokenKind::RightBrace, "`}` after the body of the while")?;
            ProcedureBodyKind::While {
                condition,
                assignments,
                query,
                span: kind_start.to(end.span),
            }
        } else if self.at_word("transaction") && self.peek_at(1).kind == TokenKind::LeftBrace {
            let kind_start = self.peek().span;
            self.advance();
            self.expect(
                &TokenKind::LeftBrace,
                "`{` and the statements of the procedure transaction",
            )?;
            let mut statements = Vec::new();
            while !self.at(&TokenKind::RightBrace) && !self.at(&TokenKind::End) {
                statements.push(self.procedure_statement()?);
                let _ = self.eat(&TokenKind::Semicolon);
            }
            let end = self.expect(
                &TokenKind::RightBrace,
                "`}` after the statements of the procedure transaction",
            )?;
            if statements.is_empty() {
                return Err(self.error_at(
                    kind_start,
                    "a procedure transaction needs at least one statement",
                ));
            }
            ProcedureBodyKind::Transaction {
                statements,
                span: kind_start.to(end.span),
            }
        } else {
            ProcedureBodyKind::Query(self.query()?)
        };
        Ok(ProcedureBody {
            span: start.to(kind.span()),
            variables,
            kind,
        })
    }

    fn create(&mut self) -> SpydResult<StatementKind> {
        self.expect_keyword(Keyword::Create)?;
        let or_replace = if self.at_keyword(Keyword::Or) && self.word_at(1, "replace") {
            self.advance();
            self.advance();
            true
        } else {
            false
        };
        if or_replace {
            if self.at_word("procedure") {
                self.advance();
                return self.procedure_definition(true);
            }
            if self.at_word("function") {
                self.advance();
                return self.function_definition(true);
            }
            if self.at_word("aggregate") {
                self.advance();
                return self.aggregate_definition(true);
            }
            if self.at_word("role") {
                self.advance();
                let mut role = self.role()?;
                role.replace = true;
                return Ok(StatementKind::CreateRole(role));
            }
            if self.at_keyword(Keyword::Policy) {
                self.advance();
                return self.create_policy(true);
            }
            return self.unexpected(
                "`procedure`, `function`, `aggregate`, `role`, or `policy` after `or replace`",
            );
        }
        match self.kind() {
            TokenKind::Keyword(Keyword::Collection) => {
                self.advance();
                Ok(StatementKind::CreateCollection(
                    self.collection_definition()?,
                ))
            }
            _ if self.at_word("external") => Ok(StatementKind::CreateExternalTable(
                self.external_table_definition()?,
            )),
            _ if self.at_word("schema") => {
                self.advance();
                let if_not_exists = self.if_not_exists()?;
                Ok(StatementKind::CreateSchema {
                    name: self.name("the name of the schema")?,
                    if_not_exists,
                })
            }
            TokenKind::Keyword(Keyword::Index) => {
                self.advance();
                self.create_index(false)
            }
            TokenKind::Keyword(Keyword::Policy) => {
                self.advance();
                self.create_policy(false)
            }
            _ if self.at_word("unique")
                && self.peek_at(1).kind == TokenKind::Keyword(Keyword::Index) =>
            {
                self.advance();
                self.advance();
                self.create_index(true)
            }
            _ if self.at_word("sequence") => {
                self.advance();
                Ok(StatementKind::CreateSequence {
                    name: self.object_name("the name of the sequence")?,
                })
            }
            _ if self.at_word("function") => {
                self.advance();
                self.function_definition(false)
            }
            _ if self.at_word("aggregate") => {
                self.advance();
                self.aggregate_definition(false)
            }
            _ if self.at_word("procedure") => {
                self.advance();
                self.procedure_definition(false)
            }
            _ if self.at_word("type") => {
                self.advance();
                let name = self.object_name("the name of the type")?;
                self.expect_keyword(Keyword::As)?;
                let fields = self.type_fields()?;
                Ok(StatementKind::CreateType { name, fields })
            }
            _ if self.at_word("trigger") => {
                self.advance();
                let name = self.object_name("the name of the trigger")?;
                let timing = if self.eat_word("before") {
                    TriggerTiming::Before
                } else if self.eat_word("after") {
                    TriggerTiming::After
                } else {
                    return self.unexpected("`before` or `after`");
                };
                let action = if self.eat_keyword(Keyword::Insert) {
                    TriggerAction::Insert
                } else if self.at_word("update") {
                    self.advance();
                    TriggerAction::Update
                } else if self.eat_keyword(Keyword::Delete) {
                    TriggerAction::Delete
                } else {
                    return self.unexpected("`insert`, `update`, or `delete`");
                };
                self.expect_keyword(Keyword::On)?;
                let collection = self.object_name("the collection of the trigger")?;
                let for_each_row = if self.at_word("for") {
                    self.advance();
                    self.expect_word("each")?;
                    self.expect_word("row")?;
                    true
                } else {
                    false
                };
                self.expect_keyword(Keyword::As)?;
                let query = self.query()?;
                let source = self
                    .source
                    .get(query.span.start..query.span.end)
                    .ok_or_else(|| self.error_at(query.span, "the trigger source is out of range"))?
                    .to_owned();
                Ok(StatementKind::CreateTrigger {
                    name,
                    collection,
                    action,
                    timing,
                    for_each_row,
                    source,
                })
            }
            _ if self.at_word("view") => {
                self.advance();
                let name = self.object_name("the name of the view")?;
                self.expect_keyword(Keyword::As)?;
                let query = self.query()?;
                let source = self
                    .source
                    .get(query.span.start..query.span.end)
                    .ok_or_else(|| self.error_at(query.span, "the view source is out of range"))?
                    .to_owned();
                Ok(StatementKind::CreateView { name, source })
            }
            _ if self.at_word("materialized") => {
                self.advance();
                self.expect_word("view")?;
                let name = self.object_name("the name of the materialized view")?;
                let incremental = if self.eat_word("incremental") {
                    self.expect_keyword(Keyword::On)?;
                    Some(self.object_name("the watermark field")?)
                } else {
                    None
                };
                self.expect_keyword(Keyword::As)?;
                let query = self.query()?;
                let source = self
                    .source
                    .get(query.span.start..query.span.end)
                    .ok_or_else(|| {
                        self.error_at(query.span, "the materialized view source is out of range")
                    })?
                    .to_owned();
                Ok(StatementKind::CreateMaterializedView {
                    name,
                    source,
                    incremental,
                })
            }
            _ if self.at_word("change") && self.word_at(1, "stream") => {
                self.advance();
                self.advance();
                Ok(StatementKind::CreateChangeStream(self.change_stream()?))
            }
            _ if self.at_word("data") && self.word_at(1, "stream") => {
                self.advance();
                self.advance();
                Ok(StatementKind::CreateDataStream(self.data_stream()?))
            }
            _ if self.at_word("transform") => {
                self.advance();
                Ok(StatementKind::CreateTransform(self.transform_definition()?))
            }
            _ if self.at_word("archive") => {
                self.advance();
                Ok(StatementKind::CreateArchive(self.archive_definition()?))
            }
            _ if self.at_word("pipeline") => {
                self.advance();
                Ok(StatementKind::CreatePipeline(self.pipeline_definition()?))
            }
            _ if self.at_word("stream") && self.word_at(1, "job") => {
                self.advance();
                self.advance();
                Ok(StatementKind::CreateStreamJob(
                    self.stream_job_definition()?,
                ))
            }
            _ if self.at_word("continuous") => {
                self.advance();
                self.expect_keyword(Keyword::Agg)?;
                Ok(StatementKind::CreateContinuousAggregate(
                    self.continuous_aggregate()?,
                ))
            }
            _ if self.at_word("role") => {
                self.advance();
                Ok(StatementKind::CreateRole(self.role()?))
            }
            _ => self.unexpected(
                "`collection`, `index`, `unique index`, `view`, `materialized view`, `procedure`, \
                 `type`, `trigger`, `continuous agg`, `role`, or `policy`",
            ),
        }
    }

    fn drop(&mut self) -> SpydResult<StatementKind> {
        self.expect_word("drop")?;
        if self.at_word("role") {
            self.advance();
            let if_exists = self.if_exists()?;
            return Ok(StatementKind::DropRole {
                name: self.name("the name of the role")?,
                if_exists,
            });
        }
        if self.at_keyword(Keyword::Policy) {
            self.advance();
            let if_exists = self.if_exists()?;
            return Ok(StatementKind::DropPolicy {
                name: self.name("the name of the policy")?,
                if_exists,
            });
        }
        if self.at_word("materialized") {
            self.advance();
            self.expect_word("view")?;
            let if_exists = self.if_exists()?;
            return Ok(StatementKind::DropMaterializedView {
                name: self.object_name("a materialized view")?,
                if_exists,
            });
        }
        if self.at_word("schema") {
            self.advance();
            let if_exists = self.if_exists()?;
            let name = self.name("the name of the schema")?;
            let cascade = if self.eat_word("cascade") {
                true
            } else {
                self.eat_word("restrict");
                false
            };
            return Ok(StatementKind::DropSchema {
                name,
                if_exists,
                cascade,
            });
        }
        if self.at_word("external") {
            self.advance();
            self.expect_word("table")?;
            let if_exists = self.if_exists()?;
            return Ok(StatementKind::DropExternalTable {
                name: self.object_name("an external table")?,
                if_exists,
            });
        }
        if self.at_word("change") && self.word_at(1, "stream") {
            self.advance();
            self.advance();
            let if_exists = self.if_exists()?;
            return Ok(StatementKind::DropChangeStream {
                name: self.object_name("a change stream")?,
                if_exists,
            });
        }
        if self.at_word("data") && self.word_at(1, "stream") {
            self.advance();
            self.advance();
            let if_exists = self.if_exists()?;
            return Ok(StatementKind::DropDataStream {
                name: self.object_name("a data stream")?,
                if_exists,
            });
        }
        if self.at_word("transform") {
            self.advance();
            let if_exists = self.if_exists()?;
            return Ok(StatementKind::DropTransform {
                name: self.object_name("a transform")?,
                if_exists,
            });
        }
        if self.at_word("archive") {
            self.advance();
            let if_exists = self.if_exists()?;
            return Ok(StatementKind::DropArchive {
                name: self.object_name("an archive")?,
                if_exists,
            });
        }
        if self.at_word("pipeline") {
            self.advance();
            let if_exists = self.if_exists()?;
            return Ok(StatementKind::DropPipeline {
                name: self.object_name("a pipeline")?,
                if_exists,
            });
        }
        if self.at_word("stream") && self.word_at(1, "job") {
            self.advance();
            self.advance();
            let if_exists = self.if_exists()?;
            return Ok(StatementKind::DropStreamJob {
                name: self.object_name("a stream job")?,
                if_exists,
            });
        }
        if self.eat_keyword(Keyword::Collection) {
            let if_exists = self.if_exists()?;
            Ok(StatementKind::DropCollection {
                name: self.object_name("a collection")?,
                if_exists,
            })
        } else if self.at_word("view") {
            self.advance();
            let if_exists = self.if_exists()?;
            Ok(StatementKind::DropView {
                name: self.object_name("a view")?,
                if_exists,
            })
        } else if self.at_word("function") {
            self.advance();
            let if_exists = self.if_exists()?;
            let name = self.object_name("a function")?;
            let parameter_types = if self.eat(&TokenKind::LeftParen) {
                let mut types = Vec::new();
                if !self.at(&TokenKind::RightParen) {
                    types.push(self.type_name()?);
                    while self.eat(&TokenKind::Comma) {
                        types.push(self.type_name()?);
                    }
                }
                self.expect(&TokenKind::RightParen, "`,` or `)`")?;
                Some(types)
            } else {
                None
            };
            Ok(StatementKind::DropFunction {
                name,
                parameter_types,
                if_exists,
            })
        } else if self.at_word("aggregate") {
            self.advance();
            let if_exists = self.if_exists()?;
            Ok(StatementKind::DropAggregate {
                name: self.object_name("an aggregate")?,
                if_exists,
            })
        } else if self.at_word("procedure") {
            self.advance();
            let if_exists = self.if_exists()?;
            Ok(StatementKind::DropProcedure {
                name: self.object_name("a procedure")?,
                if_exists,
            })
        } else if self.at_word("type") {
            self.advance();
            let if_exists = self.if_exists()?;
            Ok(StatementKind::DropType {
                name: self.object_name("a type")?,
                if_exists,
            })
        } else if self.at_word("trigger") {
            self.advance();
            let if_exists = self.if_exists()?;
            Ok(StatementKind::DropTrigger {
                name: self.object_name("a trigger")?,
                if_exists,
            })
        } else if self.at_word("sequence") {
            self.advance();
            let if_exists = self.if_exists()?;
            Ok(StatementKind::DropSequence {
                name: self.object_name("a sequence")?,
                if_exists,
            })
        } else {
            self.expect_keyword(Keyword::Index)?;
            let if_exists = self.if_exists()?;
            let name = self.object_name("an index")?;
            self.expect_keyword(Keyword::On)?;
            Ok(StatementKind::DropIndex {
                name,
                collection: self.object_name("a collection")?,
                if_exists,
            })
        }
    }

    fn if_exists(&mut self) -> SpydResult<bool> {
        if self.at_word("if") && self.peek_at(1).kind == TokenKind::Keyword(Keyword::Exists) {
            self.advance();
            self.advance();
            return Ok(true);
        }
        Ok(false)
    }

    fn if_not_exists(&mut self) -> SpydResult<bool> {
        if self.at_word("if") && self.peek_at(1).kind == TokenKind::Keyword(Keyword::Not) {
            self.advance();
            self.advance();
            self.expect_keyword(Keyword::Exists)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn reindex(&mut self) -> SpydResult<StatementKind> {
        self.advance();
        if self.eat_keyword(Keyword::Index) {
            let name = self.object_name("the name of the index")?;
            self.expect_keyword(Keyword::On)?;
            let collection = self.object_name("a collection")?;
            Ok(StatementKind::ReindexIndex { name, collection })
        } else if self.eat_keyword(Keyword::Collection) {
            Ok(StatementKind::ReindexCollection {
                name: self.object_name("a collection")?,
            })
        } else {
            self.unexpected("`index` or `collection`")
        }
    }

    fn create_index(&mut self, unique: bool) -> SpydResult<StatementKind> {
        let start = self.peek().span;
        let name = self.object_name("the name of the index")?;
        self.expect_keyword(Keyword::On)?;
        let collection = self.object_name("a collection")?;
        let (fields, directions) = self.index_field_list()?;
        let using = if self.eat_word("using") {
            Some(self.name("an index kind")?)
        } else {
            None
        };
        Ok(StatementKind::CreateIndex {
            collection,
            index: IndexDefinition {
                name,
                fields,
                directions,
                using,
                unique,
                span: self.since(start),
            },
        })
    }

    // ------------------------------------------------- collection schemas

    /// `external table name (columns) using kind 'location' [format 'x']
    /// [compression 'y'] [options (k = 'v', ...)]`
    fn external_table_definition(&mut self) -> SpydResult<crate::ast::ExternalTableDefinition> {
        self.expect_word("external")?;
        if !self.at_word("table") {
            return self.unexpected("`table`");
        }
        self.advance();
        let if_not_exists = self.if_not_exists()?;
        let name = self.name("the name of the external table")?;
        // The column list.
        self.expect(&TokenKind::LeftParen, "`(`")?;
        let mut columns = Vec::new();
        while !matches!(self.kind(), TokenKind::RightParen) {
            let column = self.name("a column name")?;
            let data_type = self.type_name()?;
            columns.push((column.value, data_type));
            if matches!(self.kind(), TokenKind::Comma) {
                self.advance();
            } else {
                break;
            }
        }
        self.expect(&TokenKind::RightParen, "`)`")?;
        self.expect_word("using")?;
        let using = self.word("a connector name")?;
        let location = match self.kind().clone() {
            TokenKind::String(text) => {
                self.advance();
                text
            }
            TokenKind::Identifier { name, .. } => {
                self.advance();
                name
            }
            _ => return self.unexpected("a location"),
        };
        let mut format = None;
        let mut compression = None;
        let mut options = std::collections::BTreeMap::new();
        loop {
            if self.at_word("format") {
                self.advance();
                format = Some(self.word("a format name")?);
            } else if self.at_word("compression") {
                self.advance();
                compression = Some(self.word("a compression name")?);
            } else if self.at_word("options") {
                self.advance();
                if !matches!(self.kind(), TokenKind::LeftParen) {
                    return self.unexpected("`(`");
                }
                self.advance();
                while !matches!(self.kind(), TokenKind::RightParen) {
                    let key = self.word("an option name")?;
                    // A single `=` is `Assign`; `Equal` is the `==` a
                    // comparison writes. The option grammar is an assignment,
                    // so checking for `Equal` refused every option a person
                    // could write — which meant no Kafka table could be
                    // declared at all.
                    if !matches!(self.kind(), TokenKind::Assign | TokenKind::Equal) {
                        return self.unexpected("`=`");
                    }
                    self.advance();
                    let value = match self.kind().clone() {
                        TokenKind::String(text) => {
                            self.advance();
                            text
                        }
                        TokenKind::Identifier { name, .. } => {
                            self.advance();
                            name
                        }
                        TokenKind::Number(text) => {
                            self.advance();
                            text
                        }
                        _ => return self.unexpected("an option value"),
                    };
                    options.insert(key, value);
                    if matches!(self.kind(), TokenKind::Comma) {
                        self.advance();
                    } else {
                        break;
                    }
                }
                self.expect(&TokenKind::RightParen, "`)`")?;
            } else {
                break;
            }
        }
        Ok(crate::ast::ExternalTableDefinition {
            name,
            if_not_exists,
            using,
            location,
            columns,
            format,
            compression,
            options,
        })
    }

    /// One word: an identifier or a keyword's name.
    fn word(&mut self, what: &str) -> SpydResult<String> {
        match self.kind().clone() {
            TokenKind::Identifier { name, .. } => {
                self.advance();
                Ok(name)
            }
            TokenKind::Keyword(keyword) => {
                self.advance();
                Ok(format!("{keyword:?}").to_lowercase())
            }
            TokenKind::String(text) => {
                self.advance();
                Ok(text)
            }
            _ => self.unexpected(what),
        }
    }

    fn collection_definition(&mut self) -> SpydResult<CollectionDefinition> {
        let if_not_exists = self.if_not_exists()?;
        let name = self.object_name("the name of the collection")?;
        self.expect(&TokenKind::LeftBrace, "`{`")?;
        let mut items = Vec::new();
        while !self.at(&TokenKind::RightBrace) {
            items.push(self.collection_item()?);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RightBrace, "`,` or `}`")?;
        Ok(CollectionDefinition {
            name,
            if_not_exists,
            items,
        })
    }

    /// Whether the current word starts an item of a block rather than a
    /// field of the same name, which is followed by a colon.
    fn item_word(&self, word: &str) -> bool {
        self.at_word(word) && self.peek_at(1).kind != TokenKind::Colon
    }

    fn collection_item(&mut self) -> SpydResult<CollectionItem> {
        let start = self.peek().span;
        if self.at_keyword(Keyword::Index) && self.peek_at(1).kind != TokenKind::Colon {
            self.advance();
            return Ok(CollectionItem::Index(self.inline_index(false, start)?));
        }
        if self.item_word("unique") && self.peek_at(1).kind == TokenKind::Keyword(Keyword::Index) {
            self.advance();
            self.advance();
            return Ok(CollectionItem::Index(self.inline_index(true, start)?));
        }
        if self.item_word("store") {
            self.advance();
            let layout = if self.eat_word("row") {
                StoreLayout::Row
            } else if self.eat_word("column") || self.eat_keyword(Keyword::Collection) {
                StoreLayout::Column
            } else {
                return self.unexpected("`row` or `column`");
            };
            self.expect_word("for")?;
            let fields = self.parenthesized_names("a field")?;
            return Ok(CollectionItem::Store {
                layout,
                fields,
                span: self.since(start),
            });
        }
        if self.item_word("partition") {
            self.advance();
            self.expect_keyword(Keyword::By)?;
            if self.eat_word("range") {
                let fields = self.parenthesized_names("a partition field")?;
                if fields.len() != 1 {
                    return Err(self.error_at(
                        fields.first().map_or(self.peek().span, |field| field.span),
                        "a range partition has one partition field",
                    ));
                }
                self.expect(&TokenKind::LeftParen, "`(`")?;
                let mut boundaries = Vec::new();
                while !self.at(&TokenKind::RightParen) {
                    boundaries.push(self.expression()?);
                    if !self.eat(&TokenKind::Comma) {
                        break;
                    }
                }
                self.expect(&TokenKind::RightParen, "`)`")?;
                return Ok(CollectionItem::PartitionRange {
                    field: fields.into_iter().next().expect("one field"),
                    boundaries,
                });
            }
            if self.eat_word("list") {
                let fields = self.parenthesized_names("a partition field")?;
                if fields.len() != 1 {
                    return Err(self.error_at(
                        fields.first().map_or(self.peek().span, |field| field.span),
                        "a list partition has one partition field",
                    ));
                }
                self.expect(&TokenKind::LeftParen, "`(`")?;
                let mut values = Vec::new();
                while !self.at(&TokenKind::RightParen) {
                    values.push(self.expression()?);
                    if !self.eat(&TokenKind::Comma) {
                        break;
                    }
                }
                self.expect(&TokenKind::RightParen, "`)`")?;
                return Ok(CollectionItem::PartitionList {
                    field: fields.into_iter().next().expect("one field"),
                    values,
                });
            }
            return Ok(CollectionItem::Partition(
                self.parenthesized_names("a partition field")?,
            ));
        }
        if self.item_word("foreign") && self.word_at(1, "key") {
            self.advance();
            return Ok(CollectionItem::ForeignKey(self.foreign_key(start)?));
        }
        if self.item_word("exclude") {
            self.advance();
            return Ok(CollectionItem::Exclusion(self.exclusion(start)?));
        }
        if self.item_word("retention") {
            self.advance();
            return Ok(CollectionItem::Retention(self.expression()?));
        }
        if self.item_word("timeseries") {
            self.advance();
            self.expect(&TokenKind::LeftParen, "`(`")?;
            let field = self.object_name("a timestamp field")?;
            self.expect(&TokenKind::Comma, "`,`")?;
            self.expect_word("bucket")?;
            let bucket = self.expression()?;
            self.expect(&TokenKind::RightParen, "`)`")?;
            return Ok(CollectionItem::TimeSeries { field, bucket });
        }
        if self.item_word("schemaless") {
            self.advance();
            return Ok(CollectionItem::Schemaless(self.since(start)));
        }
        if self.item_word("document") {
            self.advance();
            return Ok(CollectionItem::Schemaless(self.since(start)));
        }
        if self.item_word("downsample") {
            self.advance();
            self.expect(&TokenKind::LeftBrace, "`{`")?;
            let mut rules = Vec::new();
            while !self.at(&TokenKind::RightBrace) {
                let rule_start = self.peek().span;
                self.expect_word("after")?;
                let after = self.expression()?;
                self.expect(&TokenKind::Colon, "`:`")?;
                let function = self.name("an aggregate function")?;
                self.expect_word("per")?;
                let per = self.expression()?;
                rules.push(DownsampleRule {
                    after,
                    function,
                    per,
                    span: self.since(rule_start),
                });
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect(&TokenKind::RightBrace, "`,` or `}`")?;
            return Ok(CollectionItem::Downsample(rules));
        }
        Ok(CollectionItem::Field(self.field_definition()?))
    }

    /// `(field [asc|desc], ...)` for an index, with the direction of every
    /// field.
    ///
    /// `asc` is the default and may be written out; `desc` makes the index
    /// store the field in reverse, so a forward scan of the index delivers
    /// `order by field desc` without a sort.
    fn index_field_list(&mut self) -> SpydResult<(Vec<Name>, Vec<crate::keys::Direction>)> {
        let mut fields = Vec::new();
        let mut directions = Vec::new();
        self.expect(&TokenKind::LeftParen, "`(` before the fields of the index")?;
        loop {
            fields.push(self.name("a field")?);
            if self.eat_word("desc") || self.eat_word("descending") {
                directions.push(crate::keys::Direction::Descending);
            } else {
                let _ = self.eat_word("asc") || self.eat_word("ascending");
                directions.push(crate::keys::Direction::Ascending);
            }
            if self.at(&TokenKind::Comma) {
                self.advance();
                continue;
            }
            break;
        }
        self.expect(&TokenKind::RightParen, "`)` after the fields of the index")?;
        Ok((fields, directions))
    }

    fn inline_index(&mut self, unique: bool, start: Span) -> SpydResult<IndexDefinition> {
        let name = self.name("the name of the index")?;
        self.expect_keyword(Keyword::On)?;
        if self.at(&TokenKind::LeftParen) {
            let (fields, directions) = self.index_field_list()?;
            let using = if self.eat_word("using") {
                Some(self.name("an index kind")?)
            } else {
                None
            };
            return Ok(IndexDefinition {
                name,
                fields,
                directions,
                using,
                unique,
                span: self.since(start),
            });
        }
        // An unparenthesized inline index names one field, which may still
        // carry a direction: `index by_n on n desc`.
        let field = self.name("a field")?;
        let direction = if self.eat_word("desc") || self.eat_word("descending") {
            crate::keys::Direction::Descending
        } else {
            let _ = self.eat_word("asc") || self.eat_word("ascending");
            crate::keys::Direction::Ascending
        };
        let fields = vec![field];
        let directions = vec![direction];
        let using = if self.eat_word("using") {
            Some(self.name("an index kind")?)
        } else {
            None
        };
        Ok(IndexDefinition {
            name,
            directions,
            fields,
            using,
            unique,
            span: self.since(start),
        })
    }

    /// `foreign key [name] (fields) references collection [(fields)]
    /// [on delete restrict] [on update restrict]`, after `foreign`.
    ///
    /// The keys of a parent are the ones that identify one of its rows, so
    /// only `restrict` is offered: a child row that names a parent row keeps
    /// that row, rather than removing or rewriting the child row behind the
    /// back of the statement that changed the parent.
    fn foreign_key(&mut self, start: Span) -> SpydResult<ForeignKeyDefinition> {
        self.expect_word("key")?;
        let name = if self.at(&TokenKind::LeftParen) {
            None
        } else {
            Some(self.name("the name of the constraint")?)
        };
        let fields = self.parenthesized_names("a field")?;
        self.expect_word("references")?;
        let parent = self.object_name("the collection that the constraint references")?;
        let parent_fields = if self.at(&TokenKind::LeftParen) {
            self.parenthesized_names("a field of the collection it references")?
        } else {
            Vec::new()
        };
        while self.at_keyword(Keyword::On) {
            self.advance();
            if !(self.eat_keyword(Keyword::Delete) || self.eat_word("update")) {
                return self.unexpected("`delete` or `update`");
            }
            let action = self.peek().span;
            let restrict = if self.eat_word("restrict") {
                true
            } else if self.eat_word("no") {
                self.expect_word("action")?;
                true
            } else {
                self.eat_word("cascade")
                    || (self.eat_word("set") && (self.eat_word("null") || self.eat_word("default")))
            };
            if !restrict {
                return Err(self.error_at(
                    action,
                    "a foreign key is enforced with `restrict`, or `no action`; `cascade` and \
                     `set null` would change rows that the statement did not name",
                ));
            }
        }
        Ok(ForeignKeyDefinition {
            name,
            fields,
            parent,
            parent_fields,
            span: self.since(start),
        })
    }

    /// `exclude [name] (field with =, ...)`, after `exclude`.
    ///
    /// Only equality is implemented. The operator is written out, as it is
    /// in the SQL that the syntax follows, so that a definition that asks for
    /// a range or an overlap is refused here instead of being accepted and
    /// enforced as an equality that it does not mean.
    fn exclusion(&mut self, start: Span) -> SpydResult<ExclusionDefinition> {
        let name = if self.at(&TokenKind::LeftParen) {
            None
        } else {
            Some(self.name("the name of the constraint")?)
        };
        self.expect(&TokenKind::LeftParen, "`(`")?;
        let mut fields = Vec::with_capacity(1);
        loop {
            fields.push(self.name("a field")?);
            self.expect_word("with")?;
            let token = self.advance();
            match token.kind {
                TokenKind::Assign | TokenKind::Equal => {}
                other => {
                    return Err(self.error_at(
                        token.span,
                        format!(
                            "an exclusion constraint compares fields with `=`, as in `exclude \
                             ({} with =)`; the operator `{other}` (a range or an overlap) is not \
                             implemented",
                            fields.last().expect("a field").value
                        ),
                    ));
                }
            }
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RightParen, "`)`")?;
        Ok(ExclusionDefinition {
            name,
            fields,
            span: self.since(start),
        })
    }

    fn field_definition(&mut self) -> SpydResult<FieldDefinition> {
        let start = self.peek().span;
        let name = self.name("the name of a field")?;
        self.expect(&TokenKind::Colon, "`:` and the type of the field")?;
        let data_type = self.type_name()?;
        let mut constraints = Vec::new();
        loop {
            let span = self.peek().span;
            if self.eat_word("primary") {
                constraints.push(FieldConstraint::Primary(span));
            } else if self.eat_word("auto_increment") {
                constraints.push(FieldConstraint::AutoIncrement(span));
            } else if self.eat_word("not_null") {
                constraints.push(FieldConstraint::NotNull(span));
            } else if self.at_keyword(Keyword::Not)
                && self.peek_at(1).kind == TokenKind::Keyword(Keyword::Null)
            {
                self.advance();
                self.advance();
                constraints.push(FieldConstraint::NotNull(span));
            } else if self.eat_word("nullable") {
                constraints.push(FieldConstraint::Nullable(span));
            } else if self.eat_word("unique") {
                constraints.push(FieldConstraint::Unique(span));
            } else if self.eat_word("encrypted") {
                constraints.push(FieldConstraint::Encrypted(span));
            } else if self.eat_word("collation") {
                let (collation, span) = self.collation_value()?;
                constraints.push(FieldConstraint::Collation { collation, span });
            } else if self.eat_word("default") {
                constraints.push(FieldConstraint::Default(self.expression()?));
            } else if self.eat_word("check") {
                constraints.push(FieldConstraint::Check(self.expression()?));
            } else {
                break;
            }
        }
        Ok(FieldDefinition {
            name,
            data_type,
            constraints,
            span: self.since(start),
        })
    }

    fn type_name(&mut self) -> SpydResult<TypeName> {
        let start = self.peek().span;
        let mut name = self.object_name("a type")?;
        // `bit varying` is two words, and the catalog knows it as one name.
        if name.value.eq_ignore_ascii_case("bit") && self.at_word("varying") {
            let end = self.peek().span;
            self.advance();
            name.value = "bit varying".to_owned();
            name.span = name.span.to(end);
        }
        let mut arguments = Vec::new();
        if self.eat(&TokenKind::LeftParen) {
            if !self.at(&TokenKind::RightParen) {
                arguments.push(self.expression()?);
                while self.eat(&TokenKind::Comma) {
                    arguments.push(self.expression()?);
                }
            }
            self.expect(&TokenKind::RightParen, "`)`")?;
        }
        let mut fields = Vec::new();
        if self.at(&TokenKind::LeftBrace) {
            fields = self.type_fields()?;
        }
        let mut array_depth = 0u8;
        while self.eat(&TokenKind::LeftBracket) {
            self.expect(&TokenKind::RightBracket, "`]`")?;
            array_depth = array_depth.saturating_add(1);
            if usize::from(array_depth) > MAX_ARRAY_DEPTH {
                return Err(self.error_at(
                    self.peek().span,
                    format!("arrays nest at most {MAX_ARRAY_DEPTH} levels"),
                ));
            }
        }
        Ok(TypeName {
            name,
            arguments,
            array_depth,
            fields,
            span: self.since(start),
        })
    }

    /// Parse `{ field: type, ... }` of an inline or named composite type.
    fn type_fields(&mut self) -> SpydResult<Vec<crate::ast::TypeFieldDefinition>> {
        self.expect(&TokenKind::LeftBrace, "`{` and the fields of the type")?;
        let mut fields = Vec::new();
        while !self.at(&TokenKind::RightBrace) {
            let field_start = self.peek().span;
            let field_name = self.name("a field")?;
            self.expect(&TokenKind::Colon, "`:`")?;
            let data_type = self.type_name()?;
            fields.push(crate::ast::TypeFieldDefinition {
                name: field_name,
                data_type,
                span: self.since(field_start),
            });
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RightBrace, "`}`")?;
        Ok(fields)
    }

    fn alter_collection(&mut self) -> SpydResult<AlterCollection> {
        let name = self.object_name("a collection")?;
        self.expect(&TokenKind::LeftBrace, "`{`")?;
        let mut changes = Vec::new();
        while !self.at(&TokenKind::RightBrace) {
            let start = self.peek().span;
            let change = if self.eat_word("add") {
                if self.at_keyword(Keyword::Index) {
                    self.advance();
                    CollectionChange::AddIndex(self.inline_index(false, start)?)
                } else if self.at_word("unique")
                    && self.peek_at(1).kind == TokenKind::Keyword(Keyword::Index)
                {
                    self.advance();
                    self.advance();
                    CollectionChange::AddIndex(self.inline_index(true, start)?)
                } else if self.word_at(0, "foreign") && self.word_at(1, "key") {
                    self.advance();
                    CollectionChange::AddForeignKey(self.foreign_key(start)?)
                } else if self.item_word("exclude") {
                    self.advance();
                    CollectionChange::AddExclusion(self.exclusion(start)?)
                } else {
                    CollectionChange::AddField(self.field_definition()?)
                }
            } else if self.eat_word("drop") {
                if self.eat_keyword(Keyword::Index) {
                    CollectionChange::DropIndex(self.name("an index")?)
                } else if self.word_at(0, "foreign") && self.word_at(1, "key") {
                    self.advance();
                    self.advance();
                    CollectionChange::DropForeignKey(self.name("a constraint")?)
                } else if self.item_word("exclude") {
                    self.advance();
                    CollectionChange::DropExclusion(self.name("a constraint")?)
                } else {
                    CollectionChange::DropField(self.name("a field")?)
                }
            } else if self.eat_word("rename") {
                let from = self.name("a field")?;
                self.expect_word("to")?;
                CollectionChange::RenameField {
                    from,
                    to: self.name("the new name of the field")?,
                }
            } else {
                return self.unexpected("`add`, `drop`, or `rename`");
            };
            changes.push(change);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RightBrace, "`,` or `}`")?;
        Ok(AlterCollection { name, changes })
    }

    /// `stream job name from stream <s> window ...`.
    fn stream_job_definition(&mut self) -> SpydResult<crate::ast::StreamJobDefinition> {
        let start = self.peek().span;
        let if_not_exists = self.if_not_exists()?;
        let name = self.object_name("the name of the stream job")?;
        self.expect_word("from")?;
        self.expect_word("stream")?;
        let stream = self.object_name("a change stream")?;
        // `window` is a keyword, so the word form does not match it.
        self.expect_keyword(Keyword::Window)?;
        let window = self.word("`tumbling` or `hopping`")?;
        let length = self.expression()?;
        let window_micros = self.interval_micros(&length)?;
        let slide_micros = if self.eat_word("slide") {
            let slide = self.expression()?;
            self.interval_micros(&slide)?
        } else {
            window_micros
        };
        self.expect_keyword(Keyword::By)?;
        let time_field = self.name("the timestamp field that places a row in a window")?;
        // The aggregate is the projection list after `agg`, which `into` ends.
        self.expect_keyword(Keyword::Agg)?;
        let aggregate_start = self.peek().span.start;
        self.projection_list(false)?;
        let aggregate_end = self.peek().span.start;
        let aggregates = self
            .source
            .get(aggregate_start..aggregate_end)
            .ok_or_else(|| {
                self.error_at(
                    Span::new(aggregate_start, aggregate_end),
                    "the aggregate is out of range",
                )
            })?
            .trim()
            .to_owned();
        self.expect_word("into")?;
        let sink = self.object_name("a collection")?;
        self.expect_word("key")?;
        let key = self.name("the sink key field")?;
        let mut allowed_lateness_micros = 0u64;
        if self.eat_word("allowed") {
            self.expect_word("lateness")?;
            let lateness = self.expression()?;
            allowed_lateness_micros = self.interval_micros(&lateness)?;
        }
        self.expect_word("every")?;
        let interval = self.expression()?;
        let every_micros = self.interval_micros(&interval)?;
        Ok(crate::ast::StreamJobDefinition {
            name,
            stream,
            window,
            window_micros,
            slide_micros,
            time_field,
            aggregates,
            allowed_lateness_micros,
            sink,
            key,
            every_micros,
            if_not_exists,
            span: self.since(start),
        })
    }

    /// `pipeline name from <kind> "<location>" ... into <collection> ...`.
    fn pipeline_definition(&mut self) -> SpydResult<crate::ast::PipelineDefinition> {
        let start = self.peek().span;
        let if_not_exists = self.if_not_exists()?;
        let name = self.object_name("the name of the pipeline")?;
        self.expect_word("from")?;
        let source_kind = self.word("a source kind")?;
        let source_location = match self.kind().clone() {
            TokenKind::String(text) => {
                self.advance();
                text
            }
            TokenKind::Identifier { name, .. } => {
                self.advance();
                name
            }
            _ => return self.unexpected("a source location"),
        };
        let mut options = std::collections::BTreeMap::new();
        if self.eat_word("options") {
            self.expect(&TokenKind::LeftParen, "`(`")?;
            while !matches!(self.kind(), TokenKind::RightParen) {
                let key = self.word("an option name")?;
                if !matches!(self.kind(), TokenKind::Assign | TokenKind::Equal) {
                    return self.unexpected("`=`");
                }
                self.advance();
                let value = match self.kind().clone() {
                    TokenKind::String(text) => {
                        self.advance();
                        text
                    }
                    TokenKind::Identifier { name, .. } => {
                        self.advance();
                        name
                    }
                    TokenKind::Integer(value) => {
                        self.advance();
                        value.to_string()
                    }
                    _ => return self.unexpected("an option value"),
                };
                options.insert(key, value);
                if matches!(self.kind(), TokenKind::Comma) {
                    self.advance();
                } else {
                    break;
                }
            }
            self.expect(&TokenKind::RightParen, "`)`")?;
        }
        // The transform is a pipeline body, which `into` ends. It is text so
        // the catalog stores the declaration rather than a compiled form.
        let transform = if self.at(&TokenKind::Pipe) {
            let transform_start = self.peek().span.start;
            // The body is a chain of operations, which `into` ends. Each is
            // parsed so a malformed one is the declaration's error, and the
            // text between the first `|` and the last operation is what the
            // catalog stores.
            let mut end = transform_start;
            while self.eat(&TokenKind::Pipe) {
                let operation = self.operation()?;
                end = operation.span.end;
            }
            Some(
                self.source
                    .get(transform_start..end)
                    .ok_or_else(|| {
                        self.error_at(
                            Span::new(transform_start, end),
                            "the transform is out of range",
                        )
                    })?
                    .to_owned(),
            )
        } else {
            None
        };
        self.expect_word("into")?;
        let sink = self.object_name("a collection")?;
        self.expect_word("key")?;
        let key = self.name("the sink key field")?;
        let mut on_error = None;
        let mut dead_letter = None;
        // `on` is a keyword, so the word form does not match it.
        if self.eat_keyword(Keyword::On) {
            self.expect_word("error")?;
            let policy = self.word("`stop`, `retry` or `dead letter`")?;
            if policy.eq_ignore_ascii_case("dead") {
                self.expect_word("letter")?;
                dead_letter = Some(self.object_name("a dead-letter collection")?);
                on_error = Some("dead letter".to_owned());
            } else {
                on_error = Some(policy);
            }
        }
        self.expect_word("every")?;
        let interval = self.expression()?;
        let every_micros = self.interval_micros(&interval)?;
        Ok(crate::ast::PipelineDefinition {
            name,
            source_kind,
            source_location,
            options,
            transform,
            sink,
            key,
            on_error,
            dead_letter,
            every_micros,
            if_not_exists,
            span: self.since(start),
        })
    }

    /// `archive name from <collection> to <location> [where <predicate>]`.
    fn archive_definition(&mut self) -> SpydResult<crate::ast::ArchiveDefinition> {
        let start = self.peek().span;
        let if_not_exists = self.if_not_exists()?;
        let name = self.object_name("the name of the archive")?;
        self.expect_word("from")?;
        let collection = self.object_name("a collection")?;
        self.expect_word("to")?;
        let location = match self.kind().clone() {
            TokenKind::String(text) => {
                self.advance();
                text
            }
            TokenKind::Identifier { name, .. } => {
                self.advance();
                name
            }
            _ => return self.unexpected("a location"),
        };
        let filter = if self.eat_keyword(Keyword::Where) {
            let expression = self.expression()?;
            Some(
                self.source
                    .get(expression.span.start..expression.span.end)
                    .ok_or_else(|| self.error_at(expression.span, "the predicate is out of range"))?
                    .to_owned(),
            )
        } else {
            None
        };
        Ok(crate::ast::ArchiveDefinition {
            name,
            collection,
            location,
            filter,
            if_not_exists,
            span: self.since(start),
        })
    }

    /// `transform name from <pipeline> into <collection> key <field> ...`.
    fn transform_definition(&mut self) -> SpydResult<crate::ast::TransformDefinition> {
        let start = self.peek().span;
        let if_not_exists = self.if_not_exists()?;
        let name = self.object_name("the name of the transform")?;
        self.expect_word("from")?;
        // The source is a pipeline, which the next keyword ends.
        let source_start = self.peek().span.start;
        let query = self.query()?;
        let source = self
            .source
            .get(source_start..query.span.end)
            .ok_or_else(|| self.error_at(query.span, "the transform source is out of range"))?
            .to_owned();
        self.expect_word("into")?;
        let target = self.object_name("a collection")?;
        self.expect_word("key")?;
        let key = self.name("the target key field")?;
        self.expect_word("mode")?;
        let mode = self.word("`upsert` or `replace`")?;
        self.expect_word("every")?;
        let interval = self.expression()?;
        let every_micros = self.interval_micros(&interval)?;
        Ok(crate::ast::TransformDefinition {
            name,
            source,
            target,
            key,
            mode,
            every_micros,
            if_not_exists,
            span: self.since(start),
        })
    }

    /// `data stream name on collection by <field> stages { hot, warm after 7d }`.
    fn data_stream(&mut self) -> SpydResult<crate::ast::DataStreamDefinition> {
        let start = self.peek().span;
        let if_not_exists = self.if_not_exists()?;
        let name = self.object_name("the name of the data stream")?;
        self.expect_keyword(Keyword::On)?;
        let collection = self.object_name("a collection")?;
        // The field whose age the stages measure. Named explicitly because the
        // engine's commit time answers a different question: a backfilled row
        // is old when it arrives.
        self.expect_keyword(Keyword::By)?;
        let time_field = self.name("the timestamp field whose age the stages measure")?;
        self.expect_word("stages")?;
        self.expect(&TokenKind::LeftBrace, "`{`")?;
        let mut stages = Vec::new();
        while !matches!(self.kind(), TokenKind::RightBrace) {
            let stage_name = self.stage_name()?;
            let after = if self.eat_word("after") {
                let interval = self.expression()?;
                Some(self.interval_micros(&interval)?)
            } else {
                None
            };
            stages.push(crate::ast::DataStreamStage {
                name: stage_name,
                after,
            });
            if matches!(self.kind(), TokenKind::Comma) {
                self.advance();
            } else {
                break;
            }
        }
        self.expect(&TokenKind::RightBrace, "`}`")?;
        Ok(crate::ast::DataStreamDefinition {
            name,
            collection,
            time_field,
            stages,
            if_not_exists,
            span: self.since(start),
        })
    }

    /// A stage name, which may be a reserved word: `delete` is one, and is the
    /// name of the last stage.
    fn stage_name(&mut self) -> SpydResult<Name> {
        let span = self.peek().span;
        let value = match self.kind().clone() {
            TokenKind::Identifier { name, .. } => {
                self.advance();
                name
            }
            TokenKind::Keyword(keyword) => {
                self.advance();
                format!("{keyword:?}").to_lowercase()
            }
            _ => return self.unexpected("a stage name"),
        };
        Ok(Name::new(value, span))
    }

    /// A duration literal, as microseconds.
    ///
    /// The lexer gives a duration in nanoseconds; an age is compared against a
    /// timestamp, which is microseconds, so the conversion happens here once.
    fn interval_micros(&mut self, expression: &Expression) -> SpydResult<u64> {
        match &expression.kind {
            ExpressionKind::Literal(Literal::Duration(nanoseconds)) => Ok(nanoseconds / 1_000),
            _ => Err(self.error_at(expression.span, "expected a duration such as `7d` or `12h`")),
        }
    }

    /// A non-negative integer, as a statement's own count.
    fn count(&mut self, what: &str) -> SpydResult<u64> {
        let span = self.peek().span;
        match self.kind().clone() {
            TokenKind::Integer(value) => {
                self.advance();
                Ok(value)
            }
            TokenKind::Number(text) => {
                self.advance();
                text.replace('_', "")
                    .parse::<u64>()
                    .map_err(|_| self.error_at(span, format!("expected {what}, found `{text}`")))
            }
            _ => self.unexpected(what),
        }
    }

    /// `change stream name on collection [kinds (insert, ...)] [where ...]`.
    fn change_stream(&mut self) -> SpydResult<crate::ast::ChangeStreamDefinition> {
        let start = self.peek().span;
        let name = self.object_name("the name of the change stream")?;
        let collection = if self.eat_keyword(Keyword::On) {
            Some(self.object_name("a collection")?)
        } else {
            None
        };
        let mut kinds = Vec::new();
        if self.eat_word("kinds") {
            self.expect(&TokenKind::LeftParen, "`(`")?;
            while !matches!(self.kind(), TokenKind::RightParen) {
                kinds.push(self.word("a change kind")?);
                if matches!(self.kind(), TokenKind::Comma) {
                    self.advance();
                } else {
                    break;
                }
            }
            self.expect(&TokenKind::RightParen, "`)`")?;
        }
        // The predicate is kept as the text the declaration wrote, so the
        // catalog stores the declaration rather than a compiled form of it.
        let filter = if self.eat_keyword(Keyword::Where) {
            let expression = self.expression()?;
            let text = self
                .source
                .get(expression.span.start..expression.span.end)
                .ok_or_else(|| self.error_at(expression.span, "the predicate is out of range"))?
                .to_owned();
            Some(text)
        } else {
            None
        };
        Ok(crate::ast::ChangeStreamDefinition {
            name,
            collection,
            kinds,
            filter,
            span: self.since(start),
        })
    }

    fn continuous_aggregate(&mut self) -> SpydResult<ContinuousAggregate> {
        let name = self.name("the name of the aggregate")?;
        self.expect_word("from")?;
        let source = self.name("a collection")?;
        self.expect(&TokenKind::LeftBrace, "`{`")?;
        let mut operations = Vec::new();
        while self.eat(&TokenKind::Pipe) {
            operations.push(self.operation()?);
        }
        self.expect(&TokenKind::RightBrace, "`|` or `}`")?;
        let mut query = self.source[source.span.start..source.span.end].to_owned();
        for operation in &operations {
            if matches!(operation.kind, OperationKind::Refresh(_)) {
                continue;
            }
            query.push('|');
            query.push_str(&self.source[operation.span.start..operation.span.end]);
        }
        Ok(ContinuousAggregate {
            name,
            source,
            operations,
            query,
        })
    }

    // ------------------------------------------------------- security DDL

    fn eat_separator(&mut self) {
        while self.eat(&TokenKind::Comma) || self.eat(&TokenKind::Semicolon) {}
    }

    fn role(&mut self) -> SpydResult<RoleDefinition> {
        let name = self.name("the name of the role")?;
        self.expect(&TokenKind::LeftBrace, "`{`")?;
        let mut rules = Vec::new();
        loop {
            self.eat_separator();
            if self.at(&TokenKind::RightBrace) {
                break;
            }
            let start = self.peek().span;
            let grant = if self.eat_word("grant") {
                true
            } else if self.eat_word("deny") {
                false
            } else {
                return self.unexpected("`grant`, `deny`, or `}`");
            };
            let privileges = self.privilege_list()?;
            self.expect_keyword(Keyword::On)?;
            let object_kind = self.word_name("the kind of the objects")?;
            self.expect(&TokenKind::LeftParen, "`(`")?;
            let objects = self.word_list("an object")?;
            self.expect(&TokenKind::RightParen, "`)`")?;
            rules.push(PrivilegeRule {
                grant,
                privileges: privileges.0,
                fields: privileges.1,
                object_kind,
                objects,
                span: self.since(start),
            });
        }
        self.expect(&TokenKind::RightBrace, "`}`")?;
        Ok(RoleDefinition {
            name,
            rules,
            replace: false,
        })
    }

    /// After `create [or replace] policy`: `name on collection { ... }` is a
    /// row policy, `name { when ... }` a rule policy.
    fn create_policy(&mut self, replace: bool) -> SpydResult<StatementKind> {
        if self.peek_at(1).kind == TokenKind::Keyword(Keyword::On) {
            let name = self.name("the name of the policy")?;
            let mut policy = self.collection_policy_body(name)?;
            policy.replace = replace;
            return Ok(StatementKind::Policy(policy));
        }
        let mut policy = self.rule_policy()?;
        policy.replace = replace;
        Ok(StatementKind::CreateRulePolicy(policy))
    }

    fn rule_policy(&mut self) -> SpydResult<RulePolicy> {
        let name = self.name("the name of the policy")?;
        self.expect(&TokenKind::LeftBrace, "`{`")?;
        let mut rules = Vec::new();
        let mut log = None;
        loop {
            self.eat_separator();
            if self.at(&TokenKind::RightBrace) {
                break;
            }
            let start = self.peek().span;
            if self.eat_keyword(Keyword::When) {
                let condition = self.expression()?;
                self.expect_keyword(Keyword::Then)?;
                let action = self.word_name("an action")?;
                rules.push(PolicyRule {
                    condition,
                    action,
                    span: self.since(start),
                });
            } else if self.item_word_with_colon("log") {
                self.advance();
                self.advance();
                log = Some(self.expression()?);
            } else {
                return self.unexpected("`when`, `log:`, or `}`");
            }
        }
        self.expect(&TokenKind::RightBrace, "`}`")?;
        Ok(RulePolicy {
            name,
            rules,
            log,
            replace: false,
        })
    }

    /// Whether the current word is `word` followed by a colon.
    fn item_word_with_colon(&self, word: &str) -> bool {
        self.at_word(word) && self.peek_at(1).kind == TokenKind::Colon
    }

    fn collection_policy(&mut self) -> SpydResult<CollectionPolicy> {
        self.expect_keyword(Keyword::Policy)?;
        let name = self.name("the name of the policy")?;
        self.collection_policy_body(name)
    }

    /// `on collection { filter: ... deny where ... mask ... }` after the name.
    fn collection_policy_body(&mut self, name: Name) -> SpydResult<CollectionPolicy> {
        self.expect_keyword(Keyword::On)?;
        let collection = self.object_name("a collection")?;
        self.expect(&TokenKind::LeftBrace, "`{`")?;
        let mut items = Vec::new();
        loop {
            self.eat_separator();
            if self.at(&TokenKind::RightBrace) {
                break;
            }
            let start = self.peek().span;
            if self.item_word_with_colon("filter") {
                self.advance();
                self.advance();
                items.push(PolicyItem::Filter(self.expression()?));
            } else if self.eat_word("mask") {
                let field = self.name("a field")?;
                self.expect(&TokenKind::Colon, "`:`")?;
                let expression = self.expression()?;
                let roles = if self.eat_word("for") {
                    Some(self.expression()?)
                } else {
                    None
                };
                items.push(PolicyItem::Mask {
                    field,
                    expression,
                    roles,
                    span: self.since(start),
                });
            } else if self.eat_word("encrypt") {
                let field = self.name("a field")?;
                self.expect_word("with")?;
                let key = self.expression()?;
                items.push(PolicyItem::Encrypt {
                    field,
                    key,
                    span: self.since(start),
                });
            } else if self.eat_word("deny") {
                self.expect_keyword(Keyword::Where)?;
                items.push(PolicyItem::Deny(self.expression()?));
            } else if self.at_keyword(Keyword::Audit) && self.peek_at(1).kind == TokenKind::Colon {
                self.advance();
                self.advance();
                items.push(PolicyItem::Audit(self.word_list("an audit scope")?));
            } else {
                return self
                    .unexpected("`filter:`, `mask`, `encrypt`, `deny where`, `audit:`, or `}`");
            }
        }
        self.expect(&TokenKind::RightBrace, "`}`")?;
        Ok(CollectionPolicy {
            name,
            collection,
            items,
            replace: false,
        })
    }

    fn audit(&mut self) -> SpydResult<AuditDefinition> {
        self.expect_keyword(Keyword::Audit)?;
        self.expect_keyword(Keyword::On)?;
        let collection = self.name("a collection")?;
        self.expect(&TokenKind::LeftBrace, "`{`")?;
        let mut definition = AuditDefinition {
            collection,
            track: Vec::new(),
            retention: None,
            tamper_proof: None,
        };
        loop {
            self.eat_separator();
            if self.at(&TokenKind::RightBrace) {
                break;
            }
            if self.item_word_with_colon("track") {
                self.advance();
                self.advance();
                definition.track = self.word_list("an audited action")?;
            } else if self.item_word_with_colon("retention") {
                self.advance();
                self.advance();
                definition.retention = Some(if let TokenKind::Integer(count) = *self.kind() {
                    if matches!(self.peek_at(1).kind, TokenKind::Identifier { .. }) {
                        self.advance();
                        Retention::Calendar {
                            count,
                            unit: self.name("a unit of time")?,
                        }
                    } else {
                        Retention::Duration(self.expression()?)
                    }
                } else {
                    Retention::Duration(self.expression()?)
                });
            } else if self.item_word_with_colon("tamper_proof") {
                self.advance();
                self.advance();
                definition.tamper_proof = Some(self.expression()?);
            } else {
                return self.unexpected("`track:`, `retention:`, `tamper_proof:`, or `}`");
            }
        }
        self.expect(&TokenKind::RightBrace, "`}`")?;
        Ok(definition)
    }

    // ---------------------------------------------------------- pipelines

    fn query(&mut self) -> SpydResult<Query> {
        self.nested(|parser| {
            let start = parser.peek().span;
            let ctes = parser.ctes()?;
            if !ctes.is_empty() {
                // The common table expressions are followed by the pipeline
                // that reads them, `with a as (...) | a | ...`.
                parser.expect(
                    &TokenKind::Pipe,
                    "`|` and the pipeline that reads the common table expressions",
                )?;
            }
            parser.pipeline_after_ctes(ctes, start)
        })
    }

    /// The source and the operations of a pipeline whose `with` block, if it
    /// has one, has already been read.
    fn pipeline_after_ctes(&mut self, ctes: Vec<Cte>, start: Span) -> SpydResult<Query> {
        let source = self.source_of_query()?;
        let mut operations = Vec::new();
        while self.eat(&TokenKind::Pipe) {
            operations.push(self.operation()?);
        }
        Ok(Query {
            ctes,
            source,
            operations,
            span: self.since(start),
        })
    }

    /// Whether a `merge` statement starts here.
    ///
    /// `merge` and `into` are not reserved words, so the statement is
    /// recognised by its shape: `merge into <name>`. A pipeline over a
    /// collection named `merge` is still read as a pipeline, because its name
    /// is followed by `|` rather than by `into`.
    fn at_merge(&self) -> bool {
        self.at_word("merge")
            && self.word_at(1, "into")
            && matches!(self.peek_at(2).kind, TokenKind::Identifier { .. })
    }

    /// `merge into target [as alias] using <source> [as alias] on <condition>`
    /// followed by its `when` clauses, and optionally `| returning ...`.
    fn merge(&mut self, ctes: Vec<Cte>) -> SpydResult<Merge> {
        let start = self.peek().span;
        self.expect_word("merge")?;
        self.expect_word("into")?;
        let target = self.name("the collection to merge into")?;
        let target_alias = if self.eat_keyword(Keyword::As) {
            Some(self.name("an alias of the target")?)
        } else {
            None
        };
        self.expect_word("using")?;
        let source = self.source_of_query()?;
        let source_alias = if self.eat_keyword(Keyword::As) {
            Some(self.name("an alias of the source")?)
        } else {
            None
        };
        self.expect_keyword(Keyword::On)?;
        let condition = self.expression()?;
        let mut matched = None;
        let mut not_matched = None;
        while self.at_keyword(Keyword::When) {
            let clause = self.peek().span;
            self.advance();
            if self.eat_keyword(Keyword::Not) {
                self.expect_word("matched")?;
                if self.eat_keyword(Keyword::By) && !self.eat_word("target") {
                    return Err(self.error_at(
                        clause,
                        "a merge inserts the rows that match nothing, `when not matched by \
                         target`; `when not matched by source` is not supported, because it \
                         would update or delete rows that the merge was not asked to match",
                    ));
                }
                self.expect_keyword(Keyword::Then)?;
                if self.at_keyword(Keyword::Delete) {
                    return Err(self.error_at(
                        self.peek().span,
                        "`when not matched then delete` means nothing: a row that matches nothing \
                         of the target has no row to remove",
                    ));
                }
                self.expect_keyword(Keyword::Insert)?;
                if not_matched.is_some() {
                    return Err(self.error_at(
                        clause,
                        "a merge has one `when not matched then insert` clause",
                    ));
                }
                not_matched = Some(self.insert_row()?);
            } else {
                self.expect_word("matched")?;
                if self.at_keyword(Keyword::By) {
                    return Err(self.error_at(
                        self.peek().span,
                        "only `when matched` and `when not matched by target` are supported",
                    ));
                }
                if self.at_keyword(Keyword::And) {
                    return Err(self.error_at(
                        self.peek().span,
                        "a `when` clause has no condition of its own; write the condition in \
                         `on <condition>`",
                    ));
                }
                self.expect_keyword(Keyword::Then)?;
                if self.at_keyword(Keyword::Delete) {
                    return Err(self.error_at(
                        self.peek().span,
                        "`when matched then delete` is not supported: a merge updates the rows \
                         that it matches; remove rows with `delete`",
                    ));
                }
                self.expect_word("update")?;
                self.expect_keyword(Keyword::Set)?;
                if matched.is_some() {
                    return Err(
                        self.error_at(clause, "a merge has one `when matched then update` clause")
                    );
                }
                matched = Some(self.assignments()?);
            }
        }
        if matched.is_none() && not_matched.is_none() {
            return Err(self.error_at(
                self.since(start),
                "a merge needs a `when matched then update set { ... }` clause, a `when not \
                 matched then insert { ... }` clause, or both",
            ));
        }
        let returning = if self.eat(&TokenKind::Pipe) {
            self.expect_word("returning")?;
            self.projection_list(false)?
        } else {
            Vec::new()
        };
        Ok(Merge {
            ctes,
            target,
            target_alias,
            source,
            source_alias,
            condition,
            matched,
            not_matched,
            returning,
            span: self.since(start),
        })
    }

    /// The row of `when not matched then insert`: `{ field: value, ... }`.
    fn insert_row(&mut self) -> SpydResult<Vec<(Name, Expression)>> {
        let object = self.object()?;
        let ExpressionKind::Object(entries) = object.kind else {
            return Err(self.error_at(object.span, "expected `{ field: value, ... }`"));
        };
        Ok(entries)
    }

    /// Whether a `with` block starts here.
    ///
    /// Neither `with` nor `as` is reserved, so the block is recognised by its
    /// shape, `with <name> as (` or `with recursive <name> as (`. A pipeline
    /// over a collection that is named `with` is still read as a collection,
    /// because its name is followed by `|` rather than by `as`.
    fn at_cte(&self) -> bool {
        let named =
            |offset: usize| matches!(self.peek_at(offset).kind, TokenKind::Identifier { .. });
        if !self.at_word("with") || !named(1) {
            return false;
        }
        if self.peek_at(2).kind == TokenKind::Keyword(Keyword::As) {
            return true;
        }
        self.word_at(1, "recursive")
            && named(2)
            && self.peek_at(3).kind == TokenKind::Keyword(Keyword::As)
    }

    /// The common table expressions of a pipeline: `with [recursive] name as
    /// (<query>)`, then `, name as (<query>)` for each further one.
    ///
    /// The `recursive` modifier applies to the whole block, so every
    /// definition of such a block may read its own name in its recursive
    /// term. A block without it is the one that non-recursive definitions
    /// take, and a definition that reads itself there is refused by the
    /// analyzer.
    fn ctes(&mut self) -> SpydResult<Vec<Cte>> {
        if !self.at_cte() {
            return Ok(Vec::new());
        }
        self.advance();
        let recursive = self.at_word("recursive")
            && matches!(self.peek_at(1).kind, TokenKind::Identifier { .. })
            && self.peek_at(2).kind == TokenKind::Keyword(Keyword::As);
        if recursive {
            self.advance();
        }
        let mut ctes: Vec<Cte> = Vec::new();
        loop {
            let start = self.peek().span;
            let name = self.name("the name of the common table expression")?;
            if ctes.iter().any(|cte| cte.name.value == name.value) {
                return Err(self.error_at(
                    name.span,
                    format!(
                        "the common table expression `{}` is named twice; give each one its own \
                         name",
                        name.value
                    ),
                ));
            }
            self.expect_keyword(Keyword::As)?;
            self.expect(&TokenKind::LeftParen, "`(`")?;
            let query = self.query()?;
            self.expect(&TokenKind::RightParen, "`)`")?;
            ctes.push(Cte {
                name,
                recursive,
                query: Box::new(query),
                span: self.since(start),
            });
            if !self.eat(&TokenKind::Comma) {
                return Ok(ctes);
            }
        }
    }

    fn source_of_query(&mut self) -> SpydResult<Source> {
        if self.eat(&TokenKind::LeftParen) {
            let query = self.query()?;
            self.expect(&TokenKind::RightParen, "`)`")?;
            return Ok(Source::Subquery(Box::new(query)));
        }
        if self.at_word("system") {
            let token = self.advance();
            return Ok(Source::System(token.span));
        }
        let name = self.object_name("a collection")?;
        if self.eat(&TokenKind::LeftParen) {
            let mut arguments = Vec::new();
            if !self.at(&TokenKind::RightParen) {
                arguments.push(self.expression()?);
                while self.eat(&TokenKind::Comma) {
                    arguments.push(self.expression()?);
                }
            }
            let close =
                self.expect(&TokenKind::RightParen, "`)` after table function arguments")?;
            return Ok(Source::TableFunction {
                span: name.span.to(close.span),
                name,
                arguments,
            });
        }
        Ok(Source::Collection(name))
    }

    fn projection_list(&mut self, require_alias: bool) -> SpydResult<Vec<Projection>> {
        let mut projections = vec![self.projection(require_alias)?];
        while self.eat(&TokenKind::Comma) {
            projections.push(self.projection(require_alias)?);
        }
        Ok(projections)
    }

    /// The items of a grouping: `a, rollup(b, c), cube(d), grouping sets ((e), ())`.
    ///
    /// `rollup`, `cube`, and `grouping` are not reserved words, so each one is
    /// the modifier only when the parentheses of the form follow it; on its
    /// own it is a field named `rollup`, `cube`, or `grouping`.
    fn grouping_list(&mut self) -> SpydResult<Vec<GroupingItem>> {
        let mut items = vec![self.grouping_item()?];
        while self.eat(&TokenKind::Comma) {
            items.push(self.grouping_item()?);
        }
        Ok(items)
    }

    fn grouping_item(&mut self) -> SpydResult<GroupingItem> {
        let item = if self.at_word("rollup") && self.peek_at(1).kind == TokenKind::LeftParen {
            self.advance();
            self.advance();
            GroupingItem::Rollup(self.grouping_keys("rollup")?)
        } else if self.at_word("cube") && self.peek_at(1).kind == TokenKind::LeftParen {
            self.advance();
            self.advance();
            GroupingItem::Cube(self.grouping_keys("cube")?)
        } else if self.at_word("grouping")
            && self.word_at(1, "sets")
            && self.peek_at(2).kind == TokenKind::LeftParen
        {
            self.advance();
            self.advance();
            self.advance();
            GroupingItem::Sets(self.grouping_sets()?)
        } else {
            GroupingItem::Key(self.projection(false)?)
        };
        Ok(item)
    }

    /// The keys between the parentheses of `rollup (...)` or `cube (...)`,
    /// up to and including the closing parenthesis.
    fn grouping_keys(&mut self, modifier: &str) -> SpydResult<Vec<Projection>> {
        if self.at(&TokenKind::RightParen) {
            return self.unexpected(&format!("a key of `{modifier}`"));
        }
        let keys = self.grouping_key_list()?;
        self.expect(&TokenKind::RightParen, "`)`")?;
        Ok(keys)
    }

    /// Keys separated by commas, ending before a closing parenthesis.
    fn grouping_key_list(&mut self) -> SpydResult<Vec<Projection>> {
        let mut keys = vec![self.projection(false)?];
        while self.eat(&TokenKind::Comma) {
            keys.push(self.projection(false)?);
        }
        Ok(keys)
    }

    /// The sets between the parentheses of `grouping sets (...)`, up to and
    /// including the closing parenthesis. Every set is written in parentheses
    /// of its own, so that the empty set is `()`.
    fn grouping_sets(&mut self) -> SpydResult<Vec<Vec<Projection>>> {
        if self.at(&TokenKind::RightParen) {
            return self.unexpected("a grouping set such as `(a, b)` or `()`");
        }
        let mut sets = Vec::new();
        loop {
            let set = self.grouping_set()?;
            sets.push(set);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RightParen, "`)`")?;
        Ok(sets)
    }

    fn grouping_set(&mut self) -> SpydResult<Vec<Projection>> {
        if !self.at(&TokenKind::LeftParen) {
            return self.unexpected("a grouping set in parentheses, such as `(a, b)` or `()`");
        }
        self.advance();
        if self.eat(&TokenKind::RightParen) {
            return Ok(Vec::new());
        }
        if self.at_word("rollup") || self.at_word("cube") || self.at_word("grouping") {
            return Err(self.error_at(
                self.peek().span,
                "a grouping set holds keys; write `rollup`, `cube`, and `grouping sets` as items \
                 of the grouping, beside each other at the same level",
            ));
        }
        let keys = self.grouping_key_list()?;
        self.expect(&TokenKind::RightParen, "`)` or `,`")?;
        Ok(keys)
    }

    fn projection(&mut self, require_alias: bool) -> SpydResult<Projection> {
        let expression = self.expression()?;
        let alias = if self.eat_keyword(Keyword::As) {
            Some(self.name("a name")?)
        } else {
            None
        };
        if require_alias && alias.is_none() {
            return Err(self.error_at(
                expression.span,
                "the computed field needs a name; add `as <name>`",
            ));
        }
        Ok(Projection { expression, alias })
    }

    fn sort_keys(&mut self) -> SpydResult<Vec<SortKey>> {
        let mut keys = vec![self.sort_key()?];
        while self.eat(&TokenKind::Comma) {
            keys.push(self.sort_key()?);
        }
        Ok(keys)
    }

    fn sort_key(&mut self) -> SpydResult<SortKey> {
        let mut descending = self.eat(&TokenKind::Minus);
        let expression = self.expression()?;
        if self.eat_word("desc") {
            descending = !descending;
        } else {
            self.eat_word("asc");
        }
        let nulls = if self.eat_word("nulls") {
            if self.eat_word("first") {
                Some(NullsOrder::First)
            } else if self.eat_word("last") {
                Some(NullsOrder::Last)
            } else {
                return self.unexpected("`first` or `last`");
            }
        } else {
            None
        };
        Ok(SortKey {
            expression,
            descending,
            nulls,
        })
    }

    /// Whether the pipeline operation ends here.
    fn at_operation_end(&self) -> bool {
        matches!(
            self.kind(),
            TokenKind::Pipe
                | TokenKind::End
                | TokenKind::Semicolon
                | TokenKind::RightParen
                | TokenKind::RightBrace
        ) || matches!(self.kind(), TokenKind::Identifier { .. })
            && self.peek_at(1).kind == TokenKind::Pipe
            && self.on_new_line()
    }

    fn rows(&mut self) -> SpydResult<Vec<Expression>> {
        if self.at(&TokenKind::LeftBracket) {
            let start = self.advance().span;
            let mut rows = Vec::new();
            while !self.at(&TokenKind::RightBracket) {
                rows.push(self.row()?);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            self.expect(&TokenKind::RightBracket, "`,` or `]`")?;
            if rows.is_empty() {
                return Err(self.error_at(self.since(start), "the list of rows is empty"));
            }
            Ok(rows)
        } else {
            Ok(vec![self.row()?])
        }
    }

    /// A row to write: an object, or a parameter that is bound to one.
    fn row(&mut self) -> SpydResult<Expression> {
        match self.kind() {
            TokenKind::LeftBrace | TokenKind::Parameter(_) => self.primary(),
            _ => self.unexpected("a row `{ field: value, ... }` or a parameter"),
        }
    }

    // Each operation and each kind of expression is parsed by a function of
    // its own. A recursive descent spends a frame on every function between
    // one level of nesting and the next, and small functions keep those
    // frames small, so that the deepest query the parser accepts fits easily
    // in the stack of any thread, unoptimized builds included.

    fn operation(&mut self) -> SpydResult<Operation> {
        let start = self.peek().span;
        let kind = match self.kind() {
            TokenKind::Keyword(keyword) => {
                let keyword = *keyword;
                self.keyword_operation(keyword)?
            }
            TokenKind::Identifier {
                name,
                quoted: false,
            } => {
                let word = name.to_ascii_lowercase();
                self.word_operation(&word)?
            }
            _ => return self.unexpected("a pipeline operation"),
        };
        Ok(Operation {
            kind,
            span: self.since(start),
        })
    }

    fn keyword_operation(&mut self, keyword: Keyword) -> SpydResult<OperationKind> {
        let kind = match keyword {
            Keyword::Where => {
                self.advance();
                OperationKind::Where(self.expression()?)
            }
            Keyword::Pick => {
                self.advance();
                OperationKind::Pick(self.projection_list(false)?)
            }
            Keyword::Sort => {
                self.advance();
                OperationKind::Sort(self.sort_keys()?)
            }
            Keyword::Take => {
                self.advance();
                OperationKind::Take(self.expression()?)
            }
            Keyword::Skip => {
                self.advance();
                OperationKind::Skip(self.expression()?)
            }
            Keyword::Distinct => self.distinct()?,
            Keyword::Get => self.get()?,
            Keyword::Group => {
                self.advance();
                self.expect_keyword(Keyword::By)?;
                OperationKind::Group(self.grouping_list()?)
            }
            Keyword::Agg => self.aggregate()?,
            Keyword::Join => self.join(JoinKind::Inner)?,
            Keyword::LeftJoin => self.join(JoinKind::Left)?,
            Keyword::CrossJoin => self.join(JoinKind::Cross)?,
            Keyword::Window => {
                self.advance();
                OperationKind::Window(self.projection_list(true)?)
            }
            Keyword::Insert => {
                self.advance();
                let if_not_exists = if self.eat_word("if") {
                    self.expect_keyword(Keyword::Not)?;
                    self.expect_keyword(Keyword::Exists)?;
                    true
                } else {
                    false
                };
                OperationKind::Insert {
                    rows: self.rows()?,
                    if_not_exists,
                }
            }
            Keyword::Upsert => self.upsert()?,
            Keyword::Set => self.set()?,
            Keyword::Delete => {
                self.advance();
                OperationKind::Delete
            }
            Keyword::Consistency => {
                self.advance();
                OperationKind::Consistency(self.consistency_level()?)
            }
            _ => return self.unexpected("a pipeline operation"),
        };
        Ok(kind)
    }

    fn word_operation(&mut self, word: &str) -> SpydResult<OperationKind> {
        let kind = match word {
            "lock_rows" => {
                self.advance();
                let mut clauses = Vec::new();
                loop {
                    let mode = if self.eat_word("share") {
                        crate::LockMode::Shared
                    } else {
                        let _ = self.eat_word("update");
                        crate::LockMode::Exclusive
                    };
                    let mut targets = Vec::new();
                    if self.eat_word("of") {
                        loop {
                            targets.push(self.object_name("a relation name after `of`")?);
                            if !self.at(&TokenKind::Comma) {
                                break;
                            }
                            let starts_next_clause = self.word_at(1, "update")
                                || self.word_at(1, "share")
                                || self.word_at(1, "of")
                                || self.word_at(1, "nowait")
                                || self.word_at(1, "skip_locked");
                            if starts_next_clause {
                                break;
                            }
                            self.advance();
                        }
                    }
                    let policy = if self.eat_word("nowait") {
                        crate::LockPolicy::NoWait
                    } else if self.eat_word("skip_locked") {
                        crate::LockPolicy::SkipLocked
                    } else {
                        crate::LockPolicy::default()
                    };
                    clauses.push(crate::ast::RowLockClause {
                        mode,
                        policy,
                        targets,
                    });
                    if !self.eat(&TokenKind::Comma) {
                        break;
                    }
                }
                OperationKind::LockRows(clauses)
            }
            "extend" => {
                self.advance();
                OperationKind::Extend(self.projection_list(true)?)
            }
            "omit" => {
                self.advance();
                OperationKind::Omit(self.name_list("a field")?)
            }
            "rename" => self.rename()?,
            "count" => {
                self.advance();
                OperationKind::Count
            }
            "unnest" => {
                self.advance();
                let expression = self.expression()?;
                self.expect_keyword(Keyword::As)?;
                OperationKind::Unnest {
                    expression,
                    alias: self.name("a field")?,
                }
            }
            "walk" => {
                self.advance();
                let direction = self.graph_direction_before_over();
                let start = if self.at_word("from") && !self.word_at(1, "over") {
                    self.advance();
                    Some(self.expression()?)
                } else {
                    None
                };
                let hops = self.expression()?;
                self.expect_word("over")?;
                let from = self.name("the field an edge starts at")?;
                self.expect(&TokenKind::Comma, "`,`")?;
                let to = self.name("the field an edge ends at")?;
                let weight = if self.eat_word("weight") {
                    Some(self.name("the field holding an edge's weight")?)
                } else {
                    None
                };
                OperationKind::Walk {
                    direction,
                    start,
                    hops,
                    from,
                    to,
                    weight,
                }
            }
            "shortest_path" => {
                self.advance();
                let direction = self.graph_direction_before_over();
                let start = if self.eat_word("from") {
                    Some(self.expression()?)
                } else {
                    None
                };
                self.expect_word("to")?;
                let target = self.expression()?;
                let max_hops = if self.eat_word("max_hops") {
                    Some(self.expression()?)
                } else {
                    None
                };
                self.expect_word("over")?;
                let from = self.name("the field an edge starts at")?;
                self.expect(&TokenKind::Comma, "`,`")?;
                let to = self.name("the field an edge ends at")?;
                let weight = if self.eat_word("weight") {
                    Some(self.name("the field holding an edge's weight")?)
                } else {
                    None
                };
                OperationKind::GraphAlgo {
                    kind: crate::ast::GraphAlgoKind::ShortestPath {
                        direction,
                        start,
                        target,
                        max_hops,
                        weight,
                    },
                    from,
                    to,
                }
            }
            "graph_degree" => {
                self.advance();
                let node = if self.eat_word("for") {
                    Some(self.expression()?)
                } else {
                    None
                };
                let (from, to) = self.over_edge_pair()?;
                OperationKind::GraphAlgo {
                    kind: crate::ast::GraphAlgoKind::Degree { node },
                    from,
                    to,
                }
            }
            "pagerank" => {
                self.advance();
                let mut damping = None;
                let mut tolerance = None;
                let mut iterations = None;
                while !self.at_word("over") {
                    if self.eat_word("damping") {
                        damping = Some(self.expression()?);
                    } else if self.eat_word("tolerance") {
                        tolerance = Some(self.expression()?);
                    } else if self.eat_word("iterations") {
                        iterations = Some(self.expression()?);
                    } else {
                        return self.unexpected("`damping`, `tolerance`, `iterations`, or `over`");
                    }
                }
                let (from, to) = self.over_edge_pair()?;
                OperationKind::GraphAlgo {
                    kind: crate::ast::GraphAlgoKind::PageRank {
                        damping,
                        tolerance,
                        iterations,
                    },
                    from,
                    to,
                }
            }
            "components" => {
                self.advance();
                let (from, to) = self.over_edge_pair()?;
                OperationKind::GraphAlgo {
                    kind: crate::ast::GraphAlgoKind::Components,
                    from,
                    to,
                }
            }
            "strongly_connected_components" => {
                self.advance();
                let (from, to) = self.over_edge_pair()?;
                OperationKind::GraphAlgo {
                    kind: crate::ast::GraphAlgoKind::StronglyConnectedComponents,
                    from,
                    to,
                }
            }
            "graph_communities" => {
                self.advance();
                let iterations = if self.eat_word("iterations") {
                    Some(self.expression()?)
                } else {
                    None
                };
                let (from, to) = self.over_edge_pair()?;
                OperationKind::GraphAlgo {
                    kind: crate::ast::GraphAlgoKind::Communities { iterations },
                    from,
                    to,
                }
            }
            "graph_betweenness" => {
                self.advance();
                let normalized = if self.eat_word("normalized") {
                    Some(self.expression()?)
                } else {
                    None
                };
                let (from, to) = self.over_edge_pair()?;
                OperationKind::GraphAlgo {
                    kind: crate::ast::GraphAlgoKind::Betweenness { normalized },
                    from,
                    to,
                }
            }
            "graph_closeness" => {
                self.advance();
                let (from, to) = self.over_edge_pair()?;
                OperationKind::GraphAlgo {
                    kind: crate::ast::GraphAlgoKind::Closeness,
                    from,
                    to,
                }
            }
            "graph_triangles" => {
                self.advance();
                let (from, to) = self.over_edge_pair()?;
                OperationKind::GraphAlgo {
                    kind: crate::ast::GraphAlgoKind::Triangles,
                    from,
                    to,
                }
            }
            "right_join" => self.join(JoinKind::Right)?,
            "full_join" => self.join(JoinKind::Full)?,
            "semi_join" => self.join(JoinKind::Semi)?,
            "anti_join" => self.join(JoinKind::Anti)?,
            "union" | "intersect" | "except" => self.set_operation(word)?,
            "returning" => {
                self.advance();
                OperationKind::Returning(self.projection_list(false)?)
            }
            "hint" => self.hints()?,
            "refresh" => {
                self.advance();
                self.expect_word("every")?;
                OperationKind::Refresh(self.expression()?)
            }
            "stats" => self.stats()?,
            "queries" => {
                self.advance();
                OperationKind::Queries(self.word_name("a state of queries")?)
            }
            _ => return self.unexpected("a pipeline operation"),
        };
        Ok(kind)
    }

    fn graph_direction_before_over(&mut self) -> crate::ml::GraphDirection {
        if self.eat_keyword(Keyword::In) {
            crate::ml::GraphDirection::Incoming
        } else if self.at_word("out") && !self.word_at(1, "over") {
            self.advance();
            crate::ml::GraphDirection::Outgoing
        } else if self.at_word("both") && !self.word_at(1, "over") {
            self.advance();
            crate::ml::GraphDirection::Both
        } else {
            crate::ml::GraphDirection::Outgoing
        }
    }

    fn over_edge_pair(&mut self) -> SpydResult<(Name, Name)> {
        self.expect_word("over")?;
        let from = self.name("the field an edge starts at")?;
        self.expect(&TokenKind::Comma, "`,`")?;
        let to = self.name("the field an edge ends at")?;
        Ok((from, to))
    }

    fn expression_list(&mut self) -> SpydResult<Vec<Expression>> {
        let mut expressions = vec![self.expression()?];
        while self.eat(&TokenKind::Comma) {
            expressions.push(self.expression()?);
        }
        Ok(expressions)
    }

    /// Hints such as `index(idx_age)` or `no_cache`. A hint is a word, which
    /// may be reserved, and its arguments.
    fn hints(&mut self) -> SpydResult<OperationKind> {
        self.expect_word("hint")?;
        let mut hints = Vec::new();
        loop {
            let name = self.word_name("a hint")?;
            let start = name.span;
            let mut arguments = Vec::new();
            if self.eat(&TokenKind::LeftParen) {
                if !self.at(&TokenKind::RightParen) {
                    arguments = self.expression_list()?;
                }
                self.expect(&TokenKind::RightParen, "`,` or `)`")?;
            }
            hints.push(Expression {
                kind: ExpressionKind::Call {
                    name,
                    arguments,
                    distinct: false,
                    star: false,
                    over: None,
                },
                span: self.since(start),
            });
            if !self.eat(&TokenKind::Comma) {
                return Ok(OperationKind::Hint(hints));
            }
        }
    }

    fn distinct(&mut self) -> SpydResult<OperationKind> {
        self.expect_keyword(Keyword::Distinct)?;
        let expressions = if self.at_operation_end() {
            Vec::new()
        } else {
            self.expression_list()?
        };
        Ok(OperationKind::Distinct(expressions))
    }

    fn get(&mut self) -> SpydResult<OperationKind> {
        self.expect_keyword(Keyword::Get)?;
        let mut keys = Vec::new();
        loop {
            let field = self.name("a key field")?;
            if !self.eat(&TokenKind::Assign) && !self.eat(&TokenKind::Equal) {
                return self.unexpected("`=`");
            }
            keys.push((field, self.expression()?));
            if !self.eat(&TokenKind::Comma) {
                return Ok(OperationKind::Get(keys));
            }
        }
    }

    fn aggregate(&mut self) -> SpydResult<OperationKind> {
        self.expect_keyword(Keyword::Agg)?;
        let aggregates = self.projection_list(false)?;
        let by = if self.eat_keyword(Keyword::By) {
            self.grouping_list()?
        } else {
            Vec::new()
        };
        Ok(OperationKind::Aggregate { aggregates, by })
    }

    fn upsert(&mut self) -> SpydResult<OperationKind> {
        self.expect_keyword(Keyword::Upsert)?;
        self.expect_keyword(Keyword::On)?;
        let on = self.name_list("a key field")?;
        let rows = self.rows()?;
        Ok(OperationKind::Upsert { on, rows })
    }

    fn set(&mut self) -> SpydResult<OperationKind> {
        self.expect_keyword(Keyword::Set)?;
        Ok(OperationKind::Set(self.assignments()?))
    }

    /// The assignments of `set { field: value, ... }`, after the `set`.
    fn assignments(&mut self) -> SpydResult<Vec<Assignment>> {
        let object = self.object()?;
        let ExpressionKind::Object(entries) = object.kind else {
            return Err(self.error_at(object.span, "expected `{ field: value, ... }`"));
        };
        if entries.is_empty() {
            return Err(self.error_at(object.span, "the update sets no field"));
        }
        Ok(entries
            .into_iter()
            .map(|(field, value)| Assignment { field, value })
            .collect())
    }

    fn rename(&mut self) -> SpydResult<OperationKind> {
        self.expect_word("rename")?;
        let mut renames = Vec::new();
        loop {
            let from = self.name("a field")?;
            self.expect_keyword(Keyword::As)?;
            renames.push((from, self.name("the new name")?));
            if !self.eat(&TokenKind::Comma) {
                return Ok(OperationKind::Rename(renames));
            }
        }
    }

    fn set_operation(&mut self, word: &str) -> SpydResult<OperationKind> {
        self.advance();
        let operator = match word {
            "union" if self.eat_word("all") => SetOperator::UnionAll,
            "union" => SetOperator::Union,
            "intersect" if self.eat_word("all") => SetOperator::IntersectAll,
            "intersect" => SetOperator::Intersect,
            "except" if self.eat_word("all") => SetOperator::ExceptAll,
            _ => SetOperator::Except,
        };
        let source = self.source_of_query()?;
        Ok(OperationKind::SetOperation { operator, source })
    }

    fn stats(&mut self) -> SpydResult<OperationKind> {
        self.expect_word("stats")?;
        // A subsystem such as `wal`, or `collection` or `index` and the name
        // of one.
        let target = self.word_name("what to report on")?;
        let named = matches!(target.value.as_str(), "collection" | "index");
        let mut targets = vec![target];
        if named {
            targets.push(self.name("a name")?);
        }
        Ok(OperationKind::Stats(targets))
    }

    fn join(&mut self, kind: JoinKind) -> SpydResult<OperationKind> {
        self.advance();
        let source = self.source_of_query()?;
        let alias = if self.eat_keyword(Keyword::As) {
            Some(self.name("an alias")?)
        } else {
            None
        };
        let condition = if kind == JoinKind::Cross {
            if self.at_keyword(Keyword::On) {
                return Err(self.error_at(self.peek().span, "a cross join has no condition"));
            }
            None
        } else {
            self.expect_keyword(Keyword::On)?;
            Some(self.expression()?)
        };
        Ok(OperationKind::Join {
            kind,
            source,
            alias,
            condition,
        })
    }

    fn consistency_level(&mut self) -> SpydResult<ConsistencyLevel> {
        let level = if self.eat_word("serializable") {
            ConsistencyLevel::Serializable
        } else if self.eat_word("snapshot") {
            ConsistencyLevel::Snapshot
        } else if self.eat_word("read_committed") {
            ConsistencyLevel::ReadCommitted
        } else if self.eat_word("read_your_writes") {
            ConsistencyLevel::ReadYourWrites
        } else if self.eat_word("eventual") {
            ConsistencyLevel::Eventual
        } else {
            return self.unexpected(
                "`serializable`, `snapshot`, `read_committed`, `read_your_writes`, or `eventual`",
            );
        };
        Ok(level)
    }

    // -------------------------------------------------------- expressions
    //
    // Operators bind, from the loosest to the tightest:
    //
    //   or
    //   and
    //   not                                   (prefix)
    //   == != < <= > >=  in  between  like  is (no chaining)
    //   + -
    //   * / %
    //   -                                     (prefix)
    //   .field  [index]                       (postfix)

    /// An expression, at the lowest precedence.
    fn expression(&mut self) -> SpydResult<Expression> {
        self.nested(|parser| parser.binary_expression(Power::Or))
    }

    /// An expression whose operators all bind at least as tightly as `min`.
    ///
    /// The loop builds a chain such as `1 + 2 + 3` without recursing, so it
    /// charges every operator it wraps against the nesting budget: what is
    /// bounded is the depth of the tree, which every later stage walks
    /// recursively, and not only the depth of the parser. `and` and `or`
    /// collect their operands into one flat list instead, which keeps long
    /// chains of them, as tools generate, cheap and shallow.
    fn binary_expression(&mut self, min: Power) -> SpydResult<Expression> {
        let depth = self.depth;
        let result = self.binary_chain(min);
        self.depth = depth;
        result
    }

    fn binary_chain(&mut self, min: Power) -> SpydResult<Expression> {
        let mut left = self.prefix()?;
        let mut compared = false;
        while let Some(power) = self.infix_power()? {
            if power < min {
                break;
            }
            match power {
                Power::Or | Power::And => {
                    left = self.logic(left, power)?;
                    compared = false;
                }
                Power::Comparison => {
                    if compared {
                        return Err(self.error_at(
                            self.peek().span,
                            "comparisons do not chain; join them with `and`",
                        ));
                    }
                    self.charge()?;
                    left = self.comparison(left)?;
                    compared = true;
                }
                _ => {
                    self.charge()?;
                    left = self.arithmetic(left, power)?;
                    compared = false;
                }
            }
        }
        Ok(left)
    }

    /// Count one more level of the tree against [`MAX_NESTING`]. The caller
    /// restores the depth when its chain ends.
    fn charge(&mut self) -> SpydResult<()> {
        if self.depth >= MAX_NESTING {
            return Err(self.error_at(
                self.peek().span,
                format!("the query nests deeper than the {MAX_NESTING} levels that it may"),
            ));
        }
        self.depth += 1;
        Ok(())
    }

    /// How tightly the operator at the current token binds, if it is one.
    fn infix_power(&self) -> SpydResult<Option<Power>> {
        Ok(Some(match self.kind() {
            TokenKind::Keyword(Keyword::Or) => Power::Or,
            TokenKind::Keyword(Keyword::And) => Power::And,
            TokenKind::Equal
            | TokenKind::NotEqual
            | TokenKind::Less
            | TokenKind::LessEqual
            | TokenKind::Greater
            | TokenKind::GreaterEqual
            | TokenKind::Keyword(Keyword::In | Keyword::Between | Keyword::Like | Keyword::Is) => {
                Power::Comparison
            }
            TokenKind::Keyword(Keyword::Not)
                if matches!(
                    self.peek_at(1).kind,
                    TokenKind::Keyword(Keyword::In | Keyword::Between | Keyword::Like)
                ) =>
            {
                Power::Comparison
            }
            TokenKind::Plus | TokenKind::Minus => Power::Sum,
            TokenKind::Star | TokenKind::Slash | TokenKind::Percent => Power::Product,
            TokenKind::Assign => {
                return Err(self.error_at(self.peek().span, "`=` assigns; compare with `==`"));
            }
            _ => return Ok(None),
        }))
    }

    fn logic(&mut self, left: Expression, power: Power) -> SpydResult<Expression> {
        let or = power == Power::Or;
        self.advance();
        let right = self.binary_expression(power.tighter())?;
        let span = left.span.to(right.span);
        // Extend the list of the left operand in place, so that a chain of n
        // operands costs O(n) and not O(n²).
        let mut operands = match left.kind {
            ExpressionKind::Or(operands) if or => operands,
            ExpressionKind::And(operands) if !or => operands,
            kind => vec![Expression {
                kind,
                span: left.span,
            }],
        };
        match right.kind {
            ExpressionKind::Or(inner) if or => operands.extend(inner),
            ExpressionKind::And(inner) if !or => operands.extend(inner),
            kind => operands.push(Expression {
                kind,
                span: right.span,
            }),
        }
        let kind = if or {
            ExpressionKind::Or(operands)
        } else {
            ExpressionKind::And(operands)
        };
        Ok(Expression { kind, span })
    }

    fn arithmetic(&mut self, left: Expression, power: Power) -> SpydResult<Expression> {
        let operator = match self.advance().kind {
            TokenKind::Plus => BinaryOperator::Add,
            TokenKind::Minus => BinaryOperator::Subtract,
            TokenKind::Star => BinaryOperator::Multiply,
            TokenKind::Slash => BinaryOperator::Divide,
            _ => BinaryOperator::Remainder,
        };
        // The operand on the right binds tighter, which makes the operator
        // associate to the left.
        let right = self.binary_expression(power.tighter())?;
        let span = left.span.to(right.span);
        Ok(Expression {
            kind: ExpressionKind::Binary {
                operator,
                left: Box::new(left),
                right: Box::new(right),
            },
            span,
        })
    }

    fn comparison(&mut self, left: Expression) -> SpydResult<Expression> {
        let operator = match self.kind() {
            TokenKind::Equal => BinaryOperator::Equal,
            TokenKind::NotEqual => BinaryOperator::NotEqual,
            TokenKind::Less => BinaryOperator::Less,
            TokenKind::LessEqual => BinaryOperator::LessEqual,
            TokenKind::Greater => BinaryOperator::Greater,
            TokenKind::GreaterEqual => BinaryOperator::GreaterEqual,
            TokenKind::Keyword(Keyword::Is) => return self.is_null(left),
            _ => {
                let negated = self.eat_keyword(Keyword::Not);
                return match self.advance().kind {
                    TokenKind::Keyword(Keyword::In) => self.membership(left, negated),
                    TokenKind::Keyword(Keyword::Between) => self.between(left, negated),
                    _ => self.like(left, negated),
                };
            }
        };
        self.advance();
        let right = self.binary_expression(Power::Sum)?;
        let span = left.span.to(right.span);
        Ok(Expression {
            kind: ExpressionKind::Binary {
                operator,
                left: Box::new(left),
                right: Box::new(right),
            },
            span,
        })
    }

    fn is_null(&mut self, left: Expression) -> SpydResult<Expression> {
        self.expect_keyword(Keyword::Is)?;
        let negated = self.eat_keyword(Keyword::Not);
        let end = self.expect_keyword(Keyword::Null)?.span;
        let span = left.span.to(end);
        Ok(Expression {
            kind: ExpressionKind::IsNull {
                operand: Box::new(left),
                negated,
            },
            span,
        })
    }

    fn membership(&mut self, left: Expression, negated: bool) -> SpydResult<Expression> {
        if self.at(&TokenKind::LeftBracket) {
            let array = self.array()?;
            let span = left.span.to(array.span);
            let ExpressionKind::Array(list) = array.kind else {
                return Err(self.error_at(array.span, "expected a list"));
            };
            return Ok(Expression {
                kind: ExpressionKind::InList {
                    operand: Box::new(left),
                    list,
                    negated,
                },
                span,
            });
        }
        let set = self.binary_expression(Power::Sum)?;
        let span = left.span.to(set.span);
        Ok(Expression {
            kind: ExpressionKind::InExpression {
                operand: Box::new(left),
                set: Box::new(set),
                negated,
            },
            span,
        })
    }

    fn between(&mut self, left: Expression, negated: bool) -> SpydResult<Expression> {
        let low = self.binary_expression(Power::Sum)?;
        self.expect_keyword(Keyword::And)?;
        let high = self.binary_expression(Power::Sum)?;
        let span = left.span.to(high.span);
        Ok(Expression {
            kind: ExpressionKind::Between {
                operand: Box::new(left),
                low: Box::new(low),
                high: Box::new(high),
                negated,
            },
            span,
        })
    }

    fn like(&mut self, left: Expression, negated: bool) -> SpydResult<Expression> {
        let pattern = self.binary_expression(Power::Sum)?;
        let span = left.span.to(pattern.span);
        Ok(Expression {
            kind: ExpressionKind::Like {
                operand: Box::new(left),
                pattern: Box::new(pattern),
                negated,
            },
            span,
        })
    }

    /// A prefix operator and its operand, or a postfix expression.
    fn prefix(&mut self) -> SpydResult<Expression> {
        let (operator, power) = match self.kind() {
            TokenKind::Keyword(Keyword::Not) => (UnaryOperator::Not, Power::Not),
            TokenKind::Minus => (UnaryOperator::Negate, Power::Negate),
            _ => return self.postfix(),
        };
        let start = self.advance().span;
        let operand = self.nested(|parser| parser.binary_expression(power))?;
        let span = start.to(operand.span);
        Ok(Expression {
            kind: ExpressionKind::Unary {
                operator,
                operand: Box::new(operand),
            },
            span,
        })
    }

    fn postfix(&mut self) -> SpydResult<Expression> {
        let depth = self.depth;
        let result = self.postfix_chain();
        self.depth = depth;
        result
    }

    fn postfix_chain(&mut self) -> SpydResult<Expression> {
        let mut expression = self.primary()?;
        loop {
            if self.at(&TokenKind::Dot) {
                // Like an index, every member deepens the tree: the analyzer
                // turns a path into one level of member access per segment, and
                // a path that is not bounded becomes a tree that later stages
                // walk, clone and drop recursively.
                self.charge()?;
                self.member(&mut expression)?;
            } else if self.at(&TokenKind::LeftBracket) {
                // Like an operator chain, every index deepens the tree.
                self.charge()?;
                expression = self.index(expression)?;
            } else if self.at_word("collate")
                && matches!(self.peek_at(1).kind, TokenKind::Identifier { .. })
            {
                self.charge()?;
                expression = self.collate(expression)?;
            } else {
                return Ok(expression);
            }
        }
    }

    fn member(&mut self, expression: &mut Expression) -> SpydResult<()> {
        let dot = self.advance().span;
        let member = self.word_name("a field")?;
        if matches!(
            expression.kind,
            ExpressionKind::Parameter(_) | ExpressionKind::Index { .. }
        ) {
            let operand = std::mem::replace(
                expression,
                Expression {
                    kind: ExpressionKind::Literal(Literal::Null),
                    span: dot,
                },
            );
            expression.span = operand.span.to(member.span);
            expression.kind = ExpressionKind::Index {
                operand: Box::new(operand),
                index: Box::new(Expression {
                    kind: ExpressionKind::Literal(Literal::String(member.value)),
                    span: member.span,
                }),
            };
            return Ok(());
        }
        let ExpressionKind::Field(path) = &mut expression.kind else {
            return Err(self.error_at(dot, "only a field has members; index a value with `[...]`"));
        };
        expression.span = expression.span.to(member.span);
        path.push(member);
        Ok(())
    }

    fn index(&mut self, operand: Expression) -> SpydResult<Expression> {
        self.expect(&TokenKind::LeftBracket, "`[`")?;
        let index = self.expression()?;
        let end = self.expect(&TokenKind::RightBracket, "`]`")?.span;
        let span = operand.span.to(end);
        Ok(Expression {
            kind: ExpressionKind::Index {
                operand: Box::new(operand),
                index: Box::new(index),
            },
            span,
        })
    }

    fn collate(&mut self, operand: Expression) -> SpydResult<Expression> {
        self.expect_word("collate")?;
        let (collation, collation_span) = self.collation_value()?;
        let span = operand.span.to(collation_span);
        Ok(Expression {
            kind: ExpressionKind::Collate {
                operand: Box::new(operand),
                collation,
            },
            span,
        })
    }

    fn primary(&mut self) -> SpydResult<Expression> {
        let literal = match self.kind() {
            TokenKind::Integer(value) => Literal::Integer(*value),
            TokenKind::Number(text) => Literal::Number(text.clone()),
            TokenKind::String(text) => Literal::String(text.clone()),
            TokenKind::Duration(nanoseconds) => Literal::Duration(*nanoseconds),
            TokenKind::Keyword(Keyword::True) => Literal::Bool(true),
            TokenKind::Keyword(Keyword::False) => Literal::Bool(false),
            TokenKind::Keyword(Keyword::Null) => Literal::Null,
            TokenKind::Parameter(_) => return Ok(self.parameter()),
            TokenKind::Identifier { .. } => return self.field_or_call(),
            TokenKind::LeftParen => return self.parenthesized(),
            TokenKind::LeftBracket => return self.array(),
            TokenKind::LeftBrace => return self.object(),
            TokenKind::Keyword(Keyword::Exists) => return self.exists(),
            TokenKind::Keyword(Keyword::Case) => return self.case(),
            _ => return self.unexpected("a value, a field, or `(`"),
        };
        let span = self.advance().span;
        Ok(Expression {
            kind: ExpressionKind::Literal(literal),
            span,
        })
    }

    fn parameter(&mut self) -> Expression {
        let token = self.advance();
        let TokenKind::Parameter(parameter) = token.kind else {
            unreachable!("the caller saw a parameter");
        };
        Expression {
            kind: ExpressionKind::Parameter(parameter),
            span: token.span,
        }
    }

    fn field_or_call(&mut self) -> SpydResult<Expression> {
        let name = self.name("a name")?;
        if self.at(&TokenKind::LeftParen) {
            return self.call(name);
        }
        // `schema.function(...)`: a name followed by a member and then by the
        // parentheses of a call is a function of that schema.
        if self.at(&TokenKind::Dot)
            && matches!(self.peek_at(1).kind, TokenKind::Identifier { .. })
            && self.peek_at(2).kind == TokenKind::LeftParen
        {
            self.advance();
            let function = self.name("a function")?;
            let span = name.span.to(function.span);
            return self.call(Name::qualified(name, function.value, span));
        }
        Ok(Expression {
            span: name.span,
            kind: ExpressionKind::Field(vec![name]),
        })
    }

    fn parenthesized(&mut self) -> SpydResult<Expression> {
        let start = self.expect(&TokenKind::LeftParen, "`(`")?.span;
        // A name that a pipe follows is the source of a subquery, and so is a
        // `with` block; anything else is a parenthesized expression.
        if self.at_cte()
            || (matches!(self.kind(), TokenKind::Identifier { .. })
                && self.peek_at(1).kind == TokenKind::Pipe)
        {
            let query = self.query()?;
            self.expect(&TokenKind::RightParen, "`)`")?;
            return Ok(Expression {
                kind: ExpressionKind::Subquery(Box::new(query)),
                span: self.since(start),
            });
        }
        let mut inner = self.expression()?;
        self.expect(&TokenKind::RightParen, "`)`")?;
        inner.span = self.since(start);
        Ok(inner)
    }

    fn array(&mut self) -> SpydResult<Expression> {
        let start = self.expect(&TokenKind::LeftBracket, "`[`")?.span;
        let mut items = Vec::new();
        while !self.at(&TokenKind::RightBracket) {
            items.push(self.expression()?);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RightBracket, "`,` or `]`")?;
        Ok(Expression {
            kind: ExpressionKind::Array(items),
            span: self.since(start),
        })
    }

    fn object(&mut self) -> SpydResult<Expression> {
        let start = self.expect(&TokenKind::LeftBrace, "`{`")?.span;
        let mut entries: Vec<(Name, Expression)> = Vec::new();
        while !self.at(&TokenKind::RightBrace) {
            let field = self.name("a field")?;
            if entries
                .iter()
                .any(|(existing, _)| existing.value == field.value)
            {
                return Err(self.error_at(
                    field.span,
                    format!("the field `{}` appears twice", field.value),
                ));
            }
            self.expect(&TokenKind::Colon, "`:`")?;
            let value = self.expression()?;
            entries.push((field, value));
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RightBrace, "`,` or `}`")?;
        Ok(Expression {
            kind: ExpressionKind::Object(entries),
            span: self.since(start),
        })
    }

    fn exists(&mut self) -> SpydResult<Expression> {
        let start = self.expect_keyword(Keyword::Exists)?.span;
        self.expect(&TokenKind::LeftParen, "`(`")?;
        let query = self.query()?;
        self.expect(&TokenKind::RightParen, "`)`")?;
        Ok(Expression {
            kind: ExpressionKind::Exists(Box::new(query)),
            span: self.since(start),
        })
    }

    fn case(&mut self) -> SpydResult<Expression> {
        let start = self.expect_keyword(Keyword::Case)?.span;
        let operand = if self.at_keyword(Keyword::When) {
            None
        } else {
            Some(Box::new(self.expression()?))
        };
        let mut branches = Vec::new();
        while self.eat_keyword(Keyword::When) {
            let condition = self.expression()?;
            self.expect_keyword(Keyword::Then)?;
            branches.push((condition, self.expression()?));
        }
        if branches.is_empty() {
            return self.unexpected("`when`");
        }
        let otherwise = if self.eat_keyword(Keyword::Else) {
            Some(Box::new(self.expression()?))
        } else {
            None
        };
        self.expect_keyword(Keyword::End)?;
        Ok(Expression {
            kind: ExpressionKind::Case {
                operand,
                branches,
                otherwise,
            },
            span: self.since(start),
        })
    }

    fn call(&mut self, name: Name) -> SpydResult<Expression> {
        let start = name.span;
        if name.schema.is_none() && name.value.eq_ignore_ascii_case("cast") {
            return self.cast(start);
        }
        self.expect(&TokenKind::LeftParen, "`(`")?;
        let mut arguments = Vec::new();
        let mut distinct = false;
        let star = self.eat(&TokenKind::Star);
        if !star && !self.at(&TokenKind::RightParen) {
            distinct = self.eat_keyword(Keyword::Distinct);
            arguments = self.expression_list()?;
        }
        self.expect(&TokenKind::RightParen, "`,` or `)`")?;
        let over = self.over()?;
        Ok(Expression {
            kind: ExpressionKind::Call {
                name,
                arguments,
                distinct,
                star,
                over,
            },
            span: self.since(start),
        })
    }

    // Kept out of line, so that the frame of `call`, which nested calls
    // repeat, does not hold what only a cast or a window needs.
    #[inline(never)]
    fn cast(&mut self, start: Span) -> SpydResult<Expression> {
        self.expect(&TokenKind::LeftParen, "`(`")?;
        let operand = self.expression()?;
        self.expect_keyword(Keyword::As)?;
        let target = self.type_name()?;
        self.expect(&TokenKind::RightParen, "`)`")?;
        Ok(Expression {
            kind: ExpressionKind::Cast {
                operand: Box::new(operand),
                target,
            },
            span: self.since(start),
        })
    }

    #[inline(never)]
    fn over(&mut self) -> SpydResult<Option<WindowSpecification>> {
        if self.eat_word("over") {
            Ok(Some(self.window_specification()?))
        } else {
            Ok(None)
        }
    }

    fn window_specification(&mut self) -> SpydResult<WindowSpecification> {
        self.expect(&TokenKind::LeftParen, "`(`")?;
        let mut specification = WindowSpecification {
            partition_by: Vec::new(),
            sort_by: Vec::new(),
            frame: None,
        };
        if self.eat_word("partition") {
            self.expect_keyword(Keyword::By)?;
            specification.partition_by.push(self.expression()?);
            while self.eat(&TokenKind::Comma) {
                specification.partition_by.push(self.expression()?);
            }
        }
        if self.eat_keyword(Keyword::Sort) {
            self.expect_keyword(Keyword::By)?;
            specification.sort_by = self.sort_keys()?;
        }
        if self.at_word("rows") || self.at_word("range") {
            let unit = if self.eat_word("rows") {
                FrameUnit::Rows
            } else {
                self.advance();
                FrameUnit::Range
            };
            self.expect_keyword(Keyword::Between)?;
            let start = self.frame_bound()?;
            self.expect_keyword(Keyword::And)?;
            let end = self.frame_bound()?;
            specification.frame = Some(WindowFrame { unit, start, end });
        }
        self.expect(&TokenKind::RightParen, "`)`")?;
        Ok(specification)
    }

    fn frame_bound(&mut self) -> SpydResult<FrameBound> {
        if self.eat_word("unbounded") {
            if self.eat_word("preceding") {
                return Ok(FrameBound::UnboundedPreceding);
            }
            self.expect_word("following")?;
            return Ok(FrameBound::UnboundedFollowing);
        }
        if self.eat_word("current") {
            self.expect_word("row")?;
            return Ok(FrameBound::CurrentRow);
        }
        let offset = Box::new(self.binary_expression(Power::Sum)?);
        if self.eat_word("preceding") {
            return Ok(FrameBound::Preceding(offset));
        }
        self.expect_word("following")?;
        Ok(FrameBound::Following(offset))
    }
}

/// How tightly an operator binds, from the loosest to the tightest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Power {
    Or,
    And,
    Not,
    Comparison,
    Sum,
    Product,
    Negate,
}

impl Power {
    /// The power one step tighter than `self`.
    fn tighter(self) -> Power {
        match self {
            Power::Or => Power::And,
            Power::And => Power::Not,
            Power::Not => Power::Comparison,
            Power::Comparison => Power::Sum,
            Power::Sum => Power::Product,
            Power::Product | Power::Negate => Power::Negate,
        }
    }
}
