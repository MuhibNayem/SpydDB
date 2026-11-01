//! The parser of SonicQL.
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

use sonic_core::SonicResult;
use sonic_core::error::QueryError;

use crate::ast::*;
use crate::lexer::tokenize;
use crate::token::{Keyword, Span, Token, TokenKind};

/// Deepest nesting of expressions, pipelines, arrays, and objects.
///
/// The deepest query takes about 220 KiB of stack to parse in an optimized
/// build, well within the stack of any thread that a server runs queries on.
pub const MAX_NESTING: usize = 64;

/// Parse every statement of `source`.
pub fn parse(source: &str) -> SonicResult<Script> {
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
pub fn parse_expression(source: &str) -> SonicResult<Expression> {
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

/// Parse `source`, which has to hold exactly one statement.
pub fn parse_statement(source: &str) -> SonicResult<Statement> {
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

    fn expect(&mut self, kind: &TokenKind, what: &str) -> SonicResult<Token> {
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

    fn expect_keyword(&mut self, keyword: Keyword) -> SonicResult<Token> {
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

    fn expect_word(&mut self, word: &str) -> SonicResult<Token> {
        if self.at_word(word) {
            Ok(self.advance())
        } else {
            self.unexpected(&format!("`{word}`"))
        }
    }

    fn error_at(&self, span: Span, message: impl Into<String>) -> sonic_core::SonicError {
        let (line, column) = span.line_and_column(self.source);
        QueryError::ParseError {
            position: span.start,
            message: format!("line {line}, column {column}: {}", message.into()),
        }
        .into()
    }

    fn unexpected<T>(&self, what: &str) -> SonicResult<T> {
        let token = self.peek();
        Err(self.error_at(token.span, format!("expected {what}, found {}", token.kind)))
    }

    /// Run `parse` one level deeper, refusing to go past [`MAX_NESTING`].
    fn nested<T>(&mut self, parse: impl FnOnce(&mut Self) -> SonicResult<T>) -> SonicResult<T> {
        let depth = self.depth;
        self.charge()?;
        let result = parse(self);
        self.depth = depth;
        result
    }

    // -------------------------------------------------------------- names

    fn name(&mut self, what: &str) -> SonicResult<Name> {
        match self.kind().clone() {
            TokenKind::Identifier { name, .. } => {
                let token = self.advance();
                Ok(Name {
                    value: name,
                    span: token.span,
                })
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

    /// A name where any word, reserved or not, is accepted, such as a
    /// privilege or an audited action.
    fn word_name(&mut self, what: &str) -> SonicResult<Name> {
        match self.kind().clone() {
            TokenKind::Identifier { name, .. } => {
                let token = self.advance();
                Ok(Name {
                    value: name,
                    span: token.span,
                })
            }
            TokenKind::Keyword(keyword) => {
                let token = self.advance();
                Ok(Name {
                    value: keyword.as_str().to_owned(),
                    span: token.span,
                })
            }
            _ => self.unexpected(what),
        }
    }

    fn name_list(&mut self, what: &str) -> SonicResult<Vec<Name>> {
        let mut names = vec![self.name(what)?];
        while self.eat(&TokenKind::Comma) {
            names.push(self.name(what)?);
        }
        Ok(names)
    }

    fn word_list(&mut self, what: &str) -> SonicResult<Vec<Name>> {
        let mut names = vec![self.word_name_or_star(what)?];
        while self.eat(&TokenKind::Comma) {
            names.push(self.word_name_or_star(what)?);
        }
        Ok(names)
    }

    fn word_name_or_star(&mut self, what: &str) -> SonicResult<Name> {
        if self.at(&TokenKind::Star) {
            let token = self.advance();
            return Ok(Name {
                value: "*".to_owned(),
                span: token.span,
            });
        }
        self.word_name(what)
    }

    fn parenthesized_names(&mut self, what: &str) -> SonicResult<Vec<Name>> {
        self.expect(&TokenKind::LeftParen, "`(`")?;
        let names = self.name_list(what)?;
        self.expect(&TokenKind::RightParen, "`)`")?;
        Ok(names)
    }

    // --------------------------------------------------------- statements

    fn script(&mut self) -> SonicResult<Script> {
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

    fn statement(&mut self) -> SonicResult<Statement> {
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
            _ if self.at_word("drop") && self.ddl_follows() => self.drop()?,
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
                    name: self.name("a collection")?,
                }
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
        matches!(
            self.peek_at(1).kind,
            TokenKind::Keyword(Keyword::Collection | Keyword::Index)
        )
    }

    fn create(&mut self) -> SonicResult<StatementKind> {
        self.expect_keyword(Keyword::Create)?;
        match self.kind() {
            TokenKind::Keyword(Keyword::Collection) => {
                self.advance();
                Ok(StatementKind::CreateCollection(
                    self.collection_definition()?,
                ))
            }
            TokenKind::Keyword(Keyword::Index) => {
                self.advance();
                self.create_index(false)
            }
            TokenKind::Keyword(Keyword::Policy) => {
                self.advance();
                Ok(StatementKind::CreateRulePolicy(self.rule_policy()?))
            }
            _ if self.at_word("unique")
                && self.peek_at(1).kind == TokenKind::Keyword(Keyword::Index) =>
            {
                self.advance();
                self.advance();
                self.create_index(true)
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
                "`collection`, `index`, `unique index`, `continuous agg`, `role`, or `policy`",
            ),
        }
    }

    fn drop(&mut self) -> SonicResult<StatementKind> {
        self.expect_word("drop")?;
        if self.eat_keyword(Keyword::Collection) {
            let if_exists = self.if_exists()?;
            Ok(StatementKind::DropCollection {
                name: self.name("a collection")?,
                if_exists,
            })
        } else {
            self.expect_keyword(Keyword::Index)?;
            let if_exists = self.if_exists()?;
            let name = self.name("an index")?;
            self.expect_keyword(Keyword::On)?;
            Ok(StatementKind::DropIndex {
                name,
                collection: self.name("a collection")?,
                if_exists,
            })
        }
    }

    fn if_exists(&mut self) -> SonicResult<bool> {
        if self.at_word("if") && self.peek_at(1).kind == TokenKind::Keyword(Keyword::Exists) {
            self.advance();
            self.advance();
            return Ok(true);
        }
        Ok(false)
    }

    fn if_not_exists(&mut self) -> SonicResult<bool> {
        if self.at_word("if") && self.peek_at(1).kind == TokenKind::Keyword(Keyword::Not) {
            self.advance();
            self.advance();
            self.expect_keyword(Keyword::Exists)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn create_index(&mut self, unique: bool) -> SonicResult<StatementKind> {
        let start = self.peek().span;
        let name = self.name("the name of the index")?;
        self.expect_keyword(Keyword::On)?;
        let collection = self.name("a collection")?;
        let fields = self.parenthesized_names("a field")?;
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
                using,
                unique,
                span: self.since(start),
            },
        })
    }

    // ------------------------------------------------- collection schemas

    fn collection_definition(&mut self) -> SonicResult<CollectionDefinition> {
        let if_not_exists = self.if_not_exists()?;
        let name = self.name("the name of the collection")?;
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

    fn collection_item(&mut self) -> SonicResult<CollectionItem> {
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
        if self.item_word("retention") {
            self.advance();
            return Ok(CollectionItem::Retention(self.expression()?));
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

    fn inline_index(&mut self, unique: bool, start: Span) -> SonicResult<IndexDefinition> {
        let name = self.name("the name of the index")?;
        self.expect_keyword(Keyword::On)?;
        let fields = if self.at(&TokenKind::LeftParen) {
            self.parenthesized_names("a field")?
        } else {
            vec![self.name("a field")?]
        };
        let using = if self.eat_word("using") {
            Some(self.name("an index kind")?)
        } else {
            None
        };
        Ok(IndexDefinition {
            name,
            fields,
            using,
            unique,
            span: self.since(start),
        })
    }

    fn field_definition(&mut self) -> SonicResult<FieldDefinition> {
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
            } else if self.eat_word("default") {
                constraints.push(FieldConstraint::Default(self.expression()?));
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

    fn type_name(&mut self) -> SonicResult<TypeName> {
        let start = self.peek().span;
        let name = self.name("a type")?;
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
        Ok(TypeName {
            name,
            arguments,
            span: self.since(start),
        })
    }

    fn alter_collection(&mut self) -> SonicResult<AlterCollection> {
        let name = self.name("a collection")?;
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
                } else {
                    CollectionChange::AddField(self.field_definition()?)
                }
            } else if self.eat_word("drop") {
                if self.eat_keyword(Keyword::Index) {
                    CollectionChange::DropIndex(self.name("an index")?)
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

    fn continuous_aggregate(&mut self) -> SonicResult<ContinuousAggregate> {
        let name = self.name("the name of the aggregate")?;
        self.expect_word("from")?;
        let source = self.name("a collection")?;
        self.expect(&TokenKind::LeftBrace, "`{`")?;
        let mut operations = Vec::new();
        while self.eat(&TokenKind::Pipe) {
            operations.push(self.operation()?);
        }
        self.expect(&TokenKind::RightBrace, "`|` or `}`")?;
        Ok(ContinuousAggregate {
            name,
            source,
            operations,
        })
    }

    // ------------------------------------------------------- security DDL

    fn eat_separator(&mut self) {
        while self.eat(&TokenKind::Comma) || self.eat(&TokenKind::Semicolon) {}
    }

    fn role(&mut self) -> SonicResult<RoleDefinition> {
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
            let privileges = self.word_list("a privilege")?;
            self.expect_keyword(Keyword::On)?;
            let object_kind = self.word_name("the kind of the objects")?;
            self.expect(&TokenKind::LeftParen, "`(`")?;
            let objects = self.word_list("an object")?;
            self.expect(&TokenKind::RightParen, "`)`")?;
            rules.push(PrivilegeRule {
                grant,
                privileges,
                object_kind,
                objects,
                span: self.since(start),
            });
        }
        self.expect(&TokenKind::RightBrace, "`}`")?;
        Ok(RoleDefinition { name, rules })
    }

    fn rule_policy(&mut self) -> SonicResult<RulePolicy> {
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
        Ok(RulePolicy { name, rules, log })
    }

    /// Whether the current word is `word` followed by a colon.
    fn item_word_with_colon(&self, word: &str) -> bool {
        self.at_word(word) && self.peek_at(1).kind == TokenKind::Colon
    }

    fn collection_policy(&mut self) -> SonicResult<CollectionPolicy> {
        self.expect_keyword(Keyword::Policy)?;
        let name = self.name("the name of the policy")?;
        self.expect_keyword(Keyword::On)?;
        let collection = self.name("a collection")?;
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
        })
    }

    fn audit(&mut self) -> SonicResult<AuditDefinition> {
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

    fn query(&mut self) -> SonicResult<Query> {
        self.nested(|parser| {
            let start = parser.peek().span;
            let source = parser.source_of_query()?;
            let mut operations = Vec::new();
            while parser.eat(&TokenKind::Pipe) {
                operations.push(parser.operation()?);
            }
            Ok(Query {
                source,
                operations,
                span: parser.since(start),
            })
        })
    }

    fn source_of_query(&mut self) -> SonicResult<Source> {
        if self.eat(&TokenKind::LeftParen) {
            let query = self.query()?;
            self.expect(&TokenKind::RightParen, "`)`")?;
            return Ok(Source::Subquery(Box::new(query)));
        }
        if self.at_word("system") {
            let token = self.advance();
            return Ok(Source::System(token.span));
        }
        Ok(Source::Collection(self.name("a collection")?))
    }

    fn projection_list(&mut self, require_alias: bool) -> SonicResult<Vec<Projection>> {
        let mut projections = vec![self.projection(require_alias)?];
        while self.eat(&TokenKind::Comma) {
            projections.push(self.projection(require_alias)?);
        }
        Ok(projections)
    }

    fn projection(&mut self, require_alias: bool) -> SonicResult<Projection> {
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

    fn sort_keys(&mut self) -> SonicResult<Vec<SortKey>> {
        let mut keys = vec![self.sort_key()?];
        while self.eat(&TokenKind::Comma) {
            keys.push(self.sort_key()?);
        }
        Ok(keys)
    }

    fn sort_key(&mut self) -> SonicResult<SortKey> {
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

    fn rows(&mut self) -> SonicResult<Vec<Expression>> {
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
    fn row(&mut self) -> SonicResult<Expression> {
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

    fn operation(&mut self) -> SonicResult<Operation> {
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

    fn keyword_operation(&mut self, keyword: Keyword) -> SonicResult<OperationKind> {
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
                OperationKind::Group(self.projection_list(false)?)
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
                OperationKind::Insert(self.rows()?)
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

    fn word_operation(&mut self, word: &str) -> SonicResult<OperationKind> {
        let kind = match word {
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

    fn expression_list(&mut self) -> SonicResult<Vec<Expression>> {
        let mut expressions = vec![self.expression()?];
        while self.eat(&TokenKind::Comma) {
            expressions.push(self.expression()?);
        }
        Ok(expressions)
    }

    /// Hints such as `index(idx_age)` or `no_cache`. A hint is a word, which
    /// may be reserved, and its arguments.
    fn hints(&mut self) -> SonicResult<OperationKind> {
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

    fn distinct(&mut self) -> SonicResult<OperationKind> {
        self.expect_keyword(Keyword::Distinct)?;
        let expressions = if self.at_operation_end() {
            Vec::new()
        } else {
            self.expression_list()?
        };
        Ok(OperationKind::Distinct(expressions))
    }

    fn get(&mut self) -> SonicResult<OperationKind> {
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

    fn aggregate(&mut self) -> SonicResult<OperationKind> {
        self.expect_keyword(Keyword::Agg)?;
        let aggregates = self.projection_list(false)?;
        let by = if self.eat_keyword(Keyword::By) {
            self.projection_list(false)?
        } else {
            Vec::new()
        };
        Ok(OperationKind::Aggregate { aggregates, by })
    }

    fn upsert(&mut self) -> SonicResult<OperationKind> {
        self.expect_keyword(Keyword::Upsert)?;
        self.expect_keyword(Keyword::On)?;
        let on = self.name_list("a key field")?;
        let rows = self.rows()?;
        Ok(OperationKind::Upsert { on, rows })
    }

    fn set(&mut self) -> SonicResult<OperationKind> {
        self.expect_keyword(Keyword::Set)?;
        let object = self.object()?;
        let ExpressionKind::Object(entries) = object.kind else {
            return Err(self.error_at(object.span, "expected `{ field: value, ... }`"));
        };
        if entries.is_empty() {
            return Err(self.error_at(object.span, "the update sets no field"));
        }
        Ok(OperationKind::Set(
            entries
                .into_iter()
                .map(|(field, value)| Assignment { field, value })
                .collect(),
        ))
    }

    fn rename(&mut self) -> SonicResult<OperationKind> {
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

    fn set_operation(&mut self, word: &str) -> SonicResult<OperationKind> {
        self.advance();
        let operator = match word {
            "union" if self.eat_word("all") => SetOperator::UnionAll,
            "union" => SetOperator::Union,
            "intersect" => SetOperator::Intersect,
            _ => SetOperator::Except,
        };
        let source = self.source_of_query()?;
        Ok(OperationKind::SetOperation { operator, source })
    }

    fn stats(&mut self) -> SonicResult<OperationKind> {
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

    fn join(&mut self, kind: JoinKind) -> SonicResult<OperationKind> {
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

    fn consistency_level(&mut self) -> SonicResult<ConsistencyLevel> {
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
    fn expression(&mut self) -> SonicResult<Expression> {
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
    fn binary_expression(&mut self, min: Power) -> SonicResult<Expression> {
        let depth = self.depth;
        let result = self.binary_chain(min);
        self.depth = depth;
        result
    }

    fn binary_chain(&mut self, min: Power) -> SonicResult<Expression> {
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
    fn charge(&mut self) -> SonicResult<()> {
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
    fn infix_power(&self) -> SonicResult<Option<Power>> {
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

    fn logic(&mut self, left: Expression, power: Power) -> SonicResult<Expression> {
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

    fn arithmetic(&mut self, left: Expression, power: Power) -> SonicResult<Expression> {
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

    fn comparison(&mut self, left: Expression) -> SonicResult<Expression> {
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

    fn is_null(&mut self, left: Expression) -> SonicResult<Expression> {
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

    fn membership(&mut self, left: Expression, negated: bool) -> SonicResult<Expression> {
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

    fn between(&mut self, left: Expression, negated: bool) -> SonicResult<Expression> {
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

    fn like(&mut self, left: Expression, negated: bool) -> SonicResult<Expression> {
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
    fn prefix(&mut self) -> SonicResult<Expression> {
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

    fn postfix(&mut self) -> SonicResult<Expression> {
        let depth = self.depth;
        let result = self.postfix_chain();
        self.depth = depth;
        result
    }

    fn postfix_chain(&mut self) -> SonicResult<Expression> {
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
            } else {
                return Ok(expression);
            }
        }
    }

    fn member(&mut self, expression: &mut Expression) -> SonicResult<()> {
        let dot = self.advance().span;
        let member = self.word_name("a field")?;
        let ExpressionKind::Field(path) = &mut expression.kind else {
            return Err(self.error_at(dot, "only a field has members; index a value with `[...]`"));
        };
        expression.span = expression.span.to(member.span);
        path.push(member);
        Ok(())
    }

    fn index(&mut self, operand: Expression) -> SonicResult<Expression> {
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

    fn primary(&mut self) -> SonicResult<Expression> {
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

    fn field_or_call(&mut self) -> SonicResult<Expression> {
        let name = self.name("a name")?;
        if self.at(&TokenKind::LeftParen) {
            return self.call(name);
        }
        Ok(Expression {
            span: name.span,
            kind: ExpressionKind::Field(vec![name]),
        })
    }

    fn parenthesized(&mut self) -> SonicResult<Expression> {
        let start = self.expect(&TokenKind::LeftParen, "`(`")?.span;
        // A name that a pipe follows is the source of a subquery; anything
        // else is a parenthesized expression.
        if matches!(self.kind(), TokenKind::Identifier { .. })
            && self.peek_at(1).kind == TokenKind::Pipe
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

    fn array(&mut self) -> SonicResult<Expression> {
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

    fn object(&mut self) -> SonicResult<Expression> {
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

    fn exists(&mut self) -> SonicResult<Expression> {
        let start = self.expect_keyword(Keyword::Exists)?.span;
        self.expect(&TokenKind::LeftParen, "`(`")?;
        let query = self.query()?;
        self.expect(&TokenKind::RightParen, "`)`")?;
        Ok(Expression {
            kind: ExpressionKind::Exists(Box::new(query)),
            span: self.since(start),
        })
    }

    fn case(&mut self) -> SonicResult<Expression> {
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

    fn call(&mut self, name: Name) -> SonicResult<Expression> {
        let start = name.span;
        if name.value.eq_ignore_ascii_case("cast") {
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
    fn cast(&mut self, start: Span) -> SonicResult<Expression> {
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
    fn over(&mut self) -> SonicResult<Option<WindowSpecification>> {
        if self.eat_word("over") {
            Ok(Some(self.window_specification()?))
        } else {
            Ok(None)
        }
    }

    fn window_specification(&mut self) -> SonicResult<WindowSpecification> {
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

    fn frame_bound(&mut self) -> SonicResult<FrameBound> {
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
