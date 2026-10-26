//! The tokens of SonicQL.

use std::fmt;

/// A range of bytes of the query text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Span {
    /// Offset of the first byte.
    pub start: usize,
    /// Offset one past the last byte.
    pub end: usize,
}

impl Span {
    /// The span from `start` to `end`.
    pub fn new(start: usize, end: usize) -> Self {
        Self { start, end }
    }

    /// The span that covers both `self` and `other`.
    pub fn to(self, other: Span) -> Span {
        Span::new(self.start.min(other.start), self.end.max(other.end))
    }

    /// The line and the column, both counted from one, of the start of the
    /// span in `source`. Columns count characters, not bytes.
    pub fn line_and_column(self, source: &str) -> (usize, usize) {
        let start = self.start.min(source.len());
        let before = source.get(..start).unwrap_or(source);
        let line = before.matches('\n').count() + 1;
        let column = before
            .rsplit('\n')
            .next()
            .map_or(0, |last| last.chars().count())
            + 1;
        (line, column)
    }
}

/// The reserved words of SonicQL.
///
/// A reserved word cannot name a collection or a field unless it is quoted
/// with backticks. Words that only have a meaning in one statement, such as
/// `retention` in an audit definition, are not reserved: the parser
/// recognises them where they belong, and they stay available as names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Keyword {
    Agg,
    And,
    As,
    Audit,
    Between,
    By,
    Case,
    Collection,
    Consistency,
    Create,
    CrossJoin,
    Delete,
    Distinct,
    Else,
    End,
    Exists,
    Explain,
    False,
    Get,
    Group,
    In,
    Index,
    Insert,
    Is,
    Join,
    LeftJoin,
    Like,
    Not,
    Null,
    On,
    Or,
    Pick,
    Policy,
    Set,
    Skip,
    Sort,
    Take,
    Then,
    True,
    Upsert,
    When,
    Where,
    Window,
}

impl Keyword {
    /// The keyword that `word` spells, ignoring the case of its letters.
    pub fn from_word(word: &str) -> Option<Keyword> {
        if word.len() > 11 {
            return None;
        }
        let lower = word.to_ascii_lowercase();
        Some(match lower.as_str() {
            "agg" => Keyword::Agg,
            "and" => Keyword::And,
            "as" => Keyword::As,
            "audit" => Keyword::Audit,
            "between" => Keyword::Between,
            "by" => Keyword::By,
            "case" => Keyword::Case,
            "collection" => Keyword::Collection,
            "consistency" => Keyword::Consistency,
            "create" => Keyword::Create,
            "cross_join" => Keyword::CrossJoin,
            "delete" => Keyword::Delete,
            "distinct" => Keyword::Distinct,
            "else" => Keyword::Else,
            "end" => Keyword::End,
            "exists" => Keyword::Exists,
            "explain" => Keyword::Explain,
            "false" => Keyword::False,
            "get" => Keyword::Get,
            "group" => Keyword::Group,
            "in" => Keyword::In,
            "index" => Keyword::Index,
            "insert" => Keyword::Insert,
            "is" => Keyword::Is,
            "join" => Keyword::Join,
            "left_join" => Keyword::LeftJoin,
            "like" => Keyword::Like,
            "not" => Keyword::Not,
            "null" => Keyword::Null,
            "on" => Keyword::On,
            "or" => Keyword::Or,
            "pick" => Keyword::Pick,
            "policy" => Keyword::Policy,
            "set" => Keyword::Set,
            "skip" => Keyword::Skip,
            "sort" => Keyword::Sort,
            "take" => Keyword::Take,
            "then" => Keyword::Then,
            "true" => Keyword::True,
            "upsert" => Keyword::Upsert,
            "when" => Keyword::When,
            "where" => Keyword::Where,
            "window" => Keyword::Window,
            _ => return None,
        })
    }

    /// The word that spells the keyword.
    pub fn as_str(self) -> &'static str {
        match self {
            Keyword::Agg => "agg",
            Keyword::And => "and",
            Keyword::As => "as",
            Keyword::Audit => "audit",
            Keyword::Between => "between",
            Keyword::By => "by",
            Keyword::Case => "case",
            Keyword::Collection => "collection",
            Keyword::Consistency => "consistency",
            Keyword::Create => "create",
            Keyword::CrossJoin => "cross_join",
            Keyword::Delete => "delete",
            Keyword::Distinct => "distinct",
            Keyword::Else => "else",
            Keyword::End => "end",
            Keyword::Exists => "exists",
            Keyword::Explain => "explain",
            Keyword::False => "false",
            Keyword::Get => "get",
            Keyword::Group => "group",
            Keyword::In => "in",
            Keyword::Index => "index",
            Keyword::Insert => "insert",
            Keyword::Is => "is",
            Keyword::Join => "join",
            Keyword::LeftJoin => "left_join",
            Keyword::Like => "like",
            Keyword::Not => "not",
            Keyword::Null => "null",
            Keyword::On => "on",
            Keyword::Or => "or",
            Keyword::Pick => "pick",
            Keyword::Policy => "policy",
            Keyword::Set => "set",
            Keyword::Skip => "skip",
            Keyword::Sort => "sort",
            Keyword::Take => "take",
            Keyword::Then => "then",
            Keyword::True => "true",
            Keyword::Upsert => "upsert",
            Keyword::When => "when",
            Keyword::Where => "where",
            Keyword::Window => "window",
        }
    }
}

/// The unit of a duration literal such as `7d`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DurationUnit {
    Nanoseconds,
    Microseconds,
    Milliseconds,
    Seconds,
    Minutes,
    Hours,
    Days,
    Weeks,
}

impl DurationUnit {
    /// The unit that `suffix` spells.
    pub fn from_suffix(suffix: &str) -> Option<DurationUnit> {
        Some(match suffix {
            "ns" => DurationUnit::Nanoseconds,
            "us" => DurationUnit::Microseconds,
            "ms" => DurationUnit::Milliseconds,
            "s" => DurationUnit::Seconds,
            "m" => DurationUnit::Minutes,
            "h" => DurationUnit::Hours,
            "d" => DurationUnit::Days,
            "w" => DurationUnit::Weeks,
            _ => return None,
        })
    }

    /// Number of nanoseconds in one unit.
    pub fn nanoseconds(self) -> u64 {
        match self {
            DurationUnit::Nanoseconds => 1,
            DurationUnit::Microseconds => 1_000,
            DurationUnit::Milliseconds => 1_000_000,
            DurationUnit::Seconds => 1_000_000_000,
            DurationUnit::Minutes => 60 * 1_000_000_000,
            DurationUnit::Hours => 3_600 * 1_000_000_000,
            DurationUnit::Days => 86_400 * 1_000_000_000,
            DurationUnit::Weeks => 7 * 86_400 * 1_000_000_000,
        }
    }
}

/// The name of a bound parameter.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Parameter {
    /// `$1`, `$2`, ... counted from one.
    Positional(u32),
    /// `$name`.
    Named(String),
}

/// What a token is.
#[derive(Debug, Clone, PartialEq)]
pub enum TokenKind {
    /// A name. `quoted` is set for a name written in backticks, which is never
    /// taken for a keyword.
    Identifier {
        name: String,
        quoted: bool,
    },

    /// A reserved word.
    Keyword(Keyword),

    /// An integer literal.
    Integer(u64),

    /// A number with a fraction or an exponent, kept as written so that it
    /// can become an exact decimal. The text holds no separators.
    Number(String),

    /// A string literal, with its escapes resolved.
    String(String),

    /// A duration literal, in nanoseconds.
    Duration(u64),

    /// A bound parameter, `$name` or `$1`. A value that a client binds to a
    /// parameter never becomes query text, so it cannot change the query.
    Parameter(Parameter),

    Pipe,
    Comma,
    Dot,
    Colon,
    Semicolon,
    LeftParen,
    RightParen,
    LeftBracket,
    RightBracket,
    LeftBrace,
    RightBrace,
    /// `==`
    Equal,
    /// `!=`
    NotEqual,
    /// `<`
    Less,
    /// `<=`
    LessEqual,
    /// `>`
    Greater,
    /// `>=`
    GreaterEqual,
    /// `=`
    Assign,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,

    /// The end of the query.
    End,
}

impl fmt::Display for TokenKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TokenKind::Identifier { name, quoted: true } => write!(f, "`{name}`"),
            TokenKind::Identifier {
                name,
                quoted: false,
            } => write!(f, "{name}"),
            TokenKind::Keyword(keyword) => write!(f, "{}", keyword.as_str()),
            TokenKind::Integer(value) => write!(f, "{value}"),
            TokenKind::Number(text) => write!(f, "{text}"),
            TokenKind::String(_) => write!(f, "a string"),
            TokenKind::Duration(_) => write!(f, "a duration"),
            TokenKind::Parameter(Parameter::Named(name)) => write!(f, "${name}"),
            TokenKind::Parameter(Parameter::Positional(index)) => write!(f, "${index}"),
            TokenKind::Pipe => write!(f, "|"),
            TokenKind::Comma => write!(f, ","),
            TokenKind::Dot => write!(f, "."),
            TokenKind::Colon => write!(f, ":"),
            TokenKind::Semicolon => write!(f, ";"),
            TokenKind::LeftParen => write!(f, "("),
            TokenKind::RightParen => write!(f, ")"),
            TokenKind::LeftBracket => write!(f, "["),
            TokenKind::RightBracket => write!(f, "]"),
            TokenKind::LeftBrace => write!(f, "{{"),
            TokenKind::RightBrace => write!(f, "}}"),
            TokenKind::Equal => write!(f, "=="),
            TokenKind::NotEqual => write!(f, "!="),
            TokenKind::Less => write!(f, "<"),
            TokenKind::LessEqual => write!(f, "<="),
            TokenKind::Greater => write!(f, ">"),
            TokenKind::GreaterEqual => write!(f, ">="),
            TokenKind::Assign => write!(f, "="),
            TokenKind::Plus => write!(f, "+"),
            TokenKind::Minus => write!(f, "-"),
            TokenKind::Star => write!(f, "*"),
            TokenKind::Slash => write!(f, "/"),
            TokenKind::Percent => write!(f, "%"),
            TokenKind::End => write!(f, "the end of the query"),
        }
    }
}

/// A token and where it stands in the query.
#[derive(Debug, Clone, PartialEq)]
pub struct Token {
    pub kind: TokenKind,
    pub span: Span,
}
