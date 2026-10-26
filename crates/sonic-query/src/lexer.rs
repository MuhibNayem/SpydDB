//! The lexer of SonicQL.
//!
//! The lexer turns the text of a query into tokens. It is the first code that
//! sees text from a client, so it treats every byte as hostile: it never
//! panics, it bounds the size of the text and the number of tokens, and every
//! error names the place in the text where it was found.

use sonic_core::SonicResult;
use sonic_core::error::QueryError;

use crate::token::{DurationUnit, Keyword, Parameter, Span, Token, TokenKind};

/// Largest query text that the lexer accepts, in bytes.
pub const MAX_QUERY_BYTES: usize = 1 << 20;

/// Largest number of tokens that a query may consist of.
pub const MAX_TOKENS: usize = 100_000;

/// Largest identifier, in bytes.
pub const MAX_IDENTIFIER_BYTES: usize = 255;

/// Turn `source` into its tokens, ending with [`TokenKind::End`].
pub fn tokenize(source: &str) -> SonicResult<Vec<Token>> {
    if source.len() > MAX_QUERY_BYTES {
        return Err(error(
            source,
            0,
            format!(
                "the query holds {} bytes, more than the {MAX_QUERY_BYTES} that a query may hold",
                source.len()
            ),
        ));
    }

    let mut lexer = Lexer {
        source,
        bytes: source.as_bytes(),
        position: 0,
    };
    let mut tokens = Vec::new();

    loop {
        let token = lexer.next_token()?;
        let end = token.kind == TokenKind::End;
        tokens.push(token);
        if end {
            return Ok(tokens);
        }
        if tokens.len() > MAX_TOKENS {
            return Err(error(
                source,
                lexer.position,
                format!("the query consists of more than {MAX_TOKENS} tokens"),
            ));
        }
    }
}

/// A lexer error at `position`, with its line and column in the message.
fn error(source: &str, position: usize, message: String) -> sonic_core::SonicError {
    let (line, column) = Span::new(position, position).line_and_column(source);
    QueryError::LexerError {
        position,
        message: format!("line {line}, column {column}: {message}"),
    }
    .into()
}

struct Lexer<'a> {
    source: &'a str,
    bytes: &'a [u8],
    position: usize,
}

impl Lexer<'_> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.position).copied()
    }

    fn peek_at(&self, offset: usize) -> Option<u8> {
        self.bytes.get(self.position + offset).copied()
    }

    fn fail<T>(&self, position: usize, message: impl Into<String>) -> SonicResult<T> {
        Err(error(self.source, position, message.into()))
    }

    /// Skip white space and comments.
    fn skip_trivia(&mut self) -> SonicResult<()> {
        loop {
            match (self.peek(), self.peek_at(1)) {
                (Some(byte), _) if byte.is_ascii_whitespace() => self.position += 1,
                (Some(b'-'), Some(b'-')) => {
                    while let Some(byte) = self.peek() {
                        if byte == b'\n' {
                            break;
                        }
                        self.position += 1;
                    }
                }
                (Some(b'/'), Some(b'*')) => {
                    let start = self.position;
                    self.position += 2;
                    loop {
                        match (self.peek(), self.peek_at(1)) {
                            (Some(b'*'), Some(b'/')) => {
                                self.position += 2;
                                break;
                            }
                            (Some(_), _) => self.position += 1,
                            (None, _) => return self.fail(start, "the comment is never closed"),
                        }
                    }
                }
                _ => return Ok(()),
            }
        }
    }

    fn next_token(&mut self) -> SonicResult<Token> {
        self.skip_trivia()?;
        let start = self.position;

        let Some(byte) = self.peek() else {
            return Ok(Token {
                kind: TokenKind::End,
                span: Span::new(start, start),
            });
        };

        let kind = match byte {
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => self.word(start)?,
            b'`' => self.quoted_identifier(start)?,
            b'0'..=b'9' => self.number(start)?,
            b'"' => self.string(start)?,
            b'$' => self.parameter(start)?,
            _ => self.symbol(start)?,
        };

        Ok(Token {
            kind,
            span: Span::new(start, self.position),
        })
    }

    fn word(&mut self, start: usize) -> SonicResult<TokenKind> {
        while let Some(byte) = self.peek() {
            if byte.is_ascii_alphanumeric() || byte == b'_' {
                self.position += 1;
            } else {
                break;
            }
        }
        let word = &self.source[start..self.position];
        if word.len() > MAX_IDENTIFIER_BYTES {
            return self.fail(
                start,
                format!("the name is {} bytes long, more than the {MAX_IDENTIFIER_BYTES} that a name may be", word.len()),
            );
        }
        Ok(match Keyword::from_word(word) {
            Some(keyword) => TokenKind::Keyword(keyword),
            None => TokenKind::Identifier {
                name: word.to_owned(),
                quoted: false,
            },
        })
    }

    /// A name in backticks. A backtick inside the name is written twice.
    fn quoted_identifier(&mut self, start: usize) -> SonicResult<TokenKind> {
        self.position += 1;
        let mut name = String::new();
        loop {
            match self.peek() {
                Some(b'`') if self.peek_at(1) == Some(b'`') => {
                    name.push('`');
                    self.position += 2;
                }
                Some(b'`') => {
                    self.position += 1;
                    break;
                }
                Some(b'\n') | None => return self.fail(start, "the quoted name is never closed"),
                Some(_) => {
                    let character = self.next_char(start)?;
                    if character.is_control() {
                        return self.fail(
                            self.position,
                            "a quoted name cannot hold a control character",
                        );
                    }
                    name.push(character);
                }
            }
        }
        if name.is_empty() {
            return self.fail(start, "a quoted name cannot be empty");
        }
        if name.len() > MAX_IDENTIFIER_BYTES {
            return self.fail(
                start,
                format!("the name is {} bytes long, more than the {MAX_IDENTIFIER_BYTES} that a name may be", name.len()),
            );
        }
        Ok(TokenKind::Identifier { name, quoted: true })
    }

    /// The character at the position, which advances past it.
    fn next_char(&mut self, start: usize) -> SonicResult<char> {
        match self.source[self.position..].chars().next() {
            Some(character) => {
                self.position += character.len_utf8();
                Ok(character)
            }
            None => self.fail(start, "the text ends inside a token"),
        }
    }

    /// Digits, with single underscores between them for readability.
    fn digits(&mut self, start: usize, radix: u32) -> SonicResult<String> {
        let mut digits = String::new();
        let mut last_was_separator = false;
        while let Some(byte) = self.peek() {
            if (byte as char).is_digit(radix) {
                digits.push(byte as char);
                last_was_separator = false;
                self.position += 1;
            } else if byte == b'_' && !digits.is_empty() && !last_was_separator {
                last_was_separator = true;
                self.position += 1;
            } else {
                break;
            }
        }
        if last_was_separator {
            return self.fail(start, "a number cannot end with a separator");
        }
        Ok(digits)
    }

    fn number(&mut self, start: usize) -> SonicResult<TokenKind> {
        if self.peek() == Some(b'0') && matches!(self.peek_at(1), Some(b'x' | b'X')) {
            self.position += 2;
            let digits = self.digits(start, 16)?;
            if digits.is_empty() {
                return self.fail(start, "a hexadecimal number needs at least one digit");
            }
            let value = u64::from_str_radix(&digits, 16)
                .or_else(|_| self.fail(start, "the number does not fit into 64 bits"))?;
            self.reject_suffix(start)?;
            return Ok(TokenKind::Integer(value));
        }

        let whole = self.digits(start, 10)?;
        let mut text = whole.clone();
        let mut exact_integer = true;

        if self.peek() == Some(b'.') && self.peek_at(1).is_some_and(|byte| byte.is_ascii_digit()) {
            self.position += 1;
            let fraction = self.digits(start, 10)?;
            text.push('.');
            text.push_str(&fraction);
            exact_integer = false;
        }

        if matches!(self.peek(), Some(b'e' | b'E'))
            && (self.peek_at(1).is_some_and(|byte| byte.is_ascii_digit())
                || (matches!(self.peek_at(1), Some(b'+' | b'-'))
                    && self.peek_at(2).is_some_and(|byte| byte.is_ascii_digit())))
        {
            self.position += 1;
            text.push('e');
            if let Some(sign @ (b'+' | b'-')) = self.peek() {
                text.push(sign as char);
                self.position += 1;
            }
            let exponent = self.digits(start, 10)?;
            text.push_str(&exponent);
            exact_integer = false;
        }

        if !exact_integer {
            self.reject_suffix(start)?;
            return Ok(TokenKind::Number(text));
        }

        let value: u64 = whole
            .parse()
            .or_else(|_| self.fail(start, "the number does not fit into 64 bits"))?;

        // A unit directly behind an integer makes it a duration.
        let suffix_start = self.position;
        while self.peek().is_some_and(|byte| byte.is_ascii_alphabetic()) {
            self.position += 1;
        }
        if self.position == suffix_start {
            self.reject_suffix(start)?;
            return Ok(TokenKind::Integer(value));
        }
        let suffix = &self.source[suffix_start..self.position];
        let Some(unit) = DurationUnit::from_suffix(suffix) else {
            return self.fail(
                suffix_start,
                format!("`{suffix}` is not a unit of time; use ns, us, ms, s, m, h, d, or w"),
            );
        };
        self.reject_suffix(start)?;
        let nanoseconds = value.checked_mul(unit.nanoseconds()).map_or_else(
            || {
                self.fail(
                    start,
                    "the duration does not fit into 64 bits of nanoseconds",
                )
            },
            Ok,
        )?;
        Ok(TokenKind::Duration(nanoseconds))
    }

    /// Refuse a name that is glued to the end of a number, such as `12ab`.
    fn reject_suffix(&self, start: usize) -> SonicResult<()> {
        if self
            .peek()
            .is_some_and(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return self.fail(start, "a number cannot be followed directly by a name");
        }
        Ok(())
    }

    fn string(&mut self, start: usize) -> SonicResult<TokenKind> {
        self.position += 1;
        let mut text = String::new();
        loop {
            match self.peek() {
                None => return self.fail(start, "the string is never closed"),
                Some(b'"') => {
                    self.position += 1;
                    return Ok(TokenKind::String(text));
                }
                Some(b'\n' | b'\r') => {
                    return self.fail(
                        start,
                        "a string cannot span lines; write \\n for a line break",
                    );
                }
                Some(b'\\') => {
                    let escape = self.position;
                    self.position += 1;
                    let character =
                        match self.peek() {
                            Some(b'n') => '\n',
                            Some(b'r') => '\r',
                            Some(b't') => '\t',
                            Some(b'0') => '\0',
                            Some(b'\\') => '\\',
                            Some(b'"') => '"',
                            Some(b'u') => {
                                self.position += 1;
                                text.push(self.unicode_escape(escape)?);
                                continue;
                            }
                            _ => return self.fail(
                                escape,
                                "unknown escape; use \\n, \\r, \\t, \\0, \\\\, \\\", or \\u{...}",
                            ),
                        };
                    self.position += 1;
                    text.push(character);
                }
                Some(_) => text.push(self.next_char(start)?),
            }
        }
    }

    /// The `{...}` part of a `\u{...}` escape.
    fn unicode_escape(&mut self, escape: usize) -> SonicResult<char> {
        if self.peek() != Some(b'{') {
            return self.fail(escape, "a unicode escape is written \\u{...}");
        }
        self.position += 1;
        let digits_start = self.position;
        while self.peek().is_some_and(|byte| byte.is_ascii_hexdigit())
            && self.position - digits_start < 6
        {
            self.position += 1;
        }
        let digits = &self.source[digits_start..self.position];
        if digits.is_empty() || self.peek() != Some(b'}') {
            return self.fail(
                escape,
                "a unicode escape holds one to six hexadecimal digits in braces",
            );
        }
        self.position += 1;
        u32::from_str_radix(digits, 16)
            .ok()
            .and_then(char::from_u32)
            .map_or_else(
                || self.fail(escape, "the unicode escape does not name a character"),
                Ok,
            )
    }

    /// Largest positional parameter.
    const MAX_POSITIONAL_PARAMETER: u32 = 65_535;

    fn parameter(&mut self, start: usize) -> SonicResult<TokenKind> {
        self.position += 1;
        match self.peek() {
            Some(b'0'..=b'9') => {
                let digits_start = self.position;
                while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
                    self.position += 1;
                }
                self.reject_suffix(start)?;
                let index = self.source[digits_start..self.position]
                    .parse::<u32>()
                    .ok()
                    .filter(|index| (1..=Self::MAX_POSITIONAL_PARAMETER).contains(index));
                match index {
                    Some(index) => Ok(TokenKind::Parameter(Parameter::Positional(index))),
                    None => self.fail(
                        start,
                        format!(
                            "a positional parameter is numbered from $1 to ${}",
                            Self::MAX_POSITIONAL_PARAMETER
                        ),
                    ),
                }
            }
            Some(b'a'..=b'z' | b'A'..=b'Z' | b'_') => {
                let name_start = self.position;
                while self
                    .peek()
                    .is_some_and(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
                {
                    self.position += 1;
                }
                let name = &self.source[name_start..self.position];
                if name.len() > MAX_IDENTIFIER_BYTES {
                    return self.fail(start, "the name of the parameter is too long");
                }
                Ok(TokenKind::Parameter(Parameter::Named(name.to_owned())))
            }
            _ => self.fail(start, "a parameter is written $name or $1"),
        }
    }

    fn symbol(&mut self, start: usize) -> SonicResult<TokenKind> {
        let byte = self.peek().unwrap_or(0);
        let next = self.peek_at(1);
        let (kind, length) = match (byte, next) {
            (b'=', Some(b'=')) => (TokenKind::Equal, 2),
            (b'!', Some(b'=')) => (TokenKind::NotEqual, 2),
            (b'<', Some(b'=')) => (TokenKind::LessEqual, 2),
            (b'>', Some(b'=')) => (TokenKind::GreaterEqual, 2),
            (b'=', _) => (TokenKind::Assign, 1),
            (b'<', _) => (TokenKind::Less, 1),
            (b'>', _) => (TokenKind::Greater, 1),
            (b'|', _) => (TokenKind::Pipe, 1),
            (b',', _) => (TokenKind::Comma, 1),
            (b'.', _) => (TokenKind::Dot, 1),
            (b':', _) => (TokenKind::Colon, 1),
            (b';', _) => (TokenKind::Semicolon, 1),
            (b'(', _) => (TokenKind::LeftParen, 1),
            (b')', _) => (TokenKind::RightParen, 1),
            (b'[', _) => (TokenKind::LeftBracket, 1),
            (b']', _) => (TokenKind::RightBracket, 1),
            (b'{', _) => (TokenKind::LeftBrace, 1),
            (b'}', _) => (TokenKind::RightBrace, 1),
            (b'+', _) => (TokenKind::Plus, 1),
            (b'-', _) => (TokenKind::Minus, 1),
            (b'*', _) => (TokenKind::Star, 1),
            (b'/', _) => (TokenKind::Slash, 1),
            (b'%', _) => (TokenKind::Percent, 1),
            _ => {
                let character = self.source[start..].chars().next().unwrap_or('\u{FFFD}');
                return self.fail(start, format!("unexpected character {character:?}"));
            }
        };
        self.position += length;
        Ok(kind)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinds(source: &str) -> Vec<TokenKind> {
        tokenize(source)
            .unwrap()
            .into_iter()
            .map(|token| token.kind)
            .collect()
    }

    fn ident(name: &str) -> TokenKind {
        TokenKind::Identifier {
            name: name.to_owned(),
            quoted: false,
        }
    }

    fn message(source: &str) -> String {
        tokenize(source).unwrap_err().to_string()
    }

    #[test]
    fn the_exit_criterion_query_is_tokenized() {
        assert_eq!(
            kinds("users | where age > 25 | pick name | sort name | take 10"),
            vec![
                ident("users"),
                TokenKind::Pipe,
                TokenKind::Keyword(Keyword::Where),
                ident("age"),
                TokenKind::Greater,
                TokenKind::Integer(25),
                TokenKind::Pipe,
                TokenKind::Keyword(Keyword::Pick),
                ident("name"),
                TokenKind::Pipe,
                TokenKind::Keyword(Keyword::Sort),
                ident("name"),
                TokenKind::Pipe,
                TokenKind::Keyword(Keyword::Take),
                TokenKind::Integer(10),
                TokenKind::End,
            ]
        );
    }

    #[test]
    fn keywords_ignore_case_and_names_keep_it() {
        assert_eq!(
            kinds("WHERE Where where Users"),
            vec![
                TokenKind::Keyword(Keyword::Where),
                TokenKind::Keyword(Keyword::Where),
                TokenKind::Keyword(Keyword::Where),
                ident("Users"),
                TokenKind::End,
            ]
        );
    }

    #[test]
    fn a_quoted_name_is_never_a_keyword() {
        assert_eq!(
            kinds("`where` `a``b` `naïve name`"),
            vec![
                TokenKind::Identifier {
                    name: "where".into(),
                    quoted: true
                },
                TokenKind::Identifier {
                    name: "a`b".into(),
                    quoted: true
                },
                TokenKind::Identifier {
                    name: "naïve name".into(),
                    quoted: true
                },
                TokenKind::End,
            ]
        );
    }

    #[test]
    fn numbers_keep_their_exact_text() {
        assert_eq!(
            kinds("42 1_000_000 0xFF 100.00 1.5e-3 2E10"),
            vec![
                TokenKind::Integer(42),
                TokenKind::Integer(1_000_000),
                TokenKind::Integer(255),
                TokenKind::Number("100.00".into()),
                TokenKind::Number("1.5e-3".into()),
                TokenKind::Number("2e10".into()),
                TokenKind::End,
            ]
        );
    }

    #[test]
    fn durations_are_counted_in_nanoseconds() {
        assert_eq!(
            kinds("7d 90d 5m 1h 30s 250ms 2w"),
            vec![
                TokenKind::Duration(7 * 86_400_000_000_000),
                TokenKind::Duration(90 * 86_400_000_000_000),
                TokenKind::Duration(300_000_000_000),
                TokenKind::Duration(3_600_000_000_000),
                TokenKind::Duration(30_000_000_000),
                TokenKind::Duration(250_000_000),
                TokenKind::Duration(14 * 86_400_000_000_000),
                TokenKind::End,
            ]
        );
    }

    #[test]
    fn strings_resolve_their_escapes() {
        assert_eq!(
            kinds(r#""a\"b\\c\n\t\u{1F600}" "ünïcode""#),
            vec![
                TokenKind::String("a\"b\\c\n\t\u{1F600}".into()),
                TokenKind::String("ünïcode".into()),
                TokenKind::End,
            ]
        );
    }

    #[test]
    fn operators_take_the_longest_match() {
        assert_eq!(
            kinds("== != <= >= < > = - -revenue"),
            vec![
                TokenKind::Equal,
                TokenKind::NotEqual,
                TokenKind::LessEqual,
                TokenKind::GreaterEqual,
                TokenKind::Less,
                TokenKind::Greater,
                TokenKind::Assign,
                TokenKind::Minus,
                TokenKind::Minus,
                ident("revenue"),
                TokenKind::End,
            ]
        );
    }

    #[test]
    fn comments_are_skipped() {
        assert_eq!(
            kinds("users -- every user\n| /* the whole\nlist */ take 1"),
            vec![
                ident("users"),
                TokenKind::Pipe,
                TokenKind::Keyword(Keyword::Take),
                TokenKind::Integer(1),
                TokenKind::End,
            ]
        );
    }

    #[test]
    fn spans_cover_the_text_of_their_tokens() {
        let source = "users | where name == \"Ann\"";
        for token in tokenize(source).unwrap() {
            assert!(token.span.start <= token.span.end && token.span.end <= source.len());
        }
        let tokens = tokenize(source).unwrap();
        assert_eq!(&source[tokens[4].span.start..tokens[4].span.end], "==");
        assert_eq!(&source[tokens[5].span.start..tokens[5].span.end], "\"Ann\"");
    }

    #[test]
    fn errors_name_their_line_and_column() {
        assert!(message("users\n | where a ~ 1").contains("line 2, column 12"));
        assert!(message("\"open").contains("never closed"));
        assert!(message("/* open").contains("never closed"));
        assert!(message("`open").contains("never closed"));
        assert!(message("``").contains("cannot be empty"));
        assert!(message("12ab").contains("not a unit of time"));
        assert!(message("12.5x").contains("followed directly by a name"));
        assert!(message("1_").contains("separator"));
        assert!(message("0x").contains("at least one digit"));
        assert!(message("99999999999999999999").contains("64 bits"));
        assert!(message("99999999999w").contains("64 bits"));
        assert!(message("\"a\\q\"").contains("unknown escape"));
        assert!(message("\"\\u{110000}\"").contains("does not name a character"));
        assert!(message("\"line\nbreak\"").contains("cannot span lines"));
    }

    #[test]
    fn parameters_are_named_or_numbered() {
        assert_eq!(
            kinds("users | where id == $1 and email == $email"),
            vec![
                ident("users"),
                TokenKind::Pipe,
                TokenKind::Keyword(Keyword::Where),
                ident("id"),
                TokenKind::Equal,
                TokenKind::Parameter(Parameter::Positional(1)),
                TokenKind::Keyword(Keyword::And),
                ident("email"),
                TokenKind::Equal,
                TokenKind::Parameter(Parameter::Named("email".into())),
                TokenKind::End,
            ]
        );
        assert!(message("$0").contains("numbered from $1"));
        assert!(message("$70000").contains("numbered from $1"));
        assert!(message("$").contains("written $name"));
        assert!(message("$1a").contains("followed directly"));
    }

    #[test]
    fn the_size_of_a_query_is_bounded() {
        let huge = "a ".repeat(MAX_QUERY_BYTES);
        assert!(message(&huge).contains("more than"));
        let many = "a ".repeat(MAX_TOKENS + 10);
        assert!(message(&many).contains("tokens"));
        let long_name = "a".repeat(MAX_IDENTIFIER_BYTES + 1);
        assert!(message(&long_name).contains("bytes long"));
    }

    #[test]
    fn no_input_makes_the_lexer_panic() {
        // A deterministic sweep over short byte strings drawn from the bytes
        // that matter to the lexer, and over arbitrary bytes.
        let alphabet: &[u8] = b"a1_\"`\\{}u-/*.eE0x|=!<> \n\t\xC3\xA9\xFF";
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        for _ in 0..20_000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let length = (state % 12) as usize;
            let mut bytes = Vec::with_capacity(length);
            let mut inner = state;
            for _ in 0..length {
                inner = inner.rotate_left(7).wrapping_mul(0x2545_F491_4F6C_DD1D);
                bytes.push(if inner.is_multiple_of(4) {
                    (inner >> 8) as u8
                } else {
                    alphabet[(inner as usize >> 3) % alphabet.len()]
                });
            }
            let text = String::from_utf8_lossy(&bytes);
            if let Ok(tokens) = tokenize(&text) {
                assert_eq!(tokens.last().unwrap().kind, TokenKind::End);
                for pair in tokens.windows(2) {
                    assert!(pair[0].span.end <= pair[1].span.start, "{text:?}");
                }
            }
        }
    }
}
