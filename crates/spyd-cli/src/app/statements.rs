//! Splitting input into statements.
//!
//! A `;` ends a statement only outside quotes (`'`, `"`, backtick), comments
//! (`-- ...` and `/* ... */`), dollar-quoted bodies (`$$ ... $$`,
//! `$tag$ ... $tag$`), and brackets (`{}`, `()`, `[]`), so a procedure body or
//! a string that holds a `;` stays one statement.

/// The state of a scan, so the shell can tell an unfinished statement.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Scan {
    /// Complete statements, without their `;`.
    pub statements: Vec<String>,
    /// Text after the last complete statement.
    pub rest: String,
    /// Whether the rest is inside a quote, comment, body, or bracket.
    pub open: bool,
}

/// Split `text` into complete statements and the unfinished rest.
pub fn scan(text: &str) -> Scan {
    let bytes = text.as_bytes();
    let mut statements = Vec::new();
    let mut start = 0usize;
    let mut depth = 0i32;
    let mut index = 0usize;
    let mut open = false;
    while index < bytes.len() {
        let byte = bytes[index];
        match byte {
            b'\'' | b'"' | b'`' => {
                let quote = byte;
                index += 1;
                open = true;
                while index < bytes.len() {
                    if bytes[index] == quote {
                        // A doubled quote is an escaped quote.
                        if bytes.get(index + 1) == Some(&quote) {
                            index += 2;
                            continue;
                        }
                        open = false;
                        break;
                    }
                    if bytes[index] == b'\\' && quote != b'`' {
                        index += 1;
                    }
                    index += 1;
                }
            }
            b'-' if bytes.get(index + 1) == Some(&b'-') => {
                while index < bytes.len() && bytes[index] != b'\n' {
                    index += 1;
                }
                continue;
            }
            b'/' if bytes.get(index + 1) == Some(&b'*') => {
                index += 2;
                open = true;
                while index + 1 < bytes.len() {
                    if bytes[index] == b'*' && bytes[index + 1] == b'/' {
                        index += 1;
                        open = false;
                        break;
                    }
                    index += 1;
                }
                if open {
                    index = bytes.len();
                    continue;
                }
            }
            b'$' => {
                // `$tag$` where tag is empty or an identifier.
                let tag_end = bytes[index + 1..]
                    .iter()
                    .position(|byte| !(byte.is_ascii_alphanumeric() || *byte == b'_'))
                    .map(|offset| index + 1 + offset);
                if let Some(end) = tag_end
                    && bytes.get(end) == Some(&b'$')
                    && !bytes[index + 1..end]
                        .first()
                        .is_some_and(u8::is_ascii_digit)
                {
                    let tag = &text[index..=end];
                    match text[end + 1..].find(tag) {
                        Some(close) => {
                            index = end + 1 + close + tag.len();
                            continue;
                        }
                        None => {
                            open = true;
                            index = bytes.len();
                            continue;
                        }
                    }
                }
            }
            b'{' | b'(' | b'[' => depth += 1,
            b'}' | b')' | b']' => depth -= 1,
            b';' if depth <= 0 => {
                let statement = text[start..index].trim();
                if !statement.is_empty() {
                    statements.push(statement.to_owned());
                }
                start = index + 1;
                depth = 0;
            }
            _ => {}
        }
        index += 1;
    }
    let rest = text[start..].trim().to_owned();
    Scan {
        statements,
        open: open || depth > 0,
        rest,
    }
}

/// Every statement of `text`, including a last one without a `;`.
pub fn split(text: &str) -> Vec<String> {
    let mut scan = scan(text);
    if !strip_comments(&scan.rest).trim().is_empty() {
        scan.statements.push(scan.rest);
    }
    scan.statements
}

/// `text` without `--` comments, to tell whether anything is left in it.
fn strip_comments(text: &str) -> String {
    text.lines()
        .map(|line| match line.find("--") {
            Some(at) => &line[..at],
            None => line,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semicolons_inside_quotes_comments_bodies_and_braces_do_not_split() {
        let text = "a | insert { id: 1, t: 'x;y' }; -- c;omment\n\
                    create procedure p() { let x = 1; return x; };\n\
                    create function f() returns int language plpgsql as $$ begin return 1; end $$;\n\
                    /* a; b */ select 1";
        assert_eq!(
            split(text),
            vec![
                "a | insert { id: 1, t: 'x;y' }".to_owned(),
                "-- c;omment\ncreate procedure p() { let x = 1; return x; }".to_owned(),
                "create function f() returns int language plpgsql as $$ begin return 1; end $$"
                    .to_owned(),
                "/* a; b */ select 1".to_owned(),
            ]
        );
    }

    #[test]
    fn an_unfinished_statement_is_reported_open() {
        assert!(scan("items | where t == 'abc").open);
        assert!(scan("create procedure p() { let x = 1;").open);
        assert!(!scan("items | count").open);
        assert_eq!(scan("items | count").rest, "items | count");
        assert!(split("-- only a comment\n").is_empty());
    }
}
