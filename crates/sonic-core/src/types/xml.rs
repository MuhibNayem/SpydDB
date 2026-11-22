//! Well-formed XML for the `xml` type.
//!
//! The `xml` type stores a document that has been checked, not text that a
//! caller hopes is XML. A value therefore only ever holds a *well-formed*
//! document: one root element, every element closed in the order it was
//! opened, attributes quoted and each written once, one of the predefined or a
//! numeric character reference where an `&` appears, no `]]>` in text, and no
//! character that XML does not allow.
//!
//! # What is not checked
//!
//! Validation against a DTD or an XML Schema is not attempted, and a
//! `<!DOCTYPE ...>` declaration is refused rather than accepted and ignored:
//! a document that names a grammar this engine does not read would otherwise
//! be reported as valid on the strength of a grammar that was never looked at.
//! Namespaces are part of a name and are not resolved, so `p:item` is a name
//! with a prefix and no binding is checked.

use std::fmt;
use std::sync::Arc;

/// The deepest element nesting that a document may have.
///
/// The parser walks the elements with the stack, so a document that nests
/// deeper than this is refused instead of exhausting the stack of the process.
pub const MAX_DEPTH: usize = 256;

/// A well-formed XML document.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Xml(Arc<str>);

impl Xml {
    /// Check that `text` is a well-formed XML document, and hold it.
    pub fn parse(text: &str) -> Result<Xml, XmlError> {
        validate(text)?;
        Ok(Xml(Arc::from(text)))
    }

    /// The document text, exactly as it was written.
    #[inline]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Xml {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Xml(<{} bytes>)", self.0.len())
    }
}

impl fmt::Display for Xml {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for Xml {
    type Error = XmlError;

    fn try_from(text: String) -> Result<Xml, XmlError> {
        Xml::parse(&text)
    }
}

impl From<Xml> for String {
    fn from(value: Xml) -> String {
        value.0.to_string()
    }
}

impl serde::Serialize for Xml {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> serde::Deserialize<'de> for Xml {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Xml, D::Error> {
        let text = String::deserialize(deserializer)?;
        Xml::parse(&text).map_err(serde::de::Error::custom)
    }
}

/// Why a document is not well-formed, and where the check stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XmlError {
    /// The byte offset into the document at which the check failed.
    pub offset: usize,
    /// What was expected or refused there.
    pub message: String,
}

impl fmt::Display for XmlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "at byte {}: {}", self.offset, self.message)
    }
}

impl std::error::Error for XmlError {}

/// Check that `text` is one well-formed XML document.
pub fn validate(text: &str) -> Result<(), XmlError> {
    if text.is_empty() {
        return Err(XmlError {
            offset: 0,
            message: "a document is empty".to_owned(),
        });
    }
    Parser {
        text,
        bytes: text.as_bytes(),
        at: 0,
    }
    .document()
}

struct Parser<'a> {
    text: &'a str,
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Parser<'a> {
    fn document(mut self) -> Result<(), XmlError> {
        // The declaration is only a declaration at the very first byte.
        if self.starts_with("<?xml") && self.followed_by_space() {
            self.declaration()?;
        }
        self.misc()?;
        if !self.starts_with("<") {
            return Err(self.error("a document has one root element"));
        }
        let depth = 1;
        self.element(depth)?;
        self.misc()?;
        if self.at != self.bytes.len() {
            return Err(self.error("the document holds more than its root element"));
        }
        Ok(())
    }

    // ----------------------------------------------------------- prolog

    fn declaration(&mut self) -> Result<(), XmlError> {
        let start = self.at;
        self.at += "<?xml".len();
        if !self.is_space(self.peek()) {
            return Err(self.error_at(start, "the declaration is `<?xml ...?>`"));
        }
        let end = self
            .find("?>")
            .ok_or_else(|| self.error("the declaration is not closed with `?>`"))?;
        let body = self.text[self.at..end].trim();
        let (version, rest) = self.pseudo_attribute(body, "version")?;
        self.version_checked(version)?;
        let mut rest = rest.trim_start();
        let mut seen_encoding = false;
        let mut seen_standalone = false;
        while !rest.is_empty() {
            if !seen_encoding && rest.starts_with("encoding") {
                let (value, tail) = self.pseudo_attribute(rest, "encoding")?;
                let mut chars = value.chars();
                let named = chars.next().is_some_and(|c| c.is_ascii_alphabetic())
                    && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
                if !named {
                    return Err(self.error("the encoding name is not an encoding name"));
                }
                seen_encoding = true;
                rest = tail.trim_start();
                continue;
            }
            if !seen_standalone && rest.starts_with("standalone") {
                let (value, tail) = self.pseudo_attribute(rest, "standalone")?;
                if !matches!(value, "yes" | "no") {
                    return Err(self.error("standalone is `yes` or `no`"));
                }
                seen_standalone = true;
                rest = tail.trim_start();
                continue;
            }
            return Err(self.error("the declaration holds an attribute it does not allow"));
        }
        self.at = end + "?>".len();
        Ok(())
    }

    /// Split `name = "value"` off the front of `rest`, returning the value and
    /// what follows it.
    fn pseudo_attribute<'b>(
        &self,
        rest: &'b str,
        name: &str,
    ) -> Result<(&'b str, &'b str), XmlError> {
        let after = rest
            .strip_prefix(name)
            .ok_or_else(|| self.error(format!("the declaration has no `{name}`")))?;
        let after = after.trim_start();
        let after = after
            .strip_prefix('=')
            .ok_or_else(|| self.error(format!("`{name}` is written `{name}=\"...\"`")))?;
        let after = after.trim_start();
        let quote = after
            .chars()
            .next()
            .filter(|c| matches!(c, '"' | '\''))
            .ok_or_else(|| self.error(format!("the value of `{name}` is quoted")))?;
        let inner = &after[quote.len_utf8()..];
        let close = inner
            .find(quote)
            .ok_or_else(|| self.error(format!("the value of `{name}` is not closed")))?;
        Ok((&inner[..close], &inner[close + quote.len_utf8()..]))
    }

    fn version_checked(&self, value: &str) -> Result<(), XmlError> {
        let mut chars = value.chars();
        let valid = chars.next() == Some('1')
            && chars.next() == Some('.')
            && chars.next().is_some_and(|c| c.is_ascii_digit())
            && chars.all(|c| c.is_ascii_digit());
        if valid {
            Ok(())
        } else {
            Err(self.error("the version of a document is `1.x`"))
        }
    }

    /// Whitespace, comments, and processing instructions outside the root.
    fn misc(&mut self) -> Result<(), XmlError> {
        loop {
            self.skip_space();
            if self.starts_with("<!--") {
                self.comment()?;
            } else if self.starts_with("<?") {
                self.processing_instruction()?;
            } else if self.starts_with_ignore_case("<!doctype") {
                return Err(self.error(
                    "a document type declaration is not accepted: this engine does not read the \
                     grammar it names, so it cannot say that the document follows it",
                ));
            } else {
                return Ok(());
            }
        }
    }

    // ---------------------------------------------------------- element

    fn element(&mut self, depth: usize) -> Result<(), XmlError> {
        if depth > MAX_DEPTH {
            return Err(self.error(format!("elements nest deeper than {MAX_DEPTH}")));
        }
        self.expect("<")?;
        let name = self.name()?;
        let mut attributes: Vec<(&'a str, usize)> = Vec::new();
        loop {
            let before = self.at;
            self.skip_space();
            if self.starts_with("/>") {
                self.at += 2;
                return Ok(());
            }
            if self.starts_with(">") {
                self.at += 1;
                return self.content(name, depth);
            }
            if self.at == before {
                return Err(self.error("an attribute or `>` is expected"));
            }
            let attribute = self.name()?;
            let offset = self.at - attribute.len();
            if attributes
                .iter()
                .any(|(previous, _)| *previous == attribute)
            {
                return Err(self.error_at(
                    offset,
                    format!("the attribute `{attribute}` appears twice on `{name}`"),
                ));
            }
            attributes.push((attribute, offset));
            self.skip_space();
            self.expect("=")?;
            self.skip_space();
            self.attribute_value()?;
        }
    }

    /// The content of an element whose start tag ended with `>`.
    fn content(&mut self, name: &str, depth: usize) -> Result<(), XmlError> {
        loop {
            if self.at >= self.bytes.len() {
                return Err(self.error(format!("the element `<{name}>` is not closed")));
            }
            if self.starts_with("</") {
                self.at += 2;
                let closing = self.name()?;
                if closing != name {
                    return Err(self.error(format!("`<{name}>` is closed by `</{closing}>`")));
                }
                self.skip_space();
                self.expect(">")?;
                return Ok(());
            }
            if self.starts_with("<!--") {
                self.comment()?;
            } else if self.starts_with("<![CDATA[") {
                self.cdata()?;
            } else if self.starts_with("<?") {
                self.processing_instruction()?;
            } else if self.starts_with("<!") {
                return Err(self.error("a markup declaration cannot appear in content"));
            } else if self.starts_with("<") {
                self.element(depth + 1)?;
            } else {
                self.text_run()?;
            }
        }
    }

    /// Text, with every `&` a reference and no `]]>`.
    fn text_run(&mut self) -> Result<(), XmlError> {
        let start = self.at;
        while self.at < self.bytes.len() && self.bytes[self.at] != b'<' {
            let c = self.next_char()?;
            if c == '&' {
                self.reference()?;
            } else if c == ']' && self.starts_with("]>") {
                return Err(self.error("`]]>` cannot appear in text; write `]]&gt;`"));
            } else if !is_xml_char(c) {
                return Err(self.error(format!(
                    "the character U+{:04X} is not allowed in XML",
                    u32::from(c)
                )));
            }
        }
        if self.at == start {
            return Err(self.error("the content cannot be read"));
        }
        Ok(())
    }

    fn attribute_value(&mut self) -> Result<(), XmlError> {
        let quote = self
            .peek()
            .filter(|c| matches!(c, '"' | '\''))
            .ok_or_else(|| self.error("an attribute value is quoted"))?;
        self.at += quote.len_utf8();
        loop {
            if self.at >= self.bytes.len() {
                return Err(self.error("an attribute value is not closed"));
            }
            let c = self.next_char()?;
            if c == quote {
                return Ok(());
            }
            if c == '<' {
                return Err(self.error("`<` cannot appear in an attribute value"));
            }
            if c == '&' {
                self.reference()?;
            } else if !is_xml_char(c) {
                return Err(self.error(format!(
                    "the character U+{:04X} is not allowed in XML",
                    u32::from(c)
                )));
            }
        }
    }

    fn comment(&mut self) -> Result<(), XmlError> {
        let start = self.at;
        self.at += "<!--".len();
        let end = self
            .find("-->")
            .ok_or_else(|| self.error("a comment is not closed with `-->`"))?;
        let body = &self.text[self.at..end];
        if body.contains("--") {
            return Err(self.error_at(start, "a comment cannot hold `--`"));
        }
        if body.ends_with('-') {
            return Err(self.error_at(start, "a comment cannot end with `-`"));
        }
        self.at = end + "-->".len();
        Ok(())
    }

    fn cdata(&mut self) -> Result<(), XmlError> {
        self.at += "<![CDATA[".len();
        let end = self
            .find("]]>")
            .ok_or_else(|| self.error("a CDATA section is not closed with `]]>`"))?;
        for c in self.text[self.at..end].chars() {
            if !is_xml_char(c) {
                return Err(self.error(format!(
                    "the character U+{:04X} is not allowed in XML",
                    u32::from(c)
                )));
            }
        }
        self.at = end + "]]>".len();
        Ok(())
    }

    fn processing_instruction(&mut self) -> Result<(), XmlError> {
        let start = self.at;
        self.at += "<?".len();
        let target = self.name()?;
        if target.eq_ignore_ascii_case("xml") {
            return Err(self.error_at(
                start,
                "an XML declaration belongs at the first byte of the document",
            ));
        }
        if self.starts_with("?>") {
            self.at += 2;
            return Ok(());
        }
        if !self.is_space(Some(self.peek().unwrap_or(' '))) {
            return Err(self.error("a processing instruction has a space after its target"));
        }
        let end = self
            .find("?>")
            .ok_or_else(|| self.error("a processing instruction is not closed with `?>`"))?;
        for c in self.text[self.at..end].chars() {
            if !is_xml_char(c) {
                return Err(self.error(format!(
                    "the character U+{:04X} is not allowed in XML",
                    u32::from(c)
                )));
            }
        }
        self.at = end + "?>".len();
        Ok(())
    }

    /// One of the predefined entities, or a character reference. The `&` has
    /// already been read.
    fn reference(&mut self) -> Result<(), XmlError> {
        let start = self.at - 1;
        let end = self
            .bytes
            .iter()
            .skip(self.at)
            .position(|&byte| byte == b';')
            .map(|offset| self.at + offset);
        let Some(end) = end else {
            return Err(self.error_at(start, "an entity reference is not closed with `;`"));
        };
        if end - self.at > 32 {
            return Err(self.error_at(start, "an entity reference is too long"));
        }
        let body = &self.text[self.at..end];
        let known = matches!(body, "amp" | "lt" | "gt" | "quot" | "apos");
        if !known {
            let value = if let Some(digits) = body.strip_prefix("#x") {
                u32::from_str_radix(digits, 16).ok()
            } else if let Some(digits) = body.strip_prefix('#') {
                digits.parse::<u32>().ok()
            } else {
                None
            };
            let Some(value) = value else {
                return Err(self.error_at(
                    start,
                    format!(
                        "`&{body};` is not an entity: the predefined entities are amp, lt, gt, \
                         quot, and apos, and a character is written `&#65;` or `&#x41;`"
                    ),
                ));
            };
            let Some(character) = char::from_u32(value) else {
                return Err(self.error_at(start, "a character reference is not a character"));
            };
            if !is_xml_char(character) {
                return Err(self.error_at(
                    start,
                    format!(
                        "U+{value:04X} is not allowed in XML, so it cannot be referenced either"
                    ),
                ));
            }
        }
        self.at = end + 1;
        Ok(())
    }

    /// An XML name, with the prefixes that a namespace uses left in place.
    fn name(&mut self) -> Result<&'a str, XmlError> {
        let start = self.at;
        let mut chars = self.text[self.at..].char_indices();
        let Some((_, first)) = chars.next() else {
            return Err(self.error("a name is expected"));
        };
        if !is_name_start(first) {
            return Err(self.error(format!("`{first}` cannot start a name")));
        }
        let mut end = self.at + first.len_utf8();
        for (offset, c) in chars {
            if !is_name_char(c) {
                break;
            }
            end = self.at + offset + c.len_utf8();
        }
        self.at = end;
        Ok(&self.text[start..end])
    }

    // ----------------------------------------------------------- helpers

    fn next_char(&mut self) -> Result<char, XmlError> {
        let c = self
            .peek()
            .ok_or_else(|| self.error("the document ends in the middle of its text"))?;
        self.at += c.len_utf8();
        Ok(c)
    }

    fn peek(&self) -> Option<char> {
        self.text[self.at..].chars().next()
    }

    fn starts_with(&self, needle: &str) -> bool {
        self.bytes[self.at..].starts_with(needle.as_bytes())
    }

    fn starts_with_ignore_case(&self, needle: &str) -> bool {
        self.bytes[self.at..]
            .get(..needle.len())
            .is_some_and(|head| head.eq_ignore_ascii_case(needle.as_bytes()))
    }

    fn followed_by_space(&self) -> bool {
        self.is_space(self.text[self.at + "<?xml".len()..].chars().next())
    }

    fn is_space(&self, c: Option<char>) -> bool {
        c.is_some_and(|c| matches!(c, ' ' | '\t' | '\r' | '\n'))
    }

    fn skip_space(&mut self) {
        while let Some(c) = self.peek() {
            if !matches!(c, ' ' | '\t' | '\r' | '\n') {
                break;
            }
            self.at += c.len_utf8();
        }
    }

    fn expect(&mut self, needle: &str) -> Result<(), XmlError> {
        if self.starts_with(needle) {
            self.at += needle.len();
            Ok(())
        } else {
            Err(self.error(format!("`{needle}` is expected")))
        }
    }

    fn find(&self, needle: &str) -> Option<usize> {
        self.text[self.at..]
            .find(needle)
            .map(|offset| self.at + offset)
    }

    fn error(&self, message: impl Into<String>) -> XmlError {
        let message = message.into();
        XmlError {
            offset: self.at,
            message,
        }
    }

    fn error_at(&self, offset: usize, message: impl Into<String>) -> XmlError {
        XmlError {
            offset,
            message: message.into(),
        }
    }
}

/// The characters that XML allows anywhere in a document.
fn is_xml_char(c: char) -> bool {
    matches!(c, '\u{9}' | '\u{A}' | '\u{D}')
        || ('\u{20}'..='\u{D7FF}').contains(&c)
        || ('\u{E000}'..='\u{FFFD}').contains(&c)
        || ('\u{10000}'..='\u{10FFFF}').contains(&c)
}

fn is_name_start(c: char) -> bool {
    c == ':' || c == '_' || c.is_alphabetic()
}

fn is_name_char(c: char) -> bool {
    is_name_start(c) || c.is_numeric() || matches!(c, '.' | '-' | '\u{B7}')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid(text: &str) {
        if let Err(error) = validate(text) {
            panic!("{text:?} was refused: {error}");
        }
    }

    fn refused(text: &str) {
        assert!(validate(text).is_err(), "{text:?} was accepted");
    }

    #[test]
    fn ordinary_documents_are_well_formed() {
        valid("<a/>");
        valid("<a></a>");
        valid("<a>text</a>");
        valid("<?xml version=\"1.0\"?><a/>");
        valid("<?xml version=\"1.0\" encoding=\"UTF-8\" standalone=\"no\"?>\n<a/>\n");
        valid("<!-- before --><a><!-- inside --><b/>tail</a><!-- after -->");
        valid("<a x=\"1\" y='2'/><a/>".split("<a/>").next().unwrap());
        valid("<a xmlns:p=\"urn:x\"><p:b p:c=\"d\"/></a>");
        valid("<a><![CDATA[<not a tag> & raw]]></a>");
        valid("<a>&amp;&lt;&gt;&quot;&apos;&#65;&#x41;</a>");
        valid("<a>  </a>");
        valid(" <a/> ");
        valid("<?pi data?><a/>");
        valid("<a>\u{1F600}</a>");
        valid("<a b=\"a &amp; b\"/>");
        valid("<é/>");
    }

    #[test]
    fn documents_that_are_not_well_formed_are_refused() {
        for text in [
            "",
            "   ",
            "text",
            "<a>",
            "</a>",
            "<a></b>",
            "<a><b></a></b>",
            "<a/><b/>",
            "<a></a><b></b>",
            "<a x=\"1\" x=\"2\"/>",
            "<a x=1/>",
            "<a x/>",
            "<a x=\"<\"/>",
            "<a>&unknown;</a>",
            "<a>& amp;</a>",
            "<a>&#0;</a>",
            "<a>&#xD800;</a>",
            "<a>]]></a>",
            "<a><!-- a -- b --></a>",
            "<a><!-- a ---></a>",
            "<?xml version=\"2.0\"?><a/>",
            "<?xml encoding=\"UTF-8\"?><a/>",
            "<?xml version=\"1.0\"?><a/><?xml version=\"1.0\"?>",
            "<!DOCTYPE html><a/>",
            "<a><!DOCTYPE x></a>",
            "<a>\u{0}</a>",
            "<a>\u{1}</a>",
            "<a b=\"\u{0}\"/>",
            "<1a/>",
            "<a b:c/>",
            "<a><?xml version=\"1.0\"?></a>",
            "<a><![CDATA[never closed</a>",
            "<a><!-- never closed</a>",
            "<a",
        ] {
            refused(text);
        }
    }

    #[test]
    fn a_document_that_nests_too_deeply_is_refused_and_never_overflows_the_stack() {
        let deep = format!(
            "{}{}",
            "<a>".repeat(MAX_DEPTH + 1),
            "</a>".repeat(MAX_DEPTH + 1)
        );
        assert!(validate(&deep).is_err());
        let allowed = format!("{}x{}", "<a>".repeat(MAX_DEPTH), "</a>".repeat(MAX_DEPTH));
        valid(&allowed);
        // A document that opens more elements than it closes never recurses
        // past its own text.
        let unclosed = "<a>".repeat(MAX_DEPTH + 10);
        assert!(validate(&unclosed).is_err());
    }

    #[test]
    fn an_error_names_the_byte_at_which_the_check_stopped() {
        let error = validate("<a><b></a></b>").unwrap_err();
        assert_eq!(error.offset, 9);
        assert!(error.to_string().contains("closed by"), "{error}");
        assert!(validate("").is_err());
    }

    #[test]
    fn a_document_keeps_its_bytes_and_round_trips_through_json() {
        let text = "<?xml version=\"1.0\"?><a x=\"1\">t</a>";
        let document = Xml::parse(text).unwrap();
        assert_eq!(document.as_str(), text);
        assert_eq!(document.to_string(), text);
        assert_eq!(
            format!("{document:?}"),
            format!("Xml(<{} bytes>)", text.len())
        );
        let json = serde_json::to_string(&document).unwrap();
        assert_eq!(serde_json::from_str::<Xml>(&json).unwrap(), document);
        assert!(serde_json::from_str::<Xml>("\"<a>\"").is_err());
        assert_eq!(Xml::parse("<a/>").unwrap(), Xml::parse("<a/>").unwrap());
        assert_ne!(Xml::parse("<a/>").unwrap(), Xml::parse("<b/>").unwrap());
    }
}
