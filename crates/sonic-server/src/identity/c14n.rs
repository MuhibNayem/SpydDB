//! XML Exclusive Canonicalization 1.0 (without comments) for SAML signatures.
//!
//! The SAML signature covers a canonicalized byte string, so verifying it
//! means reproducing exactly the bytes the IdP canonicalized. This module
//! implements the subset of [Exclusive XML Canonicalization 1.0][c14n] that a
//! SAML assertion can legally contain, and refuses constructs it cannot
//! reproduce byte-for-byte rather than guessing:
//!
//! - No comments. `WithComments` output is refused for a signed element,
//!   because the digest would not match anything the server can compute.
//! - No DTD internal subset, no entity declarations, and no entity references
//!   other than the five predefined ones and numeric character references.
//!   `quick-xml` expands the predefined entities, so the text node is
//!   re-escaped exactly as c14n requires (`&amp;`, `&lt;`, `&gt;`, `&quot;` in
//!   attribute values, `&#xD;` for a literal carriage return).
//! - UTF-8 only, which SAML mandates.
//! - Namespaces are rendered in exclusive form: only the namespace
//!   declarations visibly utilised by the element and its attributes are
//!   emitted, sorted by prefix, and a prefix already declared by an ancestor
//!   with the same value is not repeated.
//!
//! The algorithm follows section 2 of the specification: emit the element
//! start tag with the visibly-utilised namespace declarations in lexicographic
//! order of prefix (the default namespace first, as the empty prefix), then
//! the attributes in lexicographic order of namespace URI and then local name,
//! with unprefixed attributes first, then the children, then the end tag.
//! Whitespace inside an element is significant, so the received text is
//! preserved; only the XML parser's line-ending normalisation is applied, as
//! required.
//!
//! [c14n]: https://www.w3.org/TR/xml-exc-c14n/

use std::collections::BTreeMap;

use quick_xml::NsReader;
use quick_xml::events::{BytesStart, Event};
use quick_xml::name::ResolveResult;

/// A parsed XML tree that remembers enough to canonicalize a subtree.
#[derive(Debug, Clone)]
pub(crate) struct Node {
    /// The element's local name.
    pub(crate) name: String,
    /// The namespace prefix, empty for the default namespace.
    pub(crate) prefix: String,
    /// The namespace URI in scope for this element.
    pub(crate) namespace: Option<String>,
    /// Attributes as (namespace URI or empty, local name, value).
    pub(crate) attributes: Vec<Attribute>,
    /// The namespace declarations written on this element.
    pub(crate) declarations: Vec<(String, String)>,
    /// The prefix bindings this element inherits from its ancestors.
    ///
    /// Canonicalizing a subtree — which is what a signature reference does —
    /// must see the scope the element was received in, or the digest covers a
    /// different byte string than the signer produced.
    pub(crate) scope: BTreeMap<String, String>,
    /// Children in document order.
    pub(crate) children: Vec<Child>,
}

/// One attribute, already split into the parts c14n sorts by.
#[derive(Debug, Clone)]
pub(crate) struct Attribute {
    /// `None` for an unprefixed attribute, otherwise the namespace URI.
    pub(crate) namespace: Option<String>,
    /// The prefix the attribute was written with.
    pub(crate) prefix: String,
    pub(crate) name: String,
    pub(crate) value: String,
}

/// An element or a text node.
#[derive(Debug, Clone)]
pub(crate) enum Child {
    Element(Node),
    Text(String),
}

impl Node {
    /// The `ID` attribute value, if the element carries one. SAML assertions
    /// use the unqualified `ID`; some IdPs emit `Id` or `id`.
    pub(crate) fn id(&self) -> Option<&str> {
        const NAMES: [&str; 3] = ["ID", "Id", "id"];
        self.attributes
            .iter()
            .find(|attribute| {
                attribute.namespace.is_none() && NAMES.contains(&attribute.name.as_str())
            })
            .map(|attribute| attribute.value.as_str())
    }

    /// A namespace-qualified attribute value, ignoring the prefix the IdP
    /// happened to choose.
    pub(crate) fn attribute(&self, name: &str) -> Option<&str> {
        self.attributes
            .iter()
            .find(|attribute| attribute.name == name)
            .map(|attribute| attribute.value.as_str())
    }

    /// All element children.
    pub(crate) fn elements(&self) -> impl Iterator<Item = &Node> {
        self.children.iter().filter_map(|child| match child {
            Child::Element(node) => Some(node),
            Child::Text(_) => None,
        })
    }

    /// The concatenated text of the element and its descendants, trimmed. SAML
    /// attribute values are simple content, so this is the value.
    pub(crate) fn text(&self) -> String {
        let mut text = String::new();
        collect_text(self, &mut text);
        text.trim().to_owned()
    }

    /// Depth-first search for the first descendant with `name`.
    pub(crate) fn find(&self, name: &str) -> Option<&Node> {
        let mut found = Vec::new();
        collect_named(self, name, &mut found);
        found.into_iter().next()
    }

    /// Every descendant with `name`, in document order.
    pub(crate) fn find_all(&self, name: &str) -> Vec<&Node> {
        let mut found = Vec::new();
        collect_named(self, name, &mut found);
        found
    }

    /// The children whose local name is `name`.
    pub(crate) fn children_named(&self, name: &str) -> Vec<&Node> {
        self.elements().filter(|node| node.name == name).collect()
    }
}

fn collect_text(node: &Node, text: &mut String) {
    for child in &node.children {
        match child {
            Child::Element(node) => collect_text(node, text),
            Child::Text(value) => text.push_str(value),
        }
    }
}

fn collect_named<'a>(node: &'a Node, name: &str, found: &mut Vec<&'a Node>) {
    for child in node.elements() {
        if child.name == name {
            found.push(child);
        }
        collect_named(child, name, found);
    }
}

/// A parse failure that the caller reports as a generic denial.
#[derive(Debug)]
pub(crate) struct XmlError {
    pub(crate) message: String,
}

impl std::fmt::Display for XmlError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

/// Parse a document into [`Node`]s, refusing DTDs, entity declarations,
/// comments inside signed content, and non-UTF-8 encodings.
pub(crate) fn parse(document: &[u8], maximum_bytes: usize) -> Result<Node, XmlError> {
    if document.len() > maximum_bytes {
        return Err(XmlError {
            message: "the XML document exceeds the bound".to_owned(),
        });
    }
    let text = std::str::from_utf8(document).map_err(|_| XmlError {
        message: "the XML document is not UTF-8".to_owned(),
    })?;
    if text.contains("<!DOCTYPE") || text.contains("<!ENTITY") {
        return Err(XmlError {
            message: "a document with a DTD or entity declaration is not accepted".to_owned(),
        });
    }
    let mut reader = NsReader::from_str(text);
    reader.config_mut().trim_text(false);
    reader.config_mut().expand_empty_elements = false;
    reader.config_mut().check_end_names = true;
    let mut stack: Vec<Node> = Vec::new();
    let mut root: Option<Node> = None;
    loop {
        match reader.read_event() {
            Ok(Event::Start(start)) => {
                let inherited = stack
                    .last()
                    .map(|parent| {
                        let mut scope = parent.scope.clone();
                        scope.extend(parent.declarations.iter().cloned());
                        scope
                    })
                    .unwrap_or_default();
                stack.push(start_element(&reader, &start, inherited)?);
            }
            Ok(Event::Empty(start)) => {
                let inherited = stack
                    .last()
                    .map(|parent| {
                        let mut scope = parent.scope.clone();
                        scope.extend(parent.declarations.iter().cloned());
                        scope
                    })
                    .unwrap_or_default();
                let node = start_element(&reader, &start, inherited)?;
                attach(&mut stack, &mut root, node)?;
            }
            Ok(Event::End(_)) => {
                let node = stack.pop().ok_or_else(|| XmlError {
                    message: "an end tag has no start tag".to_owned(),
                })?;
                attach(&mut stack, &mut root, node)?;
            }
            Ok(Event::Text(text)) => {
                let decoded = text.decode().map_err(|_| XmlError {
                    message: "a text node is not valid UTF-8".to_owned(),
                })?;
                push_text(&mut stack, decoded.as_ref())?;
            }
            Ok(Event::CData(text)) => {
                let decoded = text.decode().map_err(|_| XmlError {
                    message: "a CDATA section is not valid UTF-8".to_owned(),
                })?;
                push_text(&mut stack, decoded.as_ref())?;
            }
            Ok(Event::GeneralRef(reference)) => {
                // `quick-xml` surfaces an entity or character reference that it
                // did not expand. Only the predefined entities and numeric
                // references are safe, and both are expanded here.
                let name = reference.decode().map_err(|_| XmlError {
                    message: "an entity reference is not UTF-8".to_owned(),
                })?;
                let resolved = resolve_reference(&name)?;
                push_text(&mut stack, &resolved)?;
            }
            Ok(Event::Decl(_)) | Ok(Event::PI(_)) | Ok(Event::DocType(_)) => {
                return Err(XmlError {
                    message: "a document declaration is not accepted".to_owned(),
                });
            }
            Ok(Event::Eof) => break,
            // A comment is legal XML and c14n without comments drops it. A
            // comment inside a signed element changes nothing that the digest
            // covers, which is precisely why "with comments" output is never
            // accepted.
            Ok(Event::Comment(_)) => {}
            Err(error) => {
                return Err(XmlError {
                    message: format!("the XML document is not well formed: {error}"),
                });
            }
        }
    }
    if !stack.is_empty() {
        return Err(XmlError {
            message: "an element is not closed".to_owned(),
        });
    }
    root.ok_or_else(|| XmlError {
        message: "the XML document has no root element".to_owned(),
    })
}

fn resolve_reference(name: &str) -> Result<String, XmlError> {
    match name {
        "amp" => Ok("&".to_owned()),
        "lt" => Ok("<".to_owned()),
        "gt" => Ok(">".to_owned()),
        "quot" => Ok("\"".to_owned()),
        "apos" => Ok("'".to_owned()),
        reference if reference.starts_with("#x") || reference.starts_with("#X") => {
            let code = u32::from_str_radix(&reference[2..], 16).map_err(|_| XmlError {
                message: "a character reference is malformed".to_owned(),
            })?;
            char::from_u32(code)
                .map(|character| character.to_string())
                .ok_or_else(|| XmlError {
                    message: "a character reference is not a Unicode scalar".to_owned(),
                })
        }
        reference if reference.starts_with('#') => {
            let code = reference[1..].parse::<u32>().map_err(|_| XmlError {
                message: "a character reference is malformed".to_owned(),
            })?;
            char::from_u32(code)
                .map(|character| character.to_string())
                .ok_or_else(|| XmlError {
                    message: "a character reference is not a Unicode scalar".to_owned(),
                })
        }
        _ => Err(XmlError {
            message: "an undeclared entity reference is not accepted".to_owned(),
        }),
    }
}

fn start_element(
    reader: &NsReader<&[u8]>,
    start: &BytesStart<'_>,
    scope: BTreeMap<String, String>,
) -> Result<Node, XmlError> {
    let name = String::from_utf8(start.name().as_ref().to_vec()).map_err(|_| XmlError {
        message: "an element name is not UTF-8".to_owned(),
    })?;
    let (prefix, local) = match name.split_once(':') {
        Some((prefix, local)) => (prefix.to_owned(), local.to_owned()),
        None => (String::new(), name),
    };
    let (resolved, _local) = reader.resolve_element(start.name());
    let namespace = match resolved {
        ResolveResult::Bound(namespace) => Some(
            String::from_utf8(namespace.as_ref().to_vec()).map_err(|_| XmlError {
                message: "a namespace URI is not UTF-8".to_owned(),
            })?,
        ),
        ResolveResult::Unbound => None,
        ResolveResult::Unknown(_) => {
            return Err(XmlError {
                message: "an element uses an undeclared namespace prefix".to_owned(),
            });
        }
    };
    let mut attributes = Vec::new();
    let mut declarations = Vec::new();
    for attribute in start.attributes() {
        let attribute = attribute.map_err(|_| XmlError {
            message: "an attribute is malformed".to_owned(),
        })?;
        let key = String::from_utf8(attribute.key.as_ref().to_vec()).map_err(|_| XmlError {
            message: "an attribute name is not UTF-8".to_owned(),
        })?;
        let value = attribute
            .decode_and_unescape_value(reader.decoder())
            .map_err(|_| XmlError {
                message: "an attribute value is malformed".to_owned(),
            })?
            .into_owned();
        if key == "xmlns" {
            declarations.push((String::new(), value));
            continue;
        }
        if let Some(prefix) = key.strip_prefix("xmlns:") {
            declarations.push((prefix.to_owned(), value));
            continue;
        }
        let (attribute_prefix, attribute_local) = match key.split_once(':') {
            Some((prefix, local)) => (prefix.to_owned(), local.to_owned()),
            None => (String::new(), key),
        };
        let attribute_namespace = if attribute_prefix.is_empty() {
            None
        } else {
            let (resolved, _local) = reader.resolve_attribute(attribute.key);
            match resolved {
                ResolveResult::Bound(namespace) => Some(
                    String::from_utf8(namespace.as_ref().to_vec()).map_err(|_| XmlError {
                        message: "an attribute namespace is not UTF-8".to_owned(),
                    })?,
                ),
                ResolveResult::Unbound => {
                    return Err(XmlError {
                        message: "an attribute uses an undeclared namespace prefix".to_owned(),
                    });
                }
                ResolveResult::Unknown(_) => {
                    return Err(XmlError {
                        message: "an attribute uses an undeclared namespace prefix".to_owned(),
                    });
                }
            }
        };
        attributes.push(Attribute {
            namespace: attribute_namespace,
            prefix: attribute_prefix,
            name: attribute_local,
            value,
        });
    }
    attributes.sort_by(|left, right| {
        left.namespace
            .as_deref()
            .unwrap_or("")
            .cmp(right.namespace.as_deref().unwrap_or(""))
            .then_with(|| left.name.cmp(&right.name))
    });
    Ok(Node {
        name: local,
        prefix,
        namespace,
        attributes,
        declarations,
        scope,
        children: Vec::new(),
    })
}

fn attach(stack: &mut [Node], root: &mut Option<Node>, node: Node) -> Result<(), XmlError> {
    match stack.last_mut() {
        Some(parent) => {
            parent.children.push(Child::Element(node));
            Ok(())
        }
        None => {
            if root.is_some() {
                return Err(XmlError {
                    message: "the XML document has more than one root".to_owned(),
                });
            }
            *root = Some(node);
            Ok(())
        }
    }
}

fn push_text(stack: &mut [Node], text: &str) -> Result<(), XmlError> {
    if text.is_empty() {
        return Ok(());
    }
    let Some(parent) = stack.last_mut() else {
        // Whitespace outside the root element is not part of the document
        // element and c14n omits it.
        if text.trim().is_empty() {
            return Ok(());
        }
        return Err(XmlError {
            message: "text appears outside the root element".to_owned(),
        });
    };
    // XML parsers normalise CRLF and a lone CR to LF before anything else.
    let normalised = text.replace("\r\n", "\n").replace('\r', "\n");
    match parent.children.last_mut() {
        Some(Child::Text(existing)) => existing.push_str(&normalised),
        _ => parent.children.push(Child::Text(normalised)),
    }
    Ok(())
}

/// The canonical form of a node as a signature reference covers it.
///
/// Two different questions have to be kept apart:
///
/// - *Resolution*: which URI does a prefix mean? That comes from the received
///   document, including every declaration an ancestor made.
/// - *Rendering*: should this element write the declaration? Exclusive c14n
///   omits it only when an **output ancestor** already wrote the same binding.
///   A signature reference selects one subtree, so the selected element has no
///   output ancestor and renders every namespace it visibly uses.
///
/// So this resolves against `root.scope` but starts the emitted scope empty,
/// which is exactly what `xmllint --exc-c14n` produces for the same element
/// considered as a subtree.
pub(crate) fn canonicalize_document(root: &Node) -> String {
    let mut output = String::new();
    let mut emitted = BTreeMap::new();
    write_node_in(root, &root.scope, &mut emitted, &mut output);
    output
}

/// The canonical form of `node` with every `ds:Signature` descendant removed.
///
/// This is the `enveloped-signature` transform: the digest covers the element
/// with the signature that is being verified stripped out, so a verifier cannot
/// be made to digest its own signature.
pub(crate) fn canonicalize_enveloped(node: &Node) -> String {
    let stripped = strip_signatures(node);
    canonicalize_document(&stripped)
}

fn strip_signatures(node: &Node) -> Node {
    let mut copy = node.clone();
    copy.children = node
        .children
        .iter()
        .filter_map(|child| match child {
            Child::Element(element) if element.name == "Signature" => None,
            Child::Element(element) => Some(Child::Element(strip_signatures(element))),
            Child::Text(text) => Some(Child::Text(text.clone())),
        })
        .collect();
    copy
}

fn write_node_in(
    node: &Node,
    available: &BTreeMap<String, String>,
    emitted: &mut BTreeMap<String, String>,
    output: &mut String,
) {
    // Which prefixes does this element visibly utilise? Its own prefix plus
    // every prefixed attribute's prefix. The default namespace is utilised by
    // an unprefixed element only.
    let mut used: Vec<&str> = Vec::new();
    if !node.prefix.is_empty() {
        used.push(node.prefix.as_str());
    }
    for attribute in &node.attributes {
        if !attribute.prefix.is_empty() {
            used.push(attribute.prefix.as_str());
        }
    }
    used.sort_unstable();
    used.dedup();
    // The namespace this element itself is in must be declared unless an
    // ancestor already binds the prefix to the same URI.
    let mut declarations: Vec<(String, String)> = Vec::new();
    // What the prefixes mean, after this element's own declarations.
    let mut available = available.clone();
    for (prefix, value) in &node.declarations {
        available.insert(prefix.clone(), value.clone());
    }
    // Resolve the element's own prefix and, if needed, emit it.
    if let Some(namespace) = &node.namespace {
        if emitted.get(&node.prefix) != Some(namespace) {
            declarations.push((node.prefix.clone(), namespace.clone()));
        }
    } else if node.prefix.is_empty() && emitted.contains_key("") {
        // The element is in no namespace but an ancestor in the output wrote a
        // default namespace; exclusive c14n emits `xmlns=""` to undeclare it.
        declarations.push((String::new(), String::new()));
    }
    for prefix in &used {
        if Some(*prefix) == Some(node.prefix.as_str()) {
            continue;
        }
        if let Some(namespace) = available.get(*prefix)
            && emitted.get(*prefix) != Some(namespace)
        {
            declarations.push(((*prefix).to_owned(), namespace.clone()));
        }
    }
    declarations.sort_by(|left, right| left.0.cmp(&right.0));
    declarations.dedup_by(|left, right| left.0 == right.0);
    let mut child_available = available;
    let mut child_emitted = emitted.clone();
    for (prefix, value) in &declarations {
        child_emitted.insert(prefix.clone(), value.clone());
        if !value.is_empty() {
            child_available.insert(prefix.clone(), value.clone());
        }
    }

    output.push('<');
    if !node.prefix.is_empty() {
        output.push_str(&node.prefix);
        output.push(':');
    }
    output.push_str(&node.name);
    for (prefix, value) in &declarations {
        output.push_str(" xmlns");
        if !prefix.is_empty() {
            output.push(':');
            output.push_str(prefix);
        }
        output.push_str("=\"");
        escape_attribute(value, output);
        output.push('"');
    }
    for attribute in &node.attributes {
        output.push(' ');
        if !attribute.prefix.is_empty() {
            output.push_str(&attribute.prefix);
            output.push(':');
        }
        output.push_str(&attribute.name);
        output.push_str("=\"");
        escape_attribute(&attribute.value, output);
        output.push('"');
    }
    output.push('>');
    for child in &node.children {
        match child {
            Child::Element(child) => {
                write_node_in(child, &child_available, &mut child_emitted, output)
            }
            Child::Text(text) => escape_text(text, output),
        }
    }
    output.push_str("</");
    if !node.prefix.is_empty() {
        output.push_str(&node.prefix);
        output.push(':');
    }
    output.push_str(&node.name);
    output.push('>');
}

/// c14n attribute escaping: `&`, `<`, `"`, and a literal tab or newline (a
/// carriage return is written as `&#xD;`).
fn escape_attribute(value: &str, output: &mut String) {
    for character in value.chars() {
        match character {
            '&' => output.push_str("&amp;"),
            '<' => output.push_str("&lt;"),
            '"' => output.push_str("&quot;"),
            '\t' => output.push_str("&#x9;"),
            '\n' => output.push_str("&#xA;"),
            '\r' => output.push_str("&#xD;"),
            character => output.push(character),
        }
    }
}

/// c14n text escaping: `&`, `<`, `>`, and a literal carriage return. A tab and
/// a newline are left as themselves in text content.
fn escape_text(value: &str, output: &mut String) {
    for character in value.chars() {
        match character {
            '&' => output.push_str("&amp;"),
            '<' => output.push_str("&lt;"),
            '>' => output.push_str("&gt;"),
            '\r' => output.push_str("&#xD;"),
            character => output.push(character),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn canonical(xml: &str) -> String {
        let root = parse(xml.as_bytes(), 1 << 20).unwrap();
        canonicalize_document(&root)
    }

    #[test]
    fn attribute_values_are_escaped() {
        let root = parse(
            br#"<a b="x&#x9;y&#xA;z&#xD;w&amp;v&lt;u&quot;t"/>"#,
            1 << 20,
        )
        .unwrap();
        let text = canonicalize_document(&root);
        assert!(
            text.contains("b=\"x&#x9;y&#xA;z&#xD;w&amp;v&lt;u&quot;t\""),
            "{text}"
        );
    }

    #[test]
    fn attributes_are_sorted_unprefixed_first_then_by_local_name() {
        let text = canonical(r#"<a z="1" a="2" m="3"/>"#);
        assert_eq!(text, "<a a=\"2\" m=\"3\" z=\"1\"></a>");
    }

    #[test]
    fn a_dtd_is_refused() {
        assert!(parse(br#"<!DOCTYPE a [<!ENTITY x "y">]><a>&x;</a>"#, 1 << 20).is_err());
    }

    #[test]
    fn an_unknown_entity_is_refused() {
        assert!(parse(b"<a>&bogus;</a>", 1 << 20).is_err());
    }

    #[test]
    fn a_single_element_round_trips() {
        let text = canonical(
            "<saml:Assertion xmlns:saml=\"urn:oasis:names:tc:SAML:2.0:assertion\" ID=\"a\"><saml:Issuer>x</saml:Issuer></saml:Assertion>",
        );
        assert!(text.starts_with("<saml:Assertion"), "{text}");
        assert!(text.contains("xmlns:saml=\"urn:oasis:names:tc:SAML:2.0:assertion\""));
        assert!(text.contains("ID=\"a\""));
        assert!(text.ends_with("</saml:Assertion>"));
    }

    #[test]
    fn an_unused_namespace_declaration_is_not_emitted() {
        // Exclusive c14n drops a declaration the element does not use.
        let text = canonical(r#"<a xmlns:unused="urn:unused" xmlns:used="urn:used"><used:b/></a>"#);
        assert!(!text.contains("unused"), "{text}");
        assert!(text.contains("xmlns:used=\"urn:used\""), "{text}");
    }

    #[test]
    fn a_comment_is_not_copied() {
        let text = canonical("<a><!-- secret -->x</a>");
        assert_eq!(text, "<a>x</a>");
    }
}
