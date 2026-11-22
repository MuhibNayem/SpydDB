//! A dependency-free JSON writer for the benchmark result documents.
//!
//! Each benchmark prints one compact JSON document when it is given `--json`,
//! and `scripts/bench_report.py` reads that document instead of parsing the
//! human report. The writer covers exactly the value shapes the harness emits
//! and escapes text according to RFC 8259.

/// A JSON value.
#[derive(Debug, Clone, PartialEq)]
pub enum Json {
    /// The `null` literal.
    Null,
    /// A boolean.
    Bool(bool),
    /// A non-negative integer.
    Integer(u64),
    /// A real number, rendered with three decimals.
    Real(f64),
    /// A string.
    Text(String),
    /// An array of values.
    Array(Vec<Json>),
    /// An object with statically named members, in insertion order.
    Object(Vec<(&'static str, Json)>),
}

impl Json {
    /// A string value.
    pub fn text(text: impl Into<String>) -> Self {
        Self::Text(text.into())
    }

    /// Render the value as compact JSON.
    ///
    /// A real number that is not finite has no JSON representation, so it is
    /// written as `null` rather than as an invalid token.
    pub fn render(&self) -> String {
        let mut output = String::new();
        self.write(&mut output);
        output
    }

    fn write(&self, output: &mut String) {
        match self {
            Self::Null => output.push_str("null"),
            Self::Bool(value) => output.push_str(if *value { "true" } else { "false" }),
            Self::Integer(value) => output.push_str(&value.to_string()),
            Self::Real(value) => {
                if !value.is_finite() {
                    output.push_str("null");
                    return;
                }
                // Six decimals is enough for a sub-millisecond duration and for
                // a throughput figure, and trimming keeps a whole number from
                // rendering as `42.000000`.
                let mut text = format!("{value:.6}");
                while text.ends_with('0') {
                    text.pop();
                }
                if text.ends_with('.') {
                    text.pop();
                }
                output.push_str(if text == "-0" { "0" } else { &text });
            }
            Self::Text(text) => write_text(output, text),
            Self::Array(items) => {
                output.push('[');
                for (index, item) in items.iter().enumerate() {
                    if index > 0 {
                        output.push(',');
                    }
                    item.write(output);
                }
                output.push(']');
            }
            Self::Object(members) => {
                output.push('{');
                for (index, (name, value)) in members.iter().enumerate() {
                    if index > 0 {
                        output.push(',');
                    }
                    write_text(output, name);
                    output.push(':');
                    value.write(output);
                }
                output.push('}');
            }
        }
    }
}

/// Append `text` as a quoted JSON string.
fn write_text(output: &mut String, text: &str) {
    output.push('"');
    for character in text.chars() {
        match character {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            '\u{08}' => output.push_str("\\b"),
            '\u{0c}' => output.push_str("\\f"),
            control if control < '\u{20}' => {
                output.push_str(&format!("\\u{:04x}", u32::from(control)));
            }
            other => output.push(other),
        }
    }
    output.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_documents_use_compact_syntax() {
        let document = Json::Object(vec![
            ("name", Json::text("ycsb_like")),
            ("official", Json::Bool(false)),
            ("samples", Json::Array(vec![Json::Integer(1), Json::Null])),
            (
                "latency",
                Json::Object(vec![("p50_ns", Json::Integer(120))]),
            ),
        ]);
        assert_eq!(
            document.render(),
            r#"{"name":"ycsb_like","official":false,"samples":[1,null],"latency":{"p50_ns":120}}"#
        );
    }

    #[test]
    fn text_is_escaped() {
        let document = Json::text("a\"b\\c\nd\te\u{1}");
        assert_eq!(document.render(), r#""a\"b\\c\nd\te\u0001""#);
    }

    #[test]
    fn non_finite_reals_become_null() {
        assert_eq!(Json::Real(f64::NAN).render(), "null");
        assert_eq!(Json::Real(f64::INFINITY).render(), "null");
        assert_eq!(Json::Real(-f64::INFINITY).render(), "null");
    }

    #[test]
    fn reals_keep_six_decimals_and_trim_trailing_zeros() {
        assert_eq!(Json::Real(1.5).render(), "1.5");
        assert_eq!(Json::Real(42.0).render(), "42");
        assert_eq!(Json::Real(0.000_423_1).render(), "0.000423");
        assert_eq!(Json::Real(15_213.676_138_2).render(), "15213.676138");
        assert_eq!(Json::Real(0.0).render(), "0");
    }

    #[test]
    fn empty_containers_render() {
        assert_eq!(Json::Array(Vec::new()).render(), "[]");
        assert_eq!(Json::Object(Vec::new()).render(), "{}");
    }
}
