//! Compiler-exact SpydQL syntax highlighting and live diagnostics.
//!
//! Uses `spyd_query::lexer::tokenize` and `spyd_query::parse` directly so
//! highlighting and syntax error feedback never drift from SpydDB's real grammar.

use egui::text::LayoutJob;
use egui::{Color32, FontId, TextFormat};
use spyd_query::{TokenKind, parse, tokenize};

use crate::theme::Palette;

/// Live syntax diagnostic for the active query editor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveDiagnostic {
    pub is_ok: bool,
    pub message: String,
}

/// Check the syntax of a SpydQL statement without executing it.
pub fn check_syntax(source: &str) -> Option<LiveDiagnostic> {
    let trimmed = source.trim();
    if trimmed.is_empty() {
        return None;
    }
    match parse(trimmed) {
        Ok(_) => Some(LiveDiagnostic {
            is_ok: true,
            message: "Valid SpydQL syntax".to_owned(),
        }),
        Err(err) => Some(LiveDiagnostic {
            is_ok: false,
            message: err.to_string(),
        }),
    }
}

/// Build an egui [`LayoutJob`] with compiler-exact SpydQL highlighting.
pub fn highlight_spydql(source: &str, palette: &Palette, wrap_width: f32) -> LayoutJob {
    let mut job = LayoutJob::default();
    job.wrap.max_width = wrap_width;
    let font = FontId::monospace(13.5);

    if source.is_empty() {
        return job;
    }

    match tokenize(source) {
        Ok(tokens) => {
            let mut cursor = 0usize;
            for token in tokens {
                if token.kind == TokenKind::End {
                    break;
                }
                let start = token.span.start.min(source.len());
                let end = token.span.end.min(source.len());
                if start > cursor {
                    append_trivia(&mut job, &source[cursor..start], palette, &font);
                }
                if end > start {
                    let color = color_for_token(&token.kind, palette);
                    append_span(&mut job, &source[start..end], color, &font);
                }
                cursor = end;
            }
            if cursor < source.len() {
                append_trivia(&mut job, &source[cursor..], palette, &font);
            }
        }
        Err(_) => {
            // While typing an unclosed string or comment, fall back gracefully
            // to a fast line-level scan so the editor never flickers.
            fallback_highlight(&mut job, source, palette, &font);
        }
    }

    job
}

fn color_for_token(kind: &TokenKind, p: &Palette) -> Color32 {
    match kind {
        TokenKind::Keyword(_) => p.syn_keyword,
        TokenKind::Pipe => p.syn_pipe,
        TokenKind::String(_) => p.syn_string,
        TokenKind::Integer(_) | TokenKind::Number(_) | TokenKind::Duration(_) => p.syn_number,
        TokenKind::Parameter(_) => p.syn_param,
        TokenKind::Identifier { name, quoted } => {
            if *quoted {
                p.teal
            } else if is_contextual_keyword(name) {
                p.syn_keyword
            } else {
                p.syn_ident
            }
        }
        TokenKind::Equal
        | TokenKind::NotEqual
        | TokenKind::Less
        | TokenKind::LessEqual
        | TokenKind::Greater
        | TokenKind::GreaterEqual
        | TokenKind::Assign
        | TokenKind::Plus
        | TokenKind::Minus
        | TokenKind::Star
        | TokenKind::Slash
        | TokenKind::Percent => p.syn_operator,
        _ => p.text_secondary,
    }
}

/// Contextual keywords recognized by SpydQL's parser (e.g. `system`, `stats`, `analyze`, `primary`).
fn is_contextual_keyword(word: &str) -> bool {
    matches!(
        word.to_ascii_lowercase().as_str(),
        "system"
            | "stats"
            | "queries"
            | "active"
            | "analyze"
            | "count"
            | "sum"
            | "avg"
            | "min"
            | "max"
            | "primary"
            | "not_null"
            | "unique"
            | "encrypted"
            | "auto_increment"
            | "schemaless"
            | "store"
            | "column"
            | "using"
            | "partition"
            | "range"
            | "list"
            | "hash"
            | "drop"
            | "alter"
            | "view"
            | "materialized"
            | "refresh"
            | "begin"
            | "commit"
            | "rollback"
            | "savepoint"
            | "role"
            | "grant"
            | "revoke"
            | "deny"
            | "returning"
            | "desc"
            | "asc"
            | "timeseries"
            | "bucket"
            | "hint"
            | "sequence"
            | "function"
            | "procedure"
            | "trigger"
            | "call"
            | "union"
            | "intersect"
            | "except"
            | "with"
    )
}

fn append_trivia(job: &mut LayoutJob, text: &str, p: &Palette, font: &FontId) {
    let mut i = 0;
    let bytes = text.as_bytes();
    while i < bytes.len() {
        if bytes[i..].starts_with(b"--") {
            let start = i;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            append_span(job, &text[start..i], p.syn_comment, font);
        } else if bytes[i..].starts_with(b"/*") {
            let start = i;
            i += 2;
            while i + 1 < bytes.len() && &bytes[i..i + 2] != b"*/" {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            append_span(job, &text[start..i], p.syn_comment, font);
        } else {
            let start = i;
            while i < bytes.len()
                && !bytes[i..].starts_with(b"--")
                && !bytes[i..].starts_with(b"/*")
            {
                i += 1;
            }
            append_span(job, &text[start..i], p.text_primary, font);
        }
    }
}

fn fallback_highlight(job: &mut LayoutJob, source: &str, p: &Palette, font: &FontId) {
    for line in source.split_inclusive('\n') {
        if line.trim_start().starts_with("--") {
            append_span(job, line, p.syn_comment, font);
        } else {
            append_span(job, line, p.text_primary, font);
        }
    }
}

fn append_span(job: &mut LayoutJob, text: &str, color: Color32, font: &FontId) {
    job.append(
        text,
        0.0,
        TextFormat {
            font_id: font.clone(),
            color,
            ..Default::default()
        },
    );
}
