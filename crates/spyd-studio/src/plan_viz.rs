//! Visual parser for SpydDB `explain` and `explain analyze` output.

/// High-level execution operator category for visual badging in the Plan Explorer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorKind {
    Scan,
    IndexScan,
    Columnar,
    Filter,
    Join,
    Aggregate,
    Sort,
    Window,
    Project,
    Estimate,
    Other,
}

impl OperatorKind {
    pub fn label(self) -> &'static str {
        match self {
            OperatorKind::Scan => "SCAN",
            OperatorKind::IndexScan => "INDEX",
            OperatorKind::Columnar => "COLUMNAR",
            OperatorKind::Filter => "FILTER",
            OperatorKind::Join => "JOIN",
            OperatorKind::Aggregate => "AGG",
            OperatorKind::Sort => "SORT",
            OperatorKind::Window => "WINDOW",
            OperatorKind::Project => "PROJECT",
            OperatorKind::Estimate => "COST",
            OperatorKind::Other => "STEP",
        }
    }
}

/// One parsed node in an `explain` / `explain analyze` plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanNode {
    pub depth: usize,
    pub kind: OperatorKind,
    pub headline: String,
    pub raw_line: String,
}

/// Parse SpydDB's `explain` text lines into structured plan nodes.
pub fn parse_plan_lines(lines: &[String]) -> Vec<PlanNode> {
    let mut nodes = Vec::new();
    for raw in lines {
        for subline in raw.lines() {
            if subline.trim().is_empty() {
                continue;
            }
            let leading_spaces = subline.bytes().take_while(|b| *b == b' ').count();
            let depth = leading_spaces / 2;
            let trimmed = subline.trim();
            let lower = trimmed.to_ascii_lowercase();
            let kind = classify_operator(&lower);
            nodes.push(PlanNode {
                depth,
                kind,
                headline: trimmed.to_owned(),
                raw_line: subline.to_owned(),
            });
        }
    }
    nodes
}

fn classify_operator(lower: &str) -> OperatorKind {
    if lower.starts_with("estimate:") || lower.contains("costed keeps") {
        OperatorKind::Estimate
    } else if lower.contains("index") {
        OperatorKind::IndexScan
    } else if lower.contains("columnar") || lower.contains("column ") {
        OperatorKind::Columnar
    } else if lower.contains("join") {
        OperatorKind::Join
    } else if lower.contains("window") {
        OperatorKind::Window
    } else if lower.contains("agg") || lower.contains("group") || lower.contains("count") {
        OperatorKind::Aggregate
    } else if lower.contains("sort") || lower.contains("top") {
        OperatorKind::Sort
    } else if lower.contains("filter") || lower.contains("where") {
        OperatorKind::Filter
    } else if lower.contains("pick") || lower.contains("project") {
        OperatorKind::Project
    } else if lower.contains("scan") || lower.contains("probe") {
        OperatorKind::Scan
    } else {
        OperatorKind::Other
    }
}
