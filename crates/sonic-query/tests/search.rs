//! Search application features through SonicQL: highlighting, snippets,
//! suggestions, synonyms, percolation, pinning, and runtime values.

use std::collections::BTreeMap;
use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::Database;
use sonic_query::search::{
    HighlightOptions, PercolateQuery, Pin, Synonyms, highlight, matches_clauses, percolate,
    pin_rows, suggest,
};
use tempfile::TempDir;

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn run(database: &Database, source: &str) -> sonic_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn fixture(database: &Database) {
    run(
        database,
        "create collection articles { id: u64 primary, title: string(80), body: text, \
         views: u32 }",
    );
    run(
        database,
        r#"articles | insert [
            { id: 1, title: "Rust and databases", body: "A database engine written in Rust", views: 10 },
            { id: 2, title: "Automobile repair", body: "How to fix a car engine", views: 3 },
            { id: 3, title: "Cooking", body: "Bread and butter", views: 7 }
        ]"#,
    );
}

fn strings(result: &sonic_query::QueryResult, column: &str) -> Vec<String> {
    result
        .column(column)
        .unwrap()
        .into_iter()
        .map(|value| match value {
            Value::String(text) | Value::Text(text) => text.to_string(),
            other => panic!("unexpected {other:?}"),
        })
        .collect()
}

#[test]
fn highlight_marks_the_matching_terms_in_a_query() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    let result = run(
        &database,
        r#"articles | where id == 1 | pick title, highlight(body, "rust engine") as highlighted"#,
    );
    assert_eq!(
        strings(&result, "highlighted"),
        ["A database <em>engine</em> written in <em>Rust</em>"]
    );
}

#[test]
fn highlight_accepts_a_custom_markup() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    let result = run(
        &database,
        r#"articles | where id == 1 | pick highlight(body, "rust", "[", "]") as highlighted"#,
    );
    assert_eq!(
        strings(&result, "highlighted"),
        ["A database engine written in [Rust]"]
    );
}

#[test]
fn highlight_of_a_non_matching_query_is_the_text_unchanged() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    let result = run(
        &database,
        r#"articles | where id == 1 | pick highlight(body, "zebra") as highlighted"#,
    );
    assert_eq!(
        strings(&result, "highlighted"),
        ["A database engine written in Rust"]
    );
}

#[test]
fn a_snippet_is_bounded_and_starts_at_the_match() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection notes { id: u64 primary, body: text }",
    );
    run(
        &database,
        r#"notes | insert { id: 1, body: "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda mu nu xi omicron pi rho sigma tau" }"#,
    );
    let result = run(
        &database,
        r#"notes | pick snippet(body, "lambda", 40) as snippet"#,
    );
    let snippet = &strings(&result, "snippet")[0];
    assert!(snippet.contains("<em>lambda</em>"), "unexpected: {snippet}");
    assert!(snippet.len() <= 40 + 9, "not bounded: {snippet}");
    assert!(
        !snippet.starts_with("alpha"),
        "the window did not move to the match: {snippet}"
    );
}

#[test]
fn highlight_rejects_a_non_text_argument() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    let error = database
        .execute(r#"articles | pick highlight(views, "rust")"#)
        .expect_err("a number is not a text");
    assert!(
        format!("{error}").contains("string") || format!("{error}").contains("text"),
        "unexpected: {error}"
    );
}

#[test]
fn highlight_is_available_through_sql_too() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    let result = database
        .execute_sql("select highlight(body, 'bread') as marked from articles where id = 3")
        .unwrap();
    assert_eq!(strings(&result, "marked"), ["<em>Bread</em> and butter"]);
}

#[test]
fn suggestions_complete_from_a_real_corpus() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    let result = run(&database, "articles | pick body");
    let bodies: Vec<String> = strings(&result, "body");
    let suggestions = suggest(bodies.iter().map(String::as_str), "e", 5);
    assert!(!suggestions.is_empty());
    assert!(
        suggestions
            .iter()
            .all(|suggestion| suggestion.term.starts_with('e')),
        "unexpected: {suggestions:?}"
    );
    let terms: Vec<_> = suggestions.iter().map(|s| s.term.as_str()).collect();
    assert!(terms.contains(&"engine"), "unexpected: {terms:?}");
    // `engine` appears in two documents, so it ranks above a term in one.
    assert_eq!(suggestions[0].term, "engine");
    assert_eq!(suggestions[0].occurrences, 2);
}

#[test]
fn synonyms_make_a_query_find_an_equivalent() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    let synonyms = Synonyms::parse("car => automobile").unwrap();
    let clauses = synonyms.clauses("car engine");

    let result = run(&database, "articles | pick body");
    let bodies: Vec<String> = strings(&result, "body");
    let matched: Vec<usize> = bodies
        .iter()
        .enumerate()
        .filter(|(_, body)| matches_clauses(body, &clauses))
        .map(|(index, _)| index)
        .collect();
    assert_eq!(
        matched,
        [1],
        "the synonym expands `car` to `automobile`, but `car` itself is also allowed"
    );
    assert_eq!(synonyms.expand("car"), ["car", "automobile"]);
}

#[test]
fn a_synonym_does_not_widen_a_query_beyond_its_clauses() {
    let synonyms = Synonyms::parse("car => automobile").unwrap();
    let clauses = synonyms.clauses("car engine");
    assert!(matches_clauses("an automobile engine", &clauses));
    assert!(matches_clauses("a car engine", &clauses));
    assert!(!matches_clauses("an automobile", &clauses));
    assert!(!matches_clauses("an engine", &clauses));
}

#[test]
fn percolation_finds_the_stored_queries_a_document_matches() {
    let mut queries = BTreeMap::new();
    queries.insert(10u64, PercolateQuery::all("rust database"));
    queries.insert(20u64, PercolateQuery::any("cooking bread"));
    queries.insert(30u64, PercolateQuery::all("automobile"));
    let matched = percolate(&queries, "A database engine written in Rust");
    assert_eq!(matched, [10]);
    let matched = percolate(&queries, "How to fix a car engine");
    assert!(matched.is_empty(), "`automobile` is not `car`");
}

#[test]
fn pinning_reorders_a_real_result() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    let result = run(&database, "articles | sort views desc | pick id, views");
    let mut rows = result.rows.clone();
    assert_eq!(
        rows.iter().map(|row| row[0].clone()).collect::<Vec<_>>(),
        [Value::U64(1), Value::U64(3), Value::U64(2)]
    );
    let pins = vec![Pin {
        position: 0,
        key: vec![Value::U64(2)],
    }];
    pin_rows(&mut rows, &pins, &[0]);
    assert_eq!(
        rows.iter().map(|row| row[0].clone()).collect::<Vec<_>>(),
        [Value::U64(2), Value::U64(1), Value::U64(3)]
    );
}

#[test]
fn a_runtime_value_is_computed_from_a_stored_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    fixture(&database);
    // The ordinary expression language already computes from a row; this
    // proves a search result can carry a derived value beside the stored one.
    let result = run(
        &database,
        "articles | sort views desc | pick title, views * 2 as popularity",
    );
    run(
        &database,
        "create collection derived { id: u64 primary, score: u32 }",
    );
    let _ = result;
    let result = run(&database, "articles | pick title, views * 2 as popularity");
    assert_eq!(
        result.column("popularity").unwrap(),
        [Value::I64(20), Value::I64(6), Value::I64(14)]
    );
}

#[test]
fn highlighting_a_document_is_the_same_answer_as_the_library() {
    let text = "The quick brown fox jumps over the lazy dog";
    let library = highlight(text, "fox dog", &HighlightOptions::default()).unwrap();
    assert_eq!(
        library,
        "The quick brown <em>fox</em> jumps over the lazy <em>dog</em>"
    );
}
