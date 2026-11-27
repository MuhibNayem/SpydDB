//! Comprehensive Elasticsearch-parity full-text search, global `search`,
//! `suggest`, ranking, highlighting, and security test suite.

use std::collections::BTreeSet;
use std::path::Path;

use spyd_core::SpydError;
use spyd_core::config::{SpydConfig, WalDurability};
use spyd_core::error::QueryError;
use spyd_core::types::datum::Value;
use spyd_query::security::Session;
use spyd_query::{Database, Keyring, QueryResult};
use tempfile::TempDir;

fn config(directory: &Path) -> SpydConfig {
    let mut cfg = SpydConfig::default();
    cfg.storage.data_dir = directory.to_path_buf();
    cfg.wal.durability = WalDurability::Async;
    cfg.memtable.max_size_bytes = 512 * 1024;
    cfg.buffer_pool.pool_size_pages = 256;
    cfg
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn run(db: &Database, sql: &str) -> QueryResult {
    db.execute(sql)
        .unwrap_or_else(|e| panic!("failed SQL:\n{sql}\nerror: {e}"))
}

fn run_as(db: &Database, session: &Session, sql: &str) -> QueryResult {
    db.execute_as(session, sql)
        .unwrap_or_else(|e| panic!("failed SQL for {}:\n{sql}\nerror: {e}", session.user()))
}

fn u64_col(result: &QueryResult, col: &str) -> Vec<u64> {
    result
        .column(col)
        .unwrap()
        .into_iter()
        .map(|v| match v {
            Value::U64(n) => n,
            Value::I64(n) => n as u64,
            other => panic!("expected integer, got {other:?}"),
        })
        .collect()
}

fn str_col(result: &QueryResult, col: &str) -> Vec<String> {
    result
        .column(col)
        .unwrap()
        .into_iter()
        .map(|v| match v {
            Value::Text(s) | Value::String(s) => s.to_string(),
            other => panic!("expected text, got {other:?}"),
        })
        .collect()
}

fn f64_col(result: &QueryResult, col: &str) -> Vec<f64> {
    result
        .column(col)
        .unwrap()
        .into_iter()
        .map(|v| match v {
            Value::F64(f) => f,
            Value::F32(f) => f64::from(f),
            other => panic!("expected float, got {other:?}"),
        })
        .collect()
}

fn explain_text(result: &QueryResult) -> String {
    result
        .rows
        .iter()
        .flat_map(|row| row.iter())
        .filter_map(|v| match v {
            Value::Text(s) | Value::String(s) => Some(s.as_ref()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn natural_stemming_and_diacritic_folding_work_indexed_and_scanned() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection idx_docs { id: u64 primary, body: text, index ft_body on body using fulltext }",
    );
    run(
        &db,
        "create collection raw_docs { id: u64 primary, body: text }",
    );
    let rows = r#"[
        { id: 1, body: "Distributed databases running analytics engines quickly" },
        { id: 2, body: "Café crème on the Straße near the Æther observatory" },
        { id: 3, body: "Connection pools and resilient indexing pipelines" },
        { id: 4, body: "Sourdough bread baking recipes" }
    ]"#;
    run(&db, &format!("idx_docs | insert {rows}"));
    run(&db, &format!("raw_docs | insert {rows}"));

    for query in [
        "database runs",
        "distribute engine",
        "cafe strasse aether",
        "connections indexed",
    ] {
        let idx_ids = u64_col(
            &run(
                &db,
                &format!(r#"idx_docs | where match(body, "{query}") | sort id | pick id"#),
            ),
            "id",
        );
        let raw_ids = u64_col(
            &run(
                &db,
                &format!(r#"raw_docs | where match(body, "{query}") | sort id | pick id"#),
            ),
            "id",
        );
        assert_eq!(idx_ids, raw_ids, "mismatch for query `{query}`");
        assert!(!idx_ids.is_empty(), "expected hits for `{query}`");
    }

    let explain = explain_text(&run(
        &db,
        r#"explain idx_docs | where match(body, "database runs") | pick id"#,
    ));
    assert!(
        explain.contains("full-text"),
        "expected full-text plan:\n{explain}"
    );
}

#[test]
fn phrase_and_proximity_search_respect_positions_and_slop() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection docs { id: u64 primary, body: text, index ft on body using fulltext }",
    );
    run(
        &db,
        r#"docs | insert [
            { id: 1, body: "The distributed storage engine processes queries" },
            { id: 2, body: "Distributed reliable storage engine design" },
            { id: 3, body: "Engine storage distributed in reverse order" },
            { id: 4, body: "Unrelated kitchen article" }
        ]"#,
    );

    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"docs | where match(body, "\"distributed storage\"") | sort id | pick id"#
            ),
            "id"
        ),
        vec![1]
    );
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"docs | where phrase_match(body, "distributed storage engine", 0) | sort id | pick id"#
            ),
            "id"
        ),
        vec![1]
    );
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"docs | where phrase_match(body, "distributed engine", 1) | sort id | pick id"#
            ),
            "id"
        ),
        vec![1]
    );
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"docs | where match(body, "\"distributed engine\"~2") | sort id | pick id"#
            ),
            "id"
        ),
        vec![1, 2]
    );

    let err = db
        .execute(r#"docs | where phrase_match(body, "a b", 99)"#)
        .unwrap_err();
    assert!(matches!(err, SpydError::Query(_)));
}

#[test]
fn fuzzy_prefix_boolean_boost_and_should_match() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection docs { id: u64 primary, body: text, index ft on body using fulltext }",
    );
    run(
        &db,
        r#"docs | insert [
            { id: 1, body: "Rust asynchronous runtime and storage engine" },
            { id: 2, body: "Rust legacy synchronous prototype" },
            { id: 3, body: "Database analytics benchmark suite" },
            { id: 4, body: "Vector graph hybrid search architecture" }
        ]"#,
    );

    // Damerau-Levenshtein transposition / edit distance 1 & 2 via skip-seek index
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"docs | where match(body, "asynchronuos~1") | pick id"#
            ),
            "id"
        ),
        vec![1]
    );
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"docs | where match(body, "asynchronuos~") | sort id | pick id"#
            ),
            "id"
        ),
        vec![1, 2]
    );
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"docs | where fuzzy_match(body, "archtecture", 1) | pick id"#
            ),
            "id"
        ),
        vec![4]
    );
    // Prefix wildcard
    assert_eq!(
        u64_col(
            &run(&db, r#"docs | where match(body, "analyt*") | pick id"#),
            "id"
        ),
        vec![3]
    );
    // Booleans + exclusion + parens
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"docs | where match(body, "(rust AND (engine OR prototype)) -legacy") | pick id"#
            ),
            "id"
        ),
        vec![1]
    );
    // should_match
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"docs | where should_match(body, "vector graph storage runtime", 2) | sort id | pick id"#
            ),
            "id"
        ),
        vec![1, 4]
    );
    // Boost affects BM25 ranking
    let boosted = u64_col(
        &run(
            &db,
            r#"docs | where match(body, "storage^10 OR vector^1") | sort -score(body, "storage^10 OR vector^1") | pick id"#,
        ),
        "id",
    );
    assert_eq!(boosted, vec![1, 4]);

    // Edit distance > 2 is rejected fail-closed
    assert!(
        db.execute(r#"docs | where fuzzy_match(body, "engine", 3)"#)
            .is_err()
    );
    assert!(
        db.execute(r#"docs | where should_match(body, "engine~3", 1)"#)
            .is_err()
    );
}

#[test]
fn multi_field_fulltext_index_mutations_and_nullable_fields() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection articles {
            id: u64 primary,
            title: string(120),
            subtitle: text,
            body: text,
            index ft_tb on (title, body) using fulltext
        }",
    );
    run(
        &db,
        r#"articles | insert [
            { id: 1, title: "Rust storage guide", subtitle: null, body: "Deep dive into memory safety" },
            { id: 2, title: "General notes", subtitle: "overview", body: "Mentioning rust once in body text" },
            { id: 3, title: "Rust null body item", subtitle: null, body: null }
        ]"#,
    );

    let ranked = run(
        &db,
        r#"articles | where multi_match("rust", title, 5.0, body, 1.0)
         | sort -multi_score("rust", title, 5.0, body, 1.0), id
         | pick id, multi_score("rust", title, 5.0, body, 1.0) as s"#,
    );
    let ids = u64_col(&ranked, "id");
    assert_eq!(ids.len(), 3);
    // Title matches with boost 5.0 must outrank body-only match with boost 1.0.
    assert!(ids[2] == 2, "expected doc 2 last: {ids:?}");

    // Mixed indexed (title) + unindexed (subtitle) falls back cleanly.
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"articles | where multi_match("overview", title, 2.0, subtitle, 1.0) | pick id"#
            ),
            "id"
        ),
        vec![2]
    );

    // Updates, deletes, and reindex keep postings consistent.
    run(
        &db,
        r#"articles | where id == 2 | set { body: "Mentioning golang instead" }"#,
    );
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"articles | where multi_match("rust", title, 5.0, body, 1.0) | sort id | pick id"#
            ),
            "id"
        ),
        vec![1, 3]
    );
    run(&db, "articles | where id == 3 | delete");
    run(&db, "reindex index ft_tb on articles");
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"articles | where multi_match("rust", title, 5.0, body, 1.0) | sort id | pick id"#
            ),
            "id"
        ),
        vec![1]
    );
}

#[test]
fn highlights_synonyms_rrf_and_hybrid_score_work_in_spydql_and_sql() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection items { id: u64 primary, body: text }",
    );
    run(
        &db,
        r#"items | insert [
            { id: 1, body: "Café analytics databases running reliably across distributed storage nodes" },
            { id: 2, body: "Automobile repair and vehicle maintenance handbook" }
        ]"#,
    );

    let res = run(
        &db,
        r#"items | sort id | pick
            highlight_natural(body, "cafe database run") as hn,
            snippet_natural(body, "database", 40) as sn,
            synonym_match(body, "car", "car => automobile") as syn,
            rrf(id, 3, 60) as rrf_s,
            hybrid_score(10.0, 0.8, 0.5) as hyb"#,
    );
    let hn = str_col(&res, "hn");
    let sn = str_col(&res, "sn");
    let hyb = f64_col(&res, "hyb");
    assert!(hn[0].contains("<em>Café</em>") && hn[0].contains("<em>databases</em>"));
    assert!(sn[0].contains("<em>databases</em>"));
    assert!((hyb[0] - (0.5 * (10.0 / 11.0) + 0.5 * 0.8)).abs() < 1e-9);
    let syn_vals = res.column("syn").unwrap();
    assert_eq!(syn_vals, vec![Value::Bool(false), Value::Bool(true)]);

    // Standard SQL syntax uses single quotes natively via sql.rs translator.
    let sql_res = db
        .execute_sql(
            "SELECT id, highlight_natural(body, 'run') AS h FROM items WHERE synonym_match(body, 'car', 'car => automobile') OR id = 1 ORDER BY id",
        )
        .unwrap();
    assert_eq!(u64_col(&sql_res, "id"), vec![1, 2]);
}

#[test]
fn global_search_and_suggest_with_wildcards_boost_and_compat() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection docs_api { id: u64 primary, title: string(80), body: text, index ft_api on (title, body) using fulltext }",
    );
    run(
        &db,
        "create collection docs_guide { id: u64 primary, title: string(80), body: text }",
    );
    // Literal collection named `search` must still work via pipeline syntax.
    run(
        &db,
        "create collection search { id: u64 primary, label: string(40) }",
    );
    run(
        &db,
        r#"docs_api | insert [
            { id: 1, title: "Rust Engine API", body: "Query interface documentation" },
            { id: 2, title: "Misc", body: "Mentioning rust storage databases" }
        ]"#,
    );
    run(
        &db,
        r#"docs_guide | insert [
            { id: 10, title: "Database Migration Guide", body: "Distributed rust databases guide" },
            { id: 11, title: "Other", body: "Rust and cloud storage" }
        ]"#,
    );
    run(
        &db,
        r#"search | insert { id: 99, label: "legacy collection named search" }"#,
    );

    // Collection literally named `search` continues to work cleanly.
    assert_eq!(u64_col(&run(&db, "search | pick id"), "id"), vec![99]);

    // Global cross-collection search with boost & pagination.
    let global = run(
        &db,
        r#"search "rust" in (docs_*) boost (title: 8.0, body: 1.0) take 3 skip 0"#,
    );
    let colls = str_col(&global, "collection");
    let ids = str_col(&global, "id");
    assert_eq!(colls.len(), 3);
    assert_eq!(
        ids[0], "1",
        "title boost should put docs_api id=1 first: {ids:?}"
    );
    let snippets = str_col(&global, "snippet");
    assert!(snippets[0].contains("<em>Rust</em>"));
    let docs_json = str_col(&global, "document");
    assert!(docs_json[0].contains("Rust Engine API"));

    // Cross-field min_match across title + body
    let min_res = run(
        &db,
        r#"search "rust interface storage" in (docs_api) min_match 2"#,
    );
    assert_eq!(
        str_col(&min_res, "id").into_iter().collect::<BTreeSet<_>>(),
        BTreeSet::from(["1".to_owned(), "2".to_owned()])
    );

    // Parameterized global search
    let param_res = db
        .execute_with(
            "search $1 in (docs_api, docs_guide) take 2",
            &[Value::Text("storage".into())],
        )
        .unwrap();
    assert_eq!(param_res.rows.len(), 2);

    // Suggest uses folded unstemmed terms (`database`, `databases`), never truncating to stem `databas`
    let sug = run(&db, r#"suggest "datab" in (docs_api, docs_guide) take 5"#);
    let terms = str_col(&sug, "term");
    assert!(
        terms.iter().any(|t| t == "database" || t == "databases"),
        "terms: {terms:?}"
    );
    assert!(
        !terms.iter().any(|t| t == "databas"),
        "stem leaked into suggest: {terms:?}"
    );
}

#[test]
fn global_search_and_suggest_enforce_rbac_field_grants_rls_masks_encryption_and_tenants() {
    let dir = TempDir::new().unwrap();
    let keyring_path = dir.path().join("keys.json");
    Keyring::generate().unwrap().save(&keyring_path).unwrap();
    let mut cfg = config(dir.path());
    cfg.security.column_encryption_enabled = true;
    cfg.security.master_key_path = Some(keyring_path.display().to_string());
    let db = Database::open(&cfg).unwrap();

    run(
        &db,
        "create collection public_docs {
            id: u64 primary,
            owner: string(40),
            title: string(80),
            internal_note: string(120),
            ssn: string(40) encrypted,
            index ft_pub on (title, internal_note) using fulltext
        }",
    );
    run(
        &db,
        "create collection classified {
            id: u64 primary,
            body: text,
            index ft_cls on body using fulltext
        }",
    );
    run(
        &db,
        "create role docs_reader { grant select on collection(public_docs) }",
    );
    run(
        &db,
        "create role title_only { grant select(id, title, owner) on collection(public_docs) }",
    );
    run(&db, "create role nobody {}");
    run(
        &db,
        r#"policy own_rows on public_docs { filter: session.user == row.owner mask internal_note: "REDACTED" }"#,
    );

    run(
        &db,
        r#"public_docs | insert [
            { id: 1, owner: "alice", title: "Public rocket blueprint", internal_note: "topsecret_alpha", ssn: "999-00-1111" },
            { id: 2, owner: "bob", title: "Public rocket secret", internal_note: "topsecret_beta", ssn: "888-00-2222" }
        ]"#,
    );
    run(
        &db,
        r#"classified | insert { id: 100, body: "rocket launch codes omega" }"#,
    );

    let alice = Session::new("alice", ["docs_reader"]);
    let title_bob = Session::new("bob", ["title_only"]);
    let unpriv = Session::new("nobody_user", ["nobody"]);

    // 1. Explicit unauthorized collection fails closed
    let denied = db
        .execute_as(&alice, r#"search "rocket" in (classified)"#)
        .unwrap_err();
    assert!(matches!(
        denied,
        SpydError::Query(QueryError::PermissionDenied(_))
    ));

    // 2. Unprivileged user with zero readable collections fails closed
    let denied_global = db.execute_as(&unpriv, r#"search "rocket""#).unwrap_err();
    assert!(
        matches!(
            denied_global,
            SpydError::Query(QueryError::PermissionDenied(_))
        ),
        "expected PermissionDenied, got: {denied_global:?}"
    );

    // 3. Unscoped search for alice skips `classified` and enforces RLS (`owner == alice`) + mask (`REDACTED`) + encrypted exclusion
    let res = run_as(&db, &alice, r#"search "rocket""#);
    assert_eq!(str_col(&res, "collection"), vec!["public_docs"]);
    assert_eq!(str_col(&res, "id"), vec!["1"]);
    let docs_json = str_col(&res, "document");
    assert!(
        !docs_json[0].contains("topsecret_alpha"),
        "mask leaked: {}",
        docs_json[0]
    );
    assert!(docs_json[0].contains("REDACTED"));
    assert!(
        !docs_json[0].contains("999-00-1111"),
        "encrypted leaked: {}",
        docs_json[0]
    );
    assert!(
        !docs_json[0].contains("\"ssn\""),
        "encrypted column present: {}",
        docs_json[0]
    );

    // Masked text is unsearchable
    let masked_search = run_as(&db, &alice, r#"search "topsecret_alpha""#);
    assert!(masked_search.rows.is_empty());

    // Encrypted value is unsearchable
    let enc_search = run_as(&db, &alice, r#"search "999""#);
    assert!(enc_search.rows.is_empty());

    // 4. Field-level grant hides `internal_note` from search and `document` JSON
    let bob_res = run_as(&db, &title_bob, r#"search "rocket""#);
    assert_eq!(str_col(&bob_res, "id"), vec!["2"]);
    let bob_doc = &str_col(&bob_res, "document")[0];
    assert!(
        !bob_doc.contains("internal_note"),
        "denied field leaked: {bob_doc}"
    );

    // 5. `suggest` respects RBAC + RLS + masking
    let sug = run_as(&db, &alice, r#"suggest "topsecret""#);
    assert!(sug.rows.is_empty());
    let sug_cls = db
        .execute_as(&alice, r#"suggest "rock" in (classified)"#)
        .unwrap_err();
    assert!(matches!(
        sug_cls,
        SpydError::Query(QueryError::PermissionDenied(_))
    ));

    // 6. Multi-tenant isolation
    let dir_mt = TempDir::new().unwrap();
    let mut cfg_mt = config(dir_mt.path());
    cfg_mt.security.multi_tenant_enabled = true;
    let db_mt = Database::open(&cfg_mt).unwrap();
    run(
        &db_mt,
        "create collection notes { id: u64 primary, body: text, index ft on body using fulltext }",
    );
    run(
        &db_mt,
        "create role tenant_role { grant all on database(*) }",
    );
    let t1 = Session::new("u1", ["tenant_role"]).with_tenant(1);
    let t2 = Session::new("u2", ["tenant_role"]).with_tenant(2);
    run_as(
        &db_mt,
        &t1,
        r#"notes | insert { id: 1, body: "phoenix cluster secret" }"#,
    );
    run_as(
        &db_mt,
        &t2,
        r#"notes | insert { id: 2, body: "atlas storage engine" }"#,
    );
    assert_eq!(
        str_col(&run_as(&db_mt, &t2, r#"search "phoenix""#), "id"),
        Vec::<String>::new()
    );
    assert_eq!(
        str_col(&run_as(&db_mt, &t1, r#"search "phoenix""#), "id"),
        vec!["1"]
    );
    assert!(
        db_mt
            .execute_as(
                &Session::new("notenant", ["tenant_role"]),
                r#"search "phoenix""#
            )
            .is_err()
    );
}

#[test]
fn differential_2000_docs_indexed_equals_unindexed_scan() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection idx_docs { id: u64 primary, title: string(80), body: text, index ft on (title, body) using fulltext }",
    );
    run(
        &db,
        "create collection raw_docs { id: u64 primary, title: string(80), body: text }",
    );

    let vocab = [
        "database",
        "distributed",
        "analytics",
        "engine",
        "storage",
        "café",
        "straße",
        "running",
        "connections",
        "vector",
        "indexing",
        "snapshot",
    ];
    let mut items = Vec::with_capacity(2_000);
    for i in 1..=2_000usize {
        let w1 = vocab[i % vocab.len()];
        let w2 = vocab[(i * 7 + 3) % vocab.len()];
        let w3 = vocab[(i * 13 + 5) % vocab.len()];
        let title = format!("Doc {i} {w1}");
        let body = if i % 19 == 0 {
            format!("Special {w2} followed by {w3} pipeline")
        } else {
            format!("Standard {w1} {w2} architecture with {w3}")
        };
        items.push(format!(
            "{{ id: {i}, title: \"{title}\", body: \"{body}\" }}"
        ));
    }
    for chunk in items.chunks(100) {
        let batch = format!("[{}]", chunk.join(", "));
        run(&db, &format!("idx_docs | insert {batch}"));
        run(&db, &format!("raw_docs | insert {batch}"));
    }

    let single_queries = [
        r#"match(body, "distribute engine")"#,
        r#"match(body, "cafe OR strasse")"#,
        r#"match(body, "databse~1")"#,
        r#"match(body, "analyt*")"#,
        r#"match(body, "\"distributed indexing\"")"#,
        r#"match(body, "\"special pipeline\"~4")"#,
        r#"match(body, "(storage OR vector) -snapshot")"#,
        r#"should_match(body, "database engine storage vector", 2)"#,
        r#"partial_match(body, "base")"#,
        r#"partial_match(body, "lyt")"#,
        r#"match(body, "*base*")"#,
        r#"match(body, "*line")"#,
        r#"match(body, "dat*se")"#,
        r#"match(body, "caf?")"#,
    ];
    for pred in single_queries {
        let a = u64_col(
            &run(&db, &format!("idx_docs | where {pred} | sort id | pick id")),
            "id",
        );
        let b = u64_col(
            &run(&db, &format!("raw_docs | where {pred} | sort id | pick id")),
            "id",
        );
        assert_eq!(a, b, "differential mismatch on `{pred}`");
        assert!(!a.is_empty(), "expected matches on `{pred}`");
    }

    let multi_idx = u64_col(
        &run(
            &db,
            r#"idx_docs | where multi_match("cafe running", title, 3.0, body, 1.0) | sort id | pick id"#,
        ),
        "id",
    );
    let multi_raw = u64_col(
        &run(
            &db,
            r#"raw_docs | where multi_match("cafe running", title, 3.0, body, 1.0) | sort id | pick id"#,
        ),
        "id",
    );
    assert_eq!(multi_idx, multi_raw);
    assert!(!multi_idx.is_empty());
}

#[test]
fn partial_match_tiers_and_infix_substrings_indexed_and_scanned() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection idx_docs { id: u64 primary, body: text, index ft_body on body using fulltext }",
    );
    run(
        &db,
        "create collection raw_docs { id: u64 primary, body: text }",
    );

    let seed = r#"[
        { id: 1, body: "base layer core" },
        { id: 2, body: "baseline benchmarks" },
        { id: 3, body: "distributed database engine" },
        { id: 4, body: "asynchronous runtime" },
        { id: 5, body: "a cabas and laser experiment" },
        { id: 6, body: "chronicle of storage engines" },
        { id: 7, body: "a tiny note" },
        { id: 8, body: "apple orchard" }
    ]"#;
    run(&db, &format!("idx_docs | insert {seed}"));
    run(&db, &format!("raw_docs | insert {seed}"));

    let plan = explain_text(&run(
        &db,
        r#"explain idx_docs | where partial_match(body, "base") | pick id"#,
    ));
    assert!(
        plan.contains("ft_body") || plan.to_ascii_lowercase().contains("fulltext"),
        "expected partial_match to use fulltext index, got:\n{plan}"
    );

    // Exact (1) > prefix (2) > infix substring (3); doc 5 trigram trap ("cabas" + "laser") rejected.
    let idx_base = u64_col(
        &run(
            &db,
            r#"idx_docs | where partial_match(body, "base") | sort -partial_score(body, "base") | pick id"#,
        ),
        "id",
    );
    let raw_base = u64_col(
        &run(
            &db,
            r#"raw_docs | where partial_match(body, "base") | sort -partial_score(body, "base") | pick id"#,
        ),
        "id",
    );
    assert_eq!(idx_base, vec![1, 2, 3]);
    assert_eq!(raw_base, vec![1, 2, 3]);

    let s1 = f64_col(
        &run(
            &db,
            r#"idx_docs | where partial_match(body, "base") | sort -partial_score(body, "base") | pick partial_score(body, "base") as s"#,
        ),
        "s",
    );
    assert!(
        s1[0] > s1[1] && s1[1] > s1[2],
        "expected tier decay exact > prefix > infix: {s1:?}"
    );

    // Prefix ("chronicle") outranks infix ("asynchronous").
    let idx_chron = u64_col(
        &run(
            &db,
            r#"idx_docs | where partial_match(body, "chron") | sort -partial_score(body, "chron") | pick id"#,
        ),
        "id",
    );
    let raw_chron = u64_col(
        &run(
            &db,
            r#"raw_docs | where partial_match(body, "chron") | sort -partial_score(body, "chron") | pick id"#,
        ),
        "id",
    );
    assert_eq!(idx_chron, vec![6, 4]);
    assert_eq!(raw_chron, vec![6, 4]);

    // 1-char plain token matches exact only ("a"); explicit "a*" matches prefix.
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"idx_docs | where partial_match(body, "a") | sort id | pick id"#
            ),
            "id",
        ),
        vec![5, 7]
    );
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"idx_docs | where partial_match(body, "a*") | sort id | pick id"#
            ),
            "id",
        ),
        vec![4, 5, 7, 8]
    );

    // 2-char partial matches prefix ("asynchronous") and not infix ("database").
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"idx_docs | where partial_match(body, "as") | sort id | pick id"#
            ),
            "id",
        ),
        vec![4]
    );
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"raw_docs | where partial_match(body, "as") | sort id | pick id"#
            ),
            "id",
        ),
        vec![4]
    );

    // SQL highlight_partial and snippet_partial functions.
    assert_eq!(
        str_col(
            &run(
                &db,
                r#"idx_docs | where id == 3 | pick highlight_partial(body, "base") as hl"#,
            ),
            "hl",
        ),
        vec!["distributed data<em>base</em> engine"]
    );
    let snip_sql = str_col(
        &run(
            &db,
            r#"idx_docs | where id == 4 | pick snippet_partial(body, "chron", 30) as snip"#,
        ),
        "snip",
    );
    assert!(
        snip_sql[0].contains("asyn<em>chron</em>ous"),
        "expected highlighted partial SQL snippet, got {snip_sql:?}"
    );

    // Trigram index maintenance across update + delete.
    run(
        &db,
        r#"idx_docs | where id == 4 | set { body: "synchronous worker" }"#,
    );
    run(&db, r#"idx_docs | where id == 6 | delete"#);
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"idx_docs | where partial_match(body, "chron") | pick id"#
            ),
            "id",
        ),
        vec![4]
    );
    run(
        &db,
        r#"idx_docs | where id == 4 | set { body: "parallel worker" }"#,
    );
    assert!(
        u64_col(
            &run(
                &db,
                r#"idx_docs | where partial_match(body, "chron") | pick id"#
            ),
            "id",
        )
        .is_empty()
    );
    assert_eq!(
        u64_col(
            &run(
                &db,
                r#"idx_docs | where partial_match(body, "rall") | pick id"#
            ),
            "id",
        ),
        vec![4]
    );
}

#[test]
fn full_wildcards_leading_infix_question_mark_indexed_and_scanned() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection idx_docs { id: u64 primary, body: text, index ft_body on body using fulltext }",
    );
    run(
        &db,
        "create collection raw_docs { id: u64 primary, body: text }",
    );

    let seed = r#"[
        { id: 1, body: "distributed database engine" },
        { id: 2, body: "rust microengine core" },
        { id: 3, body: "rest datase protocol" },
        { id: 4, body: "cabas laser datx rst rusty" },
        { id: 5, body: "rust microengine legacy bridge" }
    ]"#;
    run(&db, &format!("idx_docs | insert {seed}"));
    run(&db, &format!("raw_docs | insert {seed}"));

    let queries = [
        (r#"match(body, "*base*")"#, vec![1]),
        (r#"match(body, "*engine")"#, vec![1, 2, 5]),
        (r#"match(body, "dat*se")"#, vec![1, 3]),
        (r#"match(body, "r?st")"#, vec![2, 3, 5]),
        (r#"match(body, "(r?st OR *engine) -legacy")"#, vec![1, 2, 3]),
    ];
    for (pred, expected) in queries {
        let a = u64_col(
            &run(&db, &format!("idx_docs | where {pred} | sort id | pick id")),
            "id",
        );
        let b = u64_col(
            &run(&db, &format!("raw_docs | where {pred} | sort id | pick id")),
            "id",
        );
        assert_eq!(a, expected, "idx mismatch on `{pred}`");
        assert_eq!(b, expected, "raw mismatch on `{pred}`");
    }
}

#[test]
fn global_search_supports_partial_cross_field_wildcards_and_rls() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection idx_articles { id: u64 primary, title: string(120), body: text, index ft on (title, body) using fulltext }",
    );
    run(
        &db,
        "create collection sec_articles { id: u64 primary, owner: string(40), title: string(120), body: text, index ft_sec on (title, body) using fulltext }",
    );
    run(
        &db,
        "create role reader { grant select on collection(idx_articles, sec_articles) }",
    );
    run(
        &db,
        "policy own_sec on sec_articles { filter: session.user == row.owner }",
    );

    run(
        &db,
        r#"idx_articles | insert [
            { id: 1, title: "Rust Core", body: "Asynchronous consensus and storage" },
            { id: 2, title: "Database Guide", body: "Microengine internals" },
            { id: 3, title: "Trap Doc", body: "Cabas laser experiment" },
            { id: 4, title: "Rust Legacy", body: "Old asynchronous database" }
        ]"#,
    );
    run(
        &db,
        r#"sec_articles | insert [
            { id: 10, owner: "alice", title: "Chronology", body: "Alice asynchronous logs" },
            { id: 11, owner: "bob", title: "Chronology", body: "Bob asynchronous secret" }
        ]"#,
    );

    let res_chron = run(
        &db,
        r#"search "chron" in (idx_articles) boost (title: 3.0, body: 1.0)"#,
    );
    let chron_ids: BTreeSet<String> = str_col(&res_chron, "id").into_iter().collect();
    assert_eq!(
        chron_ids,
        ["1", "4"].into_iter().map(str::to_owned).collect()
    );
    let chron_snips = str_col(&res_chron, "snippet");
    assert!(
        chron_snips
            .iter()
            .all(|s| s.to_ascii_lowercase().contains("asyn<em>chron</em>ous")),
        "expected highlighted partial snippets, got {chron_snips:?}"
    );

    // Cross-field AND + negation (`Rust` in title, `chron` in body, excluding `Legacy` in title).
    let res_cross = run(&db, r#"search "rust chron -legacy" in (idx_articles)"#);
    assert_eq!(str_col(&res_cross, "id"), vec!["1"]);

    // Infix trigram filter rejects "cabas laser" false positive.
    let res_base = run(&db, r#"search "base" in (idx_articles)"#);
    let ids_base: BTreeSet<String> = str_col(&res_base, "id").into_iter().collect();
    assert_eq!(
        ids_base,
        ["2", "4"].into_iter().map(str::to_owned).collect()
    );

    // Wildcard suffix *engine
    let res_eng = run(&db, r#"search "*engine" in (idx_articles)"#);
    assert_eq!(str_col(&res_eng, "id"), vec!["2"]);

    // RLS enforcement on sec_articles for Alice vs Bob.
    let alice = Session::new("alice", ["reader"]);
    let alice_sec = run_as(&db, &alice, r#"search "chron" in (sec_articles)"#);
    assert_eq!(str_col(&alice_sec, "id"), vec!["10"]);
}
