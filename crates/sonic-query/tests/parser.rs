//! The parser accepts every SonicQL example in the documentation, builds the
//! tree that each construct means, and refuses malformed queries with an
//! error that says where.

use sonic_query::ast::*;
use sonic_query::{MAX_NESTING, Parameter, parse, parse_statement};

/// Every ```sonicql block of the architecture document.
fn documented_blocks() -> Vec<String> {
    let text = include_str!("../../../docs/SONICDB_ARCHITECTURE.md");
    let mut blocks = Vec::new();
    let mut current: Option<String> = None;
    for line in text.lines() {
        match &mut current {
            None if line.trim_start().starts_with("```sonicql") => current = Some(String::new()),
            Some(block) if line.trim_start().starts_with("```") => {
                blocks.push(std::mem::take(block));
                current = None;
            }
            Some(block) => {
                block.push_str(line);
                block.push('\n');
            }
            None => {}
        }
    }
    blocks
}

fn query(source: &str) -> Query {
    match parse_statement(source).unwrap().kind {
        StatementKind::Query(query) => query,
        other => panic!("expected a query, found {other:?}"),
    }
}

fn error(source: &str) -> String {
    parse(source).unwrap_err().to_string()
}

#[test]
fn every_documented_example_parses() {
    let blocks = documented_blocks();
    assert_eq!(
        blocks.len(),
        13,
        "the document should hold thirteen SonicQL blocks"
    );
    let counts: Vec<usize> = blocks
        .iter()
        .map(|block| {
            parse(block)
                .unwrap_or_else(|e| panic!("{e}\nin:\n{block}"))
                .statements
                .len()
        })
        .collect();
    assert_eq!(counts, [4, 1, 6, 1, 5, 2, 3, 3, 4, 2, 1, 1, 5]);
}

#[test]
fn a_point_lookup_names_its_key() {
    let query = query("users | get id=42");
    let OperationKind::Get(keys) = &query.operations[0].kind else {
        panic!()
    };
    assert_eq!(keys[0].0.value, "id");
    assert!(matches!(
        keys[0].1.kind,
        ExpressionKind::Literal(Literal::Integer(42))
    ));
}

#[test]
fn precedence_binds_and_tighter_than_or_and_product_tighter_than_sum() {
    let query = query("t | where a == 1 or b == 2 and c + d * 2 > 3");
    let OperationKind::Where(condition) = &query.operations[0].kind else {
        panic!()
    };
    let ExpressionKind::Or(either) = &condition.kind else {
        panic!("{condition:?}")
    };
    assert_eq!(either.len(), 2);
    let ExpressionKind::And(both) = &either[1].kind else {
        panic!()
    };
    let ExpressionKind::Binary {
        operator: BinaryOperator::Greater,
        left,
        ..
    } = &both[1].kind
    else {
        panic!()
    };
    let ExpressionKind::Binary {
        operator: BinaryOperator::Add,
        right,
        ..
    } = &left.kind
    else {
        panic!()
    };
    assert!(matches!(
        right.kind,
        ExpressionKind::Binary {
            operator: BinaryOperator::Multiply,
            ..
        }
    ));
}

#[test]
fn not_binds_looser_than_a_comparison_and_minus_tighter_than_a_product() {
    let query = query("t | where not a == 1 and -b * c > 0");
    let OperationKind::Where(condition) = &query.operations[0].kind else {
        panic!()
    };
    let ExpressionKind::And(both) = &condition.kind else {
        panic!()
    };
    let ExpressionKind::Unary {
        operator: UnaryOperator::Not,
        operand,
    } = &both[0].kind
    else {
        panic!()
    };
    assert!(matches!(
        operand.kind,
        ExpressionKind::Binary {
            operator: BinaryOperator::Equal,
            ..
        }
    ));
    let ExpressionKind::Binary { left, .. } = &both[1].kind else {
        panic!()
    };
    let ExpressionKind::Binary {
        operator: BinaryOperator::Multiply,
        left: negated,
        ..
    } = &left.kind
    else {
        panic!()
    };
    assert!(matches!(
        negated.kind,
        ExpressionKind::Unary {
            operator: UnaryOperator::Negate,
            ..
        }
    ));
}

#[test]
fn long_chains_of_and_and_or_stay_flat() {
    let terms: Vec<String> = (0..10_000).map(|i| format!("a == {i}")).collect();
    let long = query(&format!("t | where {}", terms.join(" or ")));
    let OperationKind::Where(condition) = &long.operations[0].kind else {
        panic!()
    };
    let ExpressionKind::Or(operands) = &condition.kind else {
        panic!()
    };
    assert_eq!(operands.len(), 10_000);

    let grouped = query("t | where a and (b and c) and d");
    let OperationKind::Where(condition) = &grouped.operations[0].kind else {
        panic!()
    };
    assert!(matches!(&condition.kind, ExpressionKind::And(operands) if operands.len() == 4));
}

#[test]
fn long_chains_of_other_operators_are_refused_without_crashing() {
    // A chain is parsed by a loop, but it builds a tree as deep as it is
    // long, and every later stage walks that tree recursively.
    let handle = std::thread::Builder::new()
        .stack_size(STACK_BUDGET)
        .spawn(|| {
            for chain in [
                format!("t | where 1{}", " + 1".repeat(40_000)),
                format!("t | where a{}", "[0]".repeat(30_000)),
                format!("t | where 1{}", " * 2 - 1".repeat(20_000)),
            ] {
                let message = parse(&chain).unwrap_err().to_string();
                assert!(message.contains("nests deeper"), "{message}");
                assert!(message.contains("line 1"), "{message}");
            }
        })
        .unwrap();
    handle.join().unwrap();
}

#[test]
fn a_sort_key_descends_with_a_minus_or_desc() {
    let query = query("t | sort -a, b desc, c asc nulls last");
    let OperationKind::Sort(keys) = &query.operations[0].kind else {
        panic!()
    };
    assert_eq!(
        keys.iter().map(|key| key.descending).collect::<Vec<_>>(),
        [true, true, false]
    );
    assert_eq!(keys[2].nulls, Some(NullsOrder::Last));
}

#[test]
fn the_developer_operations_parse() {
    for source in [
        "t | where name like \"A%\" and age not between 1 and 9 and x is not null",
        "t | where id in [1, 2, 3] and tag not in (tags | pick name)",
        "t | where exists(o | where o.user == 1)",
        "t | extend price * qty as total | omit price, qty | rename total as amount",
        "t | distinct | count",
        "t | distinct region, city",
        "users | distinct country | count",
        "t | skip 20 | take $limit",
        "t | where id == $1 | set { n: n + 1 } | returning id, n",
        "t | union all u | intersect v | except w",
        "t | left_join u as x on t.id == x.id | right_join v on true | full_join w on true",
        "t | semi_join u on t.id == u.id | anti_join v on t.id == v.id | cross_join w",
        "t | pick case when a > 1 then \"big\" else \"small\" end as size",
        "t | pick case kind when 1 then \"one\" end, cast(a as decimal(10, 2)), tags[0], doc.a.b",
        "t | window sum(x) over (sort by ts rows between 2 preceding and current row) as moving",
        "t | window count(*) over (partition by a range between unbounded preceding and unbounded following) as n",
        "(t | where a > 1) | take 1",
        "t | hint index(idx_age), no_cache",
        "t | upsert on tenant, email [$row1, $row2]",
        "t | insert $row",
        "create role field_reader { grant select(email, name), update(phone) on collection(t) }",
    ] {
        parse_statement(source).unwrap_or_else(|e| panic!("{e}\nin: {source}"));
    }
}

#[test]
fn extend_without_a_name_is_refused() {
    assert!(error("t | extend a + 1").contains("as <name>"));
}

#[test]
fn statements_follow_each_other_with_or_without_semicolons() {
    let script =
        parse("a | take 1; b | take 2\nc | count\nbegin\ncommit transaction\nrollback").unwrap();
    assert_eq!(script.statements.len(), 6);
    // A bare operation ends where a pipeline starts on the next line.
    assert_eq!(
        parse("t | distinct\nu | take 1").unwrap().statements.len(),
        2
    );
    assert!(matches!(script.statements[3].kind, StatementKind::Begin));
    assert!(matches!(script.statements[5].kind, StatementKind::Rollback));
    // A collection may still be named like a transaction word.
    assert!(matches!(
        parse_statement("commit | take 1").unwrap().kind,
        StatementKind::Query(_)
    ));
}

#[test]
fn the_schema_statements_parse() {
    for source in [
        "create collection if not exists t { id: u64 primary, unique index u on (a, b) }",
        "create index idx on t (a, b) using btree",
        "create unique index idx on t (email)",
        "drop collection if exists t",
        "drop index idx on t",
        "reindex index idx on t",
        "reindex collection t",
        "maintain",
        "alter collection t { add n: i32 not null default 0, drop old, rename a to b, add index i on n, drop index j }",
        "truncate collection t",
    ] {
        parse_statement(source).unwrap_or_else(|e| panic!("{e}\nin: {source}"));
    }
    // A field may share its name with a word that has a meaning in a schema.
    let statement =
        parse_statement("create collection t { retention: u32, store: string }").unwrap();
    let StatementKind::CreateCollection(definition) = statement.kind else {
        panic!()
    };
    assert!(
        definition
            .items
            .iter()
            .all(|item| matches!(item, CollectionItem::Field(_)))
    );
}

#[test]
fn parameters_are_values_and_never_text() {
    let query = query("t | where name == $name and id == $2");
    let OperationKind::Where(condition) = &query.operations[0].kind else {
        panic!()
    };
    let ExpressionKind::And(both) = &condition.kind else {
        panic!()
    };
    let ExpressionKind::Binary { right: name, .. } = &both[0].kind else {
        panic!()
    };
    let ExpressionKind::Binary { right: id, .. } = &both[1].kind else {
        panic!()
    };
    assert_eq!(
        name.kind,
        ExpressionKind::Parameter(Parameter::Named("name".into()))
    );
    assert_eq!(id.kind, ExpressionKind::Parameter(Parameter::Positional(2)));
}

#[test]
fn errors_say_where_and_what() {
    let message = error("users\n  | where age >");
    assert!(message.contains("line 2"), "{message}");
    assert!(message.contains("expected a value"), "{message}");

    assert!(error("t | where a = 1").contains("compare with `==`"));
    assert!(error("t | frobnicate").contains("expected a pipeline operation"));
    assert!(error("where | take 1").contains("reserved word `where`"));
    assert!(error("t | insert { a: 1, a: 2 }").contains("appears twice"));
    assert!(error("t | set {}").contains("sets no field"));
    assert!(error("t | insert []").contains("empty"));
    assert!(error("t | cross_join u on true").contains("no condition"));
    assert!(error("t | take 1 )").contains("expected"));
    assert!(error("users | pick name email").contains("line of its own"));
    assert!(error("a | take 1 b | take 2").contains("line of its own"));
    assert!(parse_statement("a | take 1; b | take 1").is_err());
    assert!(parse_statement("-- nothing").is_err());
}

#[test]
fn quoted_names_may_be_reserved_words() {
    let query = query("`where` | pick `select`, `order`");
    let Source::Collection(name) = &query.source else {
        panic!()
    };
    assert_eq!(name.value, "where");
}

#[test]
fn nesting_is_bounded() {
    let deep = format!(
        "t | where {}1{}",
        "(".repeat(MAX_NESTING * 4),
        ")".repeat(MAX_NESTING * 4)
    );
    assert!(error(&deep).contains("nests deeper"));
    let negations = format!("t | where {}1", "- ".repeat(MAX_NESTING * 4));
    assert!(error(&negations).contains("nests deeper"));
    let nots = format!("t | where {}a", "not ".repeat(MAX_NESTING * 4));
    assert!(error(&nots).contains("nests deeper"));
    let arrays = format!(
        "t | insert {{ a: {}1{} }}",
        "[".repeat(MAX_NESTING * 4),
        "]".repeat(MAX_NESTING * 4)
    );
    assert!(error(&arrays).contains("nests deeper"));

    let shallow = format!("t | where {}1{}", "(".repeat(20), ")".repeat(20));
    parse(&shallow).unwrap();
}

#[test]
fn a_member_path_is_bounded() {
    // Every member of a path deepens the tree the analyzer walks, so a path
    // that is not bounded becomes a tree that later stages drop, clone and
    // print recursively. A path of fifty thousand members fits within the
    // token limit, so the limit has to be charged here.
    let deep = format!("t | where j{} == 1", ".x".repeat(MAX_NESTING * 4));
    assert!(error(&deep).contains("nests deeper"));

    let shallow = format!("t | where j{} == 1", ".x".repeat(20));
    parse(&shallow).unwrap();
}

#[test]
fn spans_cover_their_statement() {
    let source = "a | take 1;\n  b | where x > 2";
    let script = parse(source).unwrap();
    let span = script.statements[1].span;
    assert_eq!(&source[span.start..span.end], "b | where x > 2");
}

#[test]
fn arbitrary_text_never_panics() {
    // Splice fragments of the documentation into random orders and lengths.
    let corpus: String = documented_blocks().concat();
    let bytes = corpus.as_bytes();
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for _ in 0..3_000 {
        let mut text = Vec::new();
        for _ in 0..(next() % 6 + 1) {
            let start = (next() as usize) % bytes.len();
            let length = (next() as usize) % 80;
            text.extend_from_slice(&bytes[start..(start + length).min(bytes.len())]);
        }
        let text = String::from_utf8_lossy(&text);
        let _ = parse(&text);
    }
}

/// The deepest query of every shape that the parser accepts.
fn deepest_queries() -> Vec<String> {
    let depth = MAX_NESTING - 2;
    vec![
        format!("t | where {}1{}", "(".repeat(depth), ")".repeat(depth)),
        format!("t | where {}1", "- ".repeat(depth)),
        format!("t | where {}a", "not ".repeat(depth)),
        format!(
            "t | insert {{ a: {}1{} }}",
            "[".repeat(depth),
            "]".repeat(depth)
        ),
        format!(
            "t | insert {}1{}",
            "{ a: ".repeat(depth),
            " }".repeat(depth)
        ),
        format!("t | where {}1{}", "f(".repeat(depth), ")".repeat(depth)),
        format!(
            "t | where {}1{}",
            "x[".repeat(depth / 2),
            "]".repeat(depth / 2)
        ),
        format!(
            "t | where {}1{}",
            "(t | where x in ".repeat(depth / 3),
            ")".repeat(depth / 3)
        ),
        format!(
            "t | where {}1{}",
            "exists(t | where ".repeat(depth / 2),
            ")".repeat(depth / 2)
        ),
        format!("{}t{}", "(".repeat(depth), " | take 1)".repeat(depth)),
        format!(
            "t | where {}1{}",
            "case when ".repeat(depth / 2),
            " then 1 end".repeat(depth / 2)
        ),
    ]
}

#[test]
fn the_deepest_queries_fit_in_a_small_stack() {
    // The deepest queries take about 220 KiB of stack in an optimized build
    // and about 1.2 MiB in an unoptimized one.
    let handle = std::thread::Builder::new()
        .stack_size(STACK_BUDGET)
        .spawn(|| {
            for text in deepest_queries() {
                let script = parse(&text).unwrap_or_else(|e| panic!("{e}\nin: {text}"));
                // Every later stage walks the tree recursively, as these do.
                let copy = script.clone();
                assert_eq!(copy, script);
                assert!(!format!("{script:?}").is_empty());
                drop(copy);
                drop(script);
            }
        })
        .unwrap();
    handle.join().unwrap();
}

const STACK_BUDGET: usize = if cfg!(debug_assertions) {
    2 * 1024 * 1024
} else {
    384 * 1024
};

#[test]
fn explain_analyze_is_marked_as_analyzed() {
    let statement = parse_statement("explain analyze users").unwrap();
    match statement.kind {
        StatementKind::Explain { analyze, .. } => assert!(analyze),
        other => panic!("not explain: {other:?}"),
    }
}

#[test]
fn with_recursive_marks_every_definition_of_its_block() {
    let recursive = query(
        "with recursive counting as (\
            seed | pick n \
            | union all (counting | where n < 5 | pick n + 1)\
        ) | counting",
    );
    assert_eq!(recursive.ctes.len(), 1);
    assert!(recursive.ctes[0].recursive);
    assert_eq!(recursive.ctes[0].name.value, "counting");
    let OperationKind::SetOperation { operator, source } =
        &recursive.ctes[0].query.operations[1].kind
    else {
        panic!("the second operation of the definition is its union");
    };
    assert_eq!(*operator, SetOperator::UnionAll);
    let Source::Subquery(step) = source else {
        panic!("`union all (counting | ...)` reads a pipeline");
    };
    assert!(matches!(&step.source, Source::Collection(name) if name.value == "counting"));

    // The modifier covers every definition of the block, including the ones
    // that do not read themselves.
    let block = query("with recursive a as (t | pick x), b as (a | where x > 1) | b");
    assert_eq!(block.ctes.len(), 2);
    assert!(block.ctes.iter().all(|cte| cte.recursive));

    // `recursive` is still a name where the block does not use it as a
    // modifier.
    let named = query("with recursive as (t | pick x) | recursive");
    assert_eq!(named.ctes.len(), 1);
    assert!(!named.ctes[0].recursive);
    assert_eq!(named.ctes[0].name.value, "recursive");
}
