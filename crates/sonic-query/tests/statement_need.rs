//! What a statement needs, which is what a router decides with.
//!
//! A replica can answer a read from what it has applied and cannot answer a
//! write at all. The classification has to agree with the engine about which
//! statements are writes — if it disagreed, a statement the engine treats as a
//! write could be routed to a replica and diverge — so these tests pin the
//! statements that would be most tempting to call reads.

use sonic_query::{StatementNeed, parse_statement, statement_need};

fn need(source: &str) -> StatementNeed {
    let statement =
        parse_statement(source).unwrap_or_else(|error| panic!("{source}: {error}"));
    statement_need(&statement)
}

#[test]
fn a_plain_read_needs_the_primary() {
    assert_eq!(need("events | pick id"), StatementNeed::CurrentRead);
    assert_eq!(need("events | where id > 3 | count"), StatementNeed::CurrentRead);
    // A read that names a level other than `eventual` still wants the primary.
    assert_eq!(
        need("events | consistency read_your_writes | pick id"),
        StatementNeed::CurrentRead
    );
}

#[test]
fn a_read_that_opted_into_eventual_consistency_is_a_replica_read() {
    assert_eq!(
        need("events | consistency eventual | pick id"),
        StatementNeed::EventualRead
    );
}

#[test]
fn a_pipeline_that_writes_is_a_write_even_though_it_reads() {
    // These are the ones that would diverge a replica if their `insert` were
    // mistaken for part of a read pipeline.
    assert_eq!(
        need("events | insert [{ id: 1 }]"),
        StatementNeed::Write
    );
    assert_eq!(
        need("events | where id == 1 | delete"),
        StatementNeed::Write
    );
    assert_eq!(
        need("events | set { label: \"x\" }"),
        StatementNeed::Write
    );
    assert_eq!(
        need("events | upsert on id { id: 1 }"),
        StatementNeed::Write
    );
    // A write that also claims eventual consistency is still a write: the
    // level describes a read, and honouring it here would let a client write to
    // a replica by adding a clause.
    assert_eq!(
        need("events | consistency eventual | delete"),
        StatementNeed::Write
    );
}

#[test]
fn catalog_statements_are_writes() {
    assert_eq!(
        need("create collection events { id: u64 primary }"),
        StatementNeed::Write
    );
    assert_eq!(need("drop collection events"), StatementNeed::Write);
    assert_eq!(
        need("create collection events { id: u64 primary }"),
        StatementNeed::Write
    );
    assert_eq!(need("truncate collection events"), StatementNeed::Write);
    assert_eq!(
        need("create index by_id on events (id)"),
        StatementNeed::Write
    );
}

#[test]
fn explain_of_a_read_is_a_read() {
    assert_eq!(need("explain events | pick id"), StatementNeed::CurrentRead);
}

#[test]
fn a_system_read_needs_the_primary() {
    // The system source reports the server that answered, so a replica answer
    // would describe the replica rather than the cluster.
    assert_eq!(need("system | queries running"), StatementNeed::CurrentRead);
}
