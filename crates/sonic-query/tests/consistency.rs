//! P5-15 consistency verification: a deterministic, Jepsen-style history and
//! checker suite for the single-node transaction engine.
//!
//! The suite records a history of operations, builds an explicit model of what
//! the engine claims, and *asserts* that the observed history has a witness in
//! that model. Nothing is only printed: every measurement carries a bound, and
//! every workload has a fixed operation count, so a run is repeatable.
//!
//! Four kinds of evidence are produced:
//!
//! 1. **Register linearizability.** Concurrent readers and one writer exercise
//!    one row through SonicQL. The recorded history is checked by an exhaustive
//!    search for a linearization that respects the real-time order of the
//!    invocation and response events.
//! 2. **Transaction serializability.** Concurrent snapshot transactions read
//!    and write a small key space. The committed subset must have a serial
//!    order that reproduces every value each transaction read and the final
//!    state, and that respects the commit-before-begin real-time order (strict
//!    serializability). The checker is a bounded exhaustive search.
//! 3. **Snapshot atomicity.** A reader that reads a whole short transaction in
//!    one statement never observes half of it.
//! 4. **RPO/RTO drills.** A writer process is killed with `SIGKILL`, and a
//!    backup plus WAL archive is restored by a *different process* from copies
//!    after the source directory is deleted. Both drills assert that no
//!    acknowledged or in-range row is lost and that recovery finishes inside a
//!    published bound.
//!
//! Every checker is also validated against a forged history that it must
//! reject, so a passing run cannot be vacuous.
//!
//! The fault-injection drill needs the test-only crash points:
//!
//! ```sh
//! cargo test -p sonic-query --features failpoints --test consistency
//! ```
//!
//! Helpers mirror `tests/transactions.rs` (`config`/`open`/`run`/`count`) and
//! `tests/failpoints.rs` (the child-process crash pattern); integration tests
//! are separate crates, so the small helpers are repeated here on purpose.

use std::collections::{HashMap, HashSet};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::time::{Duration, Instant};

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::security::Session;
use sonic_query::{Database, QueryResult};
use tempfile::TempDir;

/// The longest acceptable time from a crash to a serviceable database.
const RECOVERY_RTO_BOUND: Duration = Duration::from_secs(20);

/// The longest acceptable time to verify a backup and restore it to an LSN.
const RESTORE_RTO_BOUND: Duration = Duration::from_secs(30);

/// The longest a workload may take before it counts as unbounded.
const WORKLOAD_BOUND: Duration = Duration::from_secs(60);

/// The longest a child process may take to report readiness or finish.
const CHILD_BOUND: Duration = Duration::from_secs(60);

// ---------------------------------------------------------------- store setup

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Sync;
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap_or_else(|error| {
        panic!("the store at {} did not open: {error}", directory.display())
    })
}

fn run(database: &Database, source: &str) -> QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn count(database: &Database, source: &str) -> u64 {
    let result = run(database, source);
    integer(&result.rows[0][0])
}

fn integer(value: &Value) -> u64 {
    match value {
        Value::U64(value) => *value,
        Value::U32(value) => u64::from(*value),
        Value::I64(value) => u64::try_from(*value).expect("a non-negative integer"),
        ref other => panic!("expected an integer, got {other:?}"),
    }
}

fn signed(value: &Value) -> i64 {
    match value {
        Value::I64(value) => *value,
        Value::U64(value) => i64::try_from(*value).expect("an i64-sized integer"),
        ref other => panic!("expected an integer, got {other:?}"),
    }
}

fn copy_tree(source: &Path, destination: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(destination)?;
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let target = destination.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_tree(&entry.path(), &target)?;
        } else {
            std::fs::copy(entry.path(), target)?;
        }
    }
    Ok(())
}

// ------------------------------------------------------------- child plumbing

const CHILD_DIRECTORY: &str = "SONIC_CONSISTENCY_CHILD_DIRECTORY";
const CHILD_MODE: &str = "SONIC_CONSISTENCY_CHILD_MODE";
const CHILD_BASE: &str = "SONIC_CONSISTENCY_CHILD_BASE";
const CHILD_ARCHIVE: &str = "SONIC_CONSISTENCY_CHILD_ARCHIVE";
const CHILD_DESTINATION: &str = "SONIC_CONSISTENCY_CHILD_DESTINATION";
const CHILD_TARGET: &str = "SONIC_CONSISTENCY_CHILD_TARGET";
#[cfg(feature = "failpoints")]
const CHILD_POINT: &str = "SONIC_CONSISTENCY_CHILD_POINT";
/// The variable that `sonic_query::failpoints` reads to decide where to abort.
#[cfg(feature = "failpoints")]
const FAILPOINT: &str = "SONIC_FAILPOINT";

/// Kills and reaps a child even when the parent test panics.
struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn child_command(test: &str) -> Command {
    let mut command = Command::new(std::env::current_exe().expect("the test binary path"));
    command.args([test, "--exact", "--test-threads=1", "--nocapture"]);
    command
}

/// Run a child to completion, killing it if it outlives `bound`.
///
/// The child is owned by this function, so every exit path either returns its
/// output or reaps the process before panicking.
fn wait_bounded(mut child: Child, bound: Duration) -> Output {
    let started = Instant::now();
    loop {
        match child.try_wait().expect("the child status") {
            Some(_) => return child.wait_with_output().expect("the child output"),
            None if started.elapsed() > bound => {
                let _ = child.kill();
                let _ = child.wait();
                panic!("a child process did not finish within {bound:?}");
            }
            None => std::thread::sleep(Duration::from_millis(5)),
        }
    }
}

fn field(line: &str, key: &str) -> u64 {
    line.split_whitespace()
        .find_map(|part| {
            part.strip_prefix(key)
                .and_then(|rest| rest.strip_prefix('='))
                .and_then(|value| value.parse().ok())
        })
        .unwrap_or_else(|| panic!("the child's report has no `{key}`: {line}"))
}

// ------------------------------------------------------------------- history

/// The operation that a history event belongs to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Op {
    Read,
    Write,
}

/// The position of an event in the history.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    /// The operation started; it is not linearized yet.
    Invoke,
    /// The operation finished and returned a value.
    Return,
    /// The operation finished with an error. It may or may not have taken
    /// effect, so the checker may linearize it anywhere.
    Fail,
}

/// One event of a history.
#[derive(Clone, Copy, Debug)]
struct Event {
    process: u32,
    kind: Kind,
    op: Op,
    value: Option<u64>,
}

fn describe(event: &Event) -> String {
    let process = event.process;
    let value = event
        .value
        .map(|value| format!(" {value}"))
        .unwrap_or_default();
    match (event.kind, event.op) {
        (Kind::Invoke, Op::Read) => format!("p{process} invoke read"),
        (Kind::Invoke, Op::Write) => format!("p{process} invoke write{value}"),
        (Kind::Return, Op::Read) => format!("p{process} return read{value}"),
        (Kind::Return, Op::Write) => format!("p{process} return write{value}"),
        (Kind::Fail, Op::Read) => format!("p{process} fail read"),
        (Kind::Fail, Op::Write) => format!("p{process} fail write{value}"),
    }
}

fn render(history: &[Event]) -> String {
    history
        .iter()
        .map(describe)
        .collect::<Vec<_>>()
        .join("\n  ")
}

/// The shared history of one workload.
///
/// Every event is appended under one mutex, so the vector holds a total order.
/// A response is appended only after its operation returned and an invocation
/// only before its operation starts, so the vector is a linear extension of
/// real time: when one response precedes another invocation, the first
/// operation really finished before the second started.
#[derive(Clone, Default)]
struct Recording {
    events: Arc<Mutex<Vec<Event>>>,
}

impl Recording {
    fn new() -> Recording {
        Recording::default()
    }

    fn invoke(&self, process: u32, op: Op, value: Option<u64>) {
        self.push(Event {
            process,
            kind: Kind::Invoke,
            op,
            value,
        });
    }

    fn returned(&self, process: u32, op: Op, value: Option<u64>) {
        self.push(Event {
            process,
            kind: Kind::Return,
            op,
            value,
        });
    }

    fn failed(&self, process: u32, op: Op) {
        self.push(Event {
            process,
            kind: Kind::Fail,
            op,
            value: None,
        });
    }

    fn push(&self, event: Event) {
        self.events.lock().expect("the history mutex").push(event);
    }

    fn snapshot(&self) -> Vec<Event> {
        self.events.lock().expect("the history mutex").clone()
    }
}

/// One completed operation with the event positions that bound it.
#[derive(Clone, Copy, Debug)]
struct Call {
    op: Op,
    argument: Option<u64>,
    result: Option<u64>,
    failed: bool,
    invoked_at: usize,
    returned_at: usize,
}

fn calls_of(history: &[Event]) -> Result<Vec<Call>, String> {
    let mut open: HashMap<u32, (usize, Op, Option<u64>)> = HashMap::new();
    let mut calls = Vec::new();
    for (index, event) in history.iter().enumerate() {
        match event.kind {
            Kind::Invoke => {
                if open
                    .insert(event.process, (index, event.op, event.value))
                    .is_some()
                {
                    return Err(format!(
                        "process {} invoked twice without a response",
                        event.process
                    ));
                }
            }
            Kind::Return | Kind::Fail => {
                let Some((invoked_at, op, argument)) = open.remove(&event.process) else {
                    return Err(format!(
                        "process {} returned without an invocation",
                        event.process
                    ));
                };
                if op != event.op {
                    return Err(format!(
                        "process {} returned from a different operation than it invoked",
                        event.process
                    ));
                }
                calls.push(Call {
                    op,
                    argument,
                    result: event.value,
                    failed: event.kind == Kind::Fail,
                    invoked_at,
                    returned_at: index,
                });
            }
        }
    }
    if let Some(process) = open.keys().next() {
        return Err(format!("process {process} never completed its operation"));
    }
    calls.sort_by_key(|call| call.invoked_at);
    Ok(calls)
}

// ------------------------------------------------------- register linearizable

/// The most search nodes one linearizability check may visit.
const REGISTER_SEARCH_BUDGET: u64 = 4_000_000;

struct RegisterSearch<'a> {
    calls: &'a [Call],
    seen: HashSet<(u64, u64)>,
    steps: u64,
}

impl RegisterSearch<'_> {
    /// Whether the remaining calls can be linearized from `state`.
    ///
    /// A call may be placed next only when no other unfinished call must
    /// precede it, which is exactly when that other call's response is before
    /// this call's invocation. The state is the value of the register, so a
    /// subtree depends only on the set of finished calls and the state: a
    /// state that failed once cannot succeed later.
    fn search(&mut self, done: u64, state: u64) -> Result<bool, String> {
        let total = self.calls.len();
        if done.count_ones() as usize == total {
            return Ok(true);
        }
        if !self.seen.insert((done, state)) {
            return Ok(false);
        }
        self.steps += 1;
        if self.steps > REGISTER_SEARCH_BUDGET {
            return Err(format!(
                "the linearizability search exceeded its {REGISTER_SEARCH_BUDGET}-step budget for \
                 {total} operations"
            ));
        }
        for (index, call) in self.calls.iter().enumerate() {
            let bit = 1u64 << index;
            if done & bit != 0 {
                continue;
            }
            let blocked = self.calls.iter().enumerate().any(|(other, candidate)| {
                other != index
                    && done & (1u64 << other) == 0
                    && candidate.returned_at < call.invoked_at
            });
            if blocked {
                continue;
            }
            if call.failed {
                if self.search(done | bit, state)? {
                    return Ok(true);
                }
                continue;
            }
            match call.op {
                Op::Write => {
                    let written = call
                        .argument
                        .expect("a recorded write carries the value it wrote");
                    if self.search(done | bit, written)? {
                        return Ok(true);
                    }
                }
                Op::Read => {
                    if call.result == Some(state) && self.search(done | bit, state)? {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }
}

/// Check a single-value register history for linearizability.
///
/// The model is the sequential register: a write of `v` returns `v`, a read
/// returns the value of the latest write, and the initial value is `initial`.
fn check_linearizable(history: &[Event], initial: u64) -> Result<(), String> {
    let calls = calls_of(history)?;
    if calls.len() > 63 {
        return Err(format!(
            "the history holds {} operations; one check handles at most 63",
            calls.len()
        ));
    }
    let mut search = RegisterSearch {
        calls: &calls,
        seen: HashSet::new(),
        steps: 0,
    };
    match search.search(0, initial) {
        Ok(true) => Ok(()),
        Ok(false) => Err(format!(
            "no linearization of {} operations exists for the initial value {initial}:\n  {}",
            calls.len(),
            render(history)
        )),
        Err(error) => Err(error),
    }
}

// ----------------------------------------------- transaction strict serializable

/// The most search nodes one serializability check may visit.
const SERIAL_SEARCH_BUDGET: u64 = 4_000_000;

/// One transaction with the reads and writes it performed.
#[derive(Clone, Debug)]
struct TxRecord {
    slot: usize,
    /// The values the transaction read, in the order it read them.
    reads: Vec<(usize, i64)>,
    /// The values the transaction wrote.
    writes: Vec<(usize, i64)>,
    committed: bool,
    /// A global sequence number taken before `begin`.
    begin: u64,
    /// A global sequence number taken after the commit returned.
    end: u64,
}

struct SerialSearch<'a> {
    transactions: &'a [TxRecord],
    target: Vec<i64>,
    seen: HashSet<(u64, Vec<i64>)>,
    steps: u64,
}

impl SerialSearch<'_> {
    fn search(&mut self, done: u64, state: &[i64]) -> Result<bool, String> {
        let total = self.transactions.len();
        if done.count_ones() as usize == total {
            return Ok(state == self.target.as_slice());
        }
        if !self.seen.insert((done, state.to_vec())) {
            return Ok(false);
        }
        self.steps += 1;
        if self.steps > SERIAL_SEARCH_BUDGET {
            return Err(format!(
                "the serializability search exceeded its {SERIAL_SEARCH_BUDGET}-step budget for \
                 {total} committed transactions"
            ));
        }
        for (index, transaction) in self.transactions.iter().enumerate() {
            let bit = 1u64 << index;
            if done & bit != 0 {
                continue;
            }
            // Strict serializability: a transaction that finished before this
            // one began must come first in the witness order.
            let blocked = self
                .transactions
                .iter()
                .enumerate()
                .any(|(other, candidate)| {
                    other != index
                        && done & (1u64 << other) == 0
                        && candidate.end < transaction.begin
                });
            if blocked {
                continue;
            }
            let mut next = state.to_vec();
            if !replay(transaction, &mut next) {
                continue;
            }
            if self.search(done | bit, &next)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Apply one transaction to a serial state, refusing it when a read would have
/// observed a different value.
fn replay(transaction: &TxRecord, state: &mut [i64]) -> bool {
    for &(key, value) in &transaction.reads {
        if state[key] != value {
            return false;
        }
    }
    for &(key, value) in &transaction.writes {
        state[key] = value;
    }
    true
}

/// Check that the committed transactions have a strict-serializable witness.
///
/// `initial` is the state before the workload and `observed` is the state the
/// engine ended with; the witness must reproduce both, every value each
/// transaction read, and the real-time order of the commits.
fn check_serializable(
    transactions: &[TxRecord],
    initial: &[i64],
    observed: &[i64],
) -> Result<(), String> {
    let committed: Vec<TxRecord> = transactions
        .iter()
        .filter(|transaction| transaction.committed)
        .cloned()
        .collect();
    if committed.len() > 20 {
        return Err(format!(
            "the round committed {} transactions; one check handles at most 20",
            committed.len()
        ));
    }
    let mut search = SerialSearch {
        transactions: &committed,
        target: observed.to_vec(),
        seen: HashSet::new(),
        steps: 0,
    };
    match search.search(0, initial) {
        Ok(true) => Ok(()),
        Ok(false) => {
            let mut report = String::new();
            for transaction in &committed {
                report.push_str(&format!(
                    "\n  slot {} begin={} end={} reads={:?} writes={:?}",
                    transaction.slot,
                    transaction.begin,
                    transaction.end,
                    transaction.reads,
                    transaction.writes
                ));
            }
            Err(format!(
                "no strict-serializable order of {} committed transactions explains the reads and \
                 the final state {observed:?} (initial {initial:?}):{report}",
                committed.len()
            ))
        }
        Err(error) => Err(error),
    }
}

// ------------------------------------------------------------------ workloads

/// The number of writes the register workload performs.
const REGISTER_WRITES: u32 = 12;

/// The number of reads each register reader performs.
const REGISTER_READS: u32 = 9;

fn read_register(database: &Database) -> u64 {
    let result = run(database, "register_history | get id=1 | pick value");
    integer(&result.rows[0][0])
}

#[test]
fn a_concurrent_register_history_is_linearizable() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection register_history { id: u64 primary, value: u64 }",
    );
    run(&database, "register_history | insert { id: 1, value: 0 }");
    let recording = Recording::new();
    let started = Instant::now();

    std::thread::scope(|scope| {
        {
            let database = Arc::clone(&database);
            let recording = recording.clone();
            scope.spawn(move || {
                for value in 1..=REGISTER_WRITES {
                    recording.invoke(0, Op::Write, Some(u64::from(value)));
                    let source =
                        format!("register_history | upsert on id {{ id: 1, value: {value} }}");
                    match database.execute(&source) {
                        Ok(_) => recording.returned(0, Op::Write, Some(u64::from(value))),
                        Err(error) => {
                            recording.failed(0, Op::Write);
                            panic!("a register write failed: {error}");
                        }
                    }
                }
            });
        }
        for process in 1..=2u32 {
            let database = Arc::clone(&database);
            let recording = recording.clone();
            scope.spawn(move || {
                for _ in 0..REGISTER_READS {
                    recording.invoke(process, Op::Read, None);
                    let before = database.commit_sequence();
                    let result = database.execute("register_history | get id=1 | pick value");
                    let after = database.commit_sequence();
                    match result {
                        Ok(result) if result.rows.is_empty() => {
                            panic!("an empty register read: before={before} after={after}");
                        }
                        Ok(result) => {
                            let value = integer(&result.rows[0][0]);
                            recording.returned(process, Op::Read, Some(value));
                        }
                        Err(error) => {
                            recording.failed(process, Op::Read);
                            panic!("a register read failed: {error}");
                        }
                    }
                }
            });
        }
    });

    let elapsed = started.elapsed();
    let history = recording.snapshot();
    let check = check_linearizable(&history, 0);
    assert!(check.is_ok(), "{}", check.unwrap_err());
    assert_eq!(read_register(&database), u64::from(REGISTER_WRITES));
    assert!(
        elapsed < WORKLOAD_BOUND,
        "the register workload took {elapsed:?}, beyond {WORKLOAD_BOUND:?}"
    );
    eprintln!(
        "drill: register-linearizable operations={} writes={REGISTER_WRITES} readers=2 \
         reads_each={REGISTER_READS} elapsed_ms={}",
        history.len() / 2,
        elapsed.as_millis()
    );
}

/// The number of keys the transaction workload uses.
const TX_KEYS: usize = 4;

/// The number of concurrent transactions in one round.
const TX_SLOTS: usize = 4;

/// The number of rounds the transaction workload runs.
const TX_ROUNDS: usize = 4;

/// The balance a key starts with.
const TX_INITIAL: i64 = 100;

/// The read keys, the written key, and the value for one transaction.
///
/// Slots 0 and 1 use disjoint keys, so both must commit. Slots 2 and 3 cross
/// them, so SSI may abort either side. The schedule is fixed: no randomness is
/// involved, and the checker validates whatever interleaving results.
fn transaction_schedule(round: usize, slot: usize) -> (usize, usize, usize, i64) {
    let base = 1_000 + (round as i64) * 10;
    match slot {
        0 => (0, 1, 0, base),
        1 => (2, 3, 2, base + 1),
        2 => (0, 2, 1, base + 2),
        _ => (1, 3, 3, base + 3),
    }
}

fn read_balances(database: &Database) -> Vec<i64> {
    let result = run(
        database,
        "consistency_accounts | pick id, balance | sort id",
    );
    let mut balances = vec![0i64; TX_KEYS];
    for row in &result.rows {
        let key = usize::try_from(integer(&row[0])).expect("a key that fits a usize");
        assert!(key < TX_KEYS, "a row outside the checked key space");
        balances[key] = signed(&row[1]);
    }
    balances
}

/// Run one transaction slot and return its record.
fn run_transaction(
    database: &Database,
    clock: &AtomicU64,
    barrier: &Barrier,
    round: usize,
    slot: usize,
) -> TxRecord {
    let (first, second, written, value) = transaction_schedule(round, slot);
    let session = Session::system();
    // Taken before `begin`, so "a ended before b began" implies that b's
    // snapshot is after a's commit.
    let begin = clock.fetch_add(1, Ordering::SeqCst);
    let mut transaction = database.begin();
    barrier.wait();

    let mut reads = Vec::with_capacity(2);
    let mut healthy = true;
    for key in [first, second] {
        let source = format!("consistency_accounts | get id={key} | pick balance");
        match transaction.execute(&session, &source) {
            Ok(result) => reads.push((key, signed(&result.rows[0][0]))),
            Err(error) => {
                eprintln!("round {round} slot {slot} could not read key {key}: {error}");
                healthy = false;
            }
        }
    }

    barrier.wait();
    if healthy {
        let source =
            format!("consistency_accounts | get id={written} | set {{ balance: {value} }}");
        if let Err(error) = transaction.execute(&session, &source) {
            eprintln!("round {round} slot {slot} could not write key {written}: {error}");
            healthy = false;
        }
    }

    barrier.wait();
    let committed = if healthy {
        match transaction.commit() {
            Ok(()) => true,
            Err(error) => {
                // A serialization conflict is a legal outcome. The abort must
                // leave no write behind, which the final-state check verifies.
                eprintln!("round {round} slot {slot} aborted: {error}");
                false
            }
        }
    } else {
        transaction.rollback();
        false
    };
    let end = clock.fetch_add(1, Ordering::SeqCst);
    TxRecord {
        slot,
        reads,
        writes: vec![(written, value)],
        committed,
        begin,
        end,
    }
}

#[test]
fn a_concurrent_transaction_history_is_strictly_serializable() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection consistency_accounts { id: u64 primary, balance: i64 }",
    );
    let seed: Vec<String> = (0..TX_KEYS)
        .map(|key| format!("{{ id: {key}, balance: {TX_INITIAL} }}"))
        .collect();
    run(
        &database,
        &format!("consistency_accounts | insert [{}]", seed.join(", ")),
    );

    let clock = Arc::new(AtomicU64::new(0));
    let barrier = Arc::new(Barrier::new(TX_SLOTS));
    let mut committed_total = 0usize;
    let mut aborted_total = 0usize;
    let started = Instant::now();

    for round in 0..TX_ROUNDS {
        let initial = read_balances(&database);
        let records: Vec<TxRecord> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(TX_SLOTS);
            for slot in 0..TX_SLOTS {
                let database = Arc::clone(&database);
                let clock = Arc::clone(&clock);
                let barrier = Arc::clone(&barrier);
                handles.push(
                    scope.spawn(move || run_transaction(&database, &clock, &barrier, round, slot)),
                );
            }
            handles
                .into_iter()
                .map(|handle| handle.join().expect("a transaction thread"))
                .collect()
        });
        let observed = read_balances(&database);

        let check = check_serializable(&records, &initial, &observed);
        assert!(check.is_ok(), "round {round}: {}", check.unwrap_err());
        let committed = records.iter().filter(|record| record.committed).count();
        assert!(
            committed >= 2,
            "round {round} committed {committed} transactions; the two transactions with \
             disjoint keys must both commit"
        );
        assert!(committed <= TX_SLOTS);
        for record in records.iter().filter(|record| !record.committed) {
            let (key, value) = record.writes[0];
            assert_ne!(
                observed[key], value,
                "round {round} slot {} aborted but its write is visible",
                record.slot
            );
        }
        committed_total += committed;
        aborted_total += TX_SLOTS - committed;
    }

    let elapsed = started.elapsed();
    assert!(
        elapsed < WORKLOAD_BOUND,
        "the transaction workload took {elapsed:?}, beyond {WORKLOAD_BOUND:?}"
    );
    let committed = committed_total;
    let aborted = aborted_total;
    let transactions = TX_ROUNDS * TX_SLOTS;
    eprintln!(
        "drill: transactions-strictly-serializable rounds={TX_ROUNDS} transactions={transactions} \
         committed={committed} aborted={aborted} elapsed_ms={}",
        elapsed.as_millis()
    );
}

/// The number of transactions the snapshot reader runs beside.
const SNAPSHOT_TRANSACTIONS: u64 = 20;

/// The number of statements the snapshot reader performs.
const SNAPSHOT_READS: usize = 2_000;

#[test]
fn one_snapshot_never_shows_half_of_a_committed_transaction() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection consistency_ledger { id: u64 primary, value: u64 }",
    );
    run(
        &database,
        "consistency_ledger | insert [{ id: 1, value: 0 }, { id: 2, value: 0 }]",
    );
    let barrier = Arc::new(Barrier::new(2));
    let started = Instant::now();

    let reads = std::thread::scope(|scope| {
        let writer = {
            let database = Arc::clone(&database);
            let barrier = Arc::clone(&barrier);
            scope.spawn(move || {
                // The reader takes its first snapshot before the first write,
                // so the run is guaranteed to observe the old state too.
                barrier.wait();
                for value in 1..=SNAPSHOT_TRANSACTIONS {
                    let session = Session::system();
                    let mut transaction = database.begin();
                    for id in 1..=2u64 {
                        let source =
                            format!("consistency_ledger | get id={id} | set {{ value: {value} }}");
                        transaction.execute(&session, &source).unwrap();
                    }
                    transaction.commit().unwrap();
                }
            })
        };
        let reader = {
            let database = Arc::clone(&database);
            let barrier = Arc::clone(&barrier);
            scope.spawn(move || {
                let mut reads = 0usize;
                let mut first = true;
                while reads < SNAPSHOT_READS {
                    let result = run(&database, "consistency_ledger | pick id, value | sort id");
                    assert_eq!(result.rows.len(), 2, "the ledger lost a row");
                    let one = integer(&result.rows[0][1]);
                    let two = integer(&result.rows[1][1]);
                    assert_eq!(
                        one, two,
                        "one statement observed half of a committed transaction: {one} and {two}"
                    );
                    assert!(
                        one <= SNAPSHOT_TRANSACTIONS,
                        "one statement observed a value that was never written: {one}"
                    );
                    reads += 1;
                    if first {
                        first = false;
                        barrier.wait();
                    }
                }
                reads
            })
        };
        writer.join().expect("the ledger writer");
        reader.join().expect("the ledger reader")
    });

    let elapsed = started.elapsed();
    let result = run(&database, "consistency_ledger | pick value | distinct");
    assert_eq!(
        result.rows,
        vec![vec![Value::U64(SNAPSHOT_TRANSACTIONS)]],
        "the ledger did not end on a single committed value"
    );
    assert!(
        elapsed < WORKLOAD_BOUND,
        "the snapshot workload took {elapsed:?}, beyond {WORKLOAD_BOUND:?}"
    );
    eprintln!(
        "drill: snapshot-atomic transactions={SNAPSHOT_TRANSACTIONS} reader_statements={reads} \
         elapsed_ms={}",
        elapsed.as_millis()
    );
}

// ------------------------------------------------------------ fault injection

#[cfg(feature = "failpoints")]
mod faults {
    use super::*;

    /// The collection that one crashed transaction updates as a unit.
    const COLLECTION: &str = "consistency_atomic";

    /// The value every row holds before the crashed transaction.
    pub(super) const OLD: u64 = 10;

    /// The value every row holds when the transaction commits.
    pub(super) const NEW: u64 = 20;

    /// The child: seed three rows, then abort at the named commit boundary
    /// while one transaction rewrites all three.
    pub(super) fn child(directory: &Path) -> ! {
        let point = std::env::var(CHILD_POINT).expect("the child names a failpoint");
        let database = open(directory);
        run(
            &database,
            &format!("create collection {COLLECTION} {{ id: u64 primary, value: u64 }}"),
        );
        run(
            &database,
            &format!(
                "{COLLECTION} | insert [{{ id: 1, value: {OLD} }}, {{ id: 2, value: {OLD} }}, \
                 {{ id: 3, value: {OLD} }}]"
            ),
        );
        let session = Session::system();
        let mut transaction = database.begin();
        for id in 1..=3u64 {
            let source = format!("{COLLECTION} | get id={id} | set {{ value: {NEW} }}");
            transaction.execute(&session, &source).unwrap();
        }
        // SAFETY: the child runs its test body alone (`--test-threads=1`) and
        // owns this variable. The point is armed only now, so the seeding
        // writes above cannot hit it.
        unsafe {
            std::env::set_var(FAILPOINT, point);
        }
        transaction.commit().unwrap();
        std::process::exit(0)
    }

    pub(super) fn values(database: &Database) -> Vec<u64> {
        run(
            database,
            &format!("{COLLECTION} | pick id, value | sort id"),
        )
        .rows
        .iter()
        .map(|row| integer(&row[1]))
        .collect()
    }
}

/// Every commit boundary and whether the transaction must have become durable
/// before the process died there.
#[cfg(feature = "failpoints")]
const CRASH_POINTS: [(&str, bool); 4] = [
    ("before-data-commit", false),
    ("after-data-commit", true),
    ("before-wal-commit", false),
    ("after-wal-commit", true),
];

#[cfg(feature = "failpoints")]
#[test]
fn every_commit_failpoint_keeps_a_transaction_all_or_nothing_and_recovers() {
    if std::env::var(CHILD_MODE).is_ok_and(|mode| mode == "failpoint") {
        let directory = std::env::var_os(CHILD_DIRECTORY).expect("the child directory");
        faults::child(Path::new(&directory));
    }

    let test = "every_commit_failpoint_keeps_a_transaction_all_or_nothing_and_recovers";
    for (point, durable) in CRASH_POINTS {
        let directory = TempDir::new().unwrap();
        let mut command = child_command(test);
        command
            .env(CHILD_MODE, "failpoint")
            .env(CHILD_POINT, point)
            .env(CHILD_DIRECTORY, directory.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        let output = wait_bounded(command.spawn().expect("the crash child"), CHILD_BOUND);
        assert!(
            !output.status.success(),
            "{point} did not crash the child: {:?}",
            output.status
        );

        let crashed = Instant::now();
        let database = open(directory.path());
        let recovered = faults::values(&database);
        let rto = crashed.elapsed();
        assert_eq!(
            recovered.len(),
            3,
            "{point} lost rows: the transaction must be all or nothing"
        );
        let expected = if durable { faults::NEW } else { faults::OLD };
        assert!(
            recovered.iter().all(|value| *value == expected),
            "{point} recovered {recovered:?}, but the transaction must be all {expected}"
        );
        assert!(
            database.is_serviceable(),
            "{point} left the store unserviceable"
        );
        assert!(
            rto < RECOVERY_RTO_BOUND,
            "{point} took {rto:?} to recover, beyond {RECOVERY_RTO_BOUND:?}"
        );

        // The recovered store must accept new work and keep it across a
        // second open, so recovery is complete rather than merely readable.
        run(
            &database,
            &format!("consistency_atomic | insert {{ id: 4, value: {expected} }}"),
        );
        drop(database);
        let reopened = open(directory.path());
        assert_eq!(
            count(&reopened, "consistency_atomic | count"),
            4,
            "{point} lost a write that the recovered store acknowledged"
        );
        assert_eq!(faults::values(&reopened)[0], expected);
        eprintln!(
            "drill: crash-recovery point={point} durable={durable} rows=3 rpo_rows=0 \
             rto_ms={}",
            rto.as_millis()
        );
    }
}

// ------------------------------------------------------------------ RPO drills

/// The number of acknowledged writes the killed writer must have made.
const ACKNOWLEDGED_BEFORE_KILL: u64 = 12;

/// The value the writer stores for a row.
fn written_value(id: u64) -> u64 {
    id * 3 + 1
}

/// The largest number of rows a kill may leave behind beyond the last
/// acknowledgement: only the write that was in flight can survive.
const UNACKNOWLEDGED_SLACK: u64 = 64;

/// The child: insert rows as fast as possible, acknowledging each commit.
fn killed_writer_child(directory: &Path) -> ! {
    let database = open(directory);
    run(
        &database,
        "create collection killed_writer { id: u64 primary, value: u64 }",
    );
    let mut stdout = std::io::stdout();
    for id in 1..=100_000u64 {
        let value = written_value(id);
        run(
            &database,
            &format!("killed_writer | insert {{ id: {id}, value: {value} }}"),
        );
        // The acknowledgement is the durability point: every id the parent
        // reads here names a row that must survive the kill.
        writeln!(stdout, "ack {id}").unwrap();
        stdout.flush().unwrap();
    }
    std::process::exit(0)
}

#[test]
fn a_killed_writer_loses_no_acknowledged_row_and_recovers_within_the_rto_bound() {
    if std::env::var(CHILD_MODE).is_ok_and(|mode| mode == "writer") {
        let directory = std::env::var_os(CHILD_DIRECTORY).expect("the child directory");
        killed_writer_child(Path::new(&directory));
    }

    let directory = TempDir::new().unwrap();
    let test = "a_killed_writer_loses_no_acknowledged_row_and_recovers_within_the_rto_bound";
    let mut command = child_command(test);
    command
        .env(CHILD_MODE, "writer")
        .env(CHILD_DIRECTORY, directory.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut guard = ChildGuard(command.spawn().expect("the writer process"));
    let stdout = guard.0.stdout.take().expect("the writer's output");
    let mut lines = BufReader::new(stdout).lines();

    let deadline = Instant::now() + CHILD_BOUND;
    let mut acknowledged = 0u64;
    while acknowledged < ACKNOWLEDGED_BEFORE_KILL {
        assert!(
            Instant::now() < deadline,
            "the writer acknowledged only {acknowledged} rows in {CHILD_BOUND:?}"
        );
        match lines.next() {
            Some(Ok(line)) => {
                // The test harness prints `test <name> ... ` without a
                // newline, so the first acknowledgement shares a line with it.
                if let Some(rest) = line.rsplit_once("ack ").map(|(_, rest)| rest) {
                    let id: u64 = rest.trim().parse().expect("an acknowledged row id");
                    assert_eq!(id, acknowledged + 1, "the writer skipped a row");
                    acknowledged = id;
                }
            }
            Some(Err(error)) => panic!("the writer's output failed: {error}"),
            None => panic!("the writer stopped after {acknowledged} acknowledged rows"),
        }
    }

    let crashed = Instant::now();
    guard.0.kill().expect("the kill of the writer");
    guard.0.wait().expect("the writer exit");
    drop(lines);

    let database = open(directory.path());
    let rows = run(&database, "killed_writer | pick id, value | sort id").rows;
    let rto = crashed.elapsed();

    let recovered = rows.len() as u64;
    assert!(
        recovered >= acknowledged,
        "the kill lost {} acknowledged rows: {acknowledged} acknowledged, {recovered} recovered",
        acknowledged.saturating_sub(recovered)
    );
    assert!(
        recovered <= acknowledged + UNACKNOWLEDGED_SLACK,
        "the kill left {recovered} rows for {acknowledged} acknowledgements, beyond the \
         {UNACKNOWLEDGED_SLACK}-row slack"
    );
    for (expected_id, row) in (1u64..).zip(rows.iter()) {
        let id = integer(&row[0]);
        assert_eq!(
            id, expected_id,
            "the recovered rows are not the written prefix"
        );
        assert_eq!(
            integer(&row[1]),
            written_value(id),
            "row {id} recovered with a torn value"
        );
    }
    // More rows than acknowledgements is allowed within the slack — a row can
    // be durable before its acknowledgement reaches the writer — so the
    // subtraction has to saturate. Written as a plain `-` it panics on exactly
    // that case, which is a correct outcome of the run and not a failure.
    let lost = acknowledged.saturating_sub(recovered);
    assert_eq!(lost, 0, "RPO: {lost} acknowledged rows were lost");
    assert!(
        database.is_serviceable(),
        "the recovered writer store is unserviceable"
    );
    assert!(
        rto < RECOVERY_RTO_BOUND,
        "recovery took {rto:?}, beyond {RECOVERY_RTO_BOUND:?}"
    );

    // A second open must agree, so recovery is a durable state rather than a
    // one-time repair.
    drop(database);
    let reopened = open(directory.path());
    assert_eq!(
        count(&reopened, "killed_writer | count"),
        recovered,
        "a second open of the recovered store disagrees"
    );
    assert_eq!(
        run(
            &reopened,
            "killed_writer | pick value | sort value desc | take 1"
        )
        .rows,
        vec![vec![Value::U64(written_value(recovered))]]
    );
    eprintln!(
        "drill: killed-writer acknowledged={acknowledged} recovered={recovered} rpo_rows={lost} \
         rto_ms={}",
        rto.as_millis()
    );
}

/// The child: verify the backup and restore it to an exact LSN from copies.
fn restore_child() -> ! {
    let base = std::env::var_os(CHILD_BASE).expect("the base backup path");
    let archive = std::env::var_os(CHILD_ARCHIVE).expect("the WAL archive path");
    let destination = std::env::var_os(CHILD_DESTINATION).expect("the restore path");
    let target: u64 = std::env::var(CHILD_TARGET)
        .expect("the target LSN")
        .parse()
        .expect("a numeric target LSN");
    let destination = PathBuf::from(destination);
    let started = Instant::now();
    let verified = Database::verify_backup(Path::new(&base), &config(&destination))
        .unwrap_or_else(|error| panic!("the backup did not verify on the restore host: {error}"));
    let restored = Database::restore_to_lsn(
        Path::new(&base),
        Path::new(&archive),
        &destination,
        target,
        &config(&destination),
    )
    .unwrap_or_else(|error| panic!("the restore on the restore host failed: {error}"));
    let rows = count(&restored, "restore_rows | count");
    println!(
        "restored rows={rows} verified={} elapsed_ms={} target={target}",
        verified.rows,
        started.elapsed().as_millis()
    );
    drop(restored);
    std::process::exit(0)
}

/// The number of rows the source has when the base backup is taken.
const RESTORE_BASE_ROWS: u64 = 6;

/// The last row that the restore target must contain.
const RESTORE_TARGET_ROW: u64 = 10;

/// The last row the source writes.
const RESTORE_LAST_ROW: u64 = 15;

#[test]
fn a_backup_and_wal_archive_restore_on_a_separate_host_within_the_rto_bound() {
    if std::env::var(CHILD_MODE).is_ok_and(|mode| mode == "restore") {
        restore_child();
    }

    let source = TempDir::new().unwrap();
    let base = TempDir::new().unwrap();
    let archive = TempDir::new().unwrap();
    let host = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection restore_rows { id: u64 primary, value: u64 }",
    );
    for id in 0..RESTORE_BASE_ROWS {
        run(
            &database,
            &format!("restore_rows | insert {{ id: {id}, value: {id} }}"),
        );
    }
    database.backup_to(base.path()).unwrap();

    let mut target = 0u64;
    for id in RESTORE_BASE_ROWS..=RESTORE_LAST_ROW {
        run(
            &database,
            &format!("restore_rows | insert {{ id: {id}, value: {id} }}"),
        );
        if id == RESTORE_TARGET_ROW {
            target = database.last_lsn();
        }
    }
    let archived = database.archive_wal_to(archive.path()).unwrap();
    assert!(
        archived >= target,
        "the WAL archive ends at LSN {archived}, before the target {target}"
    );
    drop(database);

    // The "separate host": a fresh directory tree that receives copies, after
    // which the source is deleted, so nothing can be read from it again.
    let host_base = host.path().join("base");
    let host_archive = host.path().join("archive");
    copy_tree(base.path(), &host_base).unwrap();
    copy_tree(archive.path(), &host_archive).unwrap();
    std::fs::remove_dir_all(source.path()).unwrap();
    assert!(
        !source.path().exists(),
        "the source directory must be gone before the restore"
    );

    // A target beyond the archive is refused before any directory is created.
    let refused_path = host.path().join("refused");
    let refused = Database::restore_to_lsn(
        &host_base,
        &host_archive,
        &refused_path,
        archived + 1,
        &config(&refused_path),
    )
    .err()
    .expect("a target beyond the archive must be refused");
    assert!(
        refused.to_string().contains("ends at LSN"),
        "the refusal does not name the archive bound: {refused}"
    );

    let destination = host.path().join("restore");
    let test = "a_backup_and_wal_archive_restore_on_a_separate_host_within_the_rto_bound";
    let mut command = child_command(test);
    command
        .env(CHILD_MODE, "restore")
        .env(CHILD_BASE, &host_base)
        .env(CHILD_ARCHIVE, &host_archive)
        .env(CHILD_DESTINATION, &destination)
        .env(CHILD_TARGET, target.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let output = wait_bounded(command.spawn().expect("the restore process"), CHILD_BOUND);
    let report = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    assert!(
        output.status.success(),
        "the restore host failed: {}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let restored_rows = field(&report, "rows");
    let verified_rows = field(&report, "verified");
    let elapsed = Duration::from_millis(field(&report, "elapsed_ms"));
    assert_eq!(
        restored_rows,
        RESTORE_TARGET_ROW + 1,
        "the restore at LSN {target} returned {restored_rows} rows: {report}"
    );
    assert_eq!(
        verified_rows, RESTORE_BASE_ROWS,
        "the backup on the restore host did not verify its rows: {report}"
    );
    assert!(
        elapsed < RESTORE_RTO_BOUND,
        "the restore took {elapsed:?}, beyond {RESTORE_RTO_BOUND:?}"
    );

    // A third process opens the restored copy and checks every row, so the
    // restore is verified rather than trusted from one process's report.
    let restored = open(&destination);
    let rows = run(&restored, "restore_rows | pick id, value | sort id").rows;
    assert_eq!(rows.len() as u64, RESTORE_TARGET_ROW + 1);
    for row in &rows {
        let id = integer(&row[0]);
        assert!(
            id <= RESTORE_TARGET_ROW,
            "the restore at LSN {target} contains row {id}, which was written after the target"
        );
        assert_eq!(
            integer(&row[1]),
            id,
            "row {id} restored with the wrong value"
        );
    }
    assert_eq!(
        count(
            &restored,
            &format!("restore_rows | where id > {RESTORE_TARGET_ROW} | count")
        ),
        0,
        "the restore returned rows written after the target LSN"
    );
    eprintln!(
        "drill: separate-host-restore target_lsn={target} archived_lsn={archived} \
         base_rows={RESTORE_BASE_ROWS} restored_rows={restored_rows} rpo_rows=0 \
         rto_ms={}",
        elapsed.as_millis()
    );
}

// ----------------------------------------------------------- checker self-tests

#[test]
fn the_linearizability_checker_rejects_a_forged_register_history() {
    let recording = Recording::new();
    // Two writes finish, then a read returns the overwritten value.
    recording.invoke(1, Op::Write, Some(1));
    recording.returned(1, Op::Write, Some(1));
    recording.invoke(2, Op::Write, Some(2));
    recording.returned(2, Op::Write, Some(2));
    recording.invoke(3, Op::Read, None);
    recording.returned(3, Op::Read, Some(1));
    let forged = recording.snapshot();
    let outcome = check_linearizable(&forged, 0);
    assert!(
        outcome.is_err(),
        "the checker accepted a read that returned an overwritten value"
    );

    // The same shape with the read observing the newer write is linearizable.
    let recording = Recording::new();
    recording.invoke(1, Op::Write, Some(1));
    recording.returned(1, Op::Write, Some(1));
    recording.invoke(2, Op::Write, Some(2));
    recording.returned(2, Op::Write, Some(2));
    recording.invoke(3, Op::Read, None);
    recording.returned(3, Op::Read, Some(2));
    let witnessed = recording.snapshot();
    let outcome = check_linearizable(&witnessed, 0);
    assert!(outcome.is_ok(), "{}", outcome.unwrap_err());
}

#[test]
fn the_serializability_checker_rejects_a_forged_conflict_history() {
    // The classic write skew: each transaction reads the other's old value and
    // then writes, so no serial order reproduces both reads.
    let forged = vec![
        TxRecord {
            slot: 0,
            reads: vec![(0, 0)],
            writes: vec![(1, 1)],
            committed: true,
            begin: 0,
            end: 1,
        },
        TxRecord {
            slot: 1,
            reads: vec![(1, 0)],
            writes: vec![(0, 1)],
            committed: true,
            begin: 2,
            end: 3,
        },
    ];
    let outcome = check_serializable(&forged, &[0, 0], &[1, 1]);
    assert!(
        outcome.is_err(),
        "the checker accepted a write-skew history as serializable"
    );

    // A chained history in which the second transaction reads the first
    // transaction's value is serializable.
    let witnessed = vec![
        TxRecord {
            slot: 0,
            reads: vec![(0, 0)],
            writes: vec![(1, 1)],
            committed: true,
            begin: 0,
            end: 1,
        },
        TxRecord {
            slot: 1,
            reads: vec![(1, 1)],
            writes: vec![(0, 2)],
            committed: true,
            begin: 2,
            end: 3,
        },
    ];
    let outcome = check_serializable(&witnessed, &[0, 0], &[2, 1]);
    assert!(outcome.is_ok(), "{}", outcome.unwrap_err());

    // The same committed pair in the opposite real-time order has no witness,
    // because the later transaction could not have read the earlier value.
    let out_of_order = vec![
        TxRecord {
            slot: 0,
            reads: vec![(0, 0)],
            writes: vec![(1, 1)],
            committed: true,
            begin: 4,
            end: 5,
        },
        TxRecord {
            slot: 1,
            reads: vec![(1, 1)],
            writes: vec![(0, 2)],
            committed: true,
            begin: 0,
            end: 1,
        },
    ];
    let outcome = check_serializable(&out_of_order, &[0, 0], &[2, 1]);
    assert!(
        outcome.is_err(),
        "the checker accepted an order that contradicts the commit-before-begin relation"
    );
}
