//! A bounded pool that every statement runs through.
//!
//! # Why a pool and not a thread per statement
//!
//! A connection is cheap and a statement is not. A driver that opens two
//! hundred connections and sends one statement each would otherwise ask the
//! engine for two hundred simultaneous executions, each holding a query budget,
//! a plan, and the memory of its operators — and the machine has a fixed number
//! of cores to run them on. The result is not more throughput but less: every
//! execution is slower, so every statement waits longer, and the ones holding
//! the most memory win.
//!
//! So execution goes through a pool of `workers` threads. A statement that
//! arrives when every worker is busy waits in a queue, and the queue is
//! bounded: past [`PoolConfig::queue_depth`] waiters the statement is refused
//! with a retryable answer rather than queued forever, because an unbounded
//! queue converts an overload into an ever-growing latency that no client can
//! time out of.
//!
//! # What a waiter is promised
//!
//! - First in, first out among statements of the same priority. There are two
//!   priorities: an interactive statement and a background one, so a bulk load
//!   cannot starve the person at the console. Within a priority the order is
//!   arrival order.
//! - A wait it can leave. A waiter that has been queued for longer than
//!   [`PoolConfig::queue_timeout`] is refused rather than admitted late: a
//!   statement that finally runs a minute after it was asked for is a timeout
//!   the client already suffered.
//! - A cancellation it can honour. A waiter whose token is cancelled is removed
//!   from the queue and never runs, which is what lets `cancel` reach a
//!   statement that has not started.
//!
//! # What this is not
//!
//! It is not a fair scheduler by cost. A statement is admitted whole, and a
//! statement that runs for an hour holds its worker for an hour. Bounding that
//! is the query budget's job — memory and wall clock — and the pool's job is to
//! bound how many run at once and how many wait.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use crate::cancel::CancellationToken;

/// How a statement's pool is configured.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolConfig {
    /// How many statements may execute at once.
    pub workers: usize,
    /// How many may wait. Past this, a statement is refused.
    pub queue_depth: usize,
    /// How long a statement may wait before it is refused.
    pub queue_timeout: Duration,
}

impl Default for PoolConfig {
    fn default() -> PoolConfig {
        PoolConfig {
            // One worker per core is the number that makes a pool mean
            // something: below it the machine is idle, and far above it every
            // statement is slowed by the ones beside it.
            workers: std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(4),
            queue_depth: 256,
            queue_timeout: Duration::from_secs(30),
        }
    }
}

impl PoolConfig {
    /// A pool of `workers` workers and a queue of `queue_depth`.
    pub fn new(workers: usize, queue_depth: usize) -> PoolConfig {
        PoolConfig {
            workers: workers.max(1),
            queue_depth,
            queue_timeout: PoolConfig::default().queue_timeout,
        }
    }

    /// The same pool with a different queue timeout.
    pub fn with_queue_timeout(mut self, timeout: Duration) -> PoolConfig {
        self.queue_timeout = timeout;
        self
    }
}

/// Why a statement was refused rather than admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// The queue holds as many waiters as it may.
    QueueFull,
    /// The statement waited longer than the queue timeout.
    QueueTimeout,
    /// The statement was cancelled while it waited.
    Cancelled,
    /// The pool is shutting down.
    Closed,
}

impl Refused {
    /// The message a client is given, which says whether retrying helps.
    pub fn message(self, depth: usize, timeout: Duration) -> String {
        match self {
            Refused::QueueFull => format!(
                "the server has {depth} statements waiting and refuses another; this is \
                 retryable, and a connection pool with fewer connections sends fewer"
            ),
            Refused::QueueTimeout => format!(
                "the statement waited {} ms for a worker and none was free; this is retryable",
                timeout.as_millis()
            ),
            Refused::Cancelled => "the statement was cancelled while it waited".to_owned(),
            Refused::Closed => "the server is shutting down".to_owned(),
        }
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}", self.message(0, Duration::ZERO))
    }
}

/// A statement waiting for a worker.
struct Waiter {
    /// Where it sits in the queue.
    position: u64,
    /// A background statement yields to an interactive one.
    background: bool,
    /// Set when a worker picks it up, so the waiter knows it was admitted.
    admitted: bool,
    /// Set when it should leave: a timeout, a cancellation, or a shutdown.
    refused: Option<Refused>,
}

/// The state that every admission changes.
#[derive(Default)]
struct State {
    /// The waiters, in arrival order.
    queue: VecDeque<Arc<Mutex<Waiter>>>,
    /// How many statements are executing now.
    running: usize,
    /// The next arrival number.
    next: u64,
    /// Statements admitted since the pool was created.
    admitted: u64,
    /// Statements refused, by reason.
    refused_full: u64,
    refused_timeout: u64,
    refused_cancelled: u64,
    /// The longest wait one statement had.
    longest_wait: Duration,
    /// Total wait over every admitted statement.
    total_wait: Duration,
    /// How many admitted statements have run.
    completed: u64,
}

/// A point-in-time view of the pool's depth and wait.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolSnapshot {
    /// Statements executing now.
    pub running: u64,
    /// Statements waiting now.
    pub waiting: u64,
    /// How many may execute at once.
    pub workers: u64,
    /// Statements admitted since the pool was created.
    pub admitted_total: u64,
    /// Statements that finished.
    pub completed_total: u64,
    /// Statements refused because the queue was full.
    pub refused_queue_full_total: u64,
    /// Statements refused because they waited too long.
    pub refused_timeout_total: u64,
    /// Statements cancelled while waiting.
    pub refused_cancelled_total: u64,
    /// Total time statements spent waiting for a worker, in microseconds.
    pub wait_micros_total: u64,
    /// The longest single wait, in microseconds.
    pub wait_micros_longest: u64,
}

/// A pool that statements run through.
pub struct StatementPool {
    config: PoolConfig,
    state: Mutex<State>,
    /// Signalled when a worker frees or a waiter arrives.
    changed: Condvar,
    closed: AtomicBool,
    /// The statements waiting, so a shutdown or a metric can see them.
    waiting: AtomicUsize,
    /// The statements running, for the same reason.
    running: AtomicUsize,
    /// A counter that names each admitted statement, for a log line.
    next_ticket: AtomicU64,
}

impl StatementPool {
    /// A pool with `config`.
    pub fn new(config: PoolConfig) -> Arc<StatementPool> {
        Arc::new(StatementPool {
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
            closed: AtomicBool::new(false),
            waiting: AtomicUsize::new(0),
            running: AtomicUsize::new(0),
            next_ticket: AtomicU64::new(1),
            config: PoolConfig {
                workers: config.workers.max(1),
                ..config
            },
        })
    }

    /// The pool's configuration.
    pub fn config(&self) -> &PoolConfig {
        &self.config
    }

    /// A statement's slot in the pool. Dropping it frees the worker.
    pub fn acquire(
        self: &Arc<Self>,
        background: bool,
        cancellation: &CancellationToken,
    ) -> std::result::Result<StatementSlot, Refused> {
        let started = Instant::now();
        let waiter = Arc::new(Mutex::new(Waiter {
            position: 0,
            background,
            admitted: false,
            refused: None,
        }));
        {
            let mut state = self.state.lock();
            if self.closed.load(Ordering::Acquire) {
                return Err(Refused::Closed);
            }
            // A worker is free and nobody is ahead: the common case, taken
            // without ever entering the queue.
            if state.running < self.config.workers && state.queue.is_empty() {
                state.running += 1;
                state.admitted += 1;
                self.running.store(state.running, Ordering::Release);
                return Ok(StatementSlot {
                    pool: Arc::clone(self),
                    ticket: self.next_ticket.fetch_add(1, Ordering::Relaxed),
                    started,
                });
            }
            // A waiter that a full queue would refuse is refused now, before
            // it is queued, so the queue never exceeds its depth.
            if state.queue.len() >= self.config.queue_depth {
                state.refused_full += 1;
                return Err(Refused::QueueFull);
            }
            state.next += 1;
            waiter.lock().position = state.next;
            state.queue.push_back(Arc::clone(&waiter));
            self.waiting.store(state.queue.len(), Ordering::Release);
        }

        let deadline = started + self.config.queue_timeout;
        let mut state = self.state.lock();
        loop {
            if waiter.lock().admitted {
                state.running += 1;
                state.admitted += 1;
                let waited = started.elapsed();
                state.total_wait += waited;
                if waited > state.longest_wait {
                    state.longest_wait = waited;
                }
                self.running.store(state.running, Ordering::Release);
                self.waiting.store(state.queue.len(), Ordering::Release);
                return Ok(StatementSlot {
                    pool: Arc::clone(self),
                    ticket: self.next_ticket.fetch_add(1, Ordering::Relaxed),
                    started,
                });
            }
            if let Some(refused) = waiter.lock().refused {
                self.waiting.store(state.queue.len(), Ordering::Release);
                return Err(refused);
            }
            if self.closed.load(Ordering::Acquire) {
                Self::leave(&mut state, &waiter);
                state.refused_cancelled += 1;
                self.waiting.store(state.queue.len(), Ordering::Release);
                return Err(Refused::Closed);
            }
            if cancellation.is_cancelled() {
                Self::leave(&mut state, &waiter);
                waiter.lock().refused = Some(Refused::Cancelled);
                state.refused_cancelled += 1;
                self.waiting.store(state.queue.len(), Ordering::Release);
                return Err(Refused::Cancelled);
            }
            let now = Instant::now();
            if now >= deadline {
                Self::leave(&mut state, &waiter);
                waiter.lock().refused = Some(Refused::QueueTimeout);
                state.refused_timeout += 1;
                self.waiting.store(state.queue.len(), Ordering::Release);
                return Err(Refused::QueueTimeout);
            }
            // The wait is bounded by the remaining time, so a cancellation and
            // a timeout are noticed without a thread of their own.
            self.changed
                .wait_for(&mut state, (deadline - now).min(Duration::from_millis(20)));
        }
    }

    /// Remove a waiter from the queue.
    fn leave(state: &mut State, waiter: &Arc<Mutex<Waiter>>) {
        let position = waiter.lock().position;
        state.queue.retain(|one| one.lock().position != position);
    }

    /// Admit the next waiter that a free worker should take.
    ///
    /// Only a waiter that the queue holds is admitted, and the order is the
    /// queue's: an interactive statement first, then arrival order. The
    /// background priority is kept second because a bulk load that filled the
    /// queue would otherwise delay every interactive statement behind it.
    fn admit_next(&self, state: &mut State) {
        if state.running >= self.config.workers {
            return;
        }
        let Some(index) = state
            .queue
            .iter()
            .position(|waiter| !waiter.lock().background)
            .or_else(|| (!state.queue.is_empty()).then_some(0))
        else {
            return;
        };
        let waiter = state.queue.remove(index).expect("the index exists");
        waiter.lock().admitted = true;
        self.changed.notify_all();
    }

    /// Stop admitting, and release every waiter.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let mut state = self.state.lock();
        for waiter in state.queue.drain(..) {
            waiter.lock().refused = Some(Refused::Closed);
        }
        self.waiting.store(0, Ordering::Release);
        self.changed.notify_all();
    }

    /// What the pool holds now.
    pub fn snapshot(&self) -> PoolSnapshot {
        let state = self.state.lock();
        PoolSnapshot {
            running: state.running as u64,
            waiting: state.queue.len() as u64,
            workers: self.config.workers as u64,
            admitted_total: state.admitted,
            completed_total: state.completed,
            refused_queue_full_total: state.refused_full,
            refused_timeout_total: state.refused_timeout,
            refused_cancelled_total: state.refused_cancelled,
            wait_micros_total: state.total_wait.as_micros().min(u64::MAX as u128) as u64,
            wait_micros_longest: state.longest_wait.as_micros().min(u64::MAX as u128) as u64,
        }
    }

    /// The number of statements running now, for a cheap check.
    pub fn running(&self) -> usize {
        self.running.load(Ordering::Acquire)
    }

    /// The number of statements waiting now.
    pub fn waiting(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }
}

/// A statement's place in the pool.
///
/// Dropping it frees the worker and admits the next waiter, which is what makes
/// an early return, a panic, or an error release the pool exactly as a normal
/// finish does.
pub struct StatementSlot {
    pool: Arc<StatementPool>,
    ticket: u64,
    started: Instant,
}

impl std::fmt::Debug for StatementSlot {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StatementSlot")
            .field("ticket", &self.ticket)
            .field("waited", &self.started.elapsed())
            .finish()
    }
}

impl StatementSlot {
    /// The statement's number, for a log line.
    pub fn ticket(&self) -> u64 {
        self.ticket
    }

    /// How long it waited before it ran.
    pub fn waited(&self) -> Duration {
        self.started.elapsed()
    }
}

impl Drop for StatementSlot {
    fn drop(&mut self) {
        let mut state = self.pool.state.lock();
        state.running = state.running.saturating_sub(1);
        state.completed += 1;
        self.pool.running.store(state.running, Ordering::Release);
        self.pool.admit_next(&mut state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn pool(workers: usize, depth: usize) -> Arc<StatementPool> {
        StatementPool::new(
            PoolConfig::new(workers, depth).with_queue_timeout(Duration::from_millis(200)),
        )
    }

    #[test]
    fn a_free_worker_takes_a_statement_without_queueing() {
        let pool = pool(4, 8);
        let token = CancellationToken::new();
        let slot = pool.acquire(false, &token).expect("admitted");
        assert_eq!(pool.running(), 1);
        assert_eq!(pool.waiting(), 0);
        drop(slot);
        assert_eq!(pool.running(), 0);
        assert_eq!(pool.snapshot().completed_total, 1);
    }

    #[test]
    fn a_statement_that_waits_is_admitted_when_a_worker_frees() {
        let pool = pool(1, 8);
        let token = CancellationToken::new();
        let first = pool.acquire(false, &token).expect("admitted");
        let waiting = {
            let pool = Arc::clone(&pool);
            let token = token.clone();
            std::thread::spawn(move || pool.acquire(false, &token))
        };
        // The second statement is queued behind the first.
        for _ in 0..100 {
            if pool.waiting() == 1 {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(pool.waiting(), 1, "the second statement waits");
        assert_eq!(pool.running(), 1);
        drop(first);
        let slot = waiting.join().unwrap().expect("admitted");
        assert_eq!(pool.running(), 1);
        assert!(slot.waited() > Duration::ZERO);
        drop(slot);
        assert_eq!(pool.running(), 0);
    }

    #[test]
    fn a_full_queue_refuses_rather_than_growing() {
        let pool = pool(1, 1);
        let token = CancellationToken::new();
        let first = pool.acquire(false, &token).expect("admitted");
        // The one waiter fills the queue.
        let pool_for_waiter = Arc::clone(&pool);
        let waiter_token = token.clone();
        let waiting =
            std::thread::spawn(move || pool_for_waiter.acquire(false, &waiter_token));
        for _ in 0..100 {
            if pool.waiting() == 1 {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        let refused = pool.acquire(false, &token).unwrap_err();
        assert_eq!(refused, Refused::QueueFull);
        assert!(refused.message(1, Duration::ZERO).contains("retryable"));
        assert_eq!(pool.snapshot().refused_queue_full_total, 1);
        drop(first);
        drop(waiting.join().unwrap().expect("admitted"));
    }

    #[test]
    fn a_wait_that_outlives_the_timeout_is_refused() {
        let pool = pool(1, 8);
        let token = CancellationToken::new();
        let held = pool.acquire(false, &token).expect("admitted");
        let started = Instant::now();
        let refused = pool.acquire(false, &token).unwrap_err();
        assert_eq!(refused, Refused::QueueTimeout);
        assert!(
            started.elapsed() >= Duration::from_millis(190),
            "the wait honoured the timeout: {:?}",
            started.elapsed()
        );
        assert_eq!(pool.snapshot().refused_timeout_total, 1);
        drop(held);
    }

    #[test]
    fn a_cancelled_waiter_leaves_the_queue_without_running() {
        let pool = pool(1, 8);
        let token = CancellationToken::new();
        let held = pool.acquire(false, &token).expect("admitted");
        let waiting_token = CancellationToken::new();
        let pool_for_waiter = Arc::clone(&pool);
        let waiting = {
            let token = waiting_token.clone();
            std::thread::spawn(move || pool_for_waiter.acquire(false, &token))
        };
        for _ in 0..100 {
            if pool.waiting() == 1 {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        waiting_token.cancel();
        assert_eq!(
            waiting.join().unwrap().unwrap_err(),
            Refused::Cancelled,
            "a cancelled waiter never runs"
        );
        assert_eq!(pool.snapshot().refused_cancelled_total, 1);
        assert_eq!(pool.waiting(), 0);
        drop(held);
    }

    #[test]
    fn an_interactive_statement_overtakes_a_background_one() {
        let pool = pool(1, 8);
        let token = CancellationToken::new();
        let held = pool.acquire(false, &token).expect("admitted");
        // A background statement queues first.
        let background_token = token.clone();
        let pool_for_background = Arc::clone(&pool);
        let background = {
            let token = background_token.clone();
            std::thread::spawn(move || pool_for_background.acquire(true, &token))
        };
        for _ in 0..100 {
            if pool.waiting() == 1 {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        // The interactive one arrives second and is admitted first.
        let interactive_token = token.clone();
        let pool_for_interactive = Arc::clone(&pool);
        let interactive = std::thread::spawn(move || {
            pool_for_interactive.acquire(false, &interactive_token)
        });
        for _ in 0..100 {
            if pool.waiting() == 2 {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        drop(held);
        let interactive_slot = interactive.join().unwrap().expect("admitted");
        assert_eq!(
            pool.waiting(),
            1,
            "the background statement is still queued"
        );
        drop(interactive_slot);
        drop(background.join().unwrap().expect("admitted"));
    }

    #[test]
    fn a_closed_pool_refuses_what_it_holds() {
        let pool = pool(1, 8);
        let token = CancellationToken::new();
        let held = pool.acquire(false, &token).expect("admitted");
        let pool_for_waiter = Arc::clone(&pool);
        let waiter_token = token.clone();
        let waiting =
            std::thread::spawn(move || pool_for_waiter.acquire(false, &waiter_token));
        for _ in 0..100 {
            if pool.waiting() == 1 {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        pool.close();
        assert_eq!(waiting.join().unwrap().unwrap_err(), Refused::Closed);
        assert_eq!(pool.acquire(false, &token).unwrap_err(), Refused::Closed);
        drop(held);
    }

    #[test]
    fn the_snapshot_counts_workers_and_waiters() {
        let pool = pool(2, 4);
        let token = CancellationToken::new();
        let one = pool.acquire(false, &token).expect("admitted");
        let two = pool.acquire(false, &token).expect("admitted");
        let snapshot = pool.snapshot();
        assert_eq!(snapshot.workers, 2);
        assert_eq!(snapshot.running, 2);
        assert_eq!(snapshot.waiting, 0);
        assert_eq!(snapshot.admitted_total, 2);
        drop(one);
        drop(two);
    }

    #[test]
    fn concurrent_statements_never_exceed_the_workers() {
        let pool = pool(3, 64);
        let peak = Arc::new(AtomicUsize::new(0));
        let inside = Arc::new(AtomicUsize::new(0));
        let token = CancellationToken::new();
        let mut threads = Vec::new();
        for _ in 0..24 {
            let pool = Arc::clone(&pool);
            let peak = Arc::clone(&peak);
            let inside = Arc::clone(&inside);
            let token = token.clone();
            threads.push(std::thread::spawn(move || {
                let slot = pool.acquire(false, &token).expect("admitted");
                let now = inside.fetch_add(1, Ordering::AcqRel) + 1;
                peak.fetch_max(now, Ordering::AcqRel);
                std::thread::sleep(Duration::from_millis(3));
                inside.fetch_sub(1, Ordering::AcqRel);
                drop(slot);
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        assert!(
            peak.load(Ordering::Acquire) <= 3,
            "at most three ran at once, saw {}",
            peak.load(Ordering::Acquire)
        );
        let snapshot = pool.snapshot();
        assert_eq!(snapshot.running, 0);
        assert_eq!(snapshot.completed_total, 24);
        assert_eq!(snapshot.waiting, 0);
    }
}
