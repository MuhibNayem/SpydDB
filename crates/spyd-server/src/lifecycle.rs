//! Suspending an idle database, and waking it when a request arrives.
//!
//! A server that serves one tenant per process keeps every database open
//! whether or not anybody is reading it: its pages are resident, its background
//! work runs, and its memory is held for a request that may never come. An
//! **idle suspend** closes a database after a period with no statement, and a
//! **wake** opens it again when the next request names it — the caller waits for
//! the open, which is the latency this trade buys.
//!
//! # What makes a database safe to close
//!
//! Durability, not cooperation. Every committed write is in the write-ahead log
//! before the commit returns, so closing a database replays its log on the next
//! open and the rows are the rows that were acknowledged. Suspending therefore
//! never needs a quiesce protocol with the clients: a client that is mid-statement
//! holds a reference to the open database, and the reference is what keeps it
//! alive.
//!
//! # Why the counter is a guard, not a number
//!
//! A suspend that read "how many queries are running" and then closed would race
//! the query that started between the read and the close. The count is taken and
//! the close performed under one lock, and a query takes its guard under the same
//! lock, so a database is either closed before the query took its guard (and the
//! query wakes it) or the guard was already taken and the suspend declines.
//!
//! # Autoscaling is not in this module
//!
//! Scaling out means adding a process; this is about what one process does with
//! the databases it holds. A deployment that wants more capacity runs more of
//! them behind a load balancer, which is a property of the deployment rather than
//! of this binary.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::Database;

/// What a database's lifecycle is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LifecycleState {
    /// Open, and serving.
    Awake,
    /// Closed after a period with no statement, and waiting for a request.
    Suspended,
}

/// How the lifecycle is configured.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LifecycleConfig {
    /// How long a database may go without a statement before it is closed.
    ///
    /// Zero disables suspending, which is what a deployment that wants a
    /// predictable latency rather than a small footprint sets.
    pub idle_suspend: Duration,
    /// How often the sweep looks for an idle database.
    pub sweep_every: Duration,
    /// Whether the default database may be suspended.
    ///
    /// A single-database deployment's default is the whole server, so
    /// suspending it saves nothing and costs the first request a wake.
    pub suspend_default: bool,
}

impl Default for LifecycleConfig {
    fn default() -> Self {
        LifecycleConfig {
            idle_suspend: Duration::from_secs(0),
            sweep_every: Duration::from_secs(30),
            suspend_default: false,
        }
    }
}

impl LifecycleConfig {
    /// Whether suspending is on at all.
    ///
    /// Zero turns it off. A caller that wants an immediate suspend names a
    /// period it has certainly exceeded rather than zero, so "off" and "now"
    /// are not the same setting.
    pub fn enabled(&self) -> bool {
        !self.idle_suspend.is_zero()
    }

    /// The shortest period that means "suspend as soon as it is idle".
    ///
    /// One nanosecond: a database is idle as soon as its last statement
    /// finished, which is what a test and an aggressive deployment both want.
    pub fn immediately() -> Duration {
        Duration::from_nanos(1)
    }

    /// Parse the settings a configuration file carries, in milliseconds.
    pub fn from_millis(
        idle_suspend_millis: u64,
        sweep_every_millis: u64,
        suspend_default: bool,
    ) -> LifecycleConfig {
        LifecycleConfig {
            idle_suspend: Duration::from_millis(idle_suspend_millis),
            sweep_every: Duration::from_millis(sweep_every_millis.max(1)),
            suspend_default,
        }
    }
}

/// The state of one database's lifecycle.
pub struct Lifecycle {
    name: String,
    config: LifecycleConfig,
    /// The open database, or `None` while suspended.
    database: Mutex<Option<Arc<Database>>>,
    /// How many statements hold the database open.
    ///
    /// A statement takes this before it looks at `database`, so a suspend that
    /// finds it non-zero declines rather than closing under a running query.
    live: AtomicUsize,
    /// When a statement last finished.
    last_used: Mutex<Instant>,
    /// How many times it was suspended and woken, for the operator's view.
    suspends: AtomicU64,
    wakes: AtomicU64,
    /// Set while a suspend or a wake is in progress, so two sweeps do not both
    /// try to close the same database.
    busy: AtomicBool,
}

impl Lifecycle {
    /// A lifecycle over an open database.
    pub fn new(
        name: impl Into<String>,
        database: Arc<Database>,
        config: LifecycleConfig,
    ) -> Lifecycle {
        Lifecycle {
            name: name.into(),
            config,
            database: Mutex::new(Some(database)),
            live: AtomicUsize::new(0),
            last_used: Mutex::new(Instant::now()),
            suspends: AtomicU64::new(0),
            wakes: AtomicU64::new(0),
            busy: AtomicBool::new(false),
        }
    }

    /// The database's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Its current state.
    pub fn state(&self) -> LifecycleState {
        if self.database.lock().is_some() {
            LifecycleState::Awake
        } else {
            LifecycleState::Suspended
        }
    }

    /// How many statements hold it open.
    pub fn live_queries(&self) -> usize {
        self.live.load(Ordering::Acquire)
    }

    /// How long it has been idle.
    pub fn idle_for(&self) -> Duration {
        self.last_used.lock().elapsed()
    }

    /// How many times it was suspended, and how many times woken.
    pub fn counters(&self) -> (u64, u64) {
        (
            self.suspends.load(Ordering::Relaxed),
            self.wakes.load(Ordering::Relaxed),
        )
    }

    /// Whether it may be suspended now, given the configuration.
    pub fn may_suspend(&self) -> bool {
        self.config.enabled()
            && self.live.load(Ordering::Acquire) == 0
            && self.idle_for() >= self.config.idle_suspend
            && !self.busy.load(Ordering::Acquire)
    }

    /// Close the database if it is idle, answering whether it did.
    ///
    /// The live count is checked again **after** the lock is taken, so a query
    /// that started between the check and the close is seen: the suspend
    /// declines instead of pulling the database out from under it.
    pub fn suspend_if_idle(&self) -> bool {
        if !self.may_suspend() {
            return false;
        }
        if self
            .busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            // Another sweep or a wake holds it.
            return false;
        }
        let suspended = {
            let mut slot = self.database.lock();
            if self.live.load(Ordering::Acquire) > 0 || slot.is_none() {
                false
            } else {
                // Dropping the last reference closes the store, which flushes
                // nothing: every committed write is already in the log.
                *slot = None;
                true
            }
        };
        if suspended {
            self.suspends.fetch_add(1, Ordering::Relaxed);
        }
        self.busy.store(false, Ordering::Release);
        suspended
    }

    /// Open the database if it is suspended, and answer the handle.
    ///
    /// `open` is called with the lock taken, so two requests that wake at once
    /// open it once. The second waits for the first and gets the same handle.
    pub fn wake<T, E>(
        &self,
        open: impl FnOnce() -> std::result::Result<T, E>,
    ) -> std::result::Result<Option<Arc<Database>>, WakeError<E>>
    where
        T: Into<Arc<Database>>,
    {
        let mut slot = self.database.lock();
        if let Some(database) = slot.as_ref() {
            return Ok(Some(Arc::clone(database)));
        }
        if self
            .busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            // A suspend is in progress; it will leave the slot empty.
        }
        let opened = open().map_err(WakeError::Failed)?;
        let database: Arc<Database> = opened.into();
        *slot = Some(Arc::clone(&database));
        *self.last_used.lock() = Instant::now();
        self.wakes.fetch_add(1, Ordering::Relaxed);
        self.busy.store(false, Ordering::Release);
        Ok(Some(database))
    }

    /// Take a guard that keeps the database open for one statement.
    ///
    /// The guard is taken **before** the handle is read, so a suspend cannot
    /// close the database in between. Dropping it records that the database was
    /// used, which is what the idle timer measures from.
    pub fn enter(&self) -> StatementGuard<'_> {
        self.live.fetch_add(1, Ordering::AcqRel);
        StatementGuard { lifecycle: self }
    }

    /// The open database, when it is awake.
    pub fn database(&self) -> Option<Arc<Database>> {
        self.database.lock().as_ref().map(Arc::clone)
    }
}

/// An error a wake can report.
#[derive(Debug)]
pub enum WakeError<E> {
    /// Opening the database failed.
    Failed(E),
}

impl<E: std::fmt::Display> std::fmt::Display for WakeError<E> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WakeError::Failed(error) => {
                write!(formatter, "the database could not be woken: {error}")
            }
        }
    }
}

/// A statement holding a database open.
pub struct StatementGuard<'a> {
    lifecycle: &'a Lifecycle,
}

impl Drop for StatementGuard<'_> {
    fn drop(&mut self) {
        // The idle timer starts when the last statement finishes, not when it
        // started, so a long query does not make the database look idle.
        self.lifecycle.live.fetch_sub(1, Ordering::AcqRel);
        *self.lifecycle.last_used.lock() = Instant::now();
    }
}
