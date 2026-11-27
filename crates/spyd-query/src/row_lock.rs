//! Transaction-owned FIFO key locks supporting `FOR SHARE` and `FOR UPDATE`,
//! lock upgrades, multi-blocker deadlock detection, and savepoint downgrades.
//! Ordinary reads retain MVCC semantics.
use crate::CancellationToken;
use parking_lot::{Condvar, Mutex};
use spyd_core::{SpydResult, error::QueryError};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LockMode {
    Shared,
    #[default]
    Exclusive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockPolicy {
    Wait(Duration),
    NoWait,
    SkipLocked,
}

impl Default for LockPolicy {
    fn default() -> Self {
        Self::Wait(Duration::from_secs(30))
    }
}

struct Waiter {
    owner: u64,
    mode: LockMode,
    upgrade: bool,
    signal: Arc<Condvar>,
}

#[derive(Default)]
struct Cell {
    exclusive: Option<u64>,
    shared: HashSet<u64>,
    queue: VecDeque<Waiter>,
}

struct LockGrant {
    key: Vec<u8>,
    previous: Option<LockMode>,
}

#[derive(Default)]
struct State {
    keys: HashMap<Vec<u8>, Cell>,
    held: HashMap<u64, Vec<LockGrant>>,
    waiting: HashMap<u64, (Vec<u8>, LockMode, bool)>,
}

#[derive(Default)]
pub(crate) struct RowLocks {
    state: Mutex<State>,
}

/// Short-lived, nonblocking admission for a prepared participant's writes.
pub(crate) struct Reservation<'a> {
    locks: &'a RowLocks,
    owner: u64,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.locks.release(self.owner);
    }
}

impl RowLocks {
    pub(crate) fn reserve(&self, owner: u64) -> Reservation<'_> {
        Reservation { locks: self, owner }
    }

    pub(crate) fn acquire(
        &self,
        owner: u64,
        key: &[u8],
        mode: LockMode,
        policy: LockPolicy,
        cancellation: Option<&CancellationToken>,
    ) -> SpydResult<bool> {
        self.acquire_checked(owner, key, mode, policy, &|| {
            cancellation.map_or(Ok(()), CancellationToken::check)
        })
    }

    pub(crate) fn acquire_checked(
        &self,
        owner: u64,
        key: &[u8],
        mode: LockMode,
        policy: LockPolicy,
        check: &dyn Fn() -> SpydResult<()>,
    ) -> SpydResult<bool> {
        let mut state = self.state.lock();
        check()?;
        if state
            .keys
            .get(key)
            .is_some_and(|cell| cell.exclusive == Some(owner))
        {
            return Ok(true);
        }
        let already_shared = state
            .keys
            .get(key)
            .is_some_and(|cell| cell.shared.contains(&owner));
        if mode == LockMode::Shared && already_shared {
            return Ok(true);
        }
        if state
            .held
            .get(&owner)
            .is_some_and(|keys| keys.len() >= 65_536)
        {
            return Err(QueryError::ResourceBudgetExceeded(
                "transaction key lock limit exceeded".into(),
            )
            .into());
        }
        let can_grant_now = match mode {
            LockMode::Shared => state
                .keys
                .get(key)
                .is_none_or(|cell| cell.exclusive.is_none() && cell.queue.is_empty()),
            LockMode::Exclusive if already_shared => state
                .keys
                .get(key)
                .is_some_and(|cell| cell.exclusive.is_none() && cell.shared.len() == 1),
            LockMode::Exclusive => state.keys.get(key).is_none_or(|cell| {
                cell.exclusive.is_none() && cell.shared.is_empty() && cell.queue.is_empty()
            }),
        };
        if can_grant_now {
            let cell = state.keys.entry(key.to_vec()).or_default();
            let previous = match mode {
                LockMode::Shared => {
                    cell.shared.insert(owner);
                    None
                }
                LockMode::Exclusive => {
                    if already_shared {
                        cell.shared.remove(&owner);
                    }
                    cell.exclusive = Some(owner);
                    already_shared.then_some(LockMode::Shared)
                }
            };
            state.held.entry(owner).or_default().push(LockGrant {
                key: key.to_vec(),
                previous,
            });
            return Ok(true);
        }
        let duration = match policy {
            LockPolicy::SkipLocked => return Ok(false),
            LockPolicy::NoWait => {
                return Err(QueryError::LockUnavailable("row is locked".into()).into());
            }
            LockPolicy::Wait(duration) => duration,
        };
        let end = Instant::now()
            .checked_add(duration)
            .ok_or_else(|| QueryError::LockUnavailable("lock timeout is too large".into()))?;
        if state.waiting.contains_key(&owner) {
            return Err(QueryError::Execution(
                "a transaction cannot wait on two locks concurrently".into(),
            )
            .into());
        }
        let signal = Arc::new(Condvar::new());
        let waiter = Waiter {
            owner,
            mode,
            upgrade: already_shared,
            signal: signal.clone(),
        };
        let cell = state.keys.get_mut(key).expect("occupied");
        if already_shared {
            // Queue upgraders ahead of non-holder waiters so a single shared
            // holder upgrading does not falsely deadlock against a later writer
            // already waiting on its shared lock.
            let pos = cell.queue.iter().take_while(|w| w.upgrade).count();
            cell.queue.insert(pos, waiter);
        } else {
            cell.queue.push_back(waiter);
        }
        state
            .waiting
            .insert(owner, (key.to_vec(), mode, already_shared));
        if has_wait_cycle(&state, owner) {
            cancel_wait(&mut state, owner, key);
            return Err(QueryError::DeadlockDetected(
                "row lock wait cycle; retry the transaction".into(),
            )
            .into());
        }
        loop {
            if let Err(error) = check() {
                cancel_wait(&mut state, owner, key);
                return Err(error);
            }
            let cell = state.keys.get_mut(key).expect("wait queue exists");
            let ready = match mode {
                LockMode::Shared => {
                    cell.exclusive.is_none()
                        && !cell
                            .queue
                            .iter()
                            .take_while(|w| w.owner != owner)
                            .any(|w| w.mode == LockMode::Exclusive)
                }
                LockMode::Exclusive => {
                    cell.exclusive.is_none()
                        && cell.queue.front().is_some_and(|w| w.owner == owner)
                        && (cell.shared.is_empty()
                            || (already_shared
                                && cell.shared.len() == 1
                                && cell.shared.contains(&owner)))
                }
            };
            if ready {
                if let Some(pos) = cell.queue.iter().position(|w| w.owner == owner) {
                    cell.queue.remove(pos);
                }
                let previous = match mode {
                    LockMode::Shared => {
                        cell.shared.insert(owner);
                        wake_eligible(cell);
                        None
                    }
                    LockMode::Exclusive => {
                        if already_shared {
                            cell.shared.remove(&owner);
                        }
                        cell.exclusive = Some(owner);
                        already_shared.then_some(LockMode::Shared)
                    }
                };
                state.waiting.remove(&owner);
                state.held.entry(owner).or_default().push(LockGrant {
                    key: key.to_vec(),
                    previous,
                });
                return Ok(true);
            }
            if Instant::now() >= end {
                cancel_wait(&mut state, owner, key);
                return Err(QueryError::LockUnavailable("row lock wait timed out".into()).into());
            }
            signal.wait_for(
                &mut state,
                end.saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(10)),
            );
        }
    }

    pub(crate) fn marker(&self, owner: u64) -> usize {
        self.state.lock().held.get(&owner).map_or(0, Vec::len)
    }

    pub(crate) fn release_after(&self, owner: u64, marker: usize) {
        let mut state = self.state.lock();
        let Some(keys) = state.held.get_mut(&owner) else {
            return;
        };
        let release = keys.split_off(marker.min(keys.len()));
        if keys.is_empty() {
            state.held.remove(&owner);
        }
        for grant in release.into_iter().rev() {
            let cell = state.keys.get_mut(&grant.key).expect("owned key exists");
            match grant.previous {
                Some(LockMode::Shared) => {
                    debug_assert_eq!(cell.exclusive, Some(owner));
                    cell.exclusive = None;
                    cell.shared.insert(owner);
                    wake_eligible(cell);
                }
                Some(LockMode::Exclusive) => {
                    unreachable!("exclusive locks are never downgraded on acquire");
                }
                None => {
                    if cell.exclusive == Some(owner) {
                        cell.exclusive = None;
                    } else {
                        let removed = cell.shared.remove(&owner);
                        debug_assert!(removed);
                    }
                    if cell.exclusive.is_none() && cell.shared.is_empty() && cell.queue.is_empty() {
                        state.keys.remove(&grant.key);
                    } else {
                        wake_eligible(cell);
                    }
                }
            }
        }
    }

    pub(crate) fn release(&self, owner: u64) {
        self.release_after(owner, 0);
    }
}

fn has_wait_cycle(state: &State, start: u64) -> bool {
    let mut visited = HashSet::new();
    let mut stack = vec![start];
    while let Some(at) = stack.pop() {
        let Some((waiting_key, waiting_mode, is_upgrade)) = state.waiting.get(&at) else {
            continue;
        };
        let Some(cell) = state.keys.get(waiting_key) else {
            continue;
        };
        let mut visit = |blocker: u64| -> bool {
            if blocker == start {
                return true;
            }
            if visited.insert(blocker) {
                stack.push(blocker);
            }
            false
        };
        if let Some(ex) = cell.exclusive
            && ex != at
            && visit(ex)
        {
            return true;
        }
        if *waiting_mode == LockMode::Exclusive {
            for &sh in &cell.shared {
                if sh != at && visit(sh) {
                    return true;
                }
            }
        }
        for prev in cell.queue.iter().take_while(|w| w.owner != at) {
            let conflicts = if *is_upgrade {
                prev.upgrade
            } else {
                *waiting_mode == LockMode::Exclusive || prev.mode == LockMode::Exclusive
            };
            if conflicts && prev.owner != at && visit(prev.owner) {
                return true;
            }
        }
    }
    false
}

fn wake_eligible(cell: &mut Cell) {
    if cell.exclusive.is_some() {
        return;
    }
    let Some(front) = cell.queue.front() else {
        return;
    };
    match front.mode {
        LockMode::Exclusive => {
            if cell.shared.is_empty()
                || (front.upgrade && cell.shared.len() == 1 && cell.shared.contains(&front.owner))
            {
                front.signal.notify_one();
            }
        }
        LockMode::Shared => {
            for waiter in cell.queue.iter().take_while(|w| w.mode == LockMode::Shared) {
                waiter.signal.notify_one();
            }
        }
    }
}

fn cancel_wait(state: &mut State, owner: u64, key: &[u8]) {
    state.waiting.remove(&owner);
    let cell = state.keys.get_mut(key).expect("waiting key exists");
    cell.queue.retain(|w| w.owner != owner);
    if cell.exclusive.is_none() && cell.shared.is_empty() && cell.queue.is_empty() {
        state.keys.remove(key);
    } else {
        wake_eligible(cell);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waiters_are_fifo_and_skips_and_cancellations_leave_no_queue_entry() {
        let locks = RowLocks::default();
        locks
            .acquire(1, b"key", LockMode::Exclusive, LockPolicy::NoWait, None)
            .unwrap();
        assert!(
            !locks
                .acquire(2, b"key", LockMode::Exclusive, LockPolicy::SkipLocked, None)
                .unwrap()
        );
        assert!(
            locks
                .acquire(2, b"key", LockMode::Exclusive, LockPolicy::NoWait, None)
                .is_err()
        );
        std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                locks
                    .acquire(2, b"key", LockMode::Exclusive, LockPolicy::default(), None)
                    .unwrap();
                assert_eq!(
                    locks.state.lock().keys[b"key".as_slice()].exclusive,
                    Some(2)
                );
                locks.release(2);
            });
            while !locks.state.lock().waiting.contains_key(&2) {
                std::thread::yield_now();
            }
            let second = scope.spawn(|| {
                locks
                    .acquire(3, b"key", LockMode::Exclusive, LockPolicy::default(), None)
                    .unwrap();
                locks.release(3);
            });
            while !locks.state.lock().waiting.contains_key(&3) {
                std::thread::yield_now();
            }
            locks.release(1);
            first.join().unwrap();
            second.join().unwrap();
        });
        assert!(locks.state.lock().keys.is_empty());
        locks
            .acquire(1, b"key", LockMode::Exclusive, LockPolicy::NoWait, None)
            .unwrap();
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(
            locks
                .acquire(
                    4,
                    b"key",
                    LockMode::Exclusive,
                    LockPolicy::default(),
                    Some(&cancel),
                )
                .is_err()
        );
        assert!(
            locks
                .acquire(
                    4,
                    b"key",
                    LockMode::Exclusive,
                    LockPolicy::Wait(Duration::ZERO),
                    None,
                )
                .is_err()
        );
        locks.release(1);
        assert!(locks.state.lock().keys.is_empty());
    }

    #[test]
    fn deadlock_detection_breaks_cross_key_wait_cycles() {
        let locks = RowLocks::default();
        locks
            .acquire(1, b"a", LockMode::Exclusive, LockPolicy::NoWait, None)
            .unwrap();
        locks
            .acquire(2, b"b", LockMode::Exclusive, LockPolicy::NoWait, None)
            .unwrap();
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                locks
                    .acquire(1, b"b", LockMode::Exclusive, LockPolicy::default(), None)
                    .unwrap();
                locks.release(1);
            });
            while !locks.state.lock().waiting.contains_key(&1) {
                std::thread::yield_now();
            }
            assert!(matches!(
                locks.acquire(2, b"a", LockMode::Exclusive, LockPolicy::default(), None),
                Err(spyd_core::SpydError::Query(QueryError::DeadlockDetected(_)))
            ));
            locks.release(2);
            waiter.join().unwrap();
        });
        assert!(locks.state.lock().keys.is_empty());
    }

    #[test]
    fn shared_locks_coexist_block_exclusive_and_wake_together() {
        let locks = RowLocks::default();
        assert!(
            locks
                .acquire(1, b"k", LockMode::Shared, LockPolicy::NoWait, None)
                .unwrap()
        );
        assert!(
            locks
                .acquire(2, b"k", LockMode::Shared, LockPolicy::NoWait, None)
                .unwrap()
        );
        assert!(
            locks
                .acquire(3, b"k", LockMode::Exclusive, LockPolicy::NoWait, None)
                .is_err()
        );
        assert!(
            !locks
                .acquire(3, b"k", LockMode::Exclusive, LockPolicy::SkipLocked, None)
                .unwrap()
        );
        // Release both shared holders, then hold exclusive and queue two shared waiters.
        locks.release(1);
        assert!(
            locks
                .acquire(3, b"k", LockMode::Exclusive, LockPolicy::NoWait, None)
                .is_err()
        );
        locks.release(2);
        assert!(
            locks
                .acquire(3, b"k", LockMode::Exclusive, LockPolicy::NoWait, None)
                .unwrap()
        );
        std::thread::scope(|scope| {
            let s1 = scope.spawn(|| {
                locks
                    .acquire(10, b"k", LockMode::Shared, LockPolicy::default(), None)
                    .unwrap();
            });
            let s2 = scope.spawn(|| {
                locks
                    .acquire(11, b"k", LockMode::Shared, LockPolicy::default(), None)
                    .unwrap();
            });
            while !locks.state.lock().waiting.contains_key(&10)
                || !locks.state.lock().waiting.contains_key(&11)
            {
                std::thread::yield_now();
            }
            locks.release(3);
            s1.join().unwrap();
            s2.join().unwrap();
        });
        {
            let state = locks.state.lock();
            let cell = &state.keys[b"k".as_slice()];
            assert!(cell.exclusive.is_none());
            assert!(cell.shared.contains(&10));
            assert!(cell.shared.contains(&11));
        }
        locks.release(10);
        locks.release(11);
        assert!(locks.state.lock().keys.is_empty());
    }

    #[test]
    fn shared_to_exclusive_upgrade_deadlock_and_savepoint_downgrade() {
        let locks = RowLocks::default();
        // Sole shared holder upgrades cleanly and downgrades on savepoint rollback.
        locks
            .acquire(1, b"k", LockMode::Shared, LockPolicy::NoWait, None)
            .unwrap();
        let sp = locks.marker(1);
        locks
            .acquire(1, b"k", LockMode::Exclusive, LockPolicy::NoWait, None)
            .unwrap();
        assert!(
            locks
                .acquire(2, b"k", LockMode::Shared, LockPolicy::NoWait, None)
                .is_err()
        );
        locks.release_after(1, sp);
        // Now tx 1 holds Shared again; tx 2 can acquire Shared, not Exclusive.
        assert!(
            locks
                .acquire(2, b"k", LockMode::Shared, LockPolicy::NoWait, None)
                .unwrap()
        );
        assert!(
            locks
                .acquire(3, b"k", LockMode::Exclusive, LockPolicy::NoWait, None)
                .is_err()
        );
        // Both tx 1 and tx 2 try to upgrade -> immediate deadlock detection.
        std::thread::scope(|scope| {
            let up1 = scope.spawn(|| {
                locks
                    .acquire(1, b"k", LockMode::Exclusive, LockPolicy::default(), None)
                    .unwrap();
                locks.release(1);
            });
            while !locks.state.lock().waiting.contains_key(&1) {
                std::thread::yield_now();
            }
            assert!(matches!(
                locks.acquire(2, b"k", LockMode::Exclusive, LockPolicy::default(), None),
                Err(spyd_core::SpydError::Query(QueryError::DeadlockDetected(_)))
            ));
            locks.release(2);
            up1.join().unwrap();
        });
        assert!(locks.state.lock().keys.is_empty());
    }
}
