//! Transaction-owned FIFO key locks. Ordinary reads retain MVCC semantics.
use crate::CancellationToken;
use parking_lot::{Condvar, Mutex};
use spyd_core::{SpydResult, error::QueryError};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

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
#[derive(Default)]
struct Cell {
    owner: Option<u64>,
    queue: VecDeque<(u64, Arc<Condvar>)>,
}
#[derive(Default)]
struct State {
    keys: HashMap<Vec<u8>, Cell>,
    held: HashMap<u64, Vec<Vec<u8>>>,
    waiting: HashMap<u64, Vec<u8>>,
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
        policy: LockPolicy,
        cancellation: Option<&CancellationToken>,
    ) -> SpydResult<bool> {
        self.acquire_checked(owner, key, policy, &|| {
            cancellation.map_or(Ok(()), CancellationToken::check)
        })
    }

    pub(crate) fn acquire_checked(
        &self,
        owner: u64,
        key: &[u8],
        policy: LockPolicy,
        check: &dyn Fn() -> SpydResult<()>,
    ) -> SpydResult<bool> {
        let mut state = self.state.lock();
        check()?;
        if state
            .keys
            .get(key)
            .is_some_and(|cell| cell.owner == Some(owner))
        {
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
        let free = state
            .keys
            .get(key)
            .is_none_or(|cell| cell.owner.is_none() && cell.queue.is_empty());
        if free {
            state.keys.entry(key.to_vec()).or_default().owner = Some(owner);
            state.held.entry(owner).or_default().push(key.to_vec());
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
        state
            .keys
            .get_mut(key)
            .expect("occupied")
            .queue
            .push_back((owner, signal.clone()));
        state.waiting.insert(owner, key.to_vec());
        // Include queued predecessors as blockers, not only the current owner.
        let mut seen = HashSet::new();
        let mut at = owner;
        loop {
            let Some(waiting) = state.waiting.get(&at) else {
                break;
            };
            let cell = &state.keys[waiting];
            let blocker = cell
                .queue
                .iter()
                .take_while(|(id, _)| *id != at)
                .last()
                .map(|(id, _)| *id)
                .or(cell.owner);
            let Some(next) = blocker else {
                break;
            };
            if next == owner || !seen.insert(next) {
                cancel_wait(&mut state, owner, key);
                return Err(QueryError::DeadlockDetected(
                    "row lock wait cycle; retry the transaction".into(),
                )
                .into());
            }
            at = next;
        }
        loop {
            if let Err(error) = check() {
                cancel_wait(&mut state, owner, key);
                return Err(error);
            }
            let cell = state.keys.get_mut(key).expect("wait queue exists");
            if cell.owner.is_none() && cell.queue.front().is_some_and(|(id, _)| *id == owner) {
                cell.queue.pop_front();
                cell.owner = Some(owner);
                state.waiting.remove(&owner);
                state.held.entry(owner).or_default().push(key.to_vec());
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
        for key in release {
            let cell = state.keys.get_mut(&key).expect("owned key exists");
            debug_assert_eq!(cell.owner, Some(owner));
            cell.owner = None;
            if let Some((_, signal)) = cell.queue.front() {
                signal.notify_one();
            } else {
                state.keys.remove(&key);
            }
        }
    }
    pub(crate) fn release(&self, owner: u64) {
        self.release_after(owner, 0);
    }
}
fn cancel_wait(state: &mut State, owner: u64, key: &[u8]) {
    state.waiting.remove(&owner);
    let cell = state.keys.get_mut(key).expect("waiting key exists");
    cell.queue.retain(|(id, _)| *id != owner);
    if cell.owner.is_none() {
        if let Some((_, signal)) = cell.queue.front() {
            signal.notify_one();
        } else {
            state.keys.remove(key);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn waiters_are_fifo_and_skips_and_cancellations_leave_no_queue_entry() {
        let locks = RowLocks::default();
        locks.acquire(1, b"key", LockPolicy::NoWait, None).unwrap();
        assert!(
            !locks
                .acquire(2, b"key", LockPolicy::SkipLocked, None)
                .unwrap()
        );
        assert!(locks.acquire(2, b"key", LockPolicy::NoWait, None).is_err());
        std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                locks
                    .acquire(2, b"key", LockPolicy::default(), None)
                    .unwrap();
                assert_eq!(locks.state.lock().keys[b"key".as_slice()].owner, Some(2));
                locks.release(2);
            });
            while !locks.state.lock().waiting.contains_key(&2) {
                std::thread::yield_now();
            }
            let second = scope.spawn(|| {
                locks
                    .acquire(3, b"key", LockPolicy::default(), None)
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
        locks.acquire(1, b"key", LockPolicy::NoWait, None).unwrap();
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(
            locks
                .acquire(4, b"key", LockPolicy::default(), Some(&cancel))
                .is_err()
        );
        assert!(
            locks
                .acquire(4, b"key", LockPolicy::Wait(Duration::ZERO), None)
                .is_err()
        );
        locks.release(1);
        assert!(locks.state.lock().keys.is_empty());
    }
    #[test]
    fn deadlock_detection_breaks_cross_key_wait_cycles() {
        let locks = RowLocks::default();
        locks.acquire(1, b"a", LockPolicy::NoWait, None).unwrap();
        locks.acquire(2, b"b", LockPolicy::NoWait, None).unwrap();
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                locks.acquire(1, b"b", LockPolicy::default(), None).unwrap();
                locks.release(1);
            });
            while !locks.state.lock().waiting.contains_key(&1) {
                std::thread::yield_now();
            }
            assert!(matches!(
                locks.acquire(2, b"a", LockPolicy::default(), None),
                Err(spyd_core::SpydError::Query(QueryError::DeadlockDetected(_)))
            ));
            locks.release(2);
            waiter.join().unwrap();
        });
        assert!(locks.state.lock().keys.is_empty());
    }
}
