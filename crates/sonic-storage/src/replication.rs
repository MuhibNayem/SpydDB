//! Consensus commit boundary and trusted state-machine application.

use crate::{BatchOperation, engine::EngineInner};
use sonic_core::{SonicError, SonicResult};
use std::sync::Arc;

/// Node-local metadata, never accepted in replicated application proposals.
pub const LOCAL_NAMESPACE: u8 = 0x7B;
pub(crate) const BINDING_KEY: &[u8] = &[LOCAL_NAMESPACE, 0];
pub const APPLIED_KEY: &[u8] = &[LOCAL_NAMESPACE, 1];

/// Synchronous bridge from storage callers to the consensus worker. A successful
/// commit means quorum persistence AND durable local state-machine application.
/// An error after proposal may have an unknown outcome; callers must not blindly
/// retry non-idempotent logical operations.
pub trait StorageReplication: Send + Sync {
    fn commit(&self, operations: &[BatchOperation], expected_term: Option<u64>) -> SonicResult<()>;
    /// A quorum round trip plus apply barrier, returning the leadership term.
    fn read_barrier(&self) -> SonicResult<u64>;
}

thread_local! {
    static TERMS: std::cell::RefCell<std::collections::HashMap<usize, Vec<u64>>> =
        std::cell::RefCell::new(std::collections::HashMap::new());
}

/// A thread-bound planning fence. Public engine writes within the scope must
/// still be proposed in the leadership term that authorized their reads.
/// The state-machine applier does not use this scope: it applies committed log
/// entries independently, including while the query caller waits for them.
pub struct ReplicationTermScope {
    inner: Arc<EngineInner>,
    _thread: std::marker::PhantomData<std::rc::Rc<()>>,
}
impl ReplicationTermScope {
    pub(crate) fn enter(inner: &Arc<EngineInner>, term: u64) -> Self {
        let identity = Arc::as_ptr(inner) as usize;
        TERMS.with(|terms| terms.borrow_mut().entry(identity).or_default().push(term));
        Self {
            inner: Arc::clone(inner),
            _thread: std::marker::PhantomData,
        }
    }
}
impl Drop for ReplicationTermScope {
    fn drop(&mut self) {
        let identity = Arc::as_ptr(&self.inner) as usize;
        TERMS.with(|terms| {
            let mut terms = terms.borrow_mut();
            if let Some(stack) = terms.get_mut(&identity) {
                stack.pop();
                if stack.is_empty() {
                    terms.remove(&identity);
                }
            }
        });
    }
}
pub(crate) fn expected_term(inner: &Arc<EngineInner>) -> Option<u64> {
    TERMS.with(|terms| {
        terms
            .borrow()
            .get(&(Arc::as_ptr(inner) as usize))
            .and_then(|stack| stack.last())
            .copied()
    })
}

/// Capability held by the consensus worker. Metadata persistence stays local;
/// state-machine batches atomically update their applied log index.
#[derive(Clone)]
pub struct ReplicaApply {
    pub(crate) inner: Arc<EngineInner>,
}

impl ReplicaApply {
    pub fn get(&self, key: &[u8]) -> SonicResult<Option<Vec<u8>>> {
        self.inner.replica_get(key)
    }

    pub fn applied_index(&self) -> SonicResult<u64> {
        decode_index(self.get(APPLIED_KEY)?)
    }

    /// Every application key and value, in key order, for a snapshot.
    pub fn application_image(&self) -> SonicResult<Vec<(Vec<u8>, Vec<u8>)>> {
        self.inner.replica_image()
    }

    /// Replace the application state with a snapshot's image, at `index`.
    pub fn install_image(&self, index: u64, image: &[(Vec<u8>, Vec<u8>)]) -> SonicResult<()> {
        self.inner.replica_install(index, image)
    }

    pub fn apply_committed(&self, index: u64, operations: &[BatchOperation]) -> SonicResult<()> {
        self.inner.replica_apply(index, operations)
    }

    /// Store durable Raft log/hard-state records. This capability refuses all
    /// application namespaces; it cannot be used to bypass quorum application.
    pub fn persist_metadata(&self, operations: &[BatchOperation]) -> SonicResult<()> {
        if operations.iter().any(|operation| {
            operation.key().first() != Some(&LOCAL_NAMESPACE)
                || operation.key() == APPLIED_KEY
                || operation.key() == BINDING_KEY
        }) {
            return Err(SonicError::InvalidArgument(
                "consensus metadata writes must stay in their reserved namespace".to_owned(),
            ));
        }
        self.inner.apply_batch(operations)
    }
}

pub(crate) fn decode_index(value: Option<Vec<u8>>) -> SonicResult<u64> {
    match value {
        None => Ok(0),
        Some(bytes) => bytes
            .as_slice()
            .try_into()
            .map(u64::from_le_bytes)
            .map_err(|_| {
                SonicError::Corruption("the consensus applied index is damaged".to_owned())
            }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StorageEngine;
    use sonic_core::config::{SonicConfig, WalDurability};

    #[test]
    fn committed_application_is_consecutive_durable_and_idempotent() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut config = SonicConfig::default();
        config.storage.data_dir = dir.path().to_path_buf();
        let engine = StorageEngine::open(&config).unwrap();
        let apply = engine.replica_apply_handle().unwrap();
        let put = |value: &[u8]| BatchOperation::Put {
            key: b"key".to_vec(),
            value: value.to_vec(),
        };
        apply.apply_committed(1, &[put(b"first")]).unwrap();
        apply
            .apply_committed(1, &[put(b"must-not-reapply")])
            .unwrap();
        assert_eq!(
            engine.get(b"key").unwrap().as_deref(),
            Some(b"first".as_slice())
        );
        assert!(apply.apply_committed(3, &[put(b"gap")]).is_err());
        assert_eq!(apply.applied_index().unwrap(), 1);
        apply.apply_committed(2, &[]).unwrap();
        drop(apply);
        drop(engine);
        let engine = StorageEngine::open(&config).unwrap();
        assert_eq!(
            engine
                .replica_apply_handle()
                .unwrap()
                .applied_index()
                .unwrap(),
            2
        );
        assert_eq!(
            engine.get(b"key").unwrap().as_deref(),
            Some(b"first".as_slice())
        );
    }

    #[test]
    fn local_persistence_and_application_cannot_cross_reserved_boundaries() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut config = SonicConfig::default();
        config.storage.data_dir = dir.path().to_path_buf();
        let engine = StorageEngine::open(&config).unwrap();
        let apply = engine.replica_apply_handle().unwrap();
        for key in [b"application".as_slice(), APPLIED_KEY, BINDING_KEY] {
            assert!(
                apply
                    .persist_metadata(&[BatchOperation::Put {
                        key: key.to_vec(),
                        value: vec![1]
                    }])
                    .is_err()
            );
        }
        assert!(
            apply
                .apply_committed(
                    1,
                    &[BatchOperation::Delete {
                        key: APPLIED_KEY.to_vec()
                    }]
                )
                .is_err()
        );
        assert_eq!(apply.applied_index().unwrap(), 0);
    }

    #[test]
    fn asynchronous_durability_cannot_back_consensus_acknowledgements() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut config = SonicConfig::default();
        config.storage.data_dir = dir.path().to_path_buf();
        config.wal.durability = WalDurability::Async;
        let engine = StorageEngine::open(&config).unwrap();
        assert!(engine.replica_apply_handle().is_err());
    }
}
