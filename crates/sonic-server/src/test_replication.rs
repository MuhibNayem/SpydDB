//! Controlled commit/role outcomes for protocol-boundary tests. Distributed
//! consensus behavior is covered separately by sonic-raft/raft_queries tests.
use sonic_core::{SonicError, SonicResult, config::SonicConfig};
use sonic_query::Database;
use sonic_storage::{BatchOperation, ReplicaApply, StorageReplication};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use tempfile::TempDir;

pub(crate) struct ControlledReplication {
    pub leading: AtomicBool,
    pub term: AtomicU64,
    pub uncertain_next: AtomicBool,
    pub lose_after_commit: AtomicBool,
    apply: ReplicaApply,
    index: parking_lot::Mutex<u64>,
}
impl StorageReplication for ControlledReplication {
    fn commit(&self, operations: &[BatchOperation], expected_term: Option<u64>) -> SonicResult<()> {
        let term = self.read_barrier()?;
        if expected_term.is_some_and(|expected| expected != term) {
            return Err(SonicError::Replication {
                message: "term changed".to_owned(),
                outcome_unknown: false,
            });
        }
        let mut index = self.index.lock();
        self.apply.apply_committed(*index + 1, operations)?;
        *index += 1;
        if self.uncertain_next.swap(false, Ordering::AcqRel) {
            return Err(SonicError::Replication {
                message: "commit response lost".to_owned(),
                outcome_unknown: true,
            });
        }
        if self.lose_after_commit.swap(false, Ordering::AcqRel) {
            self.leading.store(false, Ordering::Release);
        }
        Ok(())
    }
    fn read_barrier(&self) -> SonicResult<u64> {
        if !self.leading.load(Ordering::Acquire) {
            return Err(SonicError::Replication {
                message: "not leader".to_owned(),
                outcome_unknown: false,
            });
        }
        Ok(self.term.load(Ordering::Acquire))
    }
}

pub(crate) fn fixture() -> (TempDir, Arc<Database>, Arc<ControlledReplication>) {
    let dir = TempDir::new().unwrap();
    let mut config = SonicConfig::default();
    config.storage.data_dir = dir.path().to_path_buf();
    config.buffer_pool.pool_size_pages = 128;
    let mut db = Database::open(&config).unwrap();
    db.execute("create collection items { id: u64 primary, value: i64 }")
        .unwrap();
    db.execute("items | insert { id: 1, value: 10 }").unwrap();
    let gate = db
        .configure_replication(|engine| {
            let gate = Arc::new(ControlledReplication {
                leading: AtomicBool::new(true),
                term: AtomicU64::new(1),
                uncertain_next: AtomicBool::new(false),
                lose_after_commit: AtomicBool::new(false),
                apply: engine.replica_apply_handle()?,
                index: parking_lot::Mutex::new(0),
            });
            engine.attach_replication(b"protocol-test", gate.clone())?;
            Ok(gate)
        })
        .unwrap();
    (dir, Arc::new(db), gate)
}
