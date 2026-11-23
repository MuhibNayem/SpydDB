//! Bounded physical layout migration. Logical rows and indexes do not change.

use super::*;
use std::time::Duration;

/// Physical representation requested by an administrator or the age policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum StorageTier {
    /// Inline row values. Ordinary writes to row collections use this tier.
    Hot,
    /// Compressed immutable column streams with versioned row pointers.
    Cold,
}

/// A row's own timestamp field and the age that makes it eligible.
///
/// A fixed-size name rather than a `String` so that a policy stays `Copy`: it is
/// passed by value through several layers, and a heap allocation in it would
/// make every one of them a clone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventTimeCutoff {
    name: [u8; 64],
    length: u8,
    /// The cutoff in microseconds since the epoch.
    pub at: i64,
}

impl EventTimeCutoff {
    /// A cutoff on the field `name`.
    pub fn new(name: &str, at: i64) -> EventTimeCutoff {
        let mut bytes = [0u8; 64];
        // A field name longer than this is not one a collection can have: the
        // catalog refuses one over 63 bytes.
        let taken = name.len().min(63);
        bytes[..taken].copy_from_slice(&name.as_bytes()[..taken]);
        EventTimeCutoff {
            name: bytes,
            length: taken as u8,
            at,
        }
    }

    /// The field name.
    pub fn name(&self) -> &str {
        std::str::from_utf8(&self.name[..self.length as usize]).unwrap_or("")
    }
}

/// A bounded pass over one collection/tenant. A cutoff applies to the newest
/// committed row version, never to an arbitrary user timestamp field.
#[derive(Debug, Clone, Copy)]
pub struct MigrationPolicy {

    pub target: StorageTier,
    /// Only versions committed at or before this UTC microsecond timestamp.
    /// `None` requests a manual migration regardless of age.
    pub older_than_micros: Option<i64>,
    /// Maximum primary-key entries examined in one call, in 1..=256.
    pub batch_rows: usize,
    /// A row's own timestamp field and the age that makes it eligible.
    ///
    /// The cutoff above is the *commit* time, which is the right question for
    /// an age policy and the wrong one for a lifecycle stage: a backfilled row
    /// carrying last year's event time committed a second ago. When a policy
    /// names a field here, a row is eligible only when that field is at or
    /// before the cutoff — which is the event time a data stream's stage is
    /// written in.
    pub event_time: Option<EventTimeCutoff>,
    /// Do not demote a collection that has been read at least this often.
    ///
    /// Age alone cannot tell a table that was written once and is read every
    /// day from one nobody reads at all: both are equally old, and demoting the
    /// first turns every read into a walk over segments. When this is set, a
    /// policy that targets [`StorageTier::Cold`] leaves a collection the
    /// database has served this many statements for where it is.
    ///
    /// The count comes from [`Database::collection_reads`] and is per process,
    /// so it is a *recent* read rate rather than an all-time one — which is the
    /// question a demotion is asking.
    pub keep_above_reads: Option<u64>,
}

/// Resume state for one collection, tenant, and target. Reset it to start a
/// fresh pass, including to pick up rows inserted behind the previous cursor.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MigrationCursor {
    pub(crate) binding: Option<(u32, Option<u64>, StorageTier)>,
    pub(crate) next: Option<Vec<u8>>,
    pub(crate) finished: bool,
}

impl MigrationCursor {
    pub fn reset(&mut self) {
        *self = Self::default();
    }
}

/// The committed result of one bounded maintenance batch.
#[derive(Debug, Default, Clone, Copy)]
pub struct MigrationBatch {
    pub scanned: usize,
    pub moved: usize,
    /// Values exceeding the per-batch/segment budget remain in their old tier.
    pub oversized: usize,
    pub finished: bool,
    /// A backup, schema change, or collection write was busy; retry unchanged.
    pub busy: bool,
}

/// Dropping the handle wakes, stops, and joins the migration worker.
pub struct StorageTieringHandle {
    stop: SharedArc<AtomicBool>,
    worker: std::thread::Thread,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Drop for StorageTieringHandle {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.worker.unpark();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

const BATCH_BYTES: usize = 4 * 1024 * 1024;
const JOURNAL_RESERVE: usize = 64 * 1024;

impl Database {
    /// Administratively change physical layout without executing DML or firing
    /// triggers. This embedded maintenance API has the same trust boundary as
    /// backup/GC: application sessions continue to use authorized query paths.
    ///
    /// Data, statistics, pointers, the durable segment counter and existing
    /// tenant accounting commit together. Concurrent transaction writes use
    /// normal MVCC conflicts; historical snapshots keep their previous rows.
    /// Busy locks are skipped, not waited on. The cursor advances only after
    /// the batch commits successfully.
    pub fn migrate_storage(
        &self,
        tenant: Option<u64>,
        collection_name: &str,
        policy: MigrationPolicy,
        cursor: &mut MigrationCursor,
    ) -> SonicResult<MigrationBatch> {
        if !(1..=256).contains(&policy.batch_rows) {
            return Err(SonicError::InvalidArgument(
                "migration batch_rows must be in 1..=256".to_owned(),
            ));
        }
        if tenant.is_some() != self.multi_tenant {
            return Err(SonicError::InvalidArgument(
                "migration must name exactly one tenant in a multi-tenant store".to_owned(),
            ));
        }
        if self.engine.is_read_only() {
            return Err(sonic_core::error::StorageError::StoreIsReadOnly.into());
        }
        let busy = || MigrationBatch {
            busy: true,
            ..MigrationBatch::default()
        };
        let Some(_backup) = self.backup_lock.try_read() else {
            return Ok(busy());
        };
        let replica = if self.engine.replication_required() {
            match self.try_enter_replica()? {
                Some(guard) => Some(guard),
                None => return Ok(busy()),
            }
        } else {
            None
        };
        let original_cursor = cursor.clone();
        let result = (|| {
            // Transaction commits and DDL also hold catalog_lock. A regular writer
            // holds its collection lock. Together these keep the candidate rows
            // and segment allocator stable through the physical rewrite.
            let Some(_catalog) = self.catalog_lock.try_lock() else {
                return Ok(busy());
            };
            let catalog = self.catalog.load_full();
            let collection = catalog.collection_str(collection_name).ok_or_else(|| {
                SonicError::InvalidArgument(format!("there is no collection `{collection_name}`"))
            })?;
            if policy.target == StorageTier::Hot && collection.uses_segment_store() {
                return Err(SonicError::InvalidArgument(
                    "hot row migration requires a row-oriented collection".to_owned(),
                ));
            }
            // Tenant byte accounting is shared across collections. Until ordinary
            // writes use a separate tenant-accounting latch, hold all collection
            // locks for a tenant rewrite so an in-flight writer cannot later
            // install an accounting value computed before this batch.
            let locks: Vec<_> = if tenant.is_some() {
                catalog
                    .collections()
                    .map(|collection| self.lock_of(collection.id))
                    .collect()
            } else {
                vec![self.lock_of(collection.id)]
            };
            let Some(_collections): Option<Vec<_>> =
                locks.iter().map(|lock| lock.try_lock()).collect()
            else {
                return Ok(busy());
            };
            // An access-frequency policy: a collection the database is serving
            // reads for keeps its tier, because demoting it would turn every one
            // of those reads into a walk over segments. This is checked before
            // any lock is taken, so it costs one mutex and no work.
            if let Some(threshold) = policy.keep_above_reads
                && policy.target == StorageTier::Cold
            {
                let reads = self.collection_reads(collection.id);
                if reads >= threshold {
                    return Ok(MigrationBatch {
                        finished: true,
                        ..MigrationBatch::default()
                    });
                }
            }
            let binding = (collection.id, tenant, policy.target);
            if cursor.binding.is_some_and(|old| old != binding) {
                return Err(SonicError::InvalidArgument(
                    "reset the migration cursor before changing its collection, tenant, or target"
                        .to_owned(),
                ));
            }
            if cursor.finished {
                return Ok(MigrationBatch {
                    finished: true,
                    ..MigrationBatch::default()
                });
            }
            let codec = RowCodec::new(Arc::clone(collection))
                .with_tenant(tenant)
                .with_keyring(self.keyring());
            let prefix = codec.row_prefix_all();
            let end = prefix_end(&prefix);
            let snapshot = self.clock.current();
            let view = VersionedStore::new(&self.engine, &self.clock, snapshot);
            let reader = crate::versioned::VersionReader::new(&self.engine);
            // Enumerate raw primary keys, including tombstones, so a long run of
            // deleted rows cannot turn one nominally bounded call into a full scan.
            let batch = self.engine.scan_keys_batch(
                cursor.next.as_deref().unwrap_or(&prefix),
                end.as_deref(),
                policy.batch_rows,
            )?;
            let mut result = MigrationBatch::default();
            let mut next = batch.resume;
            let mut candidates = Vec::new();
            let mut held_bytes = 0;
            // Versioned rewrites retain recent heads and may spill an old value
            // into a history entry. Reserve conservatively for both, separately
            // from the candidate-data budget and new segment metadata.
            let mut journal_bytes = JOURNAL_RESERVE;
            for key in batch.keys {
                let Some(raw) = self.engine.get(&key)? else {
                    continue;
                };
                let (written_at, length) = reader.latest_metadata(&raw)?;
                result.scanned += 1;
                if policy
                    .older_than_micros
                    .is_some_and(|cutoff| written_at > cutoff)
                {
                    continue;
                }
                if length > BATCH_BYTES as u64 {
                    result.oversized += 1;
                    continue;
                }
                let Some(value) = view.get(&key)? else {
                    continue;
                };
                // A lifecycle stage is about the row's own event time, which is
                // a different question from when it was written. The row is
                // decoded to answer it, because the field is inside the row.
                if let Some(cutoff) = &policy.event_time {
                    let field = cutoff.name();
                    let at = cutoff.at;
                    let is_cold = crate::columnar::decode_pointer(&value).is_some();
                    if is_cold == (policy.target == StorageTier::Cold) {
                        continue;
                    }
                    let row = codec.decode_stored(&view, &key, &value, None)?;
                    // The row's columns are the codec's live fields, in scan
                    // order, so a field id finds the slot.
                    let event = collection
                        .field(field)
                        .and_then(|schema| {
                            codec
                                .fields
                                .iter()
                                .position(|(id, _)| *id == schema.id)
                        })
                        .and_then(|slot| row.get(slot))
                        .and_then(|value| match value {
                            sonic_core::types::datum::Value::Timestamp(micros) => Some(*micros),
                            sonic_core::types::datum::Value::I64(micros) => Some(*micros),
                            _ => None,
                        });
                    match event {
                        // A row whose time is missing or not a timestamp is
                        // not eligible: a stage never removes data it cannot
                        // age.
                        Some(event) if event <= at => {}
                        _ => continue,
                    }
                }
                let is_cold = crate::columnar::decode_pointer(&value).is_some();
                if is_cold == (policy.target == StorageTier::Cold) {
                    continue;
                }
                let row = codec.decode_stored(&view, &key, &value, None)?;
                let size = row_size(&row)
                    .saturating_add(key.len())
                    .saturating_add(value.len());
                if size > BATCH_BYTES {
                    result.oversized += 1;
                    continue;
                }
                let journal_cost = raw
                    .len()
                    .saturating_mul(2)
                    .saturating_add(key.len().saturating_mul(3))
                    .saturating_add(512);
                if journal_cost > MAX_BATCH_PAYLOAD.saturating_sub(JOURNAL_RESERVE) {
                    result.oversized += 1;
                    continue;
                }
                if held_bytes + size > BATCH_BYTES
                    || journal_bytes.saturating_add(journal_cost) > MAX_BATCH_PAYLOAD
                {
                    // Resume at this unprocessed key, not after the fetched page.
                    next = Some(key);
                    result.scanned -= 1;
                    break;
                }
                held_bytes += size;
                journal_bytes += journal_cost;
                candidates.push((key, row));
            }
            let mut operations = Vec::new();
            if policy.target == StorageTier::Cold {
                let counter_key = crate::columnar::counter_key(tenant, collection.id);
                let mut allocated = match view.get(&counter_key)? {
                    Some(bytes) => crate::columnar::decode_counter(&bytes)?,
                    None => 0,
                };
                let mut start = 0;
                while start < candidates.len() {
                    let mut end = candidates.len();
                    let encoded = loop {
                        let rows: Vec<Row> = candidates[start..end]
                            .iter()
                            .map(|(_, row)| row.clone())
                            .collect();
                        let mut layout = codec.columnar_layout();
                        layout.row_oriented = &[]; // Aged rows become real columns.
                        match crate::columnar::encode_with_stats(&layout, &rows) {
                            Ok(encoded) => break Some(encoded),
                            Err(error)
                                if crate::columnar::segment_too_large(&error)
                                    && end - start > 1 =>
                            {
                                end = start + (end - start) / 2;
                            }
                            Err(error) if crate::columnar::segment_too_large(&error) => break None,
                            Err(error) => return Err(error),
                        }
                    };
                    let Some((value, stats)) = encoded else {
                        result.oversized += 1;
                        start += 1;
                        continue;
                    };
                    allocated = allocated.checked_add(1).ok_or_else(|| {
                        SonicError::Internal("the columnar segment counter is exhausted".to_owned())
                    })?;
                    operations.push(BatchOperation::Put {
                        key: crate::columnar::segment_key(tenant, collection.id, allocated),
                        value,
                    });
                    operations.push(BatchOperation::Put {
                        key: crate::columnar::stats_key(tenant, collection.id, allocated),
                        value: stats,
                    });
                    for (ordinal, (key, _)) in candidates[start..end].iter().enumerate() {
                        operations.push(BatchOperation::Put {
                            key: key.clone(),
                            value: crate::columnar::encode_pointer(crate::columnar::Pointer {
                                segment: allocated,
                                ordinal: ordinal as u32,
                            }),
                        });
                        result.moved += 1;
                    }
                    start = end;
                }
                if result.moved > 0 {
                    operations.push(BatchOperation::Put {
                        key: counter_key,
                        value: crate::columnar::encode_counter(allocated),
                    });
                }
            } else {
                for (key, row) in &candidates {
                    operations.push(BatchOperation::Put {
                        key: key.clone(),
                        value: codec.row_value(row)?,
                    });
                    result.moved += 1;
                }
            }
            if !operations.is_empty() {
                self.migration_accounting(tenant, &view, &mut operations)?;
                crate::failpoints::hit("before-tiering-commit");
                // A transaction on another collection can change tenant usage;
                // a conflict must leave both the data and cursor unchanged.
                view.commit(&operations, Some(snapshot))?;
                crate::failpoints::hit("after-tiering-commit");
            }
            cursor.binding = Some(binding);
            cursor.next = next;
            cursor.finished = cursor.next.is_none();
            result.finished = cursor.finished;
            Ok(result)
        })();
        let result = self.finish_replica(&replica, result);
        if result.is_err() {
            *cursor = original_cursor;
        }
        result
    }

    fn migration_accounting(
        &self,
        tenant: Option<u64>,
        view: &VersionedStore<'_>,
        operations: &mut Vec<BatchOperation>,
    ) -> SonicResult<()> {
        let Some(tenant) = tenant else {
            return Ok(());
        };
        let (max_bytes, _) = self.tenant_limits(Some(tenant));
        let key = crate::catalog::tenant_usage_key(tenant);
        let usage = view.get(&key)?;
        let mut delta = 0i128;
        for operation in operations.iter() {
            let BatchOperation::Put { key, value } = operation else {
                continue;
            };
            if key.get(5) == Some(&crate::catalog::TENANT_COUNTER_MARKER) {
                continue;
            }
            let old = view.get(key)?;
            delta += (key.len() + value.len()) as i128
                - old.map_or(0, |old| key.len() + old.len()) as i128;
        }
        let Some(usage) = usage else {
            // With no baseline, a physical increase cannot safely consume a
            // finite quota. A decrease is safe; the next normal write measures
            // the complete tenant before initializing its accounting record.
            if max_bytes > 0 && delta > 0 {
                return Err(QueryError::ResourceBudgetExceeded("initialize tenant usage with a normal write before increasing its storage footprint".to_owned()).into());
            }
            return Ok(());
        };
        if usage.len() != 16 {
            return Err(SonicError::Corruption(
                "a tenant usage record is damaged".to_owned(),
            ));
        }
        let old = u64::from_le_bytes(usage[..8].try_into().expect("eight bytes"));
        let new = (i128::from(old) + delta).max(0);
        if max_bytes > 0 && delta > 0 && new > i128::from(max_bytes) {
            return Err(QueryError::ResourceBudgetExceeded(format!(
                "migration would exceed tenant {tenant}'s byte quota"
            ))
            .into());
        }
        let mut updated = Vec::with_capacity(16);
        updated.extend_from_slice(&(new.min(i128::from(u64::MAX)) as u64).to_le_bytes());
        updated.extend_from_slice(&usage[8..]); // Physical migration changes no row count.
        operations.push(BatchOperation::Put {
            key,
            value: updated,
        });
        Ok(())
    }

    /// Start opt-in age-based migration. Each tick handles at most one bounded
    /// collection/tenant batch. Finished cursors rotate fairly through all
    /// namespaces; a new pass catches inserts behind the previous cursor.
    pub fn start_storage_tiering(
        self: &SharedArc<Self>,
        interval: Duration,
        cold_after: Duration,
        batch_rows: usize,
    ) -> SonicResult<StorageTieringHandle> {
        if interval.is_zero() || !(1..=256).contains(&batch_rows) {
            return Err(SonicError::InvalidArgument(
                "tiering needs a positive interval and batch_rows in 1..=256".to_owned(),
            ));
        }
        if self.engine.is_read_only() {
            return Err(sonic_core::error::StorageError::StoreIsReadOnly.into());
        }
        let database = SharedArc::clone(self);
        let stop = SharedArc::new(AtomicBool::new(false));
        let thread_stop = SharedArc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("sonicdb-storage-tiering".to_owned())
            .spawn(move || {
                let mut active: Option<(u32, Option<u64>)> = None;
                let mut cursors = HashMap::<(u32, Option<u64>), MigrationCursor>::new();
                while !thread_stop.load(Ordering::Acquire) {
                    std::thread::park_timeout(interval);
                    if thread_stop.load(Ordering::Acquire) {
                        break;
                    }
                    let Some(metadata_guard) = database.backup_lock.try_read() else {
                        continue;
                    };
                    let catalog = database.catalog.load_full();
                    let tenants = match database.tenants() {
                        Ok(tenants) => tenants,
                        Err(error) => {
                            log::error!("tiering tenant discovery failed: {error}");
                            continue;
                        }
                    };
                    let collections: Vec<_> = catalog
                        .collections()
                        .filter(|collection| !collection.uses_segment_store())
                        .collect();
                    let namespaces = || {
                        collections.iter().flat_map(|collection| {
                            tenants.iter().map(move |tenant| (collection.id, *tenant))
                        })
                    };
                    let collection_ids: HashSet<_> =
                        collections.iter().map(|collection| collection.id).collect();
                    let tenant_ids: HashSet<_> = tenants.iter().copied().collect();
                    cursors.retain(|(collection, tenant), _| {
                        collection_ids.contains(collection) && tenant_ids.contains(tenant)
                    });
                    let selected = namespaces()
                        .filter(|candidate| active.is_none_or(|current| *candidate > current))
                        .min()
                        .or_else(|| namespaces().min());
                    let Some(selected) = selected else {
                        active = None;
                        continue;
                    };
                    active = Some(selected);
                    let cursor = cursors.entry(selected).or_default();
                    if cursor.finished {
                        cursor.reset();
                    }
                    let collection = collections
                        .iter()
                        .find(|collection| collection.id == selected.0)
                        .expect("selected from collections");
                    let cutoff = now_micros()
                        .saturating_sub(cold_after.as_micros().min(i64::MAX as u128) as i64);
                    let policy = MigrationPolicy {
                        target: StorageTier::Cold,
                        older_than_micros: Some(cutoff),
                        event_time: None,
                        batch_rows,
                        // The background worker demotes by age alone: it has no
                        // read rate to weigh, and an operator who wants one
                        // calls `migrate_storage` with it.
                        keep_above_reads: None,
                    };
                    drop(metadata_guard);
                    match database.migrate_storage(
                        selected.1,
                        &collection.qualified_name(),
                        policy,
                        cursor,
                    ) {
                        Ok(result) if result.moved > 0 || result.oversized > 0 => {
                            log::info!(
                                "storage tiering {} tenant {:?}: moved {}, oversized {}",
                                collection.qualified_name(),
                                selected.1,
                                result.moved,
                                result.oversized
                            );
                        }
                        Ok(_) => {}
                        Err(error) => {
                            log::error!(
                                "storage tiering failed for {}: {error}",
                                collection.qualified_name()
                            );
                            // A bad/quota-limited namespace must not starve others.
                            cursor.finished = true;
                        }
                    }
                    if cursor.finished {
                        cursors.remove(&selected);
                    }
                }
            })
            .map_err(|error| {
                SonicError::Internal(format!("the tiering worker cannot start: {error}"))
            })?;
        let worker = thread.thread().clone();
        Ok(StorageTieringHandle {
            stop,
            worker,
            thread: Some(thread),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oversized_legacy_values_remain_readable_without_stalling_migration() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut config = SonicConfig::default();
        config.storage.data_dir = dir.path().to_path_buf();
        let db = Database::open(&config).unwrap();
        db.execute("create collection legacy { id: u64 primary, note: text }")
            .unwrap();
        let codec = RowCodec::new(db.catalog.load().collection_str("legacy").unwrap().clone());
        let row = vec![
            Value::U64(1),
            Value::Text("x".repeat(5 * 1024 * 1024).into()),
        ];
        // Simulate a legacy/imported value supported by the 64 MiB version
        // layer, larger than the current normal writer's logical batch cap.
        VersionedStore::latest(&db.engine, &db.clock)
            .commit(
                &[BatchOperation::Put {
                    key: codec.row_key(&row).unwrap(),
                    value: codec.row_value(&row).unwrap(),
                }],
                None,
            )
            .unwrap();
        db.execute(r#"legacy | insert { id: 2, note: "after-large" }"#)
            .unwrap();
        let result = db
            .migrate_storage(
                None,
                "legacy",
                MigrationPolicy {
                    target: StorageTier::Cold,
                    older_than_micros: None,
                    event_time: None,
                    batch_rows: 256,
                    keep_above_reads: None,
                },
                &mut MigrationCursor::default(),
            )
            .unwrap();
        assert_eq!(result.oversized, 1);
        assert_eq!(result.moved, 1);
        assert!(result.finished);
        assert_eq!(
            db.execute("legacy | get id=1 | pick length(note)")
                .unwrap()
                .rows,
            vec![vec![Value::I64(5 * 1024 * 1024)]]
        );
        assert_eq!(
            db.execute("legacy | get id=2 | pick note").unwrap().rows,
            vec![vec![Value::Text("after-large".into())]]
        );
    }

    #[test]
    fn maintenance_skips_busy_backup_catalog_and_collection_locks_without_advancing() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut config = SonicConfig::default();
        config.storage.data_dir = dir.path().to_path_buf();
        let db = Database::open(&config).unwrap();
        db.execute("create collection busy { id: u64 primary, value: i64 }")
            .unwrap();
        db.execute("busy | insert { id: 1, value: 10 }").unwrap();
        let mut cursor = MigrationCursor::default();
        let policy = MigrationPolicy {
            target: StorageTier::Cold,
            older_than_micros: None,
            event_time: None,
            batch_rows: 1,
            keep_above_reads: None,
        };
        let backup = db.backup_lock.write();
        assert!(
            db.migrate_storage(None, "busy", policy, &mut cursor)
                .unwrap()
                .busy
        );
        drop(backup);
        let catalog = db.catalog_lock.lock();
        assert!(
            db.migrate_storage(None, "busy", policy, &mut cursor)
                .unwrap()
                .busy
        );
        drop(catalog);
        let id = db.catalog.load().collection_str("busy").unwrap().id;
        let lock = db.lock_of(id);
        let collection = lock.lock();
        assert!(
            db.migrate_storage(None, "busy", policy, &mut cursor)
                .unwrap()
                .busy
        );
        drop(collection);
        assert!(cursor.binding.is_none());
        assert_eq!(
            db.migrate_storage(None, "busy", policy, &mut cursor)
                .unwrap()
                .moved,
            1
        );
    }
}
