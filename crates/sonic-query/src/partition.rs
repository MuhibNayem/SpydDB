//! Stable partition routing.
//!
//! A row is placed by the canonical bytes of its partition-key value. The
//! hash is fixed so that reopening the database, replaying WAL, and pruning a
//! scan all name the same partition. Changing this function requires a key
//! format version bump.

/// The number of hash buckets of a collection written in the partitioned
/// format.
///
/// The count is fixed rather than configured: every build that reads the
/// collection has to name the same partition for a value, and a change of the
/// count would require rewriting every key.
pub const PARTITION_BUCKETS: u32 = 16;

/// Stable 64-bit FNV-1a hash.
fn hash64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

/// The partition that a canonical partition-key value belongs to.
///
/// `buckets` must be non-zero; a collection without partitions does not call
/// this function.
pub fn partition_of(key: &[u8], buckets: u32) -> u32 {
    debug_assert!(buckets > 0);
    (hash64(key) % u64::from(buckets)) as u32
}

/// The range partition of a value.
///
/// `bounds` are ordered upper bounds: a value below the first bound is in
/// partition zero, a value at or above a bound advances one partition, and a
/// value at or above the last bound is in the last partition.
pub fn range_partition_of(
    value: &sonic_core::types::datum::Value,
    bounds: &[sonic_core::types::datum::Value],
) -> u32 {
    let mut partition = 0;
    for bound in bounds {
        if crate::types::compare(value, bound) == Some(std::cmp::Ordering::Less) {
            break;
        }
        partition += 1;
    }
    partition
}

/// The list partition of a value.
///
/// Each listed value owns one partition and every value that is not listed
/// belongs to the final default partition.
pub fn list_partition_of(
    value: &sonic_core::types::datum::Value,
    values: &[sonic_core::types::datum::Value],
) -> u32 {
    values
        .iter()
        .position(|listed| crate::types::compare(value, listed) == Some(std::cmp::Ordering::Equal))
        .map_or(values.len() as u32, |position| position as u32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routing_is_stable_and_in_range() {
        assert_eq!(
            partition_of(b"alice", PARTITION_BUCKETS),
            partition_of(b"alice", PARTITION_BUCKETS)
        );
        for key in [b"a".as_slice(), b"b", b"alice", b"2026-11-02"] {
            assert!(partition_of(key, PARTITION_BUCKETS) < PARTITION_BUCKETS);
        }
        assert_eq!(PARTITION_BUCKETS, 16);
    }

    #[test]
    fn different_keys_are_not_all_in_one_bucket() {
        let buckets = (0..32)
            .map(|id| partition_of(id.to_string().as_bytes(), 8))
            .collect::<std::collections::BTreeSet<_>>();
        assert!(buckets.len() > 1);
    }
}
