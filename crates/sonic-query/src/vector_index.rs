//! The vector index: the exact entries, the distances, and the bounds.
//!
//! # What this build stores
//!
//! A vector index is created as `using hnsw`. It stores two structures: the
//! exact entry of every vector of a collection, and one HNSW graph for each
//! distance metric ([`crate::hnsw`]). A nearest-neighbor query reads the
//! graph to choose the rows that it inspects, checks every row it returns
//! against its exact entry, and falls back to a scan of the exact entries
//! when the graph is absent, cannot answer, or measures below the recall
//! floor of [`crate::hnsw::RECALL_FLOOR`] on a small collection. The exact
//! entries are therefore always the source of truth: a graph can make a
//! query cheaper, but it can never add, drop, or reorder a row that the
//! exact scan would answer with.
//!
//! # The entries of an index
//!
//! Everything of an index lives under the prefix of its identifier:
//!
//! ```text
//! meta key   = <index prefix> 0x00
//! meta value = 0x01 <dimensions: u32> <count: u64>
//! entry key  = <index prefix> 0x01 <primary key bytes>
//! entry value= 0x01 <dimensions: u32> <dimension f32 values, little endian>
//! graph meta = <index prefix> 0x03 <metric tag>
//! graph node = <index prefix> 0x02 <metric tag> <primary key bytes>
//! ```
//!
//! The entries live in the data namespace, so the store versions them with
//! the rows and the writes of a statement put them in the same batch as the
//! row. Dropping or truncating a collection frees them with the rows,
//! because the reclaimer removes every key under the prefix of the index.
//!
//! The graph meta entry counts the nodes of the graph and names its entry
//! point, its widest level, and its construction parameters. The meta entry
//! of the flat form is written by older builds; this build keeps the graph
//! meta as the count that a query checks. A graph that loses a node, names a
//! row without an entry, or disagrees with the exact entry of a row is
//! refused as damage instead of answered approximately.
//!
//! # The distance
//!
//! `l2` is the Euclidean distance, and `cosine` is one minus the cosine
//! similarity. Both are computed in `f64` from the `f32` values of the
//! vectors, exactly as `vector_distance` and `vector_similarity` compute
//! them, so an index scan and a scan of the rows agree to the last bit. A
//! zero vector has no direction; its cosine distance is `1.0` (no
//! similarity) rather than an error, so that a row that holds one can be
//! indexed and ordered deterministically.

use sonic_core::error::QueryError;
use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};
use sonic_storage::BatchOperation;

use crate::catalog::IndexSchema;
use crate::exec::{Budget, RowCodec};
use crate::hnsw;
use crate::store::Store;

/// Largest `k` that one nearest-neighbor query may ask for.
///
/// The rows of the answer are held in memory, so the bound keeps a query
/// from asking for the whole collection at once; page through the answer
/// with several queries when more rows are needed.
pub const MAX_K: usize = 10_000;

/// Largest number of vectors that one query may read.
///
/// The bound applies to the entries that an index scan reads and to the rows
/// that a brute-force scan reads. A collection larger than this is searched
/// with a smaller `k` and a condition that narrows it, or with a build that
/// has a graph; it is refused rather than answered from part of the
/// collection.
pub const MAX_CANDIDATES: usize = 1_000_000;

/// Largest number of dimensions that an indexed vector may hold.
///
/// The catalog limits a `vector(n)` field to the same bound, because an
/// index entry has to fit one versioned value. A catalog that describes a
/// larger vector is refused rather than truncated.
pub const MAX_DIMENSIONS: usize = sonic_storage::MAX_ENTRY_PAYLOAD / 4;

/// The tag of the meta entry under the prefix of an index.
const META_TAG: u8 = 0x00;
/// The tag of the entries under the prefix of an index.
const ENTRY_TAG: u8 = 0x01;
/// Version of the encoding of an entry, a meta entry, and a posting.
const FORMAT: u8 = 1;

/// How the distance of two vectors is measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorMetric {
    /// Euclidean distance.
    L2,
    /// One minus the cosine similarity.
    Cosine,
}

impl VectorMetric {
    /// The metric that `word` names, if it names one.
    pub fn parse(word: &str) -> Option<VectorMetric> {
        match word.to_ascii_lowercase().as_str() {
            "l2" | "euclidean" => Some(VectorMetric::L2),
            "cosine" => Some(VectorMetric::Cosine),
            _ => None,
        }
    }

    /// The word that the metric is written with.
    pub fn as_str(self) -> &'static str {
        match self {
            VectorMetric::L2 => "l2",
            VectorMetric::Cosine => "cosine",
        }
    }

    /// The distance of `a` and `b` under this metric.
    ///
    /// The vectors must have the same length; the callers check it, because
    /// a mismatch is a statement error rather than a distance.
    pub fn distance(self, a: &[f32], b: &[f32]) -> f64 {
        debug_assert_eq!(a.len(), b.len());
        match self {
            VectorMetric::L2 => {
                let mut sum = 0.0f64;
                for (left, right) in a.iter().zip(b) {
                    let delta = f64::from(*left) - f64::from(*right);
                    sum += delta * delta;
                }
                sum.sqrt()
            }
            VectorMetric::Cosine => {
                let mut dot = 0.0f64;
                let mut left_norm = 0.0f64;
                let mut right_norm = 0.0f64;
                for (left, right) in a.iter().zip(b) {
                    let left = f64::from(*left);
                    let right = f64::from(*right);
                    dot += left * right;
                    left_norm += left * left;
                    right_norm += right * right;
                }
                let denominator = left_norm.sqrt() * right_norm.sqrt();
                if denominator == 0.0 {
                    // A zero vector has no direction. It is equally distant
                    // from every vector rather than undefined, so that an
                    // ordered answer always exists.
                    return 1.0;
                }
                (1.0 - dot / denominator).clamp(0.0, 2.0)
            }
        }
    }
}

/// The meta entry of an index: how many vectors it holds and how wide they
/// are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Meta {
    pub dimensions: u32,
    pub count: u64,
}

/// The dimensions that the field of `index` holds.
pub fn expected_dimensions(codec: &RowCodec, index: &IndexSchema) -> SonicResult<u32> {
    let [field] = index.fields.as_slice() else {
        return Err(SonicError::Corruption(format!(
            "the vector index `{}` does not read exactly one field",
            index.name
        )));
    };
    let position = codec.position(*field);
    match &codec.fields[position].1 {
        sonic_core::types::datum::DataType::Vector { dimensions }
            if *dimensions > 0 && *dimensions as usize <= MAX_DIMENSIONS =>
        {
            Ok(*dimensions)
        }
        sonic_core::types::datum::DataType::Vector { dimensions } => {
            Err(SonicError::Corruption(format!(
                "the vector index `{}` reads a field of {dimensions} dimensions, which an index \
                 cannot hold",
                index.name
            )))
        }
        other => Err(SonicError::Corruption(format!(
            "the vector index `{}` reads a field of type {other}, which holds no vectors",
            index.name
        ))),
    }
}

/// The prefix that every entry of `index` starts with.
pub fn entries_prefix(codec: &RowCodec, index: &IndexSchema) -> Vec<u8> {
    let mut prefix = codec.index_prefix_of(index.id);
    prefix.push(ENTRY_TAG);
    prefix
}

/// The key of the meta entry of `index`.
pub fn meta_key(codec: &RowCodec, index: &IndexSchema) -> Vec<u8> {
    let mut key = codec.index_prefix_of(index.id);
    key.push(META_TAG);
    key
}

/// The key of the entry of the row whose encoded primary key is `primary`.
pub fn entry_key(prefix: &[u8], primary: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len() + primary.len());
    key.extend_from_slice(prefix);
    key.extend_from_slice(primary);
    key
}

/// The primary key of the row that an entry names, given the prefix that
/// [`entries_prefix`] returns.
pub fn entry_primary<'a>(key: &'a [u8], prefix: &[u8]) -> SonicResult<&'a [u8]> {
    let primary = key
        .get(prefix.len()..)
        .ok_or_else(|| damaged("a vector index entry is shorter than its prefix"))?;
    if primary.is_empty() {
        return Err(damaged("a vector index entry names no row"));
    }
    Ok(primary)
}

/// The value of an entry: the dimensions and the values of a vector.
pub fn encode_vector(values: &[f32]) -> SonicResult<Vec<u8>> {
    if values.len() > MAX_DIMENSIONS {
        return Err(SonicError::InvalidArgument(format!(
            "a vector of {} dimensions is wider than the {MAX_DIMENSIONS} that a vector index \
             holds",
            values.len()
        )));
    }
    let mut out = Vec::with_capacity(5 + values.len() * 4);
    out.push(FORMAT);
    out.extend_from_slice(&(values.len() as u32).to_le_bytes());
    for value in values {
        out.extend_from_slice(&value.to_le_bytes());
    }
    Ok(out)
}

/// The dimensions and the values that an entry holds.
pub fn decode_vector(value: &[u8]) -> SonicResult<Vec<f32>> {
    let (&format, rest) = value
        .split_first()
        .ok_or_else(|| damaged("a vector index entry is empty"))?;
    if format != FORMAT {
        return Err(damaged(
            "a vector index entry has a version that this build does not read",
        ));
    }
    let (dimensions, rest) = rest
        .split_first_chunk::<4>()
        .ok_or_else(|| damaged("a vector index entry has no dimensions"))?;
    let dimensions = u32::from_le_bytes(*dimensions);
    if dimensions == 0 || dimensions as usize > MAX_DIMENSIONS {
        return Err(damaged(
            "a vector index entry has a number of dimensions that an index cannot hold",
        ));
    }
    let expected = dimensions as usize * 4;
    if rest.len() != expected {
        return Err(damaged(
            "a vector index entry does not hold the dimensions that it names",
        ));
    }
    let mut values = Vec::with_capacity(dimensions as usize);
    for chunk in rest.chunks_exact(4) {
        values.push(f32::from_le_bytes(chunk.try_into().expect("four bytes")));
    }
    Ok(values)
}

/// The entry that the meta of `index` holds.
pub fn encode_meta(meta: Meta) -> Vec<u8> {
    let mut out = vec![FORMAT];
    out.extend_from_slice(&meta.dimensions.to_le_bytes());
    out.extend_from_slice(&meta.count.to_le_bytes());
    out
}

/// The meta that a stored value holds.
pub fn decode_meta(value: &[u8]) -> SonicResult<Meta> {
    let (&format, rest) = value
        .split_first()
        .ok_or_else(|| damaged("the meta of a vector index is empty"))?;
    if format != FORMAT {
        return Err(damaged(
            "the meta of a vector index has a version that this build does not read",
        ));
    }
    let (dimensions, rest) = rest
        .split_first_chunk::<4>()
        .ok_or_else(|| damaged("the meta of a vector index has no dimensions"))?;
    let (count, rest) = rest
        .split_first_chunk::<8>()
        .ok_or_else(|| damaged("the meta of a vector index has no count"))?;
    if !rest.is_empty() {
        return Err(damaged(
            "the meta of a vector index holds more than its numbers",
        ));
    }
    Ok(Meta {
        dimensions: u32::from_le_bytes(*dimensions),
        count: u64::from_le_bytes(*count),
    })
}

/// The meta that `index` holds, or `None` when the store has no entry for
/// it.
pub fn meta_of(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
) -> SonicResult<Option<Meta>> {
    match store.get(&meta_key(codec, index))? {
        Some(value) => decode_meta(&value).map(Some),
        None => Ok(None),
    }
}

/// The number of vectors that `index` holds, or `None` when the store has no
/// meta entry for it.
pub fn count_of(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
) -> SonicResult<Option<u64>> {
    Ok(meta_of(store, codec, index)?.map(|meta| meta.count))
}

/// Write the meta of an index that is being built.
///
/// The build starts from no entry at all, so the count is written whole
/// rather than read and changed.
pub fn write_meta(
    out: &mut Vec<BatchOperation>,
    codec: &RowCodec,
    index: &IndexSchema,
    count: u64,
) -> SonicResult<()> {
    let dimensions = expected_dimensions(codec, index)?;
    out.push(BatchOperation::Put {
        key: meta_key(codec, index),
        value: encode_meta(Meta { dimensions, count }),
    });
    Ok(())
}

/// Add `delta` to the count of `index` and append the operation that stores
/// it to `out`.
///
/// The delta of a statement is applied once, against the count that the
/// statement read, so the count of the store never agrees with only part of
/// a statement. A count that would go below zero, or an index that has no
/// meta entry, is corruption: this build writes the meta before the first
/// row can reach the index, and failing closed is better than writing a
/// count that hides rows.
pub fn apply_count_delta(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    delta: i64,
    out: &mut Vec<BatchOperation>,
) -> SonicResult<()> {
    if delta == 0 {
        return Ok(());
    }
    let dimensions = expected_dimensions(codec, index)?;
    let meta = meta_of(store, codec, index)?.ok_or_else(|| {
        SonicError::Corruption(format!(
            "the vector index `{}` has no meta entry, so a write cannot keep its count; rebuild \
             the index",
            index.name
        ))
    })?;
    if meta.dimensions != dimensions {
        return Err(SonicError::Corruption(format!(
            "the vector index `{}` holds vectors of {} dimensions, and its field holds {}",
            index.name, meta.dimensions, dimensions
        )));
    }
    let count = if delta >= 0 {
        meta.count.saturating_add(delta as u64)
    } else {
        meta.count
            .checked_sub(delta.unsigned_abs())
            .ok_or_else(|| {
                SonicError::Corruption(format!(
                    "a write removes more vectors from the index `{}` than it holds",
                    index.name
                ))
            })?
    };
    out.push(BatchOperation::Put {
        key: meta_key(codec, index),
        value: encode_meta(Meta { dimensions, count }),
    });
    Ok(())
}

/// The entry that `row` writes into `index`, or `None` when it is not a
/// vector and the row is not an entry of the index.
///
/// A null is not an entry: a row without a vector is simply not one of the
/// rows that a nearest-neighbor query can return. A value that is not a
/// vector, or one of the wrong width, is a type error rather than a row that
/// silently leaves the index.
pub fn entry_for_row(
    codec: &RowCodec,
    index: &IndexSchema,
    row: &[Value],
) -> SonicResult<Option<(Vec<u8>, Vec<u8>)>> {
    let [field] = index.fields.as_slice() else {
        return Err(SonicError::Corruption(format!(
            "the vector index `{}` does not read exactly one field",
            index.name
        )));
    };
    let dimensions = expected_dimensions(codec, index)?;
    let position = codec.position(*field);
    let value = match &row[position] {
        Value::Null => return Ok(None),
        Value::Vector(values) => values.as_ref(),
        other => {
            return Err(QueryError::TypeError(format!(
                "`{}` holds {}, which is not a vector",
                codec
                    .collection
                    .field_by_id(*field)
                    .map_or(index.name.as_str(), |field| field.name.as_ref()),
                crate::types::value_type(other)
            ))
            .into());
        }
    };
    if value.len() != dimensions as usize {
        return Err(QueryError::TypeError(format!(
            "a vector of {} dimensions cannot be written to the index `{}`, which reads a field of \
             {dimensions} dimensions",
            value.len(),
            index.name
        ))
        .into());
    }
    let mut primary = Vec::new();
    codec.encode_primary(&mut primary, row)?;
    let prefix = entries_prefix(codec, index);
    let key = entry_key(&prefix, &primary);
    let value = encode_vector(value)?;
    Ok(Some((key, value)))
}

/// The checksum of the entry value of a vector, used to compare an entry
/// with the row that it names.
pub fn value_checksum(value: &[u8]) -> u32 {
    crc32c::crc32c(value)
}

/// The entry value that the field of `row` gives, when the row holds a
/// vector of the width of the index.
pub fn value_of_row(
    codec: &RowCodec,
    index: &IndexSchema,
    row: &[Value],
) -> SonicResult<Option<Vec<u8>>> {
    Ok(entry_for_row(codec, index, row)?.map(|(_, value)| value))
}

/// The parameters that a query reports about one graph of an index.
#[derive(Debug, Clone, PartialEq)]
pub struct GraphStats {
    pub dimensions: u32,
    pub metric: VectorMetric,
    pub m: u16,
    pub ef_construction: u16,
    pub count: u64,
    pub max_level: u8,
    pub entry: Option<Vec<u8>>,
}

/// The graph of `metric`, as it is stored, or `None` when the index holds
/// none.
pub fn graph_stats(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    metric: VectorMetric,
) -> SonicResult<Option<GraphStats>> {
    Ok(
        hnsw::meta_of(store, codec, index, metric)?.map(|meta| GraphStats {
            dimensions: meta.dimensions,
            metric: meta.metric,
            m: meta.m,
            ef_construction: meta.ef_construction,
            count: meta.count,
            max_level: meta.max_level,
            entry: meta.entry,
        }),
    )
}

/// The rows of `index` that are nearest to `query`, exact, in ascending
/// distance with ties broken by the primary key.
///
/// The scan reads every exact entry. It is the fallback of a query whose
/// graph is absent or cannot answer, and the answer that a recall check
/// measures a graph against.
pub fn flat_search(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    query: &[f32],
    k: usize,
    metric: VectorMetric,
    budget: &Budget,
) -> SonicResult<Vec<(f64, Vec<u8>)>> {
    if k == 0 {
        return Ok(Vec::new());
    }
    let dimensions = expected_dimensions(codec, index)?;
    if query.len() != dimensions as usize {
        return Err(QueryError::TypeError(format!(
            "the query vector has {} dimensions, and `{}` holds vector({dimensions})",
            query.len(),
            index.name
        ))
        .into());
    }
    let prefix = entries_prefix(codec, index);
    let end = crate::catalog::prefix_end(&prefix);
    let mut next = Some(prefix.clone());
    let mut rows: Vec<(f64, Vec<u8>)> = Vec::new();
    let mut read = 0usize;
    while let Some(start) = next {
        budget.check_deadline()?;
        let batch = store.scan_batch(&start, end.as_deref(), 512)?;
        next = batch.resume;
        for (key, value) in &batch.entries {
            read = read.saturating_add(1);
            if read > MAX_CANDIDATES {
                return Err(QueryError::ResourceBudgetExceeded(format!(
                    "the vector index `{}` is larger than the {MAX_CANDIDATES} entries that one \
                     nearest-neighbor query may scan; narrow the query or build a smaller index",
                    index.name
                ))
                .into());
            }
            let stored = decode_vector(value)?;
            if stored.len() != query.len() {
                return Err(SonicError::Corruption(format!(
                    "an entry of the vector index `{}` has the wrong dimensions",
                    index.name
                )));
            }
            let primary = entry_primary(key, &prefix)?.to_vec();
            rows.push((metric.distance(query, &stored), primary));
        }
    }
    rows.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    rows.truncate(k.min(MAX_K));
    let held = rows.iter().map(|(_, key)| key.len() + 16).sum::<usize>();
    budget.take(held)?;
    Ok(rows)
}

/// The rows of `index` that are nearest to `query`.
///
/// The graph of the metric is used when it holds one and can answer; every
/// row it names is checked against the exact entry of that row. When the
/// graph is absent, damaged in a way that leaves the entries usable, or
/// measures below [`hnsw::RECALL_FLOOR`] on a small collection, the exact
/// entries answer instead. A graph that is damaged in its own encoding is
/// refused rather than guessed at.
pub fn nearest(
    store: &dyn Store,
    codec: &RowCodec,
    index: &IndexSchema,
    query: &[f32],
    k: usize,
    metric: VectorMetric,
    budget: &Budget,
) -> SonicResult<Vec<(f64, Vec<u8>)>> {
    if k == 0 || k > MAX_K {
        return Err(QueryError::TypeError(format!(
            "`nearest` takes between 1 and {MAX_K} rows, and this is {k}"
        ))
        .into());
    }
    let dimensions = expected_dimensions(codec, index)?;
    if query.len() != dimensions as usize {
        return Err(QueryError::TypeError(format!(
            "the query vector has {} dimensions, and `{}` holds vector({dimensions})",
            query.len(),
            index.name
        ))
        .into());
    }
    let Some(mut table) = hnsw::Table::search_table(store, codec, index, metric, budget)? else {
        return flat_search(store, codec, index, query, k, metric, budget);
    };
    let count = table.meta().count;
    let graph = table.search(query, k)?;
    drop(table);
    let Some(graph) = graph else {
        // The graph cannot name every row it should, or its distances cannot
        // be trusted. The exact entries are the answer that can.
        return flat_search(store, codec, index, query, k, metric, budget);
    };
    if count <= hnsw::RECALL_GUARD_ENTRIES {
        let exact = flat_search(store, codec, index, query, k, metric, budget)?;
        let measured = hnsw::recall(&graph, &exact, k);
        if measured < hnsw::RECALL_FLOOR {
            log::warn!(
                "the HNSW graph of the vector index `{}` measured a recall of {measured:.3} at \
                 k {k}, below the floor of {:.2}; the exact entries answer the query",
                index.name,
                hnsw::RECALL_FLOOR
            );
            return Ok(exact);
        }
    }
    Ok(graph)
}

fn damaged(message: &str) -> SonicError {
    SonicError::Corruption(message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_vector_round_trips() {
        let value = encode_vector(&[1.0, -2.5, 0.0]).unwrap();
        assert_eq!(decode_vector(&value).unwrap(), vec![1.0, -2.5, 0.0]);
    }

    #[test]
    fn a_damaged_vector_is_refused() {
        for value in [
            Vec::new(),
            vec![FORMAT],
            vec![FORMAT, 3, 0, 0, 0],
            vec![FORMAT + 1, 1, 0, 0, 0, 0, 0, 0, 0],
            vec![FORMAT, 2, 0, 0, 0, 0, 0, 0, 0],
        ] {
            assert!(decode_vector(&value).is_err(), "{value:?}");
        }
    }

    #[test]
    fn the_meta_round_trips() {
        let meta = Meta {
            dimensions: 4,
            count: 9,
        };
        let value = encode_meta(meta);
        assert_eq!(decode_meta(&value).unwrap(), meta);
        let mut damaged = value.clone();
        damaged[0] = FORMAT + 1;
        assert!(decode_meta(&damaged).is_err());
        assert!(decode_meta(&value[..value.len() - 1]).is_err());
    }

    #[test]
    fn the_distances_agree_with_the_scalar_functions() {
        let a = [1.0f32, 2.0, 3.0];
        let b = [4.0f32, -1.0, 0.5];
        let l2 = VectorMetric::L2.distance(&a, &b);
        let expected: f64 = a
            .iter()
            .zip(b)
            .map(|(a, b)| {
                let delta = f64::from(*a) - f64::from(b);
                delta * delta
            })
            .sum::<f64>()
            .sqrt();
        assert_eq!(l2, expected);
        let cosine = VectorMetric::Cosine.distance(&a, &b);
        let dot: f64 = a
            .iter()
            .zip(b)
            .map(|(a, b)| f64::from(*a) * f64::from(b))
            .sum();
        let left: f64 = a.iter().map(|a| f64::from(*a).powi(2)).sum::<f64>().sqrt();
        let right: f64 = b.iter().map(|b| f64::from(*b).powi(2)).sum::<f64>().sqrt();
        assert_eq!(cosine, 1.0 - dot / (left * right));
        assert_eq!(VectorMetric::Cosine.distance(&a, &a), 0.0);
        assert_eq!(VectorMetric::Cosine.distance(&[0.0; 3], &a), 1.0);
    }

    #[test]
    fn an_entry_names_its_primary_key() {
        let prefix = vec![7u8, 1];
        let key = entry_key(&prefix, &[9, 9]);
        assert_eq!(entry_primary(&key, &prefix).unwrap(), &[9, 9]);
        assert!(entry_primary(&prefix, &prefix).is_err());
        assert!(entry_primary(&[7], &prefix).is_err());
    }

    #[test]
    fn the_metrics_are_parsed_by_their_names() {
        assert_eq!(VectorMetric::parse("L2"), Some(VectorMetric::L2));
        assert_eq!(VectorMetric::parse("euclidean"), Some(VectorMetric::L2));
        assert_eq!(VectorMetric::parse("Cosine"), Some(VectorMetric::Cosine));
        assert_eq!(VectorMetric::parse("dot"), None);
    }
}
