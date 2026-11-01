//! Running a plan: operators that pull rows from the store, one at a time.
//!
//! Every operator hands out one row per call, so a query holds only what its
//! operators need to remember: a scan holds one batch of the store, a filter
//! nothing, and only a sort or a distinct holds rows, within the memory
//! budget of the query. A sort under a limit keeps no more than twice the
//! rows that the limit lets through.
//!
//! A scan through an index fetches the row behind every entry and keeps the
//! row only when the entry is exactly the one that the row has now. A row
//! that changes while the scan runs can leave a stale entry behind for a
//! moment, or two entries for one row; neither is ever reported, and no row
//! is reported twice.

use std::cell::Cell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::store::Store;
use sonic_core::error::QueryError;
use sonic_core::types::datum::{DataType, Value};
use sonic_core::{SonicError, SonicResult};

use crate::catalog::{CollectionSchema, IndexSchema, PRIMARY_INDEX, index_prefix, prefix_end};
use crate::columnar;
use crate::encryption::Keyring;
use crate::expr::{Context, Expr};
use crate::keys::{Direction, decode_value, encode_text_prefix, encode_value};
use crate::plan::{
    Access, Aggregate, AggregateFunction, JoinKind, KeyRange, Plan, Scan, SetOperator, SortKey,
};
use crate::row::{ROW_FORMAT, decode_row_with_keys, encode_field, encryption_aad, write_varint};
use crate::types::{Number, coerce, group_key, is_integer_type, sort_order};

/// A row: one value per column.
pub type Row = Vec<Value>;

/// Rows that a scan reads from the store per batch.
const SCAN_BATCH: usize = 256;

/// A sorted run that was moved out of memory.
struct SpillArea {
    directory: PathBuf,
    next: u64,
}

static SPILL_SEQUENCE: AtomicU64 = AtomicU64::new(0);

impl SpillArea {
    fn new() -> SonicResult<SpillArea> {
        let sequence = SPILL_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0);
        let directory = std::env::temp_dir().join(format!(
            "sonicdb-spill-{}-{stamp}-{sequence}",
            std::process::id()
        ));
        sonic_storage::security::create_private_directory(&directory)?;
        Ok(SpillArea { directory, next: 0 })
    }

    fn writer(&mut self) -> SonicResult<(PathBuf, BufWriter<File>)> {
        self.next = self.next.saturating_add(1);
        let path = self.directory.join(format!("run-{}", self.next));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|error| {
                SonicError::Io(std::io::Error::new(
                    error.kind(),
                    format!("the sort spill file cannot be created: {error}"),
                ))
            })?;
        Ok((path, BufWriter::new(file)))
    }
}

impl Drop for SpillArea {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

#[derive(Serialize, Deserialize)]
struct RunRecord {
    keys: Vec<Value>,
    row: Row,
}

struct Run {
    reader: BufReader<File>,
    current: Option<RunRecord>,
}

impl Run {
    fn open(path: &Path) -> SonicResult<Run> {
        let file = File::open(path).map_err(|error| {
            SonicError::Io(std::io::Error::new(
                error.kind(),
                format!("the sort spill run cannot be opened: {error}"),
            ))
        })?;
        let mut run = Run {
            reader: BufReader::new(file),
            current: None,
        };
        run.advance()?;
        Ok(run)
    }

    fn advance(&mut self) -> SonicResult<()> {
        let mut length = [0u8; 4];
        match self.reader.read_exact(&mut length) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                self.current = None;
                return Ok(());
            }
            Err(error) => return Err(SonicError::Io(error)),
        }
        let length = u32::from_le_bytes(length) as usize;
        if length > 64 * 1024 * 1024 {
            return Err(SonicError::Corruption(
                "a sort spill record is larger than the spill bound".to_owned(),
            ));
        }
        let mut body = vec![0u8; length];
        self.reader.read_exact(&mut body).map_err(SonicError::Io)?;
        let record = serde_json::from_slice(&body).map_err(|error| {
            SonicError::Corruption(format!("a sort spill record is damaged: {error}"))
        })?;
        self.current = Some(record);
        Ok(())
    }
}

/// What a running query needs: the store, the values of its parameters and
/// its clock, and the memory it may hold.
pub struct Runtime<'a> {
    pub engine: &'a dyn Store,
    pub context: Context<'a>,
    pub budget: &'a Budget,
    pub keyring: Option<Arc<Keyring>>,
    /// The tenant namespace of the session, when multi-tenancy is enabled.
    pub tenant: Option<u64>,
    /// Per-tenant storage limits, zero meaning unlimited.
    pub tenant_max_bytes: u64,
    pub tenant_max_rows: u64,
}

/// The memory that a query may hold in rows that it remembers.
#[derive(Debug)]
pub struct Budget {
    limit: usize,
    used: Cell<usize>,
    deadline: Cell<Option<std::time::Instant>>,
    cancellation: Option<crate::CancellationToken>,
}

impl Budget {
    pub fn new(limit: usize) -> Budget {
        Budget {
            limit,
            used: Cell::new(0),
            deadline: Cell::new(None),
            cancellation: None,
        }
    }

    /// Stop the statement at `deadline`, if one is set.
    pub fn set_deadline(&self, deadline: Option<std::time::Instant>) {
        self.deadline.set(deadline);
    }

    /// Attach the token that asks this statement to stop.
    pub fn set_cancellation(&mut self, cancellation: Option<crate::CancellationToken>) {
        self.cancellation = cancellation;
    }

    /// Refuse the statement if its deadline has passed or it was cancelled.
    pub fn check_deadline(&self) -> SonicResult<()> {
        if let Some(cancellation) = &self.cancellation {
            cancellation.check()?;
        }
        if self
            .deadline
            .get()
            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            return Err(QueryError::Cancelled.into());
        }
        Ok(())
    }

    /// Account for `bytes` more, refusing to pass the limit.
    pub fn take(&self, bytes: usize) -> SonicResult<()> {
        self.check_deadline()?;
        let used = self.used.get().saturating_add(bytes);
        if used > self.limit {
            return Err(QueryError::ResourceBudgetExceeded(format!(
                "the query needs more than the {} MiB of memory that it may hold; narrow it with \
                 `where`, or sort fewer rows with `take`",
                self.limit / (1024 * 1024)
            ))
            .into());
        }
        self.used.set(used);
        Ok(())
    }

    pub fn give_back(&self, bytes: usize) {
        self.used.set(self.used.get().saturating_sub(bytes));
    }
}

/// The approximate memory of a row.
pub fn row_size(row: &[Value]) -> usize {
    row.iter()
        .map(|value| {
            std::mem::size_of::<Value>()
                + match value {
                    Value::String(text) | Value::Text(text) => text.len(),
                    Value::Bytes(bytes) => bytes.len(),
                    Value::Vector(items) => items.len() * 4,
                    Value::Json(document) => document.to_string().len(),
                    _ => 0,
                }
        })
        .sum::<usize>()
        + std::mem::size_of::<Row>()
}

/// An operator that produces rows.
pub trait Operator {
    fn next(&mut self) -> SonicResult<Option<Row>>;
}

/// Open `plan` as a tree of operators.
pub fn open<'a>(plan: &'a Plan, runtime: &'a Runtime<'a>) -> SonicResult<Box<dyn Operator + 'a>> {
    Ok(match plan {
        Plan::Scan(scan) => Box::new(ScanOperator::open(scan, runtime)?),
        Plan::Values { rows, .. } => Box::new(ValuesOperator { rows: rows.iter() }),
        Plan::Filter { input, condition } => Box::new(FilterOperator {
            input: open(input, runtime)?,
            condition,
            runtime,
        }),
        Plan::Project {
            input, expressions, ..
        } => Box::new(ProjectOperator {
            input: open(input, runtime)?,
            expressions,
            runtime,
        }),
        Plan::Sort { input, keys, limit } => {
            let limit = match limit {
                Some(limit) => Some(count_of(limit, runtime, "take")?),
                None => None,
            };
            Box::new(SortOperator {
                input: Some(open(input, runtime)?),
                keys,
                limit,
                runtime,
                sorted: VecDeque::new(),
                runs: Vec::new(),
                spill: None,
                initialized: false,
                emitted: 0,
                held: 0,
            })
        }
        Plan::Limit { input, skip, take } => {
            let skip = match skip {
                Some(skip) => count_of(skip, runtime, "skip")?,
                None => 0,
            };
            let take = match take {
                Some(take) => Some(count_of(take, runtime, "take")?),
                None => None,
            };
            Box::new(LimitOperator {
                input: open(input, runtime)?,
                skip,
                take,
            })
        }
        Plan::Distinct { input } => Box::new(DistinctOperator {
            input: open(input, runtime)?,
            seen: HashSet::new(),
            runtime,
            held: 0,
        }),
        Plan::Count { input, .. } => Box::new(CountOperator {
            input: Some(open(input, runtime)?),
        }),
        Plan::Aggregate {
            input,
            group,
            aggregates,
            ..
        } => Box::new(AggregateOperator {
            input: Some(open(input, runtime)?),
            group,
            aggregates,
            runtime,
            output: VecDeque::new(),
            held: 0,
        }),
        Plan::Join {
            left,
            right,
            kind,
            condition,
            equal,
            ..
        } => Box::new(JoinOperator {
            left: open(left, runtime)?,
            right: Some(open(right, runtime)?),
            left_width: left.columns().len(),
            right_width: right.columns().len(),
            kind: *kind,
            condition: condition.as_ref(),
            equal,
            runtime,
            built: Vec::new(),
            table: HashMap::new(),
            matched: Vec::new(),
            pending: VecDeque::new(),
            unmatched: None,
            held: 0,
        }),
        Plan::Window {
            input, functions, ..
        } => crate::window::open(open(input, runtime)?, functions, runtime),
        Plan::SetOperation {
            left,
            right,
            operator,
        } => Box::new(SetOperationOperator {
            left: open(left, runtime)?,
            right: Some(open(right, runtime)?),
            operator: *operator,
            runtime,
            seen: HashSet::new(),
            other: HashSet::new(),
            on_right: false,
            held: 0,
        }),
    })
}

/// Run `plan` to the end, collecting its rows.
pub fn collect(plan: &Plan, runtime: &Runtime<'_>, max_rows: usize) -> SonicResult<Vec<Row>> {
    let mut operator = open(plan, runtime)?;
    let mut rows = Vec::new();
    while let Some(row) = operator.next()? {
        runtime.budget.check_deadline()?;
        if rows.len() == max_rows {
            return Err(QueryError::ResourceBudgetExceeded(format!(
                "the query returns more than {max_rows} rows; page through it with `take` and `skip`, \
                 or narrow it with `where`"
            ))
            .into());
        }
        runtime.budget.take(row_size(&row))?;
        rows.push(row);
    }
    Ok(rows)
}

fn count_of(expr: &Expr, runtime: &Runtime<'_>, what: &str) -> SonicResult<usize> {
    let value = expr.eval(&[], &runtime.context)?;
    match Number::of(&value) {
        Some(Number::Integer(count)) if count >= 0 => Ok(count.min(usize::MAX as i128) as usize),
        _ => Err(QueryError::TypeError(format!(
            "`{what}` needs a whole number of rows that is not negative"
        ))
        .into()),
    }
}

// ------------------------------------------------------------------ codec

/// How the rows of a collection are written in the store.
pub struct RowCodec {
    pub collection: Arc<CollectionSchema>,
    /// The live fields, in the order of the columns of a scan.
    pub fields: Vec<(u16, DataType)>,
    position_of: HashMap<u16, usize>,
    /// The positions of the fields of the primary key, in key order.
    pub key: Vec<usize>,
    /// For every position, the value that a row written before the field was
    /// added holds there.
    missing: Vec<Value>,
    /// Whether each position is stored in an encrypted envelope.
    encrypted: Vec<bool>,
    keyring: Option<Arc<Keyring>>,
    /// The tenant whose row and index namespace this codec addresses.
    tenant: Option<u64>,
}

impl RowCodec {
    pub fn new(collection: Arc<CollectionSchema>) -> RowCodec {
        let fields: Vec<(u16, DataType)> = collection
            .live_fields()
            .map(|field| (field.id, field.data_type.clone()))
            .collect();
        let position_of: HashMap<u16, usize> = fields
            .iter()
            .enumerate()
            .map(|(position, (id, _))| (*id, position))
            .collect();
        let key = collection
            .primary_key
            .iter()
            .map(|id| position_of[id])
            .collect();
        let missing = collection
            .live_fields()
            .map(|field| field.missing.clone().unwrap_or(Value::Null))
            .collect();
        let encrypted = collection
            .live_fields()
            .map(|field| field.encrypted)
            .collect();
        RowCodec {
            collection,
            fields,
            position_of,
            key,
            missing,
            encrypted,
            keyring: None,
            tenant: None,
        }
    }

    /// Attach the keyring used for encrypted fields.
    pub fn with_keyring(mut self, keyring: Option<Arc<Keyring>>) -> RowCodec {
        self.keyring = keyring;
        self
    }

    /// Address the row and index namespace of `tenant`.
    pub fn with_tenant(mut self, tenant: Option<u64>) -> RowCodec {
        self.tenant = tenant;
        self
    }

    pub fn tenant(&self) -> Option<u64> {
        self.tenant
    }

    fn index_prefix(&self, index: u16) -> Vec<u8> {
        match self.tenant {
            Some(tenant) => crate::catalog::tenant_index_prefix(tenant, self.collection.id, index),
            None => index_prefix(self.collection.id, index),
        }
    }

    pub fn position(&self, id: u16) -> usize {
        self.position_of[&id]
    }

    /// Whether this collection is stored in columnar segments.
    pub fn is_columnar(&self) -> bool {
        self.collection.uses_column_store()
    }

    /// The layout that a segment of this collection is encoded with.
    pub(crate) fn columnar_layout(&self) -> columnar::Layout<'_> {
        columnar::Layout {
            collection: self.collection.id,
            fields: &self.fields,
            encrypted: &self.encrypted,
            missing: &self.missing,
            tenant: self.tenant,
            keyring: self.keyring.as_deref(),
        }
    }

    /// Decode a stored row, following a columnar pointer when the value is
    /// one. The pointer and the segment are separate versioned values, so a
    /// historical snapshot can see the pointer and segment that belong to it.
    pub fn decode_stored(
        &self,
        store: &dyn Store,
        key: &[u8],
        value: &[u8],
        needed: Option<&[bool]>,
    ) -> SonicResult<Row> {
        let Some(pointer) = columnar::decode_pointer(value) else {
            return self.decode_selected(key, value, needed);
        };
        let segment = store
            .get(&columnar::segment_key(
                self.tenant,
                self.collection.id,
                pointer.segment,
            ))?
            .ok_or_else(|| {
                SonicError::Corruption(
                    "a columnar pointer names a segment that does not exist".to_owned(),
                )
            })?;
        let mut row = columnar::decode_row(&self.columnar_layout(), &segment, pointer.ordinal)?;
        if self.row_key(&row)? != key {
            return Err(SonicError::Corruption(
                "a columnar pointer names a row with a different primary key".to_owned(),
            ));
        }
        if let Some(needed) = needed {
            for (position, needed) in needed.iter().enumerate() {
                if !needed && !self.key.contains(&position) {
                    row[position] = Value::Null;
                }
            }
        }
        Ok(row)
    }

    /// The prefix of every row key of the collection.
    pub fn row_prefix(&self) -> Vec<u8> {
        self.index_prefix(PRIMARY_INDEX)
    }

    /// Append the encoding of the primary key of `row` to `out`.
    pub fn encode_primary(&self, out: &mut Vec<u8>, row: &[Value]) -> SonicResult<()> {
        for &position in &self.key {
            encode_value(
                out,
                &row[position],
                &self.fields[position].1,
                Direction::Ascending,
            )?;
        }
        Ok(())
    }

    /// The key under which `row` is stored.
    pub fn row_key(&self, row: &[Value]) -> SonicResult<Vec<u8>> {
        let mut key = self.row_prefix();
        self.encode_primary(&mut key, row)?;
        Ok(key)
    }

    /// The value that stores the fields of `row` outside its primary key.
    pub fn row_value(&self, row: &[Value]) -> SonicResult<Vec<u8>> {
        // A null is written out only where leaving it out would read as the
        // value of rows older than the field.
        let mut fields: Vec<(u16, &DataType, &Value, bool, usize)> = self
            .fields
            .iter()
            .enumerate()
            .filter(|(position, _)| !self.key.contains(position))
            .map(|(position, (id, data_type))| {
                (
                    *id,
                    data_type,
                    &row[position],
                    !matches!(self.missing[position], Value::Null),
                    position,
                )
            })
            .collect();
        fields.sort_unstable_by_key(|(id, _, _, _, _)| *id);
        let mut out = vec![ROW_FORMAT];
        for (id, data_type, value, keep_null, position) in fields {
            if matches!(value, Value::Null) {
                if keep_null {
                    write_varint(&mut out, (u64::from(id) << 1) | 1);
                }
                continue;
            }
            if self.encrypted[position] {
                let keyring = self.keyring.as_ref().ok_or_else(|| {
                    SonicError::InvalidArgument(
                        "an encrypted field cannot be written without a keyring".to_owned(),
                    )
                })?;
                let mut plaintext = Vec::new();
                encode_field(&mut plaintext, value, data_type)?;
                let ciphertext = keyring.encrypt(
                    &plaintext,
                    &encryption_aad(self.tenant, self.collection.id, id),
                )?;
                write_varint(&mut out, (u64::from(id) << 1) | (1 << 63));
                write_varint(&mut out, ciphertext.len() as u64);
                out.extend_from_slice(&ciphertext);
            } else {
                write_varint(&mut out, u64::from(id) << 1);
                encode_field(&mut out, value, data_type)?;
            }
        }
        Ok(out)
    }

    /// The entry that `index` holds for `row`.
    pub fn index_key(&self, index: &IndexSchema, row: &[Value]) -> SonicResult<Vec<u8>> {
        let mut key = self.index_prefix(index.id);
        for id in &index.fields {
            let position = self.position(*id);
            if index.kind == crate::catalog::IndexKind::Blind {
                self.append_blind_token(&mut key, *id, &row[position])?;
            } else {
                encode_value(
                    &mut key,
                    &row[position],
                    &self.fields[position].1,
                    Direction::Ascending,
                )?;
            }
        }
        self.encode_primary(&mut key, row)?;
        Ok(key)
    }

    fn append_blind_token(&self, out: &mut Vec<u8>, id: u16, value: &Value) -> SonicResult<()> {
        let keyring = self.keyring.as_ref().ok_or_else(|| {
            SonicError::InvalidArgument(
                "a blind index cannot be written without a keyring".to_owned(),
            )
        })?;
        let position = self.position(id);
        let mut plaintext = Vec::new();
        encode_value(
            &mut plaintext,
            value,
            &self.fields[position].1,
            Direction::Ascending,
        )?;
        out.extend_from_slice(
            &keyring.blind(&plaintext, &crate::row::blind_aad(self.collection.id, id)),
        );
        Ok(())
    }

    /// The prefix of the entries of `index` for the values that `row` has
    /// in the fields of the index.
    pub fn index_values_prefix(&self, index: &IndexSchema, row: &[Value]) -> SonicResult<Vec<u8>> {
        let mut key = self.index_prefix(index.id);
        for id in &index.fields {
            let position = self.position(*id);
            if index.kind == crate::catalog::IndexKind::Blind {
                self.append_blind_token(&mut key, *id, &row[position])?;
            } else {
                encode_value(
                    &mut key,
                    &row[position],
                    &self.fields[position].1,
                    Direction::Ascending,
                )?;
            }
        }
        Ok(key)
    }

    /// The row stored under `key` with `value`.
    pub fn decode(&self, key: &[u8], value: &[u8]) -> SonicResult<Row> {
        self.decode_selected(key, value, None)
    }

    /// The row stored under `key`, reading only the live columns that
    /// `needed` selects.
    ///
    /// The key always holds every primary-key field, and those fields are
    /// small; the value is where a document, a text, or a vector lives, and a
    /// scan that does not read one of them does not have to pay for it.
    pub fn decode_selected(
        &self,
        key: &[u8],
        value: &[u8],
        needed: Option<&[bool]>,
    ) -> SonicResult<Row> {
        let mut row = self.missing.clone();
        let mut rest = key
            .get(self.row_prefix().len()..)
            .ok_or_else(|| SonicError::Corruption("a row key is truncated".to_owned()))?;
        for &position in &self.key {
            row[position] =
                decode_value(&mut rest, &self.fields[position].1, Direction::Ascending)?;
        }
        if !rest.is_empty() {
            return Err(SonicError::Corruption(
                "a row key holds more than its primary key".to_owned(),
            ));
        }
        let needed_field = |id: u16| -> bool {
            match needed {
                None => true,
                Some(needed) => self
                    .position_of
                    .get(&id)
                    .and_then(|position| needed.get(*position))
                    .copied()
                    .unwrap_or(false),
            }
        };
        for (id, field_value) in decode_row_with_keys(
            value,
            self.collection.as_ref(),
            needed_field,
            self.keyring.as_deref(),
            self.collection.id,
            self.tenant,
        )? {
            // A field that was dropped still has bytes in an old row.
            if let Some(&position) = self.position_of.get(&id) {
                row[position] = field_value;
            }
        }
        Ok(row)
    }

    /// The row key that an entry of `index` points to.
    pub fn row_key_of_entry(&self, index: &IndexSchema, entry: &[u8]) -> SonicResult<Vec<u8>> {
        let mut rest = entry
            .get(self.index_prefix(index.id).len()..)
            .ok_or_else(|| SonicError::Corruption("an index entry is truncated".to_owned()))?;
        for id in &index.fields {
            if index.kind == crate::catalog::IndexKind::Blind {
                if rest.len() < 32 {
                    return Err(SonicError::Corruption(
                        "a blind index entry is truncated".to_owned(),
                    ));
                }
                rest = &rest[32..];
            } else {
                let position = self.position(*id);
                decode_value(&mut rest, &self.fields[position].1, Direction::Ascending)?;
            }
        }
        let mut key = self.row_prefix();
        key.extend_from_slice(rest);
        Ok(key)
    }
}

// ----------------------------------------------------------------- ranges

/// A bound of a range, converted to the type of its field.
enum Bound {
    Value(Value),
    /// The bound cannot narrow the range, which then reads further.
    Open,
    /// No value of the field can satisfy the bound.
    Empty,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Side {
    Low,
    High,
    Equal,
}

/// The value of the type of a field that bounds the field's values no more
/// tightly than `value` does from `side`. The scan checks every row against
/// its condition, so a bound may always read more than it has to, never less.
fn bound_of(value: &Value, data_type: &DataType, side: Side) -> Bound {
    if let Value::Null = value {
        return Bound::Empty;
    }
    if let Ok(exact) = coerce(value, data_type) {
        // A float that a narrower float rounds may land on either side.
        if matches!(data_type, DataType::F32 | DataType::F64) {
            let exact_float = match (Number::of(value), &exact) {
                (Some(Number::Float(original)), Value::F64(stored)) => original == *stored,
                (Some(Number::Float(original)), Value::F32(stored)) => {
                    original == f64::from(*stored)
                }
                (Some(Number::Integer(original)), Value::F64(stored)) => {
                    *stored as i128 == original && stored.abs() < 9.0e15
                }
                (Some(Number::Integer(original)), Value::F32(stored)) => {
                    *stored as i128 == original && stored.abs() < 1.6e7
                }
                _ => false,
            };
            if !exact_float {
                return match (side, exact) {
                    (Side::Equal, _) => Bound::Open,
                    (Side::Low, Value::F64(float)) => Bound::Value(Value::F64(float.next_down())),
                    (Side::High, Value::F64(float)) => Bound::Value(Value::F64(float.next_up())),
                    (Side::Low, Value::F32(float)) => Bound::Value(Value::F32(float.next_down())),
                    (Side::High, Value::F32(float)) => Bound::Value(Value::F32(float.next_up())),
                    _ => Bound::Open,
                };
            }
        }
        return Bound::Value(exact);
    }
    let Some(number) = Number::of(value) else {
        return match (value, data_type) {
            // A timestamp bounds a date by the day that holds it.
            (Value::Timestamp(micros), DataType::Date) => {
                let day = micros.div_euclid(86_400_000_000);
                let day = if side == Side::High && micros.rem_euclid(86_400_000_000) != 0 {
                    day + 1
                } else {
                    day
                };
                match (side, i32::try_from(day)) {
                    (Side::Equal, _) => Bound::Open,
                    (_, Ok(day)) => Bound::Value(Value::Date(day)),
                    _ => Bound::Open,
                }
            }
            _ => Bound::Open,
        };
    };
    let (scale, low, high) = match data_type {
        DataType::Decimal { precision, scale } => {
            let limit = 10i128.pow(u32::from(*precision));
            (*scale, -(limit - 1), limit - 1)
        }
        _ if is_integer_type(data_type) => {
            let (low, high) = integer_range(data_type);
            (0, low, high)
        }
        _ => return Bound::Open,
    };
    if side == Side::Equal {
        // The value converts to no value of the field: a fraction that an
        // integer cannot hold, or a value out of the field's range, equals
        // none; only a float that a decimal cannot hold exactly might.
        return if matches!(number, Number::Float(_))
            && matches!(data_type, DataType::Decimal { .. })
        {
            Bound::Open
        } else {
            Bound::Empty
        };
    }
    let rounded = match scaled_bound(number, scale, side) {
        Ok(rounded) => rounded,
        Err(std::cmp::Ordering::Greater) => i128::MAX,
        Err(_) => i128::MIN,
    };
    let in_range = match side {
        Side::Low if rounded < low => return Bound::Open,
        Side::Low if rounded > high => return Bound::Empty,
        Side::High if rounded > high => return Bound::Open,
        Side::High if rounded < low => return Bound::Empty,
        _ => rounded,
    };
    match data_type {
        DataType::Decimal { scale, .. } => Bound::Value(Value::Decimal {
            mantissa: in_range,
            scale: *scale,
        }),
        _ => coerce(
            &Value::Decimal {
                mantissa: in_range,
                scale: 0,
            },
            data_type,
        )
        .map_or(Bound::Open, Bound::Value),
    }
}

/// `number × 10^scale`, rounded down for a low bound and up for a high one:
/// exact for an integer or a decimal, and for a float scaled by a power of
/// ten, whose product may round either way, one unit wider. `Err` gives the sign of a result too large
/// to hold.
fn scaled_bound(number: Number, scale: u8, side: Side) -> Result<i128, std::cmp::Ordering> {
    let sign = |negative: bool| {
        if negative {
            std::cmp::Ordering::Less
        } else {
            std::cmp::Ordering::Greater
        }
    };
    match number {
        Number::Integer(integer) => 10i128
            .checked_pow(u32::from(scale))
            .and_then(|factor| integer.checked_mul(factor))
            .ok_or(sign(integer < 0)),
        Number::Decimal {
            mantissa,
            scale: from,
        } => {
            if scale >= from {
                10i128
                    .checked_pow(u32::from(scale - from))
                    .and_then(|factor| mantissa.checked_mul(factor))
                    .ok_or(sign(mantissa < 0))
            } else {
                let factor = 10i128.pow(u32::from(from - scale));
                let floor = mantissa.div_euclid(factor);
                let exact = mantissa.rem_euclid(factor) == 0;
                Ok(match side {
                    Side::High if !exact => floor + 1,
                    _ => floor,
                })
            }
        }
        Number::Float(float) => {
            if float.is_nan() {
                return Err(sign(false));
            }
            // The floor and the ceiling of a float are exact; only the
            // product with a power of ten may round.
            let scaled = float * 10f64.powi(i32::from(scale));
            let slack = if scale == 0 { 0.0 } else { 1.0 };
            let widened = match side {
                Side::High => scaled.ceil() + slack,
                _ => scaled.floor() - slack,
            };
            if widened >= 1.7e38 {
                Err(sign(false))
            } else if widened <= -1.7e38 {
                Err(sign(true))
            } else {
                Ok(widened as i128)
            }
        }
    }
}

fn integer_range(data_type: &DataType) -> (i128, i128) {
    match data_type {
        DataType::U8 => (0, i128::from(u8::MAX)),
        DataType::U16 => (0, i128::from(u16::MAX)),
        DataType::U32 => (0, i128::from(u32::MAX)),
        DataType::U64 => (0, i128::from(u64::MAX)),
        DataType::I8 => (i128::from(i8::MIN), i128::from(i8::MAX)),
        DataType::I16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
        DataType::I32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
        _ => (i128::from(i64::MIN), i128::from(i64::MAX)),
    }
}

/// The keys `[start, end)` of a scan; no end means the end of the store.
type KeySpan = (Vec<u8>, Option<Vec<u8>>);

/// The keys `[start, end)` that a range of the key over `fields` reads,
/// under `prefix`, or `None` when it reads nothing.
fn key_bounds(
    prefix: Vec<u8>,
    fields: &[(u16, DataType)],
    range: &KeyRange,
    runtime: &Runtime<'_>,
    blind: bool,
    collection_id: u32,
) -> SonicResult<Option<KeySpan>> {
    let mut fixed = prefix.clone();
    if blind {
        if range.equal.len() != fields.len()
            || range.prefix.is_some()
            || range.low.is_some()
            || range.high.is_some()
        {
            return Ok(None);
        }
        let keyring = runtime.keyring.as_ref().ok_or_else(|| {
            sonic_core::SonicError::InvalidArgument(
                "a blind index cannot be read without a keyring".to_owned(),
            )
        })?;
        for (expr, (id, data_type)) in range.equal.iter().zip(fields) {
            let value = expr.eval(&[], &runtime.context)?;
            let mut plaintext = Vec::new();
            encode_value(&mut plaintext, &value, data_type, Direction::Ascending)?;
            fixed.extend_from_slice(
                &keyring.blind(&plaintext, &crate::row::blind_aad(collection_id, *id)),
            );
        }
        let end = prefix_end(&fixed);
        return Ok(Some((fixed, end)));
    }
    let mut used = 0;
    for (expr, (_, data_type)) in range.equal.iter().zip(fields) {
        match bound_of(&expr.eval(&[], &runtime.context)?, data_type, Side::Equal) {
            Bound::Value(value) => {
                encode_value(&mut fixed, &value, data_type, Direction::Ascending)?;
                used += 1;
            }
            Bound::Empty => return Ok(None),
            Bound::Open => break,
        }
    }
    // A text prefix narrows the next field before any range of it, and it is
    // the only bound that a `like` can contribute. The scan still checks the
    // pattern on every row, so the range may be wider than the matches.
    if used == range.equal.len()
        && let Some(prefix) = &range.prefix
        && matches!(
            fields.get(used).map(|(_, data_type)| data_type),
            Some(DataType::String { .. } | DataType::Text)
        )
    {
        let mut start = fixed.clone();
        encode_text_prefix(&mut start, prefix);
        let end = prefix_end(&start);
        if end.as_ref().is_some_and(|end| *end <= start) {
            return Ok(None);
        }
        return Ok(Some((start, end)));
    }

    let mut start = fixed.clone();
    let mut end = prefix_end(&fixed);
    // A range of the next field only narrows when every equal field did.
    if used == range.equal.len()
        && let Some((_, data_type)) = fields.get(used)
    {
        if let Some((expr, inclusive)) = &range.low {
            match bound_of(&expr.eval(&[], &runtime.context)?, data_type, Side::Low) {
                Bound::Value(value) => {
                    let mut bound = fixed.clone();
                    encode_value(&mut bound, &value, data_type, Direction::Ascending)?;
                    start = if *inclusive {
                        bound
                    } else {
                        prefix_end(&bound).unwrap_or(bound)
                    };
                }
                Bound::Empty => return Ok(None),
                Bound::Open => {}
            }
        }
        if let Some((expr, inclusive)) = &range.high {
            match bound_of(&expr.eval(&[], &runtime.context)?, data_type, Side::High) {
                Bound::Value(value) => {
                    let mut bound = fixed.clone();
                    encode_value(&mut bound, &value, data_type, Direction::Ascending)?;
                    end = if *inclusive {
                        prefix_end(&bound)
                    } else {
                        Some(bound)
                    };
                }
                Bound::Empty => return Ok(None),
                Bound::Open => {}
            }
        }
    }
    if end.as_ref().is_some_and(|end| *end <= start) {
        return Ok(None);
    }
    Ok(Some((start, end)))
}

// ------------------------------------------------------------------ scans

struct ScanOperator<'a> {
    runtime: &'a Runtime<'a>,
    scan: &'a Scan,
    codec: RowCodec,
    /// For a scan through an index, the index.
    index: Option<&'a IndexSchema>,
    /// The columns that a full or primary-key scan has to decode. An index
    /// scan decodes every column, because it recomputes the index entry from
    /// the row to reject an entry that a concurrent write left behind.
    decode_needed: Option<Vec<bool>>,
    next: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    buffered: VecDeque<(Vec<u8>, Vec<u8>)>,
    /// A full scan of a columnar collection walks segments, not the row
    /// pointers, and decodes each column block once.
    columnar: bool,
    segment_next: Option<Vec<u8>>,
    segment_end: Option<Vec<u8>>,
    segment_rows: VecDeque<Row>,
}

impl<'a> ScanOperator<'a> {
    fn open(scan: &'a Scan, runtime: &'a Runtime<'a>) -> SonicResult<ScanOperator<'a>> {
        let codec = RowCodec::new(Arc::clone(&scan.collection))
            .with_keyring(runtime.keyring.clone())
            .with_tenant(runtime.tenant);
        let (index, bounds) = match &scan.access {
            Access::Full => {
                let prefix = codec.row_prefix();
                let end = prefix_end(&prefix);
                (None, Some((prefix, end)))
            }
            Access::Primary(range) => {
                let fields: Vec<(u16, DataType)> = codec
                    .key
                    .iter()
                    .map(|&position| (codec.fields[position].0, codec.fields[position].1.clone()))
                    .collect();
                (
                    None,
                    key_bounds(codec.row_prefix(), &fields, range, runtime, false, 0)?,
                )
            }
            Access::Index { index, range } => {
                let fields: Vec<(u16, DataType)> = index
                    .fields
                    .iter()
                    .map(|id| (*id, codec.fields[codec.position(*id)].1.clone()))
                    .collect();
                let prefix = codec.index_prefix(index.id);
                (
                    Some(index),
                    key_bounds(
                        prefix,
                        &fields,
                        range,
                        runtime,
                        index.kind == crate::catalog::IndexKind::Blind,
                        scan.collection.id,
                    )?,
                )
            }
        };
        let columnar = codec.is_columnar() && matches!(scan.access, Access::Full);
        let (next, end, segment_next, segment_end) = if columnar {
            let prefix = columnar::collection_prefix(codec.tenant(), scan.collection.id);
            let end = prefix_end(&prefix);
            (None, None, Some(prefix), end)
        } else {
            let (next, end) = match bounds {
                Some((start, end)) => (Some(start), end),
                None => (None, None),
            };
            (next, end, None, None)
        };
        let decode_needed = index.is_none().then(|| scan.needed.clone());
        Ok(ScanOperator {
            runtime,
            scan,
            codec,
            index,
            decode_needed,
            next,
            end,
            buffered: VecDeque::new(),
            columnar,
            segment_next,
            segment_end,
            segment_rows: VecDeque::new(),
        })
    }

    fn fill(&mut self) -> SonicResult<bool> {
        while self.buffered.is_empty() {
            let Some(start) = self.next.take() else {
                return Ok(false);
            };
            let batch = self
                .runtime
                .engine
                .scan_batch(&start, self.end.as_deref(), SCAN_BATCH)?;
            self.next = batch.resume;
            self.buffered.extend(batch.entries);
        }
        Ok(true)
    }

    /// Read one batch of segments and turn their visible rows into a row
    /// queue. A row is visible only when the current pointer value still
    /// names its segment position: that check supplies deletes, updates, and
    /// historical snapshots without rewriting an immutable segment.
    fn fill_columnar(&mut self) -> SonicResult<bool> {
        while self.segment_rows.is_empty() {
            let Some(start) = self.segment_next.take() else {
                return Ok(false);
            };
            let batch = self
                .runtime
                .engine
                .scan_batch(&start, self.segment_end.as_deref(), 16)?;
            self.segment_next = batch.resume;
            let layout = self.codec.columnar_layout();
            for (key, value) in batch.entries {
                let segment = columnar::segment_number(&key)?;
                let rows = columnar::decode(&layout, &value)?;
                for (ordinal, row) in rows.into_iter().enumerate() {
                    let pointer = columnar::encode_pointer(columnar::Pointer {
                        segment,
                        ordinal: ordinal as u32,
                    });
                    let row_key = self.codec.row_key(&row)?;
                    if self.runtime.engine.get(&row_key)?.as_deref() == Some(pointer.as_slice()) {
                        self.segment_rows.push_back(row);
                    }
                }
            }
        }
        Ok(true)
    }

    /// Apply the security predicate, masks, and the user predicate to a
    /// decoded row, then clear the columns that the plan does not need.
    fn accept(&self, mut row: Row) -> SonicResult<Option<Row>> {
        if let Some(filter) = &self.scan.security_filter
            && !filter.holds(&row, &self.runtime.context)?
        {
            return Ok(None);
        }
        for (position, mask) in &self.scan.masks {
            row[*position] = mask.eval(&row, &self.runtime.context)?;
        }
        if let Some(filter) = &self.scan.filter
            && !filter.holds(&row, &self.runtime.context)?
        {
            return Ok(None);
        }
        if self.scan.needed.iter().all(|needed| *needed) {
            return Ok(Some(row));
        }
        Ok(Some(
            row.into_iter()
                .zip(&self.scan.needed)
                .map(|(value, needed)| if *needed { value } else { Value::Null })
                .collect(),
        ))
    }

    /// The row behind an index entry, if the entry is the row's own.
    fn row_of_entry(&self, index: &IndexSchema, entry: &[u8]) -> SonicResult<Option<Row>> {
        let key = self.codec.row_key_of_entry(index, entry)?;
        let Some(value) = self.runtime.engine.get(&key)? else {
            return Ok(None);
        };
        let row = self
            .codec
            .decode_stored(self.runtime.engine, &key, &value, None)?;
        if self.codec.index_key(index, &row)? != entry {
            return Ok(None);
        }
        Ok(Some(row))
    }
}

impl Operator for ScanOperator<'_> {
    fn next(&mut self) -> SonicResult<Option<Row>> {
        self.runtime.budget.check_deadline()?;
        loop {
            if self.columnar {
                if let Some(row) = self.segment_rows.pop_front() {
                    if let Some(row) = self.accept(row)? {
                        return Ok(Some(row));
                    }
                    continue;
                }
                if !self.fill_columnar()? {
                    return Ok(None);
                }
                continue;
            }
            if !self.fill()? {
                return Ok(None);
            }
            let (key, value) = self.buffered.pop_front().expect("filled");
            let row = match self.index {
                Some(index) => match self.row_of_entry(index, &key)? {
                    Some(row) => row,
                    None => continue,
                },
                None => self.codec.decode_stored(
                    self.runtime.engine,
                    &key,
                    &value,
                    self.decode_needed.as_deref(),
                )?,
            };
            if let Some(row) = self.accept(row)? {
                return Ok(Some(row));
            }
        }
    }
}

// -------------------------------------------------------------- operators

struct ValuesOperator<'a> {
    rows: std::slice::Iter<'a, Row>,
}

impl Operator for ValuesOperator<'_> {
    fn next(&mut self) -> SonicResult<Option<Row>> {
        Ok(self.rows.next().cloned())
    }
}

struct FilterOperator<'a> {
    input: Box<dyn Operator + 'a>,
    condition: &'a Expr,
    runtime: &'a Runtime<'a>,
}

impl Operator for FilterOperator<'_> {
    fn next(&mut self) -> SonicResult<Option<Row>> {
        while let Some(row) = self.input.next()? {
            if self.condition.holds(&row, &self.runtime.context)? {
                return Ok(Some(row));
            }
        }
        Ok(None)
    }
}

struct ProjectOperator<'a> {
    input: Box<dyn Operator + 'a>,
    expressions: &'a [Expr],
    runtime: &'a Runtime<'a>,
}

impl Operator for ProjectOperator<'_> {
    fn next(&mut self) -> SonicResult<Option<Row>> {
        let Some(row) = self.input.next()? else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(self.expressions.len());
        for expression in self.expressions {
            out.push(expression.eval(&row, &self.runtime.context)?);
        }
        Ok(Some(out))
    }
}

struct SortOperator<'a> {
    input: Option<Box<dyn Operator + 'a>>,
    keys: &'a [SortKey],
    limit: Option<usize>,
    runtime: &'a Runtime<'a>,
    sorted: VecDeque<Row>,
    runs: Vec<Run>,
    spill: Option<SpillArea>,
    initialized: bool,
    emitted: usize,
    held: usize,
}

/// Order two rows by their sort keys, computed in advance.
pub fn compare_keys(keys: &[SortKey], a: &[Value], b: &[Value]) -> std::cmp::Ordering {
    for (key, (x, y)) in keys.iter().zip(a.iter().zip(b)) {
        let order = match (x, y) {
            (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
            (Value::Null, _) => {
                if key.nulls_first {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                }
            }
            (_, Value::Null) => {
                if key.nulls_first {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            }
            _ => {
                let order = sort_order(x, y);
                if key.descending {
                    order.reverse()
                } else {
                    order
                }
            }
        };
        if order != std::cmp::Ordering::Equal {
            return order;
        }
    }
    std::cmp::Ordering::Equal
}

impl SortOperator<'_> {
    fn sort(&mut self) -> SonicResult<()> {
        if self.initialized {
            return Ok(());
        }
        self.initialized = true;
        let Some(mut input) = self.input.take() else {
            return Ok(());
        };
        let mut entries: Vec<(Row, Row)> = Vec::new();
        while let Some(row) = input.next()? {
            let mut keys = Vec::with_capacity(self.keys.len());
            for key in self.keys {
                keys.push(key.expr.eval(&row, &self.runtime.context)?);
            }
            let size = row_size(&keys) + row_size(&row);
            if let Err(error) = self.runtime.budget.take(size) {
                if entries.is_empty() {
                    return Err(error);
                }
                if !matches!(
                    &error,
                    SonicError::Query(QueryError::ResourceBudgetExceeded(_))
                ) {
                    return Err(error);
                }
                self.spill_entries(&mut entries)?;
                self.runtime.budget.take(size)?;
            }
            self.held += size;
            entries.push((keys, row));
        }
        if !self.runs.is_empty() {
            if !entries.is_empty() {
                self.spill_entries(&mut entries)?;
            }
            return Ok(());
        }
        entries.sort_by(|a, b| compare_keys(self.keys, &a.0, &b.0));
        if let Some(limit) = self.limit {
            for (keys, row) in entries.drain(limit.min(entries.len())..) {
                let size = row_size(&keys) + row_size(&row);
                self.runtime.budget.give_back(size);
                self.held -= size;
            }
        }
        // The sort keys are no longer needed after the comparison. Release
        // their budget now so that a result set can be collected while the
        // sorted rows are still being returned.
        for (keys, _) in &entries {
            let size = row_size(keys);
            self.runtime.budget.give_back(size);
            self.held -= size;
        }
        self.sorted = entries.into_iter().map(|(_, row)| row).collect();
        Ok(())
    }

    fn spill_entries(&mut self, entries: &mut Vec<(Row, Row)>) -> SonicResult<()> {
        entries.sort_by(|a, b| compare_keys(self.keys, &a.0, &b.0));
        if self.spill.is_none() {
            self.spill = Some(SpillArea::new()?);
        }
        let area = self.spill.as_mut().expect("the spill area was created");
        let (path, mut writer) = area.writer()?;
        for (keys, row) in entries.drain(..) {
            let size = row_size(&keys) + row_size(&row);
            let body = serde_json::to_vec(&RunRecord { keys, row }).map_err(|error| {
                SonicError::Internal(format!("a sort spill record cannot be encoded: {error}"))
            })?;
            writer
                .write_all(&(body.len() as u32).to_le_bytes())
                .and_then(|()| writer.write_all(&body))
                .map_err(SonicError::Io)?;
            self.runtime.budget.give_back(size);
            self.held -= size;
        }
        writer.flush().map_err(SonicError::Io)?;
        drop(writer);
        self.runs.push(Run::open(&path)?);
        Ok(())
    }

    fn next_merge(&mut self) -> SonicResult<Option<Row>> {
        let mut best: Option<usize> = None;
        for (index, run) in self.runs.iter().enumerate() {
            let Some(record) = &run.current else {
                continue;
            };
            match best {
                None => best = Some(index),
                Some(chosen) => {
                    let chosen_record = self.runs[chosen]
                        .current
                        .as_ref()
                        .expect("the chosen run has a record");
                    if compare_keys(self.keys, &record.keys, &chosen_record.keys)
                        == std::cmp::Ordering::Less
                    {
                        best = Some(index);
                    }
                }
            }
        }
        let Some(index) = best else {
            return Ok(None);
        };
        let record = self.runs[index]
            .current
            .take()
            .expect("the chosen run has a record");
        self.runs[index].advance()?;
        Ok(Some(record.row))
    }
}

impl Operator for SortOperator<'_> {
    fn next(&mut self) -> SonicResult<Option<Row>> {
        self.sort()?;
        if self.limit.is_some_and(|limit| self.emitted >= limit) {
            return Ok(None);
        }
        if let Some(row) = self.sorted.pop_front() {
            self.emitted += 1;
            let size = row_size(&row);
            self.runtime.budget.give_back(size);
            self.held = self.held.saturating_sub(size);
            return Ok(Some(row));
        }
        if let Some(row) = self.next_merge()? {
            self.emitted += 1;
            return Ok(Some(row));
        }
        Ok(None)
    }
}

impl Drop for SortOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

struct LimitOperator<'a> {
    input: Box<dyn Operator + 'a>,
    skip: usize,
    take: Option<usize>,
}

impl Operator for LimitOperator<'_> {
    fn next(&mut self) -> SonicResult<Option<Row>> {
        if self.take == Some(0) {
            return Ok(None);
        }
        while self.skip > 0 {
            if self.input.next()?.is_none() {
                return Ok(None);
            }
            self.skip -= 1;
        }
        let row = self.input.next()?;
        if row.is_some()
            && let Some(take) = &mut self.take
        {
            *take -= 1;
        }
        Ok(row)
    }
}

struct DistinctOperator<'a> {
    input: Box<dyn Operator + 'a>,
    seen: HashSet<Vec<u8>>,
    runtime: &'a Runtime<'a>,
    held: usize,
}

impl Operator for DistinctOperator<'_> {
    fn next(&mut self) -> SonicResult<Option<Row>> {
        while let Some(row) = self.input.next()? {
            let mut key = Vec::new();
            for value in &row {
                group_key(&mut key, value);
            }
            if !self.seen.contains(&key) {
                let size = key.len() + 48;
                self.runtime.budget.take(size)?;
                self.held += size;
                self.seen.insert(key);
                return Ok(Some(row));
            }
        }
        Ok(None)
    }
}

impl Drop for DistinctOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

struct CountOperator<'a> {
    input: Option<Box<dyn Operator + 'a>>,
}

impl Operator for CountOperator<'_> {
    fn next(&mut self) -> SonicResult<Option<Row>> {
        let Some(mut input) = self.input.take() else {
            return Ok(None);
        };
        let mut count = 0u64;
        while input.next()?.is_some() {
            count += 1;
        }
        Ok(Some(vec![Value::U64(count)]))
    }
}

// ------------------------------------------------------------ aggregation

/// What an aggregate has seen of one group.
enum Accumulator {
    Count(u64),
    /// An exact sum in integers, or in a decimal of a fixed scale.
    Exact {
        sum: i128,
        scale: u8,
        count: u64,
    },
    Float {
        sum: f64,
        count: u64,
    },
    Extreme(Option<Value>),
}

fn overflow(what: &str) -> SonicError {
    QueryError::TypeError(format!("the {what} is out of range")).into()
}

impl Accumulator {
    fn new(aggregate: &Aggregate) -> Accumulator {
        match aggregate.function {
            AggregateFunction::Count => Accumulator::Count(0),
            AggregateFunction::Min | AggregateFunction::Max => Accumulator::Extreme(None),
            AggregateFunction::Sum | AggregateFunction::Avg => match aggregate.output {
                DataType::F32 | DataType::F64 => Accumulator::Float { sum: 0.0, count: 0 },
                // A sum of decimals adds at the scale of its result, and so
                // does an average, whose result scale is at least the input's.
                DataType::Decimal { scale, .. } => Accumulator::Exact {
                    sum: 0,
                    scale,
                    count: 0,
                },
                _ => Accumulator::Exact {
                    sum: 0,
                    scale: 0,
                    count: 0,
                },
            },
        }
    }

    fn add(&mut self, function: AggregateFunction, value: Option<&Value>) -> SonicResult<()> {
        let Some(value) = value else {
            // count() counts the row itself.
            if let Accumulator::Count(count) = self {
                *count += 1;
            }
            return Ok(());
        };
        if let Value::Null = value {
            return Ok(());
        }
        match self {
            Accumulator::Count(count) => *count += 1,
            Accumulator::Float { sum, count } => {
                *sum += Number::of(value)
                    .map(Number::to_f64)
                    .ok_or_else(|| overflow("sum"))?;
                *count += 1;
            }
            Accumulator::Exact { sum, scale, count } => {
                let lifted = match Number::of(value) {
                    Some(Number::Integer(integer)) => 10i128
                        .checked_pow(u32::from(*scale))
                        .and_then(|factor| integer.checked_mul(factor)),
                    Some(Number::Decimal {
                        mantissa,
                        scale: from,
                    }) if from <= *scale => 10i128
                        .checked_pow(u32::from(*scale - from))
                        .and_then(|factor| mantissa.checked_mul(factor)),
                    _ => None,
                }
                .ok_or_else(|| overflow("sum"))?;
                *sum = sum.checked_add(lifted).ok_or_else(|| overflow("sum"))?;
                *count += 1;
            }
            Accumulator::Extreme(best) => {
                let replace = match best {
                    None => true,
                    Some(current) => {
                        let order = sort_order(value, current);
                        if function == AggregateFunction::Min {
                            order == std::cmp::Ordering::Less
                        } else {
                            order == std::cmp::Ordering::Greater
                        }
                    }
                };
                if replace {
                    *best = Some(value.clone());
                }
            }
        }
        Ok(())
    }

    fn finish(self, aggregate: &Aggregate) -> SonicResult<Value> {
        Ok(match self {
            Accumulator::Count(count) => Value::U64(count),
            Accumulator::Extreme(best) => best.unwrap_or(Value::Null),
            Accumulator::Float { count: 0, .. } | Accumulator::Exact { count: 0, .. } => {
                Value::Null
            }
            Accumulator::Float { sum, count } => match aggregate.function {
                AggregateFunction::Avg => Value::F64(sum / count as f64),
                _ => Value::F64(sum),
            },
            Accumulator::Exact { sum, scale, count } => {
                match (aggregate.function, &aggregate.output) {
                    (AggregateFunction::Avg, DataType::Decimal { .. }) => {
                        // The sum is at the scale of the result already; the
                        // division rounds half away from zero.
                        let count = i128::from(count);
                        let (quotient, remainder) = (sum / count, sum % count);
                        let rounded = if remainder.unsigned_abs() * 2 >= count.unsigned_abs() {
                            quotient + sum.signum()
                        } else {
                            quotient
                        };
                        Value::Decimal {
                            mantissa: rounded,
                            scale,
                        }
                    }
                    (AggregateFunction::Avg, _) => Value::F64(sum as f64 / count as f64),
                    (_, DataType::Decimal { .. }) => Value::Decimal {
                        mantissa: sum,
                        scale,
                    },
                    (_, DataType::U64) => {
                        Value::U64(u64::try_from(sum).map_err(|_| overflow("sum"))?)
                    }
                    _ => Value::I64(i64::try_from(sum).map_err(|_| overflow("sum"))?),
                }
            }
        })
    }
}

/// One group: its keys, what every aggregate has seen, and the values that
/// each distinct aggregate has counted.
struct Group {
    keys: Row,
    accumulators: Vec<Accumulator>,
    seen: Vec<Option<HashSet<Vec<u8>>>>,
}

struct AggregateOperator<'a> {
    input: Option<Box<dyn Operator + 'a>>,
    group: &'a [Expr],
    aggregates: &'a [Aggregate],
    runtime: &'a Runtime<'a>,
    output: VecDeque<Row>,
    held: usize,
}

impl AggregateOperator<'_> {
    fn new_group(&self, keys: Row) -> Group {
        Group {
            keys,
            accumulators: self.aggregates.iter().map(Accumulator::new).collect(),
            seen: self
                .aggregates
                .iter()
                .map(|aggregate| aggregate.distinct.then(HashSet::new))
                .collect(),
        }
    }

    fn run(&mut self) -> SonicResult<()> {
        let Some(mut input) = self.input.take() else {
            return Ok(());
        };
        // Groups in the order in which their first row arrived.
        let mut groups: Vec<Group> = Vec::new();
        let mut index: HashMap<Vec<u8>, usize> = HashMap::new();
        if self.group.is_empty() {
            groups.push(self.new_group(Vec::new()));
        }
        while let Some(row) = input.next()? {
            let mut keys = Vec::with_capacity(self.group.len());
            let mut key = Vec::new();
            for expr in self.group {
                let value = expr.eval(&row, &self.runtime.context)?;
                group_key(&mut key, &value);
                keys.push(value);
            }
            let slot = match index.get(&key) {
                Some(&slot) => slot,
                None if self.group.is_empty() => 0,
                None => {
                    let size = key.len() + row_size(&keys) + 64 * self.aggregates.len();
                    self.runtime.budget.take(size)?;
                    self.held += size;
                    groups.push(self.new_group(keys));
                    index.insert(key, groups.len() - 1);
                    groups.len() - 1
                }
            };
            let group = &mut groups[slot];
            for (position, aggregate) in self.aggregates.iter().enumerate() {
                let value = match &aggregate.argument {
                    Some(argument) => Some(argument.eval(&row, &self.runtime.context)?),
                    None => None,
                };
                if let (Some(seen), Some(value)) = (&mut group.seen[position], &value) {
                    if let Value::Null = value {
                        continue;
                    }
                    let mut distinct = Vec::new();
                    group_key(&mut distinct, value);
                    if seen.contains(&distinct) {
                        continue;
                    }
                    let size = distinct.len() + 48;
                    self.runtime.budget.take(size)?;
                    self.held += size;
                    seen.insert(distinct);
                }
                group.accumulators[position].add(aggregate.function, value.as_ref())?;
            }
        }
        for group in groups {
            let mut row = group.keys;
            for (accumulator, aggregate) in group.accumulators.into_iter().zip(self.aggregates) {
                row.push(accumulator.finish(aggregate)?);
            }
            self.output.push_back(row);
        }
        Ok(())
    }
}

impl Operator for AggregateOperator<'_> {
    fn next(&mut self) -> SonicResult<Option<Row>> {
        self.run()?;
        Ok(self.output.pop_front())
    }
}

impl Drop for AggregateOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

// ------------------------------------------------------------------ joins

struct JoinOperator<'a> {
    left: Box<dyn Operator + 'a>,
    /// The right input, until it is read into the table.
    right: Option<Box<dyn Operator + 'a>>,
    left_width: usize,
    right_width: usize,
    kind: JoinKind,
    condition: Option<&'a Expr>,
    equal: &'a [(Expr, Expr)],
    runtime: &'a Runtime<'a>,
    /// Every row of the right input.
    built: Vec<Row>,
    /// The rows of the right input by the key of their equal values.
    table: HashMap<Vec<u8>, Vec<usize>>,
    /// Which rows of the right input found a match, for right and full joins.
    matched: Vec<bool>,
    pending: VecDeque<Row>,
    /// The position of the next right row to report unmatched, once the left
    /// input is done.
    unmatched: Option<usize>,
    held: usize,
}

impl JoinOperator<'_> {
    /// Read the right input into memory and index it by its equal values.
    fn build(&mut self) -> SonicResult<()> {
        let Some(mut right) = self.right.take() else {
            return Ok(());
        };
        while let Some(row) = right.next()? {
            let size = row_size(&row);
            self.runtime.budget.take(size)?;
            self.held += size;
            if !self.equal.is_empty()
                && let Some(key) = self.key(&row, false)?
            {
                // The hash table is memory that the query holds, exactly like
                // the rows that it indexes. Charging only the rows would let a
                // join with many equal keys exceed the budget without being
                // stopped.
                let size = key.len() + 48;
                self.runtime.budget.take(size)?;
                self.held += size;
                self.table.entry(key).or_default().push(self.built.len());
            }
            self.built.push(row);
        }
        self.matched = vec![false; self.built.len()];
        Ok(())
    }

    /// The key of the equal values of a row, or `None` when one of them is
    /// null, which equals nothing.
    fn key(&self, row: &[Value], left: bool) -> SonicResult<Option<Vec<u8>>> {
        let mut key = Vec::new();
        for (on_left, on_right) in self.equal {
            let value = if left { on_left } else { on_right }.eval(row, &self.runtime.context)?;
            if let Value::Null = value {
                return Ok(None);
            }
            // Numbers of different types that are equal share a key.
            group_key(&mut key, &value);
        }
        Ok(Some(key))
    }

    /// Hold a row that the join produces until the caller pulls it.
    ///
    /// A single left row can match many right rows, and every match is kept
    /// before the first one is returned. The pending rows are charged to the
    /// query budget for that reason, and they are given back as they leave.
    fn push_pending(&mut self, row: Row) -> SonicResult<()> {
        let size = row_size(&row);
        self.runtime.budget.take(size)?;
        self.held += size;
        self.pending.push_back(row);
        Ok(())
    }

    /// Match one left row against the right rows.
    fn probe(&mut self, left: Row) -> SonicResult<()> {
        let candidates: Vec<usize> = if self.equal.is_empty() {
            (0..self.built.len()).collect()
        } else {
            match self.key(&left, true)? {
                Some(key) => self.table.get(&key).cloned().unwrap_or_default(),
                None => Vec::new(),
            }
        };
        let mut found = false;
        for position in candidates {
            let mut combined = Vec::with_capacity(self.left_width + self.right_width);
            combined.extend(left.iter().cloned());
            combined.extend(self.built[position].iter().cloned());
            if let Some(condition) = self.condition
                && !condition.holds(&combined, &self.runtime.context)?
            {
                continue;
            }
            found = true;
            self.matched[position] = true;
            match self.kind {
                JoinKind::Semi | JoinKind::Anti => break,
                _ => self.push_pending(combined)?,
            }
        }
        match self.kind {
            JoinKind::Semi if found => self.push_pending(left)?,
            JoinKind::Anti if !found => self.push_pending(left)?,
            JoinKind::Left | JoinKind::Full if !found => {
                let mut extended = left;
                extended.resize(self.left_width + self.right_width, Value::Null);
                self.push_pending(extended)?;
            }
            _ => {}
        }
        Ok(())
    }
}

impl Operator for JoinOperator<'_> {
    fn next(&mut self) -> SonicResult<Option<Row>> {
        self.build()?;
        loop {
            if let Some(row) = self.pending.pop_front() {
                // The row leaves the operator for the caller, so the budget
                // that the operator held for it is released. The caller's
                // collector charges it again if it keeps the row.
                let size = row_size(&row);
                self.runtime.budget.give_back(size);
                self.held = self.held.saturating_sub(size);
                return Ok(Some(row));
            }
            if self.unmatched.is_none() {
                if let Some(left) = self.left.next()? {
                    self.probe(left)?;
                    continue;
                }
                self.unmatched = Some(0);
            }
            // The right rows that nothing matched, for right and full joins.
            if !matches!(self.kind, JoinKind::Right | JoinKind::Full) {
                return Ok(None);
            }
            let position = self.unmatched.as_mut().expect("set above");
            while *position < self.built.len() && self.matched[*position] {
                *position += 1;
            }
            if *position == self.built.len() {
                return Ok(None);
            }
            let mut row = vec![Value::Null; self.left_width];
            row.extend(self.built[*position].iter().cloned());
            *position += 1;
            return Ok(Some(row));
        }
    }
}

impl Drop for JoinOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

struct SetOperationOperator<'a> {
    left: Box<dyn Operator + 'a>,
    right: Option<Box<dyn Operator + 'a>>,
    operator: SetOperator,
    runtime: &'a Runtime<'a>,
    /// The rows reported so far, for the operations that report each once.
    seen: HashSet<Vec<u8>>,
    /// The rows of the right input, for intersect and except.
    other: HashSet<Vec<u8>>,
    on_right: bool,
    held: usize,
}

fn row_key(row: &[Value]) -> Vec<u8> {
    let mut key = Vec::new();
    for value in row {
        group_key(&mut key, value);
    }
    key
}

impl SetOperationOperator<'_> {
    fn remember(&mut self, key: Vec<u8>, into_other: bool) -> SonicResult<bool> {
        let size = key.len() + 48;
        let set = if into_other {
            &mut self.other
        } else {
            &mut self.seen
        };
        if set.contains(&key) {
            return Ok(false);
        }
        self.runtime.budget.take(size)?;
        self.held += size;
        set.insert(key);
        Ok(true)
    }
}

impl Operator for SetOperationOperator<'_> {
    fn next(&mut self) -> SonicResult<Option<Row>> {
        match self.operator {
            SetOperator::UnionAll | SetOperator::Union => loop {
                let row = if self.on_right {
                    match &mut self.right {
                        Some(right) => right.next()?,
                        None => None,
                    }
                } else {
                    match self.left.next()? {
                        Some(row) => Some(row),
                        None => {
                            self.on_right = true;
                            continue;
                        }
                    }
                };
                let Some(row) = row else {
                    return Ok(None);
                };
                if self.operator == SetOperator::UnionAll || self.remember(row_key(&row), false)? {
                    return Ok(Some(row));
                }
            },
            SetOperator::Intersect | SetOperator::Except => {
                if let Some(mut right) = self.right.take() {
                    while let Some(row) = right.next()? {
                        self.remember(row_key(&row), true)?;
                    }
                }
                while let Some(row) = self.left.next()? {
                    let key = row_key(&row);
                    let wanted =
                        self.other.contains(&key) == (self.operator == SetOperator::Intersect);
                    if wanted && self.remember(key, false)? {
                        return Ok(Some(row));
                    }
                }
                Ok(None)
            }
        }
    }
}

impl Drop for SetOperationOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_widen_and_never_narrow() {
        let as_value = |bound: Bound| match bound {
            Bound::Value(value) => Some(value),
            _ => None,
        };
        let u16_ = DataType::U16;
        // `> 25.5` reads from 25, `< 25.5` up to 26, and `== 25.5` nothing.
        assert_eq!(
            as_value(bound_of(&Value::F64(25.5), &u16_, Side::Low)),
            Some(Value::U16(25))
        );
        assert_eq!(
            as_value(bound_of(&Value::F64(25.5), &u16_, Side::High)),
            Some(Value::U16(26))
        );
        assert!(matches!(
            bound_of(&Value::F64(25.5), &u16_, Side::Equal),
            Bound::Empty
        ));
        // Out of the range of the field: open on the near side, empty on the far.
        assert!(matches!(
            bound_of(&Value::I64(-1), &u16_, Side::Low),
            Bound::Open
        ));
        assert!(matches!(
            bound_of(&Value::I64(-1), &u16_, Side::High),
            Bound::Empty
        ));
        assert!(matches!(
            bound_of(&Value::I64(70_000), &u16_, Side::High),
            Bound::Open
        ));
        assert!(matches!(
            bound_of(&Value::I64(70_000), &u16_, Side::Low),
            Bound::Empty
        ));
        assert!(matches!(
            bound_of(&Value::Null, &u16_, Side::Low),
            Bound::Empty
        ));
        // An integer that a float cannot hold widens by one step.
        let huge = Value::I64(9_007_199_254_740_993);
        let low = as_value(bound_of(&huge, &DataType::F64, Side::Low)).unwrap();
        assert!(matches!(low, Value::F64(float) if float < 9_007_199_254_740_993.0_f64));
        // A decimal bound outside the precision of its field.
        let money = DataType::Decimal {
            precision: 4,
            scale: 2,
        };
        assert!(matches!(
            bound_of(&Value::I64(100), &money, Side::Low),
            Bound::Empty
        ));
        assert_eq!(
            as_value(bound_of(
                &Value::Decimal {
                    mantissa: 1_005,
                    scale: 3
                },
                &money,
                Side::Low
            )),
            Some(Value::Decimal {
                mantissa: 100,
                scale: 2
            })
        );
    }
}
