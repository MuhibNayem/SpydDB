//! What an external table reads.

use sonic_core::types::datum::{DataType, Value};

use crate::error::{ConnectError, ConnectResult};

/// One column of an external source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    /// The name the source gives it.
    pub name: String,
    /// The type a reader produced, which the table's declaration must be able
    /// to hold.
    pub data_type: DataType,
    /// Whether the source can say the column has no null.
    ///
    /// A source that does not know says `false`. The difference matters because
    /// the planner will not fold `is null` away on a column that might hold one.
    pub not_null: bool,
}

impl Column {
    /// A nullable column.
    pub fn new(name: impl Into<String>, data_type: DataType) -> Column {
        Column {
            name: name.into(),
            data_type,
            not_null: false,
        }
    }

    /// The same column, declared to hold no null.
    pub fn not_null(mut self) -> Column {
        self.not_null = true;
        self
    }
}

/// The columns a source answers, and what it can push down.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SourceSchema {
    /// The columns, in the order the source produces them.
    pub columns: Vec<Column>,
}

impl SourceSchema {
    /// A schema of the given columns.
    pub fn new(columns: Vec<Column>) -> SourceSchema {
        SourceSchema { columns }
    }

    /// The position of a column by name, case-insensitively.
    ///
    /// An external source's column names come from a file header or a remote
    /// schema, so they are matched the way SQL matches an unquoted identifier
    /// rather than byte for byte.
    pub fn position(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|column| column.name.eq_ignore_ascii_case(name))
    }
}

/// Rows a source answered, and whether there are more.
///
/// `rows` and `finished` are both load-bearing. An empty batch with `finished`
/// false is a source that had nothing to give *this time* — a consumer waiting
/// on a topic — and an empty batch with `finished` true is the end. A connector
/// that answered "no rows" for both would make a slow topic look like a
/// finished one.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Batch {
    /// The rows, each in the order of [`SourceSchema::columns`].
    pub rows: Vec<Vec<Value>>,
    /// Whether the source has delivered everything it will.
    pub finished: bool,
    /// Opaque bytes the source needs handed back next time.
    ///
    /// A file reader puts nothing here because it resumes by its own offset; a
    /// consumer puts its offset here so a restart resumes rather than replays.
    pub resume: Option<Vec<u8>>,
}

impl Batch {
    /// A batch that ends the source.
    pub fn last(rows: Vec<Vec<Value>>) -> Batch {
        Batch {
            rows,
            finished: true,
            resume: None,
        }
    }

    /// A batch with more to come.
    pub fn more(rows: Vec<Vec<Value>>, resume: Option<Vec<u8>>) -> Batch {
        Batch {
            rows,
            finished: false,
            resume,
        }
    }

    /// How many rows it holds.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Whether it holds no row.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

/// Something the engine can read rows from.
///
/// A source is `Send` because a scan of an external table may run on a worker,
/// and its `next_batch` takes `&mut self` because a source is a cursor: reading
/// it twice gives the next batch, not the first one again.
pub trait Source: Send {
    /// The columns it answers.
    fn schema(&self) -> &SourceSchema;

    /// The next batch, or a batch with `finished` set when there is no more.
    ///
    /// A source that cannot answer reports an error rather than an empty
    /// finished batch: the caller must be able to tell that it does not know.
    fn next_batch(&mut self) -> ConnectResult<Batch>;

    /// A stable name for logs and for the query plan.
    fn describe(&self) -> String;

    /// Whether the source can apply a comparison itself.
    ///
    /// The default is `false`, which is always correct: the engine then filters
    /// the rows it read. A source that can push a predicate down says so, and
    /// [`pushdown`](Source::pushdown) is called before the first batch.
    fn supports_pushdown(&self, _column: &str) -> bool {
        false
    }

    /// Ask the source to apply a predicate.
    ///
    /// Returns whether it accepted. A source that accepts must return only rows
    /// that satisfy the predicate; one that does not is unchanged and the engine
    /// filters. An error here is a failed statement, not a fallback, because a
    /// source that claimed pushdown and then failed has left the engine unable
    /// to know which rows it would have returned.
    fn pushdown(&mut self, _predicate: &crate::registry::Predicate) -> ConnectResult<bool> {
        Ok(false)
    }

    /// How many rows it expects to answer, when it can say cheaply.
    ///
    /// The planner uses this to decide whether a broadcast join is worth it.
    /// `None` means unknown, which is always safe.
    fn estimate_rows(&self) -> Option<u64> {
        None
    }
}

/// A source that reads from a location and can be built more than once.
///
/// A scan may be opened per statement and once per worker, so the engine needs
/// a way to make a fresh cursor without re-reading what the last one consumed.
pub trait SourceFactory: Send + Sync {
    /// A fresh cursor at the start.
    fn open(&self) -> ConnectResult<Box<dyn Source>>;

    /// The schema, without opening anything.
    ///
    /// The analyser needs the columns before the planner runs, and reading a
    /// whole file to learn its header would make `explain` cost as much as the
    /// query.
    fn schema(&self) -> ConnectResult<&SourceSchema>;

    /// What the factory reads, for the plan and for logs.
    fn describe(&self) -> String;
}

/// A source with no rows, used when a declaration could not be honoured.
pub struct EmptySource {
    schema: SourceSchema,
    reason: String,
}

impl EmptySource {
    /// A source that answers nothing and says why.
    pub fn new(schema: SourceSchema, reason: impl Into<String>) -> EmptySource {
        EmptySource {
            schema,
            reason: reason.into(),
        }
    }
}

impl Source for EmptySource {
    fn schema(&self) -> &SourceSchema {
        &self.schema
    }

    fn next_batch(&mut self) -> ConnectResult<Batch> {
        Err(ConnectError::permanent(self.reason.clone()))
    }

    fn describe(&self) -> String {
        format!("empty source: {}", self.reason)
    }
}

/// The type a well-known external column maps to when a reader has to guess.
///
/// A CSV has no types and a Parquet footer has many; this is the mapping both
/// use so that the same bytes give the same column type.
pub fn guess_type(text: &str) -> DataType {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return DataType::Text;
    }
    if trimmed.eq_ignore_ascii_case("true") || trimmed.eq_ignore_ascii_case("false") {
        return DataType::Bool;
    }
    if trimmed.parse::<i64>().is_ok() {
        return DataType::I64;
    }
    if trimmed.parse::<f64>().is_ok() {
        return DataType::F64;
    }
    DataType::Text
}
