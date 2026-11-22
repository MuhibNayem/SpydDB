//! What an external read is, and how a declaration is turned into one.

use std::collections::BTreeMap;
use std::sync::Arc;

use sonic_core::types::datum::DataType;

use crate::csv::CsvOptions;
use crate::error::{ConnectError, ConnectResult};
use crate::format::{Compression, Format};
use crate::source::{Source, SourceFactory, SourceSchema};
use crate::transport::{Location, Transport, TransportChain};

/// A comparison a source may be able to apply itself.
#[derive(Debug, Clone, PartialEq)]
pub struct Predicate {
    /// The column it compares.
    pub column: String,
    /// The comparison.
    pub op: PredicateOp,
    /// The constant it compares against.
    pub value: sonic_core::types::datum::Value,
}

/// The comparisons an external source may push down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredicateOp {
    /// `=`
    Equal,
    /// `<>`
    NotEqual,
    /// `<`
    Less,
    /// `<=`
    LessEqual,
    /// `>`
    Greater,
    /// `>=`
    GreaterEqual,
}

impl PredicateOp {
    /// The operator, as SQL writes it.
    pub fn symbol(&self) -> &'static str {
        match self {
            PredicateOp::Equal => "=",
            PredicateOp::NotEqual => "<>",
            PredicateOp::Less => "<",
            PredicateOp::LessEqual => "<=",
            PredicateOp::Greater => ">",
            PredicateOp::GreaterEqual => ">=",
        }
    }
}

/// Everything a declaration says about where its bytes are and how to read them.
#[derive(Debug, Clone)]
pub struct Spec {
    /// The location.
    pub location: Location,
    /// The format, or `None` to take it from the location's extension.
    pub format: Option<Format>,
    /// The compression, or `None` to detect it from the first bytes.
    pub compression: Option<Compression>,
    /// The CSV options, when it is CSV.
    pub csv: CsvOptions,
    /// The types the declaration gives, when it does.
    ///
    /// A declaration that names them makes the read exact: a CSV column of
    /// identifiers that look like numbers stays text.
    pub declared: Vec<DataType>,
    /// Options a connector of a particular kind needs, such as a lake's table
    /// name or a stream's topic.
    pub options: BTreeMap<String, String>,
}

impl Spec {
    /// A spec for a location with no other opinion.
    pub fn at(location: Location) -> Spec {
        Spec {
            location,
            format: None,
            compression: None,
            csv: CsvOptions::default(),
            declared: Vec::new(),
            options: BTreeMap::new(),
        }
    }

    /// The format to read: the declared one, else the extension's.
    pub fn resolved_format(&self) -> ConnectResult<Format> {
        if let Some(format) = self.format {
            return Ok(format);
        }
        Format::from_extension(&self.location.to_string()).ok_or_else(|| {
            ConnectError::permanent(format!(
                "`{}` has no format extension and the declaration names none",
                self.location
            ))
        })
    }
}

/// Reads a body in a format into rows.
pub trait Reader: Send + Sync {
    /// The columns, from the body.
    fn schema(&self, body: &[u8], spec: &Spec) -> ConnectResult<SourceSchema>;
    /// Every row.
    fn rows(
        &self,
        body: &[u8],
        spec: &Spec,
    ) -> ConnectResult<Vec<Vec<sonic_core::types::datum::Value>>>;
    /// A name for the plan.
    fn name(&self) -> &str;
}

/// The readers this build ships.
#[derive(Debug, Default, Clone, Copy)]
pub struct BuiltinReader;

impl Reader for BuiltinReader {
    fn schema(&self, body: &[u8], spec: &Spec) -> ConnectResult<SourceSchema> {
        let spec = decompressed(body, spec)?;
        match spec.0.resolved_format()? {
            Format::Csv => Ok(crate::csv::read(&spec.1, &spec.0.csv, &spec.0.declared)?.schema),
            Format::Json => Ok(crate::json::read(&spec.1, false)?.schema),
            Format::JsonLines => Ok(crate::json::read(&spec.1, true)?.schema),
            Format::Parquet => Ok(crate::parquet::footer(&spec.1)?.schema),
        }
    }

    fn rows(
        &self,
        body: &[u8],
        spec: &Spec,
    ) -> ConnectResult<Vec<Vec<sonic_core::types::datum::Value>>> {
        let spec = decompressed(body, spec)?;
        match spec.0.resolved_format()? {
            Format::Csv => Ok(crate::csv::read(&spec.1, &spec.0.csv, &spec.0.declared)?.rows),
            Format::Json => Ok(crate::json::read(&spec.1, false)?.rows),
            Format::JsonLines => Ok(crate::json::read(&spec.1, true)?.rows),
            Format::Parquet => crate::parquet::read(&spec.1),
        }
    }

    fn name(&self) -> &str {
        "builtin"
    }
}

/// A compiled connector: the spec, a reader and the transports it may use.
#[derive(Clone)]
pub struct Registry {
    spec: Spec,
    reader: Arc<dyn Reader>,
    transport: Arc<dyn Transport>,
    /// The schema, worked out once when the declaration is compiled.
    schema: SourceSchema,
    /// The whole body, when the source is small enough to hold.
    ///
    /// An external table that fits in memory is read once at plan time and
    /// answered from `Plan::Values`; one that does not is read per batch. The
    /// flag is what tells the scan which it has.
    body: Option<Arc<Vec<u8>>>,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Registry")
            .field("location", &self.spec.location)
            .field("columns", &self.schema.columns.len())
            .field("rows_held", &self.body.as_ref().map(|body| body.len()))
            .finish()
    }
}

impl Registry {
    /// Compile a declaration into a reader, fetching enough to learn the schema.
    ///
    /// This is the step `CREATE EXTERNAL TABLE` performs: it resolves the
    /// location, reads the header, and refuses the declaration rather than
    /// creating a table that cannot be read.
    pub fn compile(
        spec: Spec,
        reader: Arc<dyn Reader>,
        transport: Arc<dyn Transport>,
    ) -> ConnectResult<Registry> {
        let fetched = transport.fetch(&spec.location)?;
        let (resolved, body) = decompressed(&fetched.body, &spec)?;
        let schema = reader.schema(&body, &resolved)?;
        Ok(Registry {
            spec: resolved,
            reader,
            transport,
            schema,
            body: Some(Arc::new(body)),
        })
    }

    /// Compile with the transports this build ships.
    pub fn compile_local(spec: Spec) -> ConnectResult<Registry> {
        Registry::compile(
            spec,
            Arc::new(BuiltinReader),
            Arc::new(TransportChain::local(0)),
        )
    }

    /// The columns.
    pub fn schema(&self) -> &SourceSchema {
        &self.schema
    }

    /// Every row, reading the body again when it was not held.
    ///
    /// This is what a small external table answers, and what a federation
    /// connector answers for a remote query.
    pub fn rows(&self) -> ConnectResult<Vec<Vec<sonic_core::types::datum::Value>>> {
        match &self.body {
            Some(body) => self.reader.rows(body, &self.spec),
            None => {
                let fetched = self.transport.fetch(&self.spec.location)?;
                let (resolved, body) = decompressed(&fetched.body, &self.spec)?;
                self.reader.rows(&body, &resolved)
            }
        }
    }

    /// The location, for the plan.
    pub fn location(&self) -> &Location {
        &self.spec.location
    }

    /// The bytes held, when the whole source was read at plan time.
    pub fn len(&self) -> Option<usize> {
        self.body.as_ref().map(|body| body.len())
    }

    /// Whether nothing was held.
    pub fn is_empty(&self) -> bool {
        self.len().is_none_or(|len| len == 0)
    }

    /// The spec, so a lake or stream connector can read its own options.
    pub fn spec(&self) -> &Spec {
        &self.spec
    }
}

/// A connector a deployment can install, so a declaration of its kind compiles.
///
/// The kinds this build ships are `file`, `s3`, `http`, `kafka` and `lake`; a
/// deployment adds its own by implementing this and registering it.
pub trait Connector: Send + Sync {
    /// The kind of declaration it answers, as `CREATE EXTERNAL TABLE … USING`
    /// writes it.
    fn kind(&self) -> &str;

    /// Compile a spec of this kind.
    fn compile(&self, spec: &Spec) -> ConnectResult<Arc<Registry>>;

    /// A name for logs.
    fn name(&self) -> &str {
        self.kind()
    }
}

/// The body after decompression, and the spec whose compression is now none.
fn decompressed(body: &[u8], spec: &Spec) -> ConnectResult<(Spec, Vec<u8>)> {
    let compression = spec
        .compression
        .unwrap_or_else(|| Compression::detect(body));
    let mut resolved = spec.clone();
    resolved.compression = Some(Compression::None);
    let bytes = match compression {
        Compression::None => body.to_vec(),
        other => {
            return Err(ConnectError::unsupported(format!(
                "{} decompression, which this build does not ship; \
                 install a transport that decompresses and declare `compression none`",
                match other {
                    Compression::Gzip => "gzip",
                    Compression::Zstd => "zstd",
                    Compression::Lz4 => "lz4",
                    Compression::None => unreachable!(),
                }
            )));
        }
    };
    Ok((resolved, bytes))
}

/// A source that answers from rows already held.
pub struct HeldSource {
    schema: SourceSchema,
    rows: std::vec::IntoIter<Vec<sonic_core::types::datum::Value>>,
    description: String,
}

impl HeldSource {
    /// A source over rows that are already in memory.
    pub fn new(
        schema: SourceSchema,
        rows: Vec<Vec<sonic_core::types::datum::Value>>,
        description: impl Into<String>,
    ) -> HeldSource {
        HeldSource {
            schema,
            rows: rows.into_iter(),
            description: description.into(),
        }
    }
}

impl Source for HeldSource {
    fn schema(&self) -> &SourceSchema {
        &self.schema
    }

    fn next_batch(&mut self) -> ConnectResult<crate::source::Batch> {
        let mut batch = Vec::with_capacity(crate::BATCH_ROWS);
        while batch.len() < crate::BATCH_ROWS {
            match self.rows.next() {
                Some(row) => batch.push(row),
                None => return Ok(crate::source::Batch::last(batch)),
            }
        }
        Ok(crate::source::Batch::more(batch, None))
    }

    fn describe(&self) -> String {
        self.description.clone()
    }
}

/// A factory that opens a held source, for the engine's operator interface.
pub struct HeldFactory {
    schema: SourceSchema,
    rows: Arc<Vec<Vec<sonic_core::types::datum::Value>>>,
    description: String,
}

impl HeldFactory {
    /// A factory over rows already in memory.
    pub fn new(
        schema: SourceSchema,
        rows: Vec<Vec<sonic_core::types::datum::Value>>,
        description: impl Into<String>,
    ) -> HeldFactory {
        HeldFactory {
            schema,
            rows: Arc::new(rows),
            description: description.into(),
        }
    }
}

impl SourceFactory for HeldFactory {
    fn open(&self) -> ConnectResult<Box<dyn Source>> {
        Ok(Box::new(HeldSource::new(
            self.schema.clone(),
            (*self.rows).clone(),
            self.description.clone(),
        )))
    }

    fn schema(&self) -> ConnectResult<&SourceSchema> {
        Ok(&self.schema)
    }

    fn describe(&self) -> String {
        self.description.clone()
    }
}
