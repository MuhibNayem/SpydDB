//! Where bytes come from.
//!
//! A [`Location`] is a URL; a [`Transport`] resolves one to bytes. Keeping the
//! two apart is what lets the readers be tested without a network and lets a
//! deployment plug in whatever authentication its object store needs.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::error::{ConnectError, ConnectResult};

/// A place bytes live.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Location {
    /// A path on this host.
    File(PathBuf),
    /// An HTTP or HTTPS URL.
    Http(String),
    /// An object in an S3-compatible store: `s3://bucket/key`.
    Object {
        /// The bucket name.
        bucket: String,
        /// The key inside it.
        key: String,
    },
    /// Bytes the caller already holds.
    ///
    /// A test uses this, and so does a stream consumer whose broker hands it a
    /// message body.
    Body(Arc<Vec<u8>>),
}

impl Location {
    /// Parse a URL the way a declaration writes it.
    ///
    /// `s3://bucket/key`, `https://…`, `file:///path`, or a bare path, which is
    /// read as a file. An unknown scheme is a permanent error rather than a
    /// guess, because guessing wrong would read the wrong bytes.
    pub fn parse(text: &str) -> ConnectResult<Location> {
        let text = text.trim();
        if text.is_empty() {
            return Err(ConnectError::permanent("an empty location"));
        }
        if let Some(rest) = text.strip_prefix("s3://") {
            let (bucket, key) = rest.split_once('/').ok_or_else(|| {
                ConnectError::permanent(format!("`{text}` names an object store but no key"))
            })?;
            if bucket.is_empty() || key.is_empty() {
                return Err(ConnectError::permanent(format!(
                    "`{text}` needs a bucket and a key"
                )));
            }
            return Ok(Location::Object {
                bucket: bucket.to_owned(),
                key: key.to_owned(),
            });
        }
        if text.starts_with("http://") || text.starts_with("https://") {
            return Ok(Location::Http(text.to_owned()));
        }
        if let Some(path) = text.strip_prefix("file://") {
            if path.is_empty() {
                return Err(ConnectError::permanent(format!("`{text}` names no file")));
            }
            return Ok(Location::File(PathBuf::from(path)));
        }
        if let Some((scheme, _)) = text.split_once("://")
            && !scheme.is_empty()
        {
            return Err(ConnectError::permanent(format!(
                "`{scheme}` is not a scheme this build reads (file, http, https, s3)"
            )));
        }
        if text == "-" {
            // Standard input is a location a command-line tool can use, but it
            // is not one a stored declaration may name, because the engine
            // would block on a stream that is not there.
            return Err(ConnectError::permanent(
                "standard input cannot be an external table",
            ));
        }
        Ok(Location::File(PathBuf::from(text)))
    }

    /// The path of the file, when it is one.
    pub fn as_path(&self) -> Option<&Path> {
        match self {
            Location::File(path) => Some(path.as_path()),
            _ => None,
        }
    }

    /// Whether this location is reached over a network.
    pub fn is_remote(&self) -> bool {
        matches!(self, Location::Http(_) | Location::Object { .. })
    }
}

impl std::fmt::Display for Location {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Location::File(path) => write!(formatter, "{}", path.display()),
            Location::Http(url) => write!(formatter, "{url}"),
            Location::Object { bucket, key } => write!(formatter, "s3://{bucket}/{key}"),
            Location::Body(body) => write!(formatter, "<{} bytes>", body.len()),
        }
    }
}

/// What a transport answers: the bytes at a location, and the size when the
/// transport knows it before reading.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetched {
    /// The bytes.
    pub body: Arc<Vec<u8>>,
    /// How long the object is, when the transport was told.
    ///
    /// A reader uses this to decide whether it can seek, and to charge the
    /// statement's memory budget before it reads anything.
    pub len: Option<u64>,
}

/// Resolves a [`Location`] to bytes.
///
/// One implementation ships, [`LocalTransport`], which reads files and answers
/// bytes the caller already holds. A deployment that reads `s3://` or `https://`
/// installs a transport of its own through [`Registry::with_transport`]; every
/// reader, format and test in this crate works through it unchanged.
///
/// [`Registry::with_transport`]: crate::Registry::with_transport
pub trait Transport: Send + Sync {
    /// Fetch the bytes at `location`.
    fn fetch(&self, location: &Location) -> ConnectResult<Fetched>;

    /// Whether this transport can answer a location, so the registry can pick
    /// between several.
    fn handles(&self, location: &Location) -> bool;

    /// A name for logs and for an error that names what was tried.
    fn name(&self) -> &str;
}

/// Files on this host, and bytes the caller already holds.
#[derive(Debug, Default, Clone)]
pub struct LocalTransport {
    /// Files up to this size are read whole; a larger one is refused rather
    /// than read into memory the statement's budget did not reserve.
    pub max_bytes: u64,
}

impl LocalTransport {
    /// A transport that reads files up to `max_bytes`.
    pub fn new(max_bytes: u64) -> LocalTransport {
        LocalTransport { max_bytes }
    }
}

impl Transport for LocalTransport {
    fn fetch(&self, location: &Location) -> ConnectResult<Fetched> {
        match location {
            Location::Body(body) => Ok(Fetched {
                body: Arc::clone(body),
                len: Some(body.len() as u64),
            }),
            Location::File(path) => {
                let metadata = std::fs::metadata(path).map_err(|error| {
                    if error.kind() == std::io::ErrorKind::NotFound {
                        ConnectError::permanent(format!("`{}` does not exist", path.display()))
                    } else {
                        ConnectError::from(error)
                    }
                })?;
                if !metadata.is_file() {
                    return Err(ConnectError::permanent(format!(
                        "`{}` is not a file",
                        path.display()
                    )));
                }
                let len = metadata.len();
                if self.max_bytes != 0 && len > self.max_bytes {
                    return Err(ConnectError::permanent(format!(
                        "`{}` is {len} bytes, over the {} this transport reads whole; \
                         read it through an object store transport that streams",
                        path.display(),
                        self.max_bytes
                    )));
                }
                let mut file = std::fs::File::open(path)?;
                let mut body = Vec::with_capacity(len as usize);
                file.read_to_end(&mut body)?;
                Ok(Fetched {
                    body: Arc::new(body),
                    len: Some(len),
                })
            }
            Location::Http(url) => Err(ConnectError::permanent(format!(
                "`{url}` is a URL and this build has no HTTP transport installed; \
                 a deployment that reads it installs one"
            ))),
            Location::Object { bucket, key } => Err(ConnectError::permanent(format!(
                "s3://{bucket}/{key} needs an object-store transport; \
                 a deployment that reads it installs one"
            ))),
        }
    }

    fn handles(&self, location: &Location) -> bool {
        matches!(location, Location::File(_) | Location::Body(_))
    }

    fn name(&self) -> &str {
        "local"
    }
}

/// Several transports, asked in order.
///
/// The first one that says it handles a location is used, so a deployment adds
/// an S3 transport in front of the local one and every other location still
/// resolves.
pub struct TransportChain {
    transports: Vec<Arc<dyn Transport>>,
}

impl TransportChain {
    /// A chain over the given transports, in the order they are tried.
    pub fn new(transports: Vec<Arc<dyn Transport>>) -> TransportChain {
        TransportChain { transports }
    }

    /// A chain of just the local transport.
    pub fn local(max_bytes: u64) -> TransportChain {
        TransportChain::new(vec![Arc::new(LocalTransport::new(max_bytes))])
    }

    /// The names of the transports in the order they are tried.
    ///
    /// This is how a refusal names what a binary holds: an error that says
    /// "none installed" is only true if the chain says so.
    pub fn names(&self) -> Vec<&str> {
        self.transports
            .iter()
            .map(|transport| transport.name())
            .collect()
    }

    /// Whether any transport other than the local one is installed, which is
    /// what a location that is not a file needs.
    pub fn has_remote(&self) -> bool {
        self.transports
            .iter()
            .any(|transport| transport.name() != "local")
    }
}

impl Transport for TransportChain {
    fn fetch(&self, location: &Location) -> ConnectResult<Fetched> {
        for transport in &self.transports {
            if transport.handles(location) {
                return transport.fetch(location);
            }
        }
        Err(ConnectError::permanent(format!(
            "no transport handles `{location}` (installed: {})",
            self.transports
                .iter()
                .map(|transport| transport.name())
                .collect::<Vec<_>>()
                .join(", ")
        )))
    }

    fn handles(&self, location: &Location) -> bool {
        self.transports
            .iter()
            .any(|transport| transport.handles(location))
    }

    fn name(&self) -> &str {
        "chain"
    }
}

/// The headers a request carried, for a transport that needs them.
///
/// Kept as a type rather than a map so an implementation can stamp SigV4 over
/// exactly the bytes that are sent.
pub type Headers = BTreeMap<String, String>;
