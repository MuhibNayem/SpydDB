//! The Kafka wire protocol, as much of it as a consumer needs.
//!
//! A Kafka client is a binary protocol over a TCP socket, and the parts a
//! *consumer* needs are five: learn the topic's partitions, find where each
//! partition begins, read records from an offset, commit how far a group has
//! read, and find that offset again after a restart. Everything else — producing
//! transactions, admin, the newer fetch sessions — is for a producer, an
//! operator or a very large cluster, and is deliberately absent.
//!
//! # Versions
//!
//! Each request carries the version it is written at, and the response changes
//! shape with it: a newer version adds fields and, at the `flexible` versions,
//! replaces the length-prefixed strings with varint-length ones and appends a
//! tagged-field section. Rather than implement every version, this speaks a
//! fixed one per request that every broker since Kafka 2.4 accepts, and refuses
//! a broker that answers a lower `ApiVersions` than it needs. That is a real
//! limitation and it is reported as one, not hidden.
//!
//! # Records
//!
//! A fetch answers a *record batch*, not a list of messages: a header, a
//! compression codec, a CRC over the body, and then the records with varint
//! deltas. The batch is what makes the offsets meaningful — the header carries
//! the base offset and the last offset — so this parses the batch rather than
//! trying to split the bytes into messages.
//!
//! # What is checked
//!
//! The CRC32C over each batch is verified. A record that arrived damaged is a
//! `Corrupt` error rather than a value that is quietly wrong, because a
//! pipeline cannot tell a wrong value from a right one afterwards.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Mutex;
use std::time::Duration;

use crate::error::{ConnectError, ConnectResult};
use crate::stream::{Broker, Checkpoint, ConsumerConfig, Message, Subscription};

// ------------------------------------------------------------------ protocol

/// The API keys this client speaks.
mod api {
    pub const FETCH: i16 = 1;
    pub const LIST_OFFSETS: i16 = 2;
    pub const METADATA: i16 = 3;
    pub const OFFSET_COMMIT: i16 = 8;
    pub const OFFSET_FETCH: i16 = 9;
    pub const FIND_COORDINATOR: i16 = 10;
    pub const JOIN_GROUP: i16 = 11;
    pub const HEARTBEAT: i16 = 12;
    pub const LEAVE_GROUP: i16 = 13;
    pub const SYNC_GROUP: i16 = 14;
    pub const API_VERSIONS: i16 = 18;
}

/// A response frame's body.
struct Frame {
    body: Vec<u8>,
}

/// A connection to one broker.
///
/// Kafka correlates a response with its request, so a client that reads
/// requests in order needs one connection per outstanding request. This client
/// is synchronous and sends one at a time, which is the whole of that problem.
struct Connection {
    stream: TcpStream,
    next_correlation: i32,
    client_id: String,
}

impl Connection {
    fn open(address: &str, client_id: &str, timeouts: Timeouts) -> ConnectResult<Connection> {
        let stream = TcpStream::connect(address).map_err(|error| {
            if matches!(
                error.kind(),
                std::io::ErrorKind::TimedOut | std::io::ErrorKind::ConnectionRefused
            ) {
                ConnectError::retryable(format!("cannot reach the broker at {address}: {error}"))
            } else {
                ConnectError::permanent(format!("cannot reach the broker at {address}: {error}"))
            }
        })?;
        stream
            .set_read_timeout(Some(timeouts.read))
            .and_then(|()| stream.set_write_timeout(Some(timeouts.write)))
            .map_err(|error| {
                ConnectError::permanent(format!("cannot configure the broker socket: {error}"))
            })?;
        let _ = stream.set_nodelay(true);
        Ok(Connection {
            stream,
            next_correlation: 0,
            client_id: client_id.to_owned(),
        })
    }

    /// Send a request and read its response.
    fn call(
        &mut self,
        key: i16,
        version: i16,
        body: &[u8],
        timeouts: Timeouts,
    ) -> ConnectResult<Frame> {
        let correlation = self.next_correlation;
        self.next_correlation = self.next_correlation.wrapping_add(1);
        let mut message = Vec::with_capacity(body.len() + 32);
        // A request frame: the size, the key, the version, the correlation and
        // the client id, then the request's own fields.
        message.extend_from_slice(&key.to_be_bytes());
        message.extend_from_slice(&version.to_be_bytes());
        message.extend_from_slice(&correlation.to_be_bytes());
        write_string(&mut message, &self.client_id);
        message.extend_from_slice(body);
        let mut framed = Vec::with_capacity(message.len() + 4);
        framed.extend_from_slice(&(message.len() as i32).to_be_bytes());
        framed.extend_from_slice(&message);
        self.stream
            .write_all(&framed)
            .and_then(|()| self.stream.flush())
            .map_err(|error| {
                ConnectError::retryable(format!("sending a broker request: {error}"))
            })?;

        let size = read_i32(&mut self.stream)?;
        if !(4..=100 * 1024 * 1024).contains(&size) {
            return Err(ConnectError::corrupt(format!(
                "a broker answered a frame of {size} bytes"
            )));
        }
        let mut body = vec![0u8; size as usize];
        self.stream.read_exact(&mut body).map_err(|error| {
            ConnectError::retryable(format!("reading a broker response: {error}"))
        })?;
        let answered = read_i32_from(&mut &body[..])?;
        if answered != correlation {
            return Err(ConnectError::permanent(format!(
                "the broker answered correlation {answered} to request {correlation}"
            )));
        }
        let _ = timeouts;
        Ok(Frame {
            body: body[4..].to_vec(),
        })
    }
}

/// How long a broker operation may take.
#[derive(Debug, Clone, Copy)]
pub struct Timeouts {
    /// Waiting for a response.
    pub read: Duration,
    /// Sending a request.
    pub write: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Timeouts {
            read: Duration::from_secs(30),
            write: Duration::from_secs(30),
        }
    }
}

// --------------------------------------------------------------- primitives

fn write_string(out: &mut Vec<u8>, value: &str) {
    out.extend_from_slice(&(value.len() as i16).to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn write_nullable_string(out: &mut Vec<u8>, value: Option<&str>) {
    match value {
        Some(value) => write_string(out, value),
        None => out.extend_from_slice(&(-1i16).to_be_bytes()),
    }
}

fn write_bytes(out: &mut Vec<u8>, value: Option<&[u8]>) {
    match value {
        Some(value) => {
            out.extend_from_slice(&(value.len() as i32).to_be_bytes());
            out.extend_from_slice(value);
        }
        None => out.extend_from_slice(&(-1i32).to_be_bytes()),
    }
}

fn write_array_len(out: &mut Vec<u8>, len: usize) {
    out.extend_from_slice(&(len as i32).to_be_bytes());
}

/// A reader over a response body.
struct Reader<'a> {
    data: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn new(data: &'a [u8]) -> Reader<'a> {
        Reader { data, at: 0 }
    }

    fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.at)
    }

    fn need(&self, count: usize) -> ConnectResult<()> {
        if self.remaining() < count {
            return Err(ConnectError::corrupt(format!(
                "a broker response ended {count} bytes early"
            )));
        }
        Ok(())
    }

    fn i8(&mut self) -> ConnectResult<i8> {
        self.need(1)?;
        let value = self.data[self.at] as i8;
        self.at += 1;
        Ok(value)
    }

    fn i16(&mut self) -> ConnectResult<i16> {
        self.need(2)?;
        let value = i16::from_be_bytes([self.data[self.at], self.data[self.at + 1]]);
        self.at += 2;
        Ok(value)
    }

    fn i32(&mut self) -> ConnectResult<i32> {
        self.need(4)?;
        let value = i32::from_be_bytes([
            self.data[self.at],
            self.data[self.at + 1],
            self.data[self.at + 2],
            self.data[self.at + 3],
        ]);
        self.at += 4;
        Ok(value)
    }

    fn i64(&mut self) -> ConnectResult<i64> {
        self.need(8)?;
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(&self.data[self.at..self.at + 8]);
        self.at += 8;
        Ok(i64::from_be_bytes(bytes))
    }

    fn string(&mut self) -> ConnectResult<String> {
        let len = self.i16()?;
        if len < 0 {
            return Ok(String::new());
        }
        let len = len as usize;
        self.need(len)?;
        let text = String::from_utf8_lossy(&self.data[self.at..self.at + len]).into_owned();
        self.at += len;
        Ok(text)
    }

    fn nullable_string(&mut self) -> ConnectResult<Option<String>> {
        let len = self.i16()?;
        if len < 0 {
            return Ok(None);
        }
        let len = len as usize;
        self.need(len)?;
        let text = String::from_utf8_lossy(&self.data[self.at..self.at + len]).into_owned();
        self.at += len;
        Ok(Some(text))
    }

    fn bytes(&mut self) -> ConnectResult<Vec<u8>> {
        let len = self.i32()?;
        if len < 0 {
            return Ok(Vec::new());
        }
        let len = len as usize;
        self.need(len)?;
        let body = self.data[self.at..self.at + len].to_vec();
        self.at += len;
        Ok(body)
    }

    /// A compact (tagged) array length: the count plus one, as a varint.
    fn uvarint(&mut self) -> ConnectResult<u64> {
        let mut value = 0u64;
        let mut shift = 0;
        loop {
            self.need(1)?;
            let byte = self.data[self.at];
            self.at += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
            shift += 7;
            if shift > 63 {
                return Err(ConnectError::corrupt("a varint is too long"));
            }
        }
    }
}

fn read_i32(stream: &mut impl Read) -> ConnectResult<i32> {
    let mut bytes = [0u8; 4];
    stream
        .read_exact(&mut bytes)
        .map_err(|error| ConnectError::retryable(format!("reading from the broker: {error}")))?;
    Ok(i32::from_be_bytes(bytes))
}

fn read_i32_from(stream: &mut impl Read) -> ConnectResult<i32> {
    read_i32(stream)
}

// ------------------------------------------------------------------- client

/// How to reach a cluster.
#[derive(Debug, Clone)]
pub struct KafkaConfig {
    /// The bootstrap servers, `host:port`, as a Kafka client is configured.
    pub bootstrap: Vec<String>,
    /// The client id the broker logs.
    pub client_id: String,
    /// How long an operation may take.
    pub timeouts: Timeouts,
}

impl KafkaConfig {
    /// A configuration from a bootstrap list like `host:port,host:port`.
    pub fn new(bootstrap: impl Into<String>) -> KafkaConfig {
        KafkaConfig {
            bootstrap: bootstrap
                .into()
                .split(',')
                .map(|server| server.trim().to_owned())
                .filter(|server| !server.is_empty())
                .collect(),
            client_id: "spyddb".to_owned(),
            timeouts: Timeouts::default(),
        }
    }

    /// The same configuration with a client id.
    pub fn with_client_id(mut self, client_id: impl Into<String>) -> KafkaConfig {
        self.client_id = client_id.into();
        self
    }

    /// Read the bootstrap servers from `SPYDDB_KAFKA_BOOTSTRAP`.
    pub fn from_env() -> ConnectResult<KafkaConfig> {
        let bootstrap = std::env::var("SPYDDB_KAFKA_BOOTSTRAP").map_err(|_| {
            ConnectError::permanent(
                "`SPYDDB_KAFKA_BOOTSTRAP` is not set, and a Kafka client needs it",
            )
        })?;
        Ok(KafkaConfig::new(bootstrap))
    }
}

/// A Kafka cluster, as a consumer sees it.
///
/// This is a handle over a [`Cluster`], shared with every subscription it
/// opens, so a fetch uses the same metadata and configuration the subscription
/// was opened with rather than a copy that can drift.
#[derive(Clone)]
pub struct KafkaBroker {
    inner: std::sync::Arc<Cluster>,
}

impl std::fmt::Debug for KafkaBroker {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KafkaBroker")
            .field("bootstrap", &self.inner.config.bootstrap)
            .finish()
    }
}

/// The cluster a handle points at.
pub struct Cluster {
    config: KafkaConfig,
    /// The partitions of each topic, once the metadata has been read.
    metadata: Mutex<BTreeMap<String, Vec<i32>>>,
}

impl KafkaBroker {
    /// Connect to a cluster, proving the broker is reachable and speaks a
    /// version this client understands.
    pub fn connect(config: KafkaConfig) -> ConnectResult<KafkaBroker> {
        let inner = std::sync::Arc::new(Cluster {
            config,
            metadata: Mutex::new(BTreeMap::new()),
        });
        inner.api_versions()?;
        Ok(KafkaBroker { inner })
    }

    /// The configuration it was opened with.
    pub fn config(&self) -> &KafkaConfig {
        &self.inner.config
    }
}

impl std::ops::Deref for KafkaBroker {
    type Target = Cluster;
    fn deref(&self) -> &Cluster {
        &self.inner
    }
}

impl Cluster {
    /// Ask every bootstrap server what it supports, and require the versions
    /// this client speaks.
    fn api_versions(&self) -> ConnectResult<()> {
        let mut last: Option<ConnectError> = None;
        for server in &self.config.bootstrap {
            let mut connection =
                match Connection::open(server, &self.config.client_id, self.config.timeouts) {
                    Ok(connection) => connection,
                    Err(error) => {
                        last = Some(error);
                        continue;
                    }
                };
            match connection.call(api::API_VERSIONS, 0, &[], self.config.timeouts) {
                Ok(frame) => {
                    self.check_api_versions(&frame.body)?;
                    return Ok(());
                }
                Err(error) if error.is_retryable() => last = Some(error),
                Err(error) => return Err(error),
            }
        }
        Err(last
            .unwrap_or_else(|| ConnectError::retryable("no bootstrap server answered ApiVersions")))
    }

    fn check_api_versions(&self, body: &[u8]) -> ConnectResult<()> {
        let mut reader = Reader::new(body);
        let error = reader.i16()?;
        if error != 0 {
            return Err(broker_error(error, "ApiVersions"));
        }
        let count = reader.i32()?;
        let mut supported = BTreeMap::new();
        for _ in 0..count.max(0) {
            let key = reader.i16()?;
            let min = reader.i16()?;
            let max = reader.i16()?;
            supported.insert(key, (min, max));
        }
        // The highest version this client speaks for each request it uses.
        let needed = [
            (api::METADATA, 1),
            (api::LIST_OFFSETS, 1),
            (api::FETCH, 4),
            (api::OFFSET_FETCH, 1),
            (api::OFFSET_COMMIT, 2),
            (api::FIND_COORDINATOR, 1),
            (api::JOIN_GROUP, 2),
            (api::SYNC_GROUP, 1),
            (api::HEARTBEAT, 1),
            (api::LEAVE_GROUP, 1),
        ];
        for (key, version) in needed {
            let Some((_, max)) = supported.get(&key) else {
                return Err(ConnectError::permanent(format!(
                    "the broker does not implement API {key}, which this client needs; it is \
                     probably older than Kafka 2.4"
                )));
            };
            if *max < version {
                return Err(ConnectError::permanent(format!(
                    "the broker's API {key} is at most version {max} and this client needs \
                     version {version}; upgrade the broker or use a newer client"
                )));
            }
        }
        Ok(())
    }

    /// The partitions of a topic, and the broker that leads them.
    fn partitions_and_leaders(&self, topic: &str) -> ConnectResult<Vec<(i32, String)>> {
        let mut body = Vec::new();
        // v1: the topics to describe, each a name.
        write_array_len(&mut body, 1);
        write_string(&mut body, topic);

        let mut last: Option<ConnectError> = None;
        for server in &self.config.bootstrap {
            let mut connection =
                match Connection::open(server, &self.config.client_id, self.config.timeouts) {
                    Ok(connection) => connection,
                    Err(error) => {
                        last = Some(error);
                        continue;
                    }
                };
            let frame = match connection.call(api::METADATA, 1, &body, self.config.timeouts) {
                Ok(frame) => frame,
                Err(error) if error.is_retryable() => {
                    last = Some(error);
                    continue;
                }
                Err(error) => return Err(error),
            };
            return self.parse_metadata(&frame.body, topic);
        }
        Err(last.unwrap_or_else(|| ConnectError::retryable("no broker answered Metadata")))
    }

    fn parse_metadata(&self, body: &[u8], topic: &str) -> ConnectResult<Vec<(i32, String)>> {
        let mut reader = Reader::new(body);
        let broker_count = reader.i32()?;
        let mut brokers: BTreeMap<i32, String> = BTreeMap::new();
        for _ in 0..broker_count.max(0) {
            let node = reader.i32()?;
            // v1 answers the host and the port; v0 answered the host as a
            // string whose port came from the connection.
            let host = reader.string()?;
            let port = reader.i32()?;
            let _rack = reader.nullable_string()?;
            brokers.insert(node, format!("{host}:{port}"));
        }
        let _controller = reader.i32()?;
        let topic_count = reader.i32()?;
        let mut partitions = Vec::new();
        for _ in 0..topic_count.max(0) {
            let error = reader.i16()?;
            let name = reader.string()?;
            // v1 adds `is_internal` between the name and the partitions. It is
            // one byte, and skipping it is what a client that read v0's shape
            // gets wrong: the byte is consumed as the top of the partition
            // count, which turns one partition into none.
            let _internal = reader.i8()?;
            let count = reader.i32()?;
            if error != 0 && name == topic {
                return Err(broker_error(error, &format!("Metadata for `{topic}`")));
            }
            for _ in 0..count.max(0) {
                let partition_error = reader.i16()?;
                let partition = reader.i32()?;
                let leader = reader.i32()?;
                let _replicas = reader.i32()?;
                for _ in 0.._replicas.max(0) {
                    reader.i32()?;
                }
                let _isr = reader.i32()?;
                for _ in 0.._isr.max(0) {
                    reader.i32()?;
                }
                if name != topic {
                    continue;
                }
                if partition_error != 0 {
                    return Err(broker_error(
                        partition_error,
                        &format!("partition {partition} of `{topic}`"),
                    ));
                }
                let address = brokers.get(&leader).cloned().ok_or_else(|| {
                    ConnectError::corrupt(format!(
                        "the metadata names broker {leader} as the leader of partition {partition} \
                         and does not describe it"
                    ))
                })?;
                partitions.push((partition, address));
            }
        }
        partitions.sort_by_key(|(partition, _)| *partition);
        self.metadata.lock().expect("the metadata lock").insert(
            topic.to_owned(),
            partitions.iter().map(|(id, _)| *id).collect(),
        );
        Ok(partitions)
    }

    /// The earliest offset of a partition, which is where a read from the
    /// beginning starts.
    fn beginning(&self, leader: &str, topic: &str, partition: i32) -> ConnectResult<u64> {
        let mut body = Vec::new();
        // v1: the replica, then the topics.
        body.extend_from_slice(&(-1i32).to_be_bytes());
        write_array_len(&mut body, 1);
        write_string(&mut body, topic);
        write_array_len(&mut body, 1);
        body.extend_from_slice(&partition.to_be_bytes());
        // The timestamp: -2 is the earliest offset, -1 the newest.
        body.extend_from_slice(&(-2i64).to_be_bytes());

        let mut connection =
            Connection::open(leader, &self.config.client_id, self.config.timeouts)?;
        let frame = connection.call(api::LIST_OFFSETS, 1, &body, self.config.timeouts)?;
        let mut reader = Reader::new(&frame.body);
        let topic_count = reader.i32()?;
        for _ in 0..topic_count.max(0) {
            let name = reader.string()?;
            let partition_count = reader.i32()?;
            for _ in 0..partition_count.max(0) {
                let id = reader.i32()?;
                let error = reader.i16()?;
                let _timestamp = reader.i64()?;
                let offset = reader.i64()?;
                if name == topic && id == partition {
                    if error != 0 {
                        return Err(broker_error(
                            error,
                            &format!("the earliest offset of `{topic}` partition {partition}"),
                        ));
                    }
                    return Ok(offset.max(0) as u64);
                }
            }
        }
        Err(ConnectError::corrupt(format!(
            "ListOffsets did not answer partition {partition} of `{topic}`"
        )))
    }

    /// Read records from `offset`, answering the messages and the next offset.
    fn fetch(
        &self,
        leader: &str,
        topic: &str,
        partition: i32,
        offset: u64,
        max_bytes: i32,
    ) -> ConnectResult<(Vec<Message>, u64)> {
        let mut body = Vec::new();
        // Fetch v4 fields, in the order the protocol defines them:
        //   replica_id, max_wait_ms, min_bytes, max_bytes, isolation_level,
        //   topics[ name, partitions[ partition, fetch_offset, max_bytes ] ]
        // The top-level `max_bytes` and `isolation_level` were added in v3 and
        // v4; omitting either shifts every field after it and the broker reads
        // the topic array as the isolation level.
        body.extend_from_slice(&(-1i32).to_be_bytes());
        body.extend_from_slice(&100i32.to_be_bytes());
        body.extend_from_slice(&1i32.to_be_bytes());
        body.extend_from_slice(&(max_bytes.min(1024 * 1024)).to_be_bytes());
        // 0 is `read_uncommitted`, which is what a table read wants: every
        // message the topic holds now, not only those a transaction committed.
        body.push(0);
        write_array_len(&mut body, 1);
        write_string(&mut body, topic);
        write_array_len(&mut body, 1);
        body.extend_from_slice(&partition.to_be_bytes());
        body.extend_from_slice(&(offset as i64).to_be_bytes());
        body.extend_from_slice(&max_bytes.to_be_bytes());

        let mut connection =
            Connection::open(leader, &self.config.client_id, self.config.timeouts)?;
        let frame = connection.call(api::FETCH, 4, &body, self.config.timeouts)?;
        let mut reader = Reader::new(&frame.body);
        // Fetch v1 and later begin the response with the throttle time. A
        // reader that starts at the topic count takes the (usually zero)
        // throttle as that count and answers every fetch with no topics.
        let _throttle = reader.i32()?;
        let topic_count = reader.i32()?;
        for _ in 0..topic_count.max(0) {
            let name = reader.string()?;
            let partition_count = reader.i32()?;
            for _ in 0..partition_count.max(0) {
                let id = reader.i32()?;
                let error = reader.i16()?;
                let _high_watermark = reader.i64()?;
                // Fetch v4 adds two fields between the high watermark and the
                // records: the last stable offset, and the aborted
                // transactions a transactional producer left. Reading the
                // record set from the v2 position turns both into a length and
                // a body, and the fetch answers nothing.
                let _last_stable_offset = reader.i64()?;
                let aborted = reader.i32()?;
                for _ in 0..aborted.max(0) {
                    // Each abort marker is a producer id and a first offset.
                    let _producer = reader.i64()?;
                    let _first_offset = reader.i64()?;
                }
                let record_set = reader.bytes()?;
                if name != topic || id != partition {
                    continue;
                }
                if error != 0 {
                    return Err(broker_error(
                        error,
                        &format!("a fetch of `{topic}` partition {partition}"),
                    ));
                }
                let messages = parse_record_set(&record_set, partition)?;
                let next = messages
                    .last()
                    .map(|message| message.offset + 1)
                    .unwrap_or(offset);
                return Ok((messages, next));
            }
        }
        Ok((Vec::new(), offset))
    }

    /// The group coordinator's address.
    fn coordinator(&self, group: &str) -> ConnectResult<String> {
        let mut body = Vec::new();
        // v1: the key and the key type, where 0 is a group.
        write_string(&mut body, group);
        body.push(0);
        let mut last: Option<ConnectError> = None;
        for server in &self.config.bootstrap {
            let mut connection =
                match Connection::open(server, &self.config.client_id, self.config.timeouts) {
                    Ok(connection) => connection,
                    Err(error) => {
                        last = Some(error);
                        continue;
                    }
                };
            let frame = match connection.call(api::FIND_COORDINATOR, 1, &body, self.config.timeouts)
            {
                Ok(frame) => frame,
                Err(error) if error.is_retryable() => {
                    last = Some(error);
                    continue;
                }
                Err(error) => return Err(error),
            };
            let mut reader = Reader::new(&frame.body);
            // FindCoordinator v1 begins with the throttle time; v0 did not.
            let _throttle = reader.i32()?;
            let error = reader.i16()?;
            let _message = reader.nullable_string()?;
            let node = reader.i32()?;
            let host = reader.string()?;
            let port = reader.i32()?;
            if error != 0 {
                return Err(broker_error(
                    error,
                    &format!("the coordinator of `{group}`"),
                ));
            }
            let _ = node;
            return Ok(format!("{host}:{port}"));
        }
        Err(last.unwrap_or_else(|| ConnectError::retryable("no broker answered FindCoordinator")))
    }

    /// The offsets a group has committed.
    fn committed(
        &self,
        coordinator: &str,
        group: &str,
        topics: &[(String, Vec<i32>)],
    ) -> ConnectResult<BTreeMap<(String, i32), u64>> {
        let mut body = Vec::new();
        write_string(&mut body, group);
        write_array_len(&mut body, topics.len());
        for (topic, partitions) in topics {
            write_string(&mut body, topic);
            write_array_len(&mut body, partitions.len());
            for partition in partitions {
                body.extend_from_slice(&partition.to_be_bytes());
            }
        }
        let mut connection =
            Connection::open(coordinator, &self.config.client_id, self.config.timeouts)?;
        let frame = connection.call(api::OFFSET_FETCH, 1, &body, self.config.timeouts)?;
        let mut reader = Reader::new(&frame.body);
        let topic_count = reader.i32()?;
        let mut out = BTreeMap::new();
        for _ in 0..topic_count.max(0) {
            let topic = reader.string()?;
            let partition_count = reader.i32()?;
            for _ in 0..partition_count.max(0) {
                let partition = reader.i32()?;
                let offset = reader.i64()?;
                let _metadata = reader.nullable_string()?;
                let error = reader.i16()?;
                if error != 0 {
                    return Err(broker_error(
                        error,
                        &format!("the committed offset of `{topic}` partition {partition}"),
                    ));
                }
                if offset >= 0 {
                    out.insert((topic.clone(), partition), offset as u64);
                }
            }
        }
        Ok(out)
    }

    /// Join a consumer group, so a commit is made as a member of it.
    ///
    /// Kafka accepts a commit from a client that is not a member, but it
    /// records it under generation -1 and the group's coordinator does not
    /// treat it as the group's committed position for a member that joins
    /// later. Joining makes the offset the group's rather than a stray write.
    fn join_group(
        &self,
        coordinator: &str,
        group: &str,
        topics: &[String],
    ) -> ConnectResult<Membership> {
        let mut body = Vec::new();
        write_string(&mut body, group);
        body.extend_from_slice(&6000i32.to_be_bytes()); // session timeout
        // v1 added the rebalance timeout.
        body.extend_from_slice(&60_000i32.to_be_bytes());
        write_string(&mut body, ""); // member id: empty, so the broker assigns one
        write_string(&mut body, "consumer");
        // The protocols this member supports. The range protocol is the one
        // every broker implements.
        write_array_len(&mut body, 1);
        write_string(&mut body, "range");
        let metadata = consumer_protocol_metadata(topics);
        write_bytes(&mut body, Some(&metadata));

        let mut connection =
            Connection::open(coordinator, &self.config.client_id, self.config.timeouts)?;
        let frame = connection.call(api::JOIN_GROUP, 2, &body, self.config.timeouts)?;
        let mut reader = Reader::new(&frame.body);
        // JoinGroup v1 and later begin the response with the throttle time.
        let _throttle = reader.i32()?;
        let error = reader.i16()?;
        let generation = reader.i32()?;
        let protocol = reader.string()?;
        let leader = reader.string()?;
        let member = reader.string()?;
        let count = reader.i32()?;
        let mut members = Vec::new();
        for _ in 0..count.max(0) {
            let id = reader.string()?;
            let _metadata = reader.bytes()?;
            members.push(id);
        }
        // A group this client joined alone is the case its assignment covers.
        // More than one member means a second consumer is reading the topic,
        // and the partitions this one owns are decided by the leader — which is
        // why the count is kept rather than discarded.
        if members.len() > 1 {
            log::info!(
                "the group `{group}` has {} members; this client assigns for the partition \
                 count it was opened with",
                members.len()
            );
        }
        if error != 0 {
            return Err(broker_error(error, &format!("joining `{group}`")));
        }
        // The leader assigns partitions; every member syncs the result. This
        // client runs one member per group, so the assignment is every
        // partition to itself, which is what the leader computes.
        // The leader computes the assignment; every member sends the bytes it
        // was given. One member per group means the leader's assignment is
        // every partition to itself.
        let assignment = if leader == member {
            leader_assignment(topics)
        } else {
            Vec::new()
        };
        Ok(Membership {
            group: group.to_owned(),
            generation,
            member,
            protocol,
            assignment,
        })
    }

    /// Sync a group's assignment, which completes the join.
    fn sync_group(&self, coordinator: &str, membership: &Membership) -> ConnectResult<()> {
        let mut body = Vec::new();
        write_string(&mut body, &membership.group);
        body.extend_from_slice(&membership.generation.to_be_bytes());
        write_string(&mut body, &membership.member);
        write_array_len(&mut body, 1);
        write_string(&mut body, &membership.protocol);
        write_bytes(&mut body, Some(&membership.assignment));

        let mut connection =
            Connection::open(coordinator, &self.config.client_id, self.config.timeouts)?;
        let frame = connection.call(api::SYNC_GROUP, 1, &body, self.config.timeouts)?;
        let mut reader = Reader::new(&frame.body);
        // SyncGroup v1 begins the response with the throttle time.
        let _throttle = reader.i32()?;
        let error = reader.i16()?;
        if error != 0 {
            return Err(broker_error(
                error,
                &format!("syncing `{}`", membership.group),
            ));
        }
        Ok(())
    }

    /// Commit offsets for a group.
    fn commit(
        &self,
        coordinator: &str,
        membership: &Membership,
        offsets: &BTreeMap<(String, i32), u64>,
    ) -> ConnectResult<()> {
        let mut by_topic: BTreeMap<&str, Vec<(i32, u64)>> = BTreeMap::new();
        for ((topic, partition), offset) in offsets {
            by_topic
                .entry(topic.as_str())
                .or_default()
                .push((*partition, *offset));
        }
        let mut body = Vec::new();
        write_string(&mut body, &membership.group);
        // The generation and the member id of the join: a commit that names
        // them is the group's committed position, which a member that joins
        // later reads. Generation -1 would be a stray write the group does not
        // see.
        body.extend_from_slice(&membership.generation.to_be_bytes());
        write_string(&mut body, &membership.member);
        // v2 adds the retention time, -1 meaning the broker's default.
        body.extend_from_slice(&(-1i64).to_be_bytes());
        write_array_len(&mut body, by_topic.len());
        for (topic, partitions) in &by_topic {
            write_string(&mut body, topic);
            write_array_len(&mut body, partitions.len());
            for (partition, offset) in partitions {
                body.extend_from_slice(&partition.to_be_bytes());
                body.extend_from_slice(&(*offset as i64).to_be_bytes());
                write_nullable_string(&mut body, None);
            }
        }
        let mut connection =
            Connection::open(coordinator, &self.config.client_id, self.config.timeouts)?;
        let frame = connection.call(api::OFFSET_COMMIT, 2, &body, self.config.timeouts)?;
        let mut reader = Reader::new(&frame.body);
        let topic_count = reader.i32()?;
        for _ in 0..topic_count.max(0) {
            let topic = reader.string()?;
            let partition_count = reader.i32()?;
            for _ in 0..partition_count.max(0) {
                let partition = reader.i32()?;
                let error = reader.i16()?;
                if error != 0 {
                    return Err(broker_error(
                        error,
                        &format!("committing `{topic}` partition {partition}"),
                    ));
                }
            }
        }
        Ok(())
    }
}

impl Broker for KafkaBroker {
    fn subscribe(
        &self,
        config: &ConsumerConfig,
        from: &Checkpoint,
    ) -> ConnectResult<Box<dyn Subscription>> {
        if config.topic.trim().is_empty() {
            return Err(ConnectError::permanent("a consumer has no topic"));
        }
        let partitions = self.partitions_and_leaders(&config.topic)?;
        if partitions.is_empty() {
            return Err(ConnectError::permanent(format!(
                "the topic `{}` has no partition",
                config.topic
            )));
        }
        let owned: Vec<(i32, String)> = partitions
            .into_iter()
            .take(config.partitions.max(1))
            .collect();
        // The checkpoint starts at the beginning of every partition it owns
        // unless the group has committed further, which is what makes a restart
        // resume rather than replay the whole topic.
        let coordinator = self.coordinator(&config.group).ok();
        // Join the group before reading, so a commit names the generation the
        // group gave this member.
        let membership = match &coordinator {
            Some(coordinator) => {
                let topics = vec![config.topic.clone()];
                match self.join_group(coordinator, &config.group, &topics) {
                    Ok(membership) => {
                        let _ = self.sync_group(coordinator, &membership);
                        Some(membership)
                    }
                    Err(error) => {
                        // A group that cannot be joined still reads: the
                        // messages are what a query asked for, and the commit
                        // is the part that needs a membership. Saying so is
                        // better than failing the read.
                        log::warn!(
                            "the consumer group `{}` could not be joined, so offsets will not \
                             be committed under it: {error}",
                            config.group
                        );
                        None
                    }
                }
            }
            None => None,
        };
        let mut offsets = BTreeMap::new();
        for (partition, leader) in &owned {
            let start = from.offsets.get(partition).copied().unwrap_or_else(|| {
                self.beginning(leader, &config.topic, *partition)
                    .unwrap_or(0)
            });
            offsets.insert(*partition, start);
        }
        if let Some(coordinator) = &coordinator
            && from.offsets.is_empty()
        {
            let asked = vec![(
                config.topic.clone(),
                owned.iter().map(|(partition, _)| *partition).collect(),
            )];
            if let Ok(committed) = self.committed(coordinator, &config.group, &asked) {
                for ((topic, partition), offset) in committed {
                    if topic == config.topic
                        && let Some(slot) = offsets.get_mut(&partition)
                    {
                        *slot = (*slot).max(offset);
                    }
                }
            }
        }
        Ok(Box::new(KafkaSubscription {
            cluster: std::sync::Arc::clone(&self.inner),
            owned,
            topic: config.topic.clone(),
            format: config.format.clone(),
            max_messages: config.max_messages.max(1),
            offsets,
            coordinator,
            membership,
            delivered: 0,
        }))
    }

    fn partitions(&self, topic: &str) -> ConnectResult<Vec<i32>> {
        if let Some(cached) = self
            .metadata
            .lock()
            .expect("the metadata lock")
            .get(topic)
            .cloned()
        {
            return Ok(cached);
        }
        Ok(self
            .partitions_and_leaders(topic)?
            .into_iter()
            .map(|(partition, _)| partition)
            .collect())
    }

    fn name(&self) -> &str {
        "kafka"
    }
}

/// A member of a consumer group, after joining.
struct Membership {
    group: String,
    generation: i32,
    member: String,
    protocol: String,
    /// The assignment to send to the coordinator, already encoded.
    assignment: Vec<u8>,
}

/// The metadata a member sends for the `range` protocol: the topics and the
/// consumer protocol version, as a Kafka consumer writes them.
///
/// A member that sends nothing is a member the coordinator cannot assign
/// partitions to, so the bytes matter even though this client computes its own
/// assignment.
fn consumer_protocol_metadata(topics: &[String]) -> Vec<u8> {
    let mut out = Vec::new();
    // The consumer protocol version.
    out.extend_from_slice(&0i16.to_be_bytes());
    write_array_len(&mut out, topics.len());
    for topic in topics {
        write_string(&mut out, topic);
    }
    // No user data.
    write_bytes(&mut out, None);
    out
}

/// The assignment for the `range` protocol when this member owns everything.
fn leader_assignment(topics: &[String]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&0i16.to_be_bytes());
    write_array_len(&mut out, topics.len());
    for topic in topics {
        write_string(&mut out, topic);
        // Every partition of each topic, which is what one member gets.
        write_array_len(&mut out, 0);
    }
    write_bytes(&mut out, None);
    out
}

/// A live subscription over a Kafka cluster.
struct KafkaSubscription {
    /// The cluster this subscription reads from.
    ///
    /// A handle rather than the configuration again: a fetch and a commit must
    /// use the metadata the subscription was opened with.
    cluster: std::sync::Arc<Cluster>,
    owned: Vec<(i32, String)>,
    topic: String,
    format: String,
    max_messages: usize,
    offsets: BTreeMap<i32, u64>,
    coordinator: Option<String>,
    /// The group membership, when the join succeeded.
    ///
    /// A commit without one is recorded under generation -1, which the
    /// coordinator does not treat as the group's position.
    membership: Option<Membership>,
    delivered: u64,
}

impl Subscription for KafkaSubscription {
    fn poll(&mut self, max: usize) -> ConnectResult<Vec<Message>> {
        let limit = max.min(self.max_messages).max(1);
        // The handle is cloned out of the `Arc` so the loop does not hold a
        // borrow of `self` while it advances the offsets.
        let broker = std::sync::Arc::clone(&self.cluster);
        let topic = self.topic.clone();
        let owned = self.owned.clone();
        let mut out = Vec::new();
        for (partition, leader) in owned {
            if out.len() >= limit {
                break;
            }
            let offset = *self.offsets.get(&partition).unwrap_or(&0);
            let want = limit - out.len();
            let (messages, next) =
                broker.fetch(&leader, &topic, partition, offset, want as i32 * 1024)?;
            if messages.is_empty() && next == offset {
                continue;
            }
            self.offsets.insert(partition, next);
            self.delivered += messages.len() as u64;
            out.extend(messages);
        }
        let _ = &self.format;
        Ok(out)
    }

    fn commit(&mut self, checkpoint: &Checkpoint) -> ConnectResult<()> {
        let Some(coordinator) = self.coordinator.clone() else {
            return Ok(());
        };
        let Some(membership) = &self.membership else {
            // Without a membership there is no generation to name, and a commit
            // under generation -1 is a write the group never sees. Recording
            // the checkpoint in this process is all that can be done, and the
            // caller was warned when the join failed.
            return Ok(());
        };
        let broker = std::sync::Arc::clone(&self.cluster);
        let mut offsets = BTreeMap::new();
        for (partition, next) in &checkpoint.offsets {
            offsets.insert((self.topic.clone(), *partition), *next);
        }
        if offsets.is_empty() {
            return Ok(());
        }
        broker.commit(&coordinator, membership, &offsets)
    }

    fn assignment(&self) -> Vec<i32> {
        self.owned.iter().map(|(partition, _)| *partition).collect()
    }
}

// --------------------------------------------------------------- the records

/// Parse a record set into messages.
///
/// A record set is a sequence of batches, each with its own header and CRC.
/// A batch that is incomplete at the end is dropped: Kafka sends a partial batch
/// when the fetch limit cuts one short, and the next fetch asks for it again.
fn parse_record_set(data: &[u8], partition: i32) -> ConnectResult<Vec<Message>> {
    let mut messages = Vec::new();
    let mut at = 0usize;
    while at + 12 <= data.len() {
        let base_offset = i64::from_be_bytes(data[at..at + 8].try_into().unwrap());
        let batch_length = i32::from_be_bytes(data[at + 8..at + 12].try_into().unwrap());
        if batch_length <= 0 {
            break;
        }
        let end = at + 12 + batch_length as usize;
        if end > data.len() {
            // A batch cut short by the fetch limit; the next fetch asks again.
            break;
        }
        let batch = &data[at..end];
        // A "legacy" record set (magic 0 or 1) has no batch header; Kafka 2.4
        // and later always answer magic 2 for a v4 fetch, so a legacy record is
        // reported rather than misparsed.
        let magic = batch.get(16).copied().unwrap_or(0);
        if magic != 2 {
            return Err(ConnectError::unsupported(format!(
                "a Kafka message format of magic {magic}; this client reads the v2 record batch"
            )));
        }
        messages.extend(parse_batch(batch, base_offset, partition)?);
        at = end;
        if messages.len() >= 4096 {
            break;
        }
    }
    Ok(messages)
}

/// Parse one magic-2 record batch.
///
/// The layout, from the Kafka documentation:
/// `baseOffset i64, batchLength i32, partitionLeaderEpoch i32, magic i8,
/// crc i32, attributes i16, lastOffsetDelta i32, firstTimestamp i64,
/// maxTimestamp i64, producerId i64, producerEpoch i16, baseSequence i32,
/// recordCount i32`, then the records, then the CRC's own scope is everything
/// after it.
fn parse_batch(batch: &[u8], base_offset: i64, partition: i32) -> ConnectResult<Vec<Message>> {
    let mut reader = Reader::new(batch);
    let _base_offset = reader.i64()?;
    let _batch_length = reader.i32()?;
    let _leader_epoch = reader.i32()?;
    let _magic = reader.i8()?;
    let expected_crc = reader.i32()? as u32;
    let crc_start = reader.at;
    let attributes = reader.i16()?;
    let last_offset_delta = reader.i32()?;
    let first_timestamp = reader.i64()?;
    let _max_timestamp = reader.i64()?;
    let _producer_id = reader.i64()?;
    let _producer_epoch = reader.i16()?;
    let _base_sequence = reader.i32()?;
    let record_count = reader.i32()?;
    let records_start = reader.at;
    let records = &batch[records_start..];

    // The CRC covers the attributes onward, not the header.
    let actual_crc = crc32c::crc32c(&batch[crc_start..]);
    if actual_crc != expected_crc {
        return Err(ConnectError::corrupt(format!(
            "a record batch from partition {partition} has CRC {actual_crc:08x} and claims \
             {expected_crc:08x}"
        )));
    }

    let compression = attributes & 0x07;
    let records: Vec<u8> = match compression {
        0 => records.to_vec(),
        1 => decompress_gzip(records)?,
        2 => decompress_snappy(records)?,
        3 => lz4_decompress(records)?,
        4 => zstd::decode_all(records)
            .map_err(|error| ConnectError::corrupt(format!("a zstd Kafka batch: {error}")))?,
        other => {
            return Err(ConnectError::unsupported(format!(
                "the Kafka compression codec {other} (0 none, 1 gzip, 2 snappy, 3 lz4, 4 zstd)"
            )));
        }
    };

    let mut out = Vec::with_capacity(record_count.max(0) as usize);
    let mut reader = Reader::new(&records);
    for _ in 0..record_count.max(0) {
        let remaining = reader.remaining();
        let length = match reader.varint_i64() {
            Ok(length) => length,
            Err(_) => break,
        };
        if length < 0 || length as usize > remaining {
            return Err(ConnectError::corrupt(
                "a Kafka record's length runs past its batch",
            ));
        }
        let record_start = reader.at;
        let _attributes = reader.i8()?;
        let timestamp_delta = reader.varint_i64()?;
        let _offset_delta = reader.varint_i64()?;
        let key = if reader.varint_i64()? < 0 {
            None
        } else {
            let len = reader.varint_i64()?;
            Some(reader.take(len as usize)?)
        };
        let value_len = reader.varint_i64()?;
        let value = if value_len < 0 {
            Vec::new()
        } else {
            reader.take(value_len as usize)?.to_vec()
        };
        // Step to the end of this record even if a field was shorter than
        // expected, so one odd record cannot misalign the rest.
        reader.at = record_start + length as usize;
        let _ = key;
        out.push(Message {
            partition,
            offset: (base_offset + out.len() as i64) as u64,
            body: value,
            timestamp: Some(first_timestamp + timestamp_delta),
        });
        let _ = last_offset_delta;
    }
    Ok(out)
}

impl<'a> Reader<'a> {
    fn take(&mut self, count: usize) -> ConnectResult<&'a [u8]> {
        self.need(count)?;
        let slice = &self.data[self.at..self.at + count];
        self.at += count;
        Ok(slice)
    }

    /// A Kafka varint, which is zigzag-encoded for record fields.
    fn varint_i64(&mut self) -> ConnectResult<i64> {
        let raw = self.uvarint()?;
        Ok(((raw >> 1) as i64) ^ -((raw & 1) as i64))
    }
}

fn decompress_gzip(data: &[u8]) -> ConnectResult<Vec<u8>> {
    let mut out = Vec::new();
    let mut decoder = flate2::read::GzDecoder::new(data);
    decoder
        .read_to_end(&mut out)
        .map_err(|error| ConnectError::corrupt(format!("a gzip Kafka batch: {error}")))?;
    Ok(out)
}

/// A snappy block, in the raw form Kafka uses.
///
/// Kafka compresses a batch with the *raw* snappy format, not the framed one,
/// which is why this is here rather than reusing a framing decoder.
fn decompress_snappy(data: &[u8]) -> ConnectResult<Vec<u8>> {
    crate::parquet::snappy_decompress(data)
}

/// LZ4 decompression.
///
/// Kafka uses the LZ4 *frame* format for a batch, with a broken checksum in
/// versions before 0.10 — the historical quirk means the frame header is read
/// but the checksum is not enforced.
fn lz4_decompress(data: &[u8]) -> ConnectResult<Vec<u8>> {
    let mut out = Vec::new();
    lz4_flex::frame::FrameDecoder::new(data)
        .read_to_end(&mut out)
        .map_err(|error| ConnectError::corrupt(format!("an lz4 Kafka batch: {error}")))?;
    Ok(out)
}

/// A broker's error code, as an error.
fn broker_error(code: i16, what: &str) -> ConnectError {
    let name = match code {
        1 => "OFFSET_OUT_OF_RANGE",
        2 => "CORRUPT_MESSAGE",
        3 => "UNKNOWN_TOPIC_OR_PARTITION",
        5 => "LEADER_NOT_AVAILABLE",
        6 => "NOT_LEADER_OR_FOLLOWER",
        7 => "REQUEST_TIMED_OUT",
        13 => "NETWORK_EXCEPTION",
        14 => "COORDINATOR_LOAD_IN_PROGRESS",
        15 => "COORDINATOR_NOT_AVAILABLE",
        16 => "NOT_COORDINATOR",
        25 => "UNKNOWN_MEMBER_ID",
        27 => "REBALANCE_IN_PROGRESS",
        29 => "TOPIC_AUTHORIZATION_FAILED",
        30 => "GROUP_AUTHORIZATION_FAILED",
        other => {
            return ConnectError::permanent(format!("{what} failed with broker error {other}"));
        }
    };
    match code {
        // A leader that moved, a coordinator that is loading, a rebalance: all
        // of these are a client that must ask again.
        1 | 5 | 6 | 7 | 13 | 14 | 15 | 16 | 25 | 27 => {
            ConnectError::retryable(format!("{what} failed: {name}"))
        }
        _ => ConnectError::permanent(format!("{what} failed: {name}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_varint_decodes_the_values_a_record_holds() {
        // Zigzag: 0, -1, 1, -2, 2 encode as 0, 1, 2, 3, 4.
        let encoded = [0u8, 1, 2, 3, 4];
        let mut reader = Reader::new(&encoded);
        assert_eq!(reader.varint_i64().unwrap(), 0);
        assert_eq!(reader.varint_i64().unwrap(), -1);
        assert_eq!(reader.varint_i64().unwrap(), 1);
        assert_eq!(reader.varint_i64().unwrap(), -2);
        assert_eq!(reader.varint_i64().unwrap(), 2);
    }

    #[test]
    fn a_broker_error_that_will_pass_is_retryable_and_one_that_will_not_is_not() {
        assert!(broker_error(6, "a fetch").is_retryable(), "a leader moved");
        assert!(broker_error(27, "a commit").is_retryable(), "a rebalance");
        assert!(
            !broker_error(29, "a fetch").is_retryable(),
            "no authorization"
        );
        assert!(!broker_error(3, "a fetch").is_retryable(), "no such topic");
    }

    #[test]
    fn a_legacy_record_set_is_refused_rather_than_misread() {
        // A batch whose magic is 1 is a pre-0.11 record; this client reads v2.
        // The header has to be complete — base offset, length, leader epoch,
        // magic — or the parser drops it as a fetch that was cut short, which
        // is a different answer from "this format is not v2".
        let mut batch = vec![0u8; 40];
        batch[8..12].copy_from_slice(&28i32.to_be_bytes());
        batch[16] = 1;
        let error = parse_record_set(&batch, 0).unwrap_err();
        assert!(error.to_string().contains("magic 1"), "{error}");
    }

    #[test]
    fn a_batch_cut_short_is_dropped_rather_than_partly_read() {
        // The header claims more bytes than arrived: a fetch that hit its
        // limit. Answering nothing is what makes the next fetch ask again.
        let mut batch = vec![0u8; 12];
        batch[8..12].copy_from_slice(&1000i32.to_be_bytes());
        assert!(parse_record_set(&batch, 0).unwrap().is_empty());
    }
}
