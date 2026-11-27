//! Server-sent event streams that do not occupy HTTP workers.
//!
//! A request for a stream is authorised like any other request. Its response
//! headers are written by the connection thread, which then hands the socket
//! to this hub and exits, freeing the worker and its connection slot. One hub
//! thread serves every open stream:
//!
//! * once per tick it asks each source for the frame that brings a subscriber
//!   from its last revision to the current one, builds that frame **once**,
//!   and writes the same bytes to every subscriber at that revision, so cost
//!   grows with the number of clusters that changed, not with events times
//!   viewers;
//! * a new subscriber first receives a full snapshot;
//! * a subscriber whose socket does not accept a write within the socket's
//!   short write timeout is dropped rather than queued for, so one slow
//!   browser cannot hold up the others or grow memory;
//! * a comment line every 15 seconds keeps idle proxies and NATs open.

use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

/// Which stream a subscriber follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum StreamKind {
    /// This server's own health and load, read by a fleet hub.
    Telemetry,
    /// The fleet as a hub sees it, read by the Studio.
    Fleet,
}

/// Something that publishes revisions of a state.
pub(crate) trait FrameSource: Send + Sync {
    /// The current revision. Must not decrease.
    fn revision(&self) -> u64;
    /// The frame for a new subscriber: the whole state.
    fn snapshot(&self) -> Vec<u8>;
    /// The frame that brings a subscriber from `since` to now, or `None`
    /// when nothing it needs changed.
    fn delta(&self, since: u64) -> Option<Vec<u8>>;
}

const TICK: Duration = Duration::from_millis(500);
const KEEPALIVE: Duration = Duration::from_secs(15);
/// Maximum concurrent writers fanning out frames during one tick so a slow
/// viewer cannot stall healthy viewers behind it.
const MAX_WRITE_WORKERS: usize = 4;

struct Subscriber {
    writer: Box<dyn Write + Send>,
    /// `None` until the snapshot is sent.
    revision: Option<u64>,
    last_write: Instant,
}

#[derive(Default)]
struct HubState {
    subscribers: HashMap<StreamKind, Vec<Subscriber>>,
    /// Subscribers currently detached by `tick()` while writing.
    in_flight: usize,
    /// Slots reserved by HTTP handlers whose stream headers are being written.
    reserved: usize,
}

impl HubState {
    fn total_len(&self) -> usize {
        self.in_flight
            .saturating_add(self.reserved)
            .saturating_add(self.subscribers.values().map(Vec::len).sum::<usize>())
    }
}

/// An atomic slot reservation in [`StreamHub`]. Releases its slot on drop
/// unless handed to [`StreamHub::adopt_reserved`].
pub(crate) struct StreamPermit {
    hub: Arc<StreamHub>,
    active: bool,
}

impl std::fmt::Debug for StreamPermit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StreamPermit")
            .field("active", &self.active)
            .finish()
    }
}

impl Drop for StreamPermit {
    fn drop(&mut self) {
        if self.active {
            let mut state = self.hub.state.lock();
            state.reserved = state.reserved.saturating_sub(1);
        }
    }
}

pub(crate) struct StreamHub {
    sources: Mutex<HashMap<StreamKind, Arc<dyn FrameSource>>>,
    state: Mutex<HubState>,
    /// Most open streams of all kinds together.
    limit: usize,
}

impl StreamHub {
    pub(crate) fn new(limit: usize) -> Arc<StreamHub> {
        Arc::new(StreamHub {
            sources: Mutex::new(HashMap::new()),
            state: Mutex::new(HubState::default()),
            limit: limit.max(1),
        })
    }

    pub(crate) fn register(&self, kind: StreamKind, source: Arc<dyn FrameSource>) {
        self.sources.lock().insert(kind, source);
    }

    /// Atomically reserve a stream slot before writing SSE response headers.
    /// Counts queued subscribers, in-flight writers, and pending reservations
    /// together so concurrent opens can never exceed `self.limit`.
    pub(crate) fn try_reserve(self: &Arc<Self>) -> Option<StreamPermit> {
        let mut state = self.state.lock();
        if state.total_len() >= self.limit {
            return None;
        }
        state.reserved += 1;
        Some(StreamPermit {
            hub: Arc::clone(self),
            active: true,
        })
    }

    #[cfg(test)]
    fn subscriber_count(&self) -> usize {
        self.state.lock().total_len()
    }

    /// Take over a socket whose slot was reserved with [`Self::try_reserve`].
    pub(crate) fn adopt_reserved(
        &self,
        kind: StreamKind,
        writer: Box<dyn Write + Send>,
        mut permit: StreamPermit,
    ) {
        let mut state = self.state.lock();
        debug_assert!(permit.active);
        permit.active = false;
        state.reserved = state.reserved.saturating_sub(1);
        state.subscribers.entry(kind).or_default().push(Subscriber {
            writer,
            revision: None,
            last_write: Instant::now(),
        });
    }

    /// Take over a socket directly (used in tests); returns `false` if full.
    #[cfg(test)]
    pub(crate) fn adopt(&self, kind: StreamKind, writer: Box<dyn Write + Send>) -> bool {
        let mut state = self.state.lock();
        if state.total_len() >= self.limit {
            return false; // dropping the writer closes the connection
        }
        state.subscribers.entry(kind).or_default().push(Subscriber {
            writer,
            revision: None,
            last_write: Instant::now(),
        });
        true
    }

    /// Serve every stream until `stop` is set.
    pub(crate) fn run(self: Arc<Self>, stop: Arc<AtomicBool>) {
        while !stop.load(Ordering::Acquire) {
            let started = Instant::now();
            self.tick();
            if let Some(rest) = TICK.checked_sub(started.elapsed()) {
                std::thread::sleep(rest);
            }
        }
        self.state.lock().subscribers.clear();
    }

    pub(crate) fn tick(&self) {
        let sources: Vec<(StreamKind, Arc<dyn FrameSource>)> = self
            .sources
            .lock()
            .iter()
            .map(|(kind, source)| (*kind, Arc::clone(source)))
            .collect();
        for (kind, source) in sources {
            // Detach the subscribers while writing, keeping them accounted for
            // in `in_flight` so `try_reserve`/`adopt` can never exceed `limit`.
            let (mut current, detached) = {
                let mut state = self.state.lock();
                match state.subscribers.get_mut(&kind) {
                    Some(list) if !list.is_empty() => {
                        let taken = std::mem::take(list);
                        let count = taken.len();
                        state.in_flight += count;
                        (taken, count)
                    }
                    _ => continue,
                }
            };
            let revision = source.revision();
            let mut frames: HashMap<Option<u64>, Option<Arc<Vec<u8>>>> = HashMap::new();
            for subscriber in &current {
                frames.entry(subscriber.revision).or_insert_with(|| {
                    match subscriber.revision {
                        None => Some(Arc::new(source.snapshot())),
                        Some(since) if since < revision => source.delta(since).map(Arc::new),
                        Some(_) => None,
                    }
                });
            }
            let now = Instant::now();
            let write_one = |subscriber: &mut Subscriber| -> bool {
                let frame = frames.get(&subscriber.revision).and_then(Option::as_ref);
                let bytes: Option<&[u8]> = match frame {
                    Some(frame) => Some(frame.as_slice()),
                    None if now.duration_since(subscriber.last_write) >= KEEPALIVE => {
                        Some(b": keep-alive\n\n")
                    }
                    None => None,
                };
                if let Some(bytes) = bytes {
                    if subscriber
                        .writer
                        .write_all(bytes)
                        .and_then(|()| subscriber.writer.flush())
                        .is_err()
                    {
                        return false;
                    }
                    subscriber.last_write = now;
                }
                subscriber.revision = Some(revision);
                true
            };
            if current.len() < MAX_WRITE_WORKERS {
                current.retain_mut(write_one);
            } else {
                let chunk_size = current.len().div_ceil(MAX_WRITE_WORKERS);
                let mut shards: Vec<Vec<Subscriber>> = Vec::with_capacity(MAX_WRITE_WORKERS);
                while !current.is_empty() {
                    let take = chunk_size.min(current.len());
                    shards.push(current.drain(..take).collect());
                }
                std::thread::scope(|scope| {
                    for shard in &mut shards {
                        scope.spawn(|| {
                            shard.retain_mut(write_one);
                        });
                    }
                });
                for mut shard in shards {
                    current.append(&mut shard);
                }
            }
            let mut state = self.state.lock();
            state.in_flight = state.in_flight.saturating_sub(detached);
            let list = state.subscribers.entry(kind).or_default();
            // Keep anyone adopted while we were writing.
            current.append(list);
            *list = current;
        }
    }
}

/// Encode one server-sent event. `data` must be a single line (JSON is).
pub(crate) fn event(name: &str, data: &[u8], id: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len() + name.len() + 32);
    out.extend_from_slice(b"id: ");
    out.extend_from_slice(id.to_string().as_bytes());
    out.extend_from_slice(b"\nevent: ");
    out.extend_from_slice(name.as_bytes());
    out.extend_from_slice(b"\ndata: ");
    out.extend_from_slice(data);
    out.extend_from_slice(b"\n\n");
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU64;

    struct Counter(AtomicU64);
    impl FrameSource for Counter {
        fn revision(&self) -> u64 {
            self.0.load(Ordering::Acquire)
        }
        fn snapshot(&self) -> Vec<u8> {
            event("snapshot", b"{}", self.revision())
        }
        fn delta(&self, since: u64) -> Option<Vec<u8>> {
            Some(event(
                "delta",
                since.to_string().as_bytes(),
                self.revision(),
            ))
        }
    }

    #[derive(Clone, Default)]
    struct Sink(Arc<Mutex<Vec<u8>>>);
    impl Write for Sink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    struct Broken;
    impl Write for Broken {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::TimedOut.into())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn snapshot_first_then_shared_deltas_and_slow_subscribers_are_dropped() {
        let hub = StreamHub::new(3);
        let source = Arc::new(Counter(AtomicU64::new(1)));
        hub.register(StreamKind::Fleet, source.clone());
        let a = Sink::default();
        hub.adopt(StreamKind::Fleet, Box::new(a.clone()));
        hub.adopt(StreamKind::Fleet, Box::new(Broken));
        hub.tick();
        assert!(String::from_utf8_lossy(&a.0.lock()).contains("event: snapshot"));
        assert_eq!(
            hub.subscriber_count(),
            1,
            "the failing subscriber is dropped"
        );
        hub.tick();
        assert!(!String::from_utf8_lossy(&a.0.lock()).contains("event: delta"));
        source.0.store(2, Ordering::Release);
        hub.tick();
        assert!(String::from_utf8_lossy(&a.0.lock()).contains("event: delta"));

        // The cap holds.
        assert!(hub.adopt(StreamKind::Fleet, Box::new(Sink::default())));
        assert!(hub.adopt(StreamKind::Fleet, Box::new(Sink::default())));
        assert!(!hub.adopt(StreamKind::Fleet, Box::new(Sink::default())));
        assert_eq!(hub.subscriber_count(), 3);
    }

    #[test]
    fn subscriber_limit_holds_during_in_flight_tick_and_reservations() {
        use std::sync::Barrier;

        struct BlockingWriter {
            entered: Arc<Barrier>,
            release: Arc<Barrier>,
        }
        impl Write for BlockingWriter {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.entered.wait();
                self.release.wait();
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let hub = StreamHub::new(2);
        let source = Arc::new(Counter(AtomicU64::new(1)));
        hub.register(StreamKind::Fleet, source);
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        assert!(hub.adopt(
            StreamKind::Fleet,
            Box::new(BlockingWriter {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
            }),
        ));
        let permit = hub.try_reserve().expect("second slot reserved");
        // Capacity is now 2/2 (1 subscriber + 1 reserved): further reserves fail.
        assert!(hub.try_reserve().is_none());

        let tick_hub = Arc::clone(&hub);
        let tick_thread = std::thread::spawn(move || tick_hub.tick());
        entered.wait();
        // While tick() has detached the subscriber, in_flight + reserved == 2.
        assert!(
            hub.try_reserve().is_none(),
            "in-flight subscriber must still count against limit"
        );
        // Dropping the unused permit frees 1 slot.
        drop(permit);
        let second_permit = hub.try_reserve().expect("dropped permit freed a slot");
        assert!(hub.try_reserve().is_none());
        hub.adopt_reserved(StreamKind::Fleet, Box::new(Sink::default()), second_permit);
        assert!(hub.try_reserve().is_none());

        release.wait();
        tick_thread.join().unwrap();
        assert_eq!(hub.subscriber_count(), 2);
    }
}
