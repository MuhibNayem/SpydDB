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

struct Subscriber {
    writer: Box<dyn Write + Send>,
    /// `None` until the snapshot is sent.
    revision: Option<u64>,
    last_write: Instant,
}

pub(crate) struct StreamHub {
    sources: Mutex<HashMap<StreamKind, Arc<dyn FrameSource>>>,
    subscribers: Mutex<HashMap<StreamKind, Vec<Subscriber>>>,
    /// Most open streams of all kinds together.
    limit: usize,
}

impl StreamHub {
    pub(crate) fn new(limit: usize) -> Arc<StreamHub> {
        Arc::new(StreamHub {
            sources: Mutex::new(HashMap::new()),
            subscribers: Mutex::new(HashMap::new()),
            limit: limit.max(1),
        })
    }

    pub(crate) fn register(&self, kind: StreamKind, source: Arc<dyn FrameSource>) {
        self.sources.lock().insert(kind, source);
    }

    /// Whether another stream may open.
    pub(crate) fn has_room(&self) -> bool {
        self.subscribers
            .lock()
            .values()
            .map(Vec::len)
            .sum::<usize>()
            < self.limit
    }

    #[cfg(test)]
    fn subscriber_count(&self) -> usize {
        self.subscribers.lock().values().map(Vec::len).sum()
    }

    /// Take over a socket whose stream headers are already written.
    pub(crate) fn adopt(&self, kind: StreamKind, writer: Box<dyn Write + Send>) {
        let mut subscribers = self.subscribers.lock();
        if subscribers.values().map(Vec::len).sum::<usize>() >= self.limit {
            return; // dropping the writer closes the connection
        }
        subscribers.entry(kind).or_default().push(Subscriber {
            writer,
            revision: None,
            last_write: Instant::now(),
        });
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
        self.subscribers.lock().clear();
    }

    pub(crate) fn tick(&self) {
        let sources: Vec<(StreamKind, Arc<dyn FrameSource>)> = self
            .sources
            .lock()
            .iter()
            .map(|(kind, source)| (*kind, Arc::clone(source)))
            .collect();
        for (kind, source) in sources {
            // Detach the subscribers while writing, so `adopt` never waits on
            // a slow socket.
            let mut current = match self.subscribers.lock().get_mut(&kind) {
                Some(list) if !list.is_empty() => std::mem::take(list),
                _ => continue,
            };
            let revision = source.revision();
            let mut frames: HashMap<Option<u64>, Option<Arc<Vec<u8>>>> = HashMap::new();
            let now = Instant::now();
            current.retain_mut(|subscriber| {
                let frame = frames
                    .entry(subscriber.revision)
                    .or_insert_with(|| match subscriber.revision {
                        None => Some(Arc::new(source.snapshot())),
                        Some(since) if since < revision => source.delta(since).map(Arc::new),
                        Some(_) => None,
                    })
                    .clone();
                let bytes: Option<&[u8]> = match &frame {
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
            });
            let mut subscribers = self.subscribers.lock();
            let list = subscribers.entry(kind).or_default();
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
        hub.adopt(StreamKind::Fleet, Box::new(Sink::default()));
        hub.adopt(StreamKind::Fleet, Box::new(Sink::default()));
        hub.adopt(StreamKind::Fleet, Box::new(Sink::default()));
        assert_eq!(hub.subscriber_count(), 3);
    }
}
