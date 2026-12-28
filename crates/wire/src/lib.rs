#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
compile_error!("wire only supports Linux and macOS");

mod bridge;
mod copy;
mod datagram;
mod idle;
mod poller;
mod socket;
mod stream;
pub mod tcp;
pub mod udp;
pub mod unix;
#[cfg(target_os = "linux")]
pub mod vsock;
mod workers;

pub use crate::bridge::{Bridge, JoinError, JoinErrorKind, Pair};
pub use crate::socket::Keepalive;
pub use crate::stream::{Connection, Stream};

use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

#[cfg(target_os = "linux")]
use rustix::event::{EventfdFlags, eventfd};
use rustix::io::Errno;

/// Maximum `epoll` events pulled per wait call across all loops.
pub(crate) const EVENT_BATCH: usize = 64;

/// Callback invoked once a joined connection has ended.
pub(crate) type OnEnd = Box<dyn FnOnce(Ended) + Send + 'static>;

/// Optional server-level hook invoked on non-fatal operational events.
pub(crate) type EventHook = Arc<dyn Fn(Event) + Send + Sync + 'static>;

/// Invokes a caller's `on_end` callback, swallowing any panic so a buggy
/// callback cannot terminate the `epoll` loop.
pub(crate) fn invoke_on_end(on_end: Option<OnEnd>, summary: Ended) {
    if let Some(f) = on_end {
        let _ = panic::catch_unwind(AssertUnwindSafe(move || f(summary)));
    }
}

/// Emits an operational [`Event`] to `hook`, swallowing any panic.
pub(crate) fn emit_event(hook: Option<&EventHook>, event: Event) {
    if let Some(f) = hook {
        let _ = panic::catch_unwind(AssertUnwindSafe(|| f(event)));
    }
}

/// Non-fatal operational event emitted to [`Config::on_event`].
#[derive(Debug)]
#[non_exhaustive]
pub enum Event {
    /// Transient error accepting a stream or receiving from a UDP socket. The
    /// loop pauses briefly before retrying.
    AcceptError(io::Error),
    /// A datagram from a new UDP sender was dropped because `max_connections`
    /// was already reached.
    Full,
    /// The operating system refused to spawn a worker thread for a new
    /// connection.
    WorkerSpawnFailed(io::Error),
    /// The caller's decision function panicked for `connection`. Its slot was
    /// recovered cleanly.
    DecisionPanicked {
        /// Connection number assigned before the panic.
        connection: u64,
    },
}

/// Why a joined connection ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EndReason {
    /// Both sides closed cleanly (streams).
    Eof,
    /// Neither side transferred bytes for the connection's idle timeout.
    Idle,
    /// The connection reached its `max_duration` hard lifetime ceiling.
    MaxDuration,
    /// The connection reached its `max_bytes` cumulative byte cap.
    MaxBytes,
    /// A socket reported an I/O error or abrupt reset.
    Broken,
    /// Closed explicitly via [`Serving::close`] or [`Bridge::close`].
    Closed,
    /// Ended because the server or bridge was dropped or its drain timeout
    /// elapsed.
    Stopped,
}

/// Summary passed to `on_end` once a joined connection ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Ended {
    /// Bytes carried toward the destination (`a` -> `b` on a [`Bridge`]).
    pub sent: u64,
    /// Bytes carried back from the destination (`b` -> `a` on a [`Bridge`]).
    pub received: u64,
    /// Elapsed time from join until the connection ended.
    pub duration: Duration,
    /// Why the connection ended.
    pub reason: EndReason,
}

#[cfg_attr(
    target_os = "linux",
    doc = "Configuration for [`tcp::serve`], [`unix::serve`], [`vsock::serve`], [`udp::serve`], and [`Bridge::new`]."
)]
#[cfg_attr(
    not(target_os = "linux"),
    doc = "Configuration for [`tcp::serve`], [`unix::serve`], [`udp::serve`], and [`Bridge::new`]."
)]
#[derive(Clone)]
pub struct Config {
    pub(crate) max_connections: usize,
    pub(crate) idle: Option<Duration>,
    pub(crate) on_event: Option<EventHook>,
}

impl Default for Config {
    fn default() -> Config {
        Config::new()
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("max_connections", &self.max_connections)
            .field("idle", &self.idle)
            .field("has_on_event", &self.on_event.is_some())
            .finish_non_exhaustive()
    }
}

impl Config {
    /// Creates default configuration (`max_connections = 1024`,
    /// transport-default quiet time: none for streams and [`Bridge`], 2
    /// minutes for UDP per RFC 4787).
    pub fn new() -> Config {
        Config {
            max_connections: 1024,
            idle: None,
            on_event: None,
        }
    }

    /// Sets the maximum number of connections carried at the same time.
    pub fn max_connections(mut self, max_connections: usize) -> Self {
        self.max_connections = max_connections;
        self
    }

    /// Sets the default quiet timeout for joined connections.
    ///
    /// For streams and [`Bridge`], omitting this allows quiet connections to
    /// remain open indefinitely. For UDP, omitting this defaults to 2 minutes
    /// (RFC 4787).
    pub fn idle(mut self, idle: Duration) -> Self {
        self.idle = Some(idle);
        self
    }

    /// Registers an optional hook notified on non-fatal operational events
    /// (transient accept/receive errors, UDP drops at capacity, worker spawn
    /// failures, and decision-closure panics).
    ///
    /// The hook may run on the serving loop thread or a worker thread, so it
    /// should stay brief and non-blocking.
    pub fn on_event(mut self, f: impl Fn(Event) + Send + Sync + 'static) -> Self {
        self.on_event = Some(Arc::new(f));
        self
    }
}

/// Point-in-time counters for a [`Serving`] or [`Bridge`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Connections currently active (pre-join or joined).
    pub active: usize,
    /// Total connections accepted (or UDP sessions started).
    pub accepted: u64,
    /// Total connections joined and handed to the data plane.
    pub joined: u64,
    /// Cumulative bytes sent toward destinations.
    pub sent: u64,
    /// Cumulative bytes received back from destinations.
    pub received: u64,
}

/// Atomic backing store for [`Stats`].
#[derive(Debug, Default)]
pub(crate) struct Counters {
    active: AtomicUsize,
    accepted: AtomicU64,
    joined: AtomicU64,
    sent: AtomicU64,
    received: AtomicU64,
}

impl Counters {
    pub(crate) fn snapshot(&self) -> Stats {
        Stats {
            active: self.active.load(Ordering::Relaxed),
            accepted: self.accepted.load(Ordering::Relaxed),
            joined: self.joined.load(Ordering::Relaxed),
            sent: self.sent.load(Ordering::Relaxed),
            received: self.received.load(Ordering::Relaxed),
        }
    }

    pub(crate) fn inc_accepted(&self) {
        self.accepted.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_joined(&self) {
        self.joined.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_active(&self) {
        self.active.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn dec_active(&self) {
        self.active.fetch_sub(1, Ordering::Relaxed);
    }

    pub(crate) fn add_sent(&self, bytes: u64) {
        if bytes > 0 {
            self.sent.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub(crate) fn add_received(&self, bytes: u64) {
        if bytes > 0 {
            self.received.fetch_add(bytes, Ordering::Relaxed);
        }
    }
}

/// Clonable, thread-safe handle to a running or draining [`Serving`] or
/// [`Bridge`].
///
/// Allows reading live counters, evicting individual connections, or
/// escalating an in-progress `drain` to an immediate stop from another thread.
#[derive(Debug, Clone)]
pub struct Handle {
    wake: Arc<Wake>,
    counters: Arc<Counters>,
}

impl Handle {
    pub(crate) fn new(wake: Arc<Wake>, counters: Arc<Counters>) -> Handle {
        Handle { wake, counters }
    }

    /// Returns a live snapshot of connection and byte counters.
    pub fn stats(&self) -> Stats {
        self.counters.snapshot()
    }

    /// Requests immediate closure of active connection `number` (pre-join or
    /// joined), invoking its `on_end` callback with [`EndReason::Closed`] if
    /// joined. Non-blocking and a no-op if `number` has already ended.
    pub fn close(&self, number: u64) {
        self.wake.request_close(number);
    }

    /// Requests immediate shutdown without blocking.
    ///
    /// Stops a running server or bridge, or escalates an in-progress `drain`
    /// so its draining thread finishes shutting down remaining connections,
    /// runs every `on_end`, and returns final [`Stats`].
    pub fn stop(&self) {
        self.wake.stop();
    }
}

/// A socket that is being served.
///
/// Dropping it stops the serving immediately: the socket closes, every
/// connection ends, and the drop returns once every decision function and
/// every completion callback has returned. Use [`drain`](Self::drain) to
/// stop accepting new connections while letting active ones finish first.
#[derive(Debug)]
pub struct Serving {
    wake: Arc<Wake>,
    counters: Arc<Counters>,
    serving: Option<JoinHandle<()>>,
}

impl Serving {
    /// Spawns the serving loop thread associated with an already-created
    /// `wake` and `counters`.
    pub(crate) fn spawn(
        wake: Arc<Wake>,
        counters: Arc<Counters>,
        serve: impl FnOnce() + Send + 'static,
    ) -> io::Result<Serving> {
        let serving = thread::Builder::new().spawn(serve)?;
        Ok(Serving {
            wake,
            counters,
            serving: Some(serving),
        })
    }

    /// Returns a clonable handle to observe counters, close individual
    /// connections, or escalate an in-progress [`drain`](Self::drain) to an
    /// immediate stop from another thread.
    pub fn handle(&self) -> Handle {
        Handle::new(Arc::clone(&self.wake), Arc::clone(&self.counters))
    }

    /// Returns a live snapshot of connection and byte counters.
    pub fn stats(&self) -> Stats {
        self.counters.snapshot()
    }

    /// Requests immediate closure of active connection `number` (pre-join or
    /// joined), invoking its `on_end` callback with [`EndReason::Closed`] if
    /// joined. Non-blocking and a no-op if `number` has already ended.
    pub fn close(&self, number: u64) {
        self.wake.request_close(number);
    }

    /// Stops accepting new connections immediately, lets active connections
    /// finish up to `timeout` (or indefinitely when `None`), force-closes
    /// any remaining connections after `timeout`, waits for all workers and
    /// completion callbacks, and returns the final [`Stats`].
    pub fn drain(mut self, timeout: Option<Duration>) -> Stats {
        let deadline = timeout.and_then(|limit| Instant::now().checked_add(limit));
        self.wake.start_drain(deadline);
        if let Some(serving) = self.serving.take() {
            let _ = serving.join();
        }
        self.counters.snapshot()
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        if let Some(serving) = self.serving.take() {
            self.wake.stop();
            let _ = serving.join();
        }
    }
}

/// Operating mode of a serving or bridge loop.
const MODE_RUNNING: u8 = 0;
const MODE_DRAINING: u8 = 1;
const MODE_STOPPED: u8 = 2;

/// Wakes a serving or bridge event loop for queued work, single-connection
/// closes, graceful drain, or immediate stop.
#[derive(Debug)]
pub(crate) struct Wake {
    #[cfg(target_os = "linux")]
    fd: OwnedFd,
    #[cfg(not(target_os = "linux"))]
    read_fd: OwnedFd,
    #[cfg(not(target_os = "linux"))]
    write_fd: OwnedFd,
    mode: AtomicU8,
    drain_deadline: Mutex<Option<Instant>>,
    close_ids: Mutex<Vec<u64>>,
}

impl Wake {
    pub(crate) fn new() -> io::Result<Wake> {
        #[cfg(target_os = "linux")]
        {
            let fd = eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?;
            Ok(Wake {
                fd,
                mode: AtomicU8::new(MODE_RUNNING),
                drain_deadline: Mutex::new(None),
                close_ids: Mutex::new(Vec::new()),
            })
        }
        #[cfg(not(target_os = "linux"))]
        {
            let (read_fd, write_fd) = crate::socket::pipe_cloexec_nonblock()?;
            Ok(Wake {
                read_fd,
                write_fd,
                mode: AtomicU8::new(MODE_RUNNING),
                drain_deadline: Mutex::new(None),
                close_ids: Mutex::new(Vec::new()),
            })
        }
    }

    /// Wakes the loop without blocking.
    pub(crate) fn notify(&self) {
        #[cfg(target_os = "linux")]
        {
            let one = 1u64.to_ne_bytes();
            loop {
                match rustix::io::write(&self.fd, &one) {
                    Ok(_) | Err(Errno::AGAIN) => return,
                    Err(Errno::INTR) => {}
                    Err(_) => return,
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let one = [1u8];
            loop {
                match rustix::io::write(&self.write_fd, &one) {
                    Ok(_) | Err(Errno::AGAIN) => return,
                    Err(Errno::INTR) => {}
                    Err(_) => return,
                }
            }
        }
    }

    /// Enqueues a single-connection close request and wakes the loop.
    pub(crate) fn request_close(&self, id: u64) {
        self.close_ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(id);
        self.notify();
    }

    /// Drains all pending single-connection close requests into `out`.
    pub(crate) fn drain_closes(&self, out: &mut Vec<u64>) {
        let mut queue = self
            .close_ids
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        out.extend(queue.drain(..));
    }

    /// Requests graceful drain until `deadline` (or until all active work
    /// completes when `None`).
    pub(crate) fn start_drain(&self, deadline: Option<Instant>) {
        *self
            .drain_deadline
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = deadline;
        let _ = self.mode.compare_exchange(
            MODE_RUNNING,
            MODE_DRAINING,
            Ordering::Release,
            Ordering::Relaxed,
        );
        self.notify();
    }

    /// Marks the loop as immediately stopping and wakes it.
    pub(crate) fn stop(&self) {
        self.mode.store(MODE_STOPPED, Ordering::Release);
        self.notify();
    }

    /// Whether immediate stop has been requested.
    pub(crate) fn is_stopped(&self) -> bool {
        self.mode.load(Ordering::Acquire) == MODE_STOPPED
    }

    /// Whether graceful drain (or immediate stop) has been requested.
    pub(crate) fn is_draining(&self) -> bool {
        self.mode.load(Ordering::Acquire) >= MODE_DRAINING
    }

    /// The deadline after which draining escalates to force-close, if any.
    pub(crate) fn drain_deadline(&self) -> Option<Instant> {
        *self
            .drain_deadline
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Clears pending notifications on the wake descriptor.
    pub(crate) fn drain_events(&self) {
        #[cfg(target_os = "linux")]
        {
            let mut count = [0u8; 8];
            loop {
                match rustix::io::read(&self.fd, &mut count) {
                    Ok(_) | Err(Errno::AGAIN) => return,
                    Err(Errno::INTR) => {}
                    Err(_) => return,
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let mut buf = [0u8; 64];
            loop {
                match rustix::io::read(&self.read_fd, &mut buf) {
                    Ok(0) | Err(Errno::AGAIN) => return,
                    Ok(_) => {}
                    Err(Errno::INTR) => {}
                    Err(_) => return,
                }
            }
        }
    }
}

impl AsFd for Wake {
    fn as_fd(&self) -> BorrowedFd<'_> {
        #[cfg(target_os = "linux")]
        {
            self.fd.as_fd()
        }
        #[cfg(not(target_os = "linux"))]
        {
            self.read_fd.as_fd()
        }
    }
}

/// Thread-safe command queue paired with a [`Wake`] `eventfd` for handing
/// worker decisions back to an `epoll` loop.
pub(crate) struct Inbox<T> {
    wake: Arc<Wake>,
    queue: Mutex<VecDeque<T>>,
}

impl<T> Inbox<T> {
    pub(crate) fn new(wake: Arc<Wake>) -> Inbox<T> {
        Inbox {
            wake,
            queue: Mutex::new(VecDeque::new()),
        }
    }

    pub(crate) fn push(&self, command: T) {
        self.queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(command);
        self.wake.notify();
    }

    pub(crate) fn drain(&self, out: &mut Vec<T>) {
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        out.extend(queue.drain(..));
    }
}
