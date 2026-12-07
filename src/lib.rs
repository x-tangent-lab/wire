#![doc = include_str!("../README.md")]

mod bridge;
mod copy;
mod datagram;
mod idle;
mod socket;
mod stream;
pub mod tcp;
pub mod udp;
pub mod unix;
pub mod vsock;
mod workers;

pub use crate::bridge::{Bridge, Pair};
pub use crate::stream::{Connection, Stream};

use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use rustix::event::{EventfdFlags, eventfd};
use rustix::io::Errno;

/// Callback invoked once a joined connection has ended, with the bytes sent
/// to the destination and the bytes received back.
pub(crate) type OnEnd = Box<dyn FnOnce(u64, u64) + Send + 'static>;

/// Point-in-time counters for a [`Serving`] or [`Bridge`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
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

    /// Returns a live snapshot of connection and byte counters.
    pub fn stats(&self) -> Stats {
        self.counters.snapshot()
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

/// Wakes an `epoll` loop for queued work, graceful drain, or immediate stop.
#[derive(Debug)]
pub(crate) struct Wake {
    fd: OwnedFd,
    mode: AtomicU8,
    drain_deadline: Mutex<Option<Instant>>,
}

impl Wake {
    pub(crate) fn new() -> io::Result<Wake> {
        let fd = eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?;
        Ok(Wake {
            fd,
            mode: AtomicU8::new(MODE_RUNNING),
            drain_deadline: Mutex::new(None),
        })
    }

    /// Wakes the loop without blocking.
    pub(crate) fn notify(&self) {
        let one = 1u64.to_ne_bytes();
        loop {
            match rustix::io::write(&self.fd, &one) {
                Ok(_) | Err(Errno::AGAIN) => return,
                Err(Errno::INTR) => {}
                Err(_) => return,
            }
        }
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

    /// Clears pending notifications on the `eventfd`.
    pub(crate) fn drain_events(&self) {
        let mut count = [0u8; 8];
        loop {
            match rustix::io::read(&self.fd, &mut count) {
                Ok(_) | Err(Errno::AGAIN) => return,
                Err(Errno::INTR) => {}
                Err(_) => return,
            }
        }
    }
}

impl AsFd for Wake {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}
