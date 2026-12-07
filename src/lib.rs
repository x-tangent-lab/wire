#![doc = include_str!("../README.md")]

mod copy;
mod datagram;
mod idle;
mod stream;
pub mod tcp;
pub mod udp;
pub mod unix;
mod workers;

pub use crate::stream::{Connection, Stream};

use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};

use rustix::event::{EventfdFlags, eventfd};
use rustix::io::Errno;

/// Callback invoked once a joined connection has ended, with the bytes sent
/// to the destination and the bytes received back.
pub(crate) type OnEnd = Box<dyn FnOnce(u64, u64) + Send + 'static>;

/// A socket that is being served.
///
/// Dropping it stops the serving: the socket closes, every connection ends,
/// and the drop returns once every decision function and every completion
/// callback has returned.
#[derive(Debug)]
pub struct Serving {
    wake: Arc<Wake>,
    serving: Option<JoinHandle<()>>,
}

impl Serving {
    /// Spawns the serving loop thread associated with an already-created `wake`.
    pub(crate) fn spawn(
        wake: Arc<Wake>,
        serve: impl FnOnce() + Send + 'static,
    ) -> io::Result<Serving> {
        let serving = thread::Builder::new().spawn(serve)?;
        Ok(Serving {
            wake,
            serving: Some(serving),
        })
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        self.wake.stop();
        if let Some(serving) = self.serving.take() {
            let _ = serving.join();
        }
    }
}

/// Wakes a serving `epoll` loop for queued work or to stop.
#[derive(Debug)]
pub(crate) struct Wake {
    fd: OwnedFd,
    stopped: AtomicBool,
}

impl Wake {
    pub(crate) fn new() -> io::Result<Wake> {
        let fd = eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?;
        Ok(Wake {
            fd,
            stopped: AtomicBool::new(false),
        })
    }

    /// Wakes the serving loop without blocking.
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

    /// Marks the serving as stopping and wakes the serving loop.
    pub(crate) fn stop(&self) {
        self.stopped.store(true, Ordering::Release);
        self.notify();
    }

    /// Whether the serving is stopping.
    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Clears pending notifications on the `eventfd`.
    pub(crate) fn drain(&self) {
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
