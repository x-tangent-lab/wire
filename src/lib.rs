#![doc = include_str!("../README.md")]

mod copy;
mod datagram;
mod stream;
pub mod tcp;
pub mod udp;
pub mod unix;

pub use crate::stream::{Connection, Stream};

use std::io;
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::thread::{self, JoinHandle};

/// A socket that is being served.
///
/// Dropping it stops the serving: the socket closes, every connection ends,
/// and the drop returns once the function of each connection has returned.
#[derive(Debug)]
pub struct Serving {
    /// The serving thread stops when this is shut down.
    stop: UnixStream,
    serving: Option<JoinHandle<()>>,
}

impl Serving {
    /// Starts the thread that serves. It is given two ends of one socket
    /// pair: the first becomes readable for good when the serving is to
    /// stop, and a byte written to the second, which never waits, wakes
    /// whoever reads the first.
    fn start(serve: impl FnOnce(UnixStream, UnixStream) + Send + 'static) -> io::Result<Serving> {
        let (stop, stopped) = UnixStream::pair()?;
        let wake = stop.try_clone()?;
        wake.set_nonblocking(true)?;
        let serving = thread::Builder::new().spawn(move || serve(stopped, wake))?;
        Ok(Serving {
            stop,
            serving: Some(serving),
        })
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        let _ = self.stop.shutdown(Shutdown::Both);
        if let Some(serving) = self.serving.take() {
            let _ = serving.join();
        }
    }
}
