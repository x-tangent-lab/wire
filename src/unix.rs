//! Unix sockets that carry a stream: serves a listening socket, and joins
//! each connection it accepts to the connection that the caller's function
//! opens for it.

use std::io;
use std::os::unix::net::{UnixListener, UnixStream};
use std::time::Duration;

use crate::{Serving, stream};

/// A connection that the listening socket accepted, which the caller's
/// function decides what to do with.
pub type Connection = stream::Connection<UnixStream>;

/// Serves `listener` on an `epoll` loop: gives each connection it accepts
/// to `each`, on a cached worker thread.
///
/// It is served as a listening socket of TCP is, with the same limit on
/// how many connections are served at the same time and the same quiet
/// time. The file of the socket is the caller's: it is neither made nor
/// removed here.
pub fn serve(
    listener: UnixListener,
    max_connections: usize,
    idle: Option<Duration>,
    each: impl Fn(Connection) + Send + Sync + 'static,
) -> io::Result<Serving> {
    stream::serve(listener, max_connections, idle, each)
}
