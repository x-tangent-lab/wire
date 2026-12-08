//! Unix sockets that carry a stream: serves a listening socket, and joins
//! each connection it accepts to the connection that the caller's function
//! opens for it.

use std::io;
use std::os::unix::net::{UnixListener, UnixStream};

use crate::{Config, Serving, stream};

/// A connection that the listening socket accepted, which the caller's
/// function decides what to do with.
pub type Connection = stream::Connection<UnixStream>;

/// Serves `listener` on an `epoll` loop configured by `config`: gives each
/// connection it accepts to `each`, on a cached worker thread.
///
/// The file of the socket is the caller's: it is neither made nor removed
/// here.
pub fn serve(
    listener: UnixListener,
    config: Config,
    each: impl Fn(Connection) + Send + Sync + 'static,
) -> io::Result<Serving> {
    stream::serve(listener, config, each)
}
