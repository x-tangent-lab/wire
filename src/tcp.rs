//! TCP: serves a listening socket, and joins each connection it accepts to
//! the connection that the caller's function opens for it.

use std::io;
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

use crate::{Serving, stream};

/// A connection that the listening socket accepted, which the caller's
/// function decides what to do with.
pub type Connection = stream::Connection<TcpStream>;

/// Serves `listener` on an `epoll` loop: gives each connection it accepts
/// to `each`, on a cached worker thread.
///
/// The listening socket may be in any network. No more than
/// `max_connections` are served at the same time: a client that comes while
/// that many are open waits until one of them has ended.
///
/// With `idle`, a connection that is joined ends once neither side has sent
/// anything for that long: one whose other end is gone without a word does
/// not stay for ever. Without it, a connection may be quiet for as long as
/// it likes.
pub fn serve(
    listener: TcpListener,
    max_connections: usize,
    idle: Option<Duration>,
    each: impl Fn(Connection) + Send + Sync + 'static,
) -> io::Result<Serving> {
    stream::serve(listener, max_connections, idle, each)
}
