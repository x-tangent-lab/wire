//! TCP: serves a listening socket, and joins each connection it accepts to
//! the connection that the caller's function opens for it.

use std::io;
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream};
use std::time::Duration;

use crate::{Config, Serving, socket, stream};

/// A connection that the listening socket accepted, which the caller's
/// function decides what to do with.
pub type Connection = stream::Connection<TcpStream>;

/// Binds a TCP listening socket with `SO_REUSEADDR` and `SO_REUSEPORT` so
/// multiple independent [`Serving`] loops can share one port across cores.
pub fn bind_reuseport(addr: SocketAddr) -> io::Result<TcpListener> {
    socket::bind_tcp_reuseport(addr)
}

/// Connects to `target` from local IP `source` within `timeout`.
pub fn connect_from(
    source: IpAddr,
    target: SocketAddr,
    timeout: Duration,
) -> io::Result<TcpStream> {
    socket::connect_tcp_from(source, target, timeout)
}

/// Serves `listener` on an `epoll` loop configured by `config`: gives each
/// connection it accepts to `each`, on a cached worker thread.
///
/// The listening socket may be in any network. No more than
/// `config.max_connections` are served at the same time: a client that comes
/// while that many are open waits until one of them has ended.
pub fn serve(
    listener: TcpListener,
    config: Config,
    each: impl Fn(Connection) + Send + Sync + 'static,
) -> io::Result<Serving> {
    stream::serve(listener, config, each)
}
