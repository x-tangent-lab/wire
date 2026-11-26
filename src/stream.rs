//! What a stream of bytes is carried with, whichever kind of socket carries
//! it: serves a listening socket, and joins each connection it accepts to
//! the connection that the caller's function opens for it.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::fd::AsFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::Duration;

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::Errno;

use crate::{Serving, copy};

/// A connection that carries a stream of bytes: one of TCP, or one of a
/// Unix socket. Either can be joined to either.
pub trait Stream: carried::Carried {}

impl Stream for TcpStream {}
impl Stream for UnixStream {}

/// What the crate does with a connection of either kind. Nothing outside
/// the crate can name it, so no other kind can be added.
pub(crate) mod carried {
    use std::fmt::Debug;

    use super::{AsFd, Duration, Read, Shutdown, TcpStream, UnixStream, Write, io};

    pub trait Carried: AsFd + Debug + Send + Sync + 'static {
        /// Reads what has come, as the connection itself does.
        fn take(&self, buffer: &mut [u8]) -> io::Result<usize>;
        /// Writes all of these bytes.
        fn give(&self, bytes: &[u8]) -> io::Result<()>;
        /// Ends one way of the connection, or both.
        fn end(&self, how: Shutdown);
        /// Makes it ready to be joined: bytes go on as they come, and a
        /// write that makes no progress for the quiet time fails.
        fn join(&self, idle: Option<Duration>);
    }

    impl Carried for TcpStream {
        fn take(&self, buffer: &mut [u8]) -> io::Result<usize> {
            (&*self).read(buffer)
        }

        fn give(&self, bytes: &[u8]) -> io::Result<()> {
            (&*self).write_all(bytes)
        }

        fn end(&self, how: Shutdown) {
            let _ = self.shutdown(how);
        }

        fn join(&self, idle: Option<Duration>) {
            // Without waiting for a full packet.
            let _ = self.set_nodelay(true);
            let _ = self.set_write_timeout(idle);
        }
    }

    impl Carried for UnixStream {
        fn take(&self, buffer: &mut [u8]) -> io::Result<usize> {
            (&*self).read(buffer)
        }

        fn give(&self, bytes: &[u8]) -> io::Result<()> {
            (&*self).write_all(bytes)
        }

        fn end(&self, how: Shutdown) {
            let _ = self.shutdown(how);
        }

        fn join(&self, idle: Option<Duration>) {
            let _ = self.set_write_timeout(idle);
        }
    }
}

use carried::Carried;

/// A socket that listens for connections of one kind.
pub(crate) trait Listening: AsFd + Send + 'static {
    type Client: Stream;

    /// Makes accepting never wait.
    fn never_wait(&self) -> io::Result<()>;

    /// Takes the next connection, which waits when it is read and written,
    /// whatever the listener does.
    fn accept(&self) -> io::Result<Self::Client>;
}

impl Listening for TcpListener {
    type Client = TcpStream;

    fn never_wait(&self) -> io::Result<()> {
        self.set_nonblocking(true)
    }

    fn accept(&self) -> io::Result<TcpStream> {
        let (client, _) = TcpListener::accept(self)?;
        client.set_nonblocking(false)?;
        Ok(client)
    }
}

impl Listening for UnixListener {
    type Client = UnixStream;

    fn never_wait(&self) -> io::Result<()> {
        self.set_nonblocking(true)
    }

    fn accept(&self) -> io::Result<UnixStream> {
        let (client, _) = UnixListener::accept(self)?;
        client.set_nonblocking(false)?;
        Ok(client)
    }
}

/// A connection that the listening socket accepted, which the caller's
/// function decides what to do with. It is closed when the function returns.
#[derive(Debug)]
pub struct Connection<'a, C> {
    number: u64,
    client: &'a Arc<C>,
    /// How long it may be quiet once it is joined.
    idle: Option<Duration>,
    live: &'a Live,
}

impl<C: Stream> Connection<'_, C> {
    /// The number of the connection. They are numbered from 1, in the order
    /// they were accepted.
    pub fn number(&self) -> u64 {
        self.number
    }

    /// The connection itself, to read what it asks for and to answer it
    /// before it is joined to another.
    pub fn client(&self) -> &C {
        self.client
    }

    /// Joins the connection to `destination`, which may be of the other
    /// kind: copies what each of the two sends to the other, until both
    /// have finished sending or one of them breaks. Returns how many bytes
    /// went to the destination, and how many came back.
    ///
    /// When the socket is served with a quiet time, the connection also
    /// ends once neither side has sent anything for that long. Stopping the
    /// serving ends both.
    pub fn join<D: Stream>(self, destination: D) -> (u64, u64) {
        let destination = Arc::new(destination);
        let shared: Arc<dyn Carried> = destination.clone();
        self.live.add(self.number, shared);
        copy::both_ways(&**self.client, &*destination, self.idle)
    }
}

/// Serves `listener` on threads of its own: gives each connection it
/// accepts to `each`, on a thread of that connection.
pub(crate) fn serve<L: Listening>(
    listener: L,
    max_connections: usize,
    idle: Option<Duration>,
    each: impl Fn(Connection<'_, L::Client>) + Send + Sync + 'static,
) -> io::Result<Serving> {
    // A connection that has gone before it is accepted must not hold the
    // serving thread, which would then miss the order to stop.
    listener.never_wait()?;
    Serving::start(move |stopped, ended| {
        run(&listener, &stopped, &ended, max_connections, idle, &each);
    })
}

/// Gives each connection a thread, until the serving is to stop. Then ends
/// every connection and waits for their threads.
fn run<L: Listening>(
    listener: &L,
    stopped: &UnixStream,
    mut ended: &UnixStream,
    max_connections: usize,
    idle: Option<Duration>,
    each: &(dyn Fn(Connection<'_, L::Client>) + Sync),
) {
    let live = Live::default();
    let live = &live;
    let has_room = || live.count() < max_connections;
    thread::scope(|scope| {
        let mut number = 0;
        while let Some(client) = accept(listener, stopped, has_room) {
            number += 1;
            let client = Arc::new(client);
            let shared: Arc<dyn Carried> = client.clone();
            live.add(number, shared);
            let carrying = thread::Builder::new().spawn_scoped(scope, move || {
                each(Connection {
                    number,
                    client: &client,
                    idle,
                    live,
                });
                live.forget(number);
                // Wakes a serving thread that had as many as it may.
                let _ = ended.write(&[0]);
            });
            if carrying.is_err() {
                // No thread could be started. Forgetting the connection
                // closes it.
                live.forget(number);
            }
        }
        live.end();
    });
}

/// Waits for the next connection, or `None` when the serving is to stop.
///
/// While `has_room` says no, no connection is taken: the clients that come
/// wait in the queue of the listener.
fn accept<L: Listening>(
    listener: &L,
    mut stopped: &UnixStream,
    has_room: impl Fn() -> bool,
) -> Option<L::Client> {
    loop {
        let mut watch = [
            PollFd::new(stopped, PollFlags::IN),
            PollFd::new(listener, PollFlags::IN),
        ];
        // Without room, only news of the serving itself is awaited.
        let watched = if has_room() { 2 } else { 1 };
        match poll(&mut watch[..watched], None) {
            Ok(_) => {}
            Err(Errno::INTR) => continue,
            // A thread that can no longer watch its sockets stops serving.
            Err(_) => return None,
        }
        if !watch[0].revents().is_empty() {
            // Each connection that ended sent one byte, which may have made
            // room. A serving that is to stop was shut down, and sends
            // nothing.
            match stopped.read(&mut [0u8; 64]) {
                Ok(0) => return None,
                Ok(_) => continue,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return None,
            }
        }
        if watch[1].revents().is_empty() {
            continue;
        }
        match listener.accept() {
            Ok(client) => return Some(client),
            Err(error) if gone_or_not_yet(&error) => {}
            Err(_) => {
                // The process is out of descriptors or memory. Wait for some
                // to be freed, or for the order to stop.
                let pause = Timespec {
                    tv_sec: 0,
                    tv_nsec: 50_000_000,
                };
                let _ = poll(&mut [PollFd::new(stopped, PollFlags::IN)], Some(&pause));
            }
        }
    }
}

/// Whether accepting failed only because the connection left, or because
/// there was none after all.
fn gone_or_not_yet(error: &io::Error) -> bool {
    use io::ErrorKind::{ConnectionAborted, Interrupted, WouldBlock};
    matches!(error.kind(), ConnectionAborted | Interrupted | WouldBlock)
}

/// The sockets of the connections in progress, so that stopping the serving
/// ends them.
#[derive(Debug, Default)]
struct Live {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// The sockets of each connection, by its number.
    sockets: HashMap<u64, Vec<Arc<dyn Carried>>>,
    /// Whether the serving is stopping.
    ended: bool,
}

impl Live {
    /// Remembers one socket of a connection. Once the serving is stopping,
    /// the socket is ended at once instead.
    fn add(&self, connection: u64, socket: Arc<dyn Carried>) {
        let mut state = self.state();
        if state.ended {
            socket.end(Shutdown::Both);
        } else {
            state.sockets.entry(connection).or_default().push(socket);
        }
    }

    /// Forgets the sockets of a connection that has ended.
    fn forget(&self, connection: u64) {
        self.state().sockets.remove(&connection);
    }

    /// How many connections are in progress.
    fn count(&self) -> usize {
        self.state().sockets.len()
    }

    /// Ends every socket, and every socket added from now on.
    fn end(&self) {
        let mut state = self.state();
        state.ended = true;
        for socket in state.sockets.values().flatten() {
            socket.end(Shutdown::Both);
        }
    }

    /// Locks the state, whatever happened to a thread that held it before.
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
