#![doc = include_str!("../README.md")]

mod copy;

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::Errno;

/// A listening socket that is being served.
///
/// Dropping it stops the serving: the listening socket closes, every
/// connection ends, and the drop returns once the function of each
/// connection has returned.
#[derive(Debug)]
pub struct Serving {
    /// The serving thread stops when this is shut down.
    stop: UnixStream,
    serving: Option<JoinHandle<()>>,
}

/// A connection that the listening socket accepted, which the caller's
/// function decides what to do with. It is closed when the function returns.
#[derive(Debug)]
pub struct Connection<'a> {
    number: u64,
    client: &'a Arc<TcpStream>,
    live: &'a Live,
}

impl Connection<'_> {
    /// The number of the connection. They are numbered from 1, in the order
    /// they were accepted.
    pub fn number(&self) -> u64 {
        self.number
    }

    /// The connection itself, to read what it asks for and to answer it
    /// before it is joined to another.
    pub fn client(&self) -> &TcpStream {
        self.client
    }

    /// Joins the connection to `destination`: copies what each of the two
    /// sends to the other, until both have finished sending or one of them
    /// breaks. Returns how many bytes went to the destination, and how many
    /// came back.
    ///
    /// Stopping the serving ends both.
    pub fn join(self, destination: TcpStream) -> (u64, u64) {
        let destination = Arc::new(destination);
        self.live.add(self.number, &destination);
        copy::both_ways(self.client, &destination)
    }
}

/// Serves `listener` on threads of its own: gives each connection it
/// accepts to `each`, on a thread of that connection.
///
/// The listening socket may be in any network. No more than
/// `max_connections` are served at the same time: a client that comes while
/// that many are open waits until one of them has ended.
pub fn serve(
    listener: TcpListener,
    max_connections: usize,
    each: impl Fn(Connection<'_>) + Send + Sync + 'static,
) -> io::Result<Serving> {
    // A connection that has gone before it is accepted must not hold the
    // serving thread, which would then miss the order to stop.
    listener.set_nonblocking(true)?;
    let (stop, stopped) = UnixStream::pair()?;
    // A connection that has ended says so on the same socket, and never
    // waits to say it.
    let ended = stop.try_clone()?;
    ended.set_nonblocking(true)?;
    let serving = thread::Builder::new().spawn(move || {
        run(&listener, &stopped, &ended, max_connections, &each);
    })?;
    Ok(Serving {
        stop,
        serving: Some(serving),
    })
}

impl Drop for Serving {
    fn drop(&mut self) {
        let _ = self.stop.shutdown(Shutdown::Both);
        if let Some(serving) = self.serving.take() {
            let _ = serving.join();
        }
    }
}

/// Gives each connection a thread, until the serving is to stop. Then ends
/// every connection and waits for their threads.
fn run(
    listener: &TcpListener,
    stopped: &UnixStream,
    mut ended: &UnixStream,
    max_connections: usize,
    each: &(dyn Fn(Connection<'_>) + Sync),
) {
    let live = Live::default();
    let live = &live;
    let has_room = || live.count() < max_connections;
    thread::scope(|scope| {
        let mut number = 0;
        while let Some(client) = accept(listener, stopped, has_room) {
            number += 1;
            let client = Arc::new(client);
            live.add(number, &client);
            let carrying = thread::Builder::new().spawn_scoped(scope, move || {
                each(Connection {
                    number,
                    client: &client,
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
fn accept(
    listener: &TcpListener,
    mut stopped: &UnixStream,
    has_room: impl Fn() -> bool,
) -> Option<TcpStream> {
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
            // On some systems a connection inherits the listener's refusal
            // to wait.
            Ok((client, _)) if client.set_nonblocking(false).is_ok() => return Some(client),
            Ok(_) => {}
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
    sockets: HashMap<u64, Vec<Arc<TcpStream>>>,
    /// Whether the serving is stopping.
    ended: bool,
}

impl Live {
    /// Remembers one socket of a connection. Once the serving is stopping,
    /// the socket is ended at once instead.
    fn add(&self, connection: u64, socket: &Arc<TcpStream>) {
        let mut state = self.state();
        if state.ended {
            let _ = socket.shutdown(Shutdown::Both);
        } else {
            let sockets = state.sockets.entry(connection).or_default();
            sockets.push(Arc::clone(socket));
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
            let _ = socket.shutdown(Shutdown::Both);
        }
    }

    /// Locks the state, whatever happened to a thread that held it before.
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
