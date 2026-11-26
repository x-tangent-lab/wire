//! UDP: serves a socket, and joins the datagrams of each sender to the
//! socket that the caller's function opens for them.
//!
//! UDP has no connections, so one is made of all the datagrams that one
//! sender writes to one address of the socket. It starts with the first of
//! them, and ends when neither side has sent anything for a while.

use std::collections::HashMap;
use std::io::{self, ErrorKind};
use std::mem;
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::Errno;

use crate::Serving;
use crate::datagram::{self, Received};

/// More bytes than a datagram of UDP can carry.
const LONGEST: usize = 65536;

/// How many datagrams of a sender are kept while the caller's function has
/// not joined its connection yet. The ones that come beyond are lost.
const KEPT: usize = 64;

/// Who a connection is with: the sender, and the address of the socket that
/// it writes to.
type Ends = (SocketAddr, Option<IpAddr>);

/// The datagrams of one sender, which the caller's function decides what to
/// do with. They are lost once the function has returned, and the sender's
/// next datagram starts a new connection.
#[derive(Debug)]
pub struct Connection<'a> {
    number: u64,
    ends: Ends,
    carried: &'a Carried,
    served: &'a Served<'a>,
}

impl Connection<'_> {
    /// The number of the connection. They are numbered from 1, in the order
    /// their first datagrams came.
    pub fn number(&self) -> u64 {
        self.number
    }

    /// The address of the sender.
    pub fn from(&self) -> SocketAddr {
        self.ends.0
    }

    /// Joins the connection to `destination`, a socket that is connected to
    /// where the datagrams go: sends it each datagram of the sender, the
    /// ones that came meanwhile first, and sends the sender each datagram
    /// that comes back, from the address the sender wrote to.
    ///
    /// It ends when neither side has sent anything for the time the socket
    /// is served with, or when the serving stops. Returns how many bytes
    /// went to the destination, and how many came back.
    ///
    /// A datagram that cannot be sent on at once is lost, as UDP allows. An
    /// error that the network reports for an earlier datagram, such as
    /// nobody listening at the destination, does not end the connection.
    pub fn join(self, destination: UdpSocket) -> (u64, u64) {
        let Connection {
            ends: (from, to),
            carried,
            served,
            ..
        } = self;
        // The serving thread sends to it, and must never wait for it.
        if destination.set_nonblocking(true).is_err() {
            return (0, 0);
        }
        let destination = Arc::new(destination);
        let open = Way::Open(Arc::clone(&destination));
        if let Way::Kept(kept) = mem::replace(&mut *carried.way(), open) {
            for datagram in &kept {
                carried.send(served, &destination, datagram);
            }
        }

        let mut received = 0;
        let mut buffer = vec![0u8; LONGEST];
        while let Some(length) = carried.answer(served, &destination, &mut buffer) {
            let answer = buffer.get(..length).unwrap_or_default();
            if datagram::send(served.socket, answer, from, to).is_ok() {
                received += length as u64;
            }
            carried.touch(served);
        }
        *carried.way() = Way::Ended;
        (carried.sent.load(Ordering::Relaxed), received)
    }
}

/// Serves `socket` on threads of its own: gives each new sender's datagrams
/// to `each`, as one connection, on a thread of that connection.
///
/// The socket may be in any network. A connection that is joined ends when
/// neither side has sent anything for `idle`. No more than
/// `max_connections` are served at the same time: the datagrams of a sender
/// that finds no room are lost until one of them has ended.
pub fn serve(
    socket: UdpSocket,
    max_connections: usize,
    idle: Duration,
    each: impl Fn(Connection<'_>) + Send + Sync + 'static,
) -> io::Result<Serving> {
    // A datagram that has gone before it is read must not hold the serving
    // thread, which would then miss the order to stop.
    socket.set_nonblocking(true)?;
    datagram::say_local_address(&socket)?;
    Serving::start(move |stopped, _| run(&socket, &stopped, max_connections, idle, &each))
}

/// What the threads of one serving share.
#[derive(Debug)]
struct Served<'a> {
    socket: &'a UdpSocket,
    /// Readable once the serving is to stop.
    stopped: &'a UnixStream,
    idle: Duration,
    /// When the serving started, which the time of a datagram is counted
    /// from.
    started: Instant,
    connections: Mutex<HashMap<Ends, Arc<Carried>>>,
}

/// What one connection carries toward its destination.
#[derive(Debug)]
struct Carried {
    way: Mutex<Way>,
    /// How many bytes went to the destination.
    sent: AtomicU64,
    /// When a datagram last went either way, in milliseconds since the
    /// serving started.
    last: AtomicU64,
}

/// Where the datagrams of a sender go.
#[derive(Debug)]
enum Way {
    /// The caller's function has not joined the connection yet, and they
    /// are kept.
    Kept(Vec<Vec<u8>>),
    /// To this socket.
    Open(Arc<UdpSocket>),
    /// Nowhere: the connection has ended.
    Ended,
}

/// Gives each new sender a connection and a thread, and each datagram to
/// the connection of its sender, until the serving is to stop. Then waits
/// for the threads, which each see that it stops.
fn run(
    socket: &UdpSocket,
    stopped: &UnixStream,
    max_connections: usize,
    idle: Duration,
    each: &(dyn Fn(Connection<'_>) + Sync),
) {
    let served = Served {
        socket,
        stopped,
        idle,
        started: Instant::now(),
        connections: Mutex::default(),
    };
    let served = &served;
    thread::scope(|scope| {
        let mut number = 0;
        let mut buffer = vec![0u8; LONGEST];
        while let Some(received) = served.next(&mut buffer) {
            let Received { length, from, to } = received;
            let datagram = buffer.get(..length).unwrap_or_default();
            let ends = (from, to);
            let known = served.connections().get(&ends).cloned();
            if let Some(carried) = known {
                carried.take(served, datagram);
                continue;
            }
            if served.connections().len() >= max_connections {
                continue;
            }
            number += 1;
            let carried = Arc::new(Carried {
                way: Mutex::new(Way::Kept(vec![datagram.to_vec()])),
                sent: AtomicU64::new(0),
                last: AtomicU64::new(served.now()),
            });
            served.connections().insert(ends, Arc::clone(&carried));
            let carrying = thread::Builder::new().spawn_scoped(scope, move || {
                each(Connection {
                    number,
                    ends,
                    carried: &carried,
                    served,
                });
                *carried.way() = Way::Ended;
                served.connections().remove(&ends);
            });
            if carrying.is_err() {
                // No thread could be started, so the datagram is lost.
                served.connections().remove(&ends);
            }
        }
    });
}

impl Served<'_> {
    /// Waits for the next datagram, or `None` when the serving is to stop.
    fn next(&self, buffer: &mut [u8]) -> Option<Received> {
        loop {
            // The order to stop is looked for before each datagram, so that
            // a socket that is never quiet cannot hide it.
            let mut watch = [
                PollFd::new(self.stopped, PollFlags::IN),
                PollFd::new(self.socket, PollFlags::IN),
            ];
            match poll(&mut watch, None) {
                Ok(_) => {}
                Err(Errno::INTR) => continue,
                // A thread that can no longer watch its sockets stops serving.
                Err(_) => return None,
            }
            if !watch[0].revents().is_empty() {
                return None;
            }
            match datagram::receive(self.socket, buffer) {
                Ok(received) => return Some(received),
                Err(error) if not_now(&error) => {}
                Err(_) => {
                    // The socket cannot be read for now. Wait a moment, or
                    // for the order to stop.
                    let pause = Timespec {
                        tv_sec: 0,
                        tv_nsec: 50_000_000,
                    };
                    let mut stop = [PollFd::new(self.stopped, PollFlags::IN)];
                    let _ = poll(&mut stop, Some(&pause));
                }
            }
        }
    }

    /// The time now, in milliseconds since the serving started.
    fn now(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Locks the connections, whatever happened to a thread that held them
    /// before.
    fn connections(&self) -> MutexGuard<'_, HashMap<Ends, Arc<Carried>>> {
        self.connections
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl Carried {
    /// Takes one datagram of the sender: keeps it, sends it on, or loses it,
    /// as the connection stands.
    fn take(&self, served: &Served<'_>, datagram: &[u8]) {
        match &mut *self.way() {
            Way::Kept(kept) if kept.len() < KEPT => kept.push(datagram.to_vec()),
            Way::Open(destination) => self.send(served, destination, datagram),
            Way::Kept(_) | Way::Ended => {}
        }
    }

    /// Sends one datagram to the destination.
    fn send(&self, served: &Served<'_>, destination: &UdpSocket, datagram: &[u8]) {
        let refused = |sent: &io::Result<usize>| matches!(sent, Err(error) if error.kind() == ErrorKind::ConnectionRefused);
        let mut sent = destination.send(datagram);
        if refused(&sent) {
            // That was the network's word on an earlier datagram, which the
            // system gives in the place of sending this one.
            sent = destination.send(datagram);
        }
        if sent.is_ok() {
            self.sent
                .fetch_add(datagram.len() as u64, Ordering::Relaxed);
        }
        // A sender that goes on writing keeps its connection.
        self.touch(served);
    }

    /// Waits for the next datagram that comes back from the destination,
    /// and returns its length. `None` means that the connection is over:
    /// it has been quiet for too long, or the serving is to stop.
    fn answer(
        &self,
        served: &Served<'_>,
        destination: &UdpSocket,
        buffer: &mut [u8],
    ) -> Option<usize> {
        loop {
            let quiet = served
                .now()
                .saturating_sub(self.last.load(Ordering::Relaxed));
            let left = served.idle.checked_sub(Duration::from_millis(quiet))?;
            if left.is_zero() {
                return None;
            }
            let left = Timespec {
                tv_sec: i64::try_from(left.as_secs()).unwrap_or(i64::MAX),
                tv_nsec: left.subsec_nanos().into(),
            };
            let mut watch = [
                PollFd::new(served.stopped, PollFlags::IN),
                PollFd::new(destination, PollFlags::IN),
            ];
            match poll(&mut watch, Some(&left)) {
                Ok(_) => {}
                Err(Errno::INTR) => continue,
                Err(_) => return None,
            }
            if !watch[0].revents().is_empty() {
                return None;
            }
            if watch[1].revents().is_empty() {
                continue;
            }
            match destination.recv(buffer) {
                Ok(length) => return Some(length),
                // The network's word on an earlier datagram ends nothing.
                Err(error) if not_now(&error) => {}
                Err(error) if error.kind() == ErrorKind::ConnectionRefused => {}
                Err(_) => return None,
            }
        }
    }

    /// Notes that a datagram went one way or the other.
    fn touch(&self, served: &Served<'_>) {
        self.last.store(served.now(), Ordering::Relaxed);
    }

    /// Locks the way, whatever happened to a thread that held it before.
    fn way(&self) -> MutexGuard<'_, Way> {
        self.way.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Whether a socket that does not wait had nothing to give, or was
/// interrupted.
fn not_now(error: &io::Error) -> bool {
    matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted)
}
