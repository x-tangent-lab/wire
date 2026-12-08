//! What a stream of bytes is carried with, whichever kind of socket carries
//! it: serves a listening socket on a single `epoll` loop, runs callers'
//! synchronous decision functions on cached workers, and delegates joined
//! pairs to [`crate::bridge::PairPool`].

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::io::{self, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use rustix::buffer::spare_capacity;
use rustix::event::epoll::{self, CreateFlags, Event, EventData, EventFlags};
use rustix::io::Errno;

use crate::bridge::{JoinOptions, PairPool, WAKE, decode_token};
use crate::copy::Pump;
use crate::idle;
use crate::socket::{self, Keepalive};
use crate::workers::Workers;
use crate::{
    Config, Counters, EndReason, Ended, Event as WireEvent, EventHook, Serving, Wake, emit_event,
    invoke_on_end,
};

/// Token for the listening socket.
const LISTENER: u64 = 1;

/// Pause after a transient accept error (such as running out of descriptors).
const ACCEPT_PAUSE: Duration = Duration::from_millis(50);

/// Maximum `epoll` events pulled per wait call.
const EVENT_BATCH: usize = 64;

/// A connection that carries a stream of bytes: TCP, Unix domain socket, or
/// Linux `AF_VSOCK`. Any kind can be joined to any other.
pub trait Stream: carried::Carried {}

impl Stream for TcpStream {}
impl Stream for UnixStream {}

/// What the crate does with a connection of any stream kind. Nothing outside
/// the crate can name it, so no other kind can be added.
pub(crate) mod carried {
    use std::fmt::Debug;
    use std::sync::Arc;

    use super::{AsFd, Keepalive, Read, Shutdown, TcpStream, UnixStream, Write, io, socket};

    pub trait Carried: AsFd + Debug + Send + Sync + 'static {
        /// Reads available bytes without looping.
        fn read_once(&self, buffer: &mut [u8]) -> io::Result<usize>;
        /// Writes as many bytes as the socket takes without looping.
        fn write_once(&self, bytes: &[u8]) -> io::Result<usize>;
        /// Ends one way of the connection, or both.
        fn end(&self, how: Shutdown);
        /// Clears pre-join timeouts, applies optional TCP keepalive and
        /// `TCP_NODELAY`, and switches the socket to non-blocking mode.
        fn prepare_joined(&self, keepalive: Option<Keepalive>) -> io::Result<()>;
    }

    impl Carried for TcpStream {
        fn read_once(&self, buffer: &mut [u8]) -> io::Result<usize> {
            (&*self).read(buffer)
        }

        fn write_once(&self, bytes: &[u8]) -> io::Result<usize> {
            (&*self).write(bytes)
        }

        fn end(&self, how: Shutdown) {
            let _ = self.shutdown(how);
        }

        fn prepare_joined(&self, keepalive: Option<Keepalive>) -> io::Result<()> {
            let _ = self.set_read_timeout(None);
            let _ = self.set_write_timeout(None);
            // Without waiting for a full packet.
            let _ = self.set_nodelay(true);
            if let Some(keepalive) = keepalive {
                let _ = socket::apply_keepalive(self.as_fd(), keepalive);
            }
            self.set_nonblocking(true)
        }
    }

    impl Carried for UnixStream {
        fn read_once(&self, buffer: &mut [u8]) -> io::Result<usize> {
            (&*self).read(buffer)
        }

        fn write_once(&self, bytes: &[u8]) -> io::Result<usize> {
            (&*self).write(bytes)
        }

        fn end(&self, how: Shutdown) {
            let _ = self.shutdown(how);
        }

        fn prepare_joined(&self, _keepalive: Option<Keepalive>) -> io::Result<()> {
            let _ = self.set_read_timeout(None);
            let _ = self.set_write_timeout(None);
            self.set_nonblocking(true)
        }
    }

    impl<C: Carried> Carried for Arc<C> {
        fn read_once(&self, buffer: &mut [u8]) -> io::Result<usize> {
            (**self).read_once(buffer)
        }

        fn write_once(&self, bytes: &[u8]) -> io::Result<usize> {
            (**self).write_once(bytes)
        }

        fn end(&self, how: Shutdown) {
            (**self).end(how);
        }

        fn prepare_joined(&self, keepalive: Option<Keepalive>) -> io::Result<()> {
            (**self).prepare_joined(keepalive)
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
/// function decides what to do with.
///
/// Calling [`join`](Self::join) hands both sockets off immediately to the
/// serving loop and frees the worker thread. Returning without joining
/// closes the connection.
pub struct Connection<C: Stream> {
    number: u64,
    client: Option<Arc<C>>,
    opts: JoinOptions,
    inbox: Arc<Inbox<C>>,
    pre_join: Arc<PreJoin>,
    handed_off: bool,
}

impl<C: Stream> fmt::Debug for Connection<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("number", &self.number)
            .field("client", &self.client)
            .field("prefix_to_dest_len", &self.opts.prefix_to_dest.len())
            .field("prefix_to_client_len", &self.opts.prefix_to_client.len())
            .finish_non_exhaustive()
    }
}

impl<C: Stream> Connection<C> {
    /// The number of the connection. They are numbered from 1, in the order
    /// they were accepted.
    pub fn number(&self) -> u64 {
        self.number
    }

    /// The connection itself, to inspect its address, read what it asks for,
    /// and answer it before joining.
    pub fn client(&self) -> &C {
        self.client
            .as_deref()
            .expect("client lives until the connection is joined or dropped")
    }

    /// Attaches leading bytes already read from [`client`](Self::client) so
    /// that they are sent to the destination first once joined.
    pub fn prepend(mut self, bytes: impl Into<Vec<u8>>) -> Self {
        let bytes = bytes.into();
        if self.opts.prefix_to_dest.is_empty() {
            self.opts.prefix_to_dest = bytes;
        } else {
            self.opts.prefix_to_dest.extend_from_slice(&bytes);
        }
        self
    }

    /// Attaches leading bytes to send non-blockingly back to
    /// [`client`](Self::client) first once joined, before copying bytes from
    /// the destination.
    pub fn prepend_to_client(mut self, bytes: impl Into<Vec<u8>>) -> Self {
        let bytes = bytes.into();
        if self.opts.prefix_to_client.is_empty() {
            self.opts.prefix_to_client = bytes;
        } else {
            self.opts.prefix_to_client.extend_from_slice(&bytes);
        }
        self
    }

    /// Overrides the server's quiet time for this connection once joined.
    pub fn idle(mut self, idle: Option<Duration>) -> Self {
        self.opts.idle = Some(idle);
        self
    }

    /// Sets a hard lifetime limit for this connection once joined, even
    /// while bytes continue to flow.
    pub fn max_duration(mut self, limit: Duration) -> Self {
        self.opts.max_duration = Some(limit);
        self
    }

    /// Caps total cumulative bytes carried across both directions once
    /// joined.
    pub fn max_bytes(mut self, limit: u64) -> Self {
        self.opts.max_bytes = Some(limit);
        self
    }

    /// Enables TCP keepalive on whichever ends of this joined connection are
    /// TCP sockets.
    pub fn keepalive(mut self, keepalive: Keepalive) -> Self {
        self.opts.keepalive = Some(keepalive);
        self
    }

    /// Registers a function to run once the joined connection has ended,
    /// receiving an [`Ended`] summary.
    ///
    /// It runs on the serving loop thread, so it should stay brief and
    /// non-blocking. It is not called if the connection is never joined.
    pub fn on_end(mut self, f: impl FnOnce(Ended) + Send + 'static) -> Self {
        self.opts.on_end = Some(Box::new(f));
        self
    }

    /// Joins the connection to `destination`, which may be of any [`Stream`]
    /// kind: hands both sockets off immediately to the serving loop so bytes
    /// flow both ways until both sides finish sending, one breaks, a limit
    /// elapses, or the serving stops.
    pub fn join<D: Stream>(mut self, destination: D) {
        self.handed_off = true;
        let Some(client) = self.client.take() else {
            return;
        };
        let destination: Box<dyn Carried> = Box::new(destination);
        let aborted = self.pre_join.take_or_stop(self.number, &*destination);
        if aborted.is_some() {
            client.end(Shutdown::Both);
        }
        self.inbox.push(Command::Join {
            id: self.number,
            client,
            destination,
            opts: std::mem::take(&mut self.opts),
            aborted,
        });
    }
}

impl<C: Stream> Drop for Connection<C> {
    fn drop(&mut self) {
        if !self.handed_off {
            self.pre_join.forget(self.number);
            // Drop the client before notifying the loop so the descriptor is
            // closed before another connection takes its slot.
            self.client.take();
            self.inbox.push(Command::Closed);
        }
    }
}

/// Serves `listener` on an `epoll` loop, running `each` on cached workers
/// for each accepted connection.
pub(crate) fn serve<L: Listening>(
    listener: L,
    config: Config,
    each: impl Fn(Connection<L::Client>) + Send + Sync + 'static,
) -> io::Result<Serving> {
    // A connection that has gone before it is accepted must not hold the
    // serving loop.
    listener.never_wait()?;
    let wake = Arc::new(Wake::new()?);
    let epoll = epoll::create(CreateFlags::CLOEXEC)?;
    let pump = Pump::new()?;
    epoll::add(&epoll, &*wake, EventData::new_u64(WAKE), EventFlags::IN)?;
    let max_connections = config.max_connections;
    let idle = config.idle;
    let on_event = config.on_event;
    let listener_armed = max_connections > 0;
    if listener_armed {
        epoll::add(
            &epoll,
            &listener,
            EventData::new_u64(LISTENER),
            EventFlags::IN,
        )?;
    }
    let counters = Arc::new(Counters::default());
    let loop_wake = Arc::clone(&wake);
    let loop_counters = Arc::clone(&counters);
    Serving::spawn(wake, counters, move || {
        let inbox = Arc::new(Inbox::new(Arc::clone(&loop_wake)));
        let workers = Workers::new(each, on_event.clone());
        let pool = PairPool::new(pump, idle, Arc::clone(&loop_counters));
        let mut engine = Engine {
            epoll,
            listener: Some(listener),
            listener_armed,
            accept_resume: None,
            wake: loop_wake,
            counters: loop_counters,
            max_connections,
            active: 0,
            next_id: 0,
            pool,
            pre_join: Arc::new(PreJoin::default()),
            inbox,
            workers,
            on_event,
        };
        engine.run();
    })
}

/// Messages sent from decision workers back to the `epoll` loop.
enum Command<C: Stream> {
    Join {
        id: u64,
        client: Arc<C>,
        destination: Box<dyn Carried>,
        opts: JoinOptions,
        aborted: Option<EndReason>,
    },
    Closed,
}

struct Inbox<C: Stream> {
    wake: Arc<Wake>,
    queue: Mutex<VecDeque<Command<C>>>,
}

impl<C: Stream> Inbox<C> {
    fn new(wake: Arc<Wake>) -> Inbox<C> {
        Inbox {
            wake,
            queue: Mutex::new(VecDeque::new()),
        }
    }

    fn push(&self, command: Command<C>) {
        self.queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(command);
        self.wake.notify();
    }

    fn drain(&self, out: &mut Vec<Command<C>>) {
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        out.extend(queue.drain(..));
    }
}

/// Sockets currently inside callers' decision functions, so stopping the
/// serving unblocks reads on them immediately.
#[derive(Default)]
struct PreJoin {
    state: Mutex<PreJoinState>,
}

#[derive(Default)]
struct PreJoinState {
    sockets: HashMap<u64, Arc<dyn Carried>>,
    aborted: HashSet<u64>,
    ended: bool,
}

impl PreJoin {
    fn insert(&self, id: u64, socket: Arc<dyn Carried>) {
        let mut state = self.lock();
        if state.ended {
            socket.end(Shutdown::Both);
        } else {
            state.sockets.insert(id, socket);
        }
    }

    fn forget(&self, id: u64) {
        let mut state = self.lock();
        state.sockets.remove(&id);
        state.aborted.remove(&id);
    }

    /// Aborts a single pre-join connection requested via [`Serving::close`],
    /// unblocking any read in progress on its worker thread.
    fn abort(&self, id: u64) {
        let mut state = self.lock();
        if let Some(socket) = state.sockets.remove(&id) {
            socket.end(Shutdown::Both);
            state.aborted.insert(id);
        }
    }

    /// Removes `id` from pre-join tracking. If stopping already started or
    /// `id` was explicitly closed via [`Serving::close`], shuts down
    /// `destination` immediately and returns the corresponding [`EndReason`].
    fn take_or_stop(&self, id: u64, destination: &dyn Carried) -> Option<EndReason> {
        let mut state = self.lock();
        state.sockets.remove(&id);
        let was_aborted = state.aborted.remove(&id);
        if state.ended {
            destination.end(Shutdown::Both);
            Some(EndReason::Stopped)
        } else if was_aborted {
            destination.end(Shutdown::Both);
            Some(EndReason::Closed)
        } else {
            None
        }
    }

    /// Ends every pre-join socket and marks stopping.
    fn end(&self) {
        let mut state = self.lock();
        state.ended = true;
        for socket in state.sockets.values() {
            socket.end(Shutdown::Both);
        }
        state.sockets.clear();
        state.aborted.clear();
    }

    fn lock(&self) -> MutexGuard<'_, PreJoinState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

struct Engine<L: Listening, F> {
    epoll: OwnedFd,
    listener: Option<L>,
    listener_armed: bool,
    accept_resume: Option<Instant>,
    wake: Arc<Wake>,
    counters: Arc<Counters>,
    max_connections: usize,
    active: usize,
    next_id: u64,
    pool: PairPool,
    pre_join: Arc<PreJoin>,
    inbox: Arc<Inbox<L::Client>>,
    workers: Workers<Connection<L::Client>, F>,
    on_event: Option<EventHook>,
}

impl<L, F> Engine<L, F>
where
    L: Listening,
    F: Fn(Connection<L::Client>) + Send + Sync + 'static,
{
    fn run(&mut self) {
        let mut events: Vec<Event> = Vec::with_capacity(EVENT_BATCH);
        let mut commands: Vec<Command<L::Client>> = Vec::new();
        let mut closes: Vec<u64> = Vec::new();
        while !self.wake.is_stopped() {
            let now = Instant::now();
            if self.wake.is_draining() {
                self.close_listener();
                self.process_inbox(&mut commands);
                self.process_closes(&mut closes);
                let expired = self.pool.expire(&self.epoll, now);
                self.release(expired);
                if self.active == 0 {
                    break;
                }
                if self.wake.drain_deadline().is_some_and(|d| now >= d) {
                    break;
                }
            } else {
                self.resume_accept_if_due(now);
                let expired = self.pool.expire(&self.epoll, now);
                self.release(expired);
            }
            let timeout = self.next_timeout(now);
            let spec = idle::timespec(timeout);
            events.clear();
            match epoll::wait(&self.epoll, spare_capacity(&mut events), spec.as_ref()) {
                Ok(_) => {}
                Err(Errno::INTR) => continue,
                // A thread that can no longer watch its sockets stops serving.
                Err(_) => break,
            }
            for event in events.drain(..) {
                match event.data.u64() {
                    WAKE => {
                        self.wake.drain_events();
                        if self.wake.is_stopped() {
                            break;
                        }
                        if self.wake.is_draining() {
                            self.close_listener();
                        }
                        self.process_inbox(&mut commands);
                        self.process_closes(&mut closes);
                    }
                    LISTENER => {
                        if !self.wake.is_draining() {
                            self.accept_ready();
                        }
                    }
                    token => {
                        let (id, is_dest) = decode_token(token);
                        if self.pool.handle(&self.epoll, id, is_dest, event.flags) {
                            self.release(1);
                        }
                    }
                }
            }
        }
        self.shutdown(&mut commands);
    }

    fn next_timeout(&self, now: Instant) -> Option<Duration> {
        let accept = self
            .accept_resume
            .filter(|_| !self.wake.is_draining())
            .map(|at| at.saturating_duration_since(now));
        let drain = self
            .wake
            .is_draining()
            .then(|| self.wake.drain_deadline())
            .flatten()
            .map(|at| at.saturating_duration_since(now));
        idle::earlier(idle::earlier(accept, drain), self.pool.next_timeout(now))
    }

    fn close_listener(&mut self) {
        if let Some(listener) = self.listener.take() {
            if self.listener_armed {
                let _ = epoll::delete(&self.epoll, &listener);
                self.listener_armed = false;
            }
            drop(listener);
        }
    }

    fn resume_accept_if_due(&mut self, now: Instant) {
        if let Some(at) = self.accept_resume
            && now >= at
        {
            self.accept_resume = None;
            self.sync_listener();
        }
    }

    fn sync_listener(&mut self) {
        let Some(listener) = self.listener.as_ref() else {
            return;
        };
        let want = self.active < self.max_connections
            && self.accept_resume.is_none()
            && !self.wake.is_draining();
        if want && !self.listener_armed {
            if epoll::add(
                &self.epoll,
                listener,
                EventData::new_u64(LISTENER),
                EventFlags::IN,
            )
            .is_ok()
            {
                self.listener_armed = true;
            }
        } else if !want && self.listener_armed {
            let _ = epoll::delete(&self.epoll, listener);
            self.listener_armed = false;
        }
    }

    fn release(&mut self, count: usize) {
        if count == 0 {
            return;
        }
        let actual = count.min(self.active);
        self.active -= actual;
        for _ in 0..actual {
            self.counters.dec_active();
        }
        self.sync_listener();
    }

    fn accept_ready(&mut self) {
        while self.active < self.max_connections
            && self.accept_resume.is_none()
            && !self.wake.is_draining()
        {
            let Some(listener) = self.listener.as_ref() else {
                return;
            };
            match listener.accept() {
                Ok(client) => {
                    self.next_id += 1;
                    let id = self.next_id;
                    let client = Arc::new(client);
                    let shared: Arc<dyn Carried> = client.clone();
                    self.pre_join.insert(id, shared);
                    let connection = Connection {
                        number: id,
                        client: Some(client),
                        opts: JoinOptions::default(),
                        inbox: Arc::clone(&self.inbox),
                        pre_join: Arc::clone(&self.pre_join),
                        handed_off: false,
                    };
                    if self.workers.submit(id, connection) {
                        self.active += 1;
                        self.counters.inc_accepted();
                        self.counters.inc_active();
                    } else {
                        // No worker thread could be started; `connection` was
                        // dropped inside `submit`, closing its socket.
                        self.pre_join.forget(id);
                    }
                }
                Err(error) if gone_or_not_yet(&error) => break,
                Err(error) => {
                    // The process is out of descriptors or memory. Pause
                    // accepting briefly while active connections keep running.
                    emit_event(self.on_event.as_ref(), WireEvent::AcceptError(error));
                    self.accept_resume = Some(Instant::now() + ACCEPT_PAUSE);
                    break;
                }
            }
        }
        self.sync_listener();
    }

    fn process_closes(&mut self, closes: &mut Vec<u64>) {
        closes.clear();
        self.wake.drain_closes(closes);
        for id in closes.drain(..) {
            if self.pool.close_one(&self.epoll, id, EndReason::Closed) {
                self.release(1);
            } else {
                self.pre_join.abort(id);
            }
        }
    }

    fn process_inbox(&mut self, commands: &mut Vec<Command<L::Client>>) {
        commands.clear();
        self.inbox.drain(commands);
        for command in commands.drain(..) {
            match command {
                Command::Closed => self.release(1),
                Command::Join {
                    id,
                    client,
                    destination,
                    opts,
                    aborted,
                } => {
                    if let Some(reason) = aborted {
                        self.counters.inc_joined();
                        client.end(Shutdown::Both);
                        destination.end(Shutdown::Both);
                        self.release(1);
                        invoke_on_end(
                            opts.on_end,
                            Ended {
                                sent: 0,
                                received: 0,
                                duration: Duration::ZERO,
                                reason,
                            },
                        );
                    } else if !self
                        .pool
                        .add(&self.epoll, id, Box::new(client), destination, opts)
                    {
                        self.release(1);
                    }
                }
            }
        }
    }

    fn shutdown(&mut self, commands: &mut Vec<Command<L::Client>>) {
        self.close_listener();
        let closed = self.pool.close_all(&self.epoll);
        self.release(closed);
        self.pre_join.end();
        self.workers.shutdown();
        commands.clear();
        self.inbox.drain(commands);
        for command in commands.drain(..) {
            match command {
                Command::Closed => self.release(1),
                Command::Join {
                    client,
                    destination,
                    opts,
                    aborted,
                    ..
                } => {
                    client.end(Shutdown::Both);
                    destination.end(Shutdown::Both);
                    self.release(1);
                    invoke_on_end(
                        opts.on_end,
                        Ended {
                            sent: 0,
                            received: 0,
                            duration: Duration::ZERO,
                            reason: aborted.unwrap_or(EndReason::Stopped),
                        },
                    );
                }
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
