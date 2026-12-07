//! What a stream of bytes is carried with, whichever kind of socket carries
//! it: serves a listening socket on a single `epoll` loop, runs callers'
//! synchronous decision functions on cached workers, and joins accepted
//! connections with zero-copy `splice(2)` when available.

use std::collections::{HashMap, VecDeque};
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

use crate::copy::{Half, Pump, Step};
use crate::idle::{self, Idle};
use crate::workers::Workers;
use crate::{OnEnd, Serving, Wake};

/// Token for the `eventfd` that wakes the `epoll` loop.
const WAKE: u64 = 0;

/// Token for the listening socket.
const LISTENER: u64 = 1;

/// Pause after a transient accept error (such as running out of descriptors).
const ACCEPT_PAUSE: Duration = Duration::from_millis(50);

/// Maximum `epoll` events pulled per wait call.
const EVENT_BATCH: usize = 64;

/// A connection that carries a stream of bytes: one of TCP, or one of a
/// Unix socket. Either can be joined to either.
pub trait Stream: carried::Carried {}

impl Stream for TcpStream {}
impl Stream for UnixStream {}

/// What the crate does with a connection of either kind. Nothing outside
/// the crate can name it, so no other kind can be added.
pub(crate) mod carried {
    use std::fmt::Debug;

    use super::{AsFd, Read, Shutdown, TcpStream, UnixStream, Write, io};

    pub trait Carried: AsFd + Debug + Send + Sync + 'static {
        /// Reads available bytes without looping.
        fn read_once(&self, buffer: &mut [u8]) -> io::Result<usize>;
        /// Writes as many bytes as the socket takes without looping.
        fn write_once(&self, bytes: &[u8]) -> io::Result<usize>;
        /// Ends one way of the connection, or both.
        fn end(&self, how: Shutdown);
        /// Clears any pre-join timeouts, turns off Nagle where applicable,
        /// and switches the socket to non-blocking mode for the `epoll` loop.
        fn prepare_joined(&self) -> io::Result<()>;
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

        fn prepare_joined(&self) -> io::Result<()> {
            let _ = self.set_read_timeout(None);
            let _ = self.set_write_timeout(None);
            // Without waiting for a full packet.
            let _ = self.set_nodelay(true);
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

        fn prepare_joined(&self) -> io::Result<()> {
            let _ = self.set_read_timeout(None);
            let _ = self.set_write_timeout(None);
            self.set_nonblocking(true)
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
    prefix: Vec<u8>,
    on_end: Option<OnEnd>,
    inbox: Arc<Inbox<C>>,
    pre_join: Arc<PreJoin>,
    handed_off: bool,
}

impl<C: Stream> fmt::Debug for Connection<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("number", &self.number)
            .field("client", &self.client)
            .field("prefix_len", &self.prefix.len())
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
        if self.prefix.is_empty() {
            self.prefix = bytes;
        } else {
            self.prefix.extend_from_slice(&bytes);
        }
        self
    }

    /// Registers a function to run once the joined connection has ended,
    /// with the bytes that went to the destination and the bytes that came
    /// back.
    ///
    /// It runs on the serving loop thread, so it should stay brief and
    /// non-blocking. It is not called if the connection is never joined.
    pub fn on_end(mut self, f: impl FnOnce(u64, u64) + Send + 'static) -> Self {
        self.on_end = Some(Box::new(f));
        self
    }

    /// Joins the connection to `destination`, which may be of either kind:
    /// hands both sockets off immediately to the serving loop so bytes flow
    /// both ways until both sides finish sending, one breaks, neither sends
    /// for the quiet time, or the serving stops.
    pub fn join<D: Stream>(mut self, destination: D) {
        self.handed_off = true;
        let Some(client) = self.client.take() else {
            return;
        };
        let destination: Box<dyn Carried> = Box::new(destination);
        if self.pre_join.take_or_stop(self.number, &*destination) {
            client.end(Shutdown::Both);
        }
        self.inbox.push(Command::Join {
            id: self.number,
            client,
            destination,
            prefix: std::mem::take(&mut self.prefix),
            on_end: self.on_end.take(),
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
    max_connections: usize,
    idle: Option<Duration>,
    each: impl Fn(Connection<L::Client>) + Send + Sync + 'static,
) -> io::Result<Serving> {
    // A connection that has gone before it is accepted must not hold the
    // serving loop.
    listener.never_wait()?;
    let wake = Arc::new(Wake::new()?);
    let epoll = epoll::create(CreateFlags::CLOEXEC)?;
    let pump = Pump::new()?;
    epoll::add(&epoll, &*wake, EventData::new_u64(WAKE), EventFlags::IN)?;
    let listener_armed = max_connections > 0;
    if listener_armed {
        epoll::add(
            &epoll,
            &listener,
            EventData::new_u64(LISTENER),
            EventFlags::IN,
        )?;
    }
    let loop_wake = Arc::clone(&wake);
    Serving::spawn(wake, move || {
        let inbox = Arc::new(Inbox::new(Arc::clone(&loop_wake)));
        let workers = Workers::new(each);
        let mut engine = Engine {
            epoll,
            listener: Some(listener),
            listener_armed,
            accept_resume: None,
            wake: loop_wake,
            max_connections,
            active: 0,
            next_id: 0,
            pump,
            idle: idle.map(Idle::new),
            joined: HashMap::new(),
            pre_join: Arc::new(PreJoin::default()),
            inbox,
            workers,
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
        prefix: Vec<u8>,
        on_end: Option<OnEnd>,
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
        self.lock().sockets.remove(&id);
    }

    /// Removes `id` from pre-join tracking. If stopping already started,
    /// immediately shuts down `destination` and returns `true`.
    fn take_or_stop(&self, id: u64, destination: &dyn Carried) -> bool {
        let mut state = self.lock();
        state.sockets.remove(&id);
        if state.ended {
            destination.end(Shutdown::Both);
            true
        } else {
            false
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
    }

    fn lock(&self) -> MutexGuard<'_, PreJoinState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One joined stream pair carried by the `epoll` loop.
struct Joined<C: Stream> {
    client: Arc<C>,
    dest: Box<dyn Carried>,
    client_events: Option<EventFlags>,
    dest_events: Option<EventFlags>,
    to_dest: Half,
    to_client: Half,
    last: Instant,
    on_end: Option<OnEnd>,
}

struct Engine<L: Listening, F> {
    epoll: OwnedFd,
    listener: Option<L>,
    listener_armed: bool,
    accept_resume: Option<Instant>,
    wake: Arc<Wake>,
    max_connections: usize,
    active: usize,
    next_id: u64,
    pump: Pump,
    idle: Option<Idle>,
    joined: HashMap<u64, Joined<L::Client>>,
    pre_join: Arc<PreJoin>,
    inbox: Arc<Inbox<L::Client>>,
    workers: Workers<Connection<L::Client>, F>,
}

impl<L, F> Engine<L, F>
where
    L: Listening,
    F: Fn(Connection<L::Client>) + Send + Sync + 'static,
{
    fn run(&mut self) {
        let mut events: Vec<Event> = Vec::with_capacity(EVENT_BATCH);
        let mut commands: Vec<Command<L::Client>> = Vec::new();
        while !self.wake.is_stopped() {
            let now = Instant::now();
            self.resume_accept_if_due(now);
            self.expire_idle(now);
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
                        self.wake.drain();
                        if self.wake.is_stopped() {
                            break;
                        }
                        self.process_inbox(&mut commands);
                    }
                    LISTENER => self.accept_ready(),
                    token => {
                        let (id, is_dest) = decode_token(token);
                        self.handle_socket(id, is_dest, event.flags);
                    }
                }
            }
        }
        self.shutdown(&mut commands);
    }

    fn next_timeout(&self, now: Instant) -> Option<Duration> {
        let accept = self
            .accept_resume
            .map(|at| at.saturating_duration_since(now));
        let quiet = self.idle.as_ref().and_then(|idle| idle.next_timeout(now));
        idle::earlier(accept, quiet)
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
        let want = self.active < self.max_connections && self.accept_resume.is_none();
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

    fn accept_ready(&mut self) {
        while self.active < self.max_connections && self.accept_resume.is_none() {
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
                        prefix: Vec::new(),
                        on_end: None,
                        inbox: Arc::clone(&self.inbox),
                        pre_join: Arc::clone(&self.pre_join),
                        handed_off: false,
                    };
                    if self.workers.submit(connection) {
                        self.active += 1;
                    } else {
                        // No worker thread could be started; `connection` was
                        // dropped inside `submit`, closing its socket.
                        self.pre_join.forget(id);
                    }
                }
                Err(error) if gone_or_not_yet(&error) => break,
                Err(_) => {
                    // The process is out of descriptors or memory. Pause
                    // accepting briefly while active connections keep running.
                    self.accept_resume = Some(Instant::now() + ACCEPT_PAUSE);
                    break;
                }
            }
        }
        self.sync_listener();
    }

    fn process_inbox(&mut self, commands: &mut Vec<Command<L::Client>>) {
        commands.clear();
        self.inbox.drain(commands);
        for command in commands.drain(..) {
            match command {
                Command::Closed => {
                    self.active = self.active.saturating_sub(1);
                    self.sync_listener();
                }
                Command::Join {
                    id,
                    client,
                    destination,
                    prefix,
                    on_end,
                } => self.on_join(id, client, destination, prefix, on_end),
            }
        }
    }

    fn on_join(
        &mut self,
        id: u64,
        client: Arc<L::Client>,
        dest: Box<dyn Carried>,
        prefix: Vec<u8>,
        on_end: Option<OnEnd>,
    ) {
        let zero_idle = self.idle.as_ref().is_some_and(|i| i.limit().is_zero());
        if zero_idle || client.prepare_joined().is_err() || dest.prepare_joined().is_err() {
            client.end(Shutdown::Both);
            dest.end(Shutdown::Both);
            self.active = self.active.saturating_sub(1);
            self.sync_listener();
            if let Some(f) = on_end {
                f(0, 0);
            }
            return;
        }
        let mut to_dest = Half::with_prefix(prefix);
        if to_dest.has_pending() && matches!(Pump::flush(&mut to_dest, &*dest), Step::Broken) {
            let sent = to_dest.bytes;
            client.end(Shutdown::Both);
            dest.end(Shutdown::Both);
            self.active = self.active.saturating_sub(1);
            self.sync_listener();
            if let Some(f) = on_end {
                f(sent, 0);
            }
            return;
        }
        let now = Instant::now();
        let mut entry = Joined {
            client,
            dest,
            client_events: None,
            dest_events: None,
            to_dest,
            to_client: Half::default(),
            last: now,
            on_end,
        };
        let registered = sync_pair(&self.epoll, id, &mut entry);
        if !registered {
            let sent = entry.to_dest.bytes;
            unregister_pair(&self.epoll, &mut entry);
            entry.client.end(Shutdown::Both);
            entry.dest.end(Shutdown::Both);
            self.active = self.active.saturating_sub(1);
            self.sync_listener();
            if let Some(f) = entry.on_end {
                f(sent, 0);
            }
            return;
        }
        self.joined.insert(id, entry);
        if let Some(idle) = &mut self.idle {
            idle.schedule(id, now);
        }
    }

    fn handle_socket(&mut self, id: u64, is_dest: bool, flags: EventFlags) {
        let Some(entry) = self.joined.get_mut(&id) else {
            return;
        };
        let writable = flags.intersects(EventFlags::OUT | EventFlags::ERR | EventFlags::HUP);
        let readable = flags.intersects(EventFlags::IN | EventFlags::ERR | EventFlags::HUP);
        let mut written = false;
        let mut broken = false;

        if is_dest {
            if writable && entry.to_dest.has_pending() {
                match Pump::flush(&mut entry.to_dest, &*entry.dest) {
                    Step::Open { written: w } | Step::Eof { written: w } => written |= w,
                    Step::Broken => broken = true,
                }
            }
            if !broken && readable && !entry.to_client.eof && !entry.to_client.has_pending() {
                match self
                    .pump
                    .transfer(&mut entry.to_client, &*entry.dest, &*entry.client)
                {
                    Step::Open { written: w } | Step::Eof { written: w } => written |= w,
                    Step::Broken => broken = true,
                }
            }
        } else {
            if writable && entry.to_client.has_pending() {
                match Pump::flush(&mut entry.to_client, &*entry.client) {
                    Step::Open { written: w } | Step::Eof { written: w } => written |= w,
                    Step::Broken => broken = true,
                }
            }
            if !broken && readable && !entry.to_dest.eof && !entry.to_dest.has_pending() {
                match self
                    .pump
                    .transfer(&mut entry.to_dest, &*entry.client, &*entry.dest)
                {
                    Step::Open { written: w } | Step::Eof { written: w } => written |= w,
                    Step::Broken => broken = true,
                }
            }
        }

        if broken {
            self.finish(id, false);
            return;
        }
        if written {
            entry.last = Instant::now();
        }
        if entry.to_dest.eof && entry.to_client.eof {
            self.finish(id, true);
            return;
        }
        if !sync_pair(&self.epoll, id, entry) {
            self.finish(id, false);
        }
    }

    fn expire_idle(&mut self, now: Instant) {
        let Some(mut idle) = self.idle.take() else {
            return;
        };
        let mut expired = Vec::new();
        idle.expire(
            now,
            |id| self.joined.get(&id).map(|entry| entry.last),
            |id| expired.push(id),
        );
        self.idle = Some(idle);
        for id in expired {
            self.finish(id, false);
        }
    }

    fn finish(&mut self, id: u64, clean: bool) {
        let Some(mut entry) = self.joined.remove(&id) else {
            return;
        };
        unregister_pair(&self.epoll, &mut entry);
        if !clean {
            entry.client.end(Shutdown::Both);
            entry.dest.end(Shutdown::Both);
        }
        let (sent, received) = (entry.to_dest.bytes, entry.to_client.bytes);
        let on_end = entry.on_end.take();
        drop(entry);
        self.active = self.active.saturating_sub(1);
        self.sync_listener();
        if let Some(idle) = &mut self.idle {
            let joined = &self.joined;
            idle.compact(joined.len(), |id| joined.contains_key(&id));
        }
        if let Some(f) = on_end {
            f(sent, received);
        }
    }

    fn shutdown(&mut self, commands: &mut Vec<Command<L::Client>>) {
        if let Some(listener) = self.listener.take() {
            if self.listener_armed {
                let _ = epoll::delete(&self.epoll, &listener);
                self.listener_armed = false;
            }
            drop(listener);
        }
        let ids: Vec<u64> = self.joined.keys().copied().collect();
        for id in ids {
            self.finish(id, false);
        }
        self.pre_join.end();
        self.workers.shutdown();
        commands.clear();
        self.inbox.drain(commands);
        for command in commands.drain(..) {
            if let Command::Join {
                client,
                destination,
                on_end,
                ..
            } = command
            {
                client.end(Shutdown::Both);
                destination.end(Shutdown::Both);
                if let Some(f) = on_end {
                    f(0, 0);
                }
            }
        }
    }
}

fn client_token(id: u64) -> EventData {
    EventData::new_u64(id << 1)
}

fn dest_token(id: u64) -> EventData {
    EventData::new_u64((id << 1) | 1)
}

fn decode_token(token: u64) -> (u64, bool) {
    (token >> 1, (token & 1) != 0)
}

/// Synchronizes `epoll` interest flags for both ends of a joined pair.
///
/// An end with no wanted events is removed from `epoll` completely so a
/// half-closed socket cannot spin on `EPOLLHUP`.
fn sync_pair<C: Stream>(epoll: &OwnedFd, id: u64, entry: &mut Joined<C>) -> bool {
    let mut want_client = EventFlags::empty();
    if !entry.to_dest.eof && !entry.to_dest.has_pending() {
        want_client |= EventFlags::IN;
    }
    if entry.to_client.has_pending() {
        want_client |= EventFlags::OUT;
    }

    let mut want_dest = EventFlags::empty();
    if !entry.to_client.eof && !entry.to_client.has_pending() {
        want_dest |= EventFlags::IN;
    }
    if entry.to_dest.has_pending() {
        want_dest |= EventFlags::OUT;
    }

    sync_fd(
        epoll,
        &*entry.client,
        client_token(id),
        &mut entry.client_events,
        want_client,
    ) && sync_fd(
        epoll,
        &*entry.dest,
        dest_token(id),
        &mut entry.dest_events,
        want_dest,
    )
}

fn sync_fd(
    epoll: &OwnedFd,
    socket: &dyn Carried,
    token: EventData,
    current: &mut Option<EventFlags>,
    want: EventFlags,
) -> bool {
    let target = (!want.is_empty()).then_some(want);
    if *current == target {
        return true;
    }
    let result = match (*current, target) {
        (None, Some(flags)) => epoll::add(epoll, socket.as_fd(), token, flags),
        (Some(_), Some(flags)) => epoll::modify(epoll, socket.as_fd(), token, flags),
        (Some(_), None) => epoll::delete(epoll, socket.as_fd()),
        (None, None) => Ok(()),
    };
    if result.is_ok() {
        *current = target;
        true
    } else {
        false
    }
}

fn unregister_pair<C: Stream>(epoll: &OwnedFd, entry: &mut Joined<C>) {
    if entry.client_events.take().is_some() {
        let _ = epoll::delete(epoll, &*entry.client);
    }
    if entry.dest_events.take().is_some() {
        let _ = epoll::delete(epoll, entry.dest.as_fd());
    }
}

/// Whether accepting failed only because the connection left, or because
/// there was none after all.
fn gone_or_not_yet(error: &io::Error) -> bool {
    use io::ErrorKind::{ConnectionAborted, Interrupted, WouldBlock};
    matches!(error.kind(), ConnectionAborted | Interrupted | WouldBlock)
}
