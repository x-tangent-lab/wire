//! UDP: serves a socket on a single `epoll` loop with `recvmmsg(2)` and
//! `sendmmsg(2)` batching, and joins the datagrams of each sender to the
//! socket that the caller's function opens for them.
//!
//! UDP has no connections, so one is made of all the datagrams that one
//! sender writes to one address of the socket. It starts with the first of
//! them, and ends when neither side has sent anything for a while, or when
//! a per-connection lifetime or byte limit is reached.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;
use std::io::{self, ErrorKind};
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::os::fd::OwnedFd;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use rustix::buffer::spare_capacity;
use rustix::event::epoll::{self, CreateFlags, Event, EventData, EventFlags};
use rustix::io::Errno;

use crate::bridge::WAKE;
use crate::datagram::{self, RecvBatch, ReplyBatch};
use crate::idle::{self, Deadlines};
use crate::socket;
use crate::workers::Workers;
use crate::{
    Config, Counters, EndReason, Ended, Event as WireEvent, EventHook, OnEnd, Serving, Wake,
    emit_event, invoke_on_end,
};

/// Default quiet timeout for UDP sessions when [`Config::idle`] is omitted
/// (RFC 4787 minimum UDP NAT mapping lifetime).
const DEFAULT_IDLE: Duration = Duration::from_secs(120);

/// How many datagrams of a sender are kept while the caller's function has
/// not joined its connection yet. The ones that come beyond are lost.
const KEPT: usize = 64;

/// Token for the served UDP socket.
const SOCKET: u64 = 1;

/// Maximum `recvmmsg` batches pulled per `epoll` event before yielding to
/// destination reply sockets.
const INCOMING_ROUNDS: usize = 4;

/// Maximum `recvmmsg` reply rounds read from one destination socket per
/// `epoll` event before yielding to other sessions.
const REPLY_ROUNDS: usize = 4;

/// Maximum `epoll` events pulled per wait call.
const EVENT_BATCH: usize = 64;

/// Pause after a transient receive error on the served socket.
const SOCKET_PAUSE: Duration = Duration::from_millis(50);

/// Who a connection is with: the sender, and the address of the socket that
/// it writes to.
type Ends = (SocketAddr, Option<IpAddr>);

/// Binds a UDP socket with `SO_REUSEADDR` and `SO_REUSEPORT` so multiple
/// independent [`Serving`] loops can share one port across cores.
pub fn bind_reuseport(addr: SocketAddr) -> io::Result<UdpSocket> {
    socket::bind_udp_reuseport(addr)
}

/// Opens a UDP socket bound to local IP `source` (ephemeral port) and
/// connected to `target`.
pub fn connect_from(source: IpAddr, target: SocketAddr) -> io::Result<UdpSocket> {
    socket::connect_udp_from(source, target)
}

/// The datagrams of one sender, which the caller's function decides what to
/// do with.
///
/// Calling [`join`](Self::join) hands the destination socket off immediately
/// to the serving loop (which flushes buffered datagrams in arrival order
/// first) and frees the worker thread. Returning without joining discards
/// the buffered datagrams, and the sender's next datagram starts a new
/// connection.
pub struct Connection {
    number: u64,
    ends: Ends,
    first: Vec<u8>,
    idle: Option<Duration>,
    max_duration: Option<Duration>,
    max_bytes: Option<u64>,
    on_end: Option<OnEnd>,
    inbox: Arc<Inbox>,
    handed_off: bool,
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("number", &self.number)
            .field("from", &self.ends.0)
            .field("to", &self.ends.1)
            .field("first_len", &self.first.len())
            .finish_non_exhaustive()
    }
}

impl Connection {
    /// The number of the connection. They are numbered from 1, in the order
    /// their first datagrams came.
    pub fn number(&self) -> u64 {
        self.number
    }

    /// The address of the sender.
    pub fn from(&self) -> SocketAddr {
        self.ends.0
    }

    /// The local address of the served socket that the first datagram was
    /// sent to, when the system reported it.
    pub fn to(&self) -> Option<IpAddr> {
        self.ends.1
    }

    /// The payload of the first datagram that started this connection.
    pub fn first(&self) -> &[u8] {
        &self.first
    }

    /// Overrides the server's quiet time for this UDP connection once joined.
    pub fn idle(mut self, idle: Duration) -> Self {
        self.idle = Some(idle);
        self
    }

    /// Sets a hard lifetime limit for this UDP connection once joined, even
    /// while datagrams continue to flow.
    pub fn max_duration(mut self, limit: Duration) -> Self {
        self.max_duration = Some(limit);
        self
    }

    /// Caps total cumulative bytes carried across both directions. A
    /// datagram that would exceed the cap is dropped and ends the session.
    pub fn max_bytes(mut self, limit: u64) -> Self {
        self.max_bytes = Some(limit);
        self
    }

    /// Registers a function to run once the joined connection has ended,
    /// receiving an [`Ended`] summary.
    ///
    /// It runs on the serving loop thread, so it should stay brief and
    /// non-blocking. It is not called if the connection is never joined.
    pub fn on_end(mut self, f: impl FnOnce(Ended) + Send + 'static) -> Self {
        self.on_end = Some(Box::new(f));
        self
    }

    /// Joins the connection to `destination`, a socket that is connected to
    /// where the datagrams go: hands it off immediately to the serving loop,
    /// which sends the buffered datagrams in arrival order first, forwards
    /// later datagrams from the sender, and relays answers back from the
    /// address the sender wrote to.
    pub fn join(mut self, destination: UdpSocket) {
        self.handed_off = true;
        self.inbox.push(Command::Join {
            id: self.number,
            destination,
            idle: self.idle,
            max_duration: self.max_duration,
            max_bytes: self.max_bytes,
            on_end: self.on_end.take(),
        });
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if !self.handed_off {
            self.inbox.push(Command::Closed(self.number));
        }
    }
}

/// Serves `socket` on an `epoll` loop configured by `config`: gives each new
/// sender's datagrams to `each`, as one connection, on a cached worker thread.
///
/// The socket may be in any network. A connection that is joined ends when
/// neither side has sent anything for `config.idle` (defaulting to 2 minutes
/// per RFC 4787 when omitted, unless overridden per connection). No more than
/// `config.max_connections` are served at the same time: the datagrams of a
/// sender that finds no room are lost until one of them has ended.
pub fn serve(
    socket: UdpSocket,
    config: Config,
    each: impl Fn(Connection) + Send + Sync + 'static,
) -> io::Result<Serving> {
    // A datagram that has gone before it is read must not hold the serving
    // loop.
    socket.set_nonblocking(true)?;
    datagram::say_local_address(&socket)?;
    let wake = Arc::new(Wake::new()?);
    let epoll = epoll::create(CreateFlags::CLOEXEC)?;
    epoll::add(&epoll, &*wake, EventData::new_u64(WAKE), EventFlags::IN)?;
    let max_connections = config.max_connections;
    let default_idle = config.idle.unwrap_or(DEFAULT_IDLE);
    let on_event = config.on_event;
    let socket_armed = max_connections > 0;
    if socket_armed {
        epoll::add(&epoll, &socket, EventData::new_u64(SOCKET), EventFlags::IN)?;
    }
    let counters = Arc::new(Counters::default());
    let loop_wake = Arc::clone(&wake);
    let loop_counters = Arc::clone(&counters);
    Serving::spawn(wake, counters, move || {
        let inbox = Arc::new(Inbox::new(Arc::clone(&loop_wake)));
        let workers = Workers::new(each, on_event.clone());
        let mut engine = Engine {
            epoll,
            socket: Some(socket),
            socket_armed,
            socket_resume: None,
            wake: loop_wake,
            counters: loop_counters,
            max_connections,
            default_idle,
            next_id: 0,
            deadlines: Deadlines::new(),
            by_ends: HashMap::new(),
            sessions: HashMap::new(),
            closed_pending: HashSet::new(),
            incoming: RecvBatch::new(),
            replies: ReplyBatch::new(),
            inbox,
            workers,
            on_event,
        };
        engine.run();
    })
}

enum Command {
    Join {
        id: u64,
        destination: UdpSocket,
        idle: Option<Duration>,
        max_duration: Option<Duration>,
        max_bytes: Option<u64>,
        on_end: Option<OnEnd>,
    },
    Closed(u64),
}

struct Inbox {
    wake: Arc<Wake>,
    queue: Mutex<VecDeque<Command>>,
}

impl Inbox {
    fn new(wake: Arc<Wake>) -> Inbox {
        Inbox {
            wake,
            queue: Mutex::new(VecDeque::new()),
        }
    }

    fn push(&self, command: Command) {
        self.queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(command);
        self.wake.notify();
    }

    fn drain(&self, out: &mut Vec<Command>) {
        let mut queue = self.queue.lock().unwrap_or_else(PoisonError::into_inner);
        out.extend(queue.drain(..));
    }
}

enum ReplyStep {
    Done,
    Retry,
    FlushMore,
    End(EndReason),
}

struct Session {
    ends: Ends,
    state: State,
}

enum State {
    /// Waiting for the caller's decision function to join or drop.
    Pending(Vec<Vec<u8>>),
    /// Joined and multiplexed on the `epoll` loop.
    Open {
        dest: UdpSocket,
        sent: u64,
        received: u64,
        idle: Duration,
        hard_deadline: Option<Instant>,
        max_bytes: Option<u64>,
        joined_at: Instant,
        last: Instant,
        on_end: Option<OnEnd>,
    },
}

struct Engine<F> {
    epoll: OwnedFd,
    socket: Option<UdpSocket>,
    socket_armed: bool,
    socket_resume: Option<Instant>,
    wake: Arc<Wake>,
    counters: Arc<Counters>,
    max_connections: usize,
    default_idle: Duration,
    next_id: u64,
    deadlines: Deadlines,
    by_ends: HashMap<Ends, u64>,
    sessions: HashMap<u64, Session>,
    closed_pending: HashSet<u64>,
    incoming: RecvBatch,
    replies: ReplyBatch,
    inbox: Arc<Inbox>,
    workers: Workers<Connection, F>,
    on_event: Option<EventHook>,
}

impl<F> Engine<F>
where
    F: Fn(Connection) + Send + Sync + 'static,
{
    fn run(&mut self) {
        let mut events: Vec<Event> = Vec::with_capacity(EVENT_BATCH);
        let mut commands: Vec<Command> = Vec::new();
        let mut closes: Vec<u64> = Vec::new();
        while !self.wake.is_stopped() {
            let now = Instant::now();
            self.resume_socket_if_due(now);
            self.expire_deadlines(now);
            if self.wake.is_draining() {
                self.process_inbox(&mut commands);
                self.process_closes(&mut closes);
                if self.sessions.is_empty() {
                    break;
                }
                if self.wake.drain_deadline().is_some_and(|d| now >= d) {
                    break;
                }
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
                        self.flush_replies();
                        self.wake.drain_events();
                        if self.wake.is_stopped() {
                            break;
                        }
                        self.process_inbox(&mut commands);
                        self.process_closes(&mut closes);
                    }
                    SOCKET => {
                        self.flush_replies();
                        self.receive_incoming();
                    }
                    token => self.receive_answer(token - 1),
                }
            }
            self.flush_replies();
        }
        self.shutdown(&mut commands);
    }

    fn next_timeout(&self, now: Instant) -> Option<Duration> {
        let resume = self
            .socket_resume
            .map(|at| at.saturating_duration_since(now));
        let drain = self
            .wake
            .is_draining()
            .then(|| self.wake.drain_deadline())
            .flatten()
            .map(|at| at.saturating_duration_since(now));
        idle::earlier(
            idle::earlier(resume, drain),
            self.deadlines.next_timeout(now),
        )
    }

    fn resume_socket_if_due(&mut self, now: Instant) {
        if let Some(at) = self.socket_resume
            && now >= at
        {
            self.socket_resume = None;
            if let Some(socket) = self.socket.as_ref()
                && !self.socket_armed
                && epoll::add(
                    &self.epoll,
                    socket,
                    EventData::new_u64(SOCKET),
                    EventFlags::IN,
                )
                .is_ok()
            {
                self.socket_armed = true;
            }
        }
    }

    fn receive_incoming(&mut self) {
        for _ in 0..INCOMING_ROUNDS {
            let Some(socket) = self.socket.as_ref() else {
                return;
            };
            let count = match self.incoming.receive(socket) {
                Ok(n) => n,
                Err(error) if not_now(&error) => break,
                Err(error) => {
                    emit_event(self.on_event.as_ref(), WireEvent::AcceptError(error));
                    if let Some(socket) = self.socket.as_ref()
                        && self.socket_armed
                    {
                        let _ = epoll::delete(&self.epoll, socket);
                        self.socket_armed = false;
                    }
                    self.socket_resume = Some(Instant::now() + SOCKET_PAUSE);
                    break;
                }
            };
            let draining = self.wake.is_draining();
            for index in 0..count {
                let Some((datagram, from, to)) = self.incoming.get(index) else {
                    continue;
                };
                let ends = (from, to);
                if let Some(&id) = self.by_ends.get(&ends) {
                    let mut reached_limit = false;
                    if let Some(session) = self.sessions.get_mut(&id) {
                        match &mut session.state {
                            State::Pending(kept) if kept.len() < KEPT => {
                                kept.push(datagram.to_vec());
                            }
                            State::Pending(_) => {}
                            State::Open {
                                dest,
                                sent,
                                received,
                                max_bytes,
                                last,
                                ..
                            } => {
                                let len = datagram.len() as u64;
                                if max_bytes.is_some_and(|cap| {
                                    sent.saturating_add(*received).saturating_add(len) > cap
                                }) {
                                    reached_limit = true;
                                } else {
                                    if send_to_dest(dest, datagram).is_ok() {
                                        *sent += len;
                                        self.counters.add_sent(len);
                                        if max_bytes.is_some_and(|cap| {
                                            sent.saturating_add(*received) >= cap
                                        }) {
                                            reached_limit = true;
                                        }
                                    }
                                    // A sender that goes on writing keeps its connection.
                                    *last = Instant::now();
                                }
                            }
                        }
                    }
                    if reached_limit {
                        self.finish(id, EndReason::MaxBytes);
                    }
                    continue;
                }
                if draining {
                    continue;
                }
                if self.sessions.len() >= self.max_connections {
                    emit_event(self.on_event.as_ref(), WireEvent::Full);
                    continue;
                }
                self.next_id += 1;
                let id = self.next_id;
                let first = datagram.to_vec();
                let connection = Connection {
                    number: id,
                    ends,
                    first: first.clone(),
                    idle: None,
                    max_duration: None,
                    max_bytes: None,
                    on_end: None,
                    inbox: Arc::clone(&self.inbox),
                    handed_off: false,
                };
                self.by_ends.insert(ends, id);
                self.sessions.insert(
                    id,
                    Session {
                        ends,
                        state: State::Pending(vec![first]),
                    },
                );
                match self.workers.submit(id, connection) {
                    Ok(()) => {
                        self.counters.inc_accepted();
                        self.counters.inc_active();
                    }
                    Err(mut connection) => {
                        // No worker thread could be started, so the datagram is
                        // lost without pushing a spurious `Command::Closed`.
                        connection.handed_off = true;
                        self.by_ends.remove(&ends);
                        self.sessions.remove(&id);
                        drop(connection);
                    }
                }
            }
            if count < datagram::BATCH {
                break;
            }
        }
    }

    fn process_closes(&mut self, closes: &mut Vec<u64>) {
        closes.clear();
        self.wake.drain_closes(closes);
        for id in closes.drain(..) {
            if let Some(session) = self.sessions.get(&id)
                && matches!(session.state, State::Pending(_))
            {
                self.closed_pending.insert(id);
            }
            self.finish(id, EndReason::Closed);
        }
    }

    fn process_inbox(&mut self, commands: &mut Vec<Command>) {
        commands.clear();
        self.inbox.drain(commands);
        for command in commands.drain(..) {
            match command {
                Command::Closed(id) => {
                    self.closed_pending.remove(&id);
                    if let Some(session) = self.sessions.remove(&id) {
                        self.by_ends.remove(&session.ends);
                        self.counters.dec_active();
                    }
                }
                Command::Join {
                    id,
                    destination,
                    idle,
                    max_duration,
                    max_bytes,
                    on_end,
                } => self.on_join(id, destination, idle, max_duration, max_bytes, on_end),
            }
        }
    }

    fn on_join(
        &mut self,
        id: u64,
        destination: UdpSocket,
        idle_override: Option<Duration>,
        max_duration: Option<Duration>,
        max_bytes: Option<u64>,
        on_end: Option<OnEnd>,
    ) {
        let Some(session) = self.sessions.get_mut(&id) else {
            let reason = if self.closed_pending.remove(&id) {
                EndReason::Closed
            } else {
                EndReason::Stopped
            };
            invoke_on_end(
                on_end,
                Ended {
                    sent: 0,
                    received: 0,
                    duration: Duration::ZERO,
                    reason,
                },
            );
            return;
        };
        self.counters.inc_joined();
        let idle = idle_override.unwrap_or(self.default_idle);
        let immediate_reason = if max_bytes == Some(0) {
            Some(EndReason::MaxBytes)
        } else if max_duration.is_some_and(|d| d.is_zero()) {
            Some(EndReason::MaxDuration)
        } else if destination.set_nonblocking(true).is_err() {
            Some(EndReason::Broken)
        } else {
            None
        };
        if let Some(reason) = immediate_reason {
            let ends = session.ends;
            self.sessions.remove(&id);
            self.by_ends.remove(&ends);
            self.counters.dec_active();
            invoke_on_end(
                on_end,
                Ended {
                    sent: 0,
                    received: 0,
                    duration: Duration::ZERO,
                    reason,
                },
            );
            return;
        }
        // Flush buffered datagrams right here on the `epoll` thread before
        // accepting live datagrams into `State::Open`, preserving arrival order.
        let joined_at = Instant::now();
        let mut sent = 0u64;
        let mut capped = false;
        if let State::Pending(kept) = &mut session.state {
            for datagram in kept.drain(..) {
                let len = datagram.len() as u64;
                if max_bytes.is_some_and(|cap| sent.saturating_add(len) > cap) {
                    capped = true;
                    break;
                }
                if send_to_dest(&destination, &datagram).is_ok() {
                    sent += len;
                    self.counters.add_sent(len);
                    if max_bytes.is_some_and(|cap| sent >= cap) {
                        capped = true;
                        break;
                    }
                }
            }
        }
        if capped || idle.is_zero() {
            let reason = if capped {
                EndReason::MaxBytes
            } else {
                EndReason::Idle
            };
            let ends = session.ends;
            self.sessions.remove(&id);
            self.by_ends.remove(&ends);
            self.counters.dec_active();
            invoke_on_end(
                on_end,
                Ended {
                    sent,
                    received: 0,
                    duration: joined_at.elapsed(),
                    reason,
                },
            );
            return;
        }
        if epoll::add(
            &self.epoll,
            &destination,
            EventData::new_u64(id + 1),
            EventFlags::IN,
        )
        .is_err()
        {
            let ends = session.ends;
            self.sessions.remove(&id);
            self.by_ends.remove(&ends);
            self.counters.dec_active();
            invoke_on_end(
                on_end,
                Ended {
                    sent,
                    received: 0,
                    duration: joined_at.elapsed(),
                    reason: EndReason::Broken,
                },
            );
            return;
        }
        let hard_deadline = max_duration.and_then(|limit| joined_at.checked_add(limit));
        session.state = State::Open {
            dest: destination,
            sent,
            received: 0,
            idle,
            hard_deadline,
            max_bytes,
            joined_at,
            last: joined_at,
            on_end,
        };
        if let Some(deadline) = idle::next_deadline(Some(idle), joined_at, hard_deadline) {
            self.deadlines.schedule(id, deadline);
        }
    }

    fn receive_answer(&mut self, id: u64) {
        if self.socket.is_none() {
            return;
        }
        let mut end_reason: Option<EndReason> = None;
        for _ in 0..REPLY_ROUNDS {
            if self.replies.is_full() {
                self.flush_replies();
            }
            let outcome = {
                let Some(session) = self.sessions.get_mut(&id) else {
                    return;
                };
                let (from, to) = session.ends;
                let State::Open {
                    dest,
                    sent,
                    received,
                    max_bytes,
                    last,
                    ..
                } = &mut session.state
                else {
                    return;
                };
                match self.replies.recv_into(dest) {
                    Ok(range) => {
                        let now = Instant::now();
                        let mut queued = 0u64;
                        let mut hit_limit = false;
                        for slot in range {
                            let len = self.replies.slot_len(slot) as u64;
                            if max_bytes.is_some_and(|cap| {
                                sent.saturating_add(*received)
                                    .saturating_add(queued)
                                    .saturating_add(len)
                                    > cap
                            }) {
                                hit_limit = true;
                                break;
                            }
                            self.replies.commit(slot, id, from, to);
                            queued += len;
                            *last = now;
                            if max_bytes.is_some_and(|cap| {
                                sent.saturating_add(*received).saturating_add(queued) >= cap
                            }) {
                                hit_limit = true;
                                break;
                            }
                        }
                        if hit_limit {
                            ReplyStep::End(EndReason::MaxBytes)
                        } else if self.replies.is_full() {
                            ReplyStep::FlushMore
                        } else {
                            ReplyStep::Done
                        }
                    }
                    Err(error) if not_now(&error) => ReplyStep::Done,
                    // The network's word on an earlier datagram ends nothing.
                    Err(error) if network_word(&error) => ReplyStep::Retry,
                    Err(_) => ReplyStep::End(EndReason::Broken),
                }
            };
            match outcome {
                ReplyStep::Done => break,
                ReplyStep::Retry => continue,
                ReplyStep::FlushMore => self.flush_replies(),
                ReplyStep::End(reason) => {
                    end_reason = Some(reason);
                    break;
                }
            }
        }
        if let Some(reason) = end_reason {
            self.flush_replies();
            self.finish(id, reason);
        }
    }

    fn flush_replies(&mut self) {
        if self.replies.is_empty() {
            return;
        }
        let Some(socket) = self.socket.as_ref() else {
            self.replies.clear();
            return;
        };
        let sessions = &mut self.sessions;
        let counters = &self.counters;
        let mut hit_limit: Vec<u64> = Vec::new();
        self.replies.flush(socket, |id, len| {
            if let Some(session) = sessions.get_mut(&id)
                && let State::Open {
                    sent,
                    received,
                    max_bytes,
                    ..
                } = &mut session.state
            {
                *received += len;
                counters.add_received(len);
                if max_bytes.is_some_and(|cap| sent.saturating_add(*received) >= cap) {
                    hit_limit.push(id);
                }
            }
        });
        for id in hit_limit {
            self.finish(id, EndReason::MaxBytes);
        }
    }

    fn expire_deadlines(&mut self, now: Instant) {
        let mut expired: Vec<(u64, EndReason)> = Vec::new();
        let sessions = &self.sessions;
        self.deadlines.expire(
            now,
            |id| match sessions.get(&id).map(|session| &session.state) {
                Some(State::Open {
                    idle,
                    last,
                    hard_deadline,
                    ..
                }) => idle::next_deadline(Some(*idle), *last, *hard_deadline),
                _ => None,
            },
            |id| {
                let reason = match sessions.get(&id).map(|session| &session.state) {
                    Some(State::Open { hard_deadline, .. })
                        if hard_deadline.is_some_and(|d| now >= d) =>
                    {
                        EndReason::MaxDuration
                    }
                    _ => EndReason::Idle,
                };
                expired.push((id, reason));
            },
        );
        for (id, reason) in expired {
            self.finish(id, reason);
        }
    }

    fn finish(&mut self, id: u64, reason: EndReason) {
        let Some(session) = self.sessions.remove(&id) else {
            return;
        };
        self.by_ends.remove(&session.ends);
        self.counters.dec_active();
        let ended = match session.state {
            State::Open {
                dest,
                sent,
                received,
                joined_at,
                on_end,
                ..
            } => {
                let _ = epoll::delete(&self.epoll, &dest);
                drop(dest);
                Some((
                    Ended {
                        sent,
                        received,
                        duration: joined_at.elapsed(),
                        reason,
                    },
                    on_end,
                ))
            }
            State::Pending(_) => None,
        };
        let sessions = &self.sessions;
        self.deadlines
            .compact(sessions.len(), |id| sessions.contains_key(&id));
        if let Some((summary, on_end)) = ended {
            invoke_on_end(on_end, summary);
        }
    }

    fn shutdown(&mut self, commands: &mut Vec<Command>) {
        self.replies.clear();
        if let Some(socket) = self.socket.take() {
            if self.socket_armed {
                let _ = epoll::delete(&self.epoll, &socket);
                self.socket_armed = false;
            }
            drop(socket);
        }
        let ids: Vec<u64> = self.sessions.keys().copied().collect();
        for id in ids {
            self.finish(id, EndReason::Stopped);
        }
        self.workers.shutdown();
        commands.clear();
        self.inbox.drain(commands);
        for command in commands.drain(..) {
            if let Command::Join {
                id,
                destination,
                on_end,
                ..
            } = command
            {
                let reason = if self.closed_pending.remove(&id) {
                    EndReason::Closed
                } else {
                    EndReason::Stopped
                };
                drop(destination);
                invoke_on_end(
                    on_end,
                    Ended {
                        sent: 0,
                        received: 0,
                        duration: Duration::ZERO,
                        reason,
                    },
                );
            }
        }
    }
}

/// Sends one datagram to a connected UDP destination, retrying once when
/// the kernel reports an asynchronous ICMP error from an earlier datagram.
fn send_to_dest(destination: &UdpSocket, datagram: &[u8]) -> io::Result<usize> {
    let sent = destination.send(datagram);
    if sent.as_ref().is_err_and(network_word) {
        destination.send(datagram)
    } else {
        sent
    }
}

/// Whether an error on a connected UDP socket is the network's asynchronous
/// word about an earlier datagram (such as ICMP port/host/net unreachable or
/// packet too big), which must not end the connection.
fn network_word(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::ConnectionRefused | ErrorKind::HostUnreachable | ErrorKind::NetworkUnreachable
    ) || error.raw_os_error() == Some(libc::EMSGSIZE)
}

/// Whether a socket that does not wait had nothing to give, or was
/// interrupted.
fn not_now(error: &io::Error) -> bool {
    matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted)
}
