//! Shared event-loop joined-stream pool (`epoll` + `splice(2)` on Linux,
//! `kqueue` on macOS) and the standalone [`Bridge`] for wiring any two
//! already-open [`Stream`]s without a listener.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::io::{self, ErrorKind};
use std::net::Shutdown;
use std::os::fd::AsFd;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::copy::{Half, Pump, Step};
use crate::idle::{self, Deadlines};
use crate::poller::{Event, Interest, Poller};
use crate::socket::Keepalive;
use crate::stream::Stream;
use crate::stream::carried::Carried;
use crate::{
    Config, Counters, EVENT_BATCH, EndReason, Ended, Handle, OnEnd, Stats, Wake, invoke_on_end,
};

/// Token for the wake descriptor that interrupts the event loop.
pub(crate) const WAKE: u64 = 0;

/// Why [`Bridge::join`] or [`Pair::join`] refused a stream pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum JoinErrorKind {
    /// The bridge is currently at its `max_connections` capacity; retrying
    /// after another pair finishes may succeed.
    Full,
    /// The bridge is draining or stopped and will not accept new pairs.
    Closed,
}

/// Error returned by [`Bridge::join`] or [`Pair::join`], carrying back both
/// untouched streams and the reason handoff failed.
pub struct JoinError<A, B> {
    kind: JoinErrorKind,
    a: A,
    b: B,
}

impl<A, B> JoinError<A, B> {
    /// Returns why the pair was not accepted.
    pub fn kind(&self) -> JoinErrorKind {
        self.kind
    }

    /// Consumes the error and returns both untouched streams `(a, b)`.
    pub fn into_streams(self) -> (A, B) {
        (self.a, self.b)
    }
}

impl<A: fmt::Debug, B: fmt::Debug> fmt::Debug for JoinError<A, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinError")
            .field("kind", &self.kind)
            .field("a", &self.a)
            .field("b", &self.b)
            .finish()
    }
}

impl<A, B> fmt::Display for JoinError<A, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind {
            JoinErrorKind::Full => f.write_str("bridge is at max_connections capacity"),
            JoinErrorKind::Closed => f.write_str("bridge is draining or stopped"),
        }
    }
}

impl<A: fmt::Debug, B: fmt::Debug> std::error::Error for JoinError<A, B> {}

/// Per-connection options applied when joining two streams.
#[derive(Default)]
pub(crate) struct JoinOptions {
    pub(crate) prefix_to_dest: Vec<u8>,
    pub(crate) prefix_to_client: Vec<u8>,
    /// `None` inherits the server/bridge default; `Some(opt)` overrides it.
    pub(crate) idle: Option<Option<Duration>>,
    pub(crate) max_duration: Option<Duration>,
    pub(crate) max_bytes: Option<u64>,
    pub(crate) keepalive: Option<Keepalive>,
    pub(crate) on_end: Option<OnEnd>,
}

impl JoinOptions {
    pub(crate) fn push_prefix_to_dest(&mut self, bytes: Vec<u8>) {
        append_prefix(&mut self.prefix_to_dest, bytes);
    }

    pub(crate) fn push_prefix_to_client(&mut self, bytes: Vec<u8>) {
        append_prefix(&mut self.prefix_to_client, bytes);
    }
}

fn append_prefix(slot: &mut Vec<u8>, bytes: Vec<u8>) {
    if slot.is_empty() {
        *slot = bytes;
    } else {
        slot.extend_from_slice(&bytes);
    }
}

/// One joined stream pair carried by an event loop.
struct Joined {
    client: Box<dyn Carried>,
    dest: Box<dyn Carried>,
    client_events: Interest,
    dest_events: Interest,
    to_dest: Half,
    to_client: Half,
    idle: Option<Duration>,
    hard_deadline: Option<Instant>,
    max_bytes: Option<u64>,
    joined_at: Instant,
    last: Instant,
    on_end: Option<OnEnd>,
}

impl Joined {
    fn remaining_budget(&self) -> Option<u64> {
        self.max_bytes.map(|limit| {
            limit.saturating_sub(self.to_dest.bytes.saturating_add(self.to_client.bytes))
        })
    }

    fn deadline(&self) -> Option<Instant> {
        idle::next_deadline(self.idle, self.last, self.hard_deadline)
    }
}

/// Manages all joined stream pairs on one `epoll` loop.
///
/// Shared by [`crate::stream`] and [`Bridge`] so transfer, backpressure,
/// timeout, byte-limit, and counter logic live in one place.
pub(crate) struct PairPool {
    pump: Pump,
    default_idle: Option<Duration>,
    deadlines: Deadlines,
    joined: HashMap<u64, Joined>,
    counters: Arc<Counters>,
}

impl PairPool {
    pub(crate) fn new(
        pump: Pump,
        default_idle: Option<Duration>,
        counters: Arc<Counters>,
    ) -> PairPool {
        PairPool {
            pump,
            default_idle,
            deadlines: Deadlines::new(),
            joined: HashMap::new(),
            counters,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.joined.len()
    }

    /// Registers a newly joined stream pair. Returns `true` if it remains
    /// open in the pool, or `false` if it ended immediately (in which case
    /// `on_end` has already been invoked).
    pub(crate) fn add(
        &mut self,
        poller: &Poller,
        id: u64,
        client: Box<dyn Carried>,
        dest: Box<dyn Carried>,
        opts: JoinOptions,
    ) -> bool {
        self.counters.inc_joined();
        let effective_idle = opts.idle.unwrap_or(self.default_idle);
        let immediate_reason = if opts.max_bytes == Some(0) {
            Some(EndReason::MaxBytes)
        } else if opts.max_duration.is_some_and(|d| d.is_zero()) {
            Some(EndReason::MaxDuration)
        } else if effective_idle.is_some_and(|d| d.is_zero()) {
            Some(EndReason::Idle)
        } else if client.prepare_joined(opts.keepalive).is_err()
            || dest.prepare_joined(opts.keepalive).is_err()
        {
            Some(EndReason::Broken)
        } else {
            None
        };
        if let Some(reason) = immediate_reason {
            client.end(Shutdown::Both);
            dest.end(Shutdown::Both);
            invoke_on_end(
                opts.on_end,
                Ended {
                    sent: 0,
                    received: 0,
                    duration: Duration::ZERO,
                    reason,
                },
            );
            return false;
        }

        let joined_at = Instant::now();
        let mut to_dest = Half::with_prefix(opts.prefix_to_dest);
        let mut to_client = Half::with_prefix(opts.prefix_to_client);

        if to_dest.has_pending() {
            match Pump::flush(&mut to_dest, &*dest, opts.max_bytes) {
                Step::Open { written } | Step::Eof { written } => {
                    self.counters.add_sent(written);
                }
                Step::Limit { written } => {
                    self.counters.add_sent(written);
                    client.end(Shutdown::Both);
                    dest.end(Shutdown::Both);
                    invoke_on_end(
                        opts.on_end,
                        Ended {
                            sent: to_dest.bytes,
                            received: 0,
                            duration: joined_at.elapsed(),
                            reason: EndReason::MaxBytes,
                        },
                    );
                    return false;
                }
                Step::Broken { written } => {
                    self.counters.add_sent(written);
                    client.end(Shutdown::Both);
                    dest.end(Shutdown::Both);
                    invoke_on_end(
                        opts.on_end,
                        Ended {
                            sent: to_dest.bytes,
                            received: 0,
                            duration: joined_at.elapsed(),
                            reason: EndReason::Broken,
                        },
                    );
                    return false;
                }
            }
        }

        if to_client.has_pending() {
            let budget = opts
                .max_bytes
                .map(|limit| limit.saturating_sub(to_dest.bytes));
            match Pump::flush(&mut to_client, &*client, budget) {
                Step::Open { written } | Step::Eof { written } => {
                    self.counters.add_received(written);
                }
                Step::Limit { written } => {
                    self.counters.add_received(written);
                    client.end(Shutdown::Both);
                    dest.end(Shutdown::Both);
                    invoke_on_end(
                        opts.on_end,
                        Ended {
                            sent: to_dest.bytes,
                            received: to_client.bytes,
                            duration: joined_at.elapsed(),
                            reason: EndReason::MaxBytes,
                        },
                    );
                    return false;
                }
                Step::Broken { written } => {
                    self.counters.add_received(written);
                    client.end(Shutdown::Both);
                    dest.end(Shutdown::Both);
                    invoke_on_end(
                        opts.on_end,
                        Ended {
                            sent: to_dest.bytes,
                            received: to_client.bytes,
                            duration: joined_at.elapsed(),
                            reason: EndReason::Broken,
                        },
                    );
                    return false;
                }
            }
        }

        let hard_deadline = opts
            .max_duration
            .and_then(|limit| joined_at.checked_add(limit));
        let mut entry = Joined {
            client,
            dest,
            client_events: Interest::NONE,
            dest_events: Interest::NONE,
            to_dest,
            to_client,
            idle: effective_idle,
            hard_deadline,
            max_bytes: opts.max_bytes,
            joined_at,
            last: joined_at,
            on_end: opts.on_end,
        };
        if !sync_pair(poller, id, &mut entry) {
            let (sent, received) = (entry.to_dest.bytes, entry.to_client.bytes);
            let duration = entry.joined_at.elapsed();
            unregister_pair(poller, &mut entry);
            entry.client.end(Shutdown::Both);
            entry.dest.end(Shutdown::Both);
            invoke_on_end(
                entry.on_end.take(),
                Ended {
                    sent,
                    received,
                    duration,
                    reason: EndReason::Broken,
                },
            );
            return false;
        }
        if let Some(deadline) = entry.deadline() {
            self.deadlines.schedule(id, deadline);
        }
        self.joined.insert(id, entry);
        true
    }

    /// Processes a readiness event for one end of connection `id`. Returns
    /// `true` if the connection ended and freed its slot.
    pub(crate) fn handle(&mut self, poller: &Poller, id: u64, is_dest: bool, event: Event) -> bool {
        let Some(entry) = self.joined.get_mut(&id) else {
            return false;
        };
        let writable = event.writable || event.error_or_hup;
        let readable = event.readable || event.error_or_hup;
        let mut moved_any = false;
        let mut end_reason: Option<EndReason> = None;

        if is_dest {
            if writable && entry.to_dest.has_pending() {
                let budget = entry.remaining_budget();
                match Pump::flush(&mut entry.to_dest, &*entry.dest, budget) {
                    Step::Open { written } | Step::Eof { written } => {
                        self.counters.add_sent(written);
                        moved_any |= written > 0;
                    }
                    Step::Limit { written } => {
                        self.counters.add_sent(written);
                        end_reason = Some(EndReason::MaxBytes);
                    }
                    Step::Broken { written } => {
                        self.counters.add_sent(written);
                        end_reason = Some(EndReason::Broken);
                    }
                }
            }
            if end_reason.is_none()
                && readable
                && !entry.to_client.eof
                && !entry.to_client.has_pending()
            {
                let budget = entry.remaining_budget();
                match self
                    .pump
                    .transfer(&mut entry.to_client, &*entry.dest, &*entry.client, budget)
                {
                    Step::Open { written } | Step::Eof { written } => {
                        self.counters.add_received(written);
                        moved_any |= written > 0;
                    }
                    Step::Limit { written } => {
                        self.counters.add_received(written);
                        end_reason = Some(EndReason::MaxBytes);
                    }
                    Step::Broken { written } => {
                        self.counters.add_received(written);
                        end_reason = Some(EndReason::Broken);
                    }
                }
            }
        } else {
            if writable && entry.to_client.has_pending() {
                let budget = entry.remaining_budget();
                match Pump::flush(&mut entry.to_client, &*entry.client, budget) {
                    Step::Open { written } | Step::Eof { written } => {
                        self.counters.add_received(written);
                        moved_any |= written > 0;
                    }
                    Step::Limit { written } => {
                        self.counters.add_received(written);
                        end_reason = Some(EndReason::MaxBytes);
                    }
                    Step::Broken { written } => {
                        self.counters.add_received(written);
                        end_reason = Some(EndReason::Broken);
                    }
                }
            }
            if end_reason.is_none()
                && readable
                && !entry.to_dest.eof
                && !entry.to_dest.has_pending()
            {
                let budget = entry.remaining_budget();
                match self
                    .pump
                    .transfer(&mut entry.to_dest, &*entry.client, &*entry.dest, budget)
                {
                    Step::Open { written } | Step::Eof { written } => {
                        self.counters.add_sent(written);
                        moved_any |= written > 0;
                    }
                    Step::Limit { written } => {
                        self.counters.add_sent(written);
                        end_reason = Some(EndReason::MaxBytes);
                    }
                    Step::Broken { written } => {
                        self.counters.add_sent(written);
                        end_reason = Some(EndReason::Broken);
                    }
                }
            }
        }

        if let Some(reason) = end_reason {
            self.finish(poller, id, reason);
            return true;
        }
        if moved_any {
            entry.last = Instant::now();
        }
        if entry.to_dest.eof && entry.to_client.eof {
            self.finish(poller, id, EndReason::Eof);
            return true;
        }
        if !sync_pair(poller, id, entry) {
            self.finish(poller, id, EndReason::Broken);
            return true;
        }
        false
    }

    /// Expires connections whose idle or hard lifetime deadline has elapsed.
    /// Returns how many connections ended.
    pub(crate) fn expire(&mut self, poller: &Poller, now: Instant) -> usize {
        let mut expired: Vec<(u64, EndReason)> = Vec::new();
        let joined = &self.joined;
        self.deadlines.expire(
            now,
            |id| joined.get(&id).and_then(Joined::deadline),
            |id| {
                let reason = joined
                    .get(&id)
                    .filter(|entry| entry.hard_deadline.is_some_and(|d| now >= d))
                    .map_or(EndReason::Idle, |_| EndReason::MaxDuration);
                expired.push((id, reason));
            },
        );
        let count = expired.len();
        for (id, reason) in expired {
            self.finish(poller, id, reason);
        }
        count
    }

    pub(crate) fn next_timeout(&self, now: Instant) -> Option<Duration> {
        self.deadlines.next_timeout(now)
    }

    /// Closes one active pair with `reason`. Returns `true` if the pair was
    /// present and removed.
    pub(crate) fn close_one(&mut self, poller: &Poller, id: u64, reason: EndReason) -> bool {
        if self.joined.contains_key(&id) {
            self.finish(poller, id, reason);
            true
        } else {
            false
        }
    }

    /// Force-closes every active pair with [`EndReason::Stopped`] and invokes
    /// each `on_end`.
    pub(crate) fn close_all(&mut self, poller: &Poller) -> usize {
        let ids: Vec<u64> = self.joined.keys().copied().collect();
        let count = ids.len();
        for id in ids {
            self.finish(poller, id, EndReason::Stopped);
        }
        count
    }

    fn finish(&mut self, poller: &Poller, id: u64, reason: EndReason) {
        let Some(mut entry) = self.joined.remove(&id) else {
            return;
        };
        unregister_pair(poller, &mut entry);
        if reason != EndReason::Eof {
            entry.client.end(Shutdown::Both);
            entry.dest.end(Shutdown::Both);
        }
        let summary = Ended {
            sent: entry.to_dest.bytes,
            received: entry.to_client.bytes,
            duration: entry.joined_at.elapsed(),
            reason,
        };
        let on_end = entry.on_end.take();
        drop(entry);
        let joined = &self.joined;
        self.deadlines
            .compact(joined.len(), |id| joined.contains_key(&id));
        invoke_on_end(on_end, summary);
    }
}

pub(crate) fn client_token(id: u64) -> u64 {
    id << 1
}

pub(crate) fn dest_token(id: u64) -> u64 {
    (id << 1) | 1
}

pub(crate) fn decode_token(token: u64) -> (u64, bool) {
    (token >> 1, (token & 1) != 0)
}

/// Synchronizes poller interest flags for both ends of a joined pair.
///
/// An end with no wanted events is removed completely so a half-closed socket
/// cannot spin on EOF/HUP notifications.
fn sync_pair(poller: &Poller, id: u64, entry: &mut Joined) -> bool {
    let want_client = Interest {
        readable: !entry.to_dest.eof && !entry.to_dest.has_pending(),
        writable: entry.to_client.has_pending(),
    };
    let want_dest = Interest {
        readable: !entry.to_client.eof && !entry.to_client.has_pending(),
        writable: entry.to_dest.has_pending(),
    };

    sync_fd(
        poller,
        &*entry.client,
        client_token(id),
        &mut entry.client_events,
        want_client,
    ) && sync_fd(
        poller,
        &*entry.dest,
        dest_token(id),
        &mut entry.dest_events,
        want_dest,
    )
}

fn sync_fd(
    poller: &Poller,
    socket: &dyn Carried,
    token: u64,
    current: &mut Interest,
    want: Interest,
) -> bool {
    if *current == want {
        return true;
    }
    let result = match (current.is_empty(), want.is_empty()) {
        (true, false) => poller.add(socket.as_fd(), token, want),
        (false, false) => poller.modify(socket.as_fd(), token, *current, want),
        (false, true) => poller.delete(socket.as_fd(), *current),
        (true, true) => Ok(()),
    };
    if result.is_ok() {
        *current = want;
        true
    } else {
        false
    }
}

fn unregister_pair(poller: &Poller, entry: &mut Joined) {
    if !entry.client_events.is_empty() {
        let _ = poller.delete(entry.client.as_fd(), entry.client_events);
        entry.client_events = Interest::NONE;
    }
    if !entry.dest_events.is_empty() {
        let _ = poller.delete(entry.dest.as_fd(), entry.dest_events);
        entry.dest_events = Interest::NONE;
    }
}

/// A standalone `epoll` + `splice(2)` pump for joining arbitrary pairs of
/// already-open [`Stream`]s without owning a listening socket.
///
/// Useful for reverse tunnels (wiring two outbound connections together),
/// `socketpair`s, or callers running their own accept loop.
pub struct Bridge {
    wake: Arc<Wake>,
    counters: Arc<Counters>,
    shared: Arc<BridgeShared>,
    running: Option<JoinHandle<()>>,
}

impl fmt::Debug for Bridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bridge")
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

struct BridgeCmd {
    id: u64,
    client: Box<dyn Carried>,
    dest: Box<dyn Carried>,
    opts: JoinOptions,
}

struct BridgeState {
    queue: VecDeque<BridgeCmd>,
    active: usize,
    next_id: u64,
    accepting: bool,
}

struct BridgeShared {
    max_connections: usize,
    state: Mutex<BridgeState>,
}

impl BridgeShared {
    fn lock(&self) -> MutexGuard<'_, BridgeState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Configures a pair of already-open [`Stream`]s before handing them to a
/// [`Bridge`].
pub struct Pair<'a, A: Stream, B: Stream> {
    bridge: &'a Bridge,
    a: A,
    b: B,
    opts: JoinOptions,
}

impl<A: Stream, B: Stream> fmt::Debug for Pair<'_, A, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pair")
            .field("a", &self.a)
            .field("b", &self.b)
            .field("prefix_to_b_len", &self.opts.prefix_to_dest.len())
            .field("prefix_to_a_len", &self.opts.prefix_to_client.len())
            .finish_non_exhaustive()
    }
}

impl<A: Stream, B: Stream> Pair<'_, A, B> {
    /// Sends `bytes` to `b` before copying unread bytes from `a`.
    pub fn prepend(mut self, bytes: impl Into<Vec<u8>>) -> Self {
        self.opts.push_prefix_to_dest(bytes.into());
        self
    }

    /// Sends `bytes` to `a` before copying unread bytes from `b`.
    pub fn prepend_to_a(mut self, bytes: impl Into<Vec<u8>>) -> Self {
        self.opts.push_prefix_to_client(bytes.into());
        self
    }

    /// Overrides the bridge's default quiet time for this pair.
    pub fn idle(mut self, idle: Option<Duration>) -> Self {
        self.opts.idle = Some(idle);
        self
    }

    /// Sets a hard lifetime ceiling for this pair even while bytes flow.
    pub fn max_duration(mut self, limit: Duration) -> Self {
        self.opts.max_duration = Some(limit);
        self
    }

    /// Caps total cumulative bytes carried across both directions.
    pub fn max_bytes(mut self, limit: u64) -> Self {
        self.opts.max_bytes = Some(limit);
        self
    }

    /// Enables TCP keepalive on whichever ends of this pair are TCP sockets.
    pub fn keepalive(mut self, keepalive: Keepalive) -> Self {
        self.opts.keepalive = Some(keepalive);
        self
    }

    /// Registers a brief callback invoked on the bridge loop thread once this
    /// pair ends.
    pub fn on_end(mut self, f: impl FnOnce(Ended) + Send + 'static) -> Self {
        self.opts.on_end = Some(Box::new(f));
        self
    }

    /// Hands both streams off immediately to the [`Bridge`], returning the
    /// assigned connection number.
    ///
    /// Returns [`JoinError`] carrying both untouched streams if the bridge is
    /// at `max_connections` ([`JoinErrorKind::Full`]) or draining/stopped
    /// ([`JoinErrorKind::Closed`]).
    pub fn join(self) -> Result<u64, JoinError<A, B>> {
        let mut state = self.bridge.shared.lock();
        if !state.accepting || self.bridge.wake.is_stopped() {
            return Err(JoinError {
                kind: JoinErrorKind::Closed,
                a: self.a,
                b: self.b,
            });
        }
        if state.active >= self.bridge.shared.max_connections {
            return Err(JoinError {
                kind: JoinErrorKind::Full,
                a: self.a,
                b: self.b,
            });
        }
        state.active += 1;
        state.next_id += 1;
        let id = state.next_id;
        self.bridge.counters.inc_accepted();
        self.bridge.counters.inc_active();
        state.queue.push_back(BridgeCmd {
            id,
            client: Box::new(self.a),
            dest: Box::new(self.b),
            opts: self.opts,
        });
        drop(state);
        self.bridge.wake.notify();
        Ok(id)
    }
}

impl Bridge {
    /// Starts a standalone event-loop pump configured by `config`.
    pub fn new(config: Config) -> io::Result<Bridge> {
        let wake = Arc::new(Wake::new()?);
        let poller = Poller::new()?;
        let pump = Pump::new()?;
        poller.add(wake.as_fd(), WAKE, Interest::READ)?;
        let counters = Arc::new(Counters::default());
        let shared = Arc::new(BridgeShared {
            max_connections: config.max_connections,
            state: Mutex::new(BridgeState {
                queue: VecDeque::new(),
                active: 0,
                next_id: 0,
                accepting: true,
            }),
        });
        let loop_wake = Arc::clone(&wake);
        let loop_counters = Arc::clone(&counters);
        let loop_shared = Arc::clone(&shared);
        let default_idle = config.idle;
        let running = thread::Builder::new().spawn(move || {
            run_bridge(
                poller,
                pump,
                default_idle,
                loop_wake,
                loop_counters,
                loop_shared,
            );
        })?;
        Ok(Bridge {
            wake,
            counters,
            shared,
            running: Some(running),
        })
    }

    /// Starts configuring a pair of streams to join on this bridge.
    pub fn pair<A: Stream, B: Stream>(&self, a: A, b: B) -> Pair<'_, A, B> {
        Pair {
            bridge: self,
            a,
            b,
            opts: JoinOptions::default(),
        }
    }

    /// Joins `a` and `b` immediately using the bridge's default settings.
    pub fn join<A: Stream, B: Stream>(&self, a: A, b: B) -> Result<u64, JoinError<A, B>> {
        self.pair(a, b).join()
    }

    /// Returns a clonable handle to observe counters, close individual pairs,
    /// or escalate an in-progress [`drain`](Self::drain) to an immediate stop
    /// from another thread.
    pub fn handle(&self) -> Handle {
        Handle::new(Arc::clone(&self.wake), Arc::clone(&self.counters))
    }

    /// Requests immediate closure of active pair `number`, invoking its
    /// `on_end` callback with [`EndReason::Closed`]. Non-blocking and a no-op
    /// if `number` has already ended.
    pub fn close(&self, number: u64) {
        self.wake.request_close(number);
    }

    /// Returns a live snapshot of connection and byte counters.
    pub fn stats(&self) -> Stats {
        self.counters.snapshot()
    }

    /// Stops accepting new pairs immediately, lets active pairs finish up to
    /// `timeout` (or indefinitely when `None`), force-closes any stragglers,
    /// and returns the final [`Stats`].
    pub fn drain(mut self, timeout: Option<Duration>) -> Stats {
        self.shared.lock().accepting = false;
        let deadline = timeout.and_then(|limit| Instant::now().checked_add(limit));
        self.wake.start_drain(deadline);
        if let Some(running) = self.running.take() {
            let _ = running.join();
        }
        self.counters.snapshot()
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        if let Some(running) = self.running.take() {
            self.shared.lock().accepting = false;
            self.wake.stop();
            let _ = running.join();
        }
    }
}

fn run_bridge(
    poller: Poller,
    pump: Pump,
    default_idle: Option<Duration>,
    wake: Arc<Wake>,
    counters: Arc<Counters>,
    shared: Arc<BridgeShared>,
) {
    let mut pool = PairPool::new(pump, default_idle, Arc::clone(&counters));
    let mut events: Vec<Event> = Vec::with_capacity(EVENT_BATCH);
    let mut pending: Vec<BridgeCmd> = Vec::new();
    let mut closes: Vec<u64> = Vec::new();
    let release = |n: usize| {
        if n > 0 {
            let mut state = shared.lock();
            state.active = state.active.saturating_sub(n);
            for _ in 0..n {
                counters.dec_active();
            }
        }
    };

    while !wake.is_stopped() {
        let now = Instant::now();
        let expired = pool.expire(&poller, now);
        release(expired);
        // Drain queued joins and pending closes under `shared.lock()` so a
        // `join()` followed by `close()` cannot split across the two queues.
        closes.clear();
        {
            let mut state = shared.lock();
            pending.extend(state.queue.drain(..));
            wake.drain_closes(&mut closes);
        }
        for cmd in pending.drain(..) {
            if !pool.add(&poller, cmd.id, cmd.client, cmd.dest, cmd.opts) {
                release(1);
            }
        }
        for id in closes.drain(..) {
            if pool.close_one(&poller, id, EndReason::Closed) {
                release(1);
            }
        }
        if wake.is_draining() {
            if pool.len() == 0 {
                break;
            }
            if wake.drain_deadline().is_some_and(|d| now >= d) {
                break;
            }
        }
        let drain_left = wake
            .is_draining()
            .then(|| wake.drain_deadline())
            .flatten()
            .map(|d| d.saturating_duration_since(now));
        let timeout = idle::earlier(pool.next_timeout(now), drain_left);
        events.clear();
        match poller.wait(&mut events, timeout) {
            Ok(()) => {}
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(_) => break,
        }
        for event in events.drain(..) {
            match event.token {
                WAKE => {
                    wake.drain_events();
                    if wake.is_stopped() {
                        break;
                    }
                }
                token => {
                    let (id, is_dest) = decode_token(token);
                    if pool.handle(&poller, id, is_dest, event) {
                        release(1);
                    }
                }
            }
        }
    }

    // Immediate shutdown or drain timeout elapsed: close everything left.
    let closed = pool.close_all(&poller);
    release(closed);
    {
        let mut state = shared.lock();
        state.accepting = false;
        pending.extend(state.queue.drain(..));
    }
    for cmd in pending.drain(..) {
        cmd.client.end(Shutdown::Both);
        cmd.dest.end(Shutdown::Both);
        release(1);
        invoke_on_end(
            cmd.opts.on_end,
            Ended {
                sent: 0,
                received: 0,
                duration: Duration::ZERO,
                reason: EndReason::Stopped,
            },
        );
    }
}
