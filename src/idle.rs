//! Tracks per-connection quiet-time and hard lifetime deadlines with an O(1)
//! hot path.
//!
//! Activity only updates a timestamp on the connection itself; this heap
//! schedules at most one wake per quiet window and compacts stale entries
//! once they outnumber live connections.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::time::{Duration, Instant};

use rustix::event::Timespec;

/// The largest timeout `epoll_wait` accepts on Linux kernels before 5.11.
const MAX_WAIT: Duration = Duration::from_millis(i32::MAX as u64);

/// Converts an optional duration to a `Timespec` clamped for `epoll::wait`.
pub(crate) fn timespec(timeout: Option<Duration>) -> Option<Timespec> {
    let clamped = timeout?.min(MAX_WAIT);
    Some(Timespec {
        tv_sec: i64::try_from(clamped.as_secs()).unwrap_or(i64::MAX),
        tv_nsec: clamped.subsec_nanos().into(),
    })
}

/// Returns the earlier of two optional timeouts.
pub(crate) fn earlier(a: Option<Duration>, b: Option<Duration>) -> Option<Duration> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/// Computes the effective deadline for a connection from its optional quiet
/// limit, last activity instant, and optional hard lifetime deadline.
pub(crate) fn next_deadline(
    idle: Option<Duration>,
    last: Instant,
    hard: Option<Instant>,
) -> Option<Instant> {
    let quiet = idle.and_then(|limit| last.checked_add(limit));
    match (quiet, hard) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/// Schedules quiet-time and hard-lifetime expirations for connections
/// identified by `u64`.
#[derive(Debug, Default)]
pub(crate) struct Deadlines {
    heap: BinaryHeap<Reverse<(Instant, u64)>>,
}

impl Deadlines {
    pub(crate) fn new() -> Deadlines {
        Deadlines::default()
    }

    /// Schedules a wake for `id` at `deadline`.
    pub(crate) fn schedule(&mut self, id: u64, deadline: Instant) {
        self.heap.push(Reverse((deadline, id)));
    }

    /// Removes stale entries when the heap grows well past `live` connections.
    pub(crate) fn compact(&mut self, live: usize, mut is_live: impl FnMut(u64) -> bool) {
        let cap = live.saturating_mul(2).max(256);
        if self.heap.len() > cap {
            self.heap.retain(|&Reverse((_, id))| is_live(id));
        }
    }

    /// Expires connections whose current deadline is at or before `now`, and
    /// reschedules those whose deadline moved forward due to activity.
    pub(crate) fn expire(
        &mut self,
        now: Instant,
        mut deadline_of: impl FnMut(u64) -> Option<Instant>,
        mut end: impl FnMut(u64),
    ) {
        while let Some(&Reverse((scheduled, id))) = self.heap.peek() {
            if scheduled > now {
                break;
            }
            self.heap.pop();
            let Some(actual) = deadline_of(id) else {
                continue;
            };
            if actual <= now {
                end(id);
            } else {
                self.heap.push(Reverse((actual, id)));
            }
        }
    }

    /// How long until the earliest scheduled deadline, or `None` when empty.
    pub(crate) fn next_timeout(&self, now: Instant) -> Option<Duration> {
        self.heap
            .peek()
            .map(|&Reverse((deadline, _))| deadline.saturating_duration_since(now))
    }
}
