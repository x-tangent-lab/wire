//! Tracks quiet-time deadlines for active connections with an O(1) hot path.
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

/// Schedules quiet-time expiration for connections identified by `u64`.
#[derive(Debug)]
pub(crate) struct Idle {
    limit: Duration,
    deadlines: BinaryHeap<Reverse<(Instant, u64)>>,
}

impl Idle {
    pub(crate) fn new(limit: Duration) -> Idle {
        Idle {
            limit,
            deadlines: BinaryHeap::new(),
        }
    }

    pub(crate) fn limit(&self) -> Duration {
        self.limit
    }

    /// Schedules the first deadline for `id` starting from `at`.
    pub(crate) fn schedule(&mut self, id: u64, at: Instant) {
        if let Some(deadline) = at.checked_add(self.limit) {
            self.deadlines.push(Reverse((deadline, id)));
        }
    }

    /// Removes stale entries when the heap grows well past `live` connections.
    pub(crate) fn compact(&mut self, live: usize, mut is_live: impl FnMut(u64) -> bool) {
        let cap = live.saturating_mul(2).max(256);
        if self.deadlines.len() > cap {
            self.deadlines.retain(|&Reverse((_, id))| is_live(id));
        }
    }

    /// Expires connections that have been quiet since `now - limit`, and
    /// reschedules those that carried bytes meanwhile.
    pub(crate) fn expire(
        &mut self,
        now: Instant,
        mut last_of: impl FnMut(u64) -> Option<Instant>,
        mut end: impl FnMut(u64),
    ) {
        while let Some(&Reverse((deadline, id))) = self.deadlines.peek() {
            if deadline > now {
                break;
            }
            self.deadlines.pop();
            let Some(last) = last_of(id) else {
                continue;
            };
            let Some(actual) = last.checked_add(self.limit) else {
                continue;
            };
            if actual <= now {
                end(id);
            } else {
                self.deadlines.push(Reverse((actual, id)));
            }
        }
    }

    /// How long until the earliest scheduled deadline, or `None` when empty.
    pub(crate) fn next_timeout(&self, now: Instant) -> Option<Duration> {
        self.deadlines
            .peek()
            .map(|&Reverse((deadline, _))| deadline.saturating_duration_since(now))
    }
}
