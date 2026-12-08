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

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn deadlines_reschedule_respect_hard_limit_and_compact() {
        let t0 = Instant::now();
        let mut heap = Deadlines::new();
        let mut live: HashMap<u64, (Option<Duration>, Instant, Option<Instant>)> = HashMap::new();

        // Connection 1: 100ms idle, 250ms hard ceiling.
        live.insert(
            1,
            (
                Some(Duration::from_millis(100)),
                t0,
                Some(t0 + Duration::from_millis(250)),
            ),
        );
        heap.schedule(1, t0 + Duration::from_millis(100));

        // Connection 2: 50ms idle, no hard ceiling.
        live.insert(2, (Some(Duration::from_millis(50)), t0, None));
        heap.schedule(2, t0 + Duration::from_millis(50));

        assert_eq!(heap.next_timeout(t0), Some(Duration::from_millis(50)));

        // Activity on #1 at t0 + 80ms pushes its idle deadline to t0 + 180ms.
        live.get_mut(&1).unwrap().1 = t0 + Duration::from_millis(80);

        // At t0 + 100ms, #2 expires and #1 is rescheduled to t0 + 180ms.
        let mut expired = Vec::new();
        heap.expire(
            t0 + Duration::from_millis(100),
            |id| live.get(&id).and_then(|&(i, l, h)| next_deadline(i, l, h)),
            |id| expired.push(id),
        );
        assert_eq!(expired, vec![2]);
        live.remove(&2);
        assert_eq!(
            heap.next_timeout(t0 + Duration::from_millis(100)),
            Some(Duration::from_millis(80))
        );

        // Activity on #1 at t0 + 170ms would push idle to 270ms, but hard ceiling caps at 250ms.
        live.get_mut(&1).unwrap().1 = t0 + Duration::from_millis(170);
        expired.clear();
        heap.expire(
            t0 + Duration::from_millis(180),
            |id| live.get(&id).and_then(|&(i, l, h)| next_deadline(i, l, h)),
            |id| expired.push(id),
        );
        assert!(expired.is_empty());
        assert_eq!(
            heap.next_timeout(t0 + Duration::from_millis(180)),
            Some(Duration::from_millis(70))
        );

        // At t0 + 250ms, #1 expires at its hard ceiling.
        heap.expire(
            t0 + Duration::from_millis(250),
            |id| live.get(&id).and_then(|&(i, l, h)| next_deadline(i, l, h)),
            |id| expired.push(id),
        );
        assert_eq!(expired, vec![1]);
        live.remove(&1);

        // Compaction removes stale entries once heap grows past max(live * 2, 256).
        for id in 10..400u64 {
            heap.schedule(id, t0 + Duration::from_secs(60));
        }
        live.insert(10, (Some(Duration::from_secs(60)), t0, None));
        heap.compact(live.len(), |id| live.contains_key(&id));
        assert_eq!(heap.heap.len(), 1);
    }

    #[test]
    fn timespec_clamps_and_earlier_picks_minimum() {
        assert!(timespec(None).is_none());
        let huge = timespec(Some(Duration::MAX)).unwrap();
        assert_eq!(huge.tv_sec, MAX_WAIT.as_secs() as i64);
        assert_eq!(huge.tv_nsec, i64::from(MAX_WAIT.subsec_nanos()));

        let short = Duration::from_millis(10);
        let long = Duration::from_secs(1);
        assert_eq!(earlier(Some(long), Some(short)), Some(short));
        assert_eq!(earlier(Some(short), None), Some(short));
        assert_eq!(earlier(None, Some(long)), Some(long));
        assert_eq!(earlier(None, None), None);
    }
}
