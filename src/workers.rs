//! Auto-scaling, idle-expiring thread pool for callers' synchronous decision
//! functions.
//!
//! Warm workers are reused across connections with no thread creation on the
//! common path. When all existing workers are busy (for example on a slow
//! handshake or DNS lookup), a new worker is spawned on demand so other
//! connections never stall behind it. Idle workers exit automatically once
//! traffic quiets.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

/// How long an idle worker waits for more work before exiting.
const KEEPALIVE: Duration = Duration::from_secs(5);

/// A pool that runs one function `F` for each submitted item `T`.
pub(crate) struct Workers<T, F> {
    shared: Arc<Shared<T, F>>,
}

struct Shared<T, F> {
    each: F,
    state: Mutex<State<T>>,
    ready: Condvar,
    done: Condvar,
}

struct State<T> {
    queue: VecDeque<T>,
    idle: usize,
    alive: usize,
    closed: bool,
}

impl<T, F> Workers<T, F>
where
    T: Send + 'static,
    F: Fn(T) + Send + Sync + 'static,
{
    pub(crate) fn new(each: F) -> Workers<T, F> {
        Workers {
            shared: Arc::new(Shared {
                each,
                state: Mutex::new(State {
                    queue: VecDeque::new(),
                    idle: 0,
                    alive: 0,
                    closed: false,
                }),
                ready: Condvar::new(),
                done: Condvar::new(),
            }),
        }
    }

    /// Submits `item` to run on a worker. Returns `false` if the pool is
    /// closing or no thread could be started.
    pub(crate) fn submit(&self, item: T) -> bool {
        let mut state = self.shared.lock();
        if state.closed {
            return false;
        }
        if state.queue.len() < state.idle {
            state.queue.push_back(item);
            self.shared.ready.notify_one();
            return true;
        }
        state.alive += 1;
        drop(state);
        let shared = Arc::clone(&self.shared);
        let spawned = thread::Builder::new().spawn(move || worker_loop(shared, item));
        if spawned.is_err() {
            let mut state = self.shared.lock();
            state.alive -= 1;
            if state.alive == 0 {
                self.shared.done.notify_all();
            }
            return false;
        }
        true
    }

    /// Stops accepting work and waits for every running worker to exit.
    pub(crate) fn shutdown(&self) {
        self.shared.shutdown();
    }
}

impl<T, F> Drop for Workers<T, F> {
    fn drop(&mut self) {
        self.shared.shutdown();
    }
}

impl<T, F> Shared<T, F> {
    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn shutdown(&self) {
        let mut state = self.lock();
        state.closed = true;
        self.ready.notify_all();
        while state.alive > 0 {
            state = self
                .done
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
}

/// Decrements `alive` even if the caller's function panics, so shutdown can
/// never hang.
struct Guard<T, F>(Arc<Shared<T, F>>);

impl<T, F> Drop for Guard<T, F> {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.alive -= 1;
        if state.alive == 0 {
            self.0.done.notify_all();
        }
    }
}

fn worker_loop<T, F>(shared: Arc<Shared<T, F>>, first: T)
where
    F: Fn(T),
{
    let _guard = Guard(Arc::clone(&shared));
    (shared.each)(first);
    loop {
        let next = {
            let mut state = shared.lock();
            if let Some(item) = state.queue.pop_front() {
                Some(item)
            } else if state.closed {
                None
            } else {
                let deadline = Instant::now() + KEEPALIVE;
                state.idle += 1;
                let item = loop {
                    if let Some(item) = state.queue.pop_front() {
                        break Some(item);
                    }
                    if state.closed {
                        break None;
                    }
                    let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                        break None;
                    };
                    let (guard, waited) = shared
                        .ready
                        .wait_timeout(state, left)
                        .unwrap_or_else(PoisonError::into_inner);
                    state = guard;
                    if let Some(item) = state.queue.pop_front() {
                        break Some(item);
                    }
                    if waited.timed_out() || state.closed {
                        break None;
                    }
                };
                state.idle -= 1;
                item
            }
        };
        let Some(item) = next else {
            return;
        };
        (shared.each)(item);
    }
}
