//! Auto-scaling, idle-expiring thread pool for callers' synchronous decision
//! functions.
//!
//! Warm workers are reused across connections with no thread creation on the
//! common path. When all existing workers are busy (for example on a slow
//! handshake or DNS lookup), a new worker is spawned on demand so other
//! connections never stall behind it. Idle workers exit automatically once
//! traffic quiets.

use std::collections::VecDeque;
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use crate::{Event, EventHook, emit_event};

/// How long an idle worker waits for more work before exiting.
const KEEPALIVE: Duration = Duration::from_secs(5);

/// A pool that runs one function `F` for each submitted `(connection_id, item)`.
pub(crate) struct Workers<T, F> {
    shared: Arc<Shared<T, F>>,
}

struct Shared<T, F> {
    each: F,
    on_event: Option<EventHook>,
    state: Mutex<State<T>>,
    ready: Condvar,
    done: Condvar,
}

struct State<T> {
    queue: VecDeque<(u64, T)>,
    idle: usize,
    alive: usize,
    closed: bool,
}

impl<T, F> Workers<T, F>
where
    T: Send + 'static,
    F: Fn(T) + Send + Sync + 'static,
{
    pub(crate) fn new(each: F, on_event: Option<EventHook>) -> Workers<T, F> {
        Workers {
            shared: Arc::new(Shared {
                each,
                on_event,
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

    /// Submits `(id, item)` to run on a worker. Returns `Err(item)` without
    /// dropping it if the pool is closing or no thread could be started.
    pub(crate) fn submit(&self, id: u64, item: T) -> Result<(), T> {
        let mut state = self.shared.lock();
        if state.closed {
            return Err(item);
        }
        if state.queue.len() < state.idle {
            state.queue.push_back((id, item));
            self.shared.ready.notify_one();
            return Ok(());
        }
        state.alive += 1;
        drop(state);
        let shared = Arc::clone(&self.shared);
        let spawned = thread::Builder::new().spawn(move || worker_loop(shared));
        if let Err(err) = spawned {
            let mut state = self.shared.lock();
            state.alive -= 1;
            if state.alive == 0 {
                self.shared.done.notify_all();
            }
            drop(state);
            emit_event(self.shared.on_event.as_ref(), Event::WorkerSpawnFailed(err));
            return Err(item);
        }
        let mut state = self.shared.lock();
        if state.closed {
            return Err(item);
        }
        state.queue.push_back((id, item));
        self.shared.ready.notify_one();
        Ok(())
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

/// Decrements `alive` when a worker exits, so shutdown can never hang.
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

fn run_one<T, F>(shared: &Shared<T, F>, id: u64, item: T)
where
    F: Fn(T),
{
    if panic::catch_unwind(AssertUnwindSafe(|| (shared.each)(item))).is_err() {
        emit_event(
            shared.on_event.as_ref(),
            Event::DecisionPanicked { connection: id },
        );
    }
}

fn worker_loop<T, F>(shared: Arc<Shared<T, F>>)
where
    F: Fn(T),
{
    let _guard = Guard(Arc::clone(&shared));
    loop {
        let next = {
            let mut state = shared.lock();
            if let Some(job) = state.queue.pop_front() {
                Some(job)
            } else if state.closed {
                None
            } else {
                let deadline = Instant::now() + KEEPALIVE;
                state.idle += 1;
                let job = loop {
                    if let Some(job) = state.queue.pop_front() {
                        break Some(job);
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
                    if let Some(job) = state.queue.pop_front() {
                        break Some(job);
                    }
                    if waited.timed_out() || state.closed {
                        break None;
                    }
                };
                state.idle -= 1;
                job
            }
        };
        let Some((id, item)) = next else {
            return;
        };
        run_one(&shared, id, item);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::mpsc;

    use super::*;

    struct DropFlag(Arc<AtomicBool>);

    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn rejected_submit_returns_item_without_dropping_and_panics_recover() {
        const PREFIX: &str = "[expected-panic] ";
        static INSTALL: std::sync::Once = std::sync::Once::new();
        INSTALL.call_once(|| {
            let prev = std::panic::take_hook();
            std::panic::set_hook(Box::new(move |info| {
                let msg = info
                    .payload()
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| info.payload().downcast_ref::<String>().map(String::as_str));
                if msg.is_some_and(|m| m.starts_with(PREFIX)) {
                    return;
                }
                prev(info);
            }));
        });

        let (ev_tx, ev_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let hook: EventHook = Arc::new(move |ev| {
            if let Event::DecisionPanicked { connection } = ev {
                let _ = ev_tx.send(connection);
            }
        });
        let workers = Workers::new(
            move |(id, _flag): (u64, DropFlag)| {
                if id == 1 {
                    panic!("{PREFIX}worker decision panic");
                }
                let _ = done_tx.send(id);
            },
            Some(hook),
        );

        let f1 = Arc::new(AtomicBool::new(false));
        assert!(workers.submit(1, (1, DropFlag(Arc::clone(&f1)))).is_ok());
        assert_eq!(ev_rx.recv().unwrap(), 1);
        assert!(f1.load(Ordering::SeqCst));

        let f2 = Arc::new(AtomicBool::new(false));
        assert!(workers.submit(2, (2, DropFlag(Arc::clone(&f2)))).is_ok());
        assert_eq!(done_rx.recv().unwrap(), 2);

        workers.shutdown();

        let f3 = Arc::new(AtomicBool::new(false));
        let returned = workers.submit(3, (3, DropFlag(Arc::clone(&f3))));
        assert!(returned.is_err());
        assert!(
            !f3.load(Ordering::SeqCst),
            "rejected item must not be dropped inside submit"
        );
        drop(returned);
        assert!(f3.load(Ordering::SeqCst));
    }
}
