//! Non-blocking stdout event writer for the `wire` command.
//!
//! Formats lifecycle events (`listening`, `joined`, `ended`, `unreachable`,
//! `reloaded`) and hands them to a dedicated writer thread through a bounded
//! queue so a slow or stalled stdout reader can never block `epoll` loops,
//! decision workers, or the main signal/control loop. When the queue is full,
//! new lines are dropped and counted, and a summary notice is emitted once
//! space opens.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

/// Maximum unread event lines buffered for the stdout writer thread.
const QUEUE_LIMIT: usize = 4096;

/// Maximum time clean shutdown waits for queued stdout lines to flush.
const SHUTDOWN_FLUSH: Duration = Duration::from_millis(250);

/// Non-blocking handle for emitting formatted command lifecycle events.
#[derive(Clone)]
pub(crate) struct Output {
    inner: Option<Arc<Inner>>,
}

struct Inner {
    json: bool,
    state: Mutex<QueueState>,
    ready: Condvar,
    done: Condvar,
}

struct QueueState {
    lines: VecDeque<String>,
    dropped: u64,
    closed: bool,
    finished: bool,
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, QueueState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Output {
    /// Creates an event writer. When `quiet` is `true`, no writer thread is
    /// spawned and all event methods are no-ops.
    pub(crate) fn new(quiet: bool, json: bool) -> io::Result<Output> {
        if quiet {
            return Ok(Output { inner: None });
        }
        let inner = Arc::new(Inner {
            json,
            state: Mutex::new(QueueState {
                lines: VecDeque::new(),
                dropped: 0,
                closed: false,
                finished: false,
            }),
            ready: Condvar::new(),
            done: Condvar::new(),
        });
        let bg = Arc::clone(&inner);
        thread::Builder::new().spawn(move || writer_loop(bg))?;
        Ok(Output { inner: Some(inner) })
    }

    pub(crate) fn listening(&self, place: &str) {
        self.emit(|json| {
            if json {
                format!(
                    r#"{{"event":"listening","place":"{}"}}"#,
                    json_escape(place)
                )
            } else {
                format!("listening on {place}")
            }
        });
    }

    pub(crate) fn joined(&self, place: &str, number: u64) {
        self.emit(|json| {
            if json {
                format!(
                    r#"{{"event":"joined","place":"{}","connection":{number}}}"#,
                    json_escape(place)
                )
            } else {
                format!("{place} {number} joined")
            }
        });
    }

    pub(crate) fn ended(&self, place: &str, number: u64, sent: u64, received: u64) {
        self.emit(|json| {
            if json {
                format!(
                    r#"{{"event":"ended","place":"{}","connection":{number},"sent":{sent},"received":{received}}}"#,
                    json_escape(place)
                )
            } else {
                format!("{place} {number} ended sent {sent} received {received}")
            }
        });
    }

    pub(crate) fn unreachable(&self, place: &str, number: u64, error: &io::Error) {
        self.emit(|json| {
            if json {
                format!(
                    r#"{{"event":"unreachable","place":"{}","connection":{number},"error":"{}"}}"#,
                    json_escape(place),
                    json_escape(&error.to_string())
                )
            } else {
                format!("{place} {number} unreachable: {error}")
            }
        });
    }

    pub(crate) fn reloaded(&self) {
        self.emit(|json| {
            if json {
                r#"{"event":"reloaded"}"#.to_owned()
            } else {
                "reloaded".to_owned()
            }
        });
    }

    /// Closes the queue and waits briefly for buffered lines to flush on clean
    /// shutdown without hanging if stdout is stalled.
    pub(crate) fn finish(&self) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        let deadline = Instant::now() + SHUTDOWN_FLUSH;
        let mut state = inner.lock();
        state.closed = true;
        inner.ready.notify_all();
        while !state.finished {
            let Some(left) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (guard, waited) = inner
                .done
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner);
            state = guard;
            if waited.timed_out() {
                break;
            }
        }
    }

    fn emit(&self, format_line: impl FnOnce(bool) -> String) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        let mut state = inner.lock();
        if state.closed {
            return;
        }
        if state.lines.len() >= QUEUE_LIMIT {
            state.dropped = state.dropped.saturating_add(1);
            return;
        }
        let line = format_line(inner.json);
        state.lines.push_back(line);
        inner.ready.notify_one();
    }
}

fn writer_loop(inner: Arc<Inner>) {
    let mut out = io::stdout().lock();
    loop {
        let (dropped, line) = {
            let mut state = inner.lock();
            while state.lines.is_empty() && state.dropped == 0 && !state.closed {
                state = inner
                    .ready
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            let dropped = std::mem::take(&mut state.dropped);
            let line = state.lines.pop_front();
            if dropped == 0 && line.is_none() && state.closed {
                state.finished = true;
                inner.done.notify_all();
                return;
            }
            (dropped, line)
        };
        if dropped > 0 {
            let notice = format_dropped(inner.json, dropped);
            if writeln!(out, "{notice}").is_err() {
                abort_writer(&inner);
                return;
            }
        }
        if let Some(line) = line
            && writeln!(out, "{line}").is_err()
        {
            abort_writer(&inner);
            return;
        }
    }
}

fn abort_writer(inner: &Inner) {
    let mut state = inner.lock();
    state.closed = true;
    state.lines.clear();
    state.dropped = 0;
    state.finished = true;
    inner.done.notify_all();
}

fn format_dropped(json: bool, count: u64) -> String {
    if json {
        format!(r#"{{"event":"dropped","count":{count}}}"#)
    } else if count == 1 {
        "dropped 1 line".to_owned()
    } else {
        format!("dropped {count} lines")
    }
}

/// Escapes a string for JSON output without pulling in `serde`.
fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_escape_handles_special_and_all_control_characters() {
        assert_eq!(json_escape("plain-utf8-é"), "plain-utf8-é");
        assert_eq!(
            json_escape("\"\\/\n\r\t\x00\x08\x1f"),
            "\\\"\\\\/\\n\\r\\t\\u0000\\u0008\\u001f"
        );
        for code in 0u8..0x20 {
            let escaped = json_escape(&String::from(code as char));
            assert!(
                !escaped.bytes().any(|b| b < 0x20),
                "unescaped control byte {code:#x}: {escaped}"
            );
        }
    }

    #[test]
    fn format_dropped_and_quiet_output_behave_consistently() {
        assert_eq!(format_dropped(false, 1), "dropped 1 line");
        assert_eq!(format_dropped(false, 42), "dropped 42 lines");
        assert_eq!(format_dropped(true, 1), r#"{"event":"dropped","count":1}"#);
        assert_eq!(
            format_dropped(true, 42),
            r#"{"event":"dropped","count":42}"#
        );

        let quiet = Output::new(true, true).unwrap();
        quiet.listening("127.0.0.1:0");
        quiet.joined("127.0.0.1:0", 1);
        quiet.ended("127.0.0.1:0", 1, 10, 20);
        quiet.reloaded();
        quiet.finish();
    }
}
