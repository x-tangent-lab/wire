//! Non-blocking stream transfer engine for an `epoll` loop.
//!
//! Uses a single reusable non-blocking pipe per loop to `splice(2)` bytes
//! between joined sockets with zero userspace copies on the normal path. On
//! backpressure, only the unwritten remainder spills into a per-direction
//! pending buffer (the same buffer used for caller-supplied prefix bytes).
//! Falls back transparently to `read`/`write` through one shared scratch
//! buffer if the kernel rejects `splice`.

use std::io::{self, ErrorKind};
use std::net::Shutdown;
use std::os::fd::OwnedFd;

use rustix::io::Errno;
use rustix::pipe::{PipeFlags, SpliceFlags, pipe_with, splice};

use crate::stream::carried::Carried;

/// Size of one splice/copy chunk, matching Linux's default 64 KiB pipe.
const CHUNK: usize = 64 * 1024;

/// Maximum bytes moved per `epoll` event for one direction before yielding
/// to other ready connections on the same loop.
const BUDGET: usize = 4 * CHUNK;

/// Flags for non-blocking, zero-copy `splice(2)` calls.
const SPLICE_FLAGS: SpliceFlags = SpliceFlags::NONBLOCK.union(SpliceFlags::MOVE);

/// Outcome of one non-blocking transfer or flush step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// Connection remains open; `written` says whether bytes reached `to`.
    Open { written: bool },
    /// This direction saw EOF and shut down `to` for writing.
    Eof { written: bool },
    /// A socket failed; both sides of the connection must end.
    Broken,
}

/// Reusable pipe and scratch buffer owned by one `epoll` loop.
pub(crate) struct Pump {
    pipe_read: OwnedFd,
    pipe_write: OwnedFd,
    scratch: Vec<u8>,
}

impl Pump {
    pub(crate) fn new() -> io::Result<Pump> {
        let (pipe_read, pipe_write) = pipe_with(PipeFlags::CLOEXEC | PipeFlags::NONBLOCK)?;
        Ok(Pump {
            pipe_read,
            pipe_write,
            scratch: vec![0u8; CHUNK],
        })
    }

    /// Flushes any pending bytes in `half` to `to` without blocking.
    pub(crate) fn flush(half: &mut Half, to: &dyn Carried) -> Step {
        let mut written = false;
        while half.offset < half.pending.len() {
            match to.write_once(&half.pending[half.offset..]) {
                Ok(0) => return Step::Broken,
                Ok(n) => {
                    half.offset += n;
                    half.bytes += n as u64;
                    written = true;
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    return Step::Open { written };
                }
                Err(_) => return Step::Broken,
            }
        }
        half.clear_pending();
        Step::Open { written }
    }

    /// Moves ready bytes from `from` to `to` without blocking.
    ///
    /// Caller must ensure `half.has_pending()` is false and `!half.eof`.
    pub(crate) fn transfer(
        &mut self,
        half: &mut Half,
        from: &dyn Carried,
        to: &dyn Carried,
    ) -> Step {
        let mut written = false;
        let mut moved = 0usize;
        while moved < BUDGET {
            if !half.no_splice {
                match splice(
                    from.as_fd(),
                    None,
                    &self.pipe_write,
                    None,
                    CHUNK,
                    SPLICE_FLAGS,
                ) {
                    Ok(0) => {
                        to.end(Shutdown::Write);
                        half.eof = true;
                        return Step::Eof { written };
                    }
                    Ok(in_pipe) => match self.drain_pipe_to(half, to, in_pipe, &mut moved) {
                        PipeDrain::Done => {
                            written = true;
                            continue;
                        }
                        PipeDrain::Backpressured { sent_any } => {
                            return Step::Open {
                                written: written || sent_any,
                            };
                        }
                        PipeDrain::Fallback { sent_any } => {
                            written |= sent_any;
                            if half.has_pending() {
                                return Step::Open { written };
                            }
                            continue;
                        }
                        PipeDrain::Broken => return Step::Broken,
                    },
                    Err(Errno::INTR) => continue,
                    Err(Errno::AGAIN) => return Step::Open { written },
                    Err(Errno::INVAL | Errno::OPNOTSUPP) => {
                        half.no_splice = true;
                    }
                    Err(_) => return Step::Broken,
                }
            }
            // Fallback: read into the shared scratch buffer, write to `to`.
            match from.read_once(&mut self.scratch) {
                Ok(0) => {
                    to.end(Shutdown::Write);
                    half.eof = true;
                    return Step::Eof { written };
                }
                Ok(n) => {
                    let mut pos = 0;
                    while pos < n {
                        match to.write_once(&self.scratch[pos..n]) {
                            Ok(0) => return Step::Broken,
                            Ok(sent) => {
                                pos += sent;
                                half.bytes += sent as u64;
                                moved += sent;
                                written = true;
                            }
                            Err(error) if error.kind() == ErrorKind::Interrupted => {}
                            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                                half.pending = self.scratch[pos..n].to_vec();
                                half.offset = 0;
                                return Step::Open { written };
                            }
                            Err(_) => return Step::Broken,
                        }
                    }
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    return Step::Open { written };
                }
                Err(_) => return Step::Broken,
            }
        }
        Step::Open { written }
    }

    /// Moves `in_pipe` bytes currently sitting in `self.pipe` into `to`.
    /// Always leaves the shared pipe completely empty on return.
    fn drain_pipe_to(
        &mut self,
        half: &mut Half,
        to: &dyn Carried,
        mut in_pipe: usize,
        moved: &mut usize,
    ) -> PipeDrain {
        let mut sent_any = false;
        while in_pipe > 0 {
            match splice(
                &self.pipe_read,
                None,
                to.as_fd(),
                None,
                in_pipe,
                SPLICE_FLAGS,
            ) {
                Ok(0) => {
                    self.discard_pipe(in_pipe);
                    return PipeDrain::Broken;
                }
                Ok(sent) => {
                    in_pipe -= sent;
                    half.bytes += sent as u64;
                    *moved += sent;
                    sent_any = true;
                }
                Err(Errno::INTR) => {}
                Err(Errno::AGAIN) => {
                    if !self.spill_pipe(half, in_pipe) {
                        return PipeDrain::Broken;
                    }
                    return PipeDrain::Backpressured { sent_any };
                }
                Err(Errno::INVAL | Errno::OPNOTSUPP) => {
                    half.no_splice = true;
                    if !self.spill_pipe(half, in_pipe) {
                        return PipeDrain::Broken;
                    }
                    return match Pump::flush(half, to) {
                        Step::Open { written } => PipeDrain::Fallback {
                            sent_any: sent_any || written,
                        },
                        Step::Eof { .. } | Step::Broken => PipeDrain::Broken,
                    };
                }
                Err(_) => {
                    self.discard_pipe(in_pipe);
                    return PipeDrain::Broken;
                }
            }
        }
        PipeDrain::Done
    }

    /// Drains `remaining` bytes from the shared pipe into `half.pending`.
    fn spill_pipe(&mut self, half: &mut Half, mut remaining: usize) -> bool {
        let mut spilled = Vec::with_capacity(remaining);
        while remaining > 0 {
            let want = remaining.min(self.scratch.len());
            match rustix::io::read(&self.pipe_read, &mut self.scratch[..want]) {
                Ok(0) => return false,
                Ok(n) => {
                    spilled.extend_from_slice(&self.scratch[..n]);
                    remaining -= n;
                }
                Err(Errno::INTR) => {}
                Err(_) => return false,
            }
        }
        half.pending = spilled;
        half.offset = 0;
        true
    }

    /// Empties `remaining` bytes from the shared pipe after a write failure.
    fn discard_pipe(&mut self, mut remaining: usize) {
        while remaining > 0 {
            let want = remaining.min(self.scratch.len());
            match rustix::io::read(&self.pipe_read, &mut self.scratch[..want]) {
                Ok(0) => return,
                Ok(n) => remaining -= n,
                Err(Errno::INTR) => {}
                Err(_) => return,
            }
        }
    }
}

enum PipeDrain {
    Done,
    Backpressured { sent_any: bool },
    Fallback { sent_any: bool },
    Broken,
}

/// Transfer state for one direction of a joined stream.
#[derive(Debug, Default)]
pub(crate) struct Half {
    pending: Vec<u8>,
    offset: usize,
    pub(crate) eof: bool,
    pub(crate) bytes: u64,
    no_splice: bool,
}

impl Half {
    pub(crate) fn with_prefix(prefix: Vec<u8>) -> Half {
        Half {
            pending: prefix,
            offset: 0,
            eof: false,
            bytes: 0,
            no_splice: false,
        }
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.offset < self.pending.len()
    }

    fn clear_pending(&mut self) {
        self.pending = Vec::new();
        self.offset = 0;
    }
}
