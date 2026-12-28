//! Non-blocking stream transfer engine for an event loop.
//!
//! On Linux, uses a single reusable non-blocking pipe per loop to `splice(2)`
//! bytes between joined sockets with zero userspace copies on the normal path,
//! spilling only unwritten remainders into a per-direction pending buffer on
//! backpressure and falling back to `read`/`write` through one shared scratch
//! buffer if the kernel rejects `splice`. On macOS, transfers directly through
//! the shared scratch buffer with identical backpressure, half-close, and
//! exact byte-cap semantics.

use std::io::{self, ErrorKind};
use std::net::Shutdown;
#[cfg(target_os = "linux")]
use std::os::fd::OwnedFd;

#[cfg(target_os = "linux")]
use rustix::io::Errno;
#[cfg(target_os = "linux")]
use rustix::pipe::{PipeFlags, SpliceFlags, pipe_with, splice};

use crate::stream::carried::Carried;

/// Size of one splice/copy chunk, matching Linux's default 64 KiB pipe.
const CHUNK: usize = 64 * 1024;

/// Maximum bytes moved per readiness event for one direction before yielding
/// to other ready connections on the same loop.
const BUDGET: usize = 4 * CHUNK;

/// Flags for non-blocking, zero-copy `splice(2)` calls.
#[cfg(target_os = "linux")]
const SPLICE_FLAGS: SpliceFlags = SpliceFlags::NONBLOCK.union(SpliceFlags::MOVE);

/// Outcome of one non-blocking transfer or flush step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// Connection remains open; `written` is the bytes moved to `to`.
    Open { written: u64 },
    /// This direction saw EOF and shut down `to` for writing.
    Eof { written: u64 },
    /// The connection reached its `max_bytes` cap and must end.
    Limit { written: u64 },
    /// A socket failed; both sides of the connection must end.
    Broken { written: u64 },
}

/// Reusable transfer buffers (plus shared pipe on Linux) owned by one event loop.
pub(crate) struct Pump {
    #[cfg(target_os = "linux")]
    pipe_read: OwnedFd,
    #[cfg(target_os = "linux")]
    pipe_write: OwnedFd,
    scratch: Vec<u8>,
}

impl Pump {
    pub(crate) fn new() -> io::Result<Pump> {
        #[cfg(target_os = "linux")]
        {
            let (pipe_read, pipe_write) = pipe_with(PipeFlags::CLOEXEC | PipeFlags::NONBLOCK)?;
            Ok(Pump {
                pipe_read,
                pipe_write,
                scratch: vec![0u8; CHUNK],
            })
        }
        #[cfg(not(target_os = "linux"))]
        {
            Ok(Pump {
                scratch: vec![0u8; CHUNK],
            })
        }
    }

    /// Flushes any pending bytes in `half` to `to` without blocking,
    /// stopping cleanly if `budget` reaches zero.
    pub(crate) fn flush(half: &mut Half, to: &dyn Carried, mut budget: Option<u64>) -> Step {
        let mut written = 0u64;
        while half.offset < half.pending.len() {
            let max_send = match budget {
                Some(0) => return Step::Limit { written },
                Some(left) => usize::try_from(left).unwrap_or(usize::MAX),
                None => usize::MAX,
            };
            let end = half.pending.len().min(half.offset.saturating_add(max_send));
            match to.write_once(&half.pending[half.offset..end]) {
                Ok(0) => return Step::Broken { written },
                Ok(n) => {
                    half.offset += n;
                    half.bytes += n as u64;
                    written += n as u64;
                    if let Some(left) = &mut budget {
                        *left = left.saturating_sub(n as u64);
                        if *left == 0 {
                            return Step::Limit { written };
                        }
                    }
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    return Step::Open { written };
                }
                Err(_) => return Step::Broken { written },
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
        mut budget: Option<u64>,
    ) -> Step {
        let mut written = 0u64;
        let mut moved = 0usize;
        while moved < BUDGET {
            let chunk_limit = match budget {
                Some(0) => return Step::Limit { written },
                Some(left) => CHUNK.min(usize::try_from(left).unwrap_or(CHUNK)),
                None => CHUNK,
            };
            #[cfg(target_os = "linux")]
            if !half.no_splice {
                match splice(
                    from.as_fd(),
                    None,
                    &self.pipe_write,
                    None,
                    chunk_limit,
                    SPLICE_FLAGS,
                ) {
                    Ok(0) => {
                        to.end(Shutdown::Write);
                        half.eof = true;
                        return Step::Eof { written };
                    }
                    Ok(in_pipe) => {
                        match self.drain_pipe_to(half, to, in_pipe, &mut moved, &mut budget) {
                            PipeDrain::Done { sent } => {
                                written += sent;
                                if budget == Some(0) {
                                    return Step::Limit { written };
                                }
                                continue;
                            }
                            PipeDrain::Backpressured { sent } => {
                                written += sent;
                                return Step::Open { written };
                            }
                            PipeDrain::Fallback { sent, limit } => {
                                written += sent;
                                if limit {
                                    return Step::Limit { written };
                                }
                                if half.has_pending() {
                                    return Step::Open { written };
                                }
                                continue;
                            }
                            PipeDrain::Broken { sent } => {
                                return Step::Broken {
                                    written: written + sent,
                                };
                            }
                        }
                    }
                    Err(Errno::INTR) => continue,
                    Err(Errno::AGAIN) => return Step::Open { written },
                    Err(Errno::INVAL | Errno::OPNOTSUPP) => {
                        half.no_splice = true;
                    }
                    Err(_) => return Step::Broken { written },
                }
            }
            // Fallback: read into the shared scratch buffer, write to `to`.
            match from.read_once(&mut self.scratch[..chunk_limit]) {
                Ok(0) => {
                    to.end(Shutdown::Write);
                    half.eof = true;
                    return Step::Eof { written };
                }
                Ok(n) => {
                    let mut pos = 0;
                    while pos < n {
                        match to.write_once(&self.scratch[pos..n]) {
                            Ok(0) => return Step::Broken { written },
                            Ok(sent) => {
                                pos += sent;
                                half.bytes += sent as u64;
                                moved += sent;
                                written += sent as u64;
                                if let Some(left) = &mut budget {
                                    *left = left.saturating_sub(sent as u64);
                                    if *left == 0 {
                                        return Step::Limit { written };
                                    }
                                }
                            }
                            Err(error) if error.kind() == ErrorKind::Interrupted => {}
                            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                                half.pending = self.scratch[pos..n].to_vec();
                                half.offset = 0;
                                return Step::Open { written };
                            }
                            Err(_) => return Step::Broken { written },
                        }
                    }
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    return Step::Open { written };
                }
                Err(_) => return Step::Broken { written },
            }
        }
        Step::Open { written }
    }

    /// Moves `in_pipe` bytes currently sitting in `self.pipe` into `to`.
    /// Always leaves the shared pipe completely empty on return.
    #[cfg(target_os = "linux")]
    fn drain_pipe_to(
        &mut self,
        half: &mut Half,
        to: &dyn Carried,
        mut in_pipe: usize,
        moved: &mut usize,
        budget: &mut Option<u64>,
    ) -> PipeDrain {
        let mut sent_total = 0u64;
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
                    return PipeDrain::Broken { sent: sent_total };
                }
                Ok(sent) => {
                    in_pipe -= sent;
                    half.bytes += sent as u64;
                    *moved += sent;
                    sent_total += sent as u64;
                    if let Some(left) = budget {
                        *left = left.saturating_sub(sent as u64);
                    }
                }
                Err(Errno::INTR) => {}
                Err(Errno::AGAIN) => {
                    if !self.spill_pipe(half, in_pipe) {
                        return PipeDrain::Broken { sent: sent_total };
                    }
                    return PipeDrain::Backpressured { sent: sent_total };
                }
                Err(Errno::INVAL | Errno::OPNOTSUPP) => {
                    half.no_splice = true;
                    if !self.spill_pipe(half, in_pipe) {
                        return PipeDrain::Broken { sent: sent_total };
                    }
                    return match Pump::flush(half, to, *budget) {
                        Step::Open { written } | Step::Eof { written } => {
                            if let Some(left) = budget {
                                *left = left.saturating_sub(written);
                            }
                            PipeDrain::Fallback {
                                sent: sent_total + written,
                                limit: false,
                            }
                        }
                        Step::Limit { written } => {
                            *budget = Some(0);
                            PipeDrain::Fallback {
                                sent: sent_total + written,
                                limit: true,
                            }
                        }
                        Step::Broken { written } => PipeDrain::Broken {
                            sent: sent_total + written,
                        },
                    };
                }
                Err(_) => {
                    self.discard_pipe(in_pipe);
                    return PipeDrain::Broken { sent: sent_total };
                }
            }
        }
        PipeDrain::Done { sent: sent_total }
    }

    /// Drains `remaining` bytes from the shared pipe into `half.pending`.
    #[cfg(target_os = "linux")]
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
    #[cfg(target_os = "linux")]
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

#[cfg(target_os = "linux")]
enum PipeDrain {
    Done { sent: u64 },
    Backpressured { sent: u64 },
    Fallback { sent: u64, limit: bool },
    Broken { sent: u64 },
}

/// Transfer state for one direction of a joined stream.
#[derive(Debug, Default)]
pub(crate) struct Half {
    pending: Vec<u8>,
    offset: usize,
    pub(crate) eof: bool,
    pub(crate) bytes: u64,
    #[cfg(target_os = "linux")]
    no_splice: bool,
}

impl Half {
    pub(crate) fn with_prefix(prefix: Vec<u8>) -> Half {
        Half {
            pending: prefix,
            offset: 0,
            eof: false,
            bytes: 0,
            #[cfg(target_os = "linux")]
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

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::os::unix::net::UnixStream;

    use super::*;

    fn nonblocking_pair() -> (UnixStream, UnixStream) {
        let (a, b) = UnixStream::pair().unwrap();
        a.set_nonblocking(true).unwrap();
        b.set_nonblocking(true).unwrap();
        (a, b)
    }

    fn raise_buf(stream: &UnixStream, bytes: libc::c_int) {
        use std::os::fd::AsRawFd;
        // SAFETY: `SO_SNDBUF`/`SO_RCVBUF` take a `c_int`.
        unsafe {
            libc::setsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&raw const bytes).cast(),
                size_of::<libc::c_int>() as libc::socklen_t,
            );
            libc::setsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                (&raw const bytes).cast(),
                size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }

    fn source_pair() -> (UnixStream, UnixStream) {
        let (peer, end) = nonblocking_pair();
        raise_buf(&peer, 64 * 1024);
        raise_buf(&end, 64 * 1024);
        (peer, end)
    }

    #[test]
    fn enforces_exact_budget_across_prefix_and_transfer_for_both_paths() {
        #[cfg(target_os = "linux")]
        let modes = [false, true];
        #[cfg(not(target_os = "linux"))]
        let modes = [true];

        for no_splice in modes {
            let mut pump = Pump::new().unwrap();
            let (mut src_peer, src) = nonblocking_pair();
            let (dst, mut dst_peer) = nonblocking_pair();

            let mut half = Half::with_prefix(b"HEAD".to_vec());
            #[cfg(target_os = "linux")]
            {
                half.no_splice = no_splice;
            }
            #[cfg(not(target_os = "linux"))]
            let _ = no_splice;

            // Total budget of 10 bytes: 4 from prefix + 6 from stream.
            assert_eq!(
                Pump::flush(&mut half, &dst, Some(10)),
                Step::Open { written: 4 }
            );
            assert!(!half.has_pending());

            src_peer.write_all(b"0123456789abcdef").unwrap();
            assert_eq!(
                pump.transfer(&mut half, &src, &dst, Some(6)),
                Step::Limit { written: 6 }
            );
            assert_eq!(half.bytes, 10);

            let mut got = [0u8; 32];
            let n = dst_peer.read(&mut got).unwrap();
            assert_eq!(&got[..n], b"HEAD012345");
        }
    }

    #[test]
    fn backpressure_spills_pending_and_eof_propagates_half_close() {
        let mut pump = Pump::new().unwrap();
        let (mut src_peer, src) = source_pair();
        let (dst, mut dst_peer) = nonblocking_pair();

        // Fill dst's socket buffer so transfer hits backpressure and spills.
        let filler = vec![0x5Au8; 64 * 1024];
        let mut filled = 0usize;
        while let Ok(n) = (&dst).write(&filler) {
            filled += n;
        }

        let payload: Vec<u8> = (0..16 * 1024).map(|i| (i % 251) as u8).collect();
        src_peer.write_all(&payload).unwrap();
        src_peer.shutdown(Shutdown::Write).unwrap();

        let mut half = Half::default();
        let step = pump.transfer(&mut half, &src, &dst, None);
        assert!(matches!(step, Step::Open { .. }));
        assert!(half.has_pending());

        // Drain the filler and verify the spilled bytes flush intact, followed by EOF.
        let mut sink = vec![0u8; 64 * 1024];
        let mut drained = 0usize;
        let mut received = Vec::new();
        while !half.eof {
            while let Ok(n) = dst_peer.read(&mut sink) {
                if n == 0 {
                    break;
                }
                if drained < filled {
                    let take_fill = (filled - drained).min(n);
                    drained += take_fill;
                    received.extend_from_slice(&sink[take_fill..n]);
                } else {
                    received.extend_from_slice(&sink[..n]);
                }
            }
            if half.has_pending() {
                assert!(matches!(
                    Pump::flush(&mut half, &dst, None),
                    Step::Open { .. }
                ));
            } else {
                let s = pump.transfer(&mut half, &src, &dst, None);
                assert!(matches!(s, Step::Open { .. } | Step::Eof { .. }));
            }
        }
        // Drain any remaining bytes up to EOF.
        dst_peer.set_nonblocking(false).unwrap();
        dst_peer.read_to_end(&mut received).unwrap();
        assert_eq!(received, payload);
        assert_eq!(half.bytes, payload.len() as u64);
    }

    #[test]
    fn fallback_handles_backpressure_mid_flush_budget_and_eof() {
        let mut pump = Pump::new().unwrap();
        let (mut src_peer, src) = source_pair();
        let (dst, mut dst_peer) = nonblocking_pair();

        // Fill dst's buffer so fallback write hits WouldBlock and spills.
        let filler = vec![0xA5u8; 64 * 1024];
        let mut filled = 0usize;
        while let Ok(n) = (&dst).write(&filler) {
            filled += n;
        }

        let payload: Vec<u8> = (0..12 * 1024).map(|i| ((i * 7) % 251) as u8).collect();
        src_peer.write_all(&payload).unwrap();

        let mut half = Half::default();
        #[cfg(target_os = "linux")]
        {
            half.no_splice = true;
        }
        assert!(matches!(
            pump.transfer(&mut half, &src, &dst, Some(8 * 1024)),
            Step::Open { .. }
        ));
        assert!(half.has_pending());

        // Drain the filler and flush with a remaining budget that caps mid-pending.
        let mut sink = vec![0u8; 64 * 1024];
        let mut drained = 0usize;
        let mut received = Vec::new();
        let mut hit_limit = false;
        while !hit_limit {
            while let Ok(n) = dst_peer.read(&mut sink) {
                if n == 0 {
                    break;
                }
                if drained < filled {
                    let take = (filled - drained).min(n);
                    drained += take;
                    received.extend_from_slice(&sink[take..n]);
                } else {
                    received.extend_from_slice(&sink[..n]);
                }
            }
            let remaining = (8 * 1024u64).saturating_sub(half.bytes);
            if half.has_pending() {
                if matches!(
                    Pump::flush(&mut half, &dst, Some(remaining)),
                    Step::Limit { .. }
                ) {
                    hit_limit = true;
                }
            } else if matches!(
                pump.transfer(&mut half, &src, &dst, Some(remaining)),
                Step::Limit { .. }
            ) {
                hit_limit = true;
            }
        }
        drop(dst);
        dst_peer.set_nonblocking(false).unwrap();
        while let Ok(n) = dst_peer.read(&mut sink) {
            if n == 0 {
                break;
            }
            if drained < filled {
                let take = (filled - drained).min(n);
                drained += take;
                received.extend_from_slice(&sink[take..n]);
            } else {
                received.extend_from_slice(&sink[..n]);
            }
        }
        assert_eq!(half.bytes, 8 * 1024);
        assert_eq!(received, &payload[..8 * 1024]);
    }

    #[test]
    fn broken_destination_drains_shared_pipe_cleanly_for_next_connection() {
        let mut pump = Pump::new().unwrap();

        // Connection 1: destination peer closed before splice-out -> EPIPE -> Broken.
        let (mut src1_peer, src1) = source_pair();
        let (dst1, dst1_peer) = nonblocking_pair();
        drop(dst1_peer);
        src1_peer.write_all(&vec![0xEEu8; 32 * 1024]).unwrap();

        let mut half1 = Half::default();
        assert_eq!(
            pump.transfer(&mut half1, &src1, &dst1, None),
            Step::Broken { written: 0 }
        );

        // Connection 2 sharing the exact same `Pump` must see zero foreign bytes.
        let (mut src2_peer, src2) = nonblocking_pair();
        let (dst2, mut dst2_peer) = nonblocking_pair();
        let clean = b"CLEAN-STREAM-PAYLOAD";
        src2_peer.write_all(clean).unwrap();
        src2_peer.shutdown(Shutdown::Write).unwrap();

        let mut half2 = Half::default();
        while !half2.eof {
            assert!(matches!(
                pump.transfer(&mut half2, &src2, &dst2, None),
                Step::Open { .. } | Step::Eof { .. }
            ));
        }
        let mut got = Vec::new();
        dst2_peer.set_nonblocking(false).unwrap();
        dst2_peer.read_to_end(&mut got).unwrap();
        assert_eq!(got, clean);
        assert_eq!(half2.bytes, clean.len() as u64);
    }
}
