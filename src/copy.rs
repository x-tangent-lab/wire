//! Copies bytes both ways between two connections, until both have finished
//! sending, one of them breaks, or neither has sent anything for too long.

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::Errno;

/// Copies what each connection sends to the other, until both have finished
/// sending or one of them breaks. With `idle`, it also ends once neither
/// has sent anything for that long. Returns how many bytes went from
/// `client` to `destination`, and how many came back.
pub(crate) fn both_ways(
    client: &TcpStream,
    destination: &TcpStream,
    idle: Option<Duration>,
) -> (u64, u64) {
    // Bytes go on as they come, without waiting for a full packet.
    let _ = client.set_nodelay(true);
    let _ = destination.set_nodelay(true);
    // A side that takes nothing for that long is quiet too.
    let _ = client.set_write_timeout(idle);
    let _ = destination.set_write_timeout(idle);
    let quiet = Quiet {
        limit: idle,
        started: Instant::now(),
        last: AtomicU64::new(0),
    };
    let quiet = &quiet;
    thread::scope(|scope| {
        let back =
            thread::Builder::new().spawn_scoped(scope, || one_way(destination, client, quiet));
        match back {
            Ok(back) => {
                let sent = one_way(client, destination, quiet);
                (sent, back.join().unwrap_or(0))
            }
            // Without a second thread, nothing can be carried.
            Err(_) => (0, 0),
        }
    })
}

/// How long a joined connection has been quiet, both ways together.
struct Quiet {
    /// How long it may be. `None` lets it be quiet for ever.
    limit: Option<Duration>,
    /// When it was joined, which the time of its bytes is counted from.
    started: Instant,
    /// When bytes last went either way, in milliseconds since it was joined.
    last: AtomicU64,
}

impl Quiet {
    /// Notes that bytes went one way or the other.
    fn touch(&self) {
        let now = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.last.store(now, Ordering::Relaxed);
    }

    /// Waits until `from` has something to read, or has ended. Returns
    /// whether it has: it has not when the connection has been quiet for
    /// too long, whatever the other way carried meanwhile.
    fn awaits(&self, from: &TcpStream) -> bool {
        let Some(limit) = self.limit else {
            // The read that follows waits by itself.
            return true;
        };
        loop {
            let last = Duration::from_millis(self.last.load(Ordering::Relaxed));
            let quiet = self.started.elapsed().saturating_sub(last);
            let Some(left) = limit.checked_sub(quiet).filter(|left| !left.is_zero()) else {
                return false;
            };
            let left = Timespec {
                tv_sec: i64::try_from(left.as_secs()).unwrap_or(i64::MAX),
                tv_nsec: left.subsec_nanos().into(),
            };
            match poll(&mut [PollFd::new(from, PollFlags::IN)], Some(&left)) {
                // The other way may have carried something meanwhile.
                Ok(0) | Err(Errno::INTR) => {}
                // Something to read, an end or an error, which reading
                // tells apart.
                Ok(_) | Err(_) => return true,
            }
        }
    }
}

/// Copies what `from` sends to `to`, and returns how many bytes that was.
fn one_way(mut from: &TcpStream, mut to: &TcpStream, quiet: &Quiet) -> u64 {
    let mut buffer = [0u8; 64 * 1024];
    let mut copied = 0;
    while quiet.awaits(from) {
        match from.read(&mut buffer) {
            Ok(0) => {
                // `from` has finished sending, and may still be waiting for
                // an answer: only this direction ends.
                let _ = to.shutdown(Shutdown::Write);
                return copied;
            }
            Ok(count) => {
                let arrived = buffer.get(..count).unwrap_or_default();
                if to.write_all(arrived).is_err() {
                    break;
                }
                copied += count as u64;
                quiet.touch();
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(_) => break,
        }
    }
    // One of the two has broken, or both have been quiet for too long, so
    // the other direction ends too.
    let _ = from.shutdown(Shutdown::Both);
    let _ = to.shutdown(Shutdown::Both);
    copied
}
