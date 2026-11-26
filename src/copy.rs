//! Copies bytes both ways between two connections.

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpStream};
use std::thread;

/// Copies what each connection sends to the other, until both have finished
/// sending or one of them breaks. Returns how many bytes went from `client`
/// to `destination`, and how many came back.
pub(crate) fn both_ways(client: &TcpStream, destination: &TcpStream) -> (u64, u64) {
    // Bytes go on as they come, without waiting for a full packet.
    let _ = client.set_nodelay(true);
    let _ = destination.set_nodelay(true);
    thread::scope(|scope| {
        let back = thread::Builder::new().spawn_scoped(scope, || one_way(destination, client));
        match back {
            Ok(back) => {
                let sent = one_way(client, destination);
                (sent, back.join().unwrap_or(0))
            }
            // Without a second thread, nothing can be carried.
            Err(_) => (0, 0),
        }
    })
}

/// Copies what `from` sends to `to`, and returns how many bytes that was.
fn one_way(mut from: &TcpStream, mut to: &TcpStream) -> u64 {
    let mut buffer = [0u8; 64 * 1024];
    let mut copied = 0;
    loop {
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
            }
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(_) => break,
        }
    }
    // One of the two has broken, so the other direction ends too.
    let _ = from.shutdown(Shutdown::Both);
    let _ = to.shutdown(Shutdown::Both);
    copied
}
