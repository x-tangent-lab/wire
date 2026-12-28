//! Each test serves a real Unix socket in a folder of its own, or joins a
//! connection to one.

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use support::SocketDir;
use wire::{Config, tcp, unix};

mod support;

/// Longer than anything here takes, so that a failure is not a hang.
const PATIENCE: Duration = Duration::from_secs(5);

fn folder(name: &str) -> SocketDir {
    SocketDir::new("unix", name)
}

/// Serves one connection as a server that answers only once its client has
/// finished sending: with what it was sent, in upper case, and one byte
/// more.
fn shout(mut connection: impl Read + Write) {
    let mut question = String::new();
    connection.read_to_string(&mut question).unwrap();
    let answer = question.to_uppercase() + "!";
    connection.write_all(answer.as_bytes()).unwrap();
}

/// Sends `payload`, finishes sending, and returns all that comes back.
fn exchange(mut client: impl Read + Write, payload: &str, finish: impl FnOnce()) -> String {
    client.write_all(payload.as_bytes()).unwrap();
    finish();
    let mut answer = String::new();
    client.read_to_string(&mut answer).unwrap();
    answer
}

/// A stream goes from a Unix socket to TCP, and from TCP to a Unix socket,
/// as it goes between two sockets of one kind: each way ends on its own,
/// so that a server that waits for the end of its client still answers it,
/// and the bytes of each way are counted.
#[test]
fn a_stream_is_carried_between_the_two_kinds_of_socket() {
    let folder = folder("kinds");
    let big = "ping".repeat(40_000);
    let big_expected = big.to_uppercase() + "!";

    // From a Unix socket to a server of TCP.
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let to = server.local_addr().unwrap();
    thread::spawn(move || shout(server.accept().unwrap().0));
    let from = folder.join("in.sock");
    let (teller, carried) = mpsc::channel();
    let listener = UnixListener::bind(&from).unwrap();
    let _serving = unix::serve(
        listener,
        Config::new().max_connections(64),
        move |connection| {
            let teller = teller.clone();
            connection
                .on_end(move |ended| {
                    let _ = teller.send((ended.sent, ended.received));
                })
                .join(TcpStream::connect(to).unwrap());
        },
    )
    .unwrap();
    let client = UnixStream::connect(&from).unwrap();
    let finish = || client.shutdown(Shutdown::Write).unwrap();
    assert_eq!(exchange(&client, &big, finish), big_expected);
    assert_eq!(
        carried.recv_timeout(PATIENCE),
        Ok((big.len() as u64, big_expected.len() as u64))
    );

    // From TCP to a server on a Unix socket.
    let to = folder.join("out.sock");
    let server = UnixListener::bind(&to).unwrap();
    thread::spawn(move || shout(server.accept().unwrap().0));
    let (teller, carried) = mpsc::channel();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let from = listener.local_addr().unwrap();
    let _serving = tcp::serve(
        listener,
        Config::new().max_connections(64),
        move |connection| {
            let teller = teller.clone();
            connection
                .on_end(move |ended| {
                    let _ = teller.send((ended.sent, ended.received));
                })
                .join(UnixStream::connect(&to).unwrap());
        },
    )
    .unwrap();
    let client = TcpStream::connect(from).unwrap();
    let finish = || client.shutdown(Shutdown::Write).unwrap();
    assert_eq!(exchange(&client, &big, finish), big_expected);
    assert_eq!(
        carried.recv_timeout(PATIENCE),
        Ok((big.len() as u64, big_expected.len() as u64))
    );
}

/// Stopping the serving of a Unix socket ends its connections, and nothing
/// listens there any more. The file of the socket stays: it is the
/// caller's, who made it.
#[test]
fn stopping_ends_the_connections_of_a_unix_socket() {
    let folder = folder("stop");
    // A server that takes a connection and says nothing.
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let to = server.local_addr().unwrap();
    let from = folder.join("in.sock");
    let (teller, joining) = mpsc::channel();
    let listener = UnixListener::bind(&from).unwrap();
    let serving = unix::serve(
        listener,
        Config::new().max_connections(64),
        move |connection| {
            let reached = TcpStream::connect(to).unwrap();
            connection.join(reached);
            let _ = teller.send(());
        },
    )
    .unwrap();

    let mut client = UnixStream::connect(&from).unwrap();
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    joining.recv_timeout(PATIENCE).unwrap();
    let _held = server.accept().unwrap();

    let started = Instant::now();
    drop(serving);
    assert!(started.elapsed() < PATIENCE);
    assert!(matches!(client.read(&mut [0u8; 8]), Ok(0)));
    let refused = UnixStream::connect(&from).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::ConnectionRefused);
    assert!(from.exists());
}

/// `unix::serve` supports `prepend`, `prepend_to_client`, `max_bytes`,
/// `max_duration`, `idle`, single-connection `close`, and `Handle::stop`
/// escalating an unbounded `drain(None)`.
#[test]
fn unix_supports_prepend_limits_close_drain_and_handle_stop() {
    use wire::EndReason;

    let folder = folder("controls");
    let sock = folder.join("srv.sock");
    let listener = UnixListener::bind(&sock).unwrap();

    let (ended_tx, ended_rx) = mpsc::channel();
    let (peer_tx, peer_rx) = mpsc::channel();
    let serving = unix::serve(
        listener,
        Config::new().max_connections(16),
        move |connection| {
            let id = connection.number();
            let (dest, peer) = UnixStream::pair().unwrap();
            let _ = peer_tx.send((id, peer));
            let ended_tx = ended_tx.clone();
            match id {
                1 => {
                    connection
                        .prepend(b"PRE:")
                        .prepend_to_client(b"BANNER:")
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(dest);
                }
                2 => {
                    connection
                        .max_bytes(6)
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(dest);
                }
                3 => {
                    connection
                        .idle(Some(Duration::from_millis(80)))
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(dest);
                }
                4 => {
                    connection
                        .max_duration(Duration::from_millis(120))
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(dest);
                }
                _ => {
                    connection
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(dest);
                }
            }
        },
    )
    .unwrap();
    let handle = serving.handle();

    // 1. Symmetric prepend + half-close.
    let mut c1 = UnixStream::connect(&sock).unwrap();
    let (_, mut p1) = peer_rx.recv_timeout(PATIENCE).unwrap();
    c1.write_all(b"body").unwrap();
    c1.shutdown(Shutdown::Write).unwrap();
    let mut from_c1 = String::new();
    p1.read_to_string(&mut from_c1).unwrap();
    assert_eq!(from_c1, "PRE:body");
    p1.write_all(b"reply").unwrap();
    p1.shutdown(Shutdown::Write).unwrap();
    let mut to_c1 = String::new();
    c1.read_to_string(&mut to_c1).unwrap();
    assert_eq!(to_c1, "BANNER:reply");
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (id, e.reason, e.sent, e.received),
        (1, EndReason::Eof, 8, 12)
    );

    // 2. `max_bytes`
    let mut c2 = UnixStream::connect(&sock).unwrap();
    let (_, mut p2) = peer_rx.recv_timeout(PATIENCE).unwrap();
    c2.write_all(b"0123456789").unwrap();
    let mut got2 = Vec::new();
    p2.read_to_end(&mut got2).unwrap();
    assert_eq!(got2, b"012345");
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!((id, e.reason, e.sent), (2, EndReason::MaxBytes, 6));

    // 3. `idle`
    let _c3 = UnixStream::connect(&sock).unwrap();
    let _p3 = peer_rx.recv_timeout(PATIENCE).unwrap();
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!((id, e.reason), (3, EndReason::Idle));

    // 4. `max_duration` while traffic flows
    let mut c4 = UnixStream::connect(&sock).unwrap();
    let (_, mut p4) = peer_rx.recv_timeout(PATIENCE).unwrap();
    let sender = thread::spawn(move || {
        while c4.write_all(b"tick").is_ok() {
            thread::sleep(Duration::from_millis(20));
        }
    });
    let mut sink = Vec::new();
    let _ = p4.read_to_end(&mut sink);
    sender.join().unwrap();
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!((id, e.reason), (4, EndReason::MaxDuration));

    // 5. `close(5)` evicts #5, then `Handle::stop()` escalates `drain(None)` on #6.
    let _c5 = UnixStream::connect(&sock).unwrap();
    let _p5 = peer_rx.recv_timeout(PATIENCE).unwrap();
    let _c6 = UnixStream::connect(&sock).unwrap();
    let _p6 = peer_rx.recv_timeout(PATIENCE).unwrap();
    serving.close(5);
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!((id, e.reason), (5, EndReason::Closed));

    let draining = thread::spawn(move || serving.drain(None));
    thread::sleep(Duration::from_millis(25));
    let started = Instant::now();
    handle.stop();
    let stats = draining.join().unwrap();
    assert!(started.elapsed() < PATIENCE);
    assert_eq!(stats.active, 0);
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!((id, e.reason), (6, EndReason::Stopped));
}
