//! Standalone `Bridge` tests: wiring already-open streams without a listener,
//! capacity rejection, prepend, per-pair limits, stats, and graceful drain.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::net::UnixStream;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use wire::Bridge;
use wire::tcp::Keepalive;

const PATIENCE: Duration = Duration::from_secs(5);

/// Wires a `UnixStream` directly to a `TcpStream` (and two outbound TCP
/// streams) via `Bridge`, with `prepend`, `keepalive`, `on_end`, `stats`,
/// and `drain`.
#[test]
fn bridges_already_open_streams_with_prepend_stats_and_drain() {
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let server_addr = server.local_addr().unwrap();
    thread::spawn(move || {
        for stream in server.incoming().flatten() {
            thread::spawn(move || {
                let mut stream = stream;
                let mut got = String::new();
                stream.read_to_string(&mut got).unwrap();
                let _ = stream.write_all(got.to_uppercase().as_bytes());
            });
        }
    });

    let bridge = Bridge::new(1, None).unwrap();

    // Wire a Unix socketpair end directly to an outbound TCP stream.
    let (mut user, inside) = UnixStream::pair().unwrap();
    let upstream = TcpStream::connect(server_addr).unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    let id = bridge
        .pair(inside, upstream)
        .prepend(b"head:")
        .keepalive(Keepalive::from_idle(Duration::from_secs(30)))
        .on_end(move |sent, received| {
            let _ = done_tx.send((sent, received));
        })
        .join()
        .expect("room for one pair");
    assert_eq!(id, 1);

    // At max_connections = 1, a second pair is rejected without closing its sockets.
    let (extra_a, extra_b) = UnixStream::pair().unwrap();
    let rejected = bridge.join(extra_a, extra_b);
    let (mut extra_a, mut extra_b) = rejected.expect_err("bridge is full");
    extra_a.write_all(b"still-open").unwrap();
    let mut check = [0u8; 10];
    extra_b.read_exact(&mut check).unwrap();
    assert_eq!(&check, b"still-open");

    // Start draining while pair #1 is still open; finish pair #1 cleanly.
    let draining = thread::spawn(move || bridge.drain(Some(PATIENCE)));
    user.write_all(b"body").unwrap();
    user.shutdown(Shutdown::Write).unwrap();
    let mut reply = String::new();
    user.read_to_string(&mut reply).unwrap();
    assert_eq!(reply, "HEAD:BODY");

    assert_eq!(done_rx.recv_timeout(PATIENCE), Ok((9, 9)));
    let stats = draining.join().unwrap();
    assert_eq!(stats.active, 0);
    assert_eq!(stats.accepted, 1);
    assert_eq!(stats.joined, 1);
    assert_eq!(stats.sent, 9);
    assert_eq!(stats.received, 9);
}

/// Per-pair `max_bytes` and `max_duration` limits stop transfers cleanly on a
/// `Bridge`.
#[test]
fn bridge_enforces_max_bytes_and_max_duration() {
    let bridge = Bridge::new(8, None).unwrap();

    // `max_bytes` caps cumulative bytes carried.
    let (mut a1, a2) = UnixStream::pair().unwrap();
    let (b1, mut b2) = UnixStream::pair().unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    bridge
        .pair(a2, b1)
        .max_bytes(10)
        .on_end(move |sent, received| {
            let _ = done_tx.send((sent, received));
        })
        .join()
        .unwrap();
    a1.write_all(b"0123456789abcdefghij").unwrap();
    let mut got = Vec::new();
    b2.read_to_end(&mut got).unwrap();
    assert_eq!(got, b"0123456789");
    assert_eq!(done_rx.recv_timeout(PATIENCE), Ok((10, 0)));

    // `max_duration` ends a pair even while traffic is actively flowing.
    let (mut c1, c2) = UnixStream::pair().unwrap();
    let (d1, mut d2) = UnixStream::pair().unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    let started = Instant::now();
    bridge
        .pair(c2, d1)
        .max_duration(Duration::from_millis(200))
        .on_end(move |sent, received| {
            let _ = done_tx.send((sent, received));
        })
        .join()
        .unwrap();
    let sender = thread::spawn(move || {
        while c1.write_all(b"tick").is_ok() {
            thread::sleep(Duration::from_millis(30));
        }
    });
    let mut sink = Vec::new();
    let _ = d2.read_to_end(&mut sink);
    let (sent, _) = done_rx.recv_timeout(PATIENCE).unwrap();
    assert!(sent > 0);
    assert!(started.elapsed() >= Duration::from_millis(180));
    assert!(started.elapsed() < Duration::from_secs(2));
    sender.join().unwrap();
}
