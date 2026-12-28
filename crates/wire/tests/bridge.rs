//! Standalone `Bridge` tests: wiring already-open streams without a listener,
//! capacity and closed-state rejection (`JoinError`), symmetric prepend,
//! per-pair limits, single-pair `close`, stats, and graceful drain.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::net::UnixStream;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use wire::{Bridge, Config, EndReason, JoinErrorKind, Keepalive};

mod support;

const PATIENCE: Duration = Duration::from_secs(5);

/// Wires a `UnixStream` directly to a `TcpStream` via `Bridge`, with
/// `prepend` + `prepend_to_a`, `Keepalive::new`, `on_end(Ended)`, `JoinError`,
/// `stats`, and `drain`.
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

    let bridge = Bridge::new(Config::new().max_connections(1)).unwrap();

    // Wire a Unix socketpair end directly to an outbound TCP stream.
    let (mut user, inside) = UnixStream::pair().unwrap();
    let upstream = TcpStream::connect(server_addr).unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    let id = bridge
        .pair(inside, upstream)
        .prepend(b"head:")
        .prepend_to_a(b"BANNER:")
        .keepalive(Keepalive::new(
            Duration::from_secs(30),
            Duration::from_secs(10),
            3,
        ))
        .on_end(move |ended| {
            let _ = done_tx.send(ended);
        })
        .join()
        .expect("room for one pair");
    assert_eq!(id, 1);

    // At max_connections = 1, a second pair fails with `JoinErrorKind::Full`
    // without closing either socket.
    let (extra_a, extra_b) = UnixStream::pair().unwrap();
    let err = bridge.join(extra_a, extra_b).expect_err("bridge is full");
    assert_eq!(err.kind(), JoinErrorKind::Full);
    let (mut extra_a, mut extra_b) = err.into_streams();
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
    assert_eq!(reply, "BANNER:HEAD:BODY");

    let ended = done_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(ended.sent, 9);
    assert_eq!(ended.received, 16);
    assert_eq!(ended.reason, EndReason::Eof);

    let stats = draining.join().unwrap();
    assert_eq!(stats.active, 0);
    assert_eq!(stats.accepted, 1);
    assert_eq!(stats.joined, 1);
    assert_eq!(stats.sent, 9);
    assert_eq!(stats.received, 16);
}

/// Per-pair `max_bytes`, `max_duration`, `Bridge::close`, and
/// `JoinErrorKind::Closed` all report exact reasons.
#[test]
fn bridge_enforces_max_bytes_max_duration_and_single_close() {
    let bridge = Bridge::new(Config::new().max_connections(8)).unwrap();

    // `max_bytes` caps cumulative bytes carried with `EndReason::MaxBytes`.
    let (mut a1, a2) = UnixStream::pair().unwrap();
    let (b1, mut b2) = UnixStream::pair().unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    bridge
        .pair(a2, b1)
        .max_bytes(10)
        .on_end(move |ended| {
            let _ = done_tx.send(ended);
        })
        .join()
        .unwrap();
    a1.write_all(b"0123456789abcdefghij").unwrap();
    let mut got = Vec::new();
    b2.read_to_end(&mut got).unwrap();
    assert_eq!(got, b"0123456789");
    let ended = done_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(ended.sent, 10);
    assert_eq!(ended.received, 0);
    assert_eq!(ended.reason, EndReason::MaxBytes);

    // `max_duration` ends a pair with `EndReason::MaxDuration` even while active.
    let (mut c1, c2) = UnixStream::pair().unwrap();
    let (d1, mut d2) = UnixStream::pair().unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    let started = Instant::now();
    bridge
        .pair(c2, d1)
        .max_duration(Duration::from_millis(200))
        .on_end(move |ended| {
            let _ = done_tx.send(ended);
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
    let ended = done_rx.recv_timeout(PATIENCE).unwrap();
    assert!(ended.sent > 0);
    assert_eq!(ended.reason, EndReason::MaxDuration);
    assert!(ended.duration >= Duration::from_millis(180));
    assert!(started.elapsed() < Duration::from_secs(2));
    sender.join().unwrap();

    // `Bridge::close(id)` evicts one active pair without disturbing another.
    let (mut e1, e2) = UnixStream::pair().unwrap();
    let (f1, mut f2) = UnixStream::pair().unwrap();
    let (g1, g2) = UnixStream::pair().unwrap();
    let (h1, mut h2) = UnixStream::pair().unwrap();
    let (done_e_tx, done_e_rx) = mpsc::channel();
    let (done_g_tx, done_g_rx) = mpsc::channel();
    let id_close = bridge
        .pair(e2, f1)
        .on_end(move |ended| {
            let _ = done_e_tx.send(ended);
        })
        .join()
        .unwrap();
    let _id_keep = bridge
        .pair(g2, h1)
        .on_end(move |ended| {
            let _ = done_g_tx.send(ended);
        })
        .join()
        .unwrap();
    bridge.close(id_close);
    let ended_close = done_e_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(ended_close.reason, EndReason::Closed);
    let mut buf = [0u8; 4];
    assert_eq!(f2.read(&mut buf).unwrap(), 0);
    let _ = e1.read(&mut buf);

    // Sibling pair stays completely healthy.
    let mut g1 = g1;
    g1.write_all(b"live").unwrap();
    g1.shutdown(Shutdown::Write).unwrap();
    h2.shutdown(Shutdown::Write).unwrap();
    h2.read_exact(&mut buf).unwrap();
    assert_eq!(&buf, b"live");
    assert_eq!(
        done_g_rx.recv_timeout(PATIENCE).unwrap().reason,
        EndReason::Eof
    );

    // Drain timeout force-closes stragglers with `EndReason::Stopped`.
    let (p1, p2) = UnixStream::pair().unwrap();
    let (q1, q2) = UnixStream::pair().unwrap();
    let (stopped_tx, stopped_rx) = mpsc::channel();
    let _held = bridge
        .pair(p2, q1)
        .on_end(move |ended| {
            let _ = stopped_tx.send(ended);
        })
        .join()
        .unwrap();
    let stats = bridge.drain(Some(Duration::from_millis(80)));
    assert_eq!(stats.active, 0);
    assert_eq!(
        stopped_rx.recv_timeout(PATIENCE).unwrap().reason,
        EndReason::Stopped
    );
    drop((p1, q2));
}

/// `Bridge::close(id)` called immediately after `join()` is never lost even
/// while the bridge loop is busy processing concurrent activity.
#[test]
fn close_immediately_after_join_is_never_lost() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let bridge = Bridge::new(Config::new().max_connections(64)).unwrap();

    // Keep the bridge loop waking continuously on one active pair so `join` +
    // `close` races with it without ever starving `max_connections`.
    let (mut ping_a, bridge_a) = UnixStream::pair().unwrap();
    let (bridge_b, mut ping_b) = UnixStream::pair().unwrap();
    bridge.join(bridge_a, bridge_b).unwrap();
    let stop_churn = Arc::new(AtomicBool::new(false));
    let churn_flag = Arc::clone(&stop_churn);
    let churn = thread::spawn(move || {
        let mut buf = [0u8; 1];
        while !churn_flag.load(Ordering::Relaxed) {
            if ping_a.write_all(b"x").is_err() || ping_b.read_exact(&mut buf).is_err() {
                break;
            }
        }
    });

    for round in 0..300usize {
        let (a_peer, a) = UnixStream::pair().unwrap();
        let (b, b_peer) = UnixStream::pair().unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        let id = bridge
            .pair(a, b)
            .on_end(move |ended| {
                let _ = done_tx.send(ended.reason);
            })
            .join()
            .unwrap();
        bridge.close(id);
        let reason = done_rx
            .recv_timeout(PATIENCE)
            .unwrap_or_else(|_| panic!("bridge.close({id}) lost on round {round}"));
        assert_eq!(reason, EndReason::Closed);
        drop((a_peer, b_peer));
    }

    stop_churn.store(true, Ordering::Relaxed);
    churn.join().unwrap();
    assert_eq!(bridge.drain(Some(PATIENCE)).active, 0);
}

/// `Handle` observes live stats, escalates an unbounded `Bridge::drain(None)`,
/// and causes subsequent `Bridge::join` calls after `Handle::stop` to fail
/// with `JoinErrorKind::Closed`.
#[test]
fn handle_escalates_bridge_drain_and_closes_admission() {
    // 1. Escalate an unbounded drain on a held pair.
    let bridge = Bridge::new(Config::new().max_connections(8)).unwrap();
    let handle = bridge.handle();
    let (a_peer, a) = UnixStream::pair().unwrap();
    let (b, b_peer) = UnixStream::pair().unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    bridge
        .pair(a, b)
        .on_end(move |ended| {
            let _ = done_tx.send(ended.reason);
        })
        .join()
        .unwrap();
    assert_eq!(handle.stats().active, 1);

    let draining = thread::spawn(move || bridge.drain(None));
    thread::sleep(Duration::from_millis(30));
    let started = Instant::now();
    handle.stop();
    let stats = draining.join().unwrap();
    assert!(started.elapsed() < PATIENCE);
    assert_eq!(stats.active, 0);
    assert_eq!(done_rx.recv_timeout(PATIENCE), Ok(EndReason::Stopped));
    drop((a_peer, b_peer));

    // 2. Stopping a live bridge via `Handle` immediately rejects new pairs.
    let bridge2 = Bridge::new(Config::new().max_connections(8)).unwrap();
    let handle2 = bridge2.handle();
    handle2.stop();
    let (c1, c2) = UnixStream::pair().unwrap();
    let err = bridge2
        .join(c1, c2)
        .expect_err("stopped bridge rejects join");
    assert_eq!(err.kind(), JoinErrorKind::Closed);
}

/// Zero limits (`max_connections(0)`, `max_bytes(0)`, `max_duration(0)`,
/// `idle(Some(0))`), oversized symmetric prefixes flushed under backpressure,
/// mid-prefix `max_bytes` truncation, and panicking `on_end` isolation all
/// behave identically on `Bridge`.
#[test]
fn zero_limits_oversized_prepend_and_on_end_panic_isolation() {
    support::silence_expected_panics();
    // 1. `max_connections(0)` refuses pairs with untouched streams and drains cleanly.
    let zero_bridge = Bridge::new(Config::new().max_connections(0)).unwrap();
    let (a, b) = UnixStream::pair().unwrap();
    let err = zero_bridge.join(a, b).expect_err("zero capacity is full");
    assert_eq!(err.kind(), JoinErrorKind::Full);
    let (mut a, mut b) = err.into_streams();
    a.write_all(b"ok").unwrap();
    let mut check = [0u8; 2];
    b.read_exact(&mut check).unwrap();
    assert_eq!(&check, b"ok");
    assert_eq!(zero_bridge.drain(Some(PATIENCE)).accepted, 0);

    // 2. Zero per-pair limits, prefix truncation, panicking `on_end`, oversized prefixes.
    let bridge = Bridge::new(Config::new().max_connections(8)).unwrap();

    for (label, expected_reason) in [
        ("max_bytes", EndReason::MaxBytes),
        ("max_duration", EndReason::MaxDuration),
        ("idle", EndReason::Idle),
    ] {
        let (_a_peer, a) = UnixStream::pair().unwrap();
        let (b, _b_peer) = UnixStream::pair().unwrap();
        let (tx, rx) = mpsc::channel();
        let pair = bridge.pair(a, b).on_end(move |e| {
            let _ = tx.send(e);
        });
        let pair = match label {
            "max_bytes" => pair.max_bytes(0),
            "max_duration" => pair.max_duration(Duration::ZERO),
            _ => pair.idle(Some(Duration::ZERO)),
        };
        pair.join().unwrap();
        let ended = rx.recv_timeout(PATIENCE).unwrap();
        assert_eq!(ended.reason, expected_reason, "{label}");
        assert_eq!((ended.sent, ended.received), (0, 0), "{label}");
    }

    // `max_bytes` truncates inside `prepend_to_a` after `prepend` succeeds.
    let (mut a_peer, a) = UnixStream::pair().unwrap();
    let (b, mut b_peer) = UnixStream::pair().unwrap();
    let (tx, rx) = mpsc::channel();
    bridge
        .pair(a, b)
        .prepend(b"HELLO")
        .prepend_to_a(b"WORLD!")
        .max_bytes(7)
        .on_end(move |e| {
            let _ = tx.send(e);
        })
        .join()
        .unwrap();
    let mut got_b = Vec::new();
    b_peer.read_to_end(&mut got_b).unwrap();
    let mut got_a = Vec::new();
    a_peer.read_to_end(&mut got_a).unwrap();
    assert_eq!(got_b, b"HELLO");
    assert_eq!(got_a, b"WO");
    let ended = rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (ended.sent, ended.received, ended.reason),
        (5, 2, EndReason::MaxBytes)
    );

    // Panicking `on_end` does not kill the bridge loop.
    let (_pa_peer, pa) = UnixStream::pair().unwrap();
    let (pb, mut pb_peer) = UnixStream::pair().unwrap();
    bridge
        .pair(pa, pb)
        .prepend(b"hi")
        .max_bytes(2)
        .on_end(|_| panic!("{}bridge on_end panic", support::EXPECTED_PANIC_PREFIX))
        .join()
        .unwrap();
    let mut buf = Vec::new();
    pb_peer.read_to_end(&mut buf).unwrap();
    assert_eq!(buf, b"hi");

    // Oversized symmetric prefixes (512 KiB each way) flush under backpressure after the panic.
    let (mut a_peer, a) = UnixStream::pair().unwrap();
    let (b, mut b_peer) = UnixStream::pair().unwrap();
    let (tx, rx) = mpsc::channel();
    bridge
        .pair(a, b)
        .prepend(vec![b'A'; 512 * 1024])
        .prepend_to_a(vec![b'B'; 512 * 1024])
        .on_end(move |e| {
            let _ = tx.send(e);
        })
        .join()
        .unwrap();

    let b_task = thread::spawn(move || {
        let mut bw = b_peer.try_clone().unwrap();
        let wt = thread::spawn(move || {
            bw.write_all(b"END-B").unwrap();
            bw.shutdown(Shutdown::Write).unwrap();
        });
        let mut got = Vec::new();
        b_peer.read_to_end(&mut got).unwrap();
        wt.join().unwrap();
        got
    });
    let mut aw = a_peer.try_clone().unwrap();
    let a_wt = thread::spawn(move || {
        aw.write_all(b"END-A").unwrap();
        aw.shutdown(Shutdown::Write).unwrap();
    });
    let mut got_a = Vec::new();
    a_peer.read_to_end(&mut got_a).unwrap();
    a_wt.join().unwrap();
    let got_b = b_task.join().unwrap();

    assert_eq!(got_b.len(), 512 * 1024 + 5);
    assert!(got_b[..512 * 1024].iter().all(|&c| c == b'A'));
    assert_eq!(&got_b[512 * 1024..], b"END-A");

    assert_eq!(got_a.len(), 512 * 1024 + 5);
    assert!(got_a[..512 * 1024].iter().all(|&c| c == b'B'));
    assert_eq!(&got_a[512 * 1024..], b"END-B");

    let ended = rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(ended.reason, EndReason::Eof);
    assert_eq!(ended.sent, (512 * 1024 + 5) as u64);
    assert_eq!(ended.received, (512 * 1024 + 5) as u64);

    assert_eq!(bridge.drain(Some(PATIENCE)).active, 0);
}
