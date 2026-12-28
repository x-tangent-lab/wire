//! Each test serves a real UDP socket on the loopback, and joins its
//! senders to servers that are on the loopback too.

use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::net::{IpAddr, Ipv6Addr, SocketAddr, UdpSocket};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use wire::udp::{self, Connection};
use wire::{Config, EndReason, Event, Serving};

mod support;

/// Longer than anything here takes, so that a failure is not a hang.
const PATIENCE: Duration = Duration::from_secs(5);

/// A quiet time that no test reaches by accident.
const NEVER_QUIET: Duration = Duration::from_secs(60);

/// What the completion callback of a connection tells once it has ended:
/// its number, and the bytes it carried each way.
type Ended = (u64, (u64, u64));

/// Serves a free port of this address, and joins every sender to `to`
/// through a socket of its own. Returns the address that is served, and
/// what tells the end of each connection.
fn serve(
    address: &str,
    max_connections: usize,
    idle: Duration,
    to: SocketAddr,
) -> (SocketAddr, Receiver<Ended>, Serving) {
    let (teller, ended) = mpsc::channel();
    let each = move |connection: Connection| {
        let number = connection.number();
        let teller = teller.clone();
        connection
            .on_end(move |ended| {
                let _ = teller.send((number, (ended.sent, ended.received)));
            })
            .join(toward(to));
    };
    let socket = UdpSocket::bind((address, 0)).unwrap();
    let address = socket.local_addr().unwrap();
    let serving = udp::serve(
        socket,
        Config::new().max_connections(max_connections).idle(idle),
        each,
    )
    .unwrap();
    (address, ended, serving)
}

/// A socket of the loopback that is connected to this address.
fn toward(address: SocketAddr) -> UdpSocket {
    let bind_addr = match address {
        SocketAddr::V4(_) => "127.0.0.1:0",
        SocketAddr::V6(_) => "[::1]:0",
    };
    let socket = UdpSocket::bind(bind_addr).unwrap();
    socket.connect(address).unwrap();
    socket.set_read_timeout(Some(PATIENCE)).unwrap();
    socket
}

/// A server on this address of the loopback, which sends each datagram back
/// in upper case to whoever sent it. It notes who that was.
struct Shout {
    address: SocketAddr,
    heard: Arc<Mutex<Heard>>,
}

/// The datagrams that a server heard, each with who sent it.
type Heard = Vec<(SocketAddr, Vec<u8>)>;

impl Shout {
    fn at(address: &str) -> Shout {
        Self::from_socket(UdpSocket::bind(address).unwrap())
    }

    fn from_socket(socket: UdpSocket) -> Shout {
        let address = socket.local_addr().unwrap();
        let heard = Arc::new(Mutex::new(Vec::new()));
        let noted = Arc::clone(&heard);
        thread::spawn(move || {
            let mut buffer = vec![0u8; 65536];
            while let Ok((length, from)) = socket.recv_from(&mut buffer) {
                noted
                    .lock()
                    .unwrap()
                    .push((from, buffer[..length].to_vec()));
                let _ = socket.send_to(&buffer[..length].to_ascii_uppercase(), from);
            }
        });
        Shout { address, heard }
    }

    /// The addresses that it heard from: one for each connection.
    fn sources(&self) -> BTreeSet<SocketAddr> {
        let heard = self.heard.lock().unwrap();
        heard.iter().map(|(from, _)| *from).collect()
    }

    /// What it heard, in the order it came.
    fn heard(&self) -> Vec<Vec<u8>> {
        let heard = self.heard.lock().unwrap();
        heard.iter().map(|(_, datagram)| datagram.clone()).collect()
    }
}

/// Sends one datagram on a connected socket and returns the answer.
fn ask(socket: &UdpSocket, datagram: &[u8]) -> Vec<u8> {
    socket.send(datagram).unwrap();
    let mut answer = vec![0u8; 65536];
    let length = socket.recv(&mut answer).expect("an answer");
    answer.truncate(length);
    answer
}

/// Every sender is a connection of its own, with a socket of its own toward
/// the destination, and gets its answers whole, whatever their length. The
/// socket listens on every address of the machine, and an answer comes from
/// the address that its sender wrote to: a sender that is connected to that
/// address takes no other.
#[test]
fn each_sender_gets_its_own_answers_from_the_address_it_wrote_to() {
    let shout = Shout::at("127.0.0.1:0");
    let quiet = Duration::from_millis(500);
    let (served, ended, _serving) = serve("0.0.0.0", 64, quiet, shout.address);
    // Another address of this machine than the one an answer would leave
    // from by itself (`127.0.0.2` on Linux, `127.0.0.1` on macOS).
    let written_to = SocketAddr::from((support::ALT_LOOPBACK, served.port()));

    let mut carried = 0;
    let senders: Vec<UdpSocket> = (0..20).map(|_| toward(written_to)).collect();
    let repeats = if cfg!(target_os = "linux") { 6000 } else { 900 };
    for (number, sender) in senders.iter().enumerate() {
        let long = format!("line {number} ").repeat(repeats);
        for datagram in [format!("ping {number}"), String::new(), long] {
            assert_eq!(
                ask(sender, datagram.as_bytes()),
                datagram.to_uppercase().as_bytes(),
                "sender {number}"
            );
            carried += datagram.len() as u64;
        }
    }
    assert_eq!(shout.sources().len(), 20);

    // Each connection ends once it is quiet, and says what it carried.
    let mut numbers = BTreeSet::new();
    let mut total = 0;
    for _ in 0..20 {
        let (number, (sent, received)) = ended.recv_timeout(PATIENCE).unwrap();
        assert_eq!(sent, received, "connection {number}");
        numbers.insert(number);
        total += sent;
    }
    assert_eq!(numbers, (1..=20).collect());
    assert_eq!(total, carried);
}

/// On IPv6 (`[::]`), answers leave from the local address the sender wrote
/// to, and the decision function can inspect `to()` and `first()` to accept
/// or reject a sender.
#[test]
fn ipv6_socket_exposes_local_address_and_first_datagram_for_routing() {
    let shout = Shout::at("[::1]:0");
    let socket = UdpSocket::bind("[::]:0").unwrap();
    let port = socket.local_addr().unwrap().port();
    let (seen_tx, seen_rx) = mpsc::channel();
    let to = shout.address;
    let _serving = udp::serve(
        socket,
        Config::new().max_connections(64).idle(NEVER_QUIET),
        move |connection| {
            let _ = seen_tx.send((connection.to(), connection.first().to_vec()));
            if connection.first().starts_with(b"allow:") {
                connection.join(toward(to));
            }
        },
    )
    .unwrap();

    let target = SocketAddr::from((Ipv6Addr::LOCALHOST, port));

    // Rejected sender: gets no answer, and its metadata was still exposed.
    let rejected = toward(target);
    rejected.send(b"deny:hi").unwrap();
    assert_eq!(
        seen_rx.recv_timeout(PATIENCE),
        Ok((Some(IpAddr::V6(Ipv6Addr::LOCALHOST)), b"deny:hi".to_vec()))
    );
    rejected
        .set_read_timeout(Some(Duration::from_millis(150)))
        .unwrap();
    assert!(rejected.recv(&mut [0u8; 16]).is_err());

    // Accepted sender: routed and answered from [::1].
    let allowed = toward(target);
    assert_eq!(ask(&allowed, b"allow:ping"), b"ALLOW:PING");
    assert_eq!(
        seen_rx.recv_timeout(PATIENCE),
        Ok((
            Some(IpAddr::V6(Ipv6Addr::LOCALHOST)),
            b"allow:ping".to_vec()
        ))
    );
}

/// A connection lasts for as long as its sender writes, however long that
/// is, and ends once neither side has sent anything for the quiet time. The
/// sender's next datagram then starts another.
#[test]
fn a_connection_lasts_while_it_carries_and_ends_once_it_is_quiet() {
    let shout = Shout::at("127.0.0.1:0");
    let quiet = Duration::from_millis(400);
    let (served, ended, _serving) = serve("127.0.0.1", 64, quiet, shout.address);
    let sender = toward(served);

    // Longer than the quiet time, with less than it between two datagrams.
    for _ in 0..8 {
        assert_eq!(ask(&sender, b"more"), b"MORE");
        thread::sleep(Duration::from_millis(150));
    }
    assert_eq!(shout.sources().len(), 1);
    assert!(ended.try_recv().is_err());

    let started = Instant::now();
    assert_eq!(ended.recv_timeout(PATIENCE), Ok((1, (32, 32))));
    assert!(started.elapsed() < quiet + Duration::from_millis(300));

    assert_eq!(ask(&sender, b"again"), b"AGAIN");
    assert_eq!(shout.sources().len(), 2);
    assert_eq!(ended.recv_timeout(PATIENCE), Ok((2, (5, 5))));
}

/// No more connections are served at the same time than allowed. The
/// datagrams of a sender that finds no room are lost.
#[test]
fn serves_no_more_connections_at_once_than_it_may() {
    let shout = Shout::at("127.0.0.1:0");
    let (served, _ended, _serving) = serve("127.0.0.1", 3, NEVER_QUIET, shout.address);
    let senders: Vec<UdpSocket> = (0..6).map(|_| toward(served)).collect();
    for sender in &senders[..3] {
        assert_eq!(ask(sender, b"room"), b"ROOM");
    }
    for sender in &senders[3..] {
        sender.send(b"none").unwrap();
        sender
            .set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        assert!(sender.recv(&mut [0u8; 8]).is_err());
    }
    // The ones that have a connection go on.
    assert_eq!(ask(&senders[0], b"still"), b"STILL");
    assert_eq!(shout.sources().len(), 3);
}

/// What a sender writes before and across `join` goes on in exact arrival
/// order, with later datagrams never overtaking buffered ones.
#[test]
fn what_a_sender_writes_before_it_is_joined_is_kept_in_order() {
    let shout = Shout::at("127.0.0.1:0");
    let to = shout.address;
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let served = socket.local_addr().unwrap();
    let _serving = udp::serve(
        socket,
        Config::new().max_connections(64).idle(NEVER_QUIET),
        move |connection| {
            thread::sleep(Duration::from_millis(60));
            connection.join(toward(to));
        },
    )
    .unwrap();

    let sender = toward(served);
    let words: Vec<Vec<u8>> = (0..40)
        .map(|i| format!("msg-{i:02}").into_bytes())
        .collect();
    for (i, word) in words.iter().enumerate() {
        sender.send(word).unwrap();
        if i == 20 {
            // Overlap sends right across the 60 ms join boundary.
            thread::sleep(Duration::from_millis(60));
        }
    }
    let mut answer = [0u8; 32];
    for word in &words {
        let length = sender.recv(&mut answer).unwrap();
        assert_eq!(&answer[..length], word.to_ascii_uppercase());
    }
    assert_eq!(shout.heard(), words);
}

/// A quiet time of zero flushes kept datagrams and ends immediately.
#[test]
fn zero_quiet_time_flushes_kept_datagrams_and_ends() {
    let shout = Shout::at("127.0.0.1:0");
    let (served, ended, _serving) = serve("127.0.0.1", 64, Duration::ZERO, shout.address);
    let sender = toward(served);
    sender.send(b"once").unwrap();
    assert_eq!(ended.recv_timeout(PATIENCE), Ok((1, (4, 0))));
    // Destination received the kept datagram even though the session ended at once.
    let deadline = Instant::now() + PATIENCE;
    while shout.heard().is_empty() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(shout.heard(), vec![b"once".to_vec()]);
}

/// When nobody listens at the destination, the network says so. That ends
/// no connection: once somebody listens there, the same connection reaches
/// it.
#[test]
fn an_error_of_the_network_does_not_end_a_connection() {
    for attempt in 0..5 {
        // Bind on a loopback address no other test uses on Linux so ephemeral
        // `127.0.0.1:0` allocations cannot steal the port while it is closed.
        let nobody_addr = if cfg!(target_os = "linux") {
            "127.0.0.3:0"
        } else {
            "127.0.0.1:0"
        };
        let nobody = UdpSocket::bind(nobody_addr).unwrap();
        let to = nobody.local_addr().unwrap();
        drop(nobody);
        let (served, ended, serving) = serve("127.0.0.1", 64, NEVER_QUIET, to);

        let sender = toward(served);
        for _ in 0..3 {
            sender.send(b"lost").unwrap();
            thread::sleep(Duration::from_millis(50));
        }
        let socket = match UdpSocket::bind(to) {
            Ok(socket) => socket,
            Err(err) if err.kind() == ErrorKind::AddrInUse && attempt < 4 => continue,
            Err(err) => panic!("failed to rebind {to}: {err}"),
        };
        let shout = Shout::from_socket(socket);
        assert_eq!(ask(&sender, b"heard"), b"HEARD");
        assert_eq!(shout.sources().len(), 1);

        // One connection carried it all: the three that were lost count as sent.
        drop(serving);
        assert_eq!(ended.try_recv(), Ok((1, (17, 5))));
        assert!(ended.try_recv().is_err());
        return;
    }
}

/// Dropping it ends every connection and closes the socket, and returns
/// once every function and completion callback has returned.
#[test]
fn dropping_it_ends_every_connection_and_closes_the_socket() {
    let shout = Shout::at("127.0.0.1:0");
    let (served, ended, serving) = serve("127.0.0.1", 64, NEVER_QUIET, shout.address);
    let senders: Vec<UdpSocket> = (0..5).map(|_| toward(served)).collect();
    for sender in &senders {
        assert_eq!(ask(sender, b"ping"), b"PING");
    }

    let started = Instant::now();
    drop(serving);
    assert!(started.elapsed() < PATIENCE);
    let numbers: BTreeSet<u64> = ended.try_iter().map(|(number, _)| number).collect();
    assert_eq!(numbers, (1..=5).collect());
    // The address is free: another socket takes it.
    UdpSocket::bind(served).unwrap();
}

/// Per-connection `idle`, `max_duration`, `max_bytes`, `stats`, `drain`,
/// `bind_reuseport`, and `connect_from` all work on UDP.
#[test]
fn per_connection_limits_stats_drain_and_reuseport() {
    let shout = Shout::at("127.0.0.1:0");
    let to = shout.address;
    let socket = udp::bind_reuseport(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
    let served = socket.local_addr().unwrap();
    // Verify a second `SO_REUSEPORT` socket can bind the exact same UDP port.
    let second = udp::bind_reuseport(served).unwrap();
    drop(second);

    let (ended_tx, ended_rx) = mpsc::channel();
    let serving = udp::serve(
        socket,
        Config::new().max_connections(64).idle(NEVER_QUIET),
        move |connection| {
            let dest = udp::connect_from(IpAddr::V4(support::ALT_LOOPBACK.into()), to).unwrap();
            let ended_tx = ended_tx.clone();
            match connection.first() {
                b"cap" => connection
                    .max_bytes(6)
                    .on_end(move |ended| {
                        let _ = ended_tx.send(("cap", ended));
                    })
                    .join(dest),
                b"short" => connection
                    .idle(Duration::from_millis(150))
                    .on_end(move |ended| {
                        let _ = ended_tx.send(("short", ended));
                    })
                    .join(dest),
                b"hard" => connection
                    .max_duration(Duration::from_millis(200))
                    .on_end(move |ended| {
                        let _ = ended_tx.send(("hard", ended));
                    })
                    .join(dest),
                _ => connection
                    .idle(Duration::from_millis(250))
                    .on_end(move |ended| {
                        let _ = ended_tx.send(("drain", ended));
                    })
                    .join(dest),
            }
        },
    )
    .unwrap();

    // 1. `max_bytes = 6`: "cap" (3 sent) + "CAP" (3 received) = 6 -> ends immediately.
    let s1 = toward(served);
    assert_eq!(ask(&s1, b"cap"), b"CAP");
    let (tag, ended) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (tag, ended.sent, ended.received, ended.reason),
        ("cap", 3, 3, EndReason::MaxBytes)
    );
    assert!(
        shout
            .sources()
            .iter()
            .any(|addr| addr.ip() == IpAddr::V4(support::ALT_LOOPBACK.into()))
    );

    // 2. Per-connection `idle` override (150ms vs 60s server default).
    let s2 = toward(served);
    assert_eq!(ask(&s2, b"short"), b"SHORT");
    let (tag, ended) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (tag, ended.sent, ended.received, ended.reason),
        ("short", 5, 5, EndReason::Idle)
    );

    // 3. Per-connection `max_duration` ends even while datagrams keep flowing.
    let s3 = toward(served);
    assert_eq!(ask(&s3, b"hard"), b"HARD");
    let started = Instant::now();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop);
    let keep_sending = thread::spawn(move || {
        while !stop_flag.load(std::sync::atomic::Ordering::Relaxed) {
            let _ = s3.send(b"more");
            thread::sleep(Duration::from_millis(40));
        }
    });
    let (tag, ended) = ended_rx.recv_timeout(PATIENCE).unwrap();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    keep_sending.join().unwrap();
    assert_eq!(tag, "hard");
    assert_eq!(ended.reason, EndReason::MaxDuration);
    assert!(ended.sent >= 4);
    assert!(started.elapsed() < Duration::from_secs(2));
    // Wait out any trailing datagram sent just as `hard` closed, if any.
    while ended_rx.try_recv().is_ok() {}

    // 4. `drain(None)` refuses new senders while letting an existing session finish.
    let s4 = toward(served);
    assert_eq!(ask(&s4, b"keep"), b"KEEP");
    let draining = thread::spawn(move || serving.drain(None));
    thread::sleep(Duration::from_millis(40));
    let newcomer = toward(served);
    newcomer
        .set_read_timeout(Some(Duration::from_millis(80)))
        .unwrap();
    newcomer.send(b"new").unwrap();
    assert!(newcomer.recv(&mut [0u8; 16]).is_err());

    let stats = draining.join().unwrap();
    let mut saw_drain = false;
    while let Ok((tag, ended)) = ended_rx.try_recv() {
        if tag == "drain"
            && ended.sent == 4
            && ended.received == 4
            && ended.reason == EndReason::Idle
        {
            saw_drain = true;
        }
    }
    assert!(saw_drain, "existing UDP session should finish during drain");
    assert_eq!(stats.active, 0);
    assert!(stats.accepted >= 4);
    assert!(stats.joined >= 4);
    assert!(stats.sent >= 16);
}

/// Reply batching (`recvmmsg` + `sendmmsg`) delivers bursts larger than one
/// batch in order with `IP_PKTINFO` preserved, handles 0-byte replies, and
/// stops cleanly mid-batch when a session reaches `max_bytes`.
#[test]
fn batched_replies_preserve_order_local_address_and_byte_caps() {
    let backend = UdpSocket::bind("127.0.0.1:0").unwrap();
    let to = backend.local_addr().unwrap();
    thread::spawn(move || {
        let mut buf = [0u8; 64];
        while let Ok((n, from)) = backend.recv_from(&mut buf) {
            match &buf[..n] {
                b"burst" => {
                    // 35 replies (more than 2 x BATCH=16) including a 0-byte datagram.
                    for i in 0u8..35 {
                        if i == 17 {
                            let _ = backend.send_to(b"", from);
                        } else {
                            let msg = format!("rep-{i:02}");
                            let _ = backend.send_to(msg.as_bytes(), from);
                        }
                    }
                }
                b"limit" => {
                    // 10 replies of 10 bytes each = 100 bytes; caller caps at 35 total
                    // (5 sent + 30 received = 3 replies).
                    for i in 0u8..10 {
                        let msg = format!("chunk-{i:02}!!");
                        let _ = backend.send_to(msg.as_bytes(), from);
                    }
                }
                _ => {}
            }
        }
    });

    let socket = UdpSocket::bind("0.0.0.0:0").unwrap();
    let port = socket.local_addr().unwrap().port();
    let (ended_tx, ended_rx) = mpsc::channel();
    let serving = udp::serve(
        socket,
        Config::new().max_connections(64).idle(NEVER_QUIET),
        move |connection| {
            let dest = toward(to);
            let ended_tx = ended_tx.clone();
            if connection.first() == b"limit" {
                connection
                    .max_bytes(35)
                    .on_end(move |ended| {
                        let _ = ended_tx.send(("limit", ended.sent, ended.received));
                    })
                    .join(dest);
            } else {
                connection
                    .on_end(move |ended| {
                        let _ = ended_tx.send(("burst", ended.sent, ended.received));
                    })
                    .join(dest);
            }
        },
    )
    .unwrap();

    // Target secondary loopback on Linux so connected clients reject replies lacking IP_PKTINFO.
    let target = SocketAddr::from((support::ALT_LOOPBACK, port));

    // 1. 35-reply burst crossing multiple sendmmsg flushes + 0-byte datagram.
    let s1 = toward(target);
    s1.send(b"burst").unwrap();
    let mut got = Vec::with_capacity(35);
    let mut buf = [0u8; 64];
    for _ in 0..35 {
        let n = s1.recv(&mut buf).unwrap();
        got.push(buf[..n].to_vec());
    }
    let expected: Vec<Vec<u8>> = (0u8..35)
        .map(|i| {
            if i == 17 {
                Vec::new()
            } else {
                format!("rep-{i:02}").into_bytes()
            }
        })
        .collect();
    assert_eq!(got, expected);

    // 2. Mid-batch max_bytes truncation: 5 sent + 3 x 10 received = 35 bytes.
    let s2 = toward(target);
    s2.send(b"limit").unwrap();
    for i in 0u8..3 {
        let n = s2.recv(&mut buf).unwrap();
        assert_eq!(&buf[..n], format!("chunk-{i:02}!!").as_bytes());
    }
    assert_eq!(ended_rx.recv_timeout(PATIENCE), Ok(("limit", 5, 30)));
    s2.set_read_timeout(Some(Duration::from_millis(120)))
        .unwrap();
    assert!(s2.recv(&mut buf).is_err());

    drop(serving);
    let expected_burst_bytes: u64 = expected.iter().map(|v| v.len() as u64).sum();
    assert_eq!(
        ended_rx.recv_timeout(PATIENCE),
        Ok(("burst", 5, expected_burst_bytes))
    );
}

/// `Config::on_event` reports `Event::Full` when UDP is at capacity, and
/// `Serving::close` evicts a single UDP session with `EndReason::Closed`.
#[test]
fn udp_close_and_full_event_hook() {
    let shout = Shout::at("127.0.0.1:0");
    let to = shout.address;
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let served = socket.local_addr().unwrap();

    let (full_tx, full_rx) = mpsc::channel();
    let (ended_tx, ended_rx) = mpsc::channel();
    let config = Config::new()
        .max_connections(1)
        .idle(NEVER_QUIET)
        .on_event(move |event| {
            if matches!(event, Event::Full) {
                let _ = full_tx.send(());
            }
        });
    let serving = udp::serve(socket, config, move |connection| {
        let id = connection.number();
        let ended_tx = ended_tx.clone();
        connection
            .on_end(move |ended| {
                let _ = ended_tx.send((id, ended));
            })
            .join(toward(to));
    })
    .unwrap();

    let s1 = toward(served);
    assert_eq!(ask(&s1, b"one"), b"ONE");

    // Second sender hits max_connections = 1 -> emits `Event::Full`.
    let s2 = toward(served);
    s2.send(b"two").unwrap();
    full_rx.recv_timeout(PATIENCE).unwrap();

    // Explicitly close session #1 -> frees the slot with `EndReason::Closed`.
    serving.close(1);
    let (closed_id, ended) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(closed_id, 1);
    assert_eq!(ended.reason, EndReason::Closed);
    assert_eq!((ended.sent, ended.received), (3, 3));

    // Now sender #2 gets the freed slot cleanly.
    assert_eq!(ask(&s2, b"two"), b"TWO");
    drop(serving);
    let (id2, ended2) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(id2, 2);
    assert_eq!(ended2.reason, EndReason::Stopped);
}

/// When a datagram exceeds `max_bytes`, the session ends immediately inside
/// the `recvmmsg` batch so a smaller trailing datagram from the same sender
/// cannot slip into the ended session.
#[test]
fn max_bytes_ends_session_immediately_mid_batch() {
    let backend = UdpSocket::bind("127.0.0.1:0").unwrap();
    let to = backend.local_addr().unwrap();
    backend.set_read_timeout(Some(PATIENCE)).unwrap();

    let (ended_tx, ended_rx) = mpsc::channel();
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let served = socket.local_addr().unwrap();
    let serving = udp::serve(
        socket,
        Config::new().max_connections(16).idle(NEVER_QUIET),
        move |connection| {
            let id = connection.number();
            let ended_tx = ended_tx.clone();
            connection
                .max_bytes(5)
                .on_end(move |ended| {
                    let _ = ended_tx.send((id, ended));
                })
                .join(toward(to));
        },
    )
    .unwrap();

    let sender = toward(served);
    // Establish session #1 with 2 bytes (3 bytes of budget remaining).
    sender.send(b"aa").unwrap();
    let mut buf = [0u8; 32];
    let (n, first_src) = backend.recv_from(&mut buf).unwrap();
    assert_eq!(&buf[..n], b"aa");

    // Send a 6-byte datagram (exceeds cap of 5) immediately followed by a
    // 1-byte datagram that would still fit under 5 if session #1 stayed open.
    sender.send(b"123456").unwrap();
    sender.send(b"z").unwrap();

    let (ended_id, ended) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(ended_id, 1);
    assert_eq!(ended.reason, EndReason::MaxBytes);
    assert_eq!((ended.sent, ended.received), (2, 0));

    let (n, second_src) = backend.recv_from(&mut buf).unwrap();
    assert_eq!(&buf[..n], b"z");
    assert_ne!(
        second_src, first_src,
        "trailing datagram must start a new session, not ride the capped one"
    );

    drop(serving);
}

/// `Handle::stop` escalates an unbounded UDP `Serving::drain(None)` immediately
/// and invokes `on_end` with `EndReason::Stopped`.
#[test]
fn handle_escalates_udp_drain_immediately() {
    let shout = Shout::at("127.0.0.1:0");
    let to = shout.address;
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let served = socket.local_addr().unwrap();
    let (ended_tx, ended_rx) = mpsc::channel();
    let serving = udp::serve(
        socket,
        Config::new().max_connections(16).idle(NEVER_QUIET),
        move |connection| {
            let ended_tx = ended_tx.clone();
            connection
                .on_end(move |ended| {
                    let _ = ended_tx.send(ended.reason);
                })
                .join(toward(to));
        },
    )
    .unwrap();

    let handle = serving.handle();
    let sender = toward(served);
    assert_eq!(ask(&sender, b"ping"), b"PING");
    assert_eq!(handle.stats().active, 1);

    let draining = thread::spawn(move || serving.drain(None));
    thread::sleep(Duration::from_millis(30));

    let started = Instant::now();
    handle.stop();
    let stats = draining.join().unwrap();
    assert!(started.elapsed() < PATIENCE);
    assert_eq!(stats.active, 0);
    assert_eq!(ended_rx.recv_timeout(PATIENCE), Ok(EndReason::Stopped));
}

/// Pre-join datagrams beyond `KEPT` (64) are cleanly dropped while preserving
/// exact arrival order of the first 64; `max_bytes` and zero limits enforce
/// exact boundaries during pre-join flush; panicking `on_end` does not kill
/// the UDP `epoll` loop.
#[test]
fn pre_join_kept_cap_flush_max_bytes_zero_limits_and_on_end_panic() {
    use std::sync::{Arc, Barrier};

    support::silence_expected_panics();

    // 1. Over-limit pre-join burst (> 64 datagrams): first 64 arrive in exact order.
    let backend = UdpSocket::bind("127.0.0.1:0").unwrap();
    backend.set_read_timeout(Some(PATIENCE)).unwrap();
    let to = backend.local_addr().unwrap();

    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let served = socket.local_addr().unwrap();
    let (gate_tx, gate_rx) = mpsc::channel::<()>();
    let gate_rx = Arc::new(std::sync::Mutex::new(gate_rx));
    let (started_tx, started_rx) = mpsc::channel();
    let serving = udp::serve(
        socket,
        Config::new().max_connections(16).idle(NEVER_QUIET),
        move |connection| {
            let _ = started_tx.send(connection.number());
            let _ = gate_rx.lock().unwrap().recv_timeout(PATIENCE);
            connection.join(toward(to));
        },
    )
    .unwrap();

    let sender = toward(served);
    sender.send(b"00").unwrap();
    assert_eq!(started_rx.recv_timeout(PATIENCE), Ok(1));
    // Send 79 more (80 total) while decision function holds the session pending.
    for i in 1..80u8 {
        sender.send(format!("{i:02}").as_bytes()).unwrap();
    }
    // Give the epoll loop time to drain the socket into the pending buffer.
    thread::sleep(Duration::from_millis(60));
    gate_tx.send(()).unwrap();

    let mut received = Vec::new();
    let mut buf = [0u8; 16];
    for _ in 0..64 {
        let (n, _) = backend.recv_from(&mut buf).unwrap();
        received.push(String::from_utf8(buf[..n].to_vec()).unwrap());
    }
    let expected: Vec<String> = (0..64u8).map(|i| format!("{i:02}")).collect();
    assert_eq!(received, expected);
    // No 65th pre-join datagram should be sitting on backend.
    backend
        .set_read_timeout(Some(Duration::from_millis(80)))
        .unwrap();
    assert!(backend.recv_from(&mut buf).is_err());

    // Live datagram after join still flows normally.
    backend.set_read_timeout(Some(PATIENCE)).unwrap();
    sender.send(b"live").unwrap();
    let (n, _) = backend.recv_from(&mut buf).unwrap();
    assert_eq!(&buf[..n], b"live");
    drop(serving);

    // 2. `max_bytes` hit mid-flush of pre-join buffered datagrams, plus
    //    `max_bytes(0)`, `max_duration(0)`, and panicking `on_end` isolation.
    let backend = UdpSocket::bind("127.0.0.1:0").unwrap();
    backend.set_read_timeout(Some(PATIENCE)).unwrap();
    let to = backend.local_addr().unwrap();
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let served = socket.local_addr().unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let b_bg = Arc::clone(&barrier);
    let (ended_tx, ended_rx) = mpsc::channel();
    let serving = udp::serve(
        socket,
        Config::new().max_connections(16).idle(NEVER_QUIET),
        move |connection| {
            let id = connection.number();
            let ended_tx = ended_tx.clone();
            match id {
                1 => {
                    b_bg.wait();
                    connection
                        .max_bytes(10)
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(toward(to));
                }
                2 => {
                    connection
                        .max_bytes(0)
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(toward(to));
                }
                3 => {
                    connection
                        .max_duration(Duration::ZERO)
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(toward(to));
                }
                4 => {
                    connection
                        .max_bytes(2)
                        .on_end(|_| panic!("{}udp on_end panic", support::EXPECTED_PANIC_PREFIX))
                        .join(toward(to));
                }
                _ => {
                    connection
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(toward(to));
                }
            }
        },
    )
    .unwrap();

    // Session 1: 4 buffered datagrams of 4 bytes each with `max_bytes(10)` -> 2 sent (8B), 3rd drops.
    let s1 = toward(served);
    for msg in [b"aaaa", b"bbbb", b"cccc", b"dddd"] {
        s1.send(msg).unwrap();
    }
    thread::sleep(Duration::from_millis(40));
    barrier.wait();
    let mut got = Vec::new();
    for _ in 0..2 {
        let (n, _) = backend.recv_from(&mut buf).unwrap();
        got.push(buf[..n].to_vec());
    }
    assert_eq!(got, vec![b"aaaa".to_vec(), b"bbbb".to_vec()]);
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (id, e.reason, e.sent, e.received),
        (1, EndReason::MaxBytes, 8, 0)
    );

    // Session 2: max_bytes(0)
    let s2 = toward(served);
    s2.send(b"zero").unwrap();
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (id, e.reason, e.sent, e.received),
        (2, EndReason::MaxBytes, 0, 0)
    );

    // Session 3: max_duration(0)
    let s3 = toward(served);
    s3.send(b"zero").unwrap();
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (id, e.reason, e.sent, e.received),
        (3, EndReason::MaxDuration, 0, 0)
    );

    // Session 4: panicking `on_end`
    let s4 = toward(served);
    s4.send(b"ok").unwrap();
    let (n, _) = backend.recv_from(&mut buf).unwrap();
    assert_eq!(&buf[..n], b"ok");

    // Session 5: loop still works cleanly after `on_end` panic.
    let s5 = toward(served);
    s5.send(b"after").unwrap();
    let (n, _) = backend.recv_from(&mut buf).unwrap();
    assert_eq!(&buf[..n], b"after");

    let stats = serving.drain(Some(Duration::from_millis(50)));
    assert_eq!(stats.active, 0);
}

/// Pre-join `Serving::close(id)` (both joined and unjoined paths), draining
/// rejecting unknown senders while existing sessions finish, `max_connections(0)`,
/// and `udp::connect_from` source binding / family validation.
#[test]
fn pre_join_close_drain_admission_zero_cap_and_connect_from() {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    use std::sync::{Arc, Mutex};

    // 1. `max_connections(0)` drains cleanly.
    let zero_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    let zero_serving = udp::serve(zero_sock, Config::new().max_connections(0), |_| {}).unwrap();
    assert_eq!(zero_serving.drain(Some(PATIENCE)).accepted, 0);

    // 2. Pre-join close followed by `join()` fires `EndReason::Closed`;
    //    pre-join close followed by drop fires nothing and leaks no slot.
    let shout = Shout::at("127.0.0.1:0");
    let to = shout.address;
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let served = socket.local_addr().unwrap();

    let (ready_tx, ready_rx) = mpsc::channel();
    let (go1_tx, go1_rx) = mpsc::channel::<()>();
    let (go2_tx, go2_rx) = mpsc::channel::<()>();
    let go1_rx = Arc::new(Mutex::new(go1_rx));
    let go2_rx = Arc::new(Mutex::new(go2_rx));
    let (ended_tx, ended_rx) = mpsc::channel();

    let serving = udp::serve(
        socket,
        Config::new()
            .max_connections(8)
            .idle(Duration::from_millis(300)),
        move |connection| {
            let id = connection.number();
            let _ = ready_tx.send(id);
            let ended_tx = ended_tx.clone();
            match id {
                1 => {
                    let _ = go1_rx.lock().unwrap().recv_timeout(PATIENCE);
                    connection
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(toward(to));
                }
                2 => {
                    let _ = go2_rx.lock().unwrap().recv_timeout(PATIENCE);
                    // Drop without joining after pre-join close.
                    let _ = connection.on_end(move |e| {
                        let _ = ended_tx.send((id, e));
                    });
                }
                _ => {
                    connection
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(toward(to));
                }
            }
        },
    )
    .unwrap();

    let s1 = toward(served);
    s1.send(b"one").unwrap();
    assert_eq!(ready_rx.recv_timeout(PATIENCE), Ok(1));
    serving.close(1);
    thread::sleep(Duration::from_millis(20));
    go1_tx.send(()).unwrap();
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!((id, e.reason, e.sent), (1, EndReason::Closed, 0));

    let s2 = toward(served);
    s2.send(b"two").unwrap();
    assert_eq!(ready_rx.recv_timeout(PATIENCE), Ok(2));
    serving.close(2);
    thread::sleep(Duration::from_millis(20));
    go2_tx.send(()).unwrap();
    thread::sleep(Duration::from_millis(30));
    assert!(ended_rx.try_recv().is_err());

    // 3. While draining, existing open session #3 continues carrying traffic and
    //    finishes on idle, while an unknown sender is ignored.
    let s3 = toward(served);
    assert_eq!(ask(&s3, b"open"), b"OPEN");
    let draining = thread::spawn(move || serving.drain(Some(PATIENCE)));
    thread::sleep(Duration::from_millis(20));

    let newcomer = toward(served);
    newcomer
        .set_read_timeout(Some(Duration::from_millis(80)))
        .unwrap();
    newcomer.send(b"late").unwrap();
    assert!(newcomer.recv(&mut [0u8; 16]).is_err());

    // Existing session #3 still receives replies during drain.
    assert_eq!(ask(&s3, b"still"), b"STILL");
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!((id, e.reason), (3, EndReason::Idle));
    let stats = draining.join().unwrap();
    assert_eq!(stats.active, 0);
    assert_eq!(stats.accepted, 3);

    // 4. `udp::connect_from` rejects family mismatch and binds exact source IP.
    let v4_target = SocketAddr::from(([127, 0, 0, 1], shout.address.port()));
    let v6_target = SocketAddr::from((Ipv6Addr::LOCALHOST, 9999));
    assert_eq!(
        udp::connect_from(IpAddr::V6(Ipv6Addr::LOCALHOST), v4_target)
            .unwrap_err()
            .kind(),
        ErrorKind::AddrNotAvailable
    );
    assert_eq!(
        udp::connect_from(IpAddr::V4(Ipv4Addr::LOCALHOST), v6_target)
            .unwrap_err()
            .kind(),
        ErrorKind::AddrNotAvailable
    );
    let src_v4 = IpAddr::V4(Ipv4Addr::from(support::ALT_LOOPBACK));
    let bound = udp::connect_from(src_v4, v4_target).unwrap();
    assert_eq!(bound.local_addr().unwrap().ip(), src_v4);
    assert_eq!(ask(&bound, b"src"), b"SRC");
}
