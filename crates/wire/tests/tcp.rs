//! Each test serves a real listening socket on the loopback, and joins its
//! connections to servers that are on the loopback too.

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use wire::tcp::{self, Connection};
use wire::{Config, EndReason, Event, Keepalive, Serving};

mod support;

/// Longer than anything here takes, so that a failure is not a hang.
const PATIENCE: Duration = Duration::from_secs(5);

/// The address that the tests serve and that their servers are on.
const LOOPBACK: &str = "127.0.0.1";

/// One more address of the loopback, used by one test: the tests run at
/// once, and a port that this test frees may be taken by another at
/// [`LOOPBACK`], but not at this one (on macOS, falls back to `127.0.0.1`).
const ONLY_ONE_SERVED_HERE: &str = support::ALT_LOOPBACK_STR;

/// Serves a free port of this address with `each`, and returns the address
/// of that port.
fn serve(
    address: &str,
    max_connections: usize,
    each: impl Fn(Connection) + Send + Sync + 'static,
) -> (SocketAddr, Serving) {
    let listener = TcpListener::bind((address, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    (
        address,
        tcp::serve(
            listener,
            Config::new().max_connections(max_connections),
            each,
        )
        .unwrap(),
    )
}

/// Joins a connection to this port of the loopback.
fn join(connection: Connection, port: u16) {
    connection.join(TcpStream::connect((LOOPBACK, port)).unwrap());
}

/// Connects as a client that does not wait forever for an answer.
fn connect(address: SocketAddr) -> TcpStream {
    let client = TcpStream::connect(address).unwrap();
    client.set_read_timeout(Some(PATIENCE)).unwrap();
    client
}

/// A server on a free port of the loopback, which serves its first
/// connection with `serve`. Returns its port and what `serve` will return.
fn server<T: Send + 'static>(
    serve: impl FnOnce(TcpStream) -> T + Send + 'static,
) -> (u16, Receiver<T>) {
    let listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let (sender, outcome) = mpsc::channel();
    thread::spawn(move || {
        let (connection, _) = listener.accept().unwrap();
        let _ = sender.send(serve(connection));
    });
    (port, outcome)
}

/// Sends back in upper case whatever arrives, until the other side has
/// finished sending.
fn shout(mut connection: TcpStream) {
    let mut buffer = [0u8; 64];
    loop {
        let count = connection.read(&mut buffer).unwrap();
        if count == 0 {
            return;
        }
        connection
            .write_all(&buffer[..count].to_ascii_uppercase())
            .unwrap();
    }
}

/// Reads until the other side has finished sending.
fn read_all(mut connection: &TcpStream) -> String {
    let mut all = String::new();
    connection.read_to_string(&mut all).unwrap();
    all
}

/// Reads exactly as many bytes as `expected` has.
fn read_as_many(mut connection: &TcpStream, expected: &str) -> String {
    let mut bytes = vec![0u8; expected.len()];
    connection.read_exact(&mut bytes).unwrap();
    String::from_utf8(bytes).unwrap()
}

/// Each way ends on its own: a server that answers only once its client has
/// finished sending still reaches it. The bytes of each way are counted.
#[test]
fn a_side_that_has_finished_sending_still_gets_its_answer() {
    let (port, _) = server(|connection| {
        let question = read_all(&connection);
        (&connection)
            .write_all(question.to_uppercase().as_bytes())
            .unwrap();
        (&connection).write_all(b"!").unwrap();
    });
    let (teller, carried) = mpsc::channel();
    let (address, _serving) = serve(LOOPBACK, 64, move |connection| {
        let number = connection.number();
        let teller = teller.clone();
        join(
            connection.on_end(move |ended| {
                assert_eq!(ended.reason, EndReason::Eof);
                let _ = teller.send((number, (ended.sent, ended.received)));
            }),
            port,
        );
    });

    let mut client = connect(address);
    client.write_all(b"ping").unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    assert_eq!(read_all(&client), "PING!");
    assert_eq!(carried.recv_timeout(PATIENCE).unwrap(), (1, (4, 5)));
}

#[test]
fn carries_many_connections_at_once() {
    let listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        for connection in listener.incoming() {
            thread::spawn(move || shout(connection.unwrap()));
        }
    });
    let (address, _serving) = serve(LOOPBACK, 64, move |connection| {
        join(connection, port);
    });
    let clients: Vec<TcpStream> = (0..50).map(|_| connect(address)).collect();
    // Every connection is open before any carries a byte.
    for (number, mut client) in clients.iter().enumerate() {
        client
            .write_all(format!("ping {number}").as_bytes())
            .unwrap();
    }
    for (number, client) in clients.iter().enumerate() {
        let answer = format!("PING {number}");
        assert_eq!(read_as_many(client, &answer), answer);
    }
}

#[test]
fn serves_no_more_connections_at_once_than_it_may_and_all_of_them_in_the_end() {
    // A server that counts the connections it holds at the same time.
    let listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let most = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&most);
    thread::spawn(move || {
        let open = Arc::new(AtomicUsize::new(0));
        for connection in listener.incoming() {
            let mut connection = connection.unwrap();
            let (open, most) = (Arc::clone(&open), Arc::clone(&counted));
            most.fetch_max(open.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            thread::spawn(move || {
                let mut buffer = [0u8; 64];
                loop {
                    let count = connection.read(&mut buffer).unwrap();
                    if count == 0 {
                        break;
                    }
                    connection
                        .write_all(&buffer[..count].to_ascii_uppercase())
                        .unwrap();
                }
                // Decrement before dropping `connection` so `wire` cannot see
                // the server's FIN and open the next backend connection first.
                open.fetch_sub(1, Ordering::SeqCst);
                drop(connection);
            });
        }
    });
    let (address, serving) = serve(LOOPBACK, 3, move |connection| {
        join(connection, port);
    });
    // Twenty clients come at once, and each stays long enough for the
    // others to find no room.
    thread::scope(|clients| {
        for _ in 0..20 {
            clients.spawn(|| {
                let mut client = connect(address);
                client.write_all(b"ping").unwrap();
                assert_eq!(read_as_many(&client, "PING"), "PING");
                thread::sleep(Duration::from_millis(50));
            });
        }
    });
    assert_eq!(serving.drain(Some(PATIENCE)).joined, 20);
    assert_eq!(most.load(Ordering::SeqCst), 3);
}

#[test]
fn dropping_it_ends_every_connection_and_closes_the_listener() {
    // A server that neither reads nor closes until it is told to.
    let (release, released) = mpsc::channel::<()>();
    let (port, server_ended) = server(move |mut connection| {
        let _ = released.recv();
        // Ends when the connection has, cleanly or not.
        let _ = connection.read_to_end(&mut Vec::new());
    });
    // No other test can take the served port at this address once it is
    // free. With room for one connection, the serving is also full when it
    // is dropped.
    let (teller, told) = mpsc::channel();
    let (address, serving) = serve(ONLY_ONE_SERVED_HERE, 1, move |connection| {
        let server = TcpStream::connect((LOOPBACK, port)).unwrap();
        let done = teller.clone();
        connection
            .on_end(move |ended| {
                assert_eq!(ended.reason, EndReason::Stopped);
                let _ = done.send("ended");
            })
            .join(server);
        let _ = teller.send("returned");
    });
    let mut client = connect(address);
    // `join` hands off immediately without waiting for the connection to end.
    assert_eq!(told.recv_timeout(PATIENCE), Ok("returned"));

    drop(serving);

    // Every completion callback has run before the drop returns.
    assert_eq!(told.try_recv(), Ok("ended"));
    assert!(matches!(client.read(&mut [0u8; 8]), Ok(0) | Err(_)));
    release.send(()).unwrap();
    server_ended.recv_timeout(PATIENCE).unwrap();
    let refused = TcpStream::connect(address).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::ConnectionRefused);
}

#[test]
fn dropping_it_does_not_wait_for_a_function_that_still_listens_to_its_client() {
    let (teller, told) = mpsc::channel();
    let (address, serving) = serve(LOOPBACK, 64, move |connection| {
        let _ = teller.send(());
        // The client says nothing, for longer than the test lasts.
        let _ = connection.client().read(&mut [0u8; 8]);
    });
    let mut client = connect(address);
    told.recv_timeout(PATIENCE).unwrap();

    let started = Instant::now();
    drop(serving);
    assert!(started.elapsed() < PATIENCE);
    assert!(matches!(client.read(&mut [0u8; 8]), Ok(0) | Err(_)));
}

/// With a quiet time, a connection lasts for as long as one side sends,
/// however long that is and whichever side it is, and ends once neither has
/// sent anything for that time. Both sides are told that it has ended.
#[test]
fn a_connection_that_is_quiet_both_ways_for_too_long_ends() {
    let quiet = Duration::from_millis(400);
    let between = Duration::from_millis(150);
    // A server that sends by itself for longer than the quiet time, with
    // less than it between two bytes, then waits for its client to end.
    let (port, served) = server(move |mut connection| {
        for _ in 0..8 {
            connection.write_all(b"x").unwrap();
            thread::sleep(between);
        }
        read_all(&connection)
    });
    let listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let (teller, carried) = mpsc::channel();
    let _serving = tcp::serve(
        listener,
        Config::new().max_connections(64).idle(quiet),
        move |connection| {
            let teller = teller.clone();
            join(
                connection.on_end(move |ended| {
                    assert_eq!(ended.reason, EndReason::Idle);
                    let _ = teller.send((ended.sent, ended.received));
                }),
                port,
            );
        },
    )
    .unwrap();

    let mut client = connect(address);
    assert_eq!(read_as_many(&client, "xxxxxxxx"), "xxxxxxxx");
    // Then the client sends, for as long again.
    let mut last = Instant::now();
    for _ in 0..8 {
        client.write_all(b"more").unwrap();
        last = Instant::now();
        thread::sleep(between);
    }
    assert!(carried.try_recv().is_err());

    // It ends one quiet time after its last byte, give or take.
    assert_eq!(carried.recv_timeout(PATIENCE), Ok((32, 8)));
    let after = last.elapsed();
    assert!(after >= quiet - Duration::from_millis(20), "{after:?}");
    assert!(after < quiet + Duration::from_millis(400), "{after:?}");
    assert_eq!(read_all(&client), "");
    assert_eq!(served.recv_timeout(PATIENCE).unwrap(), "more".repeat(8));
}

/// Bytes already read by the caller's function and attached via `prepend`
/// arrive at the destination first, followed by unread bytes, with exact
/// byte counts. Pre-join timeouts on the client socket do not bleed past
/// `join`.
#[test]
fn prepended_bytes_go_first_and_pre_join_timeouts_are_cleared() {
    let (port, received_by_server) = server(|mut connection| {
        let mut got = Vec::new();
        connection.read_to_end(&mut got).unwrap();
        connection.write_all(b"ok").unwrap();
        got
    });
    let (teller, carried) = mpsc::channel();
    let (address, _serving) = serve(LOOPBACK, 64, move |connection| {
        // Set a short read timeout for the handshake only.
        connection
            .client()
            .set_read_timeout(Some(Duration::from_millis(50)))
            .unwrap();
        let mut header = [0u8; 6];
        if connection.client().read_exact(&mut header).is_ok() && &header == b"HEADER" {
            let teller = teller.clone();
            join(
                connection
                    .prepend(header)
                    .prepend_to_client(b"ACK:")
                    .on_end(move |ended| {
                        assert_eq!(ended.reason, EndReason::Eof);
                        let _ = teller.send((ended.sent, ended.received));
                    }),
                port,
            );
        }
    });

    let mut client = connect(address);
    let body: Vec<u8> = (0..150_000).map(|i| (i % 251) as u8).collect();
    client.write_all(b"HEADER").unwrap();
    // Wait longer than the 50 ms pre-join timeout before sending the rest.
    thread::sleep(Duration::from_millis(120));
    client.write_all(&body).unwrap();
    client.shutdown(Shutdown::Write).unwrap();

    assert_eq!(read_all(&client), "ACK:ok");
    let mut expected = b"HEADER".to_vec();
    expected.extend_from_slice(&body);
    assert_eq!(received_by_server.recv_timeout(PATIENCE).unwrap(), expected);
    assert_eq!(
        carried.recv_timeout(PATIENCE),
        Ok((expected.len() as u64, 6))
    );
}

/// Shrinks a socket's receive or send buffer so loopback tests hit real
/// kernel backpressure without transferring tens of megabytes.
///
/// Uses 64 KiB (>= 4x macOS `lo0` 16 KiB MSS) so backpressure triggers
/// reliably without TCP Silly Window Syndrome zero-window persist stalls.
fn small_buffer(fd: std::os::fd::RawFd, option: libc::c_int) {
    let size: libc::c_int = 64 * 1024;
    // SAFETY: `SO_RCVBUF` and `SO_SNDBUF` take a `c_int`.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            option,
            std::ptr::from_ref(&size).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0);
}

/// A connection that is backpressured on a slow-draining destination stays
/// alive past `idle` as long as partial writes keep making progress, and
/// carries every byte intact with exact counts.
#[test]
fn backpressured_stream_stays_alive_while_draining_and_counts_every_byte() {
    use std::os::fd::AsRawFd;

    // Large enough to exceed both Linux and macOS loopback socket buffers so
    // `wire` stays genuinely backpressured well past `quiet`.
    let payload: Vec<u8> = (0..2 * 1024 * 1024).map(|i| (i % 251) as u8).collect();
    let expected_len = payload.len();
    let slow_until = (expected_len * 3) / 4;
    let quiet = Duration::from_millis(450);

    // Shrink the server's receive buffer before accept and again on the
    // accepted socket before any payload bytes flow, so macOS `SB_AUTOSIZE`
    // is disabled before data fills `so_rcv`.
    let server_listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    small_buffer(server_listener.as_raw_fd(), libc::SO_RCVBUF);
    let port = server_listener.local_addr().unwrap().port();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (server_tx, server_got) = mpsc::channel();
    thread::spawn(move || {
        let (mut connection, _) = server_listener.accept().unwrap();
        small_buffer(connection.as_raw_fd(), libc::SO_RCVBUF);
        let _ = ready_tx.send(());
        let mut got = Vec::with_capacity(expected_len);
        let mut buf = [0u8; 32 * 1024];
        let mut pace_start: Option<Instant> = None;
        loop {
            let n = connection.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            let start = *pace_start.get_or_insert_with(Instant::now);
            got.extend_from_slice(&buf[..n]);
            // Pace the first three-quarters (~720 ms total > `quiet`) against a
            // wall-clock schedule so VM timer coalescing cannot accumulate
            // drift, then drain the tail at full speed before replying.
            if got.len() < slow_until {
                let target = start + Duration::from_millis((got.len() as u64 / (64 * 1024)) * 30);
                if let Some(wait) = target.checked_duration_since(Instant::now()) {
                    thread::sleep(wait);
                }
            }
        }
        let _ = connection.write_all(b"done");
        let _ = server_tx.send(got);
    });

    let listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let (teller, carried) = mpsc::channel();
    let _serving = tcp::serve(
        listener,
        Config::new().max_connections(64).idle(quiet),
        move |connection| {
            let dest = TcpStream::connect((LOOPBACK, port)).unwrap();
            small_buffer(dest.as_raw_fd(), libc::SO_SNDBUF);
            let teller = teller.clone();
            connection
                .on_end(move |ended| {
                    let _ = teller.send(ended);
                })
                .join(dest);
        },
    )
    .unwrap();

    let client = connect(address);
    ready_rx.recv_timeout(PATIENCE).unwrap();
    let mut writer = client.try_clone().unwrap();
    let sent_payload = payload.clone();
    let writing = thread::spawn(move || -> std::io::Result<()> {
        writer.write_all(&sent_payload)?;
        writer.shutdown(Shutdown::Write)
    });

    let mut reply = String::new();
    let read_res = (&client).read_to_string(&mut reply);
    let write_res = writing.join().unwrap();
    let ended = carried.recv_timeout(PATIENCE);
    let got = server_got.recv_timeout(PATIENCE);
    assert!(
        read_res.is_ok() && reply == "done",
        "unexpected client reply: read_res={read_res:?} reply={reply:?} write_res={write_res:?} ended={ended:?} server_len={:?}",
        got.as_ref().map(Vec::len),
    );
    assert!(write_res.is_ok(), "writer failed: {write_res:?}");
    assert_eq!(got.unwrap(), payload);
    let ended = ended.unwrap();
    assert_eq!(
        (ended.reason, ended.sent, ended.received),
        (EndReason::Eof, payload.len() as u64, 4),
        "ended={ended:?}"
    );
}

/// A quiet time of zero ends a joined stream immediately with nothing carried.
#[test]
fn zero_quiet_time_ends_stream_on_join() {
    let (port, _server_done) = server(|mut connection| {
        let mut buf = Vec::new();
        let _ = connection.read_to_end(&mut buf);
        buf
    });
    let listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let (teller, carried) = mpsc::channel();
    let _serving = tcp::serve(
        listener,
        Config::new().max_connections(64).idle(Duration::ZERO),
        move |connection| {
            let teller = teller.clone();
            join(
                connection.prepend(b"ignored").on_end(move |ended| {
                    assert_eq!(ended.reason, EndReason::Idle);
                    let _ = teller.send((ended.sent, ended.received));
                }),
                port,
            );
        },
    )
    .unwrap();

    let mut client = connect(address);
    assert_eq!(carried.recv_timeout(PATIENCE), Ok((0, 0)));
    assert!(matches!(client.read(&mut [0u8; 8]), Ok(0) | Err(_)));
}

/// Per-connection `idle`, `max_duration`, `max_bytes`, `keepalive`, and live
/// `Serving::stats` counters all work together.
#[test]
fn per_connection_limits_keepalive_and_stats() {
    use std::net::IpAddr;
    use std::os::fd::AsRawFd;

    let server_listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let port = server_listener.local_addr().unwrap().port();
    let (peer_tx, peer_rx) = mpsc::channel();
    thread::spawn(move || {
        for stream in server_listener.incoming().flatten() {
            let peer_tx = peer_tx.clone();
            thread::spawn(move || {
                let _ = peer_tx.send(stream.peer_addr().unwrap().ip());
                let mut stream = stream;
                let mut buf = [0u8; 256];
                while let Ok(n) = stream.read(&mut buf) {
                    if n == 0 {
                        break;
                    }
                    if stream.write_all(&buf[..n]).is_err() {
                        break;
                    }
                }
            });
        }
    });

    let listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    let (ka_tx, ka_rx) = mpsc::channel();
    let serving = tcp::serve(
        listener,
        Config::new().max_connections(64),
        move |connection| {
            let mut mode = [0u8; 1];
            if connection.client().read_exact(&mut mode).is_err() {
                return;
            }
            let dest = tcp::connect_from(
                IpAddr::V4(support::ALT_LOOPBACK.into()),
                SocketAddr::from(([127, 0, 0, 1], port)),
                PATIENCE,
            )
            .unwrap();
            let done_tx = done_tx.clone();
            let ka_tx = ka_tx.clone();
            match mode[0] {
                b'I' => connection
                    .idle(Some(Duration::from_millis(150)))
                    .on_end(move |ended| {
                        let _ = done_tx.send(('I', ended));
                    })
                    .join(dest),
                b'D' => connection
                    .max_duration(Duration::from_millis(200))
                    .on_end(move |ended| {
                        let _ = done_tx.send(('D', ended));
                    })
                    .join(dest),
                b'B' => {
                    let fd = dest.as_raw_fd();
                    connection
                        .max_bytes(10)
                        .keepalive(Keepalive::new(
                            Duration::from_secs(12),
                            Duration::from_secs(4),
                            5,
                        ))
                        .on_end(move |ended| {
                            let _ = done_tx.send(('B', ended));
                        })
                        .join(dest);
                    let _ = ka_tx.send(fd);
                }
                _ => {}
            }
        },
    )
    .unwrap();

    // 1. Per-connection idle override ends quiet connection even though server idle is None.
    let mut c1 = connect(address);
    c1.write_all(b"I").unwrap();
    let (tag, ended) = done_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (tag, ended.sent, ended.received, ended.reason),
        ('I', 0, 0, EndReason::Idle)
    );
    assert_eq!(
        peer_rx.recv_timeout(PATIENCE),
        Ok(IpAddr::V4(support::ALT_LOOPBACK.into()))
    );

    // 2. Per-connection max_duration ends actively chatting connection.
    let mut c2 = connect(address);
    c2.write_all(b"D").unwrap();
    let started = Instant::now();
    let writer = thread::spawn(move || {
        while c2.write_all(b"hi").is_ok() {
            let mut echo = [0u8; 2];
            if c2.read_exact(&mut echo).is_err() {
                break;
            }
            thread::sleep(Duration::from_millis(30));
        }
    });
    let (tag, ended) = done_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(tag, 'D');
    assert_eq!(ended.reason, EndReason::MaxDuration);
    assert!(ended.sent > 0 && ended.received > 0);
    assert!(started.elapsed() >= Duration::from_millis(180));
    writer.join().unwrap();

    // 3. Per-connection max_bytes stops transfer cleanly at exact cap.
    let mut c3 = connect(address);
    c3.write_all(b"B0123456789extra").unwrap();
    let _ = ka_rx.recv_timeout(PATIENCE);
    let (tag, ended) = done_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(tag, 'B');
    assert_eq!(ended.reason, EndReason::MaxBytes);
    assert_eq!(ended.sent + ended.received, 10);

    let stats = serving.drain(Some(PATIENCE));
    assert_eq!(stats.active, 0);
    assert_eq!(stats.accepted, 3);
    assert_eq!(stats.joined, 3);
    assert!(stats.sent >= 10);
}

/// `Serving::drain` closes the listener immediately, lets active connections
/// finish naturally, and force-closes stragglers once the timeout elapses.
#[test]
fn drain_closes_listener_immediately_and_waits_for_active_connections() {
    let (port, _) = server(|mut conn| {
        let mut buf = [0u8; 4];
        conn.read_exact(&mut buf).unwrap();
        conn.write_all(b"PONG").unwrap();
    });
    let (ready_tx, ready_rx) = mpsc::channel();
    let (address, serving) = serve(ONLY_ONE_SERVED_HERE, 16, move |connection| {
        let dest = TcpStream::connect((LOOPBACK, port)).unwrap();
        connection.join(dest);
        let _ = ready_tx.send(());
    });

    let mut client = connect(address);
    ready_rx.recv_timeout(PATIENCE).unwrap();

    // Start draining on another thread; listener closes immediately.
    let draining = thread::spawn(move || serving.drain(None));
    let deadline = Instant::now() + PATIENCE;
    while TcpStream::connect(address).is_ok() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        TcpStream::connect(address).unwrap_err().kind(),
        ErrorKind::ConnectionRefused
    );

    // Existing connection still completes cleanly.
    client.write_all(b"ping").unwrap();
    assert_eq!(read_as_many(&client, "PONG"), "PONG");
    drop(client);

    let stats = draining.join().unwrap();
    assert_eq!(stats.active, 0);
    assert_eq!(stats.sent, 4);
    assert_eq!(stats.received, 4);

    // Drain timeout force-closes a stuck connection.
    let (stuck_port, _) = server(|mut conn| {
        let _ = conn.read_to_end(&mut Vec::new());
    });
    let (ready_tx, ready_rx) = mpsc::channel();
    let (addr2, serving2) = serve(LOOPBACK, 16, move |connection| {
        let dest = TcpStream::connect((LOOPBACK, stuck_port)).unwrap();
        connection.join(dest);
        let _ = ready_tx.send(());
    });
    let mut stuck = connect(addr2);
    ready_rx.recv_timeout(PATIENCE).unwrap();
    let started = Instant::now();
    let stats = serving2.drain(Some(Duration::from_millis(150)));
    assert!(started.elapsed() >= Duration::from_millis(130));
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(stats.active, 0);
    assert!(matches!(stuck.read(&mut [0u8; 8]), Ok(0) | Err(_)));
}

/// Multiple `SO_REUSEPORT` TCP listeners share one port independently.
#[test]
fn reuseport_binds_multiple_servings_on_same_port() {
    let listener_a = tcp::bind_reuseport(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
    let addr = listener_a.local_addr().unwrap();
    let listener_b = tcp::bind_reuseport(addr).unwrap();

    let server_listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let port = server_listener.local_addr().unwrap().port();
    thread::spawn(move || {
        for conn in server_listener.incoming().flatten() {
            thread::spawn(move || shout(conn));
        }
    });

    let config = Config::new().max_connections(16);
    let s1 = tcp::serve(listener_a, config.clone(), move |c| join(c, port)).unwrap();
    let s2 = tcp::serve(listener_b, config, move |c| join(c, port)).unwrap();

    for _ in 0..10 {
        let mut client = connect(addr);
        client.write_all(b"ping").unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        assert_eq!(read_all(&client), "PING");
    }

    let total = s1.drain(Some(PATIENCE)).joined + s2.drain(Some(PATIENCE)).joined;
    assert_eq!(total, 10);
}

/// `Serving::close` evicts a single joined or pre-join TCP connection without
/// disturbing siblings, and `Config::on_event` reports decision panics.
#[test]
fn close_evicts_single_connection_and_on_event_reports_panics() {
    support::silence_expected_panics();
    let server_listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let port = server_listener.local_addr().unwrap().port();
    thread::spawn(move || {
        for conn in server_listener.incoming().flatten() {
            thread::spawn(move || shout(conn));
        }
    });

    let listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let (joined_tx, joined_rx) = mpsc::channel();
    let (pre_tx, pre_rx) = mpsc::channel();
    let (ended_tx, ended_rx) = mpsc::channel();
    let (event_tx, event_rx) = mpsc::channel();

    let config = Config::new().max_connections(16).on_event(move |event| {
        if let Event::DecisionPanicked { connection } = event {
            let _ = event_tx.send(connection);
        }
    });
    let serving = tcp::serve(listener, config, move |connection| {
        let id = connection.number();
        match id {
            1 | 2 => {
                let dest = TcpStream::connect((LOOPBACK, port)).unwrap();
                let ended_tx = ended_tx.clone();
                connection
                    .on_end(move |ended| {
                        let _ = ended_tx.send((id, ended));
                    })
                    .join(dest);
                let _ = joined_tx.send(id);
            }
            3 => {
                // Blocks pre-join waiting for client bytes until `Serving::close(3)`.
                let _ = pre_tx.send(id);
                let mut buf = [0u8; 8];
                let _ = connection.client().read(&mut buf);
            }
            _ => panic!("{}test panic on {id}", support::EXPECTED_PANIC_PREFIX),
        }
    })
    .unwrap();

    // Open two joined connections (#1 and #2); close #1 explicitly.
    let mut c1 = connect(addr);
    let mut c2 = connect(addr);
    let id_a = joined_rx.recv_timeout(PATIENCE).unwrap();
    let id_b = joined_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(id_a.min(id_b), 1);
    assert_eq!(id_a.max(id_b), 2);

    serving.close(1);
    let (closed_id, ended) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(closed_id, 1);
    assert_eq!(ended.reason, EndReason::Closed);
    assert!(matches!(c1.read(&mut [0u8; 8]), Ok(0) | Err(_)));

    // Connection #2 stays unaffected and finishes cleanly.
    c2.write_all(b"keep").unwrap();
    c2.shutdown(Shutdown::Write).unwrap();
    assert_eq!(read_all(&c2), "KEEP");
    let (kept_id, ended2) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(kept_id, 2);
    assert_eq!(ended2.reason, EndReason::Eof);

    // Connection #3 sits in pre-join read; `Serving::close(3)` unblocks it immediately.
    let mut c3 = connect(addr);
    assert_eq!(pre_rx.recv_timeout(PATIENCE), Ok(3));
    serving.close(3);
    assert!(matches!(c3.read(&mut [0u8; 8]), Ok(0) | Err(_)));

    // Connection #4 panics inside `each`; `on_event` receives `DecisionPanicked { connection: 4 }`.
    let _c4 = connect(addr);
    assert_eq!(event_rx.recv_timeout(PATIENCE), Ok(4));

    assert_eq!(serving.drain(Some(PATIENCE)).active, 0);
}

/// `Serving::close(id)` arriving right around `Connection::join` is never lost.
#[test]
fn close_during_join_handoff_is_never_lost() {
    use std::os::unix::net::UnixStream;

    let (seen_tx, seen_rx) = mpsc::channel();
    let (ended_tx, ended_rx) = mpsc::channel();
    let (peer_tx, peer_rx) = mpsc::channel();
    let (addr, serving) = serve(LOOPBACK, 64, move |connection| {
        let id = connection.number();
        let (dest, peer) = UnixStream::pair().unwrap();
        let _ = peer_tx.send(peer);
        let _ = seen_tx.send(id);
        // Vary the tiny delay before `join` to hit both sides of the handoff.
        for _ in 0..(id % 16) {
            thread::yield_now();
        }
        let ended_tx = ended_tx.clone();
        connection
            .on_end(move |ended| {
                let _ = ended_tx.send((id, ended.reason));
            })
            .join(dest);
    });

    for round in 1..=250u64 {
        let client = connect(addr);
        let id = seen_rx.recv_timeout(PATIENCE).unwrap();
        assert_eq!(id, round);
        let _peer = peer_rx.recv_timeout(PATIENCE).unwrap();
        serving.close(id);
        let (closed_id, reason) = ended_rx
            .recv_timeout(PATIENCE)
            .unwrap_or_else(|_| panic!("close({id}) lost on round {round}"));
        assert_eq!(closed_id, id);
        assert_eq!(reason, EndReason::Closed);
        drop(client);
    }

    assert_eq!(serving.drain(Some(PATIENCE)).active, 0);
}

/// `Handle` inspects counters, closes individual connections, and escalates an
/// in-progress `Serving::drain(None)` to an immediate stop.
#[test]
fn handle_closes_connections_and_escalates_active_drain() {
    use std::os::unix::net::UnixStream;

    let (ready_tx, ready_rx) = mpsc::channel();
    let (ended_tx, ended_rx) = mpsc::channel();
    let (peer_tx, peer_rx) = mpsc::channel();
    let (addr, serving) = serve(LOOPBACK, 16, move |connection| {
        let id = connection.number();
        if id > 2 {
            return;
        }
        let (dest, peer) = UnixStream::pair().unwrap();
        let _ = peer_tx.send(peer);
        let ended_tx = ended_tx.clone();
        connection
            .on_end(move |ended| {
                let _ = ended_tx.send((id, ended.reason));
            })
            .join(dest);
        let _ = ready_tx.send(id);
    });

    let handle = serving.handle();
    let _c1 = connect(addr);
    let _c2 = connect(addr);
    let _ = (
        ready_rx.recv_timeout(PATIENCE).unwrap(),
        ready_rx.recv_timeout(PATIENCE).unwrap(),
    );
    let _peers = (
        peer_rx.recv_timeout(PATIENCE).unwrap(),
        peer_rx.recv_timeout(PATIENCE).unwrap(),
    );
    assert_eq!(handle.stats().active, 2);

    // Start an unbounded drain on another thread.
    let draining = thread::spawn(move || serving.drain(None));
    let deadline = Instant::now() + PATIENCE;
    while TcpStream::connect(addr).is_ok() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }

    // Close connection #1 via `Handle` while draining.
    handle.close(1);
    assert_eq!(ended_rx.recv_timeout(PATIENCE), Ok((1, EndReason::Closed)));
    let deadline = Instant::now() + PATIENCE;
    while handle.stats().active != 1 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(handle.stats().active, 1);

    // Escalate the unbounded drain via `Handle::stop`.
    let started = Instant::now();
    handle.stop();
    let stats = draining.join().unwrap();
    assert!(started.elapsed() < PATIENCE);
    assert_eq!(stats.active, 0);
    assert_eq!(ended_rx.recv_timeout(PATIENCE), Ok((2, EndReason::Stopped)));
}

/// Simultaneous full-duplex streaming under constrained socket buffers plus
/// both asymmetric half-close orders preserve every byte and exact counters.
#[test]
fn full_duplex_backpressure_and_both_asymmetric_half_close_orders() {
    use std::os::fd::AsRawFd;

    fn set_small_bufs(stream: &TcpStream) {
        let _ = stream.set_nodelay(true);
        // Keep buffers at 64 KiB (>= loopback MSS) so backpressure triggers
        // without Linux Silly Window Syndrome 200 ms zero-window probe stalls.
        let size: libc::c_int = 64 * 1024;
        for opt in [libc::SO_SNDBUF, libc::SO_RCVBUF] {
            // SAFETY: `SO_SNDBUF`/`SO_RCVBUF` take a `c_int`.
            let _ = unsafe {
                libc::setsockopt(
                    stream.as_raw_fd(),
                    libc::SOL_SOCKET,
                    opt,
                    std::ptr::from_ref(&size).cast(),
                    size_of::<libc::c_int>() as libc::socklen_t,
                )
            };
        }
    }

    let make_bytes = |len: usize, seed: u8| -> Vec<u8> {
        (0..len)
            .map(|i| seed.wrapping_add((i.wrapping_mul(31) ^ (i >> 5)) as u8))
            .collect()
    };

    // Case 1: full simultaneous 1 MiB each way.
    // Case 2: client half-closes early (64 KiB) while server streams 1 MiB back.
    // Case 3: server half-closes early (64 KiB) while client streams 1 MiB forward.
    let cases = [
        (1024 * 1024usize, 1024 * 1024usize, 0x11u8, 0x77u8),
        (64 * 1024, 1024 * 1024, 0x22, 0x88),
        (1024 * 1024, 64 * 1024, 0x33, 0x99),
    ];

    for (c2s_len, s2c_len, c2s_seed, s2c_seed) in cases {
        let c2s = make_bytes(c2s_len, c2s_seed);
        let s2c = make_bytes(s2c_len, s2c_seed);
        let expected_c2s = c2s.clone();
        let expected_s2c = s2c.clone();

        let backend = TcpListener::bind((LOOPBACK, 0)).unwrap();
        let backend_addr = backend.local_addr().unwrap();
        let srv_handle = thread::spawn(move || {
            let (conn, _) = backend.accept().unwrap();
            set_small_bufs(&conn);
            let mut reader = conn.try_clone().unwrap();
            let mut writer = conn;
            let write_t = thread::spawn(move || {
                writer.write_all(&s2c).unwrap();
                writer.shutdown(Shutdown::Write).unwrap();
            });
            let mut got = Vec::with_capacity(c2s_len);
            reader.read_to_end(&mut got).unwrap();
            write_t.join().unwrap();
            assert_eq!(got, expected_c2s);
        });

        let (ended_tx, ended_rx) = mpsc::channel();
        let (addr, serving) = serve(LOOPBACK, 8, move |connection| {
            let dest = TcpStream::connect(backend_addr).unwrap();
            set_small_bufs(&dest);
            let ended_tx = ended_tx.clone();
            connection
                .on_end(move |ended| {
                    let _ = ended_tx.send(ended);
                })
                .join(dest);
        });

        let client = connect(addr);
        set_small_bufs(&client);
        let mut c_reader = client.try_clone().unwrap();
        let mut c_writer = client;
        let send_t = thread::spawn(move || {
            c_writer.write_all(&c2s).unwrap();
            c_writer.shutdown(Shutdown::Write).unwrap();
        });
        let mut got = Vec::with_capacity(s2c_len);
        c_reader.read_to_end(&mut got).unwrap();
        send_t.join().unwrap();
        srv_handle.join().unwrap();
        assert_eq!(got, expected_s2c);

        let ended = ended_rx.recv_timeout(PATIENCE).unwrap();
        assert_eq!(ended.reason, EndReason::Eof);
        assert_eq!(ended.sent, c2s_len as u64);
        assert_eq!(ended.received, s2c_len as u64);

        let stats = serving.drain(Some(PATIENCE));
        assert_eq!(stats.active, 0);
        assert_eq!(stats.sent, c2s_len as u64);
        assert_eq!(stats.received, s2c_len as u64);
    }
}

/// Zero limits (`max_connections(0)`, `max_bytes(0)`, `max_duration(0)`),
/// oversized `prepend`/`prepend_to_client` backpressure flushing, prefix
/// truncation under `max_bytes`, and panicking `on_end` callbacks all preserve
/// loop liveness and exact accounting.
#[test]
fn zero_limits_oversized_prepend_prefix_truncation_and_on_end_panic_isolation() {
    use std::os::unix::net::UnixStream;

    support::silence_expected_panics();

    // 1. `max_connections(0)` drains and drops cleanly without hanging.
    let zero_listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let zero_serving = tcp::serve(zero_listener, Config::new().max_connections(0), |_| {}).unwrap();
    let stats = zero_serving.drain(Some(PATIENCE));
    assert_eq!(stats.accepted, 0);
    assert_eq!(stats.active, 0);

    // 2. `max_bytes(0)`, `max_duration(0)`, prefix truncation on `prepend` and
    //    `prepend_to_client`, and panicking `on_end` isolation.
    let (ended_tx, ended_rx) = mpsc::channel();
    let (peer_tx, peer_rx) = mpsc::channel();
    let (addr, serving) = serve(LOOPBACK, 8, move |connection| {
        let id = connection.number();
        let (dest, peer) = UnixStream::pair().unwrap();
        let _ = peer_tx.send((id, peer));
        let ended_tx = ended_tx.clone();
        match id {
            1 => {
                connection
                    .max_bytes(0)
                    .on_end(move |e| {
                        let _ = ended_tx.send((id, e));
                    })
                    .join(dest);
            }
            2 => {
                connection
                    .max_duration(Duration::ZERO)
                    .on_end(move |e| {
                        let _ = ended_tx.send((id, e));
                    })
                    .join(dest);
            }
            3 => {
                // `max_bytes(4)` hits inside `prepend` (6 bytes -> 4 sent, 0 received).
                connection
                    .prepend(b"ABCDEF")
                    .prepend_to_client(b"XYZ")
                    .max_bytes(4)
                    .on_end(move |e| {
                        let _ = ended_tx.send((id, e));
                    })
                    .join(dest);
            }
            4 => {
                // `max_bytes(8)` allows all 6 bytes of `prepend`, then caps `prepend_to_client` at 2.
                connection
                    .prepend(b"ABCDEF")
                    .prepend_to_client(b"123456")
                    .max_bytes(8)
                    .on_end(move |e| {
                        let _ = ended_tx.send((id, e));
                    })
                    .join(dest);
            }
            5 => {
                // Panicking `on_end` must not crash the epoll loop or leak its slot.
                connection
                    .prepend(b"ok")
                    .max_bytes(2)
                    .on_end(move |_| panic!("{}tcp on_end panic", support::EXPECTED_PANIC_PREFIX))
                    .join(dest);
            }
            _ => {
                // Oversized prefixes (512 KiB each way) flush under EPOLLOUT backpressure.
                let big_dest = vec![b'D'; 512 * 1024];
                let big_client = vec![b'C'; 512 * 1024];
                connection
                    .prepend(big_dest)
                    .prepend_to_client(big_client)
                    .on_end(move |e| {
                        let _ = ended_tx.send((id, e));
                    })
                    .join(dest);
            }
        }
    });

    // Conn 1: max_bytes(0)
    let c1 = connect(addr);
    assert_eq!(read_all(&c1), "");
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (id, e.reason, e.sent, e.received),
        (1, EndReason::MaxBytes, 0, 0)
    );
    drop(peer_rx.recv_timeout(PATIENCE).unwrap());

    // Conn 2: max_duration(0)
    let c2 = connect(addr);
    assert_eq!(read_all(&c2), "");
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (id, e.reason, e.sent, e.received),
        (2, EndReason::MaxDuration, 0, 0)
    );
    drop(peer_rx.recv_timeout(PATIENCE).unwrap());

    // Conn 3: cap hits inside `prepend`
    let c3 = connect(addr);
    let (_, mut p3) = peer_rx.recv_timeout(PATIENCE).unwrap();
    let mut got3 = Vec::new();
    p3.read_to_end(&mut got3).unwrap();
    assert_eq!(got3, b"ABCD");
    assert_eq!(read_all(&c3), "");
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (id, e.reason, e.sent, e.received),
        (3, EndReason::MaxBytes, 4, 0)
    );

    // Conn 4: cap hits inside `prepend_to_client`
    let c4 = connect(addr);
    let (_, mut p4) = peer_rx.recv_timeout(PATIENCE).unwrap();
    let mut got4 = Vec::new();
    p4.read_to_end(&mut got4).unwrap();
    assert_eq!(got4, b"ABCDEF");
    assert_eq!(read_all(&c4), "12");
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (id, e.reason, e.sent, e.received),
        (4, EndReason::MaxBytes, 6, 2)
    );

    // Conn 5: panicking `on_end`
    let c5 = connect(addr);
    let (_, mut p5) = peer_rx.recv_timeout(PATIENCE).unwrap();
    let mut got5 = Vec::new();
    p5.read_to_end(&mut got5).unwrap();
    assert_eq!(got5, b"ok");
    let _ = read_all(&c5);

    // Conn 6: loop is still alive after panic, and oversized prefixes flush completely.
    let mut c6 = connect(addr);
    let (_, mut p6) = peer_rx.recv_timeout(PATIENCE).unwrap();
    let reader_p6 = thread::spawn(move || {
        let mut p6_writer = p6.try_clone().unwrap();
        let wt = thread::spawn(move || {
            p6_writer.write_all(b"TAIL-FROM-DEST").unwrap();
            p6_writer.shutdown(Shutdown::Write).unwrap();
        });
        let mut got = Vec::new();
        p6.read_to_end(&mut got).unwrap();
        wt.join().unwrap();
        got
    });
    let mut c6_writer = c6.try_clone().unwrap();
    let c6_wt = thread::spawn(move || {
        c6_writer.write_all(b"TAIL-FROM-CLIENT").unwrap();
        c6_writer.shutdown(Shutdown::Write).unwrap();
    });
    let mut c6_got = Vec::new();
    c6.read_to_end(&mut c6_got).unwrap();
    c6_wt.join().unwrap();
    let p6_got = reader_p6.join().unwrap();

    assert_eq!(p6_got.len(), 512 * 1024 + 16);
    assert!(p6_got[..512 * 1024].iter().all(|&b| b == b'D'));
    assert_eq!(&p6_got[512 * 1024..], b"TAIL-FROM-CLIENT");

    assert_eq!(c6_got.len(), 512 * 1024 + 14);
    assert!(c6_got[..512 * 1024].iter().all(|&b| b == b'C'));
    assert_eq!(&c6_got[512 * 1024..], b"TAIL-FROM-DEST");

    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(id, 6);
    assert_eq!(e.reason, EndReason::Eof);
    assert_eq!(e.sent, (512 * 1024 + 16) as u64);
    assert_eq!(e.received, (512 * 1024 + 14) as u64);

    let _ = c1.shutdown(Shutdown::Both);
    let stats = serving.drain(Some(PATIENCE));
    assert_eq!(stats.active, 0);
}

/// `tcp::connect_from` rejects IPv4/IPv6 family mismatches and binds the exact
/// requested local source IP on both IPv4 and IPv6 loopback.
#[test]
fn connect_from_binds_source_ip_and_rejects_family_mismatch() {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    let v4_server = TcpListener::bind("127.0.0.1:0").unwrap();
    let v4_addr = v4_server.local_addr().unwrap();
    let v6_server = TcpListener::bind("[::1]:0").unwrap();
    let v6_addr = v6_server.local_addr().unwrap();

    // Family mismatches return `AddrNotAvailable`.
    let err = tcp::connect_from(IpAddr::V6(Ipv6Addr::LOCALHOST), v4_addr, PATIENCE).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::AddrNotAvailable);
    let err = tcp::connect_from(IpAddr::V4(Ipv4Addr::LOCALHOST), v6_addr, PATIENCE).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::AddrNotAvailable);

    // Explicit IPv4 source (`127.0.0.2` on Linux, `127.0.0.1` on macOS) is observed by the server.
    let source_v4 = IpAddr::V4(Ipv4Addr::from(support::ALT_LOOPBACK));
    let client_v4 = tcp::connect_from(source_v4, v4_addr, PATIENCE).unwrap();
    let (_, seen_v4) = v4_server.accept().unwrap();
    assert_eq!(seen_v4.ip(), source_v4);
    assert_eq!(client_v4.local_addr().unwrap().ip(), source_v4);

    // Explicit IPv6 source `::1` works cleanly.
    let source_v6 = IpAddr::V6(Ipv6Addr::LOCALHOST);
    let client_v6 = tcp::connect_from(source_v6, v6_addr, PATIENCE).unwrap();
    let (_, seen_v6) = v6_server.accept().unwrap();
    assert_eq!(seen_v6.ip(), source_v6);
    assert_eq!(client_v6.local_addr().unwrap().ip(), source_v6);
}
