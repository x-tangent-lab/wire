//! Each test serves a real listening socket on the loopback, and joins its
//! connections to servers that are on the loopback too.

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use wire::Serving;
use wire::tcp::{self, Connection};

/// Longer than anything here takes, so that a failure is not a hang.
const PATIENCE: Duration = Duration::from_secs(5);

/// The address that the tests serve and that their servers are on.
const LOOPBACK: &str = "127.0.0.1";

/// One more address of the loopback, used by one test: the tests run at
/// once, and a port that this test frees may be taken by another at
/// [`LOOPBACK`], but not at this one.
const ONLY_ONE_SERVED_HERE: &str = "127.0.0.2";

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
        tcp::serve(listener, max_connections, None, each).unwrap(),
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
            connection.on_end(move |sent, received| {
                let _ = teller.send((number, (sent, received)));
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
            let (open, most) = (Arc::clone(&open), Arc::clone(&counted));
            thread::spawn(move || {
                most.fetch_max(open.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                shout(connection.unwrap());
                open.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    let (address, _serving) = serve(LOOPBACK, 3, move |connection| {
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
            .on_end(move |_, _| {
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
    let _serving = tcp::serve(listener, 64, Some(quiet), move |connection| {
        let teller = teller.clone();
        join(
            connection.on_end(move |sent, received| {
                let _ = teller.send((sent, received));
            }),
            port,
        );
    })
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
                connection.prepend(header).on_end(move |sent, received| {
                    let _ = teller.send((sent, received));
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

    assert_eq!(read_all(&client), "ok");
    let mut expected = b"HEADER".to_vec();
    expected.extend_from_slice(&body);
    assert_eq!(received_by_server.recv_timeout(PATIENCE).unwrap(), expected);
    assert_eq!(
        carried.recv_timeout(PATIENCE),
        Ok((expected.len() as u64, 2))
    );
}

/// Shrinks a socket's receive or send buffer so loopback tests hit real
/// kernel backpressure without transferring tens of megabytes.
fn small_buffer(fd: std::os::fd::RawFd, option: libc::c_int) {
    let size: libc::c_int = 16 * 1024;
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

    let payload: Vec<u8> = (0..512 * 1024).map(|i| (i % 251) as u8).collect();
    let expected_len = payload.len();
    let quiet = Duration::from_millis(350);

    // Shrink the server's receive buffer before accept so the TCP receive
    // window stays small and forces real backpressure in `wire`.
    let server_listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    small_buffer(server_listener.as_raw_fd(), libc::SO_RCVBUF);
    let port = server_listener.local_addr().unwrap().port();
    let (server_tx, server_got) = mpsc::channel();
    thread::spawn(move || {
        let (mut connection, _) = server_listener.accept().unwrap();
        let mut got = Vec::with_capacity(expected_len);
        let mut buf = [0u8; 32 * 1024];
        loop {
            let n = connection.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            got.extend_from_slice(&buf[..n]);
            thread::sleep(Duration::from_millis(40));
        }
        connection.write_all(b"done").unwrap();
        let _ = server_tx.send(got);
    });

    let listener = TcpListener::bind((LOOPBACK, 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let (teller, carried) = mpsc::channel();
    let _serving = tcp::serve(listener, 64, Some(quiet), move |connection| {
        let dest = TcpStream::connect((LOOPBACK, port)).unwrap();
        small_buffer(dest.as_raw_fd(), libc::SO_SNDBUF);
        let teller = teller.clone();
        connection
            .on_end(move |sent, received| {
                let _ = teller.send((sent, received));
            })
            .join(dest);
    })
    .unwrap();

    let client = connect(address);
    let mut writer = client.try_clone().unwrap();
    let sent_payload = payload.clone();
    let writing = thread::spawn(move || {
        writer.write_all(&sent_payload).unwrap();
        writer.shutdown(Shutdown::Write).unwrap();
    });

    assert_eq!(read_all(&client), "done");
    writing.join().unwrap();
    assert_eq!(server_got.recv_timeout(PATIENCE).unwrap(), payload);
    assert_eq!(
        carried.recv_timeout(PATIENCE),
        Ok((payload.len() as u64, 4))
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
    let _serving = tcp::serve(listener, 64, Some(Duration::ZERO), move |connection| {
        let teller = teller.clone();
        join(
            connection
                .prepend(b"ignored")
                .on_end(move |sent, received| {
                    let _ = teller.send((sent, received));
                }),
            port,
        );
    })
    .unwrap();

    let mut client = connect(address);
    assert_eq!(carried.recv_timeout(PATIENCE), Ok((0, 0)));
    assert!(matches!(client.read(&mut [0u8; 8]), Ok(0) | Err(_)));
}
