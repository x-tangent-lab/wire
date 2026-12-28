//! Linux `AF_VSOCK` stream tests: address parsing and real loopback vsock
//! forwarding (vsock <-> TCP and clean stop).

#![cfg(target_os = "linux")]

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::fd::OwnedFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use support::SocketDir;
use wire::vsock::{self, Addr, CID_ANY, CID_HOST, CID_LOCAL, PORT_ANY, VsockListener, VsockStream};
use wire::{Bridge, Config, EndReason, tcp};

mod support;

const PATIENCE: Duration = Duration::from_secs(5);

#[test]
fn parses_and_formats_vsock_addresses() {
    assert_eq!(
        "vsock://local:any".parse::<Addr>().unwrap(),
        Addr::new(CID_LOCAL, PORT_ANY)
    );
    assert_eq!(
        "vsock://any:0".parse::<Addr>().unwrap(),
        Addr::new(CID_ANY, 0)
    );
    assert_eq!(
        "vsock://host:8080".parse::<Addr>().unwrap(),
        Addr::new(CID_HOST, 8080)
    );
    assert_eq!(
        "vsock://42:9000".parse::<Addr>().unwrap(),
        Addr::new(42, 9000)
    );
    assert_eq!(Addr::new(2, 8080).to_string(), "vsock://2:8080");
    assert!("127.0.0.1:80".parse::<Addr>().is_err());
    assert!("vsock://bad:80".parse::<Addr>().is_err());
    assert!("vsock://1:bad".parse::<Addr>().is_err());
}

fn bind_loopback_vsock() -> Option<VsockListener> {
    match VsockListener::bind(Addr::new(CID_LOCAL, PORT_ANY)) {
        Ok(listener) => Some(listener),
        Err(err)
            if matches!(
                err.raw_os_error(),
                Some(libc::EAFNOSUPPORT | libc::EPROTONOSUPPORT | libc::ENODEV | libc::EOPNOTSUPP)
            ) =>
        {
            if std::env::var_os("REQUIRE_VSOCK").is_some() {
                panic!("vsock_loopback is required when REQUIRE_VSOCK is set: {err}");
            }
            // Skip gracefully on kernels without vsock_loopback loaded.
            None
        }
        Err(err) => panic!("unexpected vsock bind error: {err}"),
    }
}

fn shout(mut stream: impl Read + Write) {
    let mut got = String::new();
    stream.read_to_string(&mut got).unwrap();
    let answer = got.to_uppercase() + "!";
    stream.write_all(answer.as_bytes()).unwrap();
}

/// Carries large streams both ways between `AF_VSOCK` and TCP with half-close
/// and exact byte accounting, then stops cleanly.
#[test]
fn carries_streams_between_vsock_and_tcp() {
    let Some(vsock_listener) = bind_loopback_vsock() else {
        return;
    };
    // Verify `OwnedFd` round-trip conversion on `VsockListener`.
    let raw_fd: OwnedFd = vsock_listener.into();
    let vsock_listener = VsockListener::from(raw_fd);
    let vsock_addr = vsock_listener.local_addr().unwrap();
    let big = "ping".repeat(30_000);
    let expected = big.to_uppercase() + "!";

    // vsock -> TCP
    let tcp_server = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp_to = tcp_server.local_addr().unwrap();
    thread::spawn(move || shout(tcp_server.accept().unwrap().0));
    let (done_tx, done_rx) = mpsc::channel();
    let serving = vsock::serve(
        vsock_listener,
        Config::new().max_connections(16),
        move |connection| {
            let done_tx = done_tx.clone();
            connection
                .on_end(move |ended| {
                    let _ = done_tx.send(ended);
                })
                .join(TcpStream::connect(tcp_to).unwrap());
        },
    )
    .unwrap();

    // Verify `OwnedFd` round-trip and `try_clone` on `VsockStream`.
    let client = VsockStream::connect(vsock_addr).unwrap();
    let client = VsockStream::from(OwnedFd::from(client));
    let mut writer = client.try_clone().unwrap();
    let mut reader = client;
    writer.write_all(big.as_bytes()).unwrap();
    writer.shutdown(Shutdown::Write).unwrap();
    let mut reply = String::new();
    reader.read_to_string(&mut reply).unwrap();
    assert_eq!(reply, expected);
    let ended = done_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(ended.sent, big.len() as u64);
    assert_eq!(ended.received, expected.len() as u64);
    assert_eq!(ended.reason, EndReason::Eof);

    drop(serving);
    assert!(VsockStream::connect_timeout(vsock_addr, Duration::from_millis(200)).is_err());

    // TCP -> vsock
    let Some(vsock_server) = bind_loopback_vsock() else {
        return;
    };
    let vsock_to = vsock_server.local_addr().unwrap();
    thread::spawn(move || shout(vsock_server.accept().unwrap().0));
    let tcp_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp_from = tcp_listener.local_addr().unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    let _serving = tcp::serve(
        tcp_listener,
        Config::new().max_connections(16),
        move |connection| {
            let done_tx = done_tx.clone();
            connection
                .on_end(move |ended| {
                    let _ = done_tx.send(ended);
                })
                .join(VsockStream::connect(vsock_to).unwrap());
        },
    )
    .unwrap();

    let mut client = TcpStream::connect(tcp_from).unwrap();
    client.write_all(b"hello vsock").unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    let mut reply = String::new();
    client.read_to_string(&mut reply).unwrap();
    assert_eq!(reply, "HELLO VSOCK!");
    let ended = done_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(ended.sent, 11);
    assert_eq!(ended.received, 12);
    assert_eq!(ended.reason, EndReason::Eof);

    // Refused connection error kind check.
    let refused = VsockStream::connect_timeout(vsock_addr, Duration::from_millis(200)).unwrap_err();
    assert_ne!(refused.kind(), ErrorKind::WouldBlock);
}

/// Exercises `AF_VSOCK` parity: `vsock` <-> `UnixStream`, `vsock` <-> `vsock`,
/// `Bridge` with `VsockStream`, `VsockStream` timeouts & addresses, `prepend`,
/// `max_bytes`, `close`, and `Handle::stop` escalating `drain(None)`.
#[test]
fn vsock_supports_unix_vsock_bridge_timeouts_limits_and_handle() {
    let Some(listener) = bind_loopback_vsock() else {
        return;
    };
    let vaddr = listener.local_addr().unwrap();
    assert_eq!(vaddr.cid, CID_LOCAL);
    assert_ne!(vaddr.port, 0);

    // 1. Direct `VsockStream` timeout errors, real read timeout, and local/peer addr.
    let accept_t = thread::spawn(move || {
        let (peer, peer_addr) = listener.accept().unwrap();
        assert_eq!(peer.local_addr().unwrap(), vaddr);
        assert_eq!(peer.peer_addr().unwrap(), peer_addr);
        thread::sleep(Duration::from_millis(120));
        drop(peer);
    });
    let mut client = VsockStream::connect(vaddr).unwrap();
    assert_eq!(client.peer_addr().unwrap(), vaddr);
    assert_eq!(
        client
            .set_read_timeout(Some(Duration::ZERO))
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        client
            .set_write_timeout(Some(Duration::ZERO))
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    client
        .set_read_timeout(Some(Duration::from_millis(30)))
        .unwrap();
    let err = client.read(&mut [0u8; 8]).unwrap_err();
    assert!(
        matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
        "unexpected timeout error: {err:?}"
    );
    accept_t.join().unwrap();

    // 2. `vsock::serve` -> Unix socket with `prepend` + `prepend_to_client`,
    //    `max_bytes`, `close`, and `Handle::stop` escalating `drain(None)`.
    let dir = SocketDir::new("vsock", "unix");
    let unix_path = dir.join("backend.sock");
    let unix_srv = UnixListener::bind(&unix_path).unwrap();
    let unix_path_bg = unix_path.clone();
    thread::spawn(move || {
        if let Ok((stream, _)) = unix_srv.accept() {
            shout(stream);
        }
    });

    let Some(v_listener) = bind_loopback_vsock() else {
        return;
    };
    let serve_addr = v_listener.local_addr().unwrap();
    let (ended_tx, ended_rx) = mpsc::channel();
    let (held_tx, held_rx) = mpsc::channel();
    let serving = vsock::serve(
        v_listener,
        Config::new().max_connections(16),
        move |connection| {
            let id = connection.number();
            let ended_tx = ended_tx.clone();
            match id {
                1 => {
                    let dest = UnixStream::connect(&unix_path_bg).unwrap();
                    connection
                        .prepend(b"pre:")
                        .prepend_to_client(b"HEAD:")
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(dest);
                }
                2 => {
                    let (dest, peer) = UnixStream::pair().unwrap();
                    let _ = held_tx.send(peer);
                    connection
                        .max_bytes(5)
                        .on_end(move |e| {
                            let _ = ended_tx.send((id, e));
                        })
                        .join(dest);
                }
                _ => {
                    let (dest, peer) = UnixStream::pair().unwrap();
                    let _ = held_tx.send(peer);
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

    // Conn 1: vsock <-> Unix with symmetric prepends
    let mut c1 = VsockStream::connect(serve_addr).unwrap();
    c1.write_all(b"body").unwrap();
    c1.shutdown(Shutdown::Write).unwrap();
    let mut reply = String::new();
    c1.read_to_string(&mut reply).unwrap();
    assert_eq!(reply, "HEAD:PRE:BODY!");
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (id, e.reason, e.sent, e.received),
        (1, EndReason::Eof, 8, 14)
    );

    // Conn 2: `max_bytes(5)`
    let mut c2 = VsockStream::connect(serve_addr).unwrap();
    let mut p2 = held_rx.recv_timeout(PATIENCE).unwrap();
    c2.write_all(b"0123456789").unwrap();
    let mut got2 = Vec::new();
    p2.read_to_end(&mut got2).unwrap();
    assert_eq!(got2, b"01234");
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!((id, e.reason, e.sent), (2, EndReason::MaxBytes, 5));

    // Conn 3 & 4: close #3, then escalate unbounded drain on #4
    let _c3 = VsockStream::connect(serve_addr).unwrap();
    let _p3 = held_rx.recv_timeout(PATIENCE).unwrap();
    let _c4 = VsockStream::connect(serve_addr).unwrap();
    let _p4 = held_rx.recv_timeout(PATIENCE).unwrap();
    serving.close(3);
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!((id, e.reason), (3, EndReason::Closed));

    let draining = thread::spawn(move || serving.drain(None));
    thread::sleep(Duration::from_millis(25));
    let started = Instant::now();
    handle.stop();
    let stats = draining.join().unwrap();
    assert!(started.elapsed() < PATIENCE);
    assert_eq!(stats.active, 0);
    let (id, e) = ended_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!((id, e.reason), (4, EndReason::Stopped));

    // 3. `Bridge` wiring `VsockStream` <-> `VsockStream`.
    let Some(vs_a) = bind_loopback_vsock() else {
        return;
    };
    let Some(vs_b) = bind_loopback_vsock() else {
        return;
    };
    let addr_a = vs_a.local_addr().unwrap();
    let addr_b = vs_b.local_addr().unwrap();

    let server_b = thread::spawn(move || {
        let (stream, _) = vs_b.accept().unwrap();
        shout(stream);
    });
    let accept_a = thread::spawn(move || vs_a.accept().unwrap().0);

    let mut client_a = VsockStream::connect(addr_a).unwrap();
    let inside_a = accept_a.join().unwrap();
    let toward_b = VsockStream::connect(addr_b).unwrap();

    let bridge = Bridge::new(Config::new().max_connections(4)).unwrap();
    let (b_tx, b_rx) = mpsc::channel();
    bridge
        .pair(inside_a, toward_b)
        .on_end(move |e| {
            let _ = b_tx.send(e);
        })
        .join()
        .unwrap();

    client_a.write_all(b"vsock-bridge").unwrap();
    client_a.shutdown(Shutdown::Write).unwrap();
    let mut reply = String::new();
    client_a.read_to_string(&mut reply).unwrap();
    assert_eq!(reply, "VSOCK-BRIDGE!");
    server_b.join().unwrap();
    let ended = b_rx.recv_timeout(PATIENCE).unwrap();
    assert_eq!(
        (ended.reason, ended.sent, ended.received),
        (EndReason::Eof, 12, 13)
    );
    assert_eq!(bridge.drain(Some(PATIENCE)).active, 0);
}
