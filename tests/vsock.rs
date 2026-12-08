//! Linux `AF_VSOCK` stream tests: address parsing and real loopback vsock
//! forwarding (vsock <-> TCP and clean stop).

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::fd::OwnedFd;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use wire::vsock::{self, Addr, CID_ANY, CID_HOST, CID_LOCAL, PORT_ANY, VsockListener, VsockStream};
use wire::{Config, EndReason, tcp};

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
            if std::env::var_os("CI").is_some() {
                panic!("vsock_loopback is required in CI: {err}");
            }
            // Skip gracefully on local kernels without vsock_loopback loaded.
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
