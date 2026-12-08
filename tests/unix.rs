//! Each test serves a real Unix socket in a folder of its own, or joins a
//! connection to one.

use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use wire::{Config, tcp, unix};

/// Longer than anything here takes, so that a failure is not a hang.
const PATIENCE: Duration = Duration::from_secs(5);

/// An empty folder for the sockets of one test.
fn folder(name: &str) -> PathBuf {
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("unix-{name}"));
    let _ = fs::remove_dir_all(&folder);
    fs::create_dir_all(&folder).unwrap();
    folder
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
