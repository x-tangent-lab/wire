//! The `port-forward` command, run as a user runs it: what it prints for each
//! connection, and what it refuses to serve.

use std::fs;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::thread;

use test_support::trial::{self, Trial};

/// Starts the command on a file that holds this text.
fn start(name: &str, text: &str) -> Trial {
    let file = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("command-{name}.toml"));
    fs::write(&file, text).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_port-forward"));
    trial::start(command.arg("serve").arg(&file)).unwrap()
}

/// The command says where it listens, which a file may leave to the system,
/// then when each connection is joined to the other address, and what it
/// carried each way when it ends. A connection that finds nothing at the
/// other address is said too.
#[test]
fn it_says_where_it_listens_and_what_each_connection_carried() {
    // A server that sends back in upper case the first bytes it receives,
    // and one byte more, so that the two ways carry different amounts.
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let to = server.local_addr().unwrap();
    let serving = thread::spawn(move || {
        let (mut connection, _) = server.accept().unwrap();
        let mut bytes = [0u8; 16];
        let count = connection.read(&mut bytes).unwrap();
        connection
            .write_all(&bytes[..count].to_ascii_uppercase())
            .unwrap();
        connection.write_all(b"!").unwrap();
        // The server listens no more once this returns.
    });
    let file = format!("listen = \"127.0.0.1:0\"\nto = \"{to}\"\n");
    let forward = start("carried", &file);
    let line = || forward.line().expect("a line");

    let listening = line();
    let from = listening.strip_prefix("listening on ").expect("where");
    let from: SocketAddr = from.parse().unwrap();
    assert_ne!(from.port(), 0);

    let mut client = TcpStream::connect(from).unwrap();
    client.write_all(b"ping").unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    let mut answer = String::new();
    client.read_to_string(&mut answer).unwrap();
    assert_eq!(answer, "PING!");
    assert_eq!(line(), "1 joined");
    assert_eq!(line(), "1 ended sent 4 received 5");

    // Nothing listens at the other address any more.
    serving.join().unwrap();
    let mut client = TcpStream::connect(from).unwrap();
    assert_eq!(client.read(&mut [0u8; 8]).unwrap_or(0), 0);
    assert!(line().starts_with("2 unreachable: "));
}

/// A key that the description does not have, an address that is not one,
/// and an address that is taken each end the command. It says what is
/// wrong, and has served nothing.
#[test]
fn a_file_that_is_wrong_serves_nothing_and_says_what_is_wrong() {
    let holder = TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = holder.local_addr().unwrap();
    let free = "listen = \"127.0.0.1:0\"";
    let to = "to = \"127.0.0.1:9\"";
    for (name, text, said) in [
        ("key", format!("{free}\n{to}\nmax = 3\n"), "`max`"),
        (
            "address",
            format!("{free}\nto = \"example.com\"\n"),
            "invalid socket address",
        ),
        (
            "taken",
            format!("listen = \"{taken}\"\n{to}\n"),
            &taken.to_string(),
        ),
    ] {
        let forward = start(name, &text);
        assert_eq!(forward.line(), None, "{name}");
        let (status, complaint) = forward.ended().expect("the command ends");
        assert_eq!(status, Some(1), "{name}");
        assert!(complaint.contains(said), "{name}: {complaint}");
    }
}
