//! The `port-forward` command: listens at the address that a file names, and
//! carries each connection to the address that the file names for it.

use std::env;
use std::error::Error;
use std::io::{self, Write};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::Path;
use std::process::ExitCode;
use std::thread;
use std::time::Duration;

use port_forward::{Serving, tcp, udp};
use serde::Deserialize;

/// What a file describes.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Serve {
    /// The address to listen on. With port 0, the system chooses a free one.
    listen: SocketAddr,
    /// The address that each connection is carried to.
    to: SocketAddr,
    #[serde(default)]
    protocol: Protocol,
    /// How many connections are carried at the same time.
    #[serde(default = "many")]
    max_connections: usize,
    /// For TCP, how long the other address may take to accept a connection.
    #[serde(default, with = "humantime_serde")]
    connect_limit: Option<Duration>,
    /// How long a connection may be quiet before it ends.
    #[serde(default, with = "humantime_serde")]
    idle: Option<Duration>,
}

/// What is carried.
#[derive(Deserialize, Default, Clone, Copy)]
#[serde(rename_all = "kebab-case")]
enum Protocol {
    #[default]
    Tcp,
    Udp,
}

/// The number of connections at once of a file that names none.
fn many() -> usize {
    1024
}

/// The limit on connecting of a file that names none.
const CONNECT_LIMIT: Duration = Duration::from_secs(10);

/// The quiet time of a file for UDP that names none: the shortest that a
/// connection of UDP should be kept for, by RFC 4787. A connection of TCP
/// has an end of its own, and no quiet time unless the file names one.
const IDLE: Duration = Duration::from_secs(120);

fn main() -> ExitCode {
    let failure = match cli_support::file("port-forward", "serve", env::args_os().skip(1)) {
        Ok(file) => match start(&file) {
            // The connections are carried on other threads, until the
            // command is killed.
            Ok(_serving) => loop {
                thread::park();
            },
            Err(error) => error.to_string(),
        },
        Err(usage) => usage,
    };
    eprintln!("port-forward: {failure}");
    ExitCode::FAILURE
}

/// Starts to serve what a file describes, and says where it listens.
fn start(file: &Path) -> Result<Serving, Box<dyn Error>> {
    let serve: Serve = cli_support::read(file)?;
    let Serve { listen, to, .. } = serve;
    let taken = |error: io::Error| format!("{listen}: {error}");
    let misplaced = |key: &str, of: &str| format!("{}: `{key}` is for {of}", file.display());
    let serving = match (serve.protocol, serve.connect_limit, serve.idle) {
        (Protocol::Tcp, limit, idle) => {
            let limit = limit.unwrap_or(CONNECT_LIMIT);
            let listener = TcpListener::bind(listen).map_err(taken)?;
            say(&format!("listening on {}", listener.local_addr()?));
            tcp::serve(listener, serve.max_connections, idle, move |connection| {
                let number = connection.number();
                match TcpStream::connect_timeout(&to, limit) {
                    Ok(reached) => carried(number, || connection.join(reached)),
                    Err(error) => say(&format!("{number} unreachable: {error}")),
                }
            })?
        }
        (Protocol::Udp, None, idle) => {
            let socket = UdpSocket::bind(listen).map_err(taken)?;
            say(&format!("listening on {}", socket.local_addr()?));
            let idle = idle.unwrap_or(IDLE);
            udp::serve(socket, serve.max_connections, idle, move |connection| {
                let number = connection.number();
                match toward(to) {
                    Ok(reached) => carried(number, || connection.join(reached)),
                    Err(error) => say(&format!("{number} unreachable: {error}")),
                }
            })?
        }
        (Protocol::Udp, Some(_), _) => return Err(misplaced("connect_limit", "TCP").into()),
    };
    Ok(serving)
}

/// Says that a connection is joined, carries it with `join`, and says what
/// it carried each way once it has ended.
fn carried(number: u64, join: impl FnOnce() -> (u64, u64)) {
    say(&format!("{number} joined"));
    let (sent, received) = join();
    say(&format!("{number} ended sent {sent} received {received}"));
}

/// A UDP socket that is connected to this address.
fn toward(to: SocketAddr) -> io::Result<UdpSocket> {
    let anywhere: SocketAddr = match to {
        SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
        SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
    };
    let socket = UdpSocket::bind(anywhere)?;
    socket.connect(to)?;
    Ok(socket)
}

/// Prints one line. A reader that has left is not an error.
fn say(line: &str) {
    let _ = writeln!(io::stdout(), "{line}");
}
