//! The `port-forward` command: listens at each address that a file names,
//! and carries each connection to the address that the file names for it.

use std::env;
use std::error::Error;
use std::io::{self, Write};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs, UdpSocket};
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
    /// What to carry, each from one address to another.
    forwards: Vec<Forward>,
}

/// One address to listen on, and where its connections are carried to.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Forward {
    /// The address to listen on. With port 0, the system chooses a free one.
    listen: SocketAddr,
    /// Where each connection is carried to: an address or a name, a colon
    /// and a port. A name is looked up for each connection.
    to: String,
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

/// Starts to serve what a file describes, all of it or none, and says
/// where it listens.
fn start(file: &Path) -> Result<Vec<Serving>, Box<dyn Error>> {
    let Serve { forwards } = cli_support::read(file)?;
    let wrong = |what: String| format!("{}: {what}", file.display());
    if forwards.is_empty() {
        return Err(wrong("`forwards` is empty".into()).into());
    }
    // Every forward is checked before any is served.
    for forward in &forwards {
        let Forward { to, protocol, .. } = forward;
        if !names_a_port(to) {
            let takes = "is not an address or a name, a colon and a port";
            return Err(wrong(format!("`to` is `{to}`, which {takes}")).into());
        }
        if matches!(protocol, Protocol::Udp) && forward.connect_limit.is_some() {
            return Err(wrong("`connect_limit` is for TCP".into()).into());
        }
    }
    // Every address is taken before any is served, so that the command
    // serves all of the file or none of it.
    let taken = forwards.into_iter().map(Taken::new);
    let taken = taken.collect::<Result<Vec<Taken>, String>>()?;
    Ok(taken
        .into_iter()
        .map(Taken::serve)
        .collect::<io::Result<_>>()?)
}

/// Whether a text ends with a colon and a port from 1 to 65535, after
/// something that may be a host.
fn names_a_port(to: &str) -> bool {
    let port = to.rsplit_once(':').filter(|(host, _)| !host.is_empty());
    port.is_some_and(|(_, port)| port.parse::<u16>().is_ok_and(|port| port != 0))
}

/// A forward whose address to listen on is taken, and not served yet.
enum Taken {
    Tcp(TcpListener, Forward),
    Udp(UdpSocket, Forward),
}

impl Taken {
    /// Takes the address that a forward listens on.
    fn new(forward: Forward) -> Result<Taken, String> {
        let listen = forward.listen;
        let taken = |error: io::Error| format!("{listen}: {error}");
        Ok(match forward.protocol {
            Protocol::Tcp => Taken::Tcp(TcpListener::bind(listen).map_err(taken)?, forward),
            Protocol::Udp => Taken::Udp(UdpSocket::bind(listen).map_err(taken)?, forward),
        })
    }

    /// Says where the forward listens, and starts to serve it. The address
    /// as it is served names the forward on each of its lines.
    fn serve(self) -> io::Result<Serving> {
        match self {
            Taken::Tcp(listener, forward) => {
                let Forward { to, .. } = forward;
                let limit = forward.connect_limit.unwrap_or(CONNECT_LIMIT);
                let from = listener.local_addr()?.to_string();
                say(&format!("listening on {from}"));
                let each = move |connection: tcp::Connection<'_>| {
                    let number = connection.number();
                    match reach(&to, limit) {
                        Ok(reached) => carried(&from, number, || connection.join(reached)),
                        Err(error) => say(&format!("{from} {number} unreachable: {error}")),
                    }
                };
                tcp::serve(listener, forward.max_connections, forward.idle, each)
            }
            Taken::Udp(socket, forward) => {
                let Forward { to, .. } = forward;
                let from = format!("{}/udp", socket.local_addr()?);
                say(&format!("listening on {from}"));
                let idle = forward.idle.unwrap_or(IDLE);
                let each = move |connection: udp::Connection<'_>| {
                    let number = connection.number();
                    match toward(&to) {
                        Ok(reached) => carried(&from, number, || connection.join(reached)),
                        Err(error) => say(&format!("{from} {number} unreachable: {error}")),
                    }
                };
                udp::serve(socket, forward.max_connections, idle, each)
            }
        }
    }
}

/// Says that a connection is joined, carries it with `join`, and says what
/// it carried each way once it has ended.
fn carried(from: &str, number: u64, join: impl FnOnce() -> (u64, u64)) {
    say(&format!("{from} {number} joined"));
    let (sent, received) = join();
    say(&format!(
        "{from} {number} ended sent {sent} received {received}"
    ));
}

/// Connects to the first address of `to` that accepts within `limit`. A
/// name is looked up now, so that it is followed when it changes.
fn reach(to: &str, limit: Duration) -> io::Result<TcpStream> {
    let mut refused = io::Error::new(io::ErrorKind::NotFound, "the name has no address");
    for address in to.to_socket_addrs()? {
        match TcpStream::connect_timeout(&address, limit) {
            Ok(reached) => return Ok(reached),
            Err(error) => refused = error,
        }
    }
    Err(refused)
}

/// A UDP socket that is connected to the first address of `to`. A name is
/// looked up now.
fn toward(to: &str) -> io::Result<UdpSocket> {
    let nowhere = || io::Error::new(io::ErrorKind::NotFound, "the name has no address");
    let to = to.to_socket_addrs()?.next().ok_or_else(nowhere)?;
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
