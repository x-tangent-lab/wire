//! The `port-forward` command: listens at each address that its
//! description names, and carries each connection to the address that the
//! description names for it.

use std::collections::BTreeMap;
use std::env;
use std::error::Error;
use std::ffi::OsString;
use std::fs;
use std::io::{self, Write};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs, UdpSocket};
use std::os::unix::fs::FileTypeExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::thread;
use std::time::Duration;

use port_forward::{Connection, Serving, Stream, tcp, udp, unix};
use serde::{Deserialize, Deserializer};

/// What the command is given.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Serve {
    /// What to carry, each from one address to another, under a name.
    forwards: BTreeMap<String, Forward>,
}

/// One address to listen on, and where its connections are carried to.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Forward {
    /// Where to listen: an address, where the system chooses the port when
    /// it is 0, or the path of a Unix socket.
    listen: Place,
    /// Where each connection is carried to: an address or a name, a colon
    /// and a port, or the path of a Unix socket. A name is looked up for
    /// each connection.
    to: Place,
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

/// One end of a forward, as a description writes it.
#[derive(Clone)]
enum Place {
    /// The path of a Unix socket, which starts with `/` or with `.`.
    Path(PathBuf),
    /// Anything else, which is to be a host, a colon and a port.
    Address(String),
}

impl<'de> Deserialize<'de> for Place {
    fn deserialize<D: Deserializer<'de>>(data: D) -> Result<Place, D::Error> {
        let (text, written) = cli_support::written(data)?;
        if !text.starts_with(['/', '.']) {
            return Ok(Place::Address(text));
        }
        // The path of a socket that does not start at the root starts
        // where it was written, so that a file can be moved with its
        // sockets. It is kept without the `.` that such a path starts with.
        let path = written.map_or_else(|| PathBuf::from(&text), |folder| folder.join(&text));
        Ok(Place::Path(path.components().collect()))
    }
}

/// What is carried.
#[derive(Deserialize, Default, Clone, Copy)]
#[serde(rename_all = "kebab-case")]
enum Protocol {
    #[default]
    Tcp,
    Udp,
}

/// The number of connections at once of a forward that names none.
fn many() -> usize {
    1024
}

/// The limit on connecting of a forward that names none.
const CONNECT_LIMIT: Duration = Duration::from_secs(10);

/// The quiet time of a forward of UDP that names none: the shortest that a
/// connection of UDP should be kept for, by RFC 4787. A connection of TCP
/// has an end of its own, and no quiet time unless the forward names one.
const IDLE: Duration = Duration::from_secs(120);

fn main() -> ExitCode {
    let failure = match cli_support::chain("port-forward", &["serve"], env::args_os().skip(1)) {
        Ok((_, chain)) => match start(&chain) {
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

/// Starts to serve what a chain describes, all of it or none, and says
/// where it listens.
fn start(chain: &[OsString]) -> Result<Vec<Serving>, Box<dyn Error>> {
    let Serve { forwards } = cli_support::described(chain)?;
    if forwards.is_empty() {
        return Err("`forwards` is empty".into());
    }
    // Every forward is checked before any is served.
    for (name, forward) in &forwards {
        let wrong = |what: String| format!("`forwards.{name}`: {what}");
        let Forward { listen, to, .. } = forward;
        let datagrams = matches!(forward.protocol, Protocol::Udp);
        if let Place::Address(to) = to
            && !names_a_port(to)
        {
            let takes = "is not the path of a Unix socket, nor a host, a colon and a port";
            return Err(wrong(format!("`to` is `{to}`, which {takes}")).into());
        }
        if datagrams && forward.connect_limit.is_some() {
            return Err(wrong("`connect_limit` is for TCP".into()).into());
        }
        if datagrams && matches!((listen, to), (Place::Path(_), _) | (_, Place::Path(_))) {
            let stream = "a Unix socket carries a stream here, which UDP is not";
            return Err(wrong(stream.into()).into());
        }
    }
    // Every address is taken before any is served, so that the command
    // serves all that it is given or none of it.
    let taken = forwards.into_values().map(Taken::new);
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

/// A forward whose place to listen at is taken, and not served yet.
enum Taken {
    Tcp(TcpListener, Forward),
    Udp(UdpSocket, Forward),
    Unix(UnixListener, Forward),
}

impl Taken {
    /// Takes the place that a forward listens at.
    fn new(forward: Forward) -> Result<Taken, String> {
        Ok(match (forward.listen.clone(), forward.protocol) {
            (Place::Path(path), _) => {
                let taken = |error: io::Error| format!("{}: {error}", path.display());
                Taken::Unix(listen_at(&path).map_err(taken)?, forward)
            }
            (Place::Address(written), protocol) => {
                let listen: SocketAddr = written
                    .parse()
                    .map_err(|error| format!("`listen` is `{written}`: {error}"))?;
                let taken = |error: io::Error| format!("{listen}: {error}");
                match protocol {
                    Protocol::Tcp => Taken::Tcp(TcpListener::bind(listen).map_err(taken)?, forward),
                    Protocol::Udp => Taken::Udp(UdpSocket::bind(listen).map_err(taken)?, forward),
                }
            }
        })
    }

    /// Says where the forward listens, and starts to serve it. The place
    /// as it is served names the forward on each of its lines.
    fn serve(self) -> io::Result<Serving> {
        match self {
            Taken::Tcp(listener, forward) => {
                let limit = forward.connect_limit.unwrap_or(CONNECT_LIMIT);
                let from = listener.local_addr()?.to_string();
                say(&format!("listening on {from}"));
                let to = forward.to;
                let each = move |connection: tcp::Connection<'_>| {
                    carry(connection, &from, &to, limit);
                };
                tcp::serve(listener, forward.max_connections, forward.idle, each)
            }
            Taken::Unix(listener, forward) => {
                let limit = forward.connect_limit.unwrap_or(CONNECT_LIMIT);
                let Place::Path(from) = forward.listen else {
                    return Err(io::Error::other("a Unix socket listens at a path"));
                };
                let from = from.display().to_string();
                say(&format!("listening on {from}"));
                let to = forward.to;
                let each = move |connection: unix::Connection<'_>| {
                    carry(connection, &from, &to, limit);
                };
                unix::serve(listener, forward.max_connections, forward.idle, each)
            }
            Taken::Udp(socket, forward) => {
                let from = format!("{}/udp", socket.local_addr()?);
                say(&format!("listening on {from}"));
                let idle = forward.idle.unwrap_or(IDLE);
                let to = forward.to;
                let each = move |connection: udp::Connection<'_>| {
                    let number = connection.number();
                    // A file whose datagrams go to a path was refused.
                    let reached = match &to {
                        Place::Address(to) => toward(to),
                        Place::Path(_) => Err(io::ErrorKind::Unsupported.into()),
                    };
                    match reached {
                        Ok(reached) => carried(&from, number, || connection.join(reached)),
                        Err(error) => say(&format!("{from} {number} unreachable: {error}")),
                    }
                };
                udp::serve(socket, forward.max_connections, idle, each)
            }
        }
    }
}

/// Listens at the path of a Unix socket. A socket that is there and that
/// nothing listens at any more is one that an earlier command left: it is
/// removed first. Anything else that is there is not touched.
fn listen_at(path: &Path) -> io::Result<UnixListener> {
    let left = fs::symlink_metadata(path).is_ok_and(|found| found.file_type().is_socket());
    let refused = |error: io::Error| error.kind() == io::ErrorKind::ConnectionRefused;
    if left && UnixStream::connect(path).is_err_and(refused) {
        fs::remove_file(path)?;
    }
    UnixListener::bind(path)
}

/// Opens the other side of a connection of a stream, joins the two, and
/// says what happened.
fn carry<C: Stream>(connection: Connection<'_, C>, from: &str, to: &Place, limit: Duration) {
    let number = connection.number();
    let joined = match to {
        Place::Address(to) => {
            reach(to, limit).map(|reached| carried(from, number, || connection.join(reached)))
        }
        Place::Path(to) => UnixStream::connect(to)
            .map(|reached| carried(from, number, || connection.join(reached))),
    };
    if let Err(error) = joined {
        say(&format!("{from} {number} unreachable: {error}"));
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
