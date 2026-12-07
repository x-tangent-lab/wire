//! The `wire` command: listens at each address that its configuration names,
//! and carries each connection to the address named for it, until
//! interrupted or terminated.

use std::collections::BTreeMap;
use std::env;
use std::error::Error;
use std::fs;
use std::io::{self, Write};
use std::mem;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs, UdpSocket};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::ptr;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use clic::{Clic, Outcome, ParseOptions, Written};
use rustix::io::Errno;
use wire::{Connection, Serving, Stream, tcp, udp, unix};

/// Serve sockets and forward each connection to another address.
#[derive(Clic)]
#[clic(name = "wire", version, overrides = "both")]
struct Serve {
    /// Named forwards, each mapping a listening place to a destination.
    #[clic(non_empty)]
    forwards: BTreeMap<String, Forward>,
}

/// One address to listen on, and where its connections are carried to.
#[derive(Clic)]
struct Forward {
    /// Where to listen: an IP address with a port (0 chooses a free port),
    /// or the path of a Unix socket starting with `/` or `.`.
    listen: Written,
    /// Where each connection is carried to: an IPv4 address, bracketed IPv6
    /// address, or host name with a port, or the path of a Unix socket.
    to: Written,
    /// Protocol for an IP listening address (`tcp` or `udp`).
    #[clic(default = Protocol::Tcp)]
    protocol: Protocol,
    /// Maximum number of connections carried at the same time.
    #[clic(default = 1024)]
    max_connections: usize,
    /// For TCP, how long the destination may take to accept a connection
    /// (default `10s`).
    connect_limit: Option<Span>,
    /// How long a connection may be quiet before it ends (default `2m` for
    /// UDP, none for streams).
    idle: Option<Span>,
}

/// A human-readable duration, such as `"300ms"`, `"10s"`, or `"2m"`.
#[derive(Clone, Copy)]
struct Span(Duration);

impl FromStr for Span {
    type Err = humantime::DurationError;

    fn from_str(text: &str) -> Result<Span, Self::Err> {
        humantime::parse_duration(text).map(Span)
    }
}

clic::impl_value_from_str!(Span, "duration");

/// One end of a forward, classified as a Unix socket path or a network
/// address.
#[derive(Clone)]
enum Place {
    /// The path of a Unix socket, which starts with `/` or with `.`.
    Path(PathBuf),
    /// Anything else, which is to be a host, a colon and a port.
    Address(String),
}

impl Place {
    fn from_written(written: &Written) -> Place {
        if !written.text.starts_with(['/', '.']) {
            return Place::Address(written.text.clone());
        }
        // A path that does not start at the root starts where it was written,
        // so that a config file can be moved with its sockets. Collecting
        // components strips any leading `.`.
        let path = written.resolve();
        Place::Path(path.components().collect())
    }
}

/// What is carried.
#[derive(Clic, Clone, Copy)]
enum Protocol {
    Tcp,
    Udp,
}

/// The limit on connecting of a forward that names none.
const CONNECT_LIMIT: Duration = Duration::from_secs(10);

/// The quiet time of a forward of UDP that names none: the shortest that a
/// connection of UDP should be kept for, by RFC 4787. A connection of TCP
/// has an end of its own, and no quiet time unless the forward names one.
const IDLE: Duration = Duration::from_secs(120);

fn main() -> ExitCode {
    let parsed = match Serve::parse_with(
        env::args_os().skip(1),
        env::vars_os(),
        ParseOptions::default(),
    ) {
        Ok(Outcome::Run(parsed)) => parsed,
        Ok(Outcome::Exit { stdout, code }) => {
            let _ = io::stdout().write_all(stdout.as_bytes());
            let _ = io::stdout().flush();
            return ExitCode::from(code);
        }
        Err(error) => {
            eprintln!("wire: {error}");
            return ExitCode::from(error.exit_code());
        }
    };
    for warning in &parsed.warnings {
        eprintln!("wire: {warning}");
    }
    // Block SIGINT and SIGTERM before any serving thread is spawned so every
    // thread inherits the mask and this thread catches them via `signalfd`.
    let signals = match watch_stop_signals() {
        Ok(fd) => fd,
        Err(error) => {
            eprintln!("wire: {error}");
            return ExitCode::FAILURE;
        }
    };
    let running = match start(parsed.value) {
        Ok(running) => running,
        Err(error) => {
            eprintln!("wire: {error}");
            return ExitCode::FAILURE;
        }
    };
    wait_for_signal(&signals);
    // Drop the servings before the socket files so every listener closes and
    // every active connection ends and prints its counts first.
    drop(running);
    ExitCode::SUCCESS
}

/// Active servings and the Unix socket files created for them.
///
/// Field order matters: `_servings` drop before `_sockets`.
struct Running {
    _servings: Vec<Serving>,
    _sockets: Vec<SocketFile>,
}

/// A Unix socket file created by this command, removed on drop only if the
/// path still points to the same inode.
struct SocketFile {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl Drop for SocketFile {
    fn drop(&mut self) {
        if let Ok(meta) = fs::symlink_metadata(&self.path)
            && (meta.dev(), meta.ino()) == (self.dev, self.ino)
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

/// A validated forward ready to bind and serve.
struct Checked {
    listen: Listen,
    to: Place,
    protocol: Protocol,
    max_connections: usize,
    connect_limit: Option<Duration>,
    idle: Option<Duration>,
}

enum Listen {
    Path(PathBuf),
    Address(SocketAddr),
}

/// Starts to serve every configured forward, all of it or none, and prints
/// where each listens.
fn start(serve: Serve) -> Result<Running, Box<dyn Error>> {
    // Every forward is checked before any place is taken.
    let mut checked = Vec::with_capacity(serve.forwards.len());
    for (name, forward) in serve.forwards {
        let wrong = |what: String| format!("`forwards.{name}`: {what}");
        let listen_place = Place::from_written(&forward.listen);
        let to = Place::from_written(&forward.to);
        let datagrams = matches!(forward.protocol, Protocol::Udp);
        if let Place::Address(to) = &to
            && !names_a_port(to)
        {
            let takes = "is not the path of a Unix socket, nor a host, a colon and a port";
            return Err(wrong(format!("`to` is `{to}`, which {takes}")).into());
        }
        if datagrams && forward.connect_limit.is_some() {
            return Err(wrong("`connect_limit` is for TCP".into()).into());
        }
        if datagrams
            && matches!(
                (&listen_place, &to),
                (Place::Path(_), _) | (_, Place::Path(_))
            )
        {
            let stream = "a Unix socket carries a stream here, which UDP is not";
            return Err(wrong(stream.into()).into());
        }
        let listen = match listen_place {
            Place::Path(path) => Listen::Path(path),
            Place::Address(written) => {
                let addr: SocketAddr = written
                    .parse()
                    .map_err(|error| wrong(format!("`listen` is `{written}`: {error}")))?;
                Listen::Address(addr)
            }
        };
        checked.push(Checked {
            listen,
            to,
            protocol: forward.protocol,
            max_connections: forward.max_connections,
            connect_limit: forward.connect_limit.map(|s| s.0),
            idle: forward.idle.map(|s| s.0),
        });
    }
    // Every address is taken before any is served, so that the command
    // serves all that it is given or none of it.
    let taken = checked
        .into_iter()
        .map(Taken::new)
        .collect::<Result<Vec<Taken>, String>>()?;
    let mut running = Running {
        _servings: Vec::with_capacity(taken.len()),
        _sockets: Vec::new(),
    };
    for item in taken {
        let (serving, socket) = item.serve()?;
        running._servings.push(serving);
        if let Some(socket) = socket {
            running._sockets.push(socket);
        }
    }
    Ok(running)
}

/// Whether a text is a host (IPv4, bracketed IPv6, or name), a colon, and a
/// port from 1 to 65535.
fn names_a_port(to: &str) -> bool {
    let Some((host, port)) = to.rsplit_once(':') else {
        return false;
    };
    if !port.parse::<u16>().is_ok_and(|port| port != 0) || host.is_empty() {
        return false;
    }
    if let Some(inner) = host.strip_prefix('[') {
        inner
            .strip_suffix(']')
            .is_some_and(|addr| addr.parse::<Ipv6Addr>().is_ok())
    } else {
        !host.contains([':', '[', ']'])
    }
}

/// A forward whose place to listen at is taken, and not served yet.
enum Taken {
    Tcp(TcpListener, Checked),
    Udp(UdpSocket, Checked),
    Unix(UnixListener, SocketFile, Checked),
}

impl Taken {
    /// Takes the place that a forward listens at.
    fn new(checked: Checked) -> Result<Taken, String> {
        Ok(match checked.listen {
            Listen::Path(ref path) => {
                let taken = |error: io::Error| format!("{}: {error}", path.display());
                let (listener, file) = listen_at(path).map_err(taken)?;
                Taken::Unix(listener, file, checked)
            }
            Listen::Address(addr) => {
                let taken = |error: io::Error| format!("{addr}: {error}");
                match checked.protocol {
                    Protocol::Tcp => Taken::Tcp(TcpListener::bind(addr).map_err(taken)?, checked),
                    Protocol::Udp => Taken::Udp(UdpSocket::bind(addr).map_err(taken)?, checked),
                }
            }
        })
    }

    /// Says where the forward listens, and starts to serve it. The place
    /// as it is served names the forward on each of its lines.
    fn serve(self) -> io::Result<(Serving, Option<SocketFile>)> {
        match self {
            Taken::Tcp(listener, forward) => {
                let limit = forward.connect_limit.unwrap_or(CONNECT_LIMIT);
                let from: Arc<str> = listener.local_addr()?.to_string().into();
                say(&format!("listening on {from}"));
                let to = forward.to;
                let each = move |connection: tcp::Connection| {
                    carry(connection, &from, &to, limit);
                };
                Ok((
                    tcp::serve(listener, forward.max_connections, forward.idle, each)?,
                    None,
                ))
            }
            Taken::Unix(listener, file, forward) => {
                let limit = forward.connect_limit.unwrap_or(CONNECT_LIMIT);
                let from: Arc<str> = file.path.display().to_string().into();
                say(&format!("listening on {from}"));
                let to = forward.to;
                let each = move |connection: unix::Connection| {
                    carry(connection, &from, &to, limit);
                };
                Ok((
                    unix::serve(listener, forward.max_connections, forward.idle, each)?,
                    Some(file),
                ))
            }
            Taken::Udp(socket, forward) => {
                let from: Arc<str> = format!("{}/udp", socket.local_addr()?).into();
                say(&format!("listening on {from}"));
                let idle = forward.idle.unwrap_or(IDLE);
                let to = forward.to;
                let each = move |connection: udp::Connection| {
                    let number = connection.number();
                    // A description whose datagrams go to a path was refused.
                    let reached = match &to {
                        Place::Address(to) => toward(to),
                        Place::Path(_) => Err(io::ErrorKind::Unsupported.into()),
                    };
                    match reached {
                        Ok(reached) => {
                            say(&format!("{from} {number} joined"));
                            let place = Arc::clone(&from);
                            connection
                                .on_end(move |sent, received| {
                                    say(&format!(
                                        "{place} {number} ended sent {sent} received {received}"
                                    ));
                                })
                                .join(reached);
                        }
                        Err(error) => say(&format!("{from} {number} unreachable: {error}")),
                    }
                };
                Ok((
                    udp::serve(socket, forward.max_connections, idle, each)?,
                    None,
                ))
            }
        }
    }
}

/// Listens at the path of a Unix socket. A socket that is there and that
/// nothing listens at any more is one that an earlier command left: it is
/// removed first. Anything else that is there is not touched.
fn listen_at(path: &Path) -> io::Result<(UnixListener, SocketFile)> {
    let left = fs::symlink_metadata(path).is_ok_and(|found| found.file_type().is_socket());
    let refused = |error: io::Error| error.kind() == io::ErrorKind::ConnectionRefused;
    if left && UnixStream::connect(path).is_err_and(refused) {
        fs::remove_file(path)?;
    }
    let listener = UnixListener::bind(path)?;
    let meta = fs::symlink_metadata(path)?;
    let file = SocketFile {
        path: path.to_path_buf(),
        dev: meta.dev(),
        ino: meta.ino(),
    };
    Ok((listener, file))
}

/// Opens the other side of a connection of a stream, hands both off to be
/// carried, and logs its lifecycle.
fn carry<C: Stream>(connection: Connection<C>, from: &Arc<str>, to: &Place, limit: Duration) {
    let number = connection.number();
    match to {
        Place::Address(to) => match reach(to, limit) {
            Ok(reached) => join_stream(connection, from, reached),
            Err(error) => say(&format!("{from} {number} unreachable: {error}")),
        },
        Place::Path(to) => match UnixStream::connect(to) {
            Ok(reached) => join_stream(connection, from, reached),
            Err(error) => say(&format!("{from} {number} unreachable: {error}")),
        },
    }
}

fn join_stream<C: Stream, D: Stream>(connection: Connection<C>, from: &Arc<str>, reached: D) {
    let number = connection.number();
    say(&format!("{from} {number} joined"));
    let place = Arc::clone(from);
    connection
        .on_end(move |sent, received| {
            say(&format!(
                "{place} {number} ended sent {sent} received {received}"
            ));
        })
        .join(reached);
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

/// Blocks `SIGINT` and `SIGTERM` for this process and returns a `signalfd`
/// that receives them.
fn watch_stop_signals() -> io::Result<OwnedFd> {
    // SAFETY: `sigset_t` is initialized by `sigemptyset` and populated with
    // standard signals before passing to `pthread_sigmask` and `signalfd`.
    unsafe {
        let mut mask: libc::sigset_t = mem::zeroed();
        if libc::sigemptyset(&raw mut mask) != 0
            || libc::sigaddset(&raw mut mask, libc::SIGINT) != 0
            || libc::sigaddset(&raw mut mask, libc::SIGTERM) != 0
        {
            return Err(io::Error::last_os_error());
        }
        let err = libc::pthread_sigmask(libc::SIG_BLOCK, &raw const mask, ptr::null_mut());
        if err != 0 {
            return Err(io::Error::from_raw_os_error(err));
        }
        let fd = libc::signalfd(-1, &raw const mask, libc::SFD_CLOEXEC);
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(OwnedFd::from_raw_fd(fd))
    }
}

/// Blocks until a signal arrives on `signals`.
fn wait_for_signal(signals: &OwnedFd) {
    let mut info = [0u8; size_of::<libc::signalfd_siginfo>()];
    loop {
        match rustix::io::read(signals, &mut info) {
            Ok(_) => return,
            Err(Errno::INTR) => {}
            Err(_) => return,
        }
    }
}

/// Prints one line. A reader that has left is not an error.
fn say(line: &str) {
    let _ = writeln!(io::stdout(), "{line}");
}
