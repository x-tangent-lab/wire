//! The `wire` command: listens at each address that its configuration names,
//! and carries each connection to the address named for it, until
//! interrupted or terminated.

use std::collections::BTreeMap;
use std::env;
use std::error::Error;
use std::fs;
use std::io::{self, Write};
use std::mem;
use std::net::{
    IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs, UdpSocket,
};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::ptr;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use clic::{Clic, Format, LogLevel, Outcome, ParseOptions, Verbosity, Written};
use rustix::io::Errno;
use wire::tcp::Keepalive;
use wire::vsock::{self, VsockListener, VsockStream};
use wire::{Connection, Serving, Stream, tcp, udp, unix};

/// Serve sockets and forward each connection to another address.
#[derive(Clic)]
#[clic(name = "wire", version, overrides = "both")]
struct Serve {
    #[clic(flatten)]
    verbosity: Verbosity,
    /// Output format for lifecycle events (`text` or `json`).
    #[clic(default = Format::Text)]
    format: Format,
    /// Gracefully drain active connections for up to this duration on SIGINT/SIGTERM.
    drain: Option<Span>,
    /// Named forwards, each mapping a listening place to a destination.
    #[clic(non_empty)]
    forwards: BTreeMap<String, Forward>,
}

/// One address to listen on, and where its connections are carried to.
#[derive(Clic)]
struct Forward {
    /// Listening IP:port, Unix socket path (`/` or `.`), or `vsock://<cid>:<port>`.
    listen: Written,
    /// Destination host:port, Unix socket path (`/` or `.`), or `vsock://<cid>:<port>`.
    to: Written,
    /// Protocol for an IP listening address (`tcp` or `udp`).
    #[clic(default = Protocol::Tcp)]
    protocol: Protocol,
    /// Maximum number of connections carried at the same time.
    #[clic(default = 1024)]
    max_connections: usize,
    /// Independent `SO_REUSEPORT` serving loops for a TCP or UDP listener.
    #[clic(default = 1, min = 1)]
    workers: usize,
    /// For TCP/vsock, how long the destination may take to accept (default `10s`).
    connect_limit: Option<Span>,
    /// How long a connection may be quiet before ending (default `2m` for UDP).
    idle: Option<Span>,
    /// Hard lifetime ceiling for a joined connection even while bytes flow.
    max_duration: Option<Span>,
    /// Maximum cumulative bytes carried across both directions per connection.
    max_bytes: Option<u64>,
    /// Enable TCP keepalive probing after this idle period (TCP only).
    keepalive: Option<Span>,
    /// Local IP address to bind outbound TCP or UDP connections to.
    source: Option<IpAddr>,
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

/// Raw classification of a `listen` or `to` value.
#[derive(Clone)]
enum Place {
    /// Path of a Unix socket, starting with `/` or `.`.
    Path(PathBuf),
    /// Linux `AF_VSOCK` address, starting with `vsock://`.
    Vsock(String),
    /// Anything else: an IP address or host, colon, and port.
    Address(String),
}

impl Place {
    fn from_written(written: &Written) -> Place {
        if written.text.starts_with("vsock://") {
            return Place::Vsock(written.text.clone());
        }
        if !written.text.starts_with(['/', '.']) {
            return Place::Address(written.text.clone());
        }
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

/// Per-connection limits shared by stream and UDP forwards.
#[derive(Clone, Copy)]
struct Limits {
    max_duration: Option<Duration>,
    max_bytes: Option<u64>,
    keepalive: Option<Keepalive>,
}

/// Formatting and verbosity settings for stdout event lines.
#[derive(Clone, Copy)]
struct Output {
    quiet: bool,
    json: bool,
}

impl Output {
    fn listening(self, place: &str) {
        if self.quiet {
            return;
        }
        if self.json {
            say(&format!(
                r#"{{"event":"listening","place":"{}"}}"#,
                json_escape(place)
            ));
        } else {
            say(&format!("listening on {place}"));
        }
    }

    fn joined(self, place: &str, number: u64) {
        if self.quiet {
            return;
        }
        if self.json {
            say(&format!(
                r#"{{"event":"joined","place":"{}","connection":{number}}}"#,
                json_escape(place)
            ));
        } else {
            say(&format!("{place} {number} joined"));
        }
    }

    fn ended(self, place: &str, number: u64, sent: u64, received: u64) {
        if self.quiet {
            return;
        }
        if self.json {
            say(&format!(
                r#"{{"event":"ended","place":"{}","connection":{number},"sent":{sent},"received":{received}}}"#,
                json_escape(place)
            ));
        } else {
            say(&format!(
                "{place} {number} ended sent {sent} received {received}"
            ));
        }
    }

    fn unreachable(self, place: &str, number: u64, error: &io::Error) {
        if self.quiet {
            return;
        }
        if self.json {
            say(&format!(
                r#"{{"event":"unreachable","place":"{}","connection":{number},"error":"{}"}}"#,
                json_escape(place),
                json_escape(&error.to_string())
            ));
        } else {
            say(&format!("{place} {number} unreachable: {error}"));
        }
    }
}

/// The limit on connecting of a forward that names none.
const CONNECT_LIMIT: Duration = Duration::from_secs(10);

/// The quiet time of a forward of UDP that names none: the shortest that a
/// connection of UDP should be kept for, by RFC 4787.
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
    let output = Output {
        quiet: parsed.value.verbosity.level == LogLevel::Quiet,
        json: matches!(parsed.value.format, Format::Json),
    };
    let drain = parsed.value.drain.map(|s| s.0);
    // Block SIGINT and SIGTERM before any serving thread is spawned so every
    // thread inherits the mask and this thread catches them via `signalfd`.
    let signals = match watch_stop_signals() {
        Ok(fd) => fd,
        Err(error) => {
            eprintln!("wire: {error}");
            return ExitCode::FAILURE;
        }
    };
    let running = match start(parsed.value, output) {
        Ok(running) => running,
        Err(error) => {
            eprintln!("wire: {error}");
            return ExitCode::FAILURE;
        }
    };
    wait_for_signal(&signals);
    running.stop(drain);
    ExitCode::SUCCESS
}

/// Active servings and the Unix socket files created for them.
///
/// Field order matters: `servings` drop before `_sockets`.
struct Running {
    servings: Vec<Serving>,
    _sockets: Vec<SocketFile>,
}

impl Running {
    fn stop(self, drain: Option<Duration>) {
        let Running { servings, _sockets } = self;
        if let Some(limit) = drain {
            let deadline = Instant::now().checked_add(limit);
            thread::scope(|scope| {
                for serving in servings {
                    scope.spawn(move || {
                        let left = deadline
                            .map(|d| d.saturating_duration_since(Instant::now()))
                            .unwrap_or(limit);
                        serving.drain(Some(left));
                    });
                }
            });
        } else {
            drop(servings);
        }
        drop(_sockets);
    }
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
    to: Target,
    protocol: Protocol,
    max_connections: usize,
    workers: usize,
    connect_limit: Option<Duration>,
    idle: Option<Duration>,
    limits: Limits,
    source: Option<IpAddr>,
}

enum Listen {
    Path(PathBuf),
    Vsock(vsock::Addr),
    Address(SocketAddr),
}

#[derive(Clone)]
enum Target {
    Path(PathBuf),
    Vsock(vsock::Addr),
    Address(String),
}

/// Starts to serve every configured forward, all of it or none, and prints
/// where each listens.
fn start(serve: Serve, output: Output) -> Result<Running, Box<dyn Error>> {
    // Every forward is checked before any place is taken.
    let mut checked = Vec::with_capacity(serve.forwards.len());
    for (name, forward) in serve.forwards {
        let wrong = |what: String| format!("`forwards.{name}`: {what}");
        let listen_place = Place::from_written(&forward.listen);
        let to_place = Place::from_written(&forward.to);
        let datagrams = matches!(forward.protocol, Protocol::Udp);

        if datagrams && forward.connect_limit.is_some() {
            return Err(wrong("`connect_limit` is for TCP".into()).into());
        }
        if datagrams && forward.keepalive.is_some() {
            return Err(wrong("`keepalive` is for TCP".into()).into());
        }
        if datagrams
            && matches!(
                (&listen_place, &to_place),
                (Place::Path(_), _) | (_, Place::Path(_))
            )
        {
            let stream = "a Unix socket carries a stream here, which UDP is not";
            return Err(wrong(stream.into()).into());
        }
        if datagrams
            && matches!(
                (&listen_place, &to_place),
                (Place::Vsock(_), _) | (_, Place::Vsock(_))
            )
        {
            let stream = "a vsock socket carries a stream here, which UDP is not";
            return Err(wrong(stream.into()).into());
        }
        if forward.workers > 1 && !matches!(listen_place, Place::Address(_)) {
            return Err(
                wrong("`workers` greater than 1 requires a TCP or UDP address".into()).into(),
            );
        }
        if forward.source.is_some() && !matches!(to_place, Place::Address(_)) {
            return Err(wrong("`source` requires a TCP or UDP destination address".into()).into());
        }

        let listen = match listen_place {
            Place::Path(path) => Listen::Path(path),
            Place::Vsock(written) => {
                let mut addr: vsock::Addr = written
                    .parse()
                    .map_err(|error| wrong(format!("`listen` is `{written}`: {error}")))?;
                if addr.port == 0 {
                    addr.port = vsock::PORT_ANY;
                }
                Listen::Vsock(addr)
            }
            Place::Address(written) => {
                let addr: SocketAddr = written
                    .parse()
                    .map_err(|error| wrong(format!("`listen` is `{written}`: {error}")))?;
                Listen::Address(addr)
            }
        };

        let to = match to_place {
            Place::Path(path) => Target::Path(path),
            Place::Vsock(written) => {
                let addr: vsock::Addr = written
                    .parse()
                    .map_err(|error| wrong(format!("`to` is `{written}`: {error}")))?;
                if addr.cid == vsock::CID_ANY || addr.port == 0 || addr.port == vsock::PORT_ANY {
                    return Err(wrong(format!(
                        "`to` is `{written}`, which must name a concrete vsock CID and port"
                    ))
                    .into());
                }
                Target::Vsock(addr)
            }
            Place::Address(to) => {
                if !names_a_port(&to) {
                    let takes = "is not the path of a Unix socket, a vsock address, nor a host, a colon and a port";
                    return Err(wrong(format!("`to` is `{to}`, which {takes}")).into());
                }
                Target::Address(to)
            }
        };

        checked.push(Checked {
            listen,
            to,
            protocol: forward.protocol,
            max_connections: forward.max_connections,
            workers: forward.workers,
            connect_limit: forward.connect_limit.map(|s| s.0),
            idle: forward.idle.map(|s| s.0),
            limits: Limits {
                max_duration: forward.max_duration.map(|s| s.0),
                max_bytes: forward.max_bytes,
                keepalive: forward.keepalive.map(|s| Keepalive::from_idle(s.0)),
            },
            source: forward.source,
        });
    }

    // Every address is taken before any is served, so that the command
    // serves all that it is given or none of it.
    let taken = checked
        .into_iter()
        .map(Taken::new)
        .collect::<Result<Vec<Taken>, String>>()?;
    let mut running = Running {
        servings: Vec::with_capacity(taken.len()),
        _sockets: Vec::new(),
    };
    for item in taken {
        let (servings, socket) = item.serve(output)?;
        running.servings.extend(servings);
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

/// A forward whose listening socket(s) are bound, and not served yet.
enum Taken {
    Tcp(Vec<TcpListener>, Checked),
    Udp(Vec<UdpSocket>, Checked),
    Unix(UnixListener, SocketFile, Checked),
    Vsock(VsockListener, Checked),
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
            Listen::Vsock(addr) => {
                let taken = |error: io::Error| format!("{addr}: {error}");
                Taken::Vsock(VsockListener::bind(addr).map_err(taken)?, checked)
            }
            Listen::Address(addr) => {
                let taken = |error: io::Error| format!("{addr}: {error}");
                match checked.protocol {
                    Protocol::Tcp => {
                        let listeners = bind_tcp_workers(addr, checked.workers).map_err(taken)?;
                        Taken::Tcp(listeners, checked)
                    }
                    Protocol::Udp => {
                        let sockets = bind_udp_workers(addr, checked.workers).map_err(taken)?;
                        Taken::Udp(sockets, checked)
                    }
                }
            }
        })
    }

    /// Says where the forward listens, and starts serving all of its workers.
    fn serve(self, output: Output) -> io::Result<(Vec<Serving>, Option<SocketFile>)> {
        match self {
            Taken::Tcp(listeners, forward) => {
                let limit = forward.connect_limit.unwrap_or(CONNECT_LIMIT);
                let from: Arc<str> = listeners[0].local_addr()?.to_string().into();
                output.listening(&from);
                let total_workers = listeners.len();
                let seq = Arc::new(AtomicU64::new(0));
                let mut servings = Vec::with_capacity(total_workers);
                for (index, listener) in listeners.into_iter().enumerate() {
                    let cap = worker_share(forward.max_connections, total_workers, index);
                    let from = Arc::clone(&from);
                    let to = forward.to.clone();
                    let seq = Arc::clone(&seq);
                    let limits = forward.limits;
                    let source = forward.source;
                    let each = move |connection: tcp::Connection| {
                        let number = next_number(&seq, total_workers, connection.number());
                        carry(
                            connection, number, &from, &to, source, limit, limits, output,
                        );
                    };
                    servings.push(tcp::serve(listener, cap, forward.idle, each)?);
                }
                Ok((servings, None))
            }
            Taken::Unix(listener, file, forward) => {
                let limit = forward.connect_limit.unwrap_or(CONNECT_LIMIT);
                let from: Arc<str> = file.path.display().to_string().into();
                output.listening(&from);
                let to = forward.to;
                let limits = forward.limits;
                let source = forward.source;
                let each = move |connection: unix::Connection| {
                    let number = connection.number();
                    carry(
                        connection, number, &from, &to, source, limit, limits, output,
                    );
                };
                Ok((
                    vec![unix::serve(
                        listener,
                        forward.max_connections,
                        forward.idle,
                        each,
                    )?],
                    Some(file),
                ))
            }
            Taken::Vsock(listener, forward) => {
                let limit = forward.connect_limit.unwrap_or(CONNECT_LIMIT);
                let from: Arc<str> = listener.local_addr()?.to_string().into();
                output.listening(&from);
                let to = forward.to;
                let limits = forward.limits;
                let source = forward.source;
                let each = move |connection: vsock::Connection| {
                    let number = connection.number();
                    carry(
                        connection, number, &from, &to, source, limit, limits, output,
                    );
                };
                Ok((
                    vec![vsock::serve(
                        listener,
                        forward.max_connections,
                        forward.idle,
                        each,
                    )?],
                    None,
                ))
            }
            Taken::Udp(sockets, forward) => {
                let from: Arc<str> = format!("{}/udp", sockets[0].local_addr()?).into();
                output.listening(&from);
                let idle = forward.idle.unwrap_or(IDLE);
                let total_workers = sockets.len();
                let seq = Arc::new(AtomicU64::new(0));
                let mut servings = Vec::with_capacity(total_workers);
                for (index, socket) in sockets.into_iter().enumerate() {
                    let cap = worker_share(forward.max_connections, total_workers, index);
                    let from = Arc::clone(&from);
                    let to = forward.to.clone();
                    let seq = Arc::clone(&seq);
                    let limits = forward.limits;
                    let source = forward.source;
                    let each = move |mut connection: udp::Connection| {
                        let number = next_number(&seq, total_workers, connection.number());
                        let reached = match &to {
                            Target::Address(to) => toward(to, source),
                            Target::Path(_) | Target::Vsock(_) => {
                                Err(io::ErrorKind::Unsupported.into())
                            }
                        };
                        match reached {
                            Ok(reached) => {
                                output.joined(&from, number);
                                if let Some(d) = limits.max_duration {
                                    connection = connection.max_duration(d);
                                }
                                if let Some(b) = limits.max_bytes {
                                    connection = connection.max_bytes(b);
                                }
                                let place = Arc::clone(&from);
                                connection
                                    .on_end(move |sent, received| {
                                        output.ended(&place, number, sent, received);
                                    })
                                    .join(reached);
                            }
                            Err(error) => output.unreachable(&from, number, &error),
                        }
                    };
                    servings.push(udp::serve(socket, cap, idle, each)?);
                }
                Ok((servings, None))
            }
        }
    }
}

fn bind_tcp_workers(addr: SocketAddr, workers: usize) -> io::Result<Vec<TcpListener>> {
    if workers <= 1 {
        return Ok(vec![TcpListener::bind(addr)?]);
    }
    let first = tcp::bind_reuseport(addr)?;
    let actual = first.local_addr()?;
    let mut all = Vec::with_capacity(workers);
    all.push(first);
    for _ in 1..workers {
        all.push(tcp::bind_reuseport(actual)?);
    }
    Ok(all)
}

fn bind_udp_workers(addr: SocketAddr, workers: usize) -> io::Result<Vec<UdpSocket>> {
    if workers <= 1 {
        return Ok(vec![UdpSocket::bind(addr)?]);
    }
    let first = udp::bind_reuseport(addr)?;
    let actual = first.local_addr()?;
    let mut all = Vec::with_capacity(workers);
    all.push(first);
    for _ in 1..workers {
        all.push(udp::bind_reuseport(actual)?);
    }
    Ok(all)
}

/// Splits `max_connections` evenly across `workers` so their capacities sum
/// to `max_connections`.
fn worker_share(max_connections: usize, workers: usize, index: usize) -> usize {
    (max_connections / workers) + usize::from(index < max_connections % workers)
}

fn next_number(seq: &AtomicU64, workers: usize, local: u64) -> u64 {
    if workers <= 1 {
        local
    } else {
        seq.fetch_add(1, Ordering::Relaxed) + 1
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
#[allow(clippy::too_many_arguments)]
fn carry<C: Stream>(
    connection: Connection<C>,
    number: u64,
    from: &Arc<str>,
    to: &Target,
    source: Option<IpAddr>,
    limit: Duration,
    limits: Limits,
    output: Output,
) {
    match to {
        Target::Address(to) => match reach(to, source, limit) {
            Ok(reached) => join_stream(connection, number, from, reached, limits, output),
            Err(error) => output.unreachable(from, number, &error),
        },
        Target::Path(to) => match UnixStream::connect(to) {
            Ok(reached) => join_stream(connection, number, from, reached, limits, output),
            Err(error) => output.unreachable(from, number, &error),
        },
        Target::Vsock(addr) => match VsockStream::connect_timeout(*addr, limit) {
            Ok(reached) => join_stream(connection, number, from, reached, limits, output),
            Err(error) => output.unreachable(from, number, &error),
        },
    }
}

fn join_stream<C: Stream, D: Stream>(
    mut connection: Connection<C>,
    number: u64,
    from: &Arc<str>,
    reached: D,
    limits: Limits,
    output: Output,
) {
    output.joined(from, number);
    if let Some(d) = limits.max_duration {
        connection = connection.max_duration(d);
    }
    if let Some(b) = limits.max_bytes {
        connection = connection.max_bytes(b);
    }
    if let Some(k) = limits.keepalive {
        connection = connection.keepalive(k);
    }
    let place = Arc::clone(from);
    connection
        .on_end(move |sent, received| {
            output.ended(&place, number, sent, received);
        })
        .join(reached);
}

/// Connects to the first address of `to` that accepts within `limit`,
/// optionally binding the outbound socket to `source`.
fn reach(to: &str, source: Option<IpAddr>, limit: Duration) -> io::Result<TcpStream> {
    let mut refused = io::Error::new(io::ErrorKind::NotFound, "the name has no address");
    for address in to.to_socket_addrs()? {
        let attempt = match source {
            Some(src) => tcp::connect_from(src, address, limit),
            None => TcpStream::connect_timeout(&address, limit),
        };
        match attempt {
            Ok(reached) => return Ok(reached),
            Err(error) => refused = error,
        }
    }
    Err(refused)
}

/// A UDP socket that is connected to the first compatible address of `to`,
/// optionally bound to local IP `source`.
fn toward(to: &str, source: Option<IpAddr>) -> io::Result<UdpSocket> {
    let nowhere = || io::Error::new(io::ErrorKind::NotFound, "the name has no address");
    let mut addrs = to.to_socket_addrs()?;
    match source {
        Some(src) => {
            let mut last_err = nowhere();
            for addr in addrs {
                match udp::connect_from(src, addr) {
                    Ok(socket) => return Ok(socket),
                    Err(err) => last_err = err,
                }
            }
            Err(last_err)
        }
        None => {
            let target = addrs.next().ok_or_else(nowhere)?;
            let anywhere: SocketAddr = match target {
                SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
                SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
            };
            let socket = UdpSocket::bind(anywhere)?;
            socket.connect(target)?;
            Ok(socket)
        }
    }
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

/// Escapes a string for JSON output without pulling in `serde`.
fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

/// Prints one line. A reader that has left is not an error.
fn say(line: &str) {
    let _ = writeln!(io::stdout(), "{line}");
}
