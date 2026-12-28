//! The `wire` command: listens at each address that its configuration names,
//! carries each connection to the address named for it, reloads `-c` config
//! files on `SIGHUP`, optionally accepts dynamic `add`/`drop`/`list`/`stats`
//! commands over a `--control` Unix socket, and shuts down cleanly on
//! `SIGINT` or `SIGTERM`.

mod control;
mod output;

use std::collections::{BTreeMap, HashMap};
use std::env;
use std::error::Error;
use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io::{self, Write};
use std::mem;
use std::net::{
    IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs, UdpSocket,
};
use std::os::fd::{AsFd, BorrowedFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
#[cfg(target_os = "linux")]
use std::ptr;
use std::str::FromStr;
#[cfg(not(target_os = "linux"))]
use std::sync::atomic::AtomicI32;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::thread;
use std::time::{Duration, Instant};

use clic::{Clic, Format, LogLevel, Outcome, ParseOptions, Verbosity, Written};
#[cfg(target_os = "linux")]
use rustix::event::{EventfdFlags, eventfd};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::io::Errno;
#[cfg(target_os = "linux")]
use wire::vsock::{self, VsockListener, VsockStream};
use wire::{Config, Connection, Handle, Keepalive, Serving, Stats, Stream, tcp, udp, unix};

use crate::control::ControlServer;
use crate::output::Output;

/// Serve sockets and forward each connection to another address.
#[derive(Clic)]
#[clic(
    name = "wire",
    version,
    overrides = "both",
    remap("forwards.default.listen" => "listen", short = 'l'),
    remap("forwards.default.to" => "to", short = 't'),
    remap("forwards.default.protocol" => "protocol", short = 'p'),
    remap("forwards.default.workers" => "workers", short = 'w'),
    remap("forwards.default.max_connections" => "max-connections"),
    remap("forwards.default.connect_limit" => "connect-limit"),
    remap("forwards.default.idle" => "idle"),
    remap("forwards.default.max_duration" => "max-duration"),
    remap("forwards.default.max_bytes" => "max-bytes"),
    remap("forwards.default.keepalive" => "keepalive"),
    remap("forwards.default.source" => "source"),
    remap("forwards.default.mode" => "mode"),
    remap("forwards.*" => "f.*"),
)]
pub(crate) struct Serve {
    #[clic(flatten)]
    verbosity: Verbosity,
    /// Output format for lifecycle events (`text` or `json`).
    #[clic(default = Format::Text)]
    format: Format,
    /// Gracefully drain active connections for up to this duration on SIGINT/SIGTERM.
    #[clic(short = 'd')]
    drain: Option<Span>,
    /// Optional Unix control socket (`0o600`) for dynamic add/drop/list/stats commands.
    control: Option<clic::Path>,
    /// Named forwards, each mapping a listening place to a destination.
    #[clic(default)]
    pub(crate) forwards: BTreeMap<String, Forward>,
}

/// One address to listen on, and where its connections are carried to.
#[derive(Clic)]
pub(crate) struct Forward {
    /// Listening IP:port, Unix socket path (`/` or `.`), or `vsock://<cid>:<port>`.
    pub(crate) listen: Written,
    /// Destination host:port, Unix socket path (`/` or `.`), or `vsock://<cid>:<port>`.
    pub(crate) to: Written,
    /// Protocol for an IP listening address (`tcp` or `udp`).
    #[clic(default = Protocol::Tcp)]
    pub(crate) protocol: Protocol,
    /// Maximum number of connections carried at the same time.
    #[clic(default = 1024)]
    pub(crate) max_connections: usize,
    /// Independent `SO_REUSEPORT` serving loops for a TCP or UDP listener.
    #[clic(default = 1, min = 1)]
    pub(crate) workers: usize,
    /// For TCP/vsock, how long the destination may take to accept (default `10s`).
    pub(crate) connect_limit: Option<Span>,
    /// How long a connection may be quiet before ending (default `2m` for UDP).
    pub(crate) idle: Option<Span>,
    /// Hard lifetime ceiling for a joined connection even while bytes flow.
    pub(crate) max_duration: Option<Span>,
    /// Maximum cumulative bytes carried across both directions per connection.
    pub(crate) max_bytes: Option<u64>,
    /// Enable TCP keepalive probing after this idle period (TCP only).
    pub(crate) keepalive: Option<Span>,
    /// Local IP address to bind outbound TCP or UDP connections to.
    pub(crate) source: Option<IpAddr>,
    /// Octal permission mode for a listening Unix socket (e.g. `"0660"`).
    pub(crate) mode: Option<FileMode>,
}

/// Octal permission bits for a listening Unix socket, such as `"0660"` or
/// `"600"`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileMode(pub(crate) u32);

impl FromStr for FileMode {
    type Err = String;

    fn from_str(text: &str) -> Result<FileMode, Self::Err> {
        let digits = text
            .strip_prefix("0o")
            .or_else(|| text.strip_prefix("0O"))
            .unwrap_or(text);
        if digits.is_empty() || !digits.bytes().all(|b| matches!(b, b'0'..=b'7')) {
            return Err(format!(
                "`{text}` is not a valid octal mode (expected e.g. `0660`)"
            ));
        }
        let bits = u32::from_str_radix(digits, 8)
            .map_err(|_| format!("mode `{text}` exceeds 0777 (expected 0000..=0777)"))?;
        if bits > 0o777 {
            return Err(format!("mode `{text}` exceeds 0777 (expected 0000..=0777)"));
        }
        Ok(FileMode(bits))
    }
}

clic::impl_value_from_str!(FileMode, "octal mode");

/// A human-readable duration, such as `"300ms"`, `"10s"`, `"2m"`, or `"1h30m"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Span(pub(crate) Duration);

impl FromStr for Span {
    type Err = String;

    fn from_str(text: &str) -> Result<Span, Self::Err> {
        let mut rest = text.trim();
        if rest.is_empty() {
            return Err("empty duration (expected e.g. `300ms`, `10s`, or `2m`)".into());
        }
        let mut total = Duration::ZERO;
        while !rest.is_empty() {
            let digits_end = rest
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len());
            if digits_end == 0 {
                return Err(format!(
                    "`{text}` is not a valid duration (expected number and unit like `10s`)"
                ));
            }
            let amount: u64 = rest[..digits_end]
                .parse()
                .map_err(|_| format!("duration `{text}` overflows"))?;
            rest = rest[digits_end..].trim_start();
            let unit_end = rest
                .find(|c: char| c.is_ascii_digit() || c.is_whitespace())
                .unwrap_or(rest.len());
            if unit_end == 0 {
                return Err(format!(
                    "`{text}` is missing a duration unit (expected `ns`, `us`, `ms`, `s`, `m`, `h`, or `d`)"
                ));
            }
            let unit = &rest[..unit_end];
            let part = match unit {
                "ns" | "nsec" | "nsecs" => Duration::from_nanos(amount),
                "us" | "µs" | "μs" | "usec" | "usecs" => Duration::from_micros(amount),
                "ms" | "msec" | "msecs" => Duration::from_millis(amount),
                "s" | "sec" | "secs" => Duration::from_secs(amount),
                "m" | "min" | "mins" => amount
                    .checked_mul(60)
                    .map(Duration::from_secs)
                    .ok_or_else(|| format!("duration `{text}` overflows"))?,
                "h" | "hr" | "hrs" | "hour" | "hours" => amount
                    .checked_mul(3_600)
                    .map(Duration::from_secs)
                    .ok_or_else(|| format!("duration `{text}` overflows"))?,
                "d" | "day" | "days" => amount
                    .checked_mul(86_400)
                    .map(Duration::from_secs)
                    .ok_or_else(|| format!("duration `{text}` overflows"))?,
                other => {
                    return Err(format!(
                        "unknown duration unit `{other}` in `{text}` (expected `ns`, `us`, `ms`, `s`, `m`, `h`, or `d`)"
                    ));
                }
            };
            total = total
                .checked_add(part)
                .ok_or_else(|| format!("duration `{text}` overflows"))?;
            rest = rest[unit_end..].trim_start();
        }
        Ok(Span(total))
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
#[derive(Clic, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Protocol {
    Tcp,
    Udp,
}

/// Per-connection limits shared by stream and UDP forwards.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Limits {
    max_duration: Option<Duration>,
    max_bytes: Option<u64>,
    keepalive: Option<Keepalive>,
}

/// Hot-swappable routing configuration for a running forward.
#[derive(Clone, PartialEq, Eq)]
struct Route {
    to: Target,
    source: Option<IpAddr>,
    connect_limit: Duration,
    limits: Limits,
}

/// Listener-defining fields; changing any of these requires rebinding the forward.
#[derive(Clone, PartialEq, Eq)]
struct ListenerSpec {
    listen: Listen,
    protocol: Protocol,
    max_connections: usize,
    workers: usize,
    idle: Option<Duration>,
    mode: Option<u32>,
}

impl ListenerSpec {
    fn same_binding(&self, other: &ListenerSpec) -> bool {
        self.listen == other.listen
            && self.protocol == other.protocol
            && self.max_connections == other.max_connections
            && self.workers == other.workers
            && self.idle == other.idle
    }

    fn same_endpoint(&self, other: &ListenerSpec) -> bool {
        self.listen == other.listen && self.protocol == other.protocol
    }

    /// Whether binding `other` could collide with an already-bound `self` on
    /// this host.
    fn conflicts_with(&self, other: &ListenerSpec) -> bool {
        if self.protocol != other.protocol {
            return false;
        }
        match (&self.listen, &other.listen) {
            (Listen::Path(a), Listen::Path(b)) => a == b,
            #[cfg(target_os = "linux")]
            (Listen::Vsock(a), Listen::Vsock(b)) => {
                a.port != vsock::PORT_ANY
                    && b.port != vsock::PORT_ANY
                    && a.port == b.port
                    && (a.cid == b.cid || a.cid == vsock::CID_ANY || b.cid == vsock::CID_ANY)
            }
            (Listen::Address(a), Listen::Address(b)) => {
                a.port() != 0
                    && b.port() != 0
                    && a.port() == b.port()
                    && (a.ip() == b.ip() || a.ip().is_unspecified() || b.ip().is_unspecified())
            }
            _ => false,
        }
    }
}

/// The limit on connecting of a forward that names none.
const CONNECT_LIMIT: Duration = Duration::from_secs(10);

fn main() -> ExitCode {
    let args: Vec<OsString> = env::args_os().skip(1).collect();
    let vars: Vec<(OsString, OsString)> = env::vars_os().collect();
    let parsed = match Serve::parse_with(
        &args,
        vars.iter().map(|(k, v)| (k, v)),
        ParseOptions::default(),
    ) {
        Ok(Outcome::Run(parsed)) => parsed,
        Ok(Outcome::Exit { stdout, code, .. }) => {
            let _ = io::stdout().write_all(stdout.as_bytes());
            let _ = io::stdout().flush();
            return ExitCode::from(code);
        }
        Ok(_) => return ExitCode::FAILURE,
        Err(error) => {
            eprintln!("wire: {error}");
            return ExitCode::from(error.exit_code());
        }
    };
    for warning in &parsed.warnings {
        eprintln!("wire: {warning}");
    }
    let has_config_files = !parsed.files.is_empty();
    let quiet = parsed.value.verbosity.level == LogLevel::Quiet;
    let json = matches!(parsed.value.format, Format::Json);
    let drain = parsed.value.drain.map(|s| s.0);
    let control_path = parsed
        .value
        .control
        .as_ref()
        .map(|p| p.0.components().collect::<PathBuf>());

    // Set up signal delivery for SIGINT, SIGTERM, and SIGHUP before any
    // serving or writer thread is spawned (`signalfd` on Linux, self-pipe on
    // macOS).
    let signals = match SignalWatcher::new() {
        Ok(watcher) => watcher,
        Err(error) => {
            eprintln!("wire: {error}");
            return ExitCode::FAILURE;
        }
    };

    let (mut manager, mut control_server, output) =
        match startup(parsed.value, control_path.as_deref(), quiet, json) {
            Ok(started) => started,
            Err(error) => {
                eprintln!("wire: {error}");
                return ExitCode::FAILURE;
            }
        };

    run_event_loop(
        &signals,
        control_server.as_mut(),
        &mut manager,
        has_config_files,
        &args,
        &vars,
        drain,
    );

    // Stop forwards, drop the control server, and flush queued stdout lines.
    drop(control_server);
    manager.stop_all(&signals, drain);
    output.finish();
    ExitCode::SUCCESS
}

fn startup(
    serve: Serve,
    control_path: Option<&Path>,
    quiet: bool,
    json: bool,
) -> Result<(Manager, Option<ControlServer>, Output), Box<dyn Error>> {
    if serve.forwards.is_empty() && control_path.is_none() {
        return Err("`forwards` must not be empty without `--control`".into());
    }
    let checked = check_all(serve.forwards)?;
    let taken = checked
        .into_iter()
        .map(|(name, spec)| Taken::new(spec).map(|t| (name, t)))
        .collect::<Result<Vec<_>, String>>()?;
    let control = match control_path {
        Some(path) => {
            let bound = ControlServer::bind(path)
                .map_err(|error| format!("{}: {error}", path.display()))?;
            Some(bound)
        }
        None => None,
    };
    let output = Output::new(quiet, json)?;
    let mut manager = Manager::new(output.clone(), control.is_some())?;
    for (name, item) in taken {
        let active = item.serve(output.clone(), false)?;
        manager.forwards.insert(name, active);
    }
    Ok((manager, control, output))
}

fn run_event_loop(
    signals: &SignalWatcher,
    mut control: Option<&mut ControlServer>,
    manager: &mut Manager,
    has_config_files: bool,
    args: &[OsString],
    vars: &[(OsString, OsString)],
    drain: Option<Duration>,
) {
    let mut ctl_revents: Vec<PollFlags> = Vec::new();
    loop {
        let extra = control.as_ref().map_or(0, |c| 1 + c.client_count());
        let mut watch = Vec::with_capacity(2 + extra);
        watch.push(PollFd::new(signals, PollFlags::IN));
        watch.push(PollFd::new(manager.drain_wake(), PollFlags::IN));
        if let Some(ctl) = control.as_deref() {
            ctl.push_poll_fds(&mut watch);
        }
        match poll(&mut watch, None) {
            Ok(_) => {}
            Err(Errno::INTR) => continue,
            Err(_) => return,
        }
        let sig_ready = !watch[0].revents().is_empty();
        let drain_ready = !watch[1].revents().is_empty();
        ctl_revents.clear();
        ctl_revents.extend(watch[2..].iter().map(PollFd::revents));
        drop(watch);

        if drain_ready {
            let replies = manager.reap_drains();
            if let Some(ctl) = control.as_deref_mut() {
                ctl.deliver_replies(replies, manager);
            }
        }
        if sig_ready {
            match signals.read_signal() {
                Some(sig) if sig == libc::SIGHUP as u32 => {
                    if !has_config_files {
                        eprintln!("wire: SIGHUP ignored: no config file was given");
                    } else if let Err(error) = manager.reload(args, vars, drain) {
                        eprintln!("wire: reload failed: {error}");
                    }
                }
                Some(_) => return,
                None => {}
            }
        }
        if let Some(ctl) = control.as_deref_mut() {
            ctl.handle_events(&ctl_revents, manager);
        }
    }
}

/// Outcome of a control-socket `drop` request.
pub(crate) enum DropOutcome {
    /// Already completed synchronously (fallback when no thread could spawn).
    Done,
    /// Draining on a background thread; reply will be delivered on completion.
    Deferred,
}

struct DrainingJob {
    handles: Vec<Handle>,
    join: thread::JoinHandle<()>,
}

struct CompletedDrain {
    id: u64,
    reply: Option<(u64, String)>,
}

/// Manages all currently running forwards and background drains on the main
/// thread.
pub(crate) struct Manager {
    forwards: BTreeMap<String, ActiveForward>,
    draining: HashMap<u64, DrainingJob>,
    next_drain_id: u64,
    drain_wake: Arc<Notify>,
    completed: Arc<Mutex<Vec<CompletedDrain>>>,
    output: Output,
    has_control: bool,
}

impl Manager {
    fn new(output: Output, has_control: bool) -> io::Result<Manager> {
        let drain_wake = Notify::new()?;
        Ok(Manager {
            forwards: BTreeMap::new(),
            draining: HashMap::new(),
            next_drain_id: 0,
            drain_wake: Arc::new(drain_wake),
            completed: Arc::new(Mutex::new(Vec::new())),
            output,
            has_control,
        })
    }

    fn drain_wake(&self) -> &Notify {
        &self.drain_wake
    }

    pub(crate) fn contains(&self, name: &str) -> bool {
        self.forwards.contains_key(name)
    }

    /// Binds and starts a forward added dynamically over the control socket.
    pub(crate) fn add_control(&mut self, name: String, checked: Checked) -> Result<String, String> {
        let taken = Taken::new(checked)?;
        let active = taken
            .serve(self.output.clone(), true)
            .map_err(|err| err.to_string())?;
        let place = active.place.to_string();
        self.forwards.insert(name, active);
        Ok(place)
    }

    /// Removes one forward by name and stops/drains it off the main loop.
    pub(crate) fn drop_forward(
        &mut self,
        name: &str,
        drain: Option<Duration>,
        client_id: u64,
    ) -> Result<DropOutcome, String> {
        let Some(active) = self.forwards.remove(name) else {
            return Err(format!("unknown forward `{name}`"));
        };
        let reply = (client_id, format!("ok {name}\n"));
        if self.spawn_drain(vec![active], drain, Some(reply)) {
            Ok(DropOutcome::Deferred)
        } else {
            Ok(DropOutcome::Done)
        }
    }

    /// Spawns a background drain for `active`, returning `true` if deferred
    /// onto a background thread or `false` if executed synchronously on thread
    /// spawn failure.
    fn spawn_drain(
        &mut self,
        active: Vec<ActiveForward>,
        drain: Option<Duration>,
        reply: Option<(u64, String)>,
    ) -> bool {
        if active.is_empty() {
            return false;
        }
        let handles: Vec<Handle> = active
            .iter()
            .flat_map(|item| item.servings.iter().map(Serving::handle))
            .collect();
        self.next_drain_id += 1;
        let id = self.next_drain_id;
        let wake = Arc::clone(&self.drain_wake);
        let completed = Arc::clone(&self.completed);
        let spawned = thread::Builder::new().spawn(move || {
            stop_forwards(active, drain);
            completed
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(CompletedDrain { id, reply });
            wake.notify();
        });
        match spawned {
            Ok(join) => {
                self.draining.insert(id, DrainingJob { handles, join });
                true
            }
            Err(_) => {
                // Thread spawn failed: escalate handles immediately and stop inline
                // (active was dropped with the failed closure, closing its sockets).
                for handle in &handles {
                    handle.stop();
                }
                false
            }
        }
    }

    /// Reaps all completed background drains and returns pending control replies.
    fn reap_drains(&mut self) -> Vec<(u64, String)> {
        self.drain_wake.drain();
        let done: Vec<CompletedDrain> = {
            let mut guard = self
                .completed
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        let mut replies = Vec::new();
        for item in done {
            if let Some(job) = self.draining.remove(&item.id) {
                let _ = job.join.join();
            }
            if let Some(reply) = item.reply {
                replies.push(reply);
            }
        }
        replies
    }

    /// Escalates every in-flight background drain to an immediate stop.
    fn escalate_drains(&self) {
        for job in self.draining.values() {
            for handle in &job.handles {
                handle.stop();
            }
        }
    }

    /// Waits for all remaining background drain threads to finish cleanly.
    fn join_all_drains(&mut self) {
        for (_, job) in self.draining.drain() {
            let _ = job.join.join();
        }
        drain_wake_clear(&self.drain_wake);
        self.completed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    /// Returns `(name, listening_place, destination)` for all active forwards.
    pub(crate) fn list(&self) -> Vec<(String, String, String)> {
        self.forwards
            .iter()
            .map(|(name, active)| {
                let to = active
                    .route
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .to
                    .to_string();
                (name.clone(), active.place.to_string(), to)
            })
            .collect()
    }

    /// Returns aggregated [`Stats`] for every active forward (or one named
    /// forward when `filter` is `Some`).
    pub(crate) fn stats(&self, filter: Option<&str>) -> Result<Vec<(String, Stats)>, String> {
        if let Some(name) = filter {
            let Some(active) = self.forwards.get(name) else {
                return Err(format!("unknown forward `{name}`"));
            };
            return Ok(vec![(name.to_owned(), active.stats())]);
        }
        Ok(self
            .forwards
            .iter()
            .map(|(name, active)| (name.clone(), active.stats()))
            .collect())
    }

    /// Reloads configuration files on `SIGHUP`, preserving control-added
    /// forwards, carrying over listeners across same-address renames, and
    /// binding non-conflicting new/moved listeners upfront before mutating
    /// running forwards.
    fn reload(
        &mut self,
        args: &[OsString],
        vars: &[(OsString, OsString)],
        drain: Option<Duration>,
    ) -> Result<(), Box<dyn Error>> {
        let parsed = match Serve::parse_with(
            args,
            vars.iter().map(|(k, v)| (k, v)),
            ParseOptions::default(),
        )? {
            Outcome::Run(parsed) => parsed,
            _ => return Ok(()),
        };
        if parsed.value.forwards.is_empty() && !self.has_control {
            return Err("`forwards` must not be empty without `--control`".into());
        }
        let next = check_all(parsed.value.forwards)?;

        // Classify config changes before mutating any running forward.
        let mut removed_names: Vec<String> = self
            .forwards
            .iter()
            .filter(|(name, active)| !active.from_control && !next.contains_key(*name))
            .map(|(name, _)| name.clone())
            .collect();
        let mut to_add: Vec<(String, Checked)> = Vec::new();
        let mut to_rename: Vec<(String, String)> = Vec::new();
        let mut to_hotswap: Vec<(String, Route)> = Vec::new();
        let mut to_chmod: Vec<(String, PathBuf, u32)> = Vec::new();
        let mut rebind_candidates: Vec<(String, String, Checked)> = Vec::new();

        for (name, spec) in next {
            match self.forwards.get(&name) {
                None => to_add.push((name, spec)),
                Some(active) if active.from_control => {
                    // Do not clobber forwards managed via the control socket.
                    eprintln!(
                        "wire: reload skipped `{name}` (managed by control socket; drop it first to hand back to config)"
                    );
                }
                Some(active) if active.listener_spec == spec.listener_spec => {
                    let current = active
                        .route
                        .read()
                        .unwrap_or_else(PoisonError::into_inner)
                        .clone();
                    if current != spec.route {
                        to_hotswap.push((name, spec.route));
                    }
                }
                Some(active)
                    if active.listener_spec.same_binding(&spec.listener_spec)
                        && let (Listen::Path(path), Some(bits)) =
                            (&spec.listener_spec.listen, spec.listener_spec.mode) =>
                {
                    to_chmod.push((name.clone(), path.clone(), bits));
                    let current = active
                        .route
                        .read()
                        .unwrap_or_else(PoisonError::into_inner)
                        .clone();
                    if current != spec.route {
                        to_hotswap.push((name, spec.route));
                    }
                }
                Some(_) => rebind_candidates.push((name.clone(), name, spec)),
            }
        }

        // Match removed and added forwards sharing an endpoint so renames
        // keep their listener when binding settings match (or rebind cleanly).
        let mut fresh_add: Vec<(String, Checked)> = Vec::new();
        for (new_name, spec) in to_add {
            let matched = removed_names.iter().position(|old_name| {
                self.forwards
                    .get(old_name)
                    .is_some_and(|active| active.listener_spec.same_endpoint(&spec.listener_spec))
            });
            let Some(pos) = matched else {
                fresh_add.push((new_name, spec));
                continue;
            };
            let old_name = removed_names.remove(pos);
            let active = &self.forwards[&old_name];
            if active.listener_spec == spec.listener_spec {
                to_rename.push((old_name, new_name.clone()));
                let current = active
                    .route
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                if current != spec.route {
                    to_hotswap.push((new_name, spec.route));
                }
            } else if active.listener_spec.same_binding(&spec.listener_spec)
                && let (Listen::Path(path), Some(bits)) =
                    (&spec.listener_spec.listen, spec.listener_spec.mode)
            {
                to_rename.push((old_name, new_name.clone()));
                to_chmod.push((new_name.clone(), path.clone(), bits));
                let current = active
                    .route
                    .read()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                if current != spec.route {
                    to_hotswap.push((new_name, spec.route));
                }
            } else {
                rebind_candidates.push((old_name, new_name, spec));
            }
        }

        // Bind any new or moved listener upfront unless it targets an endpoint
        // vacated by this reload.
        let vacated_specs: Vec<ListenerSpec> = removed_names
            .iter()
            .chain(rebind_candidates.iter().map(|(old, _, _)| old))
            .filter_map(|name| self.forwards.get(name).map(|a| a.listener_spec.clone()))
            .collect();
        let conflicts_vacated =
            |spec: &ListenerSpec| vacated_specs.iter().any(|old| old.conflicts_with(spec));

        let mut to_bind_upfront: Vec<(Option<String>, String, Checked)> = Vec::new();
        let mut to_bind_after_stop: Vec<(Option<String>, String, Checked)> = Vec::new();
        for (name, spec) in fresh_add {
            if conflicts_vacated(&spec.listener_spec) {
                to_bind_after_stop.push((None, name, spec));
            } else {
                to_bind_upfront.push((None, name, spec));
            }
        }
        for (old_name, new_name, spec) in rebind_candidates {
            if conflicts_vacated(&spec.listener_spec) {
                to_bind_after_stop.push((Some(old_name), new_name, spec));
            } else {
                to_bind_upfront.push((Some(old_name), new_name, spec));
            }
        }

        // Bind and start upfront forwards before touching any running forward;
        // any failure here leaves all running forwards untouched.
        let bound_upfront = to_bind_upfront
            .into_iter()
            .map(|(old, new, spec)| Taken::new(spec).map(|taken| (old, new, taken)))
            .collect::<Result<Vec<_>, String>>()?;
        let mut started_upfront: Vec<(Option<String>, String, ActiveForward)> =
            Vec::with_capacity(bound_upfront.len());
        for (old, new, taken) in bound_upfront {
            started_upfront.push((old, new, taken.serve(self.output.clone(), false)?));
        }

        // Apply zero-downtime renames, Unix permission updates, and hot-swaps.
        let mut failures: Vec<String> = Vec::new();
        for (old_name, new_name) in to_rename {
            if let Some(active) = self.forwards.remove(&old_name) {
                self.forwards.insert(new_name, active);
            }
        }
        for (name, path, bits) in to_chmod {
            if let Err(error) = fs::set_permissions(&path, fs::Permissions::from_mode(bits)) {
                failures.push(format!("chmod `{name}` ({}): {error}", path.display()));
            } else if let Some(active) = self.forwards.get_mut(&name) {
                active.listener_spec.mode = Some(bits);
            }
        }
        for (name, route) in to_hotswap {
            if let Some(active) = self.forwards.get(&name) {
                *active.route.write().unwrap_or_else(PoisonError::into_inner) = route;
            }
        }

        // Install upfront-started forwards. Forwards whose addresses are not
        // reused by `to_bind_after_stop` drain in the background so `SIGHUP`
        // does not stall the main loop; forwards whose endpoints must be freed
        // before rebinding stop inline first.
        let mut bg_stop: Vec<ActiveForward> = Vec::new();
        let mut blocking_stop: Vec<ActiveForward> = Vec::new();
        let reuse_needed = |spec: &ListenerSpec| {
            to_bind_after_stop
                .iter()
                .any(|(_, _, next)| spec.conflicts_with(&next.listener_spec))
        };
        for name in removed_names {
            if let Some(active) = self.forwards.remove(&name) {
                if reuse_needed(&active.listener_spec) {
                    blocking_stop.push(active);
                } else {
                    bg_stop.push(active);
                }
            }
        }
        for (old_name, new_name, active) in started_upfront {
            if let Some(old_name) = old_name
                && let Some(old) = self.forwards.remove(&old_name)
            {
                if reuse_needed(&old.listener_spec) {
                    blocking_stop.push(old);
                } else {
                    bg_stop.push(old);
                }
            }
            self.forwards.insert(new_name, active);
        }
        for (old_name, _, _) in &to_bind_after_stop {
            if let Some(old_name) = old_name
                && let Some(old) = self.forwards.remove(old_name)
            {
                blocking_stop.push(old);
            }
        }
        if !bg_stop.is_empty() {
            if drain.is_some() {
                self.spawn_drain(bg_stop, drain, None);
            } else {
                stop_forwards(bg_stop, None);
            }
        }
        stop_forwards(blocking_stop, drain);

        // Bind forwards targeting endpoints just vacated above.
        for (_, new_name, spec) in to_bind_after_stop {
            match Taken::new(spec).and_then(|t| {
                t.serve(self.output.clone(), false)
                    .map_err(|err| err.to_string())
            }) {
                Ok(active) => {
                    self.forwards.insert(new_name, active);
                }
                Err(error) => {
                    failures.push(format!("rebind `{new_name}`: {error}"));
                }
            }
        }

        if !failures.is_empty() {
            return Err(failures.join("; ").into());
        }
        self.output.reloaded();
        Ok(())
    }

    fn stop_all(mut self, signals: &SignalWatcher, drain: Option<Duration>) {
        let remaining: Vec<ActiveForward> =
            std::mem::take(&mut self.forwards).into_values().collect();
        match drain {
            None => {
                self.escalate_drains();
                drop(remaining);
                self.join_all_drains();
            }
            Some(limit) => {
                if !remaining.is_empty() {
                    self.spawn_drain(remaining, Some(limit), None);
                }
                let deadline = Instant::now().checked_add(limit);
                let mut escalated = false;
                while !self.draining.is_empty() {
                    let timeout = if escalated {
                        None
                    } else {
                        match deadline {
                            Some(d) => match d.checked_duration_since(Instant::now()) {
                                Some(left) => Some(poll_timespec(left)),
                                None => {
                                    self.escalate_drains();
                                    escalated = true;
                                    None
                                }
                            },
                            None => None,
                        }
                    };
                    let mut watch = [
                        PollFd::new(signals, PollFlags::IN),
                        PollFd::new(&*self.drain_wake, PollFlags::IN),
                    ];
                    match poll(&mut watch, timeout.as_ref()) {
                        Ok(_) => {}
                        Err(Errno::INTR) => continue,
                        Err(_) => {
                            self.escalate_drains();
                            break;
                        }
                    }
                    let sig_ready = !watch[0].revents().is_empty();
                    let wake_ready = !watch[1].revents().is_empty();
                    if sig_ready
                        && let Some(sig) = signals.read_signal()
                        && sig != libc::SIGHUP as u32
                        && !escalated
                    {
                        self.escalate_drains();
                        escalated = true;
                    }
                    if wake_ready {
                        let _ = self.reap_drains();
                    }
                }
                self.join_all_drains();
            }
        }
    }
}

/// Non-blocking wakeup descriptor for the command's `poll` loop (`eventfd` on
/// Linux, non-blocking close-on-exec self-pipe on macOS).
struct Notify {
    #[cfg(target_os = "linux")]
    fd: OwnedFd,
    #[cfg(not(target_os = "linux"))]
    read_fd: OwnedFd,
    #[cfg(not(target_os = "linux"))]
    write_fd: OwnedFd,
}

impl Notify {
    fn new() -> io::Result<Notify> {
        #[cfg(target_os = "linux")]
        {
            let fd = eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?;
            Ok(Notify { fd })
        }
        #[cfg(not(target_os = "linux"))]
        {
            let (read_fd, write_fd) = pipe_cloexec_nonblock()?;
            Ok(Notify { read_fd, write_fd })
        }
    }

    fn notify(&self) {
        #[cfg(target_os = "linux")]
        {
            let one = 1u64.to_ne_bytes();
            loop {
                match rustix::io::write(&self.fd, &one) {
                    Ok(_) | Err(Errno::AGAIN) => return,
                    Err(Errno::INTR) => {}
                    Err(_) => return,
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let one = [1u8];
            loop {
                match rustix::io::write(&self.write_fd, &one) {
                    Ok(_) | Err(Errno::AGAIN) => return,
                    Err(Errno::INTR) => {}
                    Err(_) => return,
                }
            }
        }
    }

    fn drain(&self) {
        #[cfg(target_os = "linux")]
        {
            let mut buf = [0u8; 8];
            loop {
                match rustix::io::read(&self.fd, &mut buf) {
                    Ok(_) | Err(Errno::AGAIN) => return,
                    Err(Errno::INTR) => {}
                    Err(_) => return,
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let mut buf = [0u8; 64];
            loop {
                match rustix::io::read(&self.read_fd, &mut buf) {
                    Ok(0) | Err(Errno::AGAIN) => return,
                    Ok(_) => {}
                    Err(Errno::INTR) => {}
                    Err(_) => return,
                }
            }
        }
    }
}

impl AsFd for Notify {
    fn as_fd(&self) -> BorrowedFd<'_> {
        #[cfg(target_os = "linux")]
        {
            self.fd.as_fd()
        }
        #[cfg(not(target_os = "linux"))]
        {
            self.read_fd.as_fd()
        }
    }
}

fn drain_wake_clear(wake: &Notify) {
    wake.drain();
}

#[cfg(not(target_os = "linux"))]
fn pipe_cloexec_nonblock() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as libc::c_int; 2];
    // SAFETY: `fds` is a valid 2-element `c_int` array.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `pipe` succeeded and returned two freshly opened descriptors.
    let read_fd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let write_fd = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    for fd in [&read_fd, &write_fd] {
        use std::os::fd::AsRawFd;
        let raw = fd.as_raw_fd();
        // SAFETY: `F_SETFD` and `FIONBIO` are safe on valid pipe fds.
        if unsafe { libc::fcntl(raw, libc::F_SETFD, libc::FD_CLOEXEC) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let on: libc::c_int = 1;
        if unsafe { libc::ioctl(raw, libc::FIONBIO, &raw const on) } != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok((read_fd, write_fd))
}

fn poll_timespec(duration: Duration) -> Timespec {
    let clamped = duration.min(Duration::from_millis(i32::MAX as u64));
    Timespec {
        tv_sec: i64::try_from(clamped.as_secs()).unwrap_or(i64::MAX),
        tv_nsec: clamped.subsec_nanos().into(),
    }
}

/// Stops or concurrently drains `active` forwards under one shared deadline.
fn stop_forwards(active: Vec<ActiveForward>, drain: Option<Duration>) {
    if active.is_empty() {
        return;
    }
    if let Some(limit) = drain {
        let deadline = Instant::now().checked_add(limit);
        let mut sockets = Vec::new();
        let mut servings = Vec::new();
        for item in active {
            servings.extend(item.servings);
            if let Some(file) = item._socket {
                sockets.push(file);
            }
        }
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
        drop(sockets);
    } else {
        drop(active);
    }
}

/// One live forward managed by [`Manager`].
///
/// Field order matters: `servings` drop before `_socket`.
struct ActiveForward {
    place: Arc<str>,
    listener_spec: ListenerSpec,
    route: Arc<RwLock<Route>>,
    from_control: bool,
    servings: Vec<Serving>,
    _socket: Option<SocketFile>,
}

impl ActiveForward {
    fn stats(&self) -> Stats {
        let mut total = Stats::default();
        for serving in &self.servings {
            let s = serving.stats();
            total.active += s.active;
            total.accepted += s.accepted;
            total.joined += s.joined;
            total.sent += s.sent;
            total.received += s.received;
        }
        total
    }
}

/// A Unix socket file created by this command, removed on drop only if the
/// path still points to the same inode.
pub(crate) struct SocketFile {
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
pub(crate) struct Checked {
    listener_spec: ListenerSpec,
    route: Route,
}

#[derive(Clone, PartialEq, Eq)]
enum Listen {
    Path(PathBuf),
    #[cfg(target_os = "linux")]
    Vsock(vsock::Addr),
    Address(SocketAddr),
}

#[derive(Clone, PartialEq, Eq)]
enum Target {
    Path(PathBuf),
    #[cfg(target_os = "linux")]
    Vsock(vsock::Addr),
    Address(String),
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Target::Path(path) => write!(f, "{}", path.display()),
            #[cfg(target_os = "linux")]
            Target::Vsock(addr) => write!(f, "{addr}"),
            Target::Address(text) => f.write_str(text),
        }
    }
}

fn check_all(forwards: BTreeMap<String, Forward>) -> Result<BTreeMap<String, Checked>, String> {
    let mut checked = BTreeMap::new();
    for (name, forward) in forwards {
        let spec = validate_forward(&name, forward)?;
        checked.insert(name, spec);
    }
    Ok(checked)
}

/// Validates a single named forward (shared by startup, `SIGHUP`, and
/// `--control`).
pub(crate) fn validate_forward(name: &str, forward: Forward) -> Result<Checked, String> {
    let wrong = |what: String| format!("`forwards.{name}`: {what}");
    let listen_place = Place::from_written(&forward.listen);
    let to_place = Place::from_written(&forward.to);
    let datagrams = matches!(forward.protocol, Protocol::Udp);

    if datagrams && forward.connect_limit.is_some() {
        return Err(wrong("`connect_limit` is for TCP".into()));
    }
    if datagrams && forward.keepalive.is_some() {
        return Err(wrong("`keepalive` is for TCP".into()));
    }
    if datagrams
        && matches!(
            (&listen_place, &to_place),
            (Place::Path(_), _) | (_, Place::Path(_))
        )
    {
        return Err(wrong(
            "a Unix socket carries a stream here, which UDP is not".into(),
        ));
    }
    #[cfg(not(target_os = "linux"))]
    if let Place::Vsock(written) = &listen_place {
        return Err(wrong(format!(
            "`listen` is `{written}`: vsock sockets are only supported on Linux"
        )));
    }
    #[cfg(not(target_os = "linux"))]
    if let Place::Vsock(written) = &to_place {
        return Err(wrong(format!(
            "`to` is `{written}`: vsock sockets are only supported on Linux"
        )));
    }
    if datagrams
        && matches!(
            (&listen_place, &to_place),
            (Place::Vsock(_), _) | (_, Place::Vsock(_))
        )
    {
        return Err(wrong(
            "a vsock socket carries a stream here, which UDP is not".into(),
        ));
    }
    if forward.workers > 1 && !matches!(listen_place, Place::Address(_)) {
        return Err(wrong(
            "`workers` greater than 1 requires a TCP or UDP address".into(),
        ));
    }
    if forward.source.is_some() && !matches!(to_place, Place::Address(_)) {
        return Err(wrong(
            "`source` requires a TCP or UDP destination address".into(),
        ));
    }
    if forward.mode.is_some() && !matches!(listen_place, Place::Path(_)) {
        return Err(wrong("`mode` is only for a Unix listening socket".into()));
    }

    let listen = match listen_place {
        Place::Path(path) => Listen::Path(path),
        #[cfg(target_os = "linux")]
        Place::Vsock(written) => {
            let mut addr: vsock::Addr = written
                .parse()
                .map_err(|error| wrong(format!("`listen` is `{written}`: {error}")))?;
            if addr.port == 0 {
                addr.port = vsock::PORT_ANY;
            }
            Listen::Vsock(addr)
        }
        #[cfg(not(target_os = "linux"))]
        Place::Vsock(_) => {
            return Err(wrong("vsock sockets are only supported on Linux".into()));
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
        #[cfg(target_os = "linux")]
        Place::Vsock(written) => {
            let addr: vsock::Addr = written
                .parse()
                .map_err(|error| wrong(format!("`to` is `{written}`: {error}")))?;
            if addr.cid == vsock::CID_ANY || addr.port == 0 || addr.port == vsock::PORT_ANY {
                return Err(wrong(format!(
                    "`to` is `{written}`, which must name a concrete vsock CID and port"
                )));
            }
            Target::Vsock(addr)
        }
        #[cfg(not(target_os = "linux"))]
        Place::Vsock(_) => {
            return Err(wrong("vsock sockets are only supported on Linux".into()));
        }
        Place::Address(to) => {
            if !names_a_port(&to) {
                let takes = "is not the path of a Unix socket, a vsock address, nor a host, a colon and a port";
                return Err(wrong(format!("`to` is `{to}`, which {takes}")));
            }
            Target::Address(to)
        }
    };

    Ok(Checked {
        listener_spec: ListenerSpec {
            listen,
            protocol: forward.protocol,
            max_connections: forward.max_connections,
            workers: forward.workers,
            idle: forward.idle.map(|s| s.0),
            mode: forward.mode.map(|m| m.0),
        },
        route: Route {
            to,
            source: forward.source,
            connect_limit: forward.connect_limit.map_or(CONNECT_LIMIT, |s| s.0),
            limits: Limits {
                max_duration: forward.max_duration.map(|s| s.0),
                max_bytes: forward.max_bytes,
                keepalive: forward.keepalive.map(|s| Keepalive::from_idle(s.0)),
            },
        },
    })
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
    #[cfg(target_os = "linux")]
    Vsock(VsockListener, Checked),
}

impl Taken {
    /// Takes the place that a forward listens at.
    fn new(checked: Checked) -> Result<Taken, String> {
        Ok(match checked.listener_spec.listen {
            Listen::Path(ref path) => {
                let taken = |error: io::Error| format!("{}: {error}", path.display());
                let (listener, file) =
                    listen_at(path, checked.listener_spec.mode).map_err(taken)?;
                Taken::Unix(listener, file, checked)
            }
            #[cfg(target_os = "linux")]
            Listen::Vsock(addr) => {
                let taken = |error: io::Error| format!("{addr}: {error}");
                Taken::Vsock(VsockListener::bind(addr).map_err(taken)?, checked)
            }
            Listen::Address(addr) => {
                let taken = |error: io::Error| format!("{addr}: {error}");
                match checked.listener_spec.protocol {
                    Protocol::Tcp => {
                        let listeners =
                            bind_tcp_workers(addr, checked.listener_spec.workers).map_err(taken)?;
                        Taken::Tcp(listeners, checked)
                    }
                    Protocol::Udp => {
                        let sockets =
                            bind_udp_workers(addr, checked.listener_spec.workers).map_err(taken)?;
                        Taken::Udp(sockets, checked)
                    }
                }
            }
        })
    }

    /// Says where the forward listens, and starts serving all of its workers.
    fn serve(self, output: Output, from_control: bool) -> io::Result<ActiveForward> {
        match self {
            Taken::Tcp(listeners, checked) => {
                let from: Arc<str> = listeners[0].local_addr()?.to_string().into();
                output.listening(&from);
                let route = Arc::new(RwLock::new(checked.route));
                let total_workers = listeners.len();
                let seq = Arc::new(AtomicU64::new(0));
                let mut servings = Vec::with_capacity(total_workers);
                for (index, listener) in listeners.into_iter().enumerate() {
                    let cap =
                        worker_share(checked.listener_spec.max_connections, total_workers, index);
                    let from = Arc::clone(&from);
                    let route = Arc::clone(&route);
                    let seq = Arc::clone(&seq);
                    let output = output.clone();
                    let each = move |connection: tcp::Connection| {
                        let number = next_number(&seq, total_workers, connection.number());
                        let snapshot = route.read().unwrap_or_else(PoisonError::into_inner).clone();
                        carry(connection, number, &from, &snapshot, output.clone());
                    };
                    servings.push(tcp::serve(
                        listener,
                        serve_config(cap, checked.listener_spec.idle),
                        each,
                    )?);
                }
                Ok(ActiveForward {
                    place: from,
                    listener_spec: checked.listener_spec,
                    route,
                    from_control,
                    servings,
                    _socket: None,
                })
            }
            Taken::Unix(listener, file, checked) => {
                let from: Arc<str> = file.path.display().to_string().into();
                output.listening(&from);
                let route = Arc::new(RwLock::new(checked.route));
                let from_cb = Arc::clone(&from);
                let route_cb = Arc::clone(&route);
                let each = move |connection: unix::Connection| {
                    let number = connection.number();
                    let snapshot = route_cb
                        .read()
                        .unwrap_or_else(PoisonError::into_inner)
                        .clone();
                    carry(connection, number, &from_cb, &snapshot, output.clone());
                };
                let serving = unix::serve(
                    listener,
                    serve_config(
                        checked.listener_spec.max_connections,
                        checked.listener_spec.idle,
                    ),
                    each,
                )?;
                Ok(ActiveForward {
                    place: from,
                    listener_spec: checked.listener_spec,
                    route,
                    from_control,
                    servings: vec![serving],
                    _socket: Some(file),
                })
            }
            #[cfg(target_os = "linux")]
            Taken::Vsock(listener, checked) => {
                let from: Arc<str> = listener.local_addr()?.to_string().into();
                output.listening(&from);
                let route = Arc::new(RwLock::new(checked.route));
                let from_cb = Arc::clone(&from);
                let route_cb = Arc::clone(&route);
                let each = move |connection: vsock::Connection| {
                    let number = connection.number();
                    let snapshot = route_cb
                        .read()
                        .unwrap_or_else(PoisonError::into_inner)
                        .clone();
                    carry(connection, number, &from_cb, &snapshot, output.clone());
                };
                let serving = vsock::serve(
                    listener,
                    serve_config(
                        checked.listener_spec.max_connections,
                        checked.listener_spec.idle,
                    ),
                    each,
                )?;
                Ok(ActiveForward {
                    place: from,
                    listener_spec: checked.listener_spec,
                    route,
                    from_control,
                    servings: vec![serving],
                    _socket: None,
                })
            }
            Taken::Udp(sockets, checked) => {
                let from: Arc<str> = format!("{}/udp", sockets[0].local_addr()?).into();
                output.listening(&from);
                let route = Arc::new(RwLock::new(checked.route));
                let total_workers = sockets.len();
                let seq = Arc::new(AtomicU64::new(0));
                let mut servings = Vec::with_capacity(total_workers);
                for (index, socket) in sockets.into_iter().enumerate() {
                    let cap =
                        worker_share(checked.listener_spec.max_connections, total_workers, index);
                    let from = Arc::clone(&from);
                    let route = Arc::clone(&route);
                    let seq = Arc::clone(&seq);
                    let output = output.clone();
                    let each = move |mut connection: udp::Connection| {
                        let number = next_number(&seq, total_workers, connection.number());
                        let snapshot = route.read().unwrap_or_else(PoisonError::into_inner).clone();
                        let reached = match &snapshot.to {
                            Target::Address(to) => toward(to, snapshot.source),
                            Target::Path(_) => Err(io::ErrorKind::Unsupported.into()),
                            #[cfg(target_os = "linux")]
                            Target::Vsock(_) => Err(io::ErrorKind::Unsupported.into()),
                        };
                        match reached {
                            Ok(reached) => {
                                output.joined(&from, number);
                                if let Some(d) = snapshot.limits.max_duration {
                                    connection = connection.max_duration(d);
                                }
                                if let Some(b) = snapshot.limits.max_bytes {
                                    connection = connection.max_bytes(b);
                                }
                                let place = Arc::clone(&from);
                                let end_output = output.clone();
                                connection
                                    .on_end(move |ended| {
                                        end_output.ended(
                                            &place,
                                            number,
                                            ended.sent,
                                            ended.received,
                                        );
                                    })
                                    .join(reached);
                            }
                            Err(error) => output.unreachable(&from, number, &error),
                        }
                    };
                    servings.push(udp::serve(
                        socket,
                        serve_config(cap, checked.listener_spec.idle),
                        each,
                    )?);
                }
                Ok(ActiveForward {
                    place: from,
                    listener_spec: checked.listener_spec,
                    route,
                    from_control,
                    servings,
                    _socket: None,
                })
            }
        }
    }
}

fn serve_config(max_connections: usize, idle: Option<Duration>) -> Config {
    let mut config = Config::new().max_connections(max_connections);
    if let Some(idle) = idle {
        config = config.idle(idle);
    }
    config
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
pub(crate) fn listen_at(path: &Path, mode: Option<u32>) -> io::Result<(UnixListener, SocketFile)> {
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
    if let Some(bits) = mode {
        fs::set_permissions(path, fs::Permissions::from_mode(bits))?;
    }
    Ok((listener, file))
}

/// Opens the other side of a connection of a stream, hands both off to be
/// carried, and logs its lifecycle.
fn carry<C: Stream>(
    connection: Connection<C>,
    number: u64,
    from: &Arc<str>,
    route: &Route,
    output: Output,
) {
    match &route.to {
        Target::Address(to) => match reach(to, route.source, route.connect_limit) {
            Ok(reached) => join_stream(connection, number, from, reached, route.limits, output),
            Err(error) => output.unreachable(from, number, &error),
        },
        Target::Path(to) => match UnixStream::connect(to) {
            Ok(reached) => join_stream(connection, number, from, reached, route.limits, output),
            Err(error) => output.unreachable(from, number, &error),
        },
        #[cfg(target_os = "linux")]
        Target::Vsock(addr) => match VsockStream::connect_timeout(*addr, route.connect_limit) {
            Ok(reached) => join_stream(connection, number, from, reached, route.limits, output),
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
        .on_end(move |ended| {
            output.ended(&place, number, ended.sent, ended.received);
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

/// Delivers `SIGINT`, `SIGTERM`, and `SIGHUP` to the main `poll` loop
/// (`signalfd` on Linux, async-signal-safe self-pipe handler on macOS).
struct SignalWatcher {
    #[cfg(target_os = "linux")]
    fd: OwnedFd,
    #[cfg(not(target_os = "linux"))]
    read_fd: OwnedFd,
    #[cfg(not(target_os = "linux"))]
    _write_fd: OwnedFd,
}

#[cfg(not(target_os = "linux"))]
static SIGNAL_WRITE_FD: AtomicI32 = AtomicI32::new(-1);

#[cfg(not(target_os = "linux"))]
extern "C" fn handle_signal(sig: libc::c_int) {
    let fd = SIGNAL_WRITE_FD.load(Ordering::Acquire);
    if fd >= 0 {
        let byte = sig as u8;
        // SAFETY: `write(2)` is async-signal-safe and `byte` lives on the stack.
        let _ = unsafe { libc::write(fd, (&raw const byte).cast(), 1) };
    }
}

#[cfg(not(target_os = "linux"))]
impl Drop for SignalWatcher {
    fn drop(&mut self) {
        SIGNAL_WRITE_FD.store(-1, Ordering::Release);
    }
}

impl SignalWatcher {
    fn new() -> io::Result<SignalWatcher> {
        #[cfg(target_os = "linux")]
        {
            // SAFETY: `sigset_t` is initialized by `sigemptyset` and populated with
            // standard signals before passing to `pthread_sigmask` and `signalfd`.
            unsafe {
                let mut mask: libc::sigset_t = mem::zeroed();
                if libc::sigemptyset(&raw mut mask) != 0
                    || libc::sigaddset(&raw mut mask, libc::SIGINT) != 0
                    || libc::sigaddset(&raw mut mask, libc::SIGTERM) != 0
                    || libc::sigaddset(&raw mut mask, libc::SIGHUP) != 0
                {
                    return Err(io::Error::last_os_error());
                }
                let err = libc::pthread_sigmask(libc::SIG_BLOCK, &raw const mask, ptr::null_mut());
                if err != 0 {
                    return Err(io::Error::from_raw_os_error(err));
                }
                let fd =
                    libc::signalfd(-1, &raw const mask, libc::SFD_CLOEXEC | libc::SFD_NONBLOCK);
                if fd < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(SignalWatcher {
                    fd: OwnedFd::from_raw_fd(fd),
                })
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            use std::os::fd::AsRawFd;
            let (read_fd, write_fd) = pipe_cloexec_nonblock()?;
            SIGNAL_WRITE_FD.store(write_fd.as_raw_fd(), Ordering::Release);
            // SAFETY: `sigaction` installs an async-signal-safe handler writing
            // one byte to the non-blocking self-pipe.
            unsafe {
                let mut action: libc::sigaction = mem::zeroed();
                action.sa_sigaction = handle_signal as *const () as libc::sighandler_t;
                action.sa_flags = 0;
                if libc::sigemptyset(&raw mut action.sa_mask) != 0 {
                    SIGNAL_WRITE_FD.store(-1, Ordering::Release);
                    return Err(io::Error::last_os_error());
                }
                for sig in [libc::SIGINT, libc::SIGTERM, libc::SIGHUP] {
                    if libc::sigaction(sig, &raw const action, std::ptr::null_mut()) != 0 {
                        SIGNAL_WRITE_FD.store(-1, Ordering::Release);
                        return Err(io::Error::last_os_error());
                    }
                }
            }
            Ok(SignalWatcher {
                read_fd,
                _write_fd: write_fd,
            })
        }
    }

    fn read_signal(&self) -> Option<u32> {
        #[cfg(target_os = "linux")]
        {
            let mut raw = [0u8; size_of::<libc::signalfd_siginfo>()];
            loop {
                match rustix::io::read(&self.fd, &mut raw) {
                    Ok(n) if n == raw.len() => {
                        // SAFETY: `raw` holds a complete `signalfd_siginfo` written by the kernel.
                        let info: libc::signalfd_siginfo =
                            unsafe { ptr::read_unaligned(raw.as_ptr().cast()) };
                        return Some(info.ssi_signo);
                    }
                    Ok(_) => return None,
                    Err(Errno::INTR) => {}
                    Err(_) => return None,
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let mut byte = [0u8; 1];
            loop {
                match rustix::io::read(&self.read_fd, &mut byte) {
                    Ok(1) => return Some(u32::from(byte[0])),
                    Ok(_) => return None,
                    Err(Errno::INTR) => {}
                    Err(_) => return None,
                }
            }
        }
    }
}

impl AsFd for SignalWatcher {
    fn as_fd(&self) -> BorrowedFd<'_> {
        #[cfg(target_os = "linux")]
        {
            self.fd.as_fd()
        }
        #[cfg(not(target_os = "linux"))]
        {
            self.read_fd.as_fd()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_durations_and_rejects_malformed_or_overflowing_spans() {
        assert_eq!("0s".parse::<Span>().unwrap().0, Duration::ZERO);
        assert_eq!(
            "250ns".parse::<Span>().unwrap().0,
            Duration::from_nanos(250)
        );
        assert_eq!("50us".parse::<Span>().unwrap().0, Duration::from_micros(50));
        assert_eq!("50µs".parse::<Span>().unwrap().0, Duration::from_micros(50));
        assert_eq!(
            "300ms".parse::<Span>().unwrap().0,
            Duration::from_millis(300)
        );
        assert_eq!("10s".parse::<Span>().unwrap().0, Duration::from_secs(10));
        assert_eq!("2m".parse::<Span>().unwrap().0, Duration::from_secs(120));
        assert_eq!(
            "1h 30m 5s".parse::<Span>().unwrap().0,
            Duration::from_secs(5405)
        );
        assert_eq!(
            "1d2h500ms".parse::<Span>().unwrap().0,
            Duration::from_secs(93_600) + Duration::from_millis(500)
        );

        for bad in [
            "",
            "   ",
            "10",
            "s",
            "-5s",
            "10w",
            "99999999999999999999s",
            "18446744073709551615d",
        ] {
            assert!(bad.parse::<Span>().is_err(), "expected error for `{bad}`");
        }
    }
}
