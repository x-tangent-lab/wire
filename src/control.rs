//! Optional Unix control socket for dynamically adding, dropping, listing,
//! and inspecting running forwards on the `wire` command.
//!
//! Speaks a simple newline-delimited protocol over an owner-only (`0o600`)
//! Unix stream socket:
//!
//! - `add <name> <key=value>...` -> `ok <name> <place>` | `err <reason>`
//! - `drop <name> [drain=<duration>]` -> `ok <name>` | `err <reason>`
//! - `list` -> `ok <count>` followed by `<name> <place> -> <to>` lines
//! - `stats [name]` -> `ok <count>` followed by
//!   `<name> active=<n> accepted=<n> joined=<n> sent=<n> received=<n>` lines

use std::env;
use std::io::{self, BufRead, BufReader, ErrorKind, Write};
use std::net::IpAddr;
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::Duration;

use clic::Written;

use crate::{FileMode, Forward, Manager, Protocol, SocketFile, Span, listen_at, validate_forward};

/// Maximum length of a single control command line.
const MAX_LINE: usize = 8192;

/// Read/write timeout for one control client so a stalled peer cannot block
/// the main signal/control loop.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(2);

/// Bound Unix control socket and its inode-checked cleanup guard.
///
/// Field order matters: `listener` drops before `_file`.
pub(crate) struct ControlServer {
    listener: UnixListener,
    _file: SocketFile,
}

impl ControlServer {
    /// Binds an owner-only (`0o600`) non-blocking control Unix socket at `path`.
    pub(crate) fn bind(path: &Path) -> io::Result<ControlServer> {
        let (listener, file) = listen_at(path, Some(0o600))?;
        listener.set_nonblocking(true)?;
        Ok(ControlServer {
            listener,
            _file: file,
        })
    }

    /// Accepts all currently queued control clients and serves their commands.
    pub(crate) fn accept_and_serve(&self, manager: &mut Manager) {
        loop {
            match self.listener.accept() {
                Ok((stream, _)) => serve_client(stream, manager),
                Err(err)
                    if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) =>
                {
                    return;
                }
                Err(_) => return,
            }
        }
    }
}

impl AsFd for ControlServer {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.listener.as_fd()
    }
}

fn serve_client(stream: UnixStream, manager: &mut Manager) {
    if stream.set_nonblocking(false).is_err()
        || stream.set_read_timeout(Some(CLIENT_TIMEOUT)).is_err()
        || stream.set_write_timeout(Some(CLIENT_TIMEOUT)).is_err()
    {
        return;
    }
    let mut reader = BufReader::new(&stream);
    let mut writer = &stream;
    let mut line = Vec::new();
    loop {
        line.clear();
        match read_bounded_line(&mut reader, &mut line) {
            Ok(LineRead::Eof) => return,
            Ok(LineRead::TooLong) => {
                let _ = writeln!(writer, "err command line exceeds {MAX_LINE} bytes");
                let _ = writer.flush();
                return;
            }
            Ok(LineRead::Line) => {}
            Err(_) => return,
        }
        let Ok(text) = std::str::from_utf8(&line) else {
            let _ = writeln!(writer, "err command must be valid UTF-8");
            let _ = writer.flush();
            continue;
        };
        let trimmed = text.trim();
        if trimmed.is_empty() {
            continue;
        }
        let reply = handle_command(trimmed, manager);
        if writer.write_all(reply.as_bytes()).is_err() || writer.flush().is_err() {
            return;
        }
    }
}

enum LineRead {
    Eof,
    Line,
    TooLong,
}

fn read_bounded_line(
    reader: &mut BufReader<&UnixStream>,
    out: &mut Vec<u8>,
) -> io::Result<LineRead> {
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(if out.is_empty() {
                LineRead::Eof
            } else {
                LineRead::Line
            });
        }
        if let Some(pos) = available.iter().position(|&b| b == b'\n') {
            if out.len() + pos > MAX_LINE {
                reader.consume(pos + 1);
                return Ok(LineRead::TooLong);
            }
            out.extend_from_slice(&available[..pos]);
            reader.consume(pos + 1);
            return Ok(LineRead::Line);
        }
        if out.len() + available.len() > MAX_LINE {
            let len = available.len();
            reader.consume(len);
            return Ok(LineRead::TooLong);
        }
        let len = available.len();
        out.extend_from_slice(available);
        reader.consume(len);
    }
}

fn handle_command(line: &str, manager: &mut Manager) -> String {
    let tokens = match split_tokens(line) {
        Ok(tokens) => tokens,
        Err(err) => return format!("err {err}\n"),
    };
    let Some((cmd, rest)) = tokens.split_first() else {
        return String::new();
    };
    match cmd.as_str() {
        "add" => handle_add(rest, manager),
        "drop" => handle_drop(rest, manager),
        "list" => handle_list(rest, manager),
        "stats" => handle_stats(rest, manager),
        other => format!("err unknown command `{other}` (expected: add, drop, list, stats)\n"),
    }
}

fn handle_add(args: &[String], manager: &mut Manager) -> String {
    let Some((name, pairs)) = args.split_first() else {
        return "err usage: add <name> listen=<place> to=<target> [<key>=<value>...]\n".into();
    };
    if name.is_empty() || name.contains(char::is_whitespace) {
        return "err forward name must be a non-empty word\n".into();
    }
    if manager.contains(name) {
        return format!("err forward `{name}` already exists\n");
    }
    let forward = match parse_forward(pairs) {
        Ok(forward) => forward,
        Err(err) => return format!("err {err}\n"),
    };
    let checked = match validate_forward(name, forward) {
        Ok(checked) => checked,
        Err(err) => return format!("err {err}\n"),
    };
    match manager.add_control(name.clone(), checked) {
        Ok(place) => format!("ok {name} {place}\n"),
        Err(err) => format!("err {err}\n"),
    }
}

fn handle_drop(args: &[String], manager: &mut Manager) -> String {
    let Some((name, extra)) = args.split_first() else {
        return "err usage: drop <name> [drain=<duration>]\n".into();
    };
    let mut drain = None;
    for arg in extra {
        let Some(value) = arg.strip_prefix("drain=") else {
            return format!("err unknown option `{arg}` (expected `drain=<duration>`)\n");
        };
        match humantime::parse_duration(value) {
            Ok(dur) => drain = Some(dur),
            Err(err) => return format!("err invalid `drain` duration `{value}`: {err}\n"),
        }
    }
    match manager.drop_forward(name, drain) {
        Ok(()) => format!("ok {name}\n"),
        Err(err) => format!("err {err}\n"),
    }
}

fn handle_list(args: &[String], manager: &Manager) -> String {
    if !args.is_empty() {
        return "err usage: list\n".into();
    }
    let entries = manager.list();
    let mut out = format!("ok {}\n", entries.len());
    for (name, place, to) in entries {
        out.push_str(&format!("{name} {place} -> {to}\n"));
    }
    out
}

fn handle_stats(args: &[String], manager: &Manager) -> String {
    if args.len() > 1 {
        return "err usage: stats [name]\n".into();
    }
    let filter = args.first().map(String::as_str);
    let rows = match manager.stats(filter) {
        Ok(rows) => rows,
        Err(err) => return format!("err {err}\n"),
    };
    let mut out = format!("ok {}\n", rows.len());
    for (name, s) in rows {
        out.push_str(&format!(
            "{name} active={} accepted={} joined={} sent={} received={}\n",
            s.active, s.accepted, s.joined, s.sent, s.received
        ));
    }
    out
}

fn parse_forward(pairs: &[String]) -> Result<Forward, String> {
    let cwd = env::current_dir().ok();
    let mut listen: Option<Written> = None;
    let mut to: Option<Written> = None;
    let mut protocol = Protocol::Tcp;
    let mut max_connections: usize = 1024;
    let mut workers: usize = 1;
    let mut connect_limit: Option<Span> = None;
    let mut idle: Option<Span> = None;
    let mut max_duration: Option<Span> = None;
    let mut max_bytes: Option<u64> = None;
    let mut keepalive: Option<Span> = None;
    let mut source: Option<IpAddr> = None;
    let mut mode: Option<FileMode> = None;

    for token in pairs {
        let Some((key, value)) = token.split_once('=') else {
            return Err(format!("expected `key=value`, got `{token}`"));
        };
        let key = key.trim_start_matches("--");
        match key {
            "listen" => {
                listen = Some(Written {
                    text: value.to_owned(),
                    folder: cwd.clone(),
                });
            }
            "to" => {
                to = Some(Written {
                    text: value.to_owned(),
                    folder: cwd.clone(),
                });
            }
            "protocol" => {
                protocol = match value {
                    "tcp" => Protocol::Tcp,
                    "udp" => Protocol::Udp,
                    other => {
                        return Err(format!(
                            "unknown protocol `{other}` (expected `tcp` or `udp`)"
                        ));
                    }
                };
            }
            "max_connections" => {
                max_connections = value
                    .parse()
                    .map_err(|err| format!("invalid `max_connections` `{value}`: {err}"))?;
            }
            "workers" => {
                workers = value
                    .parse()
                    .map_err(|err| format!("invalid `workers` `{value}`: {err}"))?;
                if workers < 1 {
                    return Err("`workers` must be at least 1".into());
                }
            }
            "connect_limit" => {
                connect_limit = Some(
                    value
                        .parse()
                        .map_err(|err| format!("invalid `connect_limit` `{value}`: {err}"))?,
                );
            }
            "idle" => {
                idle = Some(
                    value
                        .parse()
                        .map_err(|err| format!("invalid `idle` `{value}`: {err}"))?,
                );
            }
            "max_duration" => {
                max_duration = Some(
                    value
                        .parse()
                        .map_err(|err| format!("invalid `max_duration` `{value}`: {err}"))?,
                );
            }
            "max_bytes" => {
                max_bytes = Some(
                    value
                        .parse()
                        .map_err(|err| format!("invalid `max_bytes` `{value}`: {err}"))?,
                );
            }
            "keepalive" => {
                keepalive = Some(
                    value
                        .parse()
                        .map_err(|err| format!("invalid `keepalive` `{value}`: {err}"))?,
                );
            }
            "source" => {
                source = Some(
                    value
                        .parse()
                        .map_err(|err| format!("invalid `source` `{value}`: {err}"))?,
                );
            }
            "mode" => {
                mode = Some(
                    value
                        .parse()
                        .map_err(|err| format!("invalid `mode` `{value}`: {err}"))?,
                );
            }
            other => return Err(format!("unknown key `{other}`")),
        }
    }

    let listen = listen.ok_or_else(|| "missing required key `listen`".to_owned())?;
    let to = to.ok_or_else(|| "missing required key `to`".to_owned())?;
    Ok(Forward {
        listen,
        to,
        protocol,
        max_connections,
        workers,
        connect_limit,
        idle,
        max_duration,
        max_bytes,
        keepalive,
        source,
        mode,
    })
}

/// Splits a whitespace-delimited command line, honoring single and double quotes.
fn split_tokens(line: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut quote: Option<char> = None;
    let mut chars = line.chars().peekable();
    while let Some(ch) = chars.next() {
        match quote {
            Some(q) if ch == q => quote = None,
            Some('"') if ch == '\\' => {
                if let Some(escaped) = chars.next() {
                    current.push(escaped);
                } else {
                    return Err("unterminated escape sequence".into());
                }
            }
            Some(_) => current.push(ch),
            None if ch == '\'' || ch == '"' => {
                quote = Some(ch);
                in_token = true;
            }
            None if ch.is_whitespace() => {
                if in_token {
                    out.push(std::mem::take(&mut current));
                    in_token = false;
                }
            }
            None => {
                current.push(ch);
                in_token = true;
            }
        }
    }
    if quote.is_some() {
        return Err("unterminated quote".into());
    }
    if in_token {
        out.push(current);
    }
    Ok(out)
}
