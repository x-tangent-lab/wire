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
use std::io::{self, ErrorKind, Read, Write};
use std::net::IpAddr;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;

use clic::Written;
use rustix::event::{PollFd, PollFlags};

use crate::{
    DEFAULT_MAX_CONNECTIONS, DEFAULT_PROTOCOL, DEFAULT_WORKERS, DropOutcome, FileMode, Forward,
    Manager, Protocol, SocketFile, Span, listen_at, validate_forward,
};

/// Maximum length of a single control command line.
const MAX_LINE: usize = 8192;

/// Maximum number of concurrent connected control clients.
const MAX_CLIENTS: usize = 64;

/// Maximum queued unread reply bytes per control client.
const MAX_OUTBUF: usize = 256 * 1024;

/// Bound Unix control socket, its non-blocking clients, and its inode-checked
/// cleanup guard.
///
/// Field order matters: `clients` and `listener` drop before `_file`.
pub(crate) struct ControlServer {
    clients: Vec<ControlClient>,
    next_id: u64,
    listener: UnixListener,
    _file: SocketFile,
}

impl ControlServer {
    /// Binds an owner-only (`0o600`) non-blocking control Unix socket at `path`.
    pub(crate) fn bind(path: &Path) -> io::Result<ControlServer> {
        let (listener, file) = listen_at(path, Some(0o600))?;
        listener.set_nonblocking(true)?;
        Ok(ControlServer {
            clients: Vec::new(),
            next_id: 0,
            listener,
            _file: file,
        })
    }

    /// Number of currently connected control clients.
    pub(crate) fn client_count(&self) -> usize {
        self.clients.len()
    }

    /// Registers the control listener and all active clients into `watch`.
    ///
    /// Pushes `1 + self.clients.len()` entries: index `0` is the listener
    /// (armed only while below [`MAX_CLIENTS`]), followed by each client in
    /// order.
    pub(crate) fn push_poll_fds<'a>(&'a self, watch: &mut Vec<PollFd<'a>>) {
        let listen_flags = if self.clients.len() < MAX_CLIENTS {
            PollFlags::IN
        } else {
            PollFlags::empty()
        };
        watch.push(PollFd::new(&self.listener, listen_flags));
        for client in &self.clients {
            watch.push(PollFd::new(&client.stream, client.poll_flags()));
        }
    }

    /// Processes ready events returned by `poll` for the entries pushed by
    /// [`push_poll_fds`](Self::push_poll_fds).
    pub(crate) fn handle_events(&mut self, revents: &[PollFlags], manager: &mut Manager) {
        let mut idx = 0usize;
        self.clients.retain_mut(|client| {
            let flags = revents.get(1 + idx).copied().unwrap_or(PollFlags::empty());
            idx += 1;
            if flags.is_empty() {
                return true;
            }
            client.handle_event(flags, manager)
        });

        if revents.first().is_some_and(|f| f.contains(PollFlags::IN)) {
            while self.clients.len() < MAX_CLIENTS {
                match self.listener.accept() {
                    Ok((stream, _)) => {
                        if stream.set_nonblocking(true).is_ok() {
                            self.next_id += 1;
                            self.clients.push(ControlClient::new(self.next_id, stream));
                        }
                    }
                    Err(err)
                        if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) =>
                    {
                        break;
                    }
                    Err(_) => break,
                }
            }
        }
    }

    /// Delivers completed asynchronous replies (such as finished background
    /// `drop` drains) to their originating clients and resumes any pipelined
    /// input buffered behind them.
    pub(crate) fn deliver_replies(&mut self, replies: Vec<(u64, String)>, manager: &mut Manager) {
        for (client_id, reply) in replies {
            let Some(pos) = self.clients.iter().position(|c| c.id == client_id) else {
                continue;
            };
            let keep = self.clients[pos].deliver_deferred(&reply, manager);
            if !keep {
                self.clients.remove(pos);
            }
        }
    }
}

struct ControlClient {
    id: u64,
    stream: UnixStream,
    inbuf: Vec<u8>,
    outbuf: Vec<u8>,
    out_offset: usize,
    pending_replies: usize,
    closing: bool,
}

impl ControlClient {
    fn new(id: u64, stream: UnixStream) -> ControlClient {
        ControlClient {
            id,
            stream,
            inbuf: Vec::new(),
            outbuf: Vec::new(),
            out_offset: 0,
            pending_replies: 0,
            closing: false,
        }
    }

    fn has_pending_output(&self) -> bool {
        self.out_offset < self.outbuf.len()
    }

    fn poll_flags(&self) -> PollFlags {
        let mut flags = PollFlags::empty();
        if !self.closing
            && self.pending_replies == 0
            && self.outbuf.len().saturating_sub(self.out_offset) < MAX_OUTBUF
        {
            flags |= PollFlags::IN;
        }
        if self.has_pending_output() {
            flags |= PollFlags::OUT;
        }
        flags
    }

    /// Writes as much queued output as the socket accepts without blocking.
    /// Returns `false` if the socket broke and the client should be closed.
    fn flush_output(&mut self) -> bool {
        while self.out_offset < self.outbuf.len() {
            match self.stream.write(&self.outbuf[self.out_offset..]) {
                Ok(0) => return false,
                Ok(n) => self.out_offset += n,
                Err(err) if err.kind() == ErrorKind::Interrupted => {}
                Err(err) if err.kind() == ErrorKind::WouldBlock => return true,
                Err(_) => return false,
            }
        }
        self.outbuf.clear();
        self.out_offset = 0;
        true
    }

    /// Appends `reply` and attempts an immediate non-blocking flush.
    /// Returns `false` if the client exceeded `MAX_OUTBUF` or the socket broke.
    fn enqueue_reply(&mut self, reply: &str) -> bool {
        if reply.is_empty() {
            return true;
        }
        if self.out_offset > 0 && self.out_offset == self.outbuf.len() {
            self.outbuf.clear();
            self.out_offset = 0;
        }
        if self.outbuf.len().saturating_sub(self.out_offset) + reply.len() > MAX_OUTBUF {
            return false;
        }
        self.outbuf.extend_from_slice(reply.as_bytes());
        self.flush_output()
    }

    /// Services ready I/O on this client without blocking. Returns `false`
    /// when the client should be removed.
    fn handle_event(&mut self, revents: PollFlags, manager: &mut Manager) -> bool {
        if revents.contains(PollFlags::OUT) && !self.flush_output() {
            return false;
        }
        if !self.closing
            && self.pending_replies == 0
            && revents.intersects(PollFlags::IN | PollFlags::HUP | PollFlags::ERR)
        {
            let mut chunk = [0u8; 4096];
            loop {
                match self.stream.read(&mut chunk) {
                    Ok(0) => {
                        if !self.inbuf.is_empty() {
                            let trailing = std::mem::take(&mut self.inbuf);
                            if !self.process_line(&trailing, manager) {
                                return false;
                            }
                        }
                        self.closing = true;
                        break;
                    }
                    Ok(n) => {
                        self.inbuf.extend_from_slice(&chunk[..n]);
                        if !self.drain_lines(manager) {
                            return false;
                        }
                        if self.closing || self.pending_replies > 0 {
                            break;
                        }
                    }
                    Err(err) if err.kind() == ErrorKind::Interrupted => {}
                    Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                    Err(_) => return false,
                }
            }
        }
        if self.closing {
            if !self.flush_output() {
                return false;
            }
            return self.has_pending_output() || self.pending_replies > 0;
        }
        true
    }

    /// Delivers one deferred reply and resumes any buffered lines behind it.
    fn deliver_deferred(&mut self, reply: &str, manager: &mut Manager) -> bool {
        self.pending_replies = self.pending_replies.saturating_sub(1);
        if !self.enqueue_reply(reply) {
            return false;
        }
        if self.pending_replies == 0 && !self.inbuf.is_empty() && !self.drain_lines(manager) {
            return false;
        }
        if self.closing {
            if !self.flush_output() {
                return false;
            }
            return self.has_pending_output() || self.pending_replies > 0;
        }
        true
    }

    fn drain_lines(&mut self, manager: &mut Manager) -> bool {
        let mut start = 0usize;
        while self.pending_replies == 0
            && let Some(rel) = self.inbuf[start..].iter().position(|&b| b == b'\n')
        {
            if rel > MAX_LINE {
                self.inbuf.clear();
                self.closing = true;
                return self.enqueue_reply(&format!("err command line exceeds {MAX_LINE} bytes\n"));
            }
            let line = self.inbuf[start..start + rel].to_vec();
            start += rel + 1;
            if !self.process_line(&line, manager) {
                return false;
            }
        }
        if start > 0 {
            self.inbuf.drain(..start);
        }
        if self.pending_replies == 0 && self.inbuf.len() > MAX_LINE {
            self.inbuf.clear();
            self.closing = true;
            return self.enqueue_reply(&format!("err command line exceeds {MAX_LINE} bytes\n"));
        }
        true
    }

    fn process_line(&mut self, bytes: &[u8], manager: &mut Manager) -> bool {
        let Ok(text) = std::str::from_utf8(bytes) else {
            return self.enqueue_reply("err command must be valid UTF-8\n");
        };
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return true;
        }
        match handle_command(trimmed, self.id, manager) {
            CommandReply::Immediate(reply) => self.enqueue_reply(&reply),
            CommandReply::Deferred => {
                self.pending_replies += 1;
                true
            }
        }
    }
}

enum CommandReply {
    Immediate(String),
    Deferred,
}

fn handle_command(line: &str, client_id: u64, manager: &mut Manager) -> CommandReply {
    let tokens = match split_tokens(line) {
        Ok(tokens) => tokens,
        Err(err) => return CommandReply::Immediate(format!("err {err}\n")),
    };
    let Some((cmd, rest)) = tokens.split_first() else {
        return CommandReply::Immediate(String::new());
    };
    match cmd.as_str() {
        "add" => CommandReply::Immediate(handle_add(rest, manager)),
        "drop" => handle_drop(rest, client_id, manager),
        "list" => CommandReply::Immediate(handle_list(rest, manager)),
        "stats" => CommandReply::Immediate(handle_stats(rest, manager)),
        other => CommandReply::Immediate(format!(
            "err unknown command `{other}` (expected: add, drop, list, stats)\n"
        )),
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

fn handle_drop(args: &[String], client_id: u64, manager: &mut Manager) -> CommandReply {
    let Some((name, extra)) = args.split_first() else {
        return CommandReply::Immediate("err usage: drop <name> [drain=<duration>]\n".into());
    };
    let mut drain = None;
    for arg in extra {
        let Some(value) = arg.strip_prefix("drain=") else {
            return CommandReply::Immediate(format!(
                "err unknown option `{arg}` (expected `drain=<duration>`)\n"
            ));
        };
        match humantime::parse_duration(value) {
            Ok(dur) => drain = Some(dur),
            Err(err) => {
                return CommandReply::Immediate(format!(
                    "err invalid `drain` duration `{value}`: {err}\n"
                ));
            }
        }
    }
    match manager.drop_forward(name, drain, client_id) {
        Ok(DropOutcome::Done) => CommandReply::Immediate(format!("ok {name}\n")),
        Ok(DropOutcome::Deferred) => CommandReply::Deferred,
        Err(err) => CommandReply::Immediate(format!("err {err}\n")),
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
    let mut protocol = DEFAULT_PROTOCOL;
    let mut max_connections: usize = DEFAULT_MAX_CONNECTIONS;
    let mut workers: usize = DEFAULT_WORKERS;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_tokens_handles_quotes_escapes_and_errors() {
        assert_eq!(split_tokens("").unwrap(), Vec::<String>::new());
        assert_eq!(split_tokens("   \t  ").unwrap(), Vec::<String>::new());
        assert_eq!(
            split_tokens(r#"add web listen="/tmp/my sock" to='127.0.0.1:80'"#).unwrap(),
            vec!["add", "web", "listen=/tmp/my sock", "to=127.0.0.1:80"]
        );
        assert_eq!(
            split_tokens(r#"say "a\"b\\c" 'a\b' "" ''"#).unwrap(),
            vec!["say", r#"a"b\c"#, r"a\b", "", ""]
        );
        assert!(split_tokens(r#"add "unclosed"#).is_err());
        assert!(split_tokens("add 'unclosed").is_err());
        assert!(split_tokens(r#"add "dangling\"#).is_err());
    }
}
