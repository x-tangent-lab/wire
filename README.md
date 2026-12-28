# wire

[![CI](https://github.com/x-tangent-lab/wire/actions/workflows/ci.yml/badge.svg)](https://github.com/x-tangent-lab/wire/actions/workflows/ci.yml)
[![Crates.io](https://img.shields.io/crates/v/x-tangent-lab-wire)](https://crates.io/crates/x-tangent-lab-wire)
[![docs.rs](https://img.shields.io/docsrs/x-tangent-lab-wire)](https://docs.rs/x-tangent-lab-wire)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-0f766e)](https://github.com/x-tangent-lab/wire/blob/main/LICENSE-MIT)

Serve a socket and join each connection to another — a protocol-agnostic L4 forwarding and stream-bridging library for TCP, Unix sockets, Linux `AF_VSOCK`, and UDP (`epoll` + `splice(2)` on Linux, `kqueue` on macOS), with an optional `wire` CLI daemon built on [`clic`](https://github.com/x-tangent-lab/clic).

![wire architecture](https://raw.githubusercontent.com/x-tangent-lab/wire/main/docs/architecture.svg)

## Install

```toml
[dependencies]
wire = { package = "x-tangent-lab-wire", version = "0.1.0" }
```

```bash
cargo install x-tangent-lab-wire --features command
```

Prebuilt Linux (`x86_64-unknown-linux-musl`) and macOS (`aarch64-apple-darwin`) CLI binaries are attached to [GitHub Releases](https://github.com/x-tangent-lab/wire/releases). Supports Linux and macOS (`AF_VSOCK` is Linux-only).

## Quick Start

`cargo test --doc` runs the Rust examples below.

### Forward TCP, Unix, and UDP ports

Describe static forwards in `forward.toml` (relative Unix paths resolve from the config file's directory):

```toml
# forward.toml
[forwards.web]
listen = "127.0.0.1:8739"
to = "127.0.0.1:8741"

[forwards.socket]
listen = "127.0.0.1:8751"
to = "./served.sock"
```

Add an extra UDP forward on the command line via the `f.<name>.*` shortcut:

```console
$ wire -c forward.toml f.udp.listen=127.0.0.1:8745 f.udp.to=127.0.0.1:8747 f.udp.protocol=udp
listening on 127.0.0.1:8751
listening on 127.0.0.1:8745/udp
listening on 127.0.0.1:8739
```

<details>
<summary>The same with the library</summary>

```rust
use std::error::Error;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream, UdpSocket};
use std::os::unix::net::{UnixListener, UnixStream};
use std::thread;

use wire::{Config, tcp, udp};

fn main() -> Result<(), Box<dyn Error>> {
    // A TCP server that greets whoever connects.
    let server = TcpListener::bind("127.0.0.1:0")?;
    let greeter = server.local_addr()?;
    thread::spawn(move || {
        if let Ok((mut connection, _)) = server.accept() {
            let _ = connection.write_all(b"hello from the server\n");
        }
    });
    // A Unix socket server that echoes what it receives.
    let path = std::env::temp_dir().join(format!("wire-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let server = UnixListener::bind(&path)?;
    thread::spawn(move || {
        for connection in server.incoming() {
            let Ok(mut connection) = connection else { break };
            let mut sent = Vec::new();
            let _ = connection.read_to_end(&mut sent);
            let _ = connection.write_all(&sent);
        }
    });
    // A UDP server that replies in upper case.
    let server = UdpSocket::bind("127.0.0.1:0")?;
    let shouter = server.local_addr()?;
    thread::spawn(move || {
        let mut datagram = [0u8; 64];
        while let Ok((length, sender)) = server.recv_from(&mut datagram) {
            let _ = server.send_to(&datagram[..length].to_ascii_uppercase(), sender);
        }
    });

    // Forward TCP -> TCP with up to 16 concurrent connections.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let web = listener.local_addr()?;
    let _web = tcp::serve(
        listener,
        Config::new().max_connections(16),
        move |connection| {
            if let Ok(server) = TcpStream::connect(greeter) {
                connection.join(server);
            }
        },
    )?;
    // Cross-transport forward: TCP -> Unix stream.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let socket = listener.local_addr()?;
    let to = path.clone();
    let _socket = tcp::serve(
        listener,
        Config::new().max_connections(16),
        move |connection| {
            if let Ok(reached) = UnixStream::connect(&to) {
                connection.join(reached);
            }
        },
    )?;
    // Forward UDP with default 2-minute idle timeout (RFC 4787) and IP_PKTINFO replies.
    let listener = UdpSocket::bind("127.0.0.1:0")?;
    let datagrams = listener.local_addr()?;
    let _datagrams = udp::serve(listener, Config::default(), move |connection| {
        let toward = UdpSocket::bind("127.0.0.1:0");
        if let Ok(toward) = toward.and_then(|socket| socket.connect(shouter).map(|()| socket)) {
            connection.join(toward);
        }
    })?;

    let mut greeting = String::new();
    TcpStream::connect(web)?.read_to_string(&mut greeting)?;
    assert_eq!(greeting, "hello from the server\n");

    let mut client = TcpStream::connect(socket)?;
    client.write_all(b"through the port")?;
    client.shutdown(Shutdown::Write)?;
    let mut answer = String::new();
    client.read_to_string(&mut answer)?;
    assert_eq!(answer, "through the port");
    std::fs::remove_file(path)?;

    let sender = UdpSocket::bind("127.0.0.1:0")?;
    sender.send_to(b"ping", datagrams)?;
    let mut answer = [0u8; 64];
    let (length, from) = sender.recv_from(&mut answer)?;
    assert_eq!(&answer[..length], b"PING");
    // Replies leave from the address the sender wrote to.
    assert_eq!(from, datagrams);
    Ok(())
}
```

</details>

### Inspect a connection, prepend sniffed bytes, and drain cleanly

Only the library does this: a synchronous callback on a cached worker inspects leading bytes, attaches per-connection limits, and hands both sockets off to the event loop. UDP exposes the equivalent via `from()`, `to()`, and `first()`.

<details>
<summary>With the library</summary>

```rust
use std::error::Error;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

fn main() -> Result<(), Box<dyn Error>> {
    // A server that echoes what it receives.
    let server = TcpListener::bind("127.0.0.1:0")?;
    let served = server.local_addr()?;
    thread::spawn(move || {
        for connection in server.incoming().flatten() {
            let _ = std::io::copy(&mut &connection, &mut &connection);
        }
    });

    // Accept only clients starting with `hello:`, replay the sniffed prefix via
    // `prepend`, apply per-connection `idle` and `max_bytes`, and record `Ended`.
    let (teller, carried) = mpsc::channel();
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?;
    let serving = wire::tcp::serve(
        listener,
        wire::Config::new().max_connections(16),
        move |connection| {
            let mut prefix = [0u8; 6];
            let mut client = connection.client();
            if client.read_exact(&mut prefix).is_ok() && &prefix == b"hello:" {
                if let Ok(server) = TcpStream::connect(served) {
                    let number = connection.number();
                    let teller = teller.clone();
                    connection
                        .prepend(prefix)
                        .idle(Some(Duration::from_secs(30)))
                        .max_bytes(1024)
                        .on_end(move |ended| {
                            let _ = teller.send((number, ended.sent, ended.received, ended.reason));
                        })
                        .join(server);
                }
            }
        },
    )?;

    // First client fails the check and closes immediately.
    let mut client = TcpStream::connect(port)?;
    client.write_all(b"sesame")?;
    let mut answer = String::new();
    client.read_to_string(&mut answer)?;
    assert_eq!(answer, "");

    // Second client passes; the sniffed prefix and trailing payload both arrive.
    let mut client = TcpStream::connect(port)?;
    client.write_all(b"hello:ping")?;
    client.shutdown(Shutdown::Write)?;
    client.read_to_string(&mut answer)?;
    assert_eq!(answer, "hello:ping");
    assert_eq!(carried.recv()?, (2, 10, 10, wire::EndReason::Eof));

    // Gracefully drain and inspect final atomic counters.
    let stats = serving.drain(Some(Duration::from_secs(1)));
    assert_eq!(stats.accepted, 2);
    assert_eq!(stats.joined, 1);
    assert_eq!((stats.sent, stats.received), (10, 10));
    Ok(())
}
```

</details>

## Scope

- **Unified L4 serving & bridging:** serve `TcpListener`, `UnixListener`, Linux `vsock::VsockListener`, or `UdpSocket`, or bridge any two already-open `Stream`s directly via `Bridge` — any stream kind joins seamlessly to any other (`TCP ↔ Unix ↔ vsock`).
- **O(1) event-loop data plane:** one non-blocking event loop per served socket (`epoll` + shared-pipe `splice(2)` + `recvmmsg`/`sendmmsg` on Linux; `kqueue` + shared scratch buffer + `recvmsg`/`sendmsg` on macOS), cached decision workers with panic recovery (`Config::on_event`), lazy-repush deadline heap, and `SO_REUSEPORT` multi-core scaling (`tcp::bind_reuseport`, `udp::bind_reuseport`).
- **Per-connection controls & lifecycle handles:** symmetric `prepend` / `prepend_to_client`, per-connection `idle`, `max_duration`, `max_bytes`, and TCP `Keepalive`, structured `Ended` summaries via `on_end`, live atomic `Stats`, single-connection `close(number)`, graceful `drain(timeout)`, immediate stop on `Drop`, and clonable thread-safe `Handle`s that can escalate an active drain.
- **UDP `IP_PKTINFO` sessions:** sessions keyed by `(sender, local_ip)` so wildcard/multi-homed replies leave from the exact address the sender wrote to, 64-datagram pre-join arrival-order buffering, and resilience to asynchronous ICMP errors.
- **Non-goals:** never opens destinations in the library, never parses protocols or terminates TLS, never carries Unix datagrams, and never creates/removes Unix socket files in the library.

## Platform Support

| Capability | Linux | macOS |
| --- | --- | --- |
| Multiplexer & wakeups | `epoll(7)` + `eventfd(2)` | `kqueue(2)` + non-blocking self-pipe |
| Stream transfer | Shared-pipe `splice(2)` zero-copy (with `read`/`write` fallback) | Shared 64 KiB scratch buffer (`read`/`write`) |
| UDP batching & source IP | `recvmmsg(2)` / `sendmmsg(2)` + `IP_PKTINFO` / `IPV6_RECVPKTINFO` | `recvmsg(2)` / `recv(2)` / `sendmsg(2)` + `IP_PKTINFO` / `IPV6_RECVPKTINFO` |
| `TCP` / `Unix` / `UDP` / `Bridge` / `wire` CLI | Supported | Supported |
| `AF_VSOCK` (`wire::vsock`) | Supported (`#[cfg(target_os = "linux")]`) | Not available (Linux kernel feature) |

## Cargo Features

| Feature | Default | Purpose |
| --- | --- | --- |
| *(default)* | On | Library only (`tcp`, `unix`, `vsock` on Linux, `udp`, `Bridge`), depending solely on `libc` and `rustix` |
| `command` | Off | `wire` CLI binary powered by `x-tangent-lab-clic` (zero-`serde`), with TOML/JSON config files, `WIRE_*` env vars, `SIGHUP` reload, `--control` Unix socket, and text/NDJSON output |

## The Command

```bash
wire -l 127.0.0.1:8080 -t 127.0.0.1:9000
wire -l 127.0.0.1:5353 -t 1.1.1.1:53 -p udp -w 4 --idle 30s
wire -c forward.toml --f.web.to=127.0.0.1:9000 --format json -d 5s
wire -c forward.toml --control /run/wire.ctl
```

See [`docs/reference/cli-and-control.md`](https://github.com/x-tangent-lab/wire/blob/main/docs/reference/cli-and-control.md) or run `wire --help` for the complete flag list, `[forwards.<name>]` schema, `SIGHUP` reload rules, and `--control` protocol.

## Documentation

- **Documentation index & guide:** [`docs/README.md`](https://github.com/x-tangent-lab/wire/blob/main/docs/README.md), [`docs/guide.md`](https://github.com/x-tangent-lab/wire/blob/main/docs/guide.md)
- **Normative specification & ADRs:** [`docs/spec.md`](https://github.com/x-tangent-lab/wire/blob/main/docs/spec.md), [`docs/adr/`](https://github.com/x-tangent-lab/wire/blob/main/docs/adr)
- **CLI & control-socket reference:** [`docs/reference/cli-and-control.md`](https://github.com/x-tangent-lab/wire/blob/main/docs/reference/cli-and-control.md)
- **Agent-readable documentation:** [`llms.txt`](https://github.com/x-tangent-lab/wire/blob/main/llms.txt) and [`llms-full.txt`](https://github.com/x-tangent-lab/wire/blob/main/llms-full.txt)
- **Changelog & security:** [`CHANGELOG.md`](https://github.com/x-tangent-lab/wire/blob/main/CHANGELOG.md), [`SECURITY.md`](https://github.com/x-tangent-lab/wire/blob/main/SECURITY.md)

## Contributing & License

`wire` welcomes bug reports and feature requests via GitHub Issues and does not accept external pull requests (see [`CONTRIBUTING.md`](https://github.com/x-tangent-lab/wire/blob/main/CONTRIBUTING.md)). Dual-licensed under [`MIT`](https://github.com/x-tangent-lab/wire/blob/main/LICENSE-MIT) or [`Apache-2.0`](https://github.com/x-tangent-lab/wire/blob/main/LICENSE-APACHE).
