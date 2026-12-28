# `wire` Guide

This guide explains when to use each `wire` entrypoint and shows idiomatic patterns for both the embedded Rust library and the optional `wire` CLI. For the normative behavioral contract, see [`spec.md`](spec.md). For CLI flags, `SIGHUP` reload rules, and the `--control` protocol, see [`reference/cli-and-control.md`](reference/cli-and-control.md).

---

## Quick Decision Guide

1. **You want to serve a listening socket and decide per connection where to forward it:**
   - TCP: `wire::tcp::serve(listener, config, |conn| ...)`
   - Unix stream: `wire::unix::serve(listener, config, |conn| ...)`
   - Linux `AF_VSOCK`: `wire::vsock::serve(listener, config, |conn| ...)` (`#[cfg(target_os = "linux")]`)
   - UDP: `wire::udp::serve(socket, config, |conn| ...)`
2. **You already hold two open streams (no listener owned by `wire`) and want the same non-blocking transfer engine, limits, stats, and graceful drain:**
   - Use `wire::Bridge::new(config)` with `bridge.join(a, b)` or `bridge.pair(a, b)...join()`.
3. **You need to inspect a handshake, SNI/Host header, or routing prefix before joining without copying the rest of the stream through userspace:**
   - Read synchronously from `connection.client()` inside the decision closure, pass the consumed bytes back via `.prepend(bytes)` (and optional response bytes via `.prepend_to_client(bytes)`), then call `.join(dest)`.
4. **You want multi-core accept and forwarding on one TCP or UDP port:**
   - Bind `N` sockets with `tcp::bind_reuseport(addr)` or `udp::bind_reuseport(addr)` and start one `serve(...)` loop per socket (or pass `-w N` to the CLI).
5. **You want a ready-made L4 port/socket forwarder daemon with config files, `SIGHUP` reload, and live dynamic forwards:**
   - Install or build with `--features command` and run `wire`.

---

## Library Recipes

### Recipe 1 — Cross-transport forwarding with pre-join inspection and `prepend`

Any `Stream` (`TcpStream`, `UnixStream`, and on Linux `vsock::VsockStream`) can be joined to any other. The decision callback runs on a cached worker thread with a blocking `client()`, so pre-join protocol inspection stays simple synchronous Rust; calling `.join(dest)` hands both descriptors to the event loop and returns the worker immediately.

```rust,no_run
use std::io::{self, Read};
use std::net::TcpListener;
use std::os::unix::net::UnixStream;
use std::time::Duration;

use wire::{Config, EndReason, Keepalive, tcp};

fn main() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080")?;
    let serving = tcp::serve(
        listener,
        Config::new()
            .max_connections(512)
            .idle(Duration::from_secs(60)),
        |connection| {
            // Read an 8-byte routing header with a short pre-join timeout.
            // `join()` clears pre-join timeouts automatically.
            let _ = connection
                .client()
                .set_read_timeout(Some(Duration::from_secs(2)));
            let mut header = [0u8; 8];
            if connection.client().read_exact(&mut header).is_err() {
                return; // Returning without joining closes the client.
            }
            let Ok(dest) = UnixStream::connect("/run/backend.sock") else {
                return;
            };
            let id = connection.number();
            connection
                .prepend(header)
                .prepend_to_client(b"OK\n")
                .max_duration(Duration::from_secs(300))
                .max_bytes(16 * 1024 * 1024)
                .keepalive(Keepalive::from_idle(Duration::from_secs(30)))
                .on_end(move |ended| {
                    if ended.reason != EndReason::Eof {
                        eprintln!("conn {id} ended: {:?} ({}B/{}B)", ended.reason, ended.sent, ended.received);
                    }
                })
                .join(dest);
        },
    )?;

    let stats = serving.drain(Some(Duration::from_secs(5)));
    println!("joined={} sent={} received={}", stats.joined, stats.sent, stats.received);
    Ok(())
}
```

### Recipe 2 — Observing live stats, evicting a connection, and escalating `drain` via `Handle`

`Serving::handle()` and `Bridge::handle()` return a cheap, clonable, `Send + Sync` `Handle` so another thread (for example, a signal handler or control thread) can inspect live atomic counters, evict one connection by ID, or escalate an active `drain(...)` to an immediate stop.

```rust,no_run
use std::io;
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::Duration;

use wire::{Config, tcp};

fn main() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:8080")?;
    let serving = tcp::serve(listener, Config::default(), |conn| {
        if let Ok(dest) = TcpStream::connect("127.0.0.1:9000") {
            conn.join(dest);
        }
    })?;

    let handle = serving.handle();
    thread::spawn(move || {
        thread::sleep(Duration::from_secs(10));
        let snap = handle.stats();
        if snap.active > 0 {
            // Evict a single stuck connection by number, or call `handle.stop()`
            // to interrupt an active `serving.drain(...)` immediately.
            handle.close(1);
        }
    });

    let final_stats = serving.drain(Some(Duration::from_secs(30)));
    println!("final active={}", final_stats.active);
    Ok(())
}
```

### Recipe 3 — Standalone stream bridging without a listener (`Bridge`)

When your application accepts connections itself (or creates socket pairs / tunnels through another subsystem), `Bridge` runs the exact same `PairPool` engine without owning a listener. If the bridge is full or closing, `join` returns `Err(JoinError<A, B>)` with both untouched streams recoverable via `err.into_streams()`.

```rust,no_run
use std::io;
use std::net::TcpStream;
use std::time::Duration;

use wire::{Bridge, Config, JoinErrorKind};

fn main() -> io::Result<()> {
    let bridge = Bridge::new(Config::new().max_connections(1024).idle(Duration::from_secs(120)))?;
    let a = TcpStream::connect("127.0.0.1:9001")?;
    let b = TcpStream::connect("127.0.0.1:9002")?;

    match bridge
        .pair(a, b)
        .prepend_to_b(b"HELLO\n")
        .max_bytes(1024 * 1024)
        .join()
    {
        Ok(id) => println!("bridged pair {id}"),
        Err(err) => {
            let kind = err.kind();
            let (_a, _b) = err.into_streams();
            if kind == JoinErrorKind::Full {
                eprintln!("bridge at max_connections capacity");
            }
        }
    }

    let _stats = bridge.drain(Some(Duration::from_secs(5)));
    Ok(())
}
```

### Recipe 4 — UDP forwarding with `IP_PKTINFO` and outbound source IP binding

UDP sessions are keyed by `(sender, local_ip)` so replies on wildcard or multi-homed sockets always leave from the exact local IP the client wrote to. Use `udp::connect_from` (or `tcp::connect_from` for TCP) to bind outbound traffic to a specific local IP address with a timeout.

```rust,no_run
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::time::Duration;

use wire::{Config, udp};

fn main() -> io::Result<()> {
    let socket = udp::bind_reuseport("0.0.0.0:5353".parse().unwrap())?;
    let upstream: SocketAddr = "1.1.1.1:53".parse().unwrap();
    let egress = IpAddr::V4(Ipv4Addr::LOCALHOST);

    let _serving = udp::serve(
        socket,
        Config::new().max_connections(4096).idle(Duration::from_secs(30)),
        move |conn| {
            // Inspect `conn.from()`, `conn.to()`, and `conn.first()` before routing.
            if conn.first().is_empty() {
                return;
            }
            if let Ok(dest) = udp::connect_from(egress, upstream) {
                conn.max_bytes(64 * 1024).join(dest);
            }
        },
    )?;
    Ok(())
}
```

### Recipe 5 — Multi-core scaling with `SO_REUSEPORT`

Each `Serving` owns one single-threaded event loop (`epoll` on Linux, `kqueue` on macOS). To scale across CPU cores on one TCP or UDP port, open `N` `SO_REUSEPORT` sockets and start one `Serving` per socket:

```rust,no_run
use std::io;
use std::net::{SocketAddr, TcpStream};

use wire::{Config, Serving, tcp};

fn start_workers(addr: SocketAddr, dest: SocketAddr, count: usize) -> io::Result<Vec<Serving>> {
    let mut workers = Vec::with_capacity(count);
    for _ in 0..count {
        let listener = tcp::bind_reuseport(addr)?;
        workers.push(tcp::serve(listener, Config::new().max_connections(1024), move |c| {
            if let Ok(upstream) = TcpStream::connect(dest) {
                c.join(upstream);
            }
        })?);
    }
    Ok(workers)
}
```

### Recipe 6 — Linux `AF_VSOCK` host/guest forwarding (`#[cfg(target_os = "linux")]`)

On Linux, `wire::vsock` provides pure-`libc` `VsockListener`, `VsockStream`, and `Addr` (`vsock://<cid>:<port>`) implementing `wire::Stream`, so vsock joins directly with TCP or Unix sockets through the same `epoll` + `splice(2)` loop:

```rust,no_run
#[cfg(target_os = "linux")]
fn serve_vsock() -> std::io::Result<wire::Serving> {
    use std::net::TcpStream;
    use wire::{Config, vsock};

    let listener = vsock::VsockListener::bind(vsock::Addr::new(vsock::CID_ANY, 5000))?;
    vsock::serve(listener, Config::default(), |conn| {
        if let Ok(dest) = TcpStream::connect("127.0.0.1:8080") {
            conn.join(dest);
        }
    })
}
```

---

## CLI Recipes (`--features command`)

### One-off port forward from CLI shortcuts

```bash
# Single TCP forward with graceful 5-second drain on SIGINT/SIGTERM
wire -l 127.0.0.1:8080 -t 127.0.0.1:9000 -d 5s

# 4-worker SO_REUSEPORT UDP forward with 30s idle timeout and JSON output
wire -l 0.0.0.0:5353 -t 1.1.1.1:53 -p udp -w 4 --idle 30s --format json
```

### Config-file daemon with zero-downtime `SIGHUP` reload and `--control` socket

```toml
# forwards.toml
[forwards.web]
listen = "127.0.0.1:8080"
to = "127.0.0.1:9000"
workers = 4
keepalive = "30s"
max_duration = "1h"

[forwards.admin]
listen = "./admin.sock"
to = "127.0.0.1:9001"
mode = "0660"
```

```bash
# Start with config file, graceful shutdown drain, and owner-only control socket
wire -c forwards.toml -d 10s --control /run/wire.ctl &
pid=$!

# Edit `forwards.toml` and reload without dropping unchanged forwards
kill -HUP "$pid"

# Inspect and dynamically manage forwards over the control socket
printf 'list\nstats\n' | socat - UNIX-CONNECT:/run/wire.ctl
printf 'add temp listen=127.0.0.1:0 to=127.0.0.1:9002 idle=30s\n' | socat - UNIX-CONNECT:/run/wire.ctl
printf 'drop temp drain=5s\n' | socat - UNIX-CONNECT:/run/wire.ctl
```

See [`reference/cli-and-control.md`](reference/cli-and-control.md) for the complete protocol grammar, reload transition rules, and JSON event schema.
