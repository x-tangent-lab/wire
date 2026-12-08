# wire

Serve a socket, and join each connection that comes to it to another one, for TCP, Unix sockets, Linux `AF_VSOCK`, and UDP — or bridge any two already-open streams directly.

## Scope

It carries a stream (over TCP, Unix domain sockets, or Linux `AF_VSOCK`) and the datagrams of UDP, with the same notions: a connection, a function of the caller that decides for each one, a limit on how many are carried at the same time, per-connection transport controls, live counters, graceful draining, and a stop that ends them all.

**For all**

- Serve a socket it is given, in whatever network that socket lives, configured via `Config` on a single `epoll` loop per served socket and cached worker threads for callers' decision functions.
- Give each new connection to a function of the caller, on a worker thread. The function decides: it joins the connection to another one, which it opens — handing both off immediately to the `epoll` loop — or it returns, which ends the connection.
- Override quiet time (`idle`), set a hard lifetime ceiling (`max_duration`), or cap total cumulative bytes (`max_bytes`) per connection.
- Report a structured `Ended` summary (`sent`, `received`, `duration`, `reason: EndReason`) once a joined connection ends via `on_end`, query live atomic counters (`stats()`), observe non-fatal operational events via `Config::on_event`, and evict individual active connections with `close(number)`.
- Serve no more connections at the same time than `Config::max_connections` allows, and scale across CPU cores via `SO_REUSEPORT` (`tcp::bind_reuseport`, `udp::bind_reuseport`).
- Stop immediately on `Drop`, or gracefully drain with `drain(timeout)` (closing listeners / refusing new sessions while letting active connections finish up to `timeout`), with a clonable `Handle` (`handle()`) to observe stats, close connections, or escalate an active drain to an immediate stop from another thread.

**Streams** (`tcp`, `unix`, `vsock`, `Bridge`)

- A connection is one that the listening socket accepts, of TCP, Unix domain socket, or `AF_VSOCK`. The function can read what it asks for and answer it before joining, and attach prefix bytes in either direction (`prepend` toward the destination, `prepend_to_client` back to the client) so protocol sniffers and routers stay zero-copy after handoff.
- Any stream kind can be joined to any other: TCP ↔ Unix, TCP ↔ vsock, Unix ↔ vsock, or same-kind. `VsockListener` and `VsockStream` support `From<OwnedFd>`/`Into<OwnedFd>` (and `VsockStream::try_clone`).
- A standalone `Bridge` wires any two already-open `Stream`s directly on its own `epoll` + `splice(2)` loop without owning a listener (returning typed `JoinError` with `JoinErrorKind::Full` / `Closed` and both untouched streams if refused).
- Joined, bytes flow both ways on the `epoll` loop using Linux `splice(2)` through one reusable pipe per loop (zero userspace copies on the normal path), until both sides finish sending, one breaks, or a limit (`idle`, `max_duration`, `max_bytes`) elapses. Optional `Keepalive` detects silently dead TCP peers.
- A client that comes while as many connections are open as allowed waits.

**UDP** (`udp`)

- UDP has no connections, so one is made of all the datagrams that one sender writes to one address of the socket. It starts with the first of them, received in batches via `recvmmsg(2)`.
- The decision function can inspect the sender's address (`from`), the local address the datagram arrived on (`to`), and the bytes of the first datagram (`first`).
- Joined, each datagram of the sender goes on through a socket of the connection's own, and answers from destination sockets are batched via `recvmmsg(2)` and sent back to senders via `sendmmsg(2)` on the `epoll` loop, leaving from the address the sender wrote to (`IP_PKTINFO` / `IPV6_RECVPKTINFO`).
- What the sender writes before its connection is joined is kept, up to 64 datagrams, and goes on first in arrival order.
- Asynchronous ICMP errors (`ConnectionRefused`, `HostUnreachable`, `NetworkUnreachable`, `EMSGSIZE`) end nothing.
- UDP allows a datagram to be lost, and these are: the ones of a sender that comes while as many connections are open as allowed, those that would exceed `max_bytes`, and the ones that cannot be sent on at once.

## What it does not do

- Open the other connection, or decide where it leads. The caller's function does.
- Parse protocols, terminate TLS, or rewrite what a connection carries.
- Carry what is none of these, such as the datagrams of a Unix socket.
- Make or remove the file of a Unix socket in the library. The caller listens there, and gives the socket.

## What it must not know

Proxies, sandboxes, or anything of a project that uses it. A caller gives it a socket and a function. Where the socket lives and what the function decides is the caller's business.

## The command

The crate is a library, and an optional command (`--features command`) that does the plain case from configuration files (`.toml` or `.json` via `-c`/`--config`), `WIRE_*` environment variables, and CLI arguments, powered by `clic` 1.2. It listens at each address that the configuration names, and carries each connection to the address named for it, until interrupted (`SIGINT`) or terminated (`SIGTERM`).

```text
wire -l 127.0.0.1:8080 -t 127.0.0.1:9000
wire -l 127.0.0.1:5353 -t 1.1.1.1:53 -p udp -w 4 --idle 30s
wire -c forward.toml
wire -c forward.toml --f.web.to=127.0.0.1:9000
wire -c forward.toml --format json -d 5s
wire -c forward.toml --unset forwards.web --print-config
```

**Global options & CLI shortcuts**

- `-q`, `--quiet`: suppress normal stdout event lines.
- `--format text|json`: print human-readable lines (`text`, default) or NDJSON event objects (`json`).
- `-d`, `--drain <duration>`: on `SIGINT`/`SIGTERM`, stop accepting new connections and let active connections finish for up to `<duration>` before force-closing them.
- `--control <path>`: bind an owner-only (`0o600`) non-blocking Unix control socket for live `add`, `drop`, `list`, and `stats` commands (allows starting with zero initial forwards).
- Single-forward shortcuts (`forwards.default.*`): `-l`/`--listen`, `-t`/`--to`, `-p`/`--protocol`, `-w`/`--workers`, `--max-connections`, `--connect-limit`, `--idle`, `--max-duration`, `--max-bytes`, `--keepalive`, `--source`, `--mode`.
- Named-forward shorthand: `--f.<name>.<key>=<val>` or `f.<name>.<key>=<val>` (alias for `forwards.<name>.<key>`).
- Built-in `clic` flags: `-h`/`--help`, `-V`/`--version`, `-c`/`--config <file>` (repeatable), `--unset <path>`, `--print-config [toml|json]`, `--print-default-config [toml|json]`, and `--completions <bash|zsh|fish>`.

**Live reload (`SIGHUP`) & control socket (`--control`)**

- **`SIGHUP` reloads `-c`/`--config` files only:** when started with one or more config files, `SIGHUP` re-parses them (with the original startup environment and CLI overrides), hot-swaps target/limit changes, Unix socket `mode` permissions, and same-address renames in place with zero listener downtime, binds new and moved listeners upfront before stopping old ones, drops removed config forwards, and leaves control-added forwards untouched. Invalid configs or upfront bind errors are logged to `stderr` while keeping all running forwards untouched (same-address rebinds stop the old listener before rebinding). If no config file was given at startup, `SIGHUP` prints `SIGHUP ignored: no config file was given` and changes nothing.
- **`--control <path>` line protocol** (usable with `nc -U`, `socat`, or any Unix socket client):
  - `add <name> listen=<place> to=<target> [<key>=<value>...]` → `ok <name> <place>` or `err <reason>`
  - `drop <name> [drain=<duration>]` → `ok <name>` or `err <reason>`
  - `list` → `ok <count>` followed by `<name> <place> -> <to>` lines
  - `stats [name]` → `ok <count>` followed by `<name> active=<n> accepted=<n> joined=<n> sent=<n> received=<n>` lines

**The description** holds a table `[forwards.<name>]` for each address to listen on:

- `listen`: IP:port (port `0` chooses a free port), Unix socket path starting with `/` or `.` (relative to the config file or working directory), or `vsock://<cid>:<port>` (`any`, `local`, `host`, `hypervisor`, or numeric CID; port `0`/`any` chooses a free port). Stale Unix sockets from a `SIGKILL`ed run are replaced; on clean `SIGINT`/`SIGTERM`, Unix sockets created by the command are removed.
- `to`: IPv4, bracketed IPv6 (`[::1]:5432`), or hostname with port (looked up per connection), Unix socket path, or `vsock://<cid>:<port>`.
- `protocol`: `"tcp"` (default) or `"udp"`, for IP listeners.
- `max_connections`: concurrent connection limit (default `1024`).
- `workers`: independent `SO_REUSEPORT` `epoll` loops for a TCP or UDP listener (default `1`).
- `connect_limit`: TCP/vsock connect timeout (default `"10s"`).
- `idle`: quiet timeout (default `"2m"` for UDP per RFC 4787; none for streams).
- `max_duration`: optional hard lifetime ceiling per connection.
- `max_bytes`: optional cumulative byte cap across both directions per connection.
- `keepalive`: optional TCP keepalive idle duration (enables `SO_KEEPALIVE` with 3 probes spaced at `keepalive / 3`, min 1s; TCP only).
- `source`: optional local IP address to bind outbound TCP or UDP connections to.
- `mode`: optional octal permission bits (`0000`–`0777`, e.g. `"0660"`) for a listening Unix socket.

Everything is validated upfront before binding any socket; invalid configurations exit `1` (CLI usage errors exit `2`) without serving or leaving socket files on disk.

**What it prints (`--format text`)**

```text
listening on 127.0.0.1:8080
listening on 127.0.0.1:5353/udp
127.0.0.1:8080 1 joined
127.0.0.1:8080 1 ended sent 78 received 890
127.0.0.1:5353/udp 1 joined
127.0.0.1:8080 2 unreachable: Connection refused (os error 111)
```

**In a build**, the default crate is the library alone, depending only on `libc` and `rustix`. Enabling feature `command` (e.g. `cargo build --features command` or `cargo install --features command`) builds the `wire` binary using `clic` 1.2 (zero-`serde`) and `humantime`.

## Requirements

Linux (`epoll`, `splice`, `eventfd`, `signalfd`, `recvmmsg`, `sendmmsg`, `SO_REUSEPORT`, `AF_VSOCK`, `IP_PKTINFO`, `IPV6_RECVPKTINFO`).

## Examples

The first example is a file, with the commands that run it and what they print: a line that starts with `$` is typed in a shell, in the folder that holds the file. The same thing done with the library follows, folded. The second is code alone, since a file cannot say it. `cargo test` runs the code of both, and not the file and the commands of the first.

The servers are on the loopback, so the examples need no internet. The commands use `python3` for the servers and `curl` for a client.

### Forward ports of TCP and of UDP, and to a Unix socket

```toml
# forward.toml
# Port 8739 of this machine leads to the web server on port 8741.
[forwards.web]
listen = "127.0.0.1:8739"
to = "127.0.0.1:8741"

# Port 8751 leads to a Unix socket. A path that does not start at the root
# starts at the folder of this file.
[forwards.socket]
listen = "127.0.0.1:8751"
to = "./served.sock"
```

Two more servers: one on that Unix socket, which answers each connection as a web server does, and one for UDP, which sends each datagram back in upper case. Then a sender of UDP, which asks until it is answered.

```python
# served.py
import socket

server = socket.socket(socket.AF_UNIX)
server.bind("served.sock")
server.listen()
while True:
    connection, _ = server.accept()
    connection.recv(4096)
    connection.sendall(b"HTTP/1.0 200 OK\r\n\r\nfrom the socket\n")
    connection.close()
```

```python
# shout.py
import socket

server = socket.socket(type=socket.SOCK_DGRAM)
server.bind(("127.0.0.1", 8747))
while True:
    datagram, sender = server.recvfrom(65536)
    server.sendto(datagram.upper(), sender)
```

```python
# ask.py
import socket

sender = socket.socket(type=socket.SOCK_DGRAM)
sender.settimeout(0.2)
while True:
    try:
        sender.sendto(b"ping", ("127.0.0.1", 8745))
        print(sender.recv(65536).decode())
        break
    except OSError:
        pass
```

The forward for UDP is not in the file: CLI overrides add it after `-c forward.toml`. The command says where each forward listens, in the order of their names, and the pages are asked for again until they come.

```console
$ python3 -m http.server --bind 127.0.0.1 8741 > /dev/null 2>&1 & web=$!
$ python3 served.py & socket=$!
$ python3 shout.py & datagrams=$!
$ until [ -S served.sock ]; do sleep 0.1; done
$ wire -c forward.toml f.udp.listen=127.0.0.1:8745 f.udp.to=127.0.0.1:8747 f.udp.protocol=udp > forward.log & forward=$!
$ until curl -sf -o page.html http://127.0.0.1:8739/; do sleep 0.1; done
$ grep -c "Directory listing" page.html
2
$ until curl -sf http://127.0.0.1:8751/; do sleep 0.1; done
from the socket
$ python3 ask.py
PING
$ grep listening forward.log
listening on 127.0.0.1:8751
listening on 127.0.0.1:8745/udp
listening on 127.0.0.1:8739
$ kill $web $socket $datagrams $forward
```

<details>
<summary>The same with the library</summary>

```rust
use std::error::Error;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream, UdpSocket};
use std::os::unix::net::{UnixListener, UnixStream};
use std::thread;
use std::time::Duration;

use wire::{Config, tcp, udp};

fn main() -> Result<(), Box<dyn Error>> {
    // A web server stands here for a server that greets whoever connects.
    let server = TcpListener::bind("127.0.0.1:0")?;
    let greeter = server.local_addr()?;
    thread::spawn(move || {
        if let Ok((mut connection, _)) = server.accept() {
            let _ = connection.write_all(b"hello from the server\n");
        }
    });
    // A server on a Unix socket, which sends back what it is sent.
    let path = std::env::temp_dir().join(format!("wire-{}.sock", std::process::id()));
    let server = UnixListener::bind(&path)?;
    thread::spawn(move || {
        for connection in server.incoming() {
            let Ok(mut connection) = connection else { break };
            let mut sent = Vec::new();
            let _ = connection.read_to_end(&mut sent);
            let _ = connection.write_all(&sent);
        }
    });
    // A server of UDP that sends each datagram back in upper case.
    let server = UdpSocket::bind("127.0.0.1:0")?;
    let shouter = server.local_addr()?;
    thread::spawn(move || {
        let mut datagram = [0u8; 64];
        while let Ok((length, sender)) = server.recv_from(&mut datagram) {
            let _ = server.send_to(&datagram[..length].to_ascii_uppercase(), sender);
        }
    });

    // A port of TCP whose connections all go to the first server. Up to 16
    // of them are carried at the same time.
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
    // A port of TCP whose connections are joined to the Unix socket.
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
    // A port of UDP. Each of its senders is joined to the server of UDP
    // through a socket of its own, with default 2-minute idle timeout (RFC 4787)
    // and up to 1024 concurrent sessions.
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
    // The answer comes from the port that the sender wrote to.
    assert_eq!(from, datagrams);
    Ok(())
}
```

</details>

### Decide per connection, prepend sniffed bytes, and drain cleanly

Only the library does this: a function of the caller inspects the start of a connection, sets per-connection controls, and hands off to the `epoll` loop. UDP has the same (`from()`, `to()`, `first()`).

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
    // A server that sends back what it receives.
    let server = TcpListener::bind("127.0.0.1:0")?;
    let served = server.local_addr()?;
    thread::spawn(move || {
        for connection in server.incoming().flatten() {
            let _ = std::io::copy(&mut &connection, &mut &connection);
        }
    });

    // A client starts with a six-byte header. Connections carrying `hello:`
    // are joined with that prefix passed through untouched, per-connection
    // limits applied, and an `Ended` summary reported via `on_end`. Others close.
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

    // The first client does not send the expected prefix.
    let mut client = TcpStream::connect(port)?;
    client.write_all(b"sesame")?;
    let mut answer = String::new();
    client.read_to_string(&mut answer)?;
    assert_eq!(answer, "");

    // The second one does; the prefix and what follows both reach the server.
    let mut client = TcpStream::connect(port)?;
    client.write_all(b"hello:ping")?;
    client.shutdown(Shutdown::Write)?;
    client.read_to_string(&mut answer)?;
    assert_eq!(answer, "hello:ping");
    // Connection 2 carried ten bytes each way and ended cleanly at EOF.
    assert_eq!(carried.recv()?, (2, 10, 10, wire::EndReason::Eof));

    // Gracefully drain and inspect final counters.
    let stats = serving.drain(Some(Duration::from_secs(1)));
    assert_eq!(stats.accepted, 2);
    assert_eq!(stats.joined, 1);
    assert_eq!((stats.sent, stats.received), (10, 10));
    Ok(())
}
```

</details>
