# wire

Serve a socket, and join each connection that comes to it to another one, for TCP, for Unix sockets and for UDP.

## Scope

It carries a stream, over TCP or over a Unix socket, and the datagrams of UDP, with the same notions: a connection, a function of the caller that decides for each one, a limit on how many are carried at the same time, and a stop that ends them all.

**For all**

- Serve a socket it is given, in whatever network that socket lives, on a single `epoll` loop per served socket and cached worker threads for callers' decision functions.
- Give each new connection to a function of the caller, on a worker thread. The function decides: it joins the connection to another one, which it opens — handing both off immediately to the `epoll` loop — or it returns, which ends the connection.
- Report how many bytes a joined connection carried each way, once it has ended, via a completion callback.
- Serve no more connections at the same time than the caller allows.
- Stop when the caller drops it: the socket closes, every connection ends, and the drop returns once every decision function and every completion callback has returned.

**A stream** (`tcp`, `unix`)

- A connection is one that the listening socket accepts, which is of TCP or a Unix socket. The function can read what it asks for and answer it before it joins it, and can attach already-read bytes with `prepend` so they go to the destination first.
- It is joined to a connection of either kind: one that came over TCP to a Unix socket, or the other way round.
- Joined, bytes flow both ways on the `epoll` loop using Linux `splice(2)` when available (zero userspace copies on the normal path), until both sides have finished sending or one breaks. A side that has finished sending still gets its answer.
- With a quiet time, it also ends once neither side has sent anything for that long, so that a connection whose other end is gone without a word does not stay for ever. Without one, it may be quiet for as long as it likes.
- A client that comes while as many connections are open as allowed waits.

**UDP** (`udp`)

- UDP has no connections, so one is made of all the datagrams that one sender writes to one address of the socket. It starts with the first of them.
- The decision function can inspect the sender's address (`from`), the local address the datagram arrived on (`to`), and the bytes of the first datagram (`first`).
- Joined, each datagram of the sender goes on through a socket of the connection's own, and each datagram that comes back goes to the sender on the `epoll` loop. It leaves from the address the sender wrote to, also when the socket listens on every address of the machine, so that the sender takes it for its answer.
- It ends when neither side has sent anything for the time the caller chooses. The sender's next datagram starts another.
- What the sender writes before its connection is joined is kept, up to 64 datagrams, and goes on first in arrival order.
- What the network says of an earlier datagram, such as nobody listening at the destination or an unreachable host/network, ends nothing.
- UDP allows a datagram to be lost, and these are: the ones of a sender that comes while as many connections are open as allowed, and the ones that cannot be sent on at once.

## What it does not do

- Open the other connection, or decide where it leads. The caller's function does.
- Read or change what a connection carries.
- Carry what is none of these, such as the datagrams of a Unix socket.
- Make or remove the file of a Unix socket in the library. The caller listens there, and gives the socket.

## What it must not know

Proxies, sandboxes, or anything of a project that uses it. A caller gives it a socket and a function. Where the socket lives and what the function decides is the caller's business.

## The command

The crate is a library, and a command that does the plain case from configuration files (`.toml` or `.json` via `-c`/`--config`), `WIRE_*` environment variables, and CLI overrides, powered by `clic` 1.0. It listens at each address that the configuration names, and carries each connection to the address named for it, until interrupted (`SIGINT`) or terminated (`SIGTERM`).

```text
wire -c forward.toml
wire -c forward.toml --forwards.web.to=127.0.0.1:9000
wire forwards.db.listen=127.0.0.1:5432 forwards.db.to=db.example.com:5432
wire -c forward.toml --unset forwards.web --print-config
```

**The description** holds a table `[forwards.<name>]` for each address to listen on, under a name that a later file or operation changes it by:

- `listen`: where to listen. It is an address, where the system chooses a free port when it is 0, or the path of a Unix socket, which starts with `/` or with `.`. A path that does not start at the root starts where it is written: at the folder of the file that gives it, or where the command is typed when an operation gives it. A stale socket that an earlier killed command left at the path is replaced, and anything else that is there is an error. On clean `SIGINT`/`SIGTERM`, the command removes the Unix sockets it created.
- `to`: where each connection is carried to: an address (IPv4 or bracketed IPv6) or a name, a colon and a port, such as `"192.0.2.7:5432"`, `"[::1]:5432"` or `"db.example.com:5432"`, or the path of a Unix socket, such as `"/run/app.sock"`. A name is looked up for each connection, so that it is followed when it changes, and each of its addresses is tried.
- `protocol`: `"tcp"` or `"udp"`, for an address. Without this key it is `"tcp"`. A Unix socket carries a stream, so it goes with no `"udp"`.
- `max_connections`: how many connections are carried at the same time. Without this key it is 1024.
- `connect_limit`, for TCP: how long the other address may take to accept a connection. Without this key it is `"10s"`.
- `idle`: how long a connection may be quiet before it ends. For UDP, which has no other end to a connection, it is `"2m"` without this key: the shortest that the rules for address translators allow (RFC 4787). For TCP, a connection may be quiet for as long as it likes without this key.

A key that is none of these, or that is for the other protocol, is an error. So is an address that cannot be listened on. Nothing is served or created on disk then, of any forward.

**The command**

- Prints where each forward listens, in the order of their names, then one line when a connection is joined to the other address, and one when it ends, with the bytes it carried each way. Each line starts with the address that its forward listens on, which `/udp` follows for UDP, then the number of the connection, counted for each forward:

  ```text
  listening on 127.0.0.1:8080
  listening on 127.0.0.1:5353/udp
  127.0.0.1:8080 1 joined
  127.0.0.1:8080 1 ended sent 78 received 890
  127.0.0.1:5353/udp 1 joined
  127.0.0.1:8080 2 unreachable: Connection refused (os error 111)
  ```

- Built-in flags from `clic`: `-h`/`--help`, `-V`/`--version`, `-c`/`--config <file>` (repeatable), `--unset <path>`, `--print-config [toml|json]`, `--print-default-config [toml|json]`, and `--completions <bash|zsh|fish>`.
- On `SIGINT` or `SIGTERM`, closes every listener, ends every active connection, prints their final byte counts, removes Unix socket files it created, and exits with 0.
- Ends with 1 on configuration, validation, or bind errors, and with 2 on CLI usage errors.

**What a description cannot say**, and only the library does:

- Decide for each connection with a function of the caller: read what it asks for, inspect the first UDP datagram or local IP, answer it, prepend already-read bytes, join it to a destination of its own, or end it.
- Serve a socket that exists already, such as one that listens in another network.

**In a build**, the command comes with the feature `command`, which is on by default (depending on `clic` and `humantime`, with no `serde`). Without it, the crate is the library and depends on `libc` and `rustix` alone.

## Requirements

Linux. The `epoll` loop, zero-copy `splice(2)`, `eventfd`, `signalfd`, and UDP local-address tracking (`IP_PKTINFO` / `IPV6_RECVPKTINFO`) use Linux interfaces.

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
$ wire -c forward.toml forwards.udp.listen=127.0.0.1:8745 forwards.udp.to=127.0.0.1:8747 forwards.udp.protocol=udp > forward.log & forward=$!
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

use wire::{tcp, udp};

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
    let _web = tcp::serve(listener, 16, None, move |connection| {
        if let Ok(server) = TcpStream::connect(greeter) {
            connection.join(server);
        }
    })?;
    // A port of TCP whose connections are joined to the Unix socket.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let socket = listener.local_addr()?;
    let to = path.clone();
    let _socket = tcp::serve(listener, 16, None, move |connection| {
        if let Ok(reached) = UnixStream::connect(&to) {
            connection.join(reached);
        }
    })?;
    // A port of UDP. Each of its senders is joined to the server of UDP
    // through a socket of its own, until it has been quiet for two
    // minutes. Up to 1024 of them are carried at the same time.
    let listener = UdpSocket::bind("127.0.0.1:0")?;
    let datagrams = listener.local_addr()?;
    let quiet = Duration::from_secs(120);
    let _datagrams = udp::serve(listener, 1024, quiet, move |connection| {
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

### Decide for each connection

Only the library does this: a function of the caller decides. The example is for TCP, and UDP has the same (inspecting `from()`, `to()`, and `first()`).

<details>
<summary>With the library</summary>

```rust
use std::error::Error;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::mpsc;
use std::thread;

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
    // are joined with that prefix passed through untouched, and what they
    // carried is reported via `on_end`. All others are closed.
    let (teller, carried) = mpsc::channel();
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?;
    let _serving = wire::tcp::serve(listener, 16, None, move |connection| {
        let mut prefix = [0u8; 6];
        let mut client = connection.client();
        if client.read_exact(&mut prefix).is_ok() && &prefix == b"hello:" {
            if let Ok(server) = TcpStream::connect(served) {
                let number = connection.number();
                let teller = teller.clone();
                connection
                    .prepend(prefix)
                    .on_end(move |sent, received| {
                        let _ = teller.send((number, (sent, received)));
                    })
                    .join(server);
            }
        }
    })?;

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
    // Connection 2 carried ten bytes each way.
    assert_eq!(carried.recv()?, (2, (10, 10)));
    Ok(())
}
```

</details>
