# port-forward

Serve a socket, and join each connection that comes to it to another one, for TCP and for UDP.

## Scope

It carries TCP and UDP with the same notions: a connection, a function of the caller that decides for each one, a limit on how many are carried at the same time, and a stop that ends them all.

**For both**

- Serve a socket it is given, in whatever network that socket lives, on threads of its own.
- Give each new connection to a function of the caller, on a thread of that connection. The function decides: it joins the connection to another one, which it opens, or it returns, which ends the connection.
- Say how many bytes a joined connection carried each way, once it has ended.
- Serve no more connections at the same time than the caller allows.
- Stop when the caller drops it: the socket closes, every connection ends, and the drop returns once the function of each connection has returned.

**TCP** (`tcp`)

- A connection is one that the listening socket accepts. The function can read what it asks for and answer it before it joins it.
- Joined, what each side sends is copied to the other as it comes, until both have finished sending or one of them breaks. A side that has finished sending still gets its answer.
- With a quiet time, it also ends once neither side has sent anything for that long, so that a connection whose other end is gone without a word does not stay for ever. Without one, it may be quiet for as long as it likes.
- A client that comes while as many connections are open as allowed waits.

**UDP** (`udp`)

- UDP has no connections, so one is made of all the datagrams that one sender writes to one address of the socket. It starts with the first of them.
- Joined, each datagram of the sender goes on through a socket of the connection's own, and each datagram that comes back goes to the sender. It leaves from the address the sender wrote to, also when the socket listens on every address of the machine, so that the sender takes it for its answer.
- It ends when neither side has sent anything for the time the caller chooses. The sender's next datagram starts another.
- What the sender writes before its connection is joined is kept, up to 64 datagrams, and goes on in order.
- What the network says of an earlier datagram, such as nobody listening at the destination, ends nothing.
- UDP allows a datagram to be lost, and these are: the ones of a sender that comes while as many connections are open as allowed, and the ones that cannot be sent on at once.

## What it does not do

- Open the other connection, or decide where it leads. The caller's function does.
- Read or change what a connection carries.
- Carry what is neither TCP nor UDP.

## What it must not know

Proxies, sandboxes, or anything of a project that uses it. A caller gives it a socket and a function. Where the socket lives and what the function decides is the caller's business.

## The command

The crate is a library, and a command that does the plain case from a file. `port-forward serve <file>` listens at each address that a TOML file names, and carries each connection to the address that the file names for it, until it is killed.

**The file** holds `[[forwards]]`, once for each address to listen on:

- `listen`: the address to listen on. With port 0, the system chooses a free one.
- `to`: where each connection is carried to: an address or a name, a colon and a port, such as `"192.0.2.7:5432"` or `"db.example.com:5432"`. A name is looked up for each connection, so that it is followed when it changes, and each of its addresses is tried.
- `protocol`: `"tcp"` or `"udp"`. Without this key it is `"tcp"`.
- `max_connections`: how many connections are carried at the same time. Without this key it is 1024.
- `connect_limit`, for TCP: how long the other address may take to accept a connection. Without this key it is `"10s"`.
- `idle`: how long a connection may be quiet before it ends. For UDP, which has no other end to a connection, it is `"2m"` without this key: the shortest that the rules for address translators allow (RFC 4787). For TCP, a connection may be quiet for as long as it likes without this key.

A key that is none of these, or that is for the other protocol, is an error. So is an address that cannot be listened on. Nothing is served then, of any forward.

**The command**

- Prints where each forward listens, in the order of the file, then one line when a connection is joined to the other address, and one when it ends, with the bytes it carried each way. Each line starts with the address that its forward listens on, which `/udp` follows for UDP, then the number of the connection, counted for each forward:

  ```text
  listening on 127.0.0.1:8080
  listening on 127.0.0.1:5353/udp
  127.0.0.1:8080 1 joined
  127.0.0.1:8080 1 ended sent 78 received 890
  127.0.0.1:5353/udp 1 joined
  127.0.0.1:8080 2 unreachable: Connection refused (os error 111)
  ```

- Ends every connection when it is killed.
- Ends with 1 when it cannot serve what the file says.

**What a file cannot say**, and only the library does:

- Decide for each connection with a function of the caller: read what it asks for, answer it, join it to a destination of its own, or end it.
- Serve a socket that exists already, such as one that listens in another network.

**In a build**, the command comes with the feature `command`, which is on by default. Without it, the crate is the library and depends on `libc` and `rustix` alone.

## Requirements

Linux. The part for UDP asks the system which of its addresses a datagram was sent to, in the way Linux has for that.

## Examples

An example is a file where a file can say it, with the commands that run it and what they print: a line that starts with `$` is typed in a shell, in the folder that holds the file. The same thing done with the library follows, folded. `cargo test` runs both.

The servers are on the loopback, so the examples need no internet. The commands use `python3` for the servers and `curl` for a client.

### Forward a port

```toml
# port.toml
# Port 8739 of this machine leads to the web server on port 8741.
[[forwards]]
listen = "127.0.0.1:8739"
to = "127.0.0.1:8741"
```

The page of the server comes through the other port. It is asked for again until both listen.

```console
$ python3 -m http.server --bind 127.0.0.1 8741 > /dev/null 2>&1 & server=$!
$ port-forward serve port.toml > /dev/null & forward=$!
$ until curl -sf -o page.html http://127.0.0.1:8739/; do sleep 0.1; done
$ grep -c "Directory listing" page.html
2
$ kill $server $forward
```

<details>
<summary>The same with the library</summary>

```rust
use std::error::Error;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;

fn main() -> Result<(), Box<dyn Error>> {
    // A server that greets whoever connects.
    let server = TcpListener::bind("127.0.0.1:0")?;
    let served = server.local_addr()?;
    thread::spawn(move || {
        if let Ok((mut connection, _)) = server.accept() {
            let _ = connection.write_all(b"hello from the server\n");
        }
    });

    // Another port, whose connections all go to that server. Up to 16 of
    // them are carried at the same time.
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?;
    let _serving = port_forward::tcp::serve(listener, 16, None, move |connection| {
        if let Ok(server) = TcpStream::connect(served) {
            connection.join(server);
        }
    })?;

    let mut greeting = String::new();
    TcpStream::connect(port)?.read_to_string(&mut greeting)?;
    assert_eq!(greeting, "hello from the server\n");
    Ok(())
}
```

</details>

### Forward a port of UDP

```toml
# datagrams.toml
# Port 8745 of this machine leads to the server on port 8747, for UDP.
[[forwards]]
listen = "127.0.0.1:8745"
to = "127.0.0.1:8747"
protocol = "udp"
```

A server that sends each datagram back in upper case, and a sender that asks until it is answered:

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

```console
$ python3 shout.py & server=$!
$ port-forward serve datagrams.toml > /dev/null & forward=$!
$ python3 ask.py
PING
$ kill $server $forward
```

<details>
<summary>The same with the library</summary>

```rust
use std::error::Error;
use std::net::UdpSocket;
use std::thread;
use std::time::Duration;

use port_forward::udp;

fn main() -> Result<(), Box<dyn Error>> {
    // A server that sends each datagram back in upper case.
    let server = UdpSocket::bind("127.0.0.1:0")?;
    let served = server.local_addr()?;
    thread::spawn(move || {
        let mut datagram = [0u8; 64];
        while let Ok((length, sender)) = server.recv_from(&mut datagram) {
            let _ = server.send_to(&datagram[..length].to_ascii_uppercase(), sender);
        }
    });

    // Another port. Each of its senders is joined to that server through a
    // socket of its own, until it has been quiet for two minutes. Up to
    // 1024 of them are carried at the same time.
    let socket = UdpSocket::bind("127.0.0.1:0")?;
    let port = socket.local_addr()?;
    let quiet = Duration::from_secs(120);
    let _serving = udp::serve(socket, 1024, quiet, move |connection| {
        let toward = UdpSocket::bind("127.0.0.1:0");
        if let Ok(toward) = toward.and_then(|socket| socket.connect(served).map(|()| socket)) {
            connection.join(toward);
        }
    })?;

    let sender = UdpSocket::bind("127.0.0.1:0")?;
    sender.send_to(b"ping", port)?;
    let mut answer = [0u8; 64];
    let (length, from) = sender.recv_from(&mut answer)?;
    assert_eq!(&answer[..length], b"PING");
    // The answer comes from the port that the sender wrote to.
    assert_eq!(from, port);
    Ok(())
}
```

</details>

### Decide for each connection

Only the library does this: a function of the caller decides. The example is for TCP, and UDP has the same.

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

    // A client says a word of six letters first. The one who knows the
    // word is joined to the server, and what it carried is told. The others
    // are closed.
    let (teller, carried) = mpsc::channel();
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?;
    let _serving = port_forward::tcp::serve(listener, 16, None, move |connection| {
        // The word and no more: what follows it is for the server.
        let mut word = [0u8; 6];
        let mut client = connection.client();
        if client.read_exact(&mut word).is_ok() && &word == b"please" {
            if let Ok(server) = TcpStream::connect(served) {
                let number = connection.number();
                let _ = teller.send((number, connection.join(server)));
            }
        }
    })?;

    // The first client does not know the word.
    let mut client = TcpStream::connect(port)?;
    client.write_all(b"sesame")?;
    let mut answer = String::new();
    client.read_to_string(&mut answer)?;
    assert_eq!(answer, "");

    // The second one does, and then talks to the server.
    let mut client = TcpStream::connect(port)?;
    client.write_all(b"pleaseping")?;
    client.shutdown(Shutdown::Write)?;
    client.read_to_string(&mut answer)?;
    assert_eq!(answer, "ping");
    // Connection 2 carried four bytes each way.
    assert_eq!(carried.recv()?, (2, (4, 4)));
    Ok(())
}
```

</details>
