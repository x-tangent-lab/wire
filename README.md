# port-forward

Serve a listening socket, and join each connection it accepts to another one.

## Scope

- Serve a listening TCP socket it is given, in whatever network that socket lives, on threads of its own.
- Give each connection it accepts to a function of the caller, on a thread of that connection. The function can read what the connection asks for and answer it. Then it decides: it joins the connection to another one, or it returns, which closes the connection.
- Join two connections: copy what each sends to the other as it comes, until both have finished sending or one of them breaks, and say how many bytes went each way. A side that has finished sending still gets its answer.
- Serve no more connections at the same time than the caller allows. The clients that come meanwhile wait.
- Stop when the caller drops it: the listening socket closes, every connection ends, joined or not, and the drop returns once the function of each connection has returned.

## What it does not do

- Open the other connection, or decide where it leads. The caller's function does.
- Read or change what a connection carries.
- Carry UDP.

## What it must not know

Proxies, sandboxes, or anything of a project that uses it. A caller gives it a listening socket and a function. Where the socket lives and what the function decides is the caller's business.

## The command

The crate is a library, and a command that does the plain case from a file. `port-forward serve <file>` listens at one address and carries each connection to another, until it is killed.

**The file** holds:

- `listen`: the address to listen on. With port 0, the system chooses a free one.
- `to`: the address that each connection is carried to.
- `connect_limit`: how long that address may take to accept a connection. Without this key it is `"10s"`.
- `max_connections`: how many connections are carried at the same time. Without this key it is 64.

A key that is none of these is an error, and nothing is served.

**The command**

- Prints where it listens, then one line when a connection is joined to the other address, and one when it ends, with the bytes it carried each way. Each line starts with the number of the connection:

  ```text
  listening on 127.0.0.1:8080
  1 joined
  1 ended sent 78 received 890
  2 unreachable: Connection refused (os error 111)
  ```

- Ends every connection when it is killed.
- Ends with 1 when it cannot serve what the file says.

**What a file cannot say**, and only the library does:

- Decide for each connection with a function of the caller: read what it asks for, answer it, join it to a destination of its own, or close it.
- Serve a socket that exists already, such as one that listens in another network.

**In a build**, the command comes with the feature `command`, which is on by default. Without it, the crate is the library and depends on `rustix` alone.

## Requirements

A Unix system. It has only been run on Linux.

## Examples

An example is a file where a file can say it, with the commands that run it and what they print: a line that starts with `$` is typed in a shell, in the folder that holds the file. The same thing done with the library follows, folded. `cargo test` runs both.

The servers are on the loopback, so the examples need no internet. The commands use `python3` for a web server and `curl` for a client.

### Forward a port

```toml
# port.toml
# Port 8739 of this machine leads to the web server on port 8741.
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
    let _serving = port_forward::serve(listener, 16, move |connection| {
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

### Decide for each connection

Only the library does this: a function of the caller decides.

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
    let _serving = port_forward::serve(listener, 16, move |connection| {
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
