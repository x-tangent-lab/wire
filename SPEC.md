# wire

Serve a socket, and join each connection that comes to it to another one, for TCP, for Unix sockets and for UDP.

This describes the crate as it is on `main` on 6 December 2026.

## Scope

- It carries a stream, over TCP or over a Unix socket, and the datagrams of UDP.
- It has the same notions for all of them: a connection, a function of the caller that decides for each one, a limit on how many are carried at the same time, and a stop that ends them all.
- It serves a socket that it is given, in whatever network that socket lives, on threads of its own.
- It is a library, and a command that does the plain case from a description.
- It does not open the other connection, or decide where it leads. The caller's function does.
- It does not read or change what a connection carries.
- It does not carry what is none of these, such as the datagrams of a Unix socket.
- The library does not make or remove the file of a Unix socket. The caller listens there, and gives the socket.
- It must not know anything of the programs that use it. A caller gives it a socket and a function. Where the socket lives and what the function decides is the caller's business.

## Rules

### Serving a socket

- The caller opens the socket and gives it: a listening socket of TCP, a listening Unix socket that carries a stream, or a socket of UDP.
- The socket may live in any network.
- Serving starts one thread that serves the socket, and returns at once.
- That thread never waits on one connection or on one datagram. The socket is made not to wait, so that a connection that has gone before it is accepted, or a datagram that has gone before it is read, cannot make the thread miss the order to stop.
- Each new connection gets a thread of its own, and the caller's function runs on it with the connection.
- The function decides: it joins the connection to another one, which it opens, or it returns, which ends the connection.
- The function runs for several connections at the same time.
- The connections of a served socket are numbered from 1, in the order they came.
- A joined connection says how many bytes it carried each way, once it has ended: how many went to the destination, then how many came back.
- When no thread can be started for a connection, a stream is closed and a datagram is lost. The serving goes on.
- When the socket fails for a reason that may pass, such as a process that is out of descriptors or memory, the serving thread waits 50 ms, or for the order to stop, and goes on.
- A serving thread that can no longer watch its sockets stops serving.

### The limit on connections

- The caller says how many connections are served at the same time.
- A connection counts from when it comes until its function has returned, whether it was joined or not.
- For a stream, no connection is accepted while that many are open. A client that comes then waits in the queue of the listening socket, until one of them has ended.
- For UDP, the datagrams of a sender that has no connection are lost while that many are open. No connection is made of them, and no number is used.
- The connections that are open go on meanwhile.
- A limit of 0 serves no connection.

### A connection of a stream

- A connection is one that the listening socket accepts, of TCP or of a Unix socket.
- It waits when it is read and written, whatever the listening socket does.
- Before the function joins it, the function can read what the connection asks for and answer it.
- What the function leaves unread goes on to the destination once the connection is joined.
- The connection is closed when the function returns. So is the destination that it was joined to.

### Joining a stream

- A connection is joined to a destination: a connection that the function has opened, of TCP or of a Unix socket.
- Either kind is joined to either: one that came over TCP to a Unix socket, or the other way round.
- A connection is joined once: joining takes it.
- Joined, what each side sends is copied to the other as it comes. A connection of TCP sends bytes on without waiting for a full packet.
- The thread of the connection copies toward the destination, and a second thread copies back. Each copies up to 64 KiB at a time.
- Each way ends on its own. When one side has finished sending, the other is told so and can still send: a side that has finished sending still gets its answer.
- The connection has ended when both sides have finished sending, or when one of them breaks.
- When a read or a write fails, both sides are ended both ways, so the other way ends too.
- A byte is counted once it is written to the other side.
- When the second thread cannot be started, nothing is carried and both counts are 0.

### The quiet time of a stream

- A socket is served with a quiet time or without one.
- Without one, a joined connection may be quiet for as long as it likes.
- With one, a joined connection also ends once neither side has sent anything for that long, so that a connection whose other end is gone without a word does not stay for ever.
- The time is counted for both ways together. It starts when the connection is joined, and starts again each time bytes go either way.
- A connection lasts for as long as one side sends, whichever side that is.
- A side that takes nothing for the quiet time is quiet too: a write that makes no progress for that long fails, and the connection ends.
- When a connection ends for being quiet, both sides are told that it has ended.
- The quiet time holds once the connection is joined, and not before.
- A quiet time of zero ends a connection as soon as it is joined, with nothing carried.

### A connection of UDP

- UDP has no connections, so one is made of all the datagrams that one sender writes to one address of the socket.
- It starts with the first of them.
- What the same sender writes to another address of the socket is another connection.
- The function can ask the connection for the address of its sender.
- What the sender writes before its connection is joined is kept, up to 64 datagrams with the first one. The ones that come beyond are lost.
- When the function returns without joining the connection, what was kept is lost, and the sender's next datagram starts another connection.

### Joining a connection of UDP

- A connection is joined to a destination: a socket of UDP that the function has opened and connected to where the datagrams go. It is a socket of the connection's own.
- A connection is joined once: joining takes it.
- Joined, the datagrams that were kept go on first, in the order they came.
- Then each datagram of the sender goes on through that socket, and each datagram that comes back goes to the sender.
- An answer leaves from the address the sender wrote to, also when the served socket listens on every address of the machine, so that the sender takes it for its answer.
- The system says that address with each datagram, because the socket is made to ask for it when serving starts. When the system does not say it, the answer leaves from the address the system chooses.
- A datagram is carried whole, whatever its length. An empty one is carried too.
- The connection ends when neither side has sent anything for the quiet time. UDP always has one: the caller gives it.
- The sender's next datagram then starts another connection, with the next number.
- A sender that goes on writing keeps its connection, also when its datagrams cannot be sent on.
- What the network says of an earlier datagram, such as nobody listening at the destination, ends nothing. When the system gives that word in the place of sending a datagram, the datagram is sent once more.
- Once somebody listens at the destination, the same connection reaches it.
- The connection also ends when its destination fails in any other way.
- The bytes of a datagram that goes to the destination are counted when the system takes it, also when nobody listens there. The bytes of an answer are counted when it is sent to the sender.
- A quiet time of zero ends a connection as soon as it is joined, once the datagrams that were kept have gone on.
- When the destination cannot be made not to wait, nothing is carried and both counts are 0.

### What UDP loses

UDP allows a datagram to be lost, and these are:

- The datagrams of a sender that comes while as many connections are open as allowed.
- A datagram that cannot be sent on at once, toward the destination or back to the sender.
- The datagrams of a sender beyond the 64 that are kept before its connection is joined.
- The datagrams that were kept for a connection whose function returns without joining it.
- The datagrams that a sender writes after its joined connection has ended and before its function has returned.
- The datagram for which no thread can be started.

### Stopping

- The caller stops the serving by dropping what it got when serving started.
- The socket closes, every connection ends, and the drop returns once the function of each connection has returned.
- For a stream, every socket of every open connection is ended both ways: the connection itself, and the destination it is joined to.
- A function that still reads its client does not hold the drop: its read ends.
- A destination that a function joins after the stop is ended at once.
- A serving that has as many connections as it may stops as any other.
- For UDP, each joined connection sees the stop and ends. The stop is looked for before each datagram, so that a socket that is never quiet cannot hide it.
- After the stop, nothing listens at the socket: a client of a stream is refused, and the address of UDP is free.
- The file of a Unix socket stays after the stop. It is the caller's, who made it.

### The forwards of the command

- The command serves each forward of its description with the library: it listens where `listen` says, and joins each connection to one that it opens where `to` says.
- It serves all that it is given or none of it. Every forward is checked before any place is taken, and every place is taken before any is served.
- The forwards are taken, and served, in the order of their names.
- A `listen` or a `to` that starts with `/` or with `.` is the path of a Unix socket.
- Any other `listen` is an IP address, a colon and a port. A name is not taken there. The system chooses a free port when the port is 0.
- Any other `to` is an address or a name, a colon and a port from 1 to 65535.
- A path that does not start at the root starts where it is written: at the folder of the file that gives it, or where the command is typed when an operation gives it. The command keeps it, and says it, from the root and without the `.` it started with.
- To listen at a path, the command makes the file of the socket there.
- A socket that is at the path, and that nothing listens at any more, is one that an earlier command left: it is removed first.
- Anything else that is at the path is not touched, and is an error: a file that is no socket, or a socket that something still listens at.
- The command does not remove the file of its socket. A command that is killed leaves it, and the next one takes the place again.
- A forward that listens at a path carries a stream. A forward that listens at an address carries what `protocol` says: a stream over TCP, or the datagrams of UDP.
- A stream goes from an address or a Unix socket to an address or a Unix socket.
- For a stream whose `to` is an address or a name, the name is looked up for each connection, so that it is followed when it changes. Each of its addresses is tried in turn, each for up to `connect_limit`, and the first that accepts is used.
- For a stream whose `to` is a path, the command connects to the Unix socket there, and `connect_limit` does nothing.
- When the other address cannot be reached, the command says so in a line, and the connection is closed. The forward goes on.
- A stream has no quiet time unless `idle` gives one.
- For UDP, each connection gets a socket of its own toward `to`, on a port that the system chooses. The name is looked up for each connection, and the first of its addresses is used.
- For UDP, a name that cannot be looked up is said in a line as unreachable, and the datagrams of that connection are lost. Nobody listening at `to` is not: the connection is joined, and its datagrams are lost as UDP allows.
- For UDP, the quiet time is two minutes unless `idle` gives another: the shortest that the rules for address translators allow for a connection of UDP (RFC 4787).
- The command goes on until it is killed. Every connection ends then.

### What the command refuses

Each of these ends the command before it serves anything. What is wrong in a description is said after the file or the argument that wrote it, with the keys that lead to it and the line of a file.

- No verb, or another one than `serve`: `usage: wire serve [<file> | <operation>]...`.
- A file that cannot be read.
- A description without `forwards`.
- A description whose `forwards` holds no forward: `` `forwards` is empty ``.
- Forwards that are written as a list. The message says that things that have keys are each written as a table with a name.
- A key that the description does not have, beside `forwards` or in a forward. The message names the key, and the keys that may be there.
- A forward without `listen` or without `to`.
- A `to` that is neither a path nor a host, a colon and a port from 1 to 65535: `` `forwards.<name>`: `to` is `<text>`, which is not the path of a Unix socket, nor a host, a colon and a port ``.
- A `protocol` that is neither `"tcp"` nor `"udp"`.
- A `connect_limit` in a forward of UDP: `` `forwards.<name>`: `connect_limit` is for TCP ``.
- A forward of UDP whose `listen` or `to` is a path: `` `forwards.<name>`: a Unix socket carries a stream here, which UDP is not ``.
- A `listen` that is neither a path nor an IP address with its port: `` `listen` is `<text>`: `` and what is wrong with it. This message does not name the forward.
- A place that cannot be listened at, such as an address that is taken: the address or the path, a colon and the error of the system.
- A `max_connections` that is not a whole number from 0 up.
- A `connect_limit` or an `idle` that is not a time with its unit.

## The library

A program that uses the crate as a library can:

- Serve a listening socket of TCP with `tcp::serve`, and a listening Unix socket that carries a stream with `unix::serve`. Each takes the socket, how many connections are served at the same time, a quiet time or none, and the function that decides for each connection.
- Serve a socket of UDP with `udp::serve`. It takes the socket, how many connections are served at the same time, a quiet time, and the function.
- Get a `Serving` back at once from each of the three, or the error of the system that kept the serving from starting.
- Stop the serving by dropping the `Serving`. It has nothing else to ask.
- In the function of a stream, ask the `Connection` for its number with `number`, reach the connection itself with `client` to read what it asks for and to answer it, and join it with `join` to a connection of TCP or of a Unix socket. `join` returns once the connection has ended, with the bytes that went to the destination and the bytes that came back.
- Name the connection of each kind of stream: `tcp::Connection` and `unix::Connection` are `Connection` for a connection of TCP and for one of a Unix socket.
- In the function of UDP, ask the `udp::Connection` for its number with `number` and for the address of its sender with `from`, and join it with `join` to a socket of UDP that is connected to where the datagrams go. `join` returns once the connection has ended, with the bytes that went to the destination and the bytes that came back.
- Tell which connections carry a stream with `Stream`: the ones of TCP and the ones of a Unix socket. A program cannot add a kind.
- Use one function for every connection of a socket. It is called for several of them at the same time, each on the thread of its connection.

The crate has one feature in `Cargo.toml`:

- `command`, which is on by default, turns on the `wire` command, and with it the dependencies on `clic`, `humantime-serde` and `serde`.
- Without it, the crate is the library, and depends on `libc` and `rustix` alone.

## The command

The command has one verb, `serve`. `wire serve` is followed by its description as a chain, which the `clic` crate reads: any number of arguments, each a TOML file or an operation on a single key, applied from left to right. It listens at each address that the description names, and carries each connection to the address that the description names for it, until it is killed.

**The chain**

- A file is laid over what came before it. A table is merged with the table that has its key, key by key. Anything else takes the place of what was there.
- An operation changes what one path holds. A path is the keys that lead to a value, joined by dots, such as `forwards.web.to`.
- `forwards.web.to=127.0.0.1:9000` puts the value at the path.
- With `+` before it, an operation puts the value there as something new. It is an error when something is at the path already.
- With `~` before it, as in `~forwards.web.to=127.0.0.1:9000`, an operation puts the value there as a change. It is an error when nothing is at the path.
- With `-` before a path and no value, as in `-forwards.web`, an operation removes what is at the path. It is an error when nothing is there.
- The value of an operation is read as what its key takes: a text as it is typed, or a number. A value that is written in TOML is read as TOML.
- An argument is an operation when what stands before its first `=`, or after its `-`, is a path. Anything else is a file. A file whose name looks like an operation is given with `./` before it.
- The description is read once, when the command starts, from what the whole chain leaves. Operations alone can give it, with no file.
- The command takes no option.

**The description** holds a table `[forwards.<name>]` for each address to listen on, under a name that a later file or operation changes it by. `forwards` must be given, with one forward or more. Each forward has these keys and no other:

| Key | Type | Without it | What it says |
| --- | --- | --- | --- |
| `listen` | text | must be given | Where to listen: an address with its port, or the path of a Unix socket |
| `to` | text | must be given | Where each connection is carried to: an address or a name, a colon and a port, such as `"192.0.2.7:5432"` or `"db.example.com:5432"`, or the path of a Unix socket, such as `"/run/app.sock"` |
| `protocol` | text: `"tcp"` or `"udp"` | `"tcp"` | What a forward that listens at an address carries |
| `max_connections` | whole number, from 0 up | 1024 | How many connections are carried at the same time |
| `connect_limit` | text: a time with its unit | `"10s"` | For TCP, how long the other address may take to accept a connection |
| `idle` | text: a time with its unit | `"2m"` for UDP, no quiet time for a stream | How long a connection may be quiet before it ends |

A time is written as in `"300ms"`, `"10s"` or `"2m"`.

**What it prints**

- Each line goes to the standard output. A reader that has left is not an error: the command goes on.
- `listening on <place>` once for each forward, in the order of their names.
- `<place> <number> joined` when a connection is joined to the other address.
- `<place> <number> ended sent <bytes> received <bytes>` when a joined connection ends: the bytes that went to the other address, then the bytes that came back.
- `<place> <number> unreachable: <error>` when the other address cannot be reached, with the error of the system.
- `<place>` is where the forward listens: the address and the port of TCP, with the port that the system chose when the description says 0, the same with `/udp` after it for UDP, or the path of a Unix socket.
- `<number>` is the number of the connection, counted from 1 for each forward.
- What is wrong goes to the standard error, in one message after `wire: `.

**How it ends**

- With 1 when it cannot serve what it is given: a verb that is missing or wrong, a chain that cannot be read, a description that is wrong, or a place that cannot be listened at.
- It has no other exit code. Once it serves, it goes on until it is killed.

**What a description cannot say**, and only the library does:

- Decide for each connection with a function of the caller: read what it asks for, answer it, join it to a destination of its own, or end it.
- Serve a socket that exists already, such as one that listens in another network.

The README holds the examples that the tests run. This is the file of its first one, and the lines that it shows of a command at work:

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

```text
listening on 127.0.0.1:8080
listening on 127.0.0.1:5353/udp
127.0.0.1:8080 1 joined
127.0.0.1:8080 1 ended sent 78 received 890
127.0.0.1:5353/udp 1 joined
127.0.0.1:8080 2 unreachable: Connection refused (os error 111)
```

## Requirements and limits

- Linux.
- The part for UDP asks the system which of its addresses a datagram was sent to, in the way Linux has for that, for IPv4 and for IPv6.
- A served socket takes one thread, each of its connections one more, and each joined stream a second one.
- At most 64 datagrams of a sender are kept before its connection is joined.
- In a description, `listen` takes no name.
- In a description, a forward of UDP uses the first address of a name, and no other.
- The path of a Unix socket is no longer than the system allows. The command makes a path whole from the root before it uses it, so a short one in a deep folder may be too long: the command then ends with `path must be shorter than SUN_LEN` after the path.
- The examples of the README need `python3` for their servers and `curl` for a client. Their servers are on the loopback, so they need no internet.

## Files

- `src/lib.rs`: the root of the crate, whose documentation is the README. It holds `Serving`, a socket that is being served, and what starts and stops the thread that serves it.
- `src/stream.rs`: what a stream of bytes is carried with, whichever kind of socket carries it. It serves a listening socket, and joins each connection it accepts to the connection that the caller's function opens for it.
- `src/copy.rs`: copies bytes both ways between two connections, until both have finished sending, one of them breaks, or neither has sent anything for too long.
- `src/tcp.rs`: TCP. It serves a listening socket, and joins each connection it accepts to the connection that the caller's function opens for it.
- `src/unix.rs`: Unix sockets that carry a stream. It serves a listening socket, and joins each connection it accepts to the connection that the caller's function opens for it.
- `src/udp.rs`: UDP. It serves a socket, and joins the datagrams of each sender to the socket that the caller's function opens for them.
- `src/datagram.rs`: one datagram of a UDP socket, with the local address it was sent to.
- `src/main.rs`: the `wire` command. It listens at each address that its description names, and carries each connection to the address that the description names for it.
- `tests/tcp.rs`: each test serves a real listening socket on the loopback, and joins its connections to servers that are on the loopback too.
- `tests/unix.rs`: each test serves a real Unix socket in a folder of its own, or joins a connection to one.
- `tests/udp.rs`: each test serves a real UDP socket on the loopback, and joins its senders to servers that are on the loopback too.
- `tests/command.rs`: the `wire` command, run as a user runs it: what it prints for each connection, and what it refuses to serve.
- `tests/trial/mod.rs`: starts a command in a test, gives the lines it prints as they come, and kills it when the test lets go of it.

## Tests

Every test uses real sockets. The tests of the command need the feature `command`, and start the command with `tests/trial/mod.rs`.

- **A stream over TCP.** Each way ends on its own, so a server that answers only once its client has finished sending still reaches it, and the bytes of each way are counted. Fifty connections that are all open before any carries a byte each get their own answer. With a limit of 3 and twenty clients at once, the destination never holds more than 3, and every client is served in the end.
- **Stopping a stream.** Dropping the serving ends every connection and closes the listener, also when the serving is full: the function has returned before the drop does, both ends see the end, and a new client is refused. The drop does not wait for a function that still reads its client.
- **The quiet time of a stream.** A connection lasts for as long as one side sends, for longer than the quiet time and whichever side it is. It ends one quiet time after its last byte, give or take, both sides are told, and the bytes are counted.
- **Unix sockets.** A stream goes from a Unix socket to TCP, and from TCP to a Unix socket, as between two sockets of one kind. Stopping ends the connections of a Unix socket, nothing listens there any more, and the file of the socket stays.
- **The connections of UDP.** Each of twenty senders is a connection of its own, with a socket of its own toward the destination, and gets its answers whole: short, empty and long. The socket listens on every address, and each answer comes from the address that its sender wrote to. Each connection ends once it is quiet, the numbers run from 1 to 20, and the bytes that are said are the bytes that were carried.
- **The quiet time of UDP.** A connection lasts while its sender writes, for longer than the quiet time, and ends once it is quiet. The sender's next datagram starts another, with the next number and another socket toward the destination.
- **The limit of UDP.** With a limit of 3 and six senders, three are answered and the datagrams of the others are lost, while the three go on.
- **What UDP keeps.** What a sender writes before its connection is joined goes on in the order it came.
- **The word of the network.** Nobody listening at the destination ends no connection: once somebody listens, the same connection reaches it, and the datagrams that were lost count as sent.
- **Stopping UDP.** Dropping the serving ends every connection, returns once each function has returned, and leaves the address free.
- **What the command prints.** Where it listens, with a port that the system chose, then each connection that is joined, what it carried each way, and one that finds nothing at the other address. The other address is given as a name, each of whose addresses is tried, and the description is what a file and an operation leave together.
- **Several forwards.** One description names a forward of TCP and one of UDP. They are said in the order of their names, and each line tells which one it is about. A connection of UDP is joined at its sender's first datagram, and ends once it has been quiet for the `idle` of the file.
- **What the command refuses.** An unknown key, no forward, forwards as a list, a `to` without a port, an unknown `protocol`, a `connect_limit` for UDP, an address that is taken, UDP toward a path, and a path where something that is no socket is. Each ends the command with 1 and a message that says what is wrong, with nothing served: not even the forwards before the one that is wrong.
- **Unix sockets in a description.** Either end of a forward is a Unix socket, a path that does not start at the root starts at the folder of the file, and a socket that a killed command left is replaced by the next one.
- **The README.** `cargo test` runs its examples in code as tests of the documentation. No test reads the file of the first example or types its commands. One did until 6 December 2026: the decisions say why it is gone.

## Decisions

- **The library is frozen.** Nothing in the crate changes without the owner's yes: not to fix a bug, not to add a feature. Whoever finds something wrong or missing says what it is and what the change would be, and waits. The owner's rule of 26 November 2026: "those libraries should be stable from now on. do not make a change to those libraries without my approval (bug fixing, adding feature, etc)".
- **A library and a command.** The crate does a job, so it is both. The command does the job from a description that holds what the library is given, and can do nothing that the library cannot. The owner's decision of 25 November 2026. A person can then read a description without reading code, and try one without compiling.
- **An independent library.** Another project could use it, so it is a solution of its own, with its own tests, and it knows nothing of the projects that use it. The owner's rule, in `AGENTS.md`.
- **A generic solution.** It does not assume one user: when it can offer what its mechanism allows, it does. The owner's rule, in `AGENTS.md`. On 25 and 26 November 2026 the crate was read as a tool of its own and given what it lacked for that: Unix sockets on either side of a stream, a quiet time for TCP, and, in a file, several forwards and destinations given by name. The owner approved the features of that round one by one.
- **The description is a chain.** The owner's design of 26 November 2026, because one TOML file for each call does not suit what changes at each call. The arguments are "just a list of strings, multiple toml / override can be chained", with no `--` before a key.
- **The operations of a chain.** The owner's choices of 26 November 2026. An operation with `+` "HAS TO create (otherwise error)". One operation only changes what is there, at the owner's request. Removing what is not there is an error. The signs exist in arguments only, not in a file.
- **Forwards are tables under names.** The owner's decision of 26 November 2026: a list of things that have keys is not allowed in a file, so that merging has one rule. With a list, "should we override ? or extend ?" has no answer.
- **Where a path starts.** The owner's words of 26 November 2026: "relative to the file it is in (or the working dir when passed as argument)".
- **It names no other component.** The rule that the crate knows nothing of another component's scope covers what it says, not only its code: its README, comments, messages and examples must name no other component, and give no advice that points at one. Where the crate has a limit, it states the limit and stops. The owner's rule of 25 November 2026: "What did I say about not spilling information between library / crates ?". The line of the README that says what the crate must not know may stay.
- **Few examples.** The README states the scope and shows a few toy examples, each with several capabilities and a comment for each: a file for the command where a file can say it, with the same in code folded below it. The tests run the code. At the owner's request of 26 November 2026.
- **The crate is called `wire`.** It was `port-forward` until 6 December 2026. That day the owner wrote: "ok, we will move port-forward, but we need to rename it first. what would be a good name ?". Of `ferry`, the first name that was proposed: "ferry is slow". Of the second: "wire is great, let's go with that". To wire one thing to another is to connect them directly, which is what the crate does with two connections. The crate, its library and its command took the name. Nothing else changed: the keys of a description are as they were.
- **A repository of its own, and no `test-support`.** On 5 December 2026 the owner wrote of the libraries: "I'm thinking about moving the libraries to their own individual repo, to make sure they are developped independently, with their initial spec." On 6 December 2026 the owner was told how this one would move: the four tests of its command kept, with what they need of `test-support` among its own tests, the test of its README removed, and no dependency on `test-support`. Later that day the owner wrote: "ok, we will move port-forward, but we need to rename it first." `test-support` is a crate of the repository that this crate came from. The tests of the command used it to start the command and to read what it prints: what they need of it is now `tests/trial/mod.rs`. One more test typed the commands that the README shows and compared what they print: it is removed, and nothing takes its place.

Not confirmed by the owner:

- The sign `~` for the operation that only changes what is there. The owner asked for the operation and has not objected to the sign.
- A value that is typed in an operation is read as what its key takes, and as TOML when it is written as TOML.
- `~` needs the exact path to be there, so it refuses a key that an earlier file left to its default.
- Things under names are taken in the order of their names, which is the order of the forwards here.
- The keys of a description kept the word `forwards` when the crate was renamed. The owner was told so, and gave no answer on that point.

## Not built

Nothing is planned.

## Open

Nothing is open.
