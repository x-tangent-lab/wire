# wire

Serve a socket, and join each connection that comes to it to another one, for TCP, for Unix sockets and for UDP.

This describes the crate on 6 December 2026.

## Scope

- It carries a stream, over TCP or over a Unix socket, and the datagrams of UDP.
- It has the same notions for all of them: a connection, a function of the caller that decides for each one, a limit on how many are carried at the same time, and a stop that ends them all.
- It serves a socket that it is given, in whatever network that socket lives, on an `epoll` loop of its own.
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
- Serving starts one `epoll` loop thread that owns the socket and all joined connections, and returns at once.
- That thread never blocks on one connection or on one datagram. Every watched socket is non-blocking, and an `eventfd` wakes the loop for queued handoffs and for stop.
- Each new connection is dispatched to the caller's synchronous decision function on an auto-scaling cached worker pool. Warm workers are reused without spawning new threads under steady traffic, scale up on demand when existing workers are busy (capped naturally by `max_connections`), and exit automatically after 5 seconds idle.
- The function decides: it calls `join` to hand the connection and its destination immediately to the `epoll` loop (freeing the worker at once), or returns without joining to end the connection.
- The function runs for several connections at the same time.
- The connections of a served socket are numbered from 1, in the order they came.
- A joined connection reports how many bytes it carried each way once it has ended — how many went to the destination, then how many came back — via an optional `on_end` callback run on the `epoll` loop thread. Every `join` invokes `on_end` exactly once (if registered).
- When no worker thread can be started for a connection, a stream is closed and a datagram is lost. The serving goes on.
- When accepting or receiving fails for a transient reason, such as a process out of descriptors or memory, the listening/UDP socket is disarmed for 50 ms while active connections continue flowing on the `epoll` loop, and then re-armed.
- A serving loop that can no longer wait on `epoll` stops serving.

### The limit on connections

- The caller says how many connections are served at the same time.
- A connection counts from when it comes until it ends (either when its decision function returns without joining, or when its joined transfer finishes).
- For a stream, the listening socket is disarmed in `epoll` while that many are active. A client that comes then waits in the kernel backlog until a slot frees up.
- For UDP, the datagrams of a sender that has no connection are lost while that many are open. No connection is made of them, and no number is used.
- The connections that are open go on meanwhile.
- A limit of 0 serves no connection.

### A connection of a stream

- A connection is one that the listening socket accepts, of TCP or of a Unix socket.
- Before joining, it is blocking so the caller's function can inspect addresses, read what it asks for, and answer it with standard `Read`/`Write`.
- What the function leaves unread goes on to the destination once the connection is joined.
- The function can attach already-read bytes with `prepend` so they are sent to the destination first before unread bytes follow.
- The connection is closed when the function returns without joining, or once its joined transfer ends.

### Joining a stream

- A connection is joined to a destination: a connection that the function has opened, of TCP or of a Unix socket.
- Either kind is joined to either: one that came over TCP to a Unix socket, or the other way round.
- A connection is joined once: joining takes it and hands both sockets off immediately to the `epoll` loop.
- On join, both sockets have any pre-join read/write timeouts cleared, `TCP_NODELAY` enabled (for TCP), and non-blocking mode set.
- Joined, the `epoll` loop transfers bytes both ways via Linux `splice(2)` through one reusable non-blocking pipe per loop (zero userspace copies on the normal path), falling back to `read`/`write` through one shared 64 KiB buffer if the kernel rejects `splice`.
- When a destination is backpressured (`WouldBlock` or partial transfer), only the unwritten remainder spills into a per-direction pending buffer (the same buffer used for `prepend`), read interest pauses on the source, and write interest drains it once the destination is writable.
- Each way ends on its own. When one side sends EOF, the other is shut down for writing and can still send: a side that has finished sending still gets its answer.
- An end with no wanted read or write interest is unregistered from `epoll` so half-closed sockets never busy-spin on `EPOLLHUP`.
- The connection ends cleanly when both sides have finished sending, or is shut down both ways when either side breaks or times out.
- A byte is counted as soon as it is successfully written or spliced to the other side.

### The quiet time of a stream

- A socket is served with a quiet time or without one.
- Without one, a joined connection may be quiet for as long as it likes.
- With one, a joined connection ends once neither side has made write progress for that long, tracked by a lazy-repush min-heap with an O(1) hot path and bounded memory.
- The time is counted for both ways together. It starts when the connection is joined, and refreshes on every partial write or splice in either direction.
- A connection lasts for as long as either side makes progress, including a slowly draining backpressured stream.
- A peer that accepts nothing for the quiet time makes no write progress, so the connection ends once the quiet time elapses.
- When a connection ends for being quiet, both sides are shut down both ways.
- The quiet time holds once the connection is joined, and not before.
- A quiet time of zero ends a connection as soon as it is joined, with nothing carried and `on_end(0, 0)`.

### A connection of UDP

- UDP has no connections, so one is made of all the datagrams that one sender writes to one local address of the socket.
- It starts with the first of them.
- What the same sender writes to another local address of the socket is another connection.
- The function can ask the connection for its number (`number`), the address of its sender (`from`), the local IP it arrived on (`to`, when reported by the system), and the payload bytes of the first datagram (`first`).
- What the sender writes before its connection is joined is kept, up to 64 datagrams including the first one. The ones that come beyond are lost.
- When the function returns without joining the connection, what was kept is lost, and the sender's next datagram starts another connection.

### Joining a connection of UDP

- A connection is joined to a destination: a socket of UDP that the function has opened and connected to where the datagrams go. It is a socket of the connection's own.
- A connection is joined once: joining takes it and hands the destination off immediately to the `epoll` loop.
- On the `epoll` loop thread, the datagrams that were kept are flushed to the destination in exact arrival order before live datagrams enter the open path, preventing reordering.
- All active destination sockets are multiplexed on the same `epoll` loop using one shared 64 KiB buffer and zero mutexes on the packet hot path.
- An answer leaves from the address the sender wrote to, also when the served socket listens on every address of the machine (`0.0.0.0` or `[::]`), so that the sender takes it for its answer.
- The system says that address with each datagram (`IP_PKTINFO` / `IPV6_RECVPKTINFO`), enabled when serving starts. When the system does not say it, the answer leaves from the address the system chooses.
- A datagram is carried whole, whatever its length. An empty one is carried too.
- The connection ends when neither side has sent anything for the quiet time. UDP always has one: the caller gives it.
- The sender's next datagram then starts another connection, with the next number.
- A sender that goes on writing keeps its connection, also when its datagrams cannot be sent on.
- Asynchronous network errors reported for an earlier datagram (`ConnectionRefused`, `HostUnreachable`, `NetworkUnreachable`, `EMSGSIZE`) end nothing. When the system reports one in place of sending a datagram, the datagram is sent once more.
- Once somebody listens at the destination, the same connection reaches it.
- The connection also ends when its destination fails in any other way.
- The bytes of a datagram that goes to the destination are counted when the system takes it, also when nobody listens there. The bytes of an answer are counted when it is sent to the sender.
- A quiet time of zero flushes kept datagrams on join and immediately ends the connection with `on_end(sent, 0)`.
- When the destination cannot be made non-blocking, nothing is carried and `on_end(0, 0)` runs.

### What UDP loses

UDP allows a datagram to be lost, and these are:

- The datagrams of a sender that comes while as many connections are open as allowed.
- A datagram that cannot be sent on at once, toward the destination or back to the sender.
- The datagrams of a sender beyond the 64 that are kept before its connection is joined.
- The datagrams that were kept for a connection whose function returns without joining it.
- The datagram for which no worker thread can be started.

### Stopping

- The caller stops the serving by dropping the `Serving` handle.
- The listening or UDP socket closes immediately, every joined connection is shut down and its `on_end` callback runs, every pre-join stream client socket is shut down both ways so blocked reads in decision functions unblock immediately, every running decision worker returns, and any join that raced with shutdown is closed at once with `on_end(0, 0)`.
- `Drop` returns only once every decision function and every `on_end` callback has returned.
- A serving that has as many connections as it may stops as any other.
- After the stop, nothing listens at the socket: a client of a stream is refused, and the address of UDP is free.
- In the library, the file of a Unix socket stays after the stop. It is the caller's, who made it.

### The forwards of the command

- The command serves each forward of its description with the library: it listens where `listen` says, and joins each connection to one that it opens where `to` says.
- It serves all that it is given or none of it. Every forward is checked before any place is taken, and every place is taken before any is served. If binding a later forward fails, any Unix socket files created for earlier forwards in that startup are removed.
- The forwards are taken, and served, in the order of their names.
- A `listen` or a `to` that starts with `/` or with `.` is the path of a Unix socket.
- Any other `listen` is an IP address, a colon and a port. A name is not taken there. The system chooses a free port when the port is 0.
- Any other `to` is an IPv4 address, a bracketed IPv6 address (`[::1]:5432`), or a host name, a colon and a port from 1 to 65535. Unbracketed IPv6 literals without a port are refused.
- A path that does not start at the root starts where it is written: at the folder of the file that gives it, or where the command is typed when an operation gives it. The command keeps it, and says it, from the root and without the `.` it started with.
- To listen at a path, the command makes the file of the socket there.
- A socket that is at the path, and that nothing listens at any more, is one that an earlier crashed or `SIGKILL`ed command left: it is removed first.
- Anything else that is at the path is not touched, and is an error: a file that is no socket, or a socket that something still listens at.
- On `SIGINT` or `SIGTERM` (caught via `signalfd`), the command stops every forward cleanly, prints final `ended` counts for active connections, removes Unix socket files it created (only if the path still has the same device and inode), and exits with 0.
- A forward that listens at a path carries a stream. A forward that listens at an address carries what `protocol` says: a stream over TCP, or the datagrams of UDP.
- A stream goes from an address or a Unix socket to an address or a Unix socket.
- For a stream whose `to` is an address or a name, the name is looked up for each connection, so that it is followed when it changes. Each of its addresses is tried in turn, each for up to `connect_limit`, and the first that accepts is used.
- For a stream whose `to` is a path, the command connects to the Unix socket there, and `connect_limit` does nothing.
- When the other address cannot be reached, the command says so in a line, and the connection is closed. The forward goes on.
- A stream has no quiet time unless `idle` gives one.
- For UDP, each connection gets a socket of its own toward `to`, on a port that the system chooses. The name is looked up for each connection, and the first of its addresses is used.
- For UDP, a name that cannot be looked up is said in a line as unreachable, and the datagrams of that connection are lost. Nobody listening at `to` is not: the connection is joined, and its datagrams are lost as UDP allows.
- For UDP, the quiet time is two minutes unless `idle` gives another: the shortest that the rules for address translators allow for a connection of UDP (RFC 4787).

### What the command refuses

Each of these ends the command before it serves anything or leaves any socket on disk. What is wrong in a description is said after the file or the argument that wrote it, with the keys that lead to it and the line of a file.

- No verb, or another one than `serve`: `usage: wire serve [<file> | <operation>]...`.
- A file that cannot be read.
- A description without `forwards`.
- A description whose `forwards` holds no forward: `` `forwards` is empty ``.
- Forwards that are written as a list. The message says that things that have keys are each written as a table with a name.
- A key that the description does not have, beside `forwards` or in a forward. The message names the key, and the keys that may be there.
- A forward without `listen` or without `to`.
- A `to` that is neither a path nor a host, a colon and a port from 1 to 65535 (including unbracketed IPv6 literals): `` `forwards.<name>`: `to` is `<text>`, which is not the path of a Unix socket, nor a host, a colon and a port ``.
- A `protocol` that is neither `"tcp"` nor `"udp"`.
- A `connect_limit` in a forward of UDP: `` `forwards.<name>`: `connect_limit` is for TCP ``.
- A forward of UDP whose `listen` or `to` is a path: `` `forwards.<name>`: a Unix socket carries a stream here, which UDP is not ``.
- A `listen` that is neither a path nor an IP address with its port: `` `forwards.<name>`: `listen` is `<text>`: `` and what is wrong with it.
- A place that cannot be listened at, such as an address that is taken: the address or the path, a colon and the error of the system.
- A `max_connections` that is not a whole number from 0 up.
- A `connect_limit` or an `idle` that is not a time with its unit.

## The library

A program that uses the crate as a library can:

- Serve a listening socket of TCP with `tcp::serve`, and a listening Unix socket that carries a stream with `unix::serve`. Each takes the socket, how many connections are served at the same time, a quiet time or none, and the function that decides for each connection.
- Serve a socket of UDP with `udp::serve`. It takes the socket, how many connections are served at the same time, a quiet time, and the function.
- Get a `Serving` back at once from each of the three, or the error of the system that kept the serving from starting.
- Stop the serving by dropping the `Serving`. It has nothing else to ask.
- In the function of a stream, ask the owned `Connection` for its number with `number`, reach the connection itself with `client` to read what it asks for and answer it, attach already-read leading bytes with `prepend`, register a completion callback with `on_end`, and hand it off immediately with `join` to a connection of TCP or of a Unix socket.
- Name the connection of each kind of stream: `tcp::Connection` and `unix::Connection` are `Connection<TcpStream>` and `Connection<UnixStream>`.
- In the function of UDP, ask the owned `udp::Connection` for its number with `number`, the sender's address with `from`, the local address it arrived on with `to`, and the first datagram's bytes with `first`, register a completion callback with `on_end`, and hand it off immediately with `join` to a connected socket of UDP.
- Tell which connections carry a stream with `Stream`: the ones of TCP and the ones of a Unix socket. A program cannot add a kind.
- Use one function for every connection of a socket. It runs synchronously on cached worker threads, for several connections at the same time.

The crate has one feature in `Cargo.toml`:

- `command`, which is on by default, turns on the `wire` command, and with it the dependencies on `clic`, `humantime-serde` and `serde`.
- Without it, the crate is the library, and depends on `libc` and `rustix` alone.

## The command

The command has one verb, `serve`. `wire serve` is followed by its description as a chain, which the `clic` crate reads: any number of arguments, each a TOML file or an operation on a single key, applied from left to right. It listens at each address that the description names, and carries each connection to the address that the description names for it, until `SIGINT` or `SIGTERM`.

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
| `to` | text | must be given | Where each connection is carried to: an address or a name, a colon and a port, such as `"192.0.2.7:5432"`, `"[::1]:5432"` or `"db.example.com:5432"`, or the path of a Unix socket, such as `"/run/app.sock"` |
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

- With 0 on `SIGINT` or `SIGTERM`, after closing every listener, ending every active connection, printing final byte counts, and removing Unix socket files it created.
- With 1 when it cannot serve what it is given: a verb that is missing or wrong, a chain that cannot be read, a description that is wrong, or a place that cannot be listened at.

**What a description cannot say**, and only the library does:

- Decide for each connection with a function of the caller: read what it asks for, inspect UDP `first()`/`to()`, answer it, prepend already-read bytes, join it to a destination of its own, or end it.
- Serve a socket that exists already, such as one that listens in another network.

## Requirements and limits

- Linux (`epoll`, `splice`, `eventfd`, `signalfd`, `IP_PKTINFO`, `IPV6_RECVPKTINFO`).
- Each served socket uses one `epoll` loop thread for all joined connections, plus cached worker threads only while decision functions are running (shrinking back to zero when idle).
- Stream forwarding uses one reusable non-blocking pipe (2 descriptors) and one 64 KiB scratch buffer per served socket; UDP uses one 64 KiB buffer per served socket.
- At most 64 datagrams of a sender are kept before its connection is joined.
- `on_end` callbacks run on the serving `epoll` loop thread and should stay brief and non-blocking.
- In a description, `listen` takes no name.
- In a description, a forward of UDP uses the first address of a name, and no other.
- The path of a Unix socket is no longer than the system allows (`SUN_LEN`). The command makes a path whole from the root before it uses it.
- The examples of the README need `python3` for their servers and `curl` for a client. Their servers are on the loopback, so they need no internet.

## Files

- `src/lib.rs`: the root of the crate, whose documentation is the README. Holds `Serving`, `Wake` (`eventfd`), and the `OnEnd` callback type.
- `src/workers.rs`: auto-scaling, idle-expiring thread pool for callers' synchronous decision functions.
- `src/idle.rs`: shared lazy-repush min-heap for connection quiet-time deadlines and `epoll` timeout conversion.
- `src/copy.rs`: non-blocking `splice(2)` transfer engine using one reusable pipe per loop, per-direction backpressure/prefix pending buffers, and `read`/`write` fallback.
- `src/stream.rs`: single-`epoll` stream server shared by TCP and Unix sockets, with `Connection`, `Stream`, pre-join shutdown tracking, and `copy`/`idle` integration.
- `src/tcp.rs`: TCP public facade (`tcp::Connection`, `tcp::serve`).
- `src/unix.rs`: Unix stream socket public facade (`unix::Connection`, `unix::serve`).
- `src/udp.rs`: single-`epoll` UDP server with `udp::Connection` (`from`, `to`, `first`, `on_end`, `join`), lock-free packet path, ordered pre-join flush, ICMP resilience, and `idle` integration.
- `src/datagram.rs`: one datagram of a UDP socket, with the local address it was sent to (`IP_PKTINFO` / `IPV6_RECVPKTINFO`).
- `src/main.rs`: the `wire` command with upfront validation, `signalfd` clean shutdown, and inode-checked Unix socket cleanup.
- `tests/tcp.rs`: real TCP loopback tests covering half-close, concurrency, limits, drop semantics, quiet times, `prepend`, backpressure under `idle`, pre-join timeout clearing, and zero quiet time.
- `tests/unix.rs`: real Unix socket tests covering Unix↔TCP both ways with large transfers and clean stop.
- `tests/udp.rs`: real UDP tests covering IPv4 `0.0.0.0`, IPv6 `[::]` with `to()`/`first()`, quiet times, limits, strict pre-join ordering across `join`, zero quiet time, ICMP errors, and drop semantics.
- `tests/command.rs`: the `wire` command run as a user runs it: output, several forwards, upfront refusal (including malformed `listen` and unbracketed IPv6 `to`), Unix socket replacement after `SIGKILL`, and clean `SIGTERM` shutdown.
- `tests/trial/mod.rs`: starts a command in a test, gives its lines as they come, sends `SIGTERM`, and kills it on drop.

## Tests

Every test uses real sockets. The tests of the command need the feature `command`, and start the command with `tests/trial/mod.rs`.

- **A stream over TCP.** Half-close each way with byte counts; 50 concurrent connections; concurrency limit of 3 under 20 clients; `prepend` ordering with large payload and pre-join timeout clearing; 2 MiB backpressured slow-draining stream staying alive past `idle` with exact byte counts; zero quiet time ending on join.
- **Stopping a stream.** Dropping `Serving` ends every joined connection, runs every `on_end` callback before drop returns, closes the listener even when full, and unblocks a decision function still reading its client.
- **The quiet time of a stream.** Lasts while either side sends past the quiet time, ends one quiet time after the last byte, tells both sides, and counts bytes.
- **Unix sockets.** Large streams carried Unix↔TCP both ways with half-close and exact byte counts; stopping closes the listener and leaves the caller's socket file.
- **UDP.** 20 senders on `0.0.0.0` answering from `127.0.0.2` with short, empty, and long datagrams; IPv6 `[::]` answering from `[::1]` and routing using `to()` and `first()`; quiet time renewal and expiry; concurrency limit of 3; strict arrival order of datagrams sent before and across `join`; zero quiet time flushing kept datagrams; ICMP `ConnectionRefused` resilience; clean drop.
- **The command.** Dynamic port logging, multi-address DNS failover, chain overrides, TCP+UDP forwards in name order, upfront rejection (unknown key, empty forwards, list forwards, missing port, unbracketed IPv6 `to`, malformed `listen` naming the forward and leaving no earlier Unix socket behind, unknown protocol, UDP `connect_limit`, taken address leaving no earlier Unix socket behind, UDP Unix path, non-socket file at path), Unix socket replacement after `SIGKILL`, and clean `SIGTERM` shutdown printing final counts, removing sockets, and exiting 0.
- **The README.** `cargo test` runs both Rust examples in `README.md` as doc tests.

## Decisions

- **Single `epoll` loop + `splice(2)` data plane with decoupled handoff.** On 6 December 2026 the owner approved evolving the API (the project is early and no longer frozen) to replace the 2-threads-per-stream / 1-thread-per-UDP-session blocking design with a single `epoll` loop per served socket, zero-copy `splice(2)` via a shared pipe, an O(1)-hot-path idle heap, a cached worker pool for synchronous decision functions, stream `prepend`, UDP `first()`/`to()`, upfront CLI `listen` + IPv6 `to` validation, and clean `SIGINT`/`SIGTERM` shutdown removing Unix sockets created by the command (checked by device + inode).
- **A library and a command.** The crate does a job, so it is both. The command does the job from a description that holds what the library is given, and can do nothing that the library cannot. The owner's decision of 25 November 2026.
- **An independent library.** Another project could use it, so it is a solution of its own, with its own tests, and it knows nothing of the projects that use it. The owner's rule, in `AGENTS.md`.
- **A generic solution.** It does not assume one user: when it can offer what its mechanism allows, it does. The owner's rule, in `AGENTS.md`.
- **The description is a chain.** The owner's design of 26 November 2026: arguments are a list of TOML files and key operations applied in order, with no `--` flags.
- **The operations of a chain.** `+` creates (error if present), `~` changes (error if absent), `-` removes (error if absent). Signs exist in arguments only, not in files.
- **Forwards are tables under names.** Merging has one unambiguous rule; lists of keyed items are refused.
- **Where a path starts.** Relative to the file that wrote it, or the working directory when passed as an argument.
- **It names no other component.** The crate's code, README, comments, messages, and examples name no project that uses it.
- **Few examples.** The README states the scope and shows a few toy examples whose Rust code is run by `cargo test`.
- **The crate is called `wire`.** Renamed from `port-forward` on 6 December 2026.
- **A repository of its own, and no `test-support`.** Extracted on 6 December 2026 with `tests/trial/mod.rs` self-contained.

Not confirmed by the owner:

- The sign `~` for the operation that only changes what is there. The owner asked for the operation and has not objected to the sign.
- A value that is typed in an operation is read as what its key takes, and as TOML when it is written as TOML.
- `~` needs the exact path to be there, so it refuses a key that an earlier file left to its default.
- Things under names are taken in the order of their names, which is the order of the forwards here.
- The keys of a description kept the word `forwards` when the crate was renamed.

## Not built

Nothing is planned.

## Open

Nothing is open.
