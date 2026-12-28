# wire Specification

Serve a socket, and join each connection that comes to it to another one, for TCP, Unix sockets, Linux `AF_VSOCK`, and UDP — or bridge any two already-open streams directly.

Normative specification for `x-tangent-lab-wire` (`0.1.0`), covering Linux and macOS.

## Scope

- It carries a stream (over TCP, Unix domain sockets, or Linux `AF_VSOCK`) and the datagrams of UDP, plus standalone bridging of already-open stream pairs via `Bridge`.
- It has the same notions for all of them: a connection, a synchronous decision function of the caller, a concurrency limit, per-connection transport controls (`idle`, `max_duration`, `max_bytes`, `keepalive`), live atomic counters (`Stats`), graceful draining (`drain`), and immediate stop on `Drop`.
- It serves a socket that it is given, in whatever network that socket lives, on a single event loop of its own (`epoll` on Linux, `kqueue` on macOS).
- It is a library (`default = []`), and an optional command (`--features command`) that does the plain case from configuration files, environment variables, and CLI arguments via `x-tangent-lab-clic`.
- It does not open the other connection or decide where it leads in the library. The caller's function does.
- It does not parse protocols, terminate TLS, or rewrite what a connection carries.
- It does not carry what is none of these, such as Unix datagram sockets.
- The library does not make or remove the file of a Unix socket. The caller listens there and gives the socket.
- It must not know anything of the programs that use it.

## Rules

### Serving a socket & `Bridge`

- The caller opens the socket and gives it with a `Config` (`max_connections`, optional `idle`, optional `on_event` hook): `TcpListener`, `UnixListener`, `vsock::VsockListener` (Linux only), or `UdpSocket` (optionally bound with `SO_REUSEPORT` via `tcp::bind_reuseport` / `udp::bind_reuseport`), or creates a listener-less `Bridge::new(Config)`.
- Serving starts one event-loop thread (`epoll` on Linux, `kqueue` on macOS) owning the socket and all joined connections, and returns a `Serving` handle at once.
- Every watched socket is non-blocking; a wake descriptor (`eventfd` on Linux, non-blocking `CLOEXEC` self-pipe on macOS) interrupts the loop for queued handoffs, single-connection closes, graceful drain, and immediate stop.
- Each new connection runs the caller's synchronous decision function on an auto-scaling cached worker pool (`crates/wire/src/workers.rs`). Warm threads are reused under traffic, scaled up on demand without head-of-line blocking, catch panics (emitting `Event::DecisionPanicked` while recovering the slot and keeping the worker warm), and retire after 5 seconds idle.
- `Serving::handle()` and `Bridge::handle()` return a clonable, thread-safe `Handle` (`stats()`, `close(number)`, `stop()`) to observe counters, evict connections, or escalate an in-progress `drain` to an immediate stop from another thread.
- `Serving::stats()` and `Bridge::stats()` return live `#[non_exhaustive]` atomic snapshots (`active`, `accepted`, `joined`, `sent`, `received`).
- `Serving::close(number)` and `Bridge::close(number)` non-blockingly evict a single active connection (pre-join or joined), invoking `on_end` with `EndReason::Closed` if joined.
- `on_end` receives a `#[non_exhaustive]` `Ended` summary (`sent`, `received`, `duration`, `reason: EndReason`) and is panic-isolated so a callback panic cannot terminate the event loop.
- `Serving::drain(timeout)` and `Bridge::drain(timeout)` stop admitting new connections/pairs immediately (for streams, closing the listener at once; for UDP, refusing unknown senders while letting existing sessions finish), wait for active connections to finish up to `timeout` (or indefinitely when `None`), force-close stragglers with `EndReason::Stopped` once `timeout` elapses, wait for all workers and `on_end` callbacks, and return final `Stats`.
- Dropping `Serving` or `Bridge` stops immediately, shutting down every connection with `EndReason::Stopped`, unblocking pre-join reads, joining all workers, and running every `on_end` before `Drop` returns.

### Stream connections (`tcp`, `unix`, `vsock`, `Bridge`)

- Before joining, an accepted stream is blocking so the decision function can inspect addresses, read a protocol handshake/header, and reply.
- `prepend` attaches already-read bytes to send to the destination first before unread bytes follow; `prepend_to_client` (and `Pair::prepend_to_a`) attaches bytes to send non-blockingly back to the client first.
- Per-connection controls: `idle(Option<Duration>)` overrides the server's quiet time, `max_duration(Duration)` sets a hard lifetime ceiling even while traffic flows, `max_bytes(u64)` caps cumulative bytes across both directions, and `keepalive(Keepalive)` enables `SO_KEEPALIVE` / `TCP_KEEPIDLE` (`TCP_KEEPALIVE` on macOS) / `TCP_KEEPINTVL` / `TCP_KEEPCNT` on any TCP end of the pair.
- Joining clears pre-join read/write timeouts, sets `TCP_NODELAY` on TCP sockets, applies optional keepalive, switches both ends to non-blocking mode, and hands the pair to the shared `PairPool` (`crates/wire/src/bridge.rs`).
- Bytes transfer via Linux `splice(2)` through one reusable non-blocking pipe per event loop (zero userspace copies on the normal path, spilling unwritten remainders into a per-direction pending buffer on backpressure and falling back to `read`/`write` if the kernel rejects `splice`), or via the shared scratch buffer directly on macOS.
- `max_bytes` caps each splice/write chunk to the remaining budget so cumulative bytes never exceed the limit.
- Half-close propagates cleanly (`Shutdown::Write` on EOF); sockets with no wanted read/write interest are removed from the poller so half-closed sockets never spin on `EPOLLHUP`/`EV_EOF`.
- `Bridge::pair(a, b)` / `Bridge::join(a, b)` wire any two already-open `Stream`s without a listener, returning `Ok(number)` on handoff or `Err(JoinError<A, B>)` (carrying `JoinErrorKind::Full` or `Closed` plus both untouched streams via `into_streams()`).

### Linux `AF_VSOCK` (`vsock`)

- Gated to `#[cfg(target_os = "linux")]`.
- Pure-`libc` `Addr { cid, port }` (with `CID_ANY`, `CID_HYPERVISOR`, `CID_LOCAL`, `CID_HOST`, `PORT_ANY`, `Display` as `vsock://<cid>:<port>`, and `FromStr`), `VsockListener`, and `VsockStream` implementing `Stream`, `AsFd`, `From<OwnedFd>`, `Into<OwnedFd>`, and `VsockStream::try_clone`.
- Joins seamlessly with `TcpStream`, `UnixStream`, or another `VsockStream` using the exact same `epoll` + `splice(2)` engine.

### UDP (`udp`)

- Sessions are keyed by `(sender, local_ip)` with `IP_PKTINFO` / `IPV6_RECVPKTINFO`.
- Incoming datagrams on the served socket are pulled in pre-allocated batches of up to 16 (`recvmmsg(2)` on Linux, non-blocking `recvmsg(2)` loop on macOS), and replies from destination sockets are received and sent back in batches (`recvmmsg(2)`/`sendmmsg(2)` on Linux, `recv(2)`/`sendmsg(2)` on macOS) with per-message `IP_PKTINFO`/`IPV6_RECVPKTINFO` (`crates/wire/src/datagram.rs`).
- `udp::Connection` exposes `number()`, `from()`, `to()`, `first()`, `idle(Duration)`, `max_duration(Duration)`, `max_bytes(u64)`, `on_end(...)`, and `join(UdpSocket)`.
- Up to 64 pre-join datagrams are buffered and flushed on the event-loop thread in exact arrival order before live datagrams enter `State::Open`.
- Asynchronous ICMP errors (`ConnectionRefused`, `HostUnreachable`, `NetworkUnreachable`, `EMSGSIZE`) are ignored on receive and retried once on send.
- If a datagram would exceed `max_bytes`, it is dropped and the session ends immediately; once `sent + received == max_bytes`, the session ends immediately.

## The library

- `tcp::{serve, bind_reuseport, connect_from, Connection}`
- `unix::{serve, Connection}`
- `vsock::{serve, Addr, ParseAddrError, VsockListener, VsockStream, Connection, CID_ANY, CID_HYPERVISOR, CID_LOCAL, CID_HOST, PORT_ANY}` (Linux only; `#[cfg(target_os = "linux")]`)
- `udp::{serve, bind_reuseport, connect_from, Connection}`
- Root exports: `Config`, `Event`, `Serving`, `Handle`, `Stats`, `Ended`, `EndReason`, `Keepalive`, `Bridge`, `Pair`, `JoinError`, `JoinErrorKind`, `Connection`, `Stream`.
- Default build (`default = []`) is library-only, depending on `libc` and `rustix` alone, with `#![warn(missing_docs)]` and a compile-time target guard permitting Linux and macOS. Optional feature `command` builds the `wire` binary using `x-tangent-lab-clic` (zero-`serde`) with a built-in zero-dependency duration parser.

## The command

Optional root command (`--features command`) driven by `x-tangent-lab-clic` (`#[derive(Clic)]`, `overrides = "both"`). See [`reference/cli-and-control.md`](reference/cli-and-control.md) for the complete flag table, `[forwards.<name>]` schema, text/NDJSON output formats, `SIGHUP` reload matrix, `--control` wire protocol, signals, and exit codes.

Key behavioral guarantees:

- All forwards are validated before binding any socket; binding failure cleans up any earlier Unix sockets created during startup.
- Stdout output runs asynchronously on a dedicated writer thread with a 4,096-line bounded queue so a stalled reader never freezes forwarding or shutdown, reporting dropped counts once space opens.
- `SIGINT`/`SIGTERM` gracefully drains all active forwards (including in-flight background drains) up to `-d`/`--drain` while still watching signals (`signalfd` on Linux, async-signal-safe `sigaction` self-pipe on macOS) so a second `SIGINT`/`SIGTERM` escalates immediately via `Handle::stop()` while still completing `on_end` callbacks and `(st_dev, st_ino)`-verified Unix socket cleanup.
- `SIGHUP` reloads startup `-c`/`--config` (or `WIRE_CONFIG`) files atomically (upfront validation and non-conflicting binds before mutating live state; in-place route hot-swaps via `RwLock<Route>`, Unix `chmod`, and same-endpoint renames; control-added forwards preserved).
- `--control <path>` binds an owner-only (`0o600`) non-blocking multiplexed Unix socket (up to 64 clients, 8 KiB line limit, 256 KiB output buffer cap) on the main `poll(2)` loop for `add`, `drop`, `list`, and `stats`.

## Files

- `crates/wire/src/lib.rs`: crate root (`#![doc = include_str!("../README.md")]`, `#![warn(missing_docs)]`, Linux/macOS target guard), `Config`, `Event`, `Serving`, `Handle`, `Stats`, `Ended`, `EndReason`, `Counters`, `Wake`, `Inbox`, `EVENT_BATCH`, `OnEnd`, public re-exports.
- `crates/wire/src/idle.rs`: shared lazy-repush min-heap (`Deadlines`) tracking per-connection `(idle, max_duration)` expirations and poller timeouts.
- `crates/wire/src/workers.rs`: auto-scaling, idle-expiring cached thread pool for callers' synchronous decision functions with panic recovery and `Event` reporting.
- `crates/wire/src/copy.rs`: shared-pipe `splice(2)` transfer engine on Linux with backpressure spill buffers and `read`/`write` fallback, scratch-buffer transfer on macOS, and exact `max_bytes` capping.
- `crates/wire/src/poller.rs`: thin non-blocking readiness poller over Linux `epoll(7)` and macOS `kqueue(2)`.
- `crates/wire/src/socket.rs`: Unix socket helpers (`Keepalive`, `SO_REUSEPORT` bind, outbound `source` bind + timed non-blocking connect, `open_socket`, `pipe_cloexec_nonblock`, `set_cloexec`, shared `sockaddr` conversions).
- `crates/wire/src/bridge.rs`: shared event-loop `PairPool` and public standalone `Bridge` / `Pair` / `JoinError` / `JoinErrorKind`.
- `crates/wire/src/stream.rs`: single-event-loop stream server shared by TCP, Unix, and Linux vsock, delegating joined pairs to `PairPool`.
- `crates/wire/src/tcp.rs`: TCP facade (`Connection`, `bind_reuseport`, `connect_from`, `serve`).
- `crates/wire/src/unix.rs`: Unix stream socket facade (`Connection`, `serve`).
- `crates/wire/src/vsock.rs`: pure-`libc` Linux `AF_VSOCK` `Addr`, `VsockListener`, `VsockStream` (`OwnedFd` interop, `try_clone`), `Connection`, and `serve`.
- `crates/wire/src/datagram.rs`: pre-allocated ingress batch receiver and reply slab with `IP_PKTINFO`/`IPV6_RECVPKTINFO` (`recvmmsg`/`sendmmsg` on Linux; `recvmsg`/`recv`/`sendmsg` on macOS).
- `crates/wire/src/udp.rs`: single-event-loop UDP server with batched datagram I/O, per-connection limits, `stats`, `close`, `drain`, `bind_reuseport`, and `connect_from`.
- `crates/wire/src/main.rs`: `wire` CLI via `x-tangent-lab-clic`, built-in duration parser (`Span`), `SignalWatcher` (`signalfd` on Linux, `sigaction` self-pipe on macOS), `SIGHUP` reload, hot-swappable routes, and `--control` lifecycle.
- `crates/wire/src/output.rs`: CLI-only bounded non-blocking stdout event writer thread with drop counting and bounded shutdown flush.
- `crates/wire/src/control.rs`: CLI-only non-blocking multiplexed owner-only (`0o600`) Unix control socket server and line protocol for `add`, `drop`, `list`, and `stats`.
- `crates/wire/tests/`: `tcp.rs`, `unix.rs`, `udp.rs`, `vsock.rs` (enforcing `vsock_loopback` when `REQUIRE_VSOCK` is set), `bridge.rs`, `command.rs`, `stress.rs`, `bench.rs`, `support/mod.rs`, `trial/mod.rs`.
- `docs/`: `README.md`, `guide.md`, `spec.md`, `reference/cli-and-control.md`, `adr/0001..0004`, `architecture.svg`.
- `llms.txt`, `llms-full.txt`, `scripts/build_llms_full.py`: agent-readable documentation index and CI-verified concatenated bundle.
- `ci.cimple`, `.github/workflows/{ci,release}.yml`, `.github/actions/install-cimple/action.yml`, `deny.toml`: pinned public `cimple`-driven GitHub-hosted CI (Linux + macOS) and keyless crates.io OIDC + SLSA-attested binary release pipeline.

## Decisions

Detailed architecture decision records live under [`docs/adr/`](adr/). Milestone history:

- **Public `0.1.0` release, macOS support, and hosted CI (2026-12-28):** Migrated to a virtual workspace under `crates/wire/` (`x-tangent-lab-wire` `0.1.0`), dual `MIT OR Apache-2.0` licensing, `x-tangent-lab-clic 0.1.2`, a built-in zero-dependency duration parser, `#![warn(missing_docs)]`, full macOS support (`kqueue`, self-pipe wakeups/signals, scratch-buffer transfers, `recvmsg`/`sendmsg` `IP_PKTINFO`, `#[cfg(target_os = "linux")] pub mod vsock`), GitHub-hosted Linux + macOS CI with `cargo-deny` and `REQUIRE_VSOCK`, keyless crates.io OIDC publishing, SLSA-attested Linux (`x86_64-unknown-linux-musl`) and macOS (`aarch64-apple-darwin`) CLI binaries, and public docs + `llms.txt`.
- **Single event loop + `splice(2)` data plane and `PairPool` / `Bridge`:** See [ADR 0001](adr/0001-single-event-loop-and-splice-data-plane.md) and [ADR 0002](adr/0002-transport-agnostic-control-plane-and-handles.md).
- **UDP `IP_PKTINFO` sessions and batched datagram I/O:** See [ADR 0003](adr/0003-udp-pktinfo-sessions-and-batched-io.md).
- **Opt-in `clic` command, bounded async stdout, `SIGHUP` reload, and `--control`:** See [ADR 0004](adr/0004-opt-in-clic-command-and-non-blocking-daemon.md).

## Not built

Nothing is planned.

## Open

Nothing is open.
