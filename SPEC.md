# wire

Serve a socket, and join each connection that comes to it to another one, for TCP, Unix sockets, Linux `AF_VSOCK`, and UDP — or bridge any two already-open streams directly.

This describes the crate on 10 December 2026.

## Scope

- It carries a stream (over TCP, Unix domain sockets, or Linux `AF_VSOCK`) and the datagrams of UDP, plus standalone bridging of already-open stream pairs via `Bridge`.
- It has the same notions for all of them: a connection, a synchronous decision function of the caller, a concurrency limit, per-connection transport controls (`idle`, `max_duration`, `max_bytes`, `keepalive`), live atomic counters (`Stats`), graceful draining (`drain`), and immediate stop on `Drop`.
- It serves a socket that it is given, in whatever network that socket lives, on a single event loop of its own (`epoll` on Linux, `kqueue` on macOS).
- It is a library, and an optional command (`--features command`) that does the plain case from configuration files, environment variables, and CLI arguments via `clic` 2.0.
- It does not open the other connection or decide where it leads in the library. The caller's function does.
- It does not parse protocols, terminate TLS, or rewrite what a connection carries.
- It does not carry what is none of these, such as Unix datagram sockets.
- The library does not make or remove the file of a Unix socket. The caller listens there and gives the socket.
- It must not know anything of the programs that use it.

## Rules

### Serving a socket & `Bridge`

- The caller opens the socket and gives it with a `Config` (`max_connections`, optional `idle`, optional `on_event` hook): `TcpListener`, `UnixListener`, `vsock::VsockListener`, or `UdpSocket` (optionally bound with `SO_REUSEPORT` via `tcp::bind_reuseport` / `udp::bind_reuseport`), or creates a listener-less `Bridge::new(Config)`.
- Serving starts one event-loop thread (`epoll` on Linux, `kqueue` on macOS) owning the socket and all joined connections, and returns a `Serving` handle at once.
- Every watched socket is non-blocking; a wake descriptor (`eventfd` on Linux, non-blocking `CLOEXEC` self-pipe on macOS) interrupts the loop for queued handoffs, single-connection closes, graceful drain, and immediate stop.
- Each new connection runs the caller's synchronous decision function on an auto-scaling cached worker pool (`src/workers.rs`). Warm threads are reused under traffic, scaled up on demand without head-of-line blocking, catch panics (emitting `Event::DecisionPanicked` while recovering the slot and keeping the worker warm), and retire after 5 seconds idle.
- `Serving::handle()` and `Bridge::handle()` return a clonable, thread-safe `Handle` (`stats()`, `close(number)`, `stop()`) to observe counters, evict connections, or escalate an in-progress `drain` to an immediate stop from another thread.
- `Serving::stats()` and `Bridge::stats()` return live `#[non_exhaustive]` atomic snapshots (`active`, `accepted`, `joined`, `sent`, `received`).
- `Serving::close(number)` and `Bridge::close(number)` non-blockingly evict a single active connection (pre-join or joined), invoking `on_end` with `EndReason::Closed` if joined.
- `on_end` receives a `#[non_exhaustive]` `Ended` summary (`sent`, `received`, `duration`, `reason: EndReason`) and is panic-isolated so a callback panic cannot terminate the `epoll` loop.
- `Serving::drain(timeout)` and `Bridge::drain(timeout)` stop admitting new connections/pairs immediately (for streams, closing the listener at once; for UDP, refusing unknown senders while letting existing sessions finish), wait for active connections to finish up to `timeout` (or indefinitely when `None`), force-close stragglers with `EndReason::Stopped` once `timeout` elapses, wait for all workers and `on_end` callbacks, and return final `Stats`.
- Dropping `Serving` or `Bridge` stops immediately, shutting down every connection with `EndReason::Stopped`, unblocking pre-join reads, joining all workers, and running every `on_end` before `Drop` returns.

### Stream connections (`tcp`, `unix`, `vsock`, `Bridge`)

- Before joining, an accepted stream is blocking so the decision function can inspect addresses, read a protocol handshake/header, and reply.
- `prepend` attaches already-read bytes to send to the destination first before unread bytes follow; `prepend_to_client` (and `Pair::prepend_to_a`) attaches bytes to send non-blockingly back to the client first.
- Per-connection controls: `idle(Option<Duration>)` overrides the server's quiet time, `max_duration(Duration)` sets a hard lifetime ceiling even while traffic flows, `max_bytes(u64)` caps cumulative bytes across both directions, and `keepalive(Keepalive)` enables `SO_KEEPALIVE` / `TCP_KEEPIDLE` / `TCP_KEEPINTVL` / `TCP_KEEPCNT` on any TCP end of the pair.
- Joining clears pre-join read/write timeouts, sets `TCP_NODELAY` on TCP sockets, applies optional keepalive, switches both ends to non-blocking mode, and hands the pair to the shared `PairPool` (`src/bridge.rs`).
- Bytes transfer via Linux `splice(2)` through one reusable non-blocking pipe per `epoll` loop (zero userspace copies on the normal path, spilling unwritten remainders into a per-direction pending buffer on backpressure and falling back to `read`/`write` if the kernel rejects `splice`), or via the shared scratch buffer directly on macOS.
- `max_bytes` caps each splice/write chunk to the remaining budget so cumulative bytes never exceed the limit.
- Half-close propagates cleanly (`Shutdown::Write` on EOF); sockets with no wanted `IN`/`OUT` events are removed from `epoll` so half-closed sockets never spin on `EPOLLHUP`.
- `Bridge::pair(a, b)` / `Bridge::join(a, b)` wire any two already-open `Stream`s without a listener, returning `Ok(number)` on handoff or `Err(JoinError<A, B>)` (carrying `JoinErrorKind::Full` or `Closed` plus both untouched streams via `into_streams()`).

### Linux `AF_VSOCK` (`vsock`)

- Pure-`libc` `Addr { cid, port }` (with `CID_ANY`, `CID_HYPERVISOR`, `CID_LOCAL`, `CID_HOST`, `PORT_ANY`, `Display` as `vsock://<cid>:<port>`, and `FromStr`), `VsockListener`, and `VsockStream` implementing `Stream`, `AsFd`, `From<OwnedFd>`, `Into<OwnedFd>`, and `VsockStream::try_clone`.
- Joins seamlessly with `TcpStream`, `UnixStream`, or another `VsockStream` using the exact same `epoll` + `splice(2)` engine.

### UDP (`udp`)

- Sessions are keyed by `(sender, local_ip)` with `IP_PKTINFO` / `IPV6_RECVPKTINFO`.
- Incoming datagrams on the served socket are pulled in pre-allocated batches of up to 16 (`recvmmsg(2)` on Linux, non-blocking `recvmsg(2)` loop on macOS), and replies from destination sockets are received and sent back in batches (`recvmmsg(2)`/`sendmmsg(2)` on Linux, `recv(2)`/`sendmsg(2)` on macOS) with per-message `IP_PKTINFO`/`IPV6_RECVPKTINFO` (`crates/wire/src/datagram.rs`).
- `udp::Connection` exposes `number()`, `from()`, `to()`, `first()`, `idle(Duration)`, `max_duration(Duration)`, `max_bytes(u64)`, `on_end(...)`, and `join(UdpSocket)`.
- Up to 64 pre-join datagrams are buffered and flushed on the `epoll` thread in exact arrival order before live datagrams enter `State::Open`.
- Asynchronous ICMP errors (`ConnectionRefused`, `HostUnreachable`, `NetworkUnreachable`, `EMSGSIZE`) are ignored on receive and retried once on send.
- If a datagram would exceed `max_bytes`, it is dropped and the session ends immediately; once `sent + received == max_bytes`, the session ends immediately.

## The library

- `tcp::{serve, bind_reuseport, connect_from, Connection}`
- `unix::{serve, Connection}`
- `vsock::{serve, Addr, ParseAddrError, VsockListener, VsockStream, Connection, CID_ANY, CID_HYPERVISOR, CID_LOCAL, CID_HOST, PORT_ANY}` (Linux only; `#[cfg(target_os = "linux")]`)
- `udp::{serve, bind_reuseport, connect_from, Connection}`
- Root exports: `Config`, `Event`, `Serving`, `Handle`, `Stats`, `Ended`, `EndReason`, `Keepalive`, `Bridge`, `Pair`, `JoinError`, `JoinErrorKind`, `Connection`, `Stream`.
- Default build (`default = []`) is library-only, depending on `libc` and `rustix` alone. Optional feature `command` builds the `wire` binary using `x-tangent-lab-clic` (zero-`serde`) with a built-in zero-dependency duration parser.

## The command

Root command driven by `clic` 2.0 (`#[derive(Clic)]`, `overrides = "both"`).

**Global options & CLI shortcuts**

- `-q`, `--quiet`: suppress normal stdout output (`clic::Verbosity`).
- `--format text|json`: plain text lines (default) or NDJSON events (`clic::Format`), written asynchronously on a dedicated stdout thread with a 4,096-line bounded queue so a slow or stalled stdout reader never blocks forwarding or shutdown. When the queue is full, new lines are dropped and counted, emitting `dropped N lines` (or `{"event":"dropped","count":N}`) once space opens.
- `-d`, `--drain <duration>`: on `SIGINT`/`SIGTERM`, gracefully drain all forwards (including any in-flight background drains) concurrently for up to `<duration>` while still watching `signalfd` so a second `SIGINT`/`SIGTERM` escalates immediately via `Handle::stop()` while still completing `on_end` and Unix socket cleanup.
- `--control <path>`: bind an owner-only (`0o600`) Unix control socket for live `add`, `drop`, `list`, and `stats` commands (also allows starting with zero initial forwards).
- Single-forward shortcuts via `#[clic(remap(...))]` (`forwards.default.*`): `-l`/`--listen`, `-t`/`--to`, `-p`/`--protocol`, `-w`/`--workers`, `--max-connections`, `--connect-limit`, `--idle`, `--max-duration`, `--max-bytes`, `--keepalive`, `--source`, `--mode`.
- Named-forward prefix shortcut (`forwards.*` → `f.*`): `--f.<name>.<key>=<val>` / `f.<name>.<key>=<val>` (non-exclusive; `forwards.<name>.<key>` also works).
- Built-in `clic` flags: `-h`/`--help`, `-V`/`--version`, `-c`/`--config <file>` (`.toml` or `.json`, repeatable), `--unset <path>`, `--print-config [toml|json]`, `--print-default-config [toml|json]`, `--completions <bash|zsh|fish>`.

**Live reload (`SIGHUP`) & control socket**

- `SIGHUP` reloads `-c`/`--config` (or `WIRE_CONFIG`) files only. When no config file was given at startup, `SIGHUP` logs `SIGHUP ignored: no config file was given` to `stderr` and changes nothing.
- On config-file reload: unchanged forwards stay untouched; target/limit-only changes hot-swap in place via `RwLock<Route>`, Unix socket `mode` changes `chmod` in place, and renaming a forward on the same endpoint carries over its listener with zero downtime when binding settings match; new forwards and moves onto non-conflicting endpoints are bound and started upfront before stopping or mutating anything so invalid configs or upfront bind failures leave all running forwards untouched; removed config forwards and replaced listeners whose endpoints are not reused drain off the main loop; same-endpoint binding changes (such as `workers` or `max_connections`) stop the old listener before rebinding; control-added forwards are preserved; failed rebinds or `chmod`s report `reload failed` instead of printing `reloaded`.
- `--control <path>` runs non-blockingly on the main thread's `poll` loop alongside `signalfd` and a background-drain completion `eventfd` (up to 64 concurrent clients, 8 KiB line limit, 256 KiB per-client output buffer cap, `0o600` permissions, and inode-checked cleanup on exit), so persistent, stalled, or draining clients never delay signals or other clients. Supports `add <name> <key=value>...`, `drop <name> [drain=<duration>]`, `list`, and `stats [name]`.

**`[forwards.<name>]` keys**

| Key | Type | Default | Purpose |
| --- | --- | --- | --- |
| `listen` | text | required | IP:port (`0` picks free port), Unix path (`/` or `.`), or `vsock://<cid>:<port>` (`0`/`any` picks free port) |
| `to` | text | required | IPv4, bracketed IPv6, or host with port, Unix path, or concrete `vsock://<cid>:<port>` |
| `protocol` | `"tcp"` \| `"udp"` | `"tcp"` | Protocol for IP listeners |
| `max_connections` | `usize` | `1024` | Maximum concurrent connections (split evenly across `workers`) |
| `workers` | `usize >= 1` | `1` | Independent `SO_REUSEPORT` `epoll` loops (TCP/UDP listeners only) |
| `connect_limit` | duration | `"10s"` | TCP/vsock connect timeout (refused for UDP) |
| `idle` | duration | `"2m"` (UDP) / none (streams) | Quiet timeout |
| `max_duration` | duration | none | Hard per-connection lifetime limit |
| `max_bytes` | `u64` | none | Cumulative per-connection byte cap |
| `keepalive` | duration | none | TCP keepalive idle duration (`Keepalive::from_idle`; refused for UDP) |
| `source` | IP address | none | Outbound local bind IP (TCP/UDP destinations only) |
| `mode` | octal string | none | Permission bits (`0000`–`0777`, e.g. `"0660"`) for a Unix listening socket |

**Validation & exit codes**

- All forwards are validated before binding any socket; binding failure cleans up any earlier Unix sockets created during startup.
- Exit `0` on meta-actions and clean `SIGINT`/`SIGTERM` shutdown (removing Unix sockets created by this process, verified by device + inode).
- Exit `1` on config, validation, or bind errors; exit `2` on CLI usage errors.

## Files

- `crates/wire/src/lib.rs`: crate root (`#![doc = include_str!("../README.md")]`, `#![warn(missing_docs)]`), `Config`, `Event`, `Serving`, `Handle`, `Stats`, `Ended`, `EndReason`, `Counters`, `Wake`, `Inbox`, `EVENT_BATCH`, `OnEnd`, public re-exports.
- `crates/wire/src/idle.rs`: shared lazy-repush min-heap (`Deadlines`) tracking per-connection `(idle, max_duration)` expirations and `epoll` timeouts.
- `crates/wire/src/workers.rs`: auto-scaling, idle-expiring cached thread pool for callers' synchronous decision functions with panic recovery and `Event` reporting.
- `crates/wire/src/copy.rs`: shared-pipe `splice(2)` transfer engine with backpressure spill buffers, `read`/`write` fallback, and exact `max_bytes` capping.
- `crates/wire/src/poller.rs`: thin non-blocking readiness poller over Linux `epoll(7)` and macOS `kqueue(2)`.
- `crates/wire/src/socket.rs`: Unix socket helpers (`Keepalive`, `SO_REUSEPORT` bind, outbound `source` bind + timed non-blocking connect, `dup_cloexec`/pipe helpers, shared `sockaddr` conversions).
- `crates/wire/src/bridge.rs`: shared `epoll` + `splice(2)` `PairPool` and public standalone `Bridge` / `Pair` / `JoinError` / `JoinErrorKind`.
- `crates/wire/src/stream.rs`: single-`epoll` stream server shared by TCP, Unix, and vsock, delegating joined pairs to `PairPool`.
- `crates/wire/src/tcp.rs`: TCP facade (`Connection`, `bind_reuseport`, `connect_from`, `serve`).
- `crates/wire/src/unix.rs`: Unix stream socket facade (`Connection`, `serve`).
- `crates/wire/src/vsock.rs`: pure-`libc` Linux `AF_VSOCK` `Addr`, `VsockListener`, `VsockStream` (`OwnedFd` interop, `try_clone`), `Connection`, and `serve`.
- `crates/wire/src/datagram.rs`: pre-allocated `recvmmsg(2)` ingress batch receiver and zero-copy `recvmmsg(2)`/`sendmmsg(2)` reply slab with `IP_PKTINFO`/`IPV6_RECVPKTINFO`.
- `crates/wire/src/udp.rs`: single-`epoll` UDP server with `recvmmsg`/`sendmmsg` batching, per-connection limits, `stats`, `close`, `drain`, `bind_reuseport`, and `connect_from`.
- `crates/wire/src/main.rs`: `wire` CLI via `clic` (`Verbosity`, `Format`, `-d`/`--drain`, `--control`, `SIGHUP` config-file reload, hot-swappable routes, shortened CLI remaps `-l`/`-t`/`-p`/`-w`/`--f.*`, `workers`, `source`, `mode`, `keepalive`, `max_duration`, `max_bytes`, `vsock://`).
- `crates/wire/src/output.rs`: CLI-only bounded non-blocking stdout event writer thread with drop counting and bounded shutdown flush.
- `crates/wire/src/control.rs`: CLI-only non-blocking multiplexed owner-only (`0o600`) Unix control socket server and line protocol for `add`, `drop`, `list`, and `stats`.
- `crates/wire/tests/`: `tcp.rs`, `unix.rs`, `udp.rs`, `vsock.rs` (enforcing `vsock_loopback` when `REQUIRE_VSOCK` is set), `bridge.rs`, `command.rs`, `stress.rs`, `bench.rs`, `support/mod.rs`, `trial/mod.rs`.
- `ci.cimple`, `.github/workflows/ci.yml`, `.github/actions/install-cimple/action.yml`, `deny.toml`: pinned public `cimple`-driven GitHub-hosted CI pipeline covering formatting, `cargo-deny`, `clippy`, `rustdoc`, unit/doc/integration tests, `x86_64-unknown-linux-musl`, `cargo package`, release tests, heavy stress scenarios, and release benchmarks.

## Decisions

- **`cimple` CI and `linux-musl` compatibility.** On 10 December 2026 the owner approved adopting `cimple` (`ci.cimple` via pinned `v1.0.0`) as the main CI driver with release tests, heavy stress tests, and release benchmarks on every `main` run, and fixing `x86_64-unknown-linux-musl` `libc` ABI mismatches in `src/datagram.rs` and `src/socket.rs`.

- **Upgraded `clic` to `v2.0.0` and `v1.1.1`.** On 8 December 2026 the owner requested upgrading the optional `command` dependency from `clic` `v1.2.0` to `v2.0.0` and releasing `v1.1.1`.

- **Hardening, `Handle`, non-blocking stdout/drains, and `v1.1.0`.** On 7 December 2026 the owner approved adding a clonable, thread-safe `Handle` (`stats()`, `close(number)`, `stop()`) on `Serving` and `Bridge`, decoupling command stdout onto a bounded writer thread that logs drop counts, carrying over listeners across same-address reload renames and binding non-conflicting moves upfront, running command drains off the main loop with second-signal escalation, requiring `vsock_loopback` under `CI`, clarifying the command-vs-library rule in `AGENTS.md`, and releasing `v1.1.0`.

- **`1.0.0` SemVer API freeze, optional CLI feature, and `clic` 1.2 shortened flags.** On 7 December 2026 the owner approved freezing `wire` `1.0.0` with `Config` builders across all `serve`/`Bridge::new` entrypoints, `#[non_exhaustive]` on `Stats`/`Keepalive`/`Ended`/`EndReason`/`Event`/`JoinErrorKind`, `Ended` summaries in `on_end`, server-level `Config::on_event`, single-connection `Serving::close` / `Bridge::close`, symmetric `prepend_to_client` / `Pair::prepend_to_a`, typed `JoinError`, `OwnedFd`/`try_clone` on `vsock` types, making `command` opt-in (`default = []`) so library consumers pull only `libc` + `rustix`, and upgrading `clic` to `v1.2.0` with top-level `-l`/`-t`/`-p`/`-w`/`-d` and `f.*` CLI shortcuts.

- **Unix listener `mode`, UDP `sendmmsg(2)` reply batching, `clic` 1.1, and `v0.2.0`.** On 7 December 2026 the owner approved adding optional octal `mode` (`0000`–`0777`) on CLI Unix listeners (with in-place `SIGHUP` `chmod` and `--control` support), coalesced `recvmmsg(2)`/`sendmmsg(2)` batching on the UDP reply path, upgrading `clic` to `v1.1.0`, and releasing `v0.2.0`.

- **`SIGHUP` config reload + optional `--control` Unix socket.** On 6 December 2026 the owner approved adding both `SIGHUP` reload (explicitly reloading `-c` config files only, ignoring with a clear notice when no config file was given) and an optional `--control <path>` (`0o600`) Unix socket for dynamic `add`/`drop`/`list`/`stats` commands in dynamic environments.
- **Full L4 transport feature set (zero new dependencies).** On 6 December 2026 the owner approved adding graceful `drain`, live `Stats`, per-connection `idle`/`max_duration`/`max_bytes`/`keepalive`, standalone `Bridge`, Linux `AF_VSOCK` streams, `SO_REUSEPORT` multi-core workers, UDP `recvmmsg` batching, outbound `source` bind IP, and CLI `-q`/`--format json`/`--drain`.
- **Upgraded to `clic` 1.0 as a root command.** Replaces `serde`/`humantime-serde` with `#[derive(Clic)]` + `humantime`, keeping top-level `[forwards.<name>]`.
- **Single `epoll` loop + `splice(2)` data plane with decoupled handoff.** O(1) threads and buffers per served socket with synchronous caller decision functions on a cached worker pool.
- **Keep `wire` protocol-agnostic.** Protocol sniffing, HTTP/SOCKS parsing, TLS termination, and policy remain in callers (supported cleanly via `client()`, `prepend()`, and UDP `first()`/`to()`).

## Not built

Nothing is planned.

## Open

Nothing is open.
