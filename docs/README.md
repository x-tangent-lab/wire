# wire Documentation

Index of the guide, normative specification, CLI and control-socket reference, and architecture decision records for `wire`.

## Reading Path

- **Start here:** [`README.md`](../README.md) — overview, installation, architecture diagram, quick start, platform support, Cargo features, and CLI summary.
- **User guide & cookbook:** [`guide.md`](guide.md) — decision guide and end-to-end recipes for TCP, Unix, Linux `AF_VSOCK`, UDP, `Bridge`, `Handle` / `drain`, and the `wire` CLI.
- **Normative specification:** [`spec.md`](spec.md) — complete contract for the Rust library, event loop, transfer semantics, optional `wire` command, and repository layout.

## Reference Manuals

| Document | Scope |
|---|---|
| [`reference/cli-and-control.md`](reference/cli-and-control.md) | Complete `wire` CLI flags, shortcuts, `[forwards.<name>]` schema, text/NDJSON output events, `SIGHUP` reload matrix, `--control` Unix socket protocol, signals, and exit codes. |

## Architecture Decision Records

| ADR | Decision |
|---|---|
| [`adr/0001-single-event-loop-and-splice-data-plane.md`](adr/0001-single-event-loop-and-splice-data-plane.md) | Run one non-blocking `epoll`/`kqueue` event loop per served socket, with Linux `splice(2)` shared-pipe zero-copy and macOS scratch-buffer parity plus a lazy-repush deadline heap. |
| [`adr/0002-transport-agnostic-control-plane-and-handles.md`](adr/0002-transport-agnostic-control-plane-and-handles.md) | Keep caller decision logic synchronous on cached workers, keep `wire` protocol-agnostic via `prepend`/`first`, share `PairPool` with standalone `Bridge`, and expose clonable `Handle`s. |
| [`adr/0003-udp-pktinfo-sessions-and-batched-io.md`](adr/0003-udp-pktinfo-sessions-and-batched-io.md) | Key UDP sessions by `(sender, local_ip)` via `IP_PKTINFO`/`IPV6_RECVPKTINFO`, batch up to 16 datagrams per syscall on Linux (`recvmmsg`/`sendmmsg`), and buffer 64 pre-join datagrams. |
| [`adr/0004-opt-in-clic-command-and-non-blocking-daemon.md`](adr/0004-opt-in-clic-command-and-non-blocking-daemon.md) | Keep the default crate library-only (`libc` + `rustix`), put the `clic`-powered CLI behind `--features command`, decouple stdout onto a bounded writer thread, and multiplex `--control` and signals non-blockingly. |

## Code, Agent Bundles & Policies

- **Rust crate:** [`crates/wire/src/lib.rs`](../crates/wire/src/lib.rs), [`crates/wire/src/main.rs`](../crates/wire/src/main.rs)
- **Repository CI description:** [`ci.cimple`](../ci.cimple)
- **Agent bundles:** [`llms.txt`](../llms.txt), [`llms-full.txt`](../llms-full.txt)
- **Policies:** [`CHANGELOG.md`](../CHANGELOG.md), [`CONTRIBUTING.md`](../CONTRIBUTING.md), [`GOVERNANCE.md`](../GOVERNANCE.md), [`SECURITY.md`](../SECURITY.md)
