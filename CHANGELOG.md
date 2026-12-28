# Changelog

Notable changes to `wire` across its L4 transport library, platform backends, and optional CLI daemon.

This project follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning 2.0.0](https://semver.org/).

## [Unreleased]

## [0.1.0] - 2026-12-28

Initial public pre-release.

### Added
- **Unified L4 transport & stream-bridging library (`x-tangent-lab-wire`):** Single-event-loop serving for TCP (`wire::tcp`), Unix domain streams (`wire::unix`), Linux `AF_VSOCK` (`wire::vsock`, pure-`libc` `Addr`/`VsockListener`/`VsockStream` with `OwnedFd` interop and `try_clone`), and UDP (`wire::udp`), plus standalone listener-less `Bridge` / `Pair` (`JoinError`, `JoinErrorKind`). Any stream kind joins seamlessly with any other.
- **Linux and macOS backends:** Linux uses `epoll(7)`, `eventfd(2)`, shared-pipe `splice(2)` zero-copy transfers (with automatic `read`/`write` fallback), and batched `recvmmsg(2)`/`sendmmsg(2)` UDP I/O. macOS uses `kqueue(2)`, non-blocking `CLOEXEC` self-pipe wakeups/signals, shared scratch-buffer transfers, and `recvmsg(2)`/`sendmsg(2)` `IP_PKTINFO`/`IPV6_RECVPKTINFO` UDP I/O.
- **Control plane, per-connection limits, and lifecycle handles:** Auto-scaling cached decision workers with panic isolation (`Config::on_event`), symmetric `prepend` / `prepend_to_client`, per-connection `idle`, `max_duration`, `max_bytes`, and TCP `Keepalive`, structured `Ended` summaries via `on_end`, live atomic `Stats`, `Serving::close` / `Bridge::close`, graceful `drain(timeout)`, immediate stop on `Drop`, clonable `Handle` with drain escalation, `SO_REUSEPORT` helpers (`tcp::bind_reuseport`, `udp::bind_reuseport`), and outbound source IP binding (`tcp::connect_from`, `udp::connect_from`).
- **Minimal default build & opt-in `wire` CLI (`--features command`):** Default library depends solely on `libc` and `rustix`. Enabling `command` builds the `wire` daemon powered by `x-tangent-lab-clic` (`0.1.2`) and a built-in zero-dependency duration parser, supporting TOML/JSON config layering, `WIRE_*` environment variables, CLI shortcuts (`-l`/`-t`/`-p`/`-w`/`-d`/`f.*`), bounded non-blocking `text`/NDJSON stdout output, atomic upfront-validated `SIGHUP` reload, owner-only (`0o600`) multiplexed `--control` Unix socket (`add`/`drop`/`list`/`stats`), and double-signal drain escalation.
- **Documentation & release hygiene:** `#![warn(missing_docs)]` rustdoc coverage, dual `MIT OR Apache-2.0` licensing, specification, user guide, CLI/control reference, ADRs (`docs/`), architecture diagram, agent-readable bundles (`llms.txt`, `llms-full.txt`), `deny.toml` policy, GitHub-hosted Linux + macOS CI via pinned `cimple`, and keyless crates.io OIDC + SLSA-attested Linux (`x86_64-unknown-linux-musl`) and macOS (`aarch64-apple-darwin`) CLI binaries.
