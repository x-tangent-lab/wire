# ADR 0004: Opt-In `clic` Command and Non-Blocking Daemon

Scope: Explains why the `wire` CLI is gated behind an opt-in Cargo feature (`command`), how it stays strictly layered over the library API, and how stdout, `SIGHUP` reloads, drains, and `--control` remain non-blocking.

## Status

Accepted

## Context

Library embedders want a minimal transport crate with near-zero dependencies, while operators and scripts want a standalone `wire` forwarder binary supporting config files, environment overrides, live reload, dynamic forwards, structured JSON events, and clean signal handling.

## Decision

1. **Minimal library-only default (`default = []`):** By default, `x-tangent-lab-wire` compiles only the library, depending solely on `libc` and `rustix`. Enabling `--features command` pulls in `x-tangent-lab-clic` (zero-`serde`) and builds the `wire` binary, using a small built-in duration parser (`Span`) with zero extra crates.
2. **Strict layering:** The CLI builds exclusively on `wire`'s public library API (`tcp`, `unix`, `vsock`, `udp`, `Config`, `Serving`, `Handle`, `Keepalive`). Daemon lifecycle concerns (`SIGHUP` reload, `--control` socket, Unix socket cleanup by `(st_dev, st_ino)`, stdout formatting) live solely in `main.rs`, `control.rs`, and `output.rs`.
3. **Bounded async stdout writer:** Lifecycle lines (`text` or NDJSON) are queued to a dedicated writer thread with a 4,096-line bounded channel. A stalled stdout reader drops excess lines, counts them, and emits a `dropped` event once space reopens, ensuring logging backpressure can never freeze forwarding or shutdown.
4. **Non-blocking main daemon loop:** The CLI main thread multiplexes signal notifications (`signalfd` on Linux, async-signal-safe `sigaction` self-pipe on macOS), the `--control` Unix socket (`0o600`, up to 64 clients, 8 KiB line limit, 256 KiB per-client output buffer), and background-drain completion wakes on one `poll(2)` loop. Drains run off the main loop so concurrent control clients and second-signal escalation (`Handle::stop()`) stay responsive.
5. **Atomic upfront-validated `SIGHUP` reload:** Config files are re-parsed and validated completely before mutating live forwards; new forwards and non-conflicting moves bind upfront, unchanged forwards stay untouched, target/limit changes hot-swap via `RwLock<Route>`, and control-added forwards survive reload intact.

## Alternatives Considered

- **Enabling `command` by default:** rejected because library consumers should not pay for CLI parsing dependencies or binary compilation when embedding `wire`.
- **Synchronous stdout writes or blocking `drop drain=...` on the control loop:** rejected because a slow log consumer or long-draining forward would stall `SIGTERM` handling and every other control client.

## Consequences

- Downstream Rust crates depend on `wire` with only `libc` and `rustix` in their lockfile.
- Operators install the standalone CLI with `cargo install x-tangent-lab-wire --features command` or download prebuilt static Linux and macOS binaries from GitHub Releases.

## Reversal Threshold

Revisit only if the CLI grows into an independent multi-binary suite warranting a separate workspace crate; as long as `main.rs`/`control.rs`/`output.rs` remain compact and single-purpose, an optional feature in `crates/wire` keeps packaging and versioning unified.
