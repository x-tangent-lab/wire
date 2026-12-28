# ADR 0002: Transport-Agnostic Control Plane and Handles

Scope: Explains why `wire` separates synchronous caller decision callbacks from the event loop, stays protocol-agnostic, shares `PairPool` across listeners and `Bridge`, and exposes clonable `Handle`s.

## Status

Accepted

## Context

Callers embedding a socket forwarder frequently perform blocking work before choosing a destination: reading a handshake or routing prefix, querying DNS or a policy store, dialing an upstream with a timeout, or rejecting unauthorized clients. Running that logic on the event loop would stall every live connection; forcing callers to write async state machines would couple `wire` to a specific async runtime.

## Decision

1. **Decouple synchronous decisions onto an auto-scaling cached worker pool:** Each accepted connection (or new UDP session) runs the caller's synchronous closure on `Workers` (`crates/wire/src/workers.rs`). Idle threads are reused under steady load, scale up on demand to prevent head-of-line blocking, catch panics (emitting `Event::DecisionPanicked` and freeing the connection slot), and retire after 5 seconds idle.
2. **Stay strictly protocol-agnostic:** `wire` never parses HTTP, TLS, SOCKS, or application framing. Instead, streams expose blocking `client()` plus symmetric `prepend(bytes)` / `prepend_to_client(bytes)`, and UDP exposes `from()`, `to()`, and `first()`, so callers can sniff or negotiate before handing off cleanly to the non-blocking loop.
3. **Share one transfer pool (`PairPool`) across all stream servers and standalone `Bridge`:** `tcp`, `unix`, Linux `vsock`, and listener-less `Bridge` all delegate joined pairs to `PairPool`, ensuring `idle`, `max_duration`, `max_bytes`, `Keepalive`, half-close, and atomic `Stats` have one implementation.
4. **Separate ownership (`Serving`/`Bridge`) from control (`Handle`):** `Serving` and `Bridge` own lifecycle (`drain(timeout)` and `Drop` immediate stop), while `handle()` returns a clonable, thread-safe `Handle` (`stats()`, `close(number)`, `stop()`) so signal handlers and control planes can inspect counters, evict one connection, or escalate an active drain without fighting borrow ownership.

## Alternatives Considered

- **Run decision callbacks inline on the event loop:** rejected because a single DNS lookup or slow client handshake would freeze every active connection on that loop.
- **Spawn a fresh OS thread per connection without caching:** rejected due to thread creation overhead under high connection churn.
- **Built-in protocol sniffers (SNI/HTTP/PROXY protocol):** rejected because protocol parsing expands attack surface and scope outside L4 transport; `prepend` lets callers layer any protocol cleanly above `wire`.

## Consequences

- Callers write ordinary blocking Rust in their routing callback while enjoying non-blocking event-loop forwarding and O(1) threads after `join()`.
- `Serving::close(id)` and `Drop` cleanly abort pre-join blocking reads (via `PreJoin` socket tracking) as well as joined pairs, eliminating shutdown hangs even when a peer sends nothing.

## Reversal Threshold

Revisit only if callers require zero-thread event-loop-inline routing for ultra-high accept rates where worker wakeups become the dominant bottleneck (which could be offered as an additive non-blocking hook without breaking the default callback API).
