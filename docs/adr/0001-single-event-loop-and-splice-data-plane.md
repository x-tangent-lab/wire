# ADR 0001: Single Event Loop and Splice Data Plane

Scope: Explains why each `wire` server runs a single non-blocking `epoll`/`kqueue` event loop with a shared-pipe `splice(2)` pump on Linux, scratch-buffer parity on macOS, and a lazy-repush deadline heap.

## Status

Accepted

## Context

Naive socket forwarders spawn one or two blocking threads per connection with per-connection copy buffers. Under thousands of idle or bursty connections, thread stacks, context switches, and per-connection buffers dominate RSS and tail latency, while half-close, idle timeout, and `max_bytes` accounting split across two cooperating threads.

## Decision

1. **One non-blocking event loop per served socket:** Every `Serving` and `Bridge` owns a single thread multiplexing its listener (when present), wake descriptor (`eventfd` on Linux, non-blocking `CLOEXEC` self-pipe on macOS), and all joined sockets through `crate::poller::Poller` (`epoll(7)` on Linux, `kqueue(2)` on macOS).
2. **Linux `splice(2)` with one shared pipe per loop and macOS scratch-buffer parity:**
   - On Linux, `Pump` allocates one reusable non-blocking pipe (`64 KiB`) and one `64 KiB` scratch buffer per event loop. Normal forwarding splices kernel buffers with zero userspace copies, spilling unwritten remainders into a per-direction `Vec<u8>` only on `WouldBlock` backpressure, and falling back seamlessly to `read`/`write` if the kernel rejects `splice` (`EINVAL`/`EOPNOTSUPP`).
   - On macOS, `Pump` runs the identical non-blocking state machine through the shared `64 KiB` scratch buffer, preserving exact half-close, backpressure, and `max_bytes` semantics.
3. **Unregister dormant ends:** Any socket end with neither `READ` nor `WRITE` interest (for example, a half-closed input or a backpressured reader waiting on its peer) is removed from the poller so half-closed descriptors never spin on `EPOLLHUP`/`EV_EOF`.
4. **O(1) activity tracking via a lazy-repush min-heap (`Deadlines`):** Moving bytes only updates `entry.last = Instant::now()`. Deadlines are rescheduled lazily only when the heap entry wakes, and stale entries are compacted once the heap exceeds `max(live * 2, 256)`.

## Alternatives Considered

- **Two threads per connection (`std::io::copy`):** rejected due to O(N) threads, stacks, and buffers, plus racy shutdown and `max_bytes` enforcement across two threads.
- **Full async runtime dependency (`tokio` / `mio`):** rejected because `wire`'s L4 state machine is self-contained and compiling directly over `libc` and `rustix` keeps the default dependency tree to two crates with predictable latency and zero async runtime lock-in for callers.
- **`io_uring`:** rejected for now due to kernel/seccomp availability across containers and minimal benefit over `epoll` + `splice(2)` for generic socket-to-socket proxying.

## Consequences

- Memory and thread usage scale as O(1) threads and one `64 KiB` pump buffer per served socket, with per-connection state limited to metadata plus backpressure spill buffers only when a peer stalls.
- Multi-core scaling is explicit and lock-free via `SO_REUSEPORT` (`tcp::bind_reuseport`, `udp::bind_reuseport`, CLI `-w N`), giving each core its own independent event loop.

## Reversal Threshold

Revisit only if profiling real workloads shows `epoll`/`kqueue` syscall overhead dominating over kernel TCP/socket work on high-connection-churn workloads where `SO_REUSEPORT` sharding is insufficient.
