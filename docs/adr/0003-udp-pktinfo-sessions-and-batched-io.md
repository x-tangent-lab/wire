# ADR 0003: UDP `IP_PKTINFO` Sessions and Batched I/O

Scope: Explains how `wire::udp` models virtual connections over datagrams, preserves reply source addresses on wildcard/multi-homed sockets, batches datagram syscalls, and handles ICMP errors.

## Status

Accepted

## Context

UDP has no kernel connection object or half-close, and a single `UdpSocket` bound to `0.0.0.0` or `::` can receive traffic addressed to multiple local IPs. Sending replies without specifying the original destination IP causes the OS to pick the primary interface IP, breaking clients that validate the responding address. In addition, per-datagram syscalls cap throughput on high-packet-rate UDP workloads.

## Decision

1. **Key sessions by `(sender, local_ip)` using `IP_PKTINFO` / `IPV6_RECVPKTINFO`:** `wire::udp` enables packet-info ancillary data on the served socket at startup, captures the destination IP of each incoming datagram (`ipi_addr` / `ipi6_addr`), exposes it to the caller via `udp::Connection::to()`, and stamps replies back out with the same local IP (`ipi_spec_dst` / `ipi6_addr`).
2. **Batched datagram I/O on Linux with non-blocking parity on macOS:**
   - On Linux, `datagram.rs` pre-allocates fixed slabs of 16 datagram buffers (`65,536` bytes each) per loop, pulling ingress packets via `recvmmsg(2)` and pulling/returning upstream replies via `recvmmsg(2)` + `sendmmsg(2)` with per-message `IP_PKTINFO`/`IPV6_PKTINFO` control buffers.
   - On macOS, `datagram.rs` fills the same 16-slot slabs with non-blocking `recvmsg(2)` / `recv(2)` / `sendmsg(2)` loops using Darwin `IP_PKTINFO` / `IPV6_PKTINFO` cmsg structures.
3. **Preserve arrival order during async decision handoff:** Up to 64 datagrams arriving from a new `(sender, local_ip)` while the caller's decision callback is running are queued and flushed on the event-loop thread in exact arrival order before live datagrams enter the open session.
4. **Ignore transient ICMP errors and enforce strict `max_bytes`:** Asynchronous ICMP errors (`ECONNREFUSED`, `EHOSTUNREACH`, `ENETUNREACH`, `EMSGSIZE`) never tear down a UDP session (ignored on receive, retried once after clearing the socket error queue on send). Any datagram that would push `sent + received` past `max_bytes` is dropped and ends the session immediately.

## Alternatives Considered

- **Keying sessions by sender `SocketAddr` alone:** rejected because multi-homed or wildcard-bound UDP servers would send replies from the wrong source IP.
- **Per-datagram `recv_from` / `send_to` with heap allocations:** rejected because `std::net::UdpSocket` does not expose `IP_PKTINFO`, and per-packet allocation degrades high-PPS forwarding.

## Consequences

- Wildcard (`0.0.0.0` / `::`) UDP servers reply from the exact local IP each sender addressed on both Linux and macOS.
- UDP forwarding uses bounded, pre-allocated slabs per event loop with zero per-packet heap allocations on the steady-state reply path.

## Reversal Threshold

Revisit batch size (`16`) or pre-join queue cap (`64`) if real-world high-PPS workloads or bursty handshakes demonstrate measurable packet loss attributable to those bounds.
