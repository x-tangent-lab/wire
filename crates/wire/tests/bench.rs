//! Release-mode end-to-end throughput, latency, scaling, and resource benchmarks.
//!
//! Run with:
//! `cargo test --release --all-features --test bench -- --ignored --nocapture --test-threads=1`
//!
//! Optionally set `WIRE_BENCH_JSON=/path/to/metrics.ndjson` to append one
//! machine-readable JSON object per recorded benchmark metric.

use std::env;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use support::SocketDir;
use wire::{Bridge, Config, tcp, udp, unix, vsock};

mod support;

fn rss_kib(pid: &str) -> u64 {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            return rest
                .split_whitespace()
                .next()
                .and_then(|n| n.parse().ok())
                .unwrap_or(0);
        }
    }
    0
}

fn threads_of(pid: &str) -> usize {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("Threads:") {
            return rest.trim().parse().unwrap_or(0);
        }
    }
    0
}

fn open_fds() -> usize {
    fs::read_dir("/proc/self/fd").unwrap().count()
}

fn record_json(name: &str, fields: &[(&str, String)]) {
    let Ok(path) = env::var("WIRE_BENCH_JSON") else {
        return;
    };
    if path.is_empty() {
        return;
    }
    let mut line = format!(r#"{{"bench":"{name}""#);
    for (k, v) in fields {
        line.push_str(&format!(r#","{k}":{v}"#));
    }
    line.push_str("}\n");
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .unwrap_or_else(|e| panic!("failed to open WIRE_BENCH_JSON `{path}`: {e}"));
    file.write_all(line.as_bytes()).unwrap();
}

/// Returns `(p50_us, p95_us, p99_us, p999_us)` from nanosecond samples.
fn latency_percentiles_us(samples_ns: &mut [u64]) -> (f64, f64, f64, f64) {
    assert!(!samples_ns.is_empty());
    samples_ns.sort_unstable();
    let pick = |num: usize, den: usize| -> f64 {
        let idx = ((samples_ns.len() - 1) * num) / den;
        samples_ns[idx] as f64 / 1000.0
    };
    (pick(50, 100), pick(95, 100), pick(99, 100), pick(999, 1000))
}

struct SinkServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    accept: Option<thread::JoinHandle<()>>,
}

impl SinkServer {
    fn start() -> SinkServer {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let accept = thread::spawn(move || {
            let mut handlers = Vec::new();
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_nodelay(true);
                        handlers.push(thread::spawn(move || {
                            let mut buf = vec![0u8; 256 * 1024];
                            loop {
                                match stream.read(&mut buf) {
                                    Ok(0) | Err(_) => break,
                                    Ok(_) => {}
                                }
                            }
                            let _ = stream.write_all(b"OK");
                        }));
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(_) => break,
                }
            }
            for h in handlers {
                let _ = h.join();
            }
        });
        SinkServer {
            addr,
            stop,
            accept: Some(accept),
        }
    }
}

impl Drop for SinkServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(h) = self.accept.take() {
            let _ = h.join();
        }
    }
}

fn send_bulk(addr: SocketAddr, total_bytes: u64, chunk: &[u8]) -> Duration {
    let started = Instant::now();
    let mut client = TcpStream::connect(addr).unwrap();
    let _ = client.set_nodelay(true);
    let mut left = total_bytes;
    while left > 0 {
        let n = (left as usize).min(chunk.len());
        client.write_all(&chunk[..n]).unwrap();
        left -= n as u64;
    }
    client.shutdown(Shutdown::Write).unwrap();
    let mut ack = [0u8; 2];
    client.read_exact(&mut ack).unwrap();
    assert_eq!(&ack, b"OK");
    started.elapsed()
}

/// Measures single-stream and 4-worker `SO_REUSEPORT` bulk TCP throughput.
#[test]
#[ignore]
fn bench_tcp_bulk_throughput() {
    let sink_srv = SinkServer::start();
    let sink = sink_srv.addr;
    let chunk = vec![0x5Au8; 256 * 1024];

    // 1. Single-stream 1 GiB through 1 epoll + splice loop.
    let bytes_single: u64 = 1024 * 1024 * 1024;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let serving = tcp::serve(listener, Config::new().max_connections(64), move |conn| {
        if let Ok(dest) = TcpStream::connect(sink) {
            conn.join(dest);
        }
    })
    .unwrap();

    let elapsed = send_bulk(addr, bytes_single, &chunk);
    let gib_s = (bytes_single as f64 / (1024.0 * 1024.0 * 1024.0)) / elapsed.as_secs_f64();
    println!(
        "[bench] TCP 1-stream splice: 1.00 GiB in {:.3}s => {:.2} GiB/s ({:.1} Gbps)",
        elapsed.as_secs_f64(),
        gib_s,
        gib_s * 8.589_934_592
    );
    record_json(
        "tcp_bulk_1stream",
        &[
            ("gib_per_s", format!("{gib_s:.3}")),
            ("elapsed_s", format!("{:.4}", elapsed.as_secs_f64())),
        ],
    );
    let stats = serving.drain(Some(Duration::from_secs(5)));
    assert_eq!(stats.sent, bytes_single);
    assert!(
        gib_s >= 1.0,
        "TCP 1-stream splice regressed: {gib_s:.2} GiB/s"
    );

    // 2. 4 parallel streams x 512 MiB (2 GiB total) across 4 SO_REUSEPORT workers.
    let first = tcp::bind_reuseport(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
    let multi_addr = first.local_addr().unwrap();
    let mut servings = Vec::new();
    let mut listeners = vec![first];
    for _ in 1..4 {
        listeners.push(tcp::bind_reuseport(multi_addr).unwrap());
    }
    for l in listeners {
        servings.push(
            tcp::serve(l, Config::new().max_connections(64), move |conn| {
                if let Ok(dest) = TcpStream::connect(sink) {
                    conn.join(dest);
                }
            })
            .unwrap(),
        );
    }

    let per_stream: u64 = 512 * 1024 * 1024;
    let total_bytes = per_stream * 4;
    let started = Instant::now();
    thread::scope(|scope| {
        for _ in 0..4 {
            let chunk = &chunk;
            scope.spawn(move || {
                let _ = send_bulk(multi_addr, per_stream, chunk);
            });
        }
    });
    let elapsed = started.elapsed();
    let gib_s = (total_bytes as f64 / (1024.0 * 1024.0 * 1024.0)) / elapsed.as_secs_f64();
    println!(
        "[bench] TCP 4-worker SO_REUSEPORT splice: 2.00 GiB in {:.3}s => {:.2} GiB/s ({:.1} Gbps)",
        elapsed.as_secs_f64(),
        gib_s,
        gib_s * 8.589_934_592
    );
    record_json(
        "tcp_bulk_4worker",
        &[
            ("gib_per_s", format!("{gib_s:.3}")),
            ("elapsed_s", format!("{:.4}", elapsed.as_secs_f64())),
        ],
    );
    let sent: u64 = servings
        .into_iter()
        .map(|s| s.drain(Some(Duration::from_secs(5))).sent)
        .sum();
    assert_eq!(sent, total_bytes);
    assert!(
        gib_s >= 2.0,
        "TCP 4-worker splice regressed: {gib_s:.2} GiB/s"
    );
}

/// Measures TCP chunk-size sensitivity (1 KiB vs 64 KiB writes) and standalone
/// `Bridge` bulk throughput with and without symmetric `prepend`.
#[test]
#[ignore]
fn bench_chunk_sizes_and_bridge_throughput() {
    let sink_srv = SinkServer::start();
    let sink = sink_srv.addr;

    // 1. TCP chunk-size sweep: 1 KiB (128 MiB) vs 64 KiB (512 MiB).
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let serving = tcp::serve(listener, Config::new().max_connections(16), move |conn| {
        if let Ok(dest) = TcpStream::connect(sink) {
            conn.join(dest);
        }
    })
    .unwrap();

    for (label, chunk_size, total_bytes, min_gib_s) in [
        ("1k", 1024usize, 128 * 1024 * 1024u64, 0.25f64),
        ("64k", 64 * 1024usize, 512 * 1024 * 1024u64, 1.0f64),
    ] {
        let chunk = vec![0x4Au8; chunk_size];
        let elapsed = send_bulk(addr, total_bytes, &chunk);
        let gib_s = (total_bytes as f64 / (1024.0 * 1024.0 * 1024.0)) / elapsed.as_secs_f64();
        println!(
            "[bench] TCP chunk={label}: {} MiB in {:.3}s => {:.2} GiB/s",
            total_bytes / (1024 * 1024),
            elapsed.as_secs_f64(),
            gib_s
        );
        record_json(
            &format!("tcp_chunk_{label}"),
            &[
                ("chunk_bytes", chunk_size.to_string()),
                ("gib_per_s", format!("{gib_s:.3}")),
            ],
        );
        assert!(
            gib_s >= min_gib_s,
            "TCP chunk={label} throughput regressed: {gib_s:.2} GiB/s"
        );
    }
    assert_eq!(
        serving.drain(Some(Duration::from_secs(5))).sent,
        (128 + 512) * 1024 * 1024
    );

    // 2. Standalone `Bridge` bulk splice (plain vs 64 KiB symmetric prepend).
    let bridge = Bridge::new(Config::new().max_connections(16)).unwrap();
    let chunk = Arc::new(vec![0x66u8; 256 * 1024]);
    for (label, prefix_len) in [("plain", 0usize), ("prepend_64k", 64 * 1024usize)] {
        let accept_side = TcpListener::bind("127.0.0.1:0").unwrap();
        let entry_addr = accept_side.local_addr().unwrap();
        let bytes: u64 = 512 * 1024 * 1024;
        let chunk_bg = Arc::clone(&chunk);
        let client_t = thread::spawn(move || {
            let mut client = TcpStream::connect(entry_addr).unwrap();
            let _ = client.set_nodelay(true);
            let mut left = bytes;
            while left > 0 {
                let n = (left as usize).min(chunk_bg.len());
                client.write_all(&chunk_bg[..n]).unwrap();
                left -= n as u64;
            }
            client.shutdown(Shutdown::Write).unwrap();
            let mut reply = Vec::new();
            client.read_to_end(&mut reply).unwrap();
            assert_eq!(reply.len(), prefix_len + 2);
            assert_eq!(&reply[prefix_len..], b"OK");
        });
        let (inside, _) = accept_side.accept().unwrap();
        let upstream = TcpStream::connect(sink).unwrap();
        let started = Instant::now();
        let mut pair = bridge.pair(inside, upstream);
        if prefix_len > 0 {
            pair = pair
                .prepend(vec![b'P'; prefix_len])
                .prepend_to_a(vec![b'B'; prefix_len]);
        }
        pair.join().unwrap();
        client_t.join().unwrap();
        let elapsed = started.elapsed();
        let total = bytes + prefix_len as u64;
        let gib_s = (total as f64 / (1024.0 * 1024.0 * 1024.0)) / elapsed.as_secs_f64();
        println!(
            "[bench] Bridge {label} splice: {:.0} MiB in {:.3}s => {:.2} GiB/s",
            total as f64 / (1024.0 * 1024.0),
            elapsed.as_secs_f64(),
            gib_s
        );
        record_json(
            &format!("bridge_bulk_{label}"),
            &[("gib_per_s", format!("{gib_s:.3}"))],
        );
        assert!(
            gib_s >= 1.0,
            "Bridge {label} splice regressed: {gib_s:.2} GiB/s"
        );
    }
    let stats = bridge.drain(Some(Duration::from_secs(5)));
    assert_eq!(stats.active, 0);
}

/// Measures Unix -> TCP and vsock -> TCP streaming throughput.
#[test]
#[ignore]
fn bench_unix_and_vsock_throughput() {
    let sink_srv = SinkServer::start();
    let sink = sink_srv.addr;
    let chunk = vec![0x33u8; 256 * 1024];

    // Unix -> TCP (512 MiB)
    let dir = SocketDir::new("bench", "unix");
    let sock_path = dir.join("in.sock");
    let ulistener = UnixListener::bind(&sock_path).unwrap();
    let userving = unix::serve(ulistener, Config::new().max_connections(16), move |conn| {
        if let Ok(dest) = TcpStream::connect(sink) {
            conn.join(dest);
        }
    })
    .unwrap();
    let bytes: u64 = 512 * 1024 * 1024;
    let started = Instant::now();
    let mut client = UnixStream::connect(&sock_path).unwrap();
    let mut left = bytes;
    while left > 0 {
        let n = (left as usize).min(chunk.len());
        client.write_all(&chunk[..n]).unwrap();
        left -= n as u64;
    }
    client.shutdown(Shutdown::Write).unwrap();
    let mut ack = [0u8; 2];
    client.read_exact(&mut ack).unwrap();
    let elapsed = started.elapsed();
    let gib_s = (bytes as f64 / (1024.0 * 1024.0 * 1024.0)) / elapsed.as_secs_f64();
    println!(
        "[bench] Unix -> TCP splice: 512 MiB in {:.3}s => {:.2} GiB/s",
        elapsed.as_secs_f64(),
        gib_s
    );
    record_json(
        "unix_to_tcp_splice",
        &[("gib_per_s", format!("{gib_s:.3}"))],
    );
    assert_eq!(userving.drain(Some(Duration::from_secs(5))).sent, bytes);
    assert!(
        gib_s >= 0.5,
        "Unix -> TCP splice regressed: {gib_s:.2} GiB/s"
    );

    // vsock -> TCP (256 MiB, required when `WIRE_REQUIRE_VSOCK` is set, skipped if kernel lacks vsock_loopback)
    match vsock::VsockListener::bind(vsock::Addr::new(vsock::CID_LOCAL, vsock::PORT_ANY)) {
        Ok(vlistener) => {
            let vaddr = vlistener.local_addr().unwrap();
            let vserving =
                vsock::serve(vlistener, Config::new().max_connections(16), move |conn| {
                    if let Ok(dest) = TcpStream::connect(sink) {
                        conn.join(dest);
                    }
                })
                .unwrap();
            let vbytes: u64 = 256 * 1024 * 1024;
            let started = Instant::now();
            let mut client = vsock::VsockStream::connect(vaddr).unwrap();
            let mut left = vbytes;
            while left > 0 {
                let n = (left as usize).min(chunk.len());
                client.write_all(&chunk[..n]).unwrap();
                left -= n as u64;
            }
            client.shutdown(Shutdown::Write).unwrap();
            let mut ack = [0u8; 2];
            client.read_exact(&mut ack).unwrap();
            let elapsed = started.elapsed();
            let gib_s = (vbytes as f64 / (1024.0 * 1024.0 * 1024.0)) / elapsed.as_secs_f64();
            println!(
                "[bench] vsock -> TCP splice: 256 MiB in {:.3}s => {:.2} GiB/s",
                elapsed.as_secs_f64(),
                gib_s
            );
            record_json(
                "vsock_to_tcp_splice",
                &[("gib_per_s", format!("{gib_s:.3}"))],
            );
            assert_eq!(vserving.drain(Some(Duration::from_secs(5))).sent, vbytes);
            assert!(
                gib_s >= 0.5,
                "vsock -> TCP splice regressed: {gib_s:.2} GiB/s"
            );
        }
        Err(err) if env::var_os("WIRE_REQUIRE_VSOCK").is_some() => {
            panic!("vsock_loopback is required when WIRE_REQUIRE_VSOCK is set: {err}");
        }
        Err(_) => {}
    }
}

/// Measures p50/p95/p99/p99.9 round-trip latency for direct TCP vs `tcp::serve`,
/// `udp::serve`, and `Bridge` pair handoff + first-byte delivery.
#[test]
#[ignore]
fn bench_latency_percentiles() {
    // 1. Direct loopback TCP baseline vs `tcp::serve`.
    let echo = TcpListener::bind("127.0.0.1:0").unwrap();
    let echo_addr = echo.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    echo.set_nonblocking(true).unwrap();
    let srv = thread::spawn(move || {
        while !stop_bg.load(Ordering::Relaxed) {
            match echo.accept() {
                Ok((mut c, _)) => {
                    let _ = c.set_nonblocking(false);
                    let _ = c.set_nodelay(true);
                    thread::spawn(move || {
                        let mut b = [0u8; 64];
                        while let Ok(n) = c.read(&mut b) {
                            if n == 0 || c.write_all(&b[..n]).is_err() {
                                break;
                            }
                        }
                    });
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(1));
                }
                Err(_) => break,
            }
        }
    });

    let measure_tcp_rtt = |target: SocketAddr, samples: usize| -> Vec<u64> {
        let mut c = TcpStream::connect(target).unwrap();
        c.set_nodelay(true).unwrap();
        let payload = [0xABu8; 64];
        let mut reply = [0u8; 64];
        // Warm up.
        for _ in 0..200 {
            c.write_all(&payload).unwrap();
            c.read_exact(&mut reply).unwrap();
        }
        let mut ns = Vec::with_capacity(samples);
        for _ in 0..samples {
            let t0 = Instant::now();
            c.write_all(&payload).unwrap();
            c.read_exact(&mut reply).unwrap();
            ns.push(t0.elapsed().as_nanos() as u64);
            assert_eq!(reply, payload);
        }
        ns
    };

    let mut direct_ns = measure_tcp_rtt(echo_addr, 5_000);
    let (d50, d95, d99, d999) = latency_percentiles_us(&mut direct_ns);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let wire_addr = listener.local_addr().unwrap();
    let serving = tcp::serve(listener, Config::new().max_connections(16), move |conn| {
        if let Ok(dest) = TcpStream::connect(echo_addr) {
            conn.join(dest);
        }
    })
    .unwrap();

    let mut wire_ns = measure_tcp_rtt(wire_addr, 5_000);
    let (w50, w95, w99, w999) = latency_percentiles_us(&mut wire_ns);
    println!(
        "[bench] TCP RTT (5000x 64B): direct p50={d50:.1}us p95={d95:.1}us p99={d99:.1}us p99.9={d999:.1}us | wire p50={w50:.1}us p95={w95:.1}us p99={w99:.1}us p99.9={w999:.1}us (+{:.1}us p50)",
        (w50 - d50).max(0.0)
    );
    record_json(
        "tcp_rtt_us",
        &[
            ("direct_p50_us", format!("{d50:.2}")),
            ("wire_p50_us", format!("{w50:.2}")),
            ("wire_p95_us", format!("{w95:.2}")),
            ("wire_p99_us", format!("{w99:.2}")),
            ("wire_p999_us", format!("{w999:.2}")),
        ],
    );
    assert!(w99 < 5_000.0, "TCP p99 latency too high: {w99:.1}us");
    drop(serving);
    stop.store(true, Ordering::Relaxed);
    srv.join().unwrap();

    // 2. UDP round-trip latency (5,000 samples).
    let udp_backend = UdpSocket::bind("127.0.0.1:0").unwrap();
    let udp_to = udp_backend.local_addr().unwrap();
    let udp_stop = Arc::new(AtomicBool::new(false));
    let udp_stop_bg = Arc::clone(&udp_stop);
    udp_backend
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let udp_srv = thread::spawn(move || {
        let mut buf = [0u8; 256];
        while !udp_stop_bg.load(Ordering::Relaxed) {
            if let Ok((n, from)) = udp_backend.recv_from(&mut buf) {
                let _ = udp_backend.send_to(&buf[..n], from);
            }
        }
    });
    let udp_sock = UdpSocket::bind("127.0.0.1:0").unwrap();
    let udp_addr = udp_sock.local_addr().unwrap();
    let udp_serving = udp::serve(
        udp_sock,
        Config::new()
            .max_connections(16)
            .idle(Duration::from_secs(10)),
        move |conn| {
            if let Ok(dest) = UdpSocket::bind("127.0.0.1:0")
                && dest.connect(udp_to).is_ok()
            {
                conn.join(dest);
            }
        },
    )
    .unwrap();

    let s = UdpSocket::bind("127.0.0.1:0").unwrap();
    s.connect(udp_addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let payload = [0xCDu8; 64];
    let mut reply = [0u8; 64];
    for _ in 0..200 {
        s.send(&payload).unwrap();
        assert_eq!(s.recv(&mut reply).unwrap(), 64);
    }
    let mut udp_ns = Vec::with_capacity(5_000);
    for _ in 0..5_000 {
        let t0 = Instant::now();
        s.send(&payload).unwrap();
        let n = s.recv(&mut reply).unwrap();
        udp_ns.push(t0.elapsed().as_nanos() as u64);
        assert_eq!(n, 64);
    }
    let (u50, u95, u99, u999) = latency_percentiles_us(&mut udp_ns);
    println!(
        "[bench] UDP RTT (5000x 64B): p50={u50:.1}us p95={u95:.1}us p99={u99:.1}us p99.9={u999:.1}us"
    );
    record_json(
        "udp_rtt_us",
        &[
            ("p50_us", format!("{u50:.2}")),
            ("p95_us", format!("{u95:.2}")),
            ("p99_us", format!("{u99:.2}")),
            ("p999_us", format!("{u999:.2}")),
        ],
    );
    assert!(u99 < 5_000.0, "UDP p99 latency too high: {u99:.1}us");
    drop(udp_serving);
    udp_stop.store(true, Ordering::Relaxed);
    udp_srv.join().unwrap();

    // 3. `Bridge` pair handoff + first-byte delivery latency (2,000 fresh pairs).
    let bridge = Bridge::new(Config::new().max_connections(64)).unwrap();
    let mut bridge_ns = Vec::with_capacity(2_000);
    for _ in 0..2_000 {
        let (mut a_peer, a) = UnixStream::pair().unwrap();
        let (b, mut b_peer) = UnixStream::pair().unwrap();
        let t0 = Instant::now();
        bridge.join(a, b).unwrap();
        a_peer.write_all(b"Z").unwrap();
        let mut byte = [0u8; 1];
        b_peer.read_exact(&mut byte).unwrap();
        bridge_ns.push(t0.elapsed().as_nanos() as u64);
        assert_eq!(&byte, b"Z");
        a_peer.shutdown(Shutdown::Write).unwrap();
        b_peer.shutdown(Shutdown::Write).unwrap();
        let _ = b_peer.read(&mut byte);
    }
    let (b50, b95, b99, b999) = latency_percentiles_us(&mut bridge_ns);
    println!(
        "[bench] Bridge join + first-byte (2000 pairs): p50={b50:.1}us p95={b95:.1}us p99={b99:.1}us p99.9={b999:.1}us"
    );
    record_json(
        "bridge_handoff_us",
        &[
            ("p50_us", format!("{b50:.2}")),
            ("p95_us", format!("{b95:.2}")),
            ("p99_us", format!("{b99:.2}")),
            ("p999_us", format!("{b999:.2}")),
        ],
    );
    assert!(b99 < 5_000.0, "Bridge handoff p99 too high: {b99:.1}us");
    assert_eq!(bridge.drain(Some(Duration::from_secs(5))).active, 0);
}

/// Measures short-lived TCP connection churn rate (connections/sec).
#[test]
#[ignore]
fn bench_connection_churn() {
    let backend = TcpListener::bind("127.0.0.1:0").unwrap();
    let to = backend.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    backend.set_nonblocking(true).unwrap();
    let srv = thread::spawn(move || {
        while !stop_bg.load(Ordering::Relaxed) {
            match backend.accept() {
                Ok((mut c, _)) => {
                    let _ = c.set_nonblocking(false);
                    let mut b = [0u8; 4];
                    if c.read_exact(&mut b).is_ok() {
                        let _ = c.write_all(b"PONG");
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    thread::yield_now();
                }
                Err(_) => break,
            }
        }
    });

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let serving = tcp::serve(listener, Config::new().max_connections(256), move |conn| {
        if let Ok(dest) = TcpStream::connect(to) {
            conn.join(dest);
        }
    })
    .unwrap();

    let total = 4_000usize;
    let threads = 8usize;
    let per_thread = total / threads;
    let started = Instant::now();
    thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(move || {
                let mut reply = [0u8; 4];
                for _ in 0..per_thread {
                    let mut c = TcpStream::connect(addr).unwrap();
                    c.write_all(b"ping").unwrap();
                    c.read_exact(&mut reply).unwrap();
                    assert_eq!(&reply, b"PONG");
                }
            });
        }
    });
    let elapsed = started.elapsed();
    let conn_s = total as f64 / elapsed.as_secs_f64();
    println!(
        "[bench] TCP connection churn: {total} conns in {:.3}s => {:.0} conn/s",
        elapsed.as_secs_f64(),
        conn_s
    );
    record_json(
        "tcp_connection_churn",
        &[("conn_per_s", format!("{conn_s:.1}"))],
    );
    let stats = serving.drain(Some(Duration::from_secs(5)));
    assert_eq!(stats.joined, total as u64);
    assert!(conn_s >= 2_000.0, "TCP churn regressed: {conn_s:.0} conn/s");
    stop.store(true, Ordering::Relaxed);
    srv.join().unwrap();
}

/// Measures UDP packet-per-second throughput under `recvmmsg(2)`/`sendmmsg(2)`
/// batching.
#[test]
#[ignore]
fn bench_udp_burst_pps() {
    let backend = UdpSocket::bind("127.0.0.1:0").unwrap();
    let to = backend.local_addr().unwrap();
    let received_backend = Arc::new(AtomicU64::new(0));
    let recv_bg = Arc::clone(&received_backend);
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    backend
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let srv = thread::spawn(move || {
        let mut buf = [0u8; 2048];
        while !stop_bg.load(Ordering::Relaxed) {
            if let Ok((n, from)) = backend.recv_from(&mut buf) {
                recv_bg.fetch_add(1, Ordering::Relaxed);
                let _ = backend.send_to(&buf[..n], from);
            }
        }
    });

    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let serving = udp::serve(
        socket,
        Config::new()
            .max_connections(256)
            .idle(Duration::from_secs(10)),
        move |conn| {
            if let Ok(dest) = UdpSocket::bind("127.0.0.1:0")
                && dest.connect(to).is_ok()
            {
                conn.join(dest);
            }
        },
    )
    .unwrap();

    let senders = 8usize;
    let packets_per_sender = 10_000usize;
    let payload = [0x42u8; 256];
    let started = Instant::now();
    thread::scope(|scope| {
        for _ in 0..senders {
            scope.spawn(|| {
                let s = UdpSocket::bind("127.0.0.1:0").unwrap();
                s.connect(addr).unwrap();
                s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                let mut buf = [0u8; 256];
                for _ in 0..packets_per_sender {
                    s.send(&payload).unwrap();
                    let n = s.recv(&mut buf).unwrap();
                    assert_eq!(n, payload.len());
                }
            });
        }
    });
    let elapsed = started.elapsed();
    let total_roundtrips = (senders * packets_per_sender) as f64;
    // Each round-trip carries 2 datagrams through wire (client->dest + dest->client).
    let dgrams_per_sec = (total_roundtrips * 2.0) / elapsed.as_secs_f64();
    println!(
        "[bench] UDP round-trips ({senders} senders): {} req+rep in {:.3}s => {:.1}k dgrams/s",
        senders * packets_per_sender,
        elapsed.as_secs_f64(),
        dgrams_per_sec / 1000.0
    );
    record_json(
        "udp_burst_pps",
        &[("dgrams_per_s", format!("{dgrams_per_sec:.1}"))],
    );
    assert!(
        dgrams_per_sec >= 50_000.0,
        "UDP burst PPS regressed: {:.1}k dgrams/s",
        dgrams_per_sec / 1000.0
    );
    drop(serving);
    stop.store(true, Ordering::Relaxed);
    srv.join().unwrap();
}

/// Measures UDP `SO_REUSEPORT` multi-worker scaling (1 worker vs 4 workers)
/// across small (64 B) and MTU-sized (1,400 B) payloads.
#[test]
#[ignore]
fn bench_udp_reuseport_and_mtu_scaling() {
    let stop = Arc::new(AtomicBool::new(false));
    let mut backends = Vec::new();
    let mut backend_addrs = Vec::new();
    for _ in 0..4 {
        let b = UdpSocket::bind("127.0.0.1:0").unwrap();
        backend_addrs.push(b.local_addr().unwrap());
        b.set_read_timeout(Some(Duration::from_millis(40))).unwrap();
        let stop_bg = Arc::clone(&stop);
        backends.push(thread::spawn(move || {
            let mut buf = [0u8; 2048];
            while !stop_bg.load(Ordering::Relaxed) {
                if let Ok((n, from)) = b.recv_from(&mut buf) {
                    let _ = b.send_to(&buf[..n], from);
                }
            }
        }));
    }

    for (workers, payload_len) in [(1usize, 64usize), (4, 64), (4, 1400)] {
        let first = udp::bind_reuseport(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
        let addr = first.local_addr().unwrap();
        let mut sockets = vec![first];
        for _ in 1..workers {
            sockets.push(udp::bind_reuseport(addr).unwrap());
        }
        let mut servings = Vec::new();
        for (i, sock) in sockets.into_iter().enumerate() {
            let to = backend_addrs[i % backend_addrs.len()];
            servings.push(
                udp::serve(
                    sock,
                    Config::new()
                        .max_connections(256)
                        .idle(Duration::from_secs(10)),
                    move |conn| {
                        if let Ok(dest) = UdpSocket::bind("127.0.0.1:0")
                            && dest.connect(to).is_ok()
                        {
                            conn.join(dest);
                        }
                    },
                )
                .unwrap(),
            );
        }

        let senders = 8usize;
        let rounds = 5_000usize;
        let payload = vec![0x55u8; payload_len];
        let started = Instant::now();
        thread::scope(|scope| {
            for _ in 0..senders {
                let payload = &payload;
                scope.spawn(move || {
                    let s = UdpSocket::bind("127.0.0.1:0").unwrap();
                    s.connect(addr).unwrap();
                    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                    let mut buf = vec![0u8; payload_len];
                    for _ in 0..rounds {
                        s.send(payload).unwrap();
                        let n = s.recv(&mut buf).unwrap();
                        assert_eq!(n, payload_len);
                    }
                });
            }
        });
        let elapsed = started.elapsed();
        let dgrams_s = (senders * rounds * 2) as f64 / elapsed.as_secs_f64();
        let mib_s =
            (senders * rounds * 2 * payload_len) as f64 / (1024.0 * 1024.0) / elapsed.as_secs_f64();
        println!(
            "[bench] UDP {workers}-worker {payload_len}B ({senders} senders): {:.1}k dgrams/s ({mib_s:.1} MiB/s)",
            dgrams_s / 1000.0
        );
        record_json(
            &format!("udp_{workers}w_{payload_len}b"),
            &[
                ("dgrams_per_s", format!("{dgrams_s:.1}")),
                ("mib_per_s", format!("{mib_s:.2}")),
            ],
        );
        assert!(
            dgrams_s >= 40_000.0,
            "UDP {workers}-worker {payload_len}B regressed: {:.1}k dgrams/s",
            dgrams_s / 1000.0
        );
        drop(servings);
    }

    stop.store(true, Ordering::Relaxed);
    for h in backends {
        h.join().unwrap();
    }
}

/// Benchmarks timer/scheduler churn (`Deadlines` scheduling, rescheduling, and
/// compaction) with 500 concurrent active `Bridge` pairs carrying rapid bursts
/// and rolling replacement, verifying zero fd leaks.
#[test]
#[ignore]
fn bench_scheduler_idle_churn() {
    let fds_before = open_fds();
    let bridge = Bridge::new(
        Config::new()
            .max_connections(1024)
            .idle(Duration::from_secs(60)),
    )
    .unwrap();

    let count = 500usize;
    let mut pairs: Vec<(UnixStream, UnixStream)> = (0..count)
        .map(|_| {
            let (a_peer, a) = UnixStream::pair().unwrap();
            let (b, b_peer) = UnixStream::pair().unwrap();
            bridge.join(a, b).unwrap();
            (a_peer, b_peer)
        })
        .collect();

    // 10 waves x 500 = 5,000 deadline-refreshing I/O bursts across 500 live pairs.
    let rounds = 10usize;
    let started = Instant::now();
    let mut byte = [0u8; 1];
    for _ in 0..rounds {
        for (a_peer, b_peer) in &mut pairs {
            a_peer.write_all(b"k").unwrap();
            b_peer.read_exact(&mut byte).unwrap();
            assert_eq!(&byte, b"k");
        }
    }
    let burst_elapsed = started.elapsed();

    // Rolling close + replacement of all 500 pairs (hammers `Deadlines::compact`).
    let churn_started = Instant::now();
    for slot in &mut pairs {
        let (a_peer, a) = UnixStream::pair().unwrap();
        let (b, b_peer) = UnixStream::pair().unwrap();
        let old = std::mem::replace(slot, (a_peer, b_peer));
        drop(old);
        bridge.join(a, b).unwrap();
    }
    let churn_elapsed = churn_started.elapsed();
    let bursts_s = (count * rounds) as f64 / burst_elapsed.as_secs_f64();
    println!(
        "[bench] Scheduler idle churn (500 live pairs): {} bursts in {:.3}s ({:.0} bursts/s) | 500 replacements in {:.3}s",
        count * rounds,
        burst_elapsed.as_secs_f64(),
        bursts_s,
        churn_elapsed.as_secs_f64()
    );
    record_json(
        "scheduler_idle_churn",
        &[
            ("bursts_per_s", format!("{bursts_s:.1}")),
            (
                "replace_500_s",
                format!("{:.4}", churn_elapsed.as_secs_f64()),
            ),
        ],
    );

    drop(pairs);
    let stats = bridge.drain(Some(Duration::from_secs(5)));
    assert_eq!(stats.active, 0);
    assert_eq!(stats.joined, (count * 2) as u64);
    assert_eq!(open_fds(), fds_before, "scheduler benchmark leaked fds");
}

fn raise_nofile_limit(desired: u64) -> u64 {
    let mut lim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `getrlimit` writes into `lim`.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) } != 0 {
        return 1024;
    }
    let target = desired.min(lim.rlim_max);
    if target > lim.rlim_cur {
        lim.rlim_cur = target;
        // SAFETY: `setrlimit` reads `lim` with `rlim_cur <= rlim_max`.
        let _ = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &lim) };
        let _ = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) };
    }
    lim.rlim_cur
}

/// Holds up to 1,000 concurrent TCP + 500 concurrent UDP sessions (1,500
/// active sessions, bounded by the process `RLIMIT_NOFILE` hard limit) and
/// reports RSS and thread footprint.
#[test]
#[ignore]
fn bench_high_fanout_footprint() {
    let nofile = raise_nofile_limit(16_384);
    // In a single-process benchmark each TCP session uses 4 fds (client,
    // wire accepted, wire outbound, backend accepted) and each UDP session
    // uses 2 fds (client, wire outbound).
    let avail = nofile.saturating_sub(128) as usize;
    let tcp_n = 1000usize.min(avail / 6);
    let udp_n = 500usize.min(avail.saturating_sub(tcp_n * 4) / 2);

    let fds_before = open_fds();
    let rss_before = rss_kib("self");
    let threads_before = threads_of("self");

    let stop = Arc::new(AtomicBool::new(false));
    let tcp_backend = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp_to = tcp_backend.local_addr().unwrap();
    tcp_backend.set_nonblocking(true).unwrap();
    let stop_tcp = Arc::clone(&stop);
    let tcp_srv = thread::spawn(move || {
        let mut conns: Vec<TcpStream> = Vec::new();
        let mut buf = [0u8; 64];
        while !stop_tcp.load(Ordering::Relaxed) {
            while let Ok((c, _)) = tcp_backend.accept() {
                let _ = c.set_nonblocking(true);
                conns.push(c);
            }
            let mut busy = false;
            conns.retain_mut(|c| match c.read(&mut buf) {
                Ok(0) => false,
                Ok(n) => {
                    busy = true;
                    c.write_all(&buf[..n]).is_ok()
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => true,
                Err(_) => false,
            });
            if !busy {
                thread::sleep(Duration::from_millis(2));
            }
        }
    });

    let udp_backend = UdpSocket::bind("127.0.0.1:0").unwrap();
    let udp_to = udp_backend.local_addr().unwrap();
    udp_backend.set_nonblocking(true).unwrap();
    let stop_udp = Arc::clone(&stop);
    let udp_srv = thread::spawn(move || {
        let mut buf = [0u8; 64];
        while !stop_udp.load(Ordering::Relaxed) {
            match udp_backend.recv_from(&mut buf) {
                Ok((n, from)) => {
                    let _ = udp_backend.send_to(&buf[..n], from);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(2));
                }
                Err(_) => break,
            }
        }
    });

    let tcp_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp_addr = tcp_listener.local_addr().unwrap();
    let tcp_serving = tcp::serve(
        tcp_listener,
        Config::new().max_connections(tcp_n + 64),
        move |conn| {
            if let Ok(dest) = TcpStream::connect(tcp_to) {
                conn.join(dest);
            }
        },
    )
    .unwrap();

    let udp_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let udp_addr = udp_socket.local_addr().unwrap();
    let udp_serving = udp::serve(
        udp_socket,
        Config::new()
            .max_connections(udp_n + 64)
            .idle(Duration::from_secs(60)),
        move |conn| {
            if let Ok(dest) = UdpSocket::bind("127.0.0.1:0")
                && dest.connect(udp_to).is_ok()
            {
                conn.join(dest);
            }
        },
    )
    .unwrap();

    let tcp_clients: Vec<TcpStream> = (0..tcp_n)
        .map(|_| {
            let mut c = TcpStream::connect(tcp_addr).unwrap();
            c.write_all(b"hi").unwrap();
            let mut b = [0u8; 2];
            c.read_exact(&mut b).unwrap();
            c
        })
        .collect();
    let udp_clients: Vec<UdpSocket> = (0..udp_n)
        .map(|_| {
            let s = UdpSocket::bind("127.0.0.1:0").unwrap();
            s.connect(udp_addr).unwrap();
            s.send(b"hi").unwrap();
            let mut b = [0u8; 2];
            s.recv(&mut b).unwrap();
            s
        })
        .collect();

    let rss_peak = rss_kib("self");
    let threads_peak = threads_of("self");
    let rss_delta = rss_peak.saturating_sub(rss_before);
    let threads_delta = threads_peak.saturating_sub(threads_before);
    let kib_per_conn = rss_delta as f64 / (tcp_n + udp_n) as f64;
    println!(
        "[bench] High fan-out ({} TCP + {} UDP = {} open): +{} threads, +{} KiB RSS (~{:.1} KiB/conn)",
        tcp_n,
        udp_n,
        tcp_n + udp_n,
        threads_delta,
        rss_delta,
        kib_per_conn
    );
    record_json(
        "high_fanout_footprint",
        &[
            ("open_conns", (tcp_n + udp_n).to_string()),
            ("threads_delta", threads_delta.to_string()),
            ("rss_kib_delta", rss_delta.to_string()),
            ("kib_per_conn", format!("{kib_per_conn:.2}")),
        ],
    );
    assert_eq!(tcp_serving.stats().active, tcp_n);
    assert_eq!(udp_serving.stats().active, udp_n);
    assert!(
        threads_delta < 64,
        "high fan-out spawned too many threads: +{threads_delta}"
    );
    assert!(
        kib_per_conn < 64.0,
        "high fan-out RSS per conn too high: {kib_per_conn:.1} KiB/conn"
    );

    drop(tcp_clients);
    drop(udp_clients);
    drop(tcp_serving);
    drop(udp_serving);
    stop.store(true, Ordering::Relaxed);
    tcp_srv.join().unwrap();
    udp_srv.join().unwrap();
    assert_eq!(open_fds(), fds_before, "high fan-out benchmark leaked fds");
}

/// Benchmarks the real `wire` CLI binary end-to-end (`-q`, `workers=4`) on a
/// 512 MiB stream and reports the `wire` process's own RSS and thread count.
#[cfg(feature = "command")]
#[test]
#[ignore]
fn bench_cli_e2e_throughput() {
    use std::process::{Command, Stdio};

    let sink_srv = SinkServer::start();
    let sink = sink_srv.addr;
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = probe.local_addr().unwrap();
    drop(probe);

    let mut child = Command::new(env!("CARGO_BIN_EXE_wire"))
        .args([
            "-q".to_owned(),
            format!("forwards.b.listen={listen}"),
            format!("forwards.b.to={sink}"),
            "forwards.b.workers=4".to_owned(),
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut client = loop {
        match TcpStream::connect(listen) {
            Ok(c) => break c,
            Err(_) => thread::sleep(Duration::from_millis(10)),
        }
    };

    let bytes: u64 = 512 * 1024 * 1024;
    let chunk = vec![0x77u8; 256 * 1024];
    let started = Instant::now();
    let mut left = bytes;
    while left > 0 {
        let n = (left as usize).min(chunk.len());
        client.write_all(&chunk[..n]).unwrap();
        left -= n as u64;
    }
    client.shutdown(Shutdown::Write).unwrap();
    let mut ack = [0u8; 2];
    client.read_exact(&mut ack).unwrap();
    let elapsed = started.elapsed();

    let pid = child.id().to_string();
    let rss = rss_kib(&pid);
    let threads = threads_of(&pid);
    let gib_s = (bytes as f64 / (1024.0 * 1024.0 * 1024.0)) / elapsed.as_secs_f64();
    println!(
        "[bench] wire CLI E2E (-q, workers=4): 512 MiB in {:.3}s => {:.2} GiB/s | wire RSS={} KiB, threads={}",
        elapsed.as_secs_f64(),
        gib_s,
        rss,
        threads
    );
    record_json(
        "cli_e2e_4worker",
        &[
            ("gib_per_s", format!("{gib_s:.3}")),
            ("rss_kib", rss.to_string()),
            ("threads", threads.to_string()),
        ],
    );
    assert!(gib_s >= 1.0, "wire CLI E2E regressed: {gib_s:.2} GiB/s");
    assert!(threads < 32, "wire CLI spawned too many threads: {threads}");
    assert!(rss < 64 * 1024, "wire CLI RSS too high: {rss} KiB");

    let _ = child.kill();
    let _ = child.wait();
}
