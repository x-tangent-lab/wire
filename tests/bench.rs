//! Release-mode end-to-end speed and resource benchmarks.
//!
//! Run with:
//! `cargo test --release --all-features --test bench -- --ignored --nocapture --test-threads=1`

use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use wire::{Config, tcp, udp, unix, vsock};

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

fn tcp_sink_server() -> (SocketAddr, Arc<AtomicU64>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let total = Arc::new(AtomicU64::new(0));
    let total_bg = Arc::clone(&total);
    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let total_bg = Arc::clone(&total_bg);
            thread::spawn(move || {
                let mut stream = stream;
                let mut buf = vec![0u8; 256 * 1024];
                loop {
                    match stream.read(&mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            total_bg.fetch_add(n as u64, Ordering::Relaxed);
                        }
                    }
                }
                let _ = stream.write_all(b"OK");
            });
        }
    });
    (addr, total)
}

/// Measures single-stream and 4-worker `SO_REUSEPORT` bulk TCP throughput.
#[test]
#[ignore]
fn bench_tcp_bulk_throughput() {
    let (sink, _) = tcp_sink_server();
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

    let started = Instant::now();
    let mut client = TcpStream::connect(addr).unwrap();
    let mut left = bytes_single;
    while left > 0 {
        let n = (left as usize).min(chunk.len());
        client.write_all(&chunk[..n]).unwrap();
        left -= n as u64;
    }
    client.shutdown(Shutdown::Write).unwrap();
    let mut ack = [0u8; 2];
    client.read_exact(&mut ack).unwrap();
    let elapsed = started.elapsed();
    let gib_s = (bytes_single as f64 / (1024.0 * 1024.0 * 1024.0)) / elapsed.as_secs_f64();
    println!(
        "[bench] TCP 1-stream splice: 1.00 GiB in {:.3}s => {:.2} GiB/s ({:.1} Gbps)",
        elapsed.as_secs_f64(),
        gib_s,
        gib_s * 8.589_934_592
    );
    let stats = serving.drain(Some(Duration::from_secs(5)));
    assert_eq!(stats.sent, bytes_single);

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
                let mut client = TcpStream::connect(multi_addr).unwrap();
                let mut left = per_stream;
                while left > 0 {
                    let n = (left as usize).min(chunk.len());
                    client.write_all(&chunk[..n]).unwrap();
                    left -= n as u64;
                }
                client.shutdown(Shutdown::Write).unwrap();
                let mut ack = [0u8; 2];
                client.read_exact(&mut ack).unwrap();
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
    let sent: u64 = servings
        .into_iter()
        .map(|s| s.drain(Some(Duration::from_secs(5))).sent)
        .sum();
    assert_eq!(sent, total_bytes);
}

/// Measures Unix -> TCP and vsock -> TCP streaming throughput.
#[test]
#[ignore]
fn bench_unix_and_vsock_throughput() {
    let (sink, _) = tcp_sink_server();
    let chunk = vec![0x33u8; 256 * 1024];

    // Unix -> TCP (512 MiB)
    let sock_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("bench-unix.sock");
    let _ = fs::remove_file(&sock_path);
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
    assert_eq!(userving.drain(Some(Duration::from_secs(5))).sent, bytes);
    let _ = fs::remove_file(&sock_path);

    // vsock -> TCP (256 MiB, skipped if kernel lacks vsock loopback)
    if let Ok(vlistener) =
        vsock::VsockListener::bind(vsock::Addr::new(vsock::CID_LOCAL, vsock::PORT_ANY))
    {
        let vaddr = vlistener.local_addr().unwrap();
        let vserving = vsock::serve(vlistener, Config::new().max_connections(16), move |conn| {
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
        assert_eq!(vserving.drain(Some(Duration::from_secs(5))).sent, vbytes);
    }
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
    println!(
        "[bench] TCP connection churn: {total} conns in {:.3}s => {:.0} conn/s",
        elapsed.as_secs_f64(),
        total as f64 / elapsed.as_secs_f64()
    );
    let stats = serving.drain(Some(Duration::from_secs(5)));
    assert_eq!(stats.joined, total as u64);
    stop.store(true, Ordering::Relaxed);
    srv.join().unwrap();
}

/// Measures UDP packet-per-second throughput under `recvmmsg(2)` batching.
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
    drop(serving);
    stop.store(true, Ordering::Relaxed);
    srv.join().unwrap();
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
    println!(
        "[bench] High fan-out ({} TCP + {} UDP = {} open): +{} threads, +{} KiB RSS (~{:.1} KiB/conn)",
        tcp_n,
        udp_n,
        tcp_n + udp_n,
        threads_peak.saturating_sub(threads_before),
        rss_delta,
        rss_delta as f64 / (tcp_n + udp_n) as f64
    );
    assert_eq!(tcp_serving.stats().active, tcp_n);
    assert_eq!(udp_serving.stats().active, udp_n);

    drop(tcp_clients);
    drop(udp_clients);
    drop(tcp_serving);
    drop(udp_serving);
    stop.store(true, Ordering::Relaxed);
    tcp_srv.join().unwrap();
    udp_srv.join().unwrap();
}

/// Benchmarks the real `wire` CLI binary end-to-end (`-q`, `workers=4`) on a
/// 512 MiB stream and reports the `wire` process's own RSS and thread count.
#[cfg(feature = "command")]
#[test]
#[ignore]
fn bench_cli_e2e_throughput() {
    use std::process::{Command, Stdio};

    let (sink, _) = tcp_sink_server();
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

    let _ = child.kill();
    let _ = child.wait();
}
