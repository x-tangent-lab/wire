//! Adversarial robustness tests that deliberately try to break `wire`:
//! thread/fd accounting under hundreds of live connections, hard TCP `RST`
//! storms during backpressure on the shared `splice(2)` pipe, panics inside
//! callers' decision functions, high connection churn under long idle
//! timeouts, and repeated `drop`/`drain` under continuous load.

use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use wire::{Bridge, Config, Event, tcp, udp};

mod support;

const PATIENCE: Duration = Duration::from_secs(10);

/// Serializes exact process-wide fd/thread accounting tests against parallel
/// stress tests in this binary.
static PROCESS_LOCK: RwLock<()> = RwLock::new(());

fn open_fds() -> usize {
    fs::read_dir("/proc/self/fd").unwrap().count()
}

fn thread_count() -> usize {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("Threads:") {
            return rest.trim().parse().unwrap();
        }
    }
    panic!("Threads line missing from /proc/self/status");
}

/// Sets `SO_LINGER(on=1, linger=0)` so dropping the socket sends an immediate
/// TCP `RST` rather than a graceful `FIN`.
fn abort_on_drop(stream: &TcpStream) {
    let linger = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    // SAFETY: `SO_LINGER` takes a `libc::linger`.
    let rc = unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            std::ptr::from_ref(&linger).cast(),
            size_of::<libc::linger>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0);
}

fn small_buf(fd: std::os::fd::RawFd, opt: libc::c_int) {
    let size: libc::c_int = 16 * 1024;
    // SAFETY: `SO_RCVBUF`/`SO_SNDBUF` take a `c_int`.
    let _ = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            opt,
            std::ptr::from_ref(&size).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
}

/// Single-threaded non-blocking TCP echo server so the test harness itself
/// adds only 1 thread regardless of how many connections are open.
fn single_thread_tcp_echo(stop: Arc<AtomicBool>) -> (SocketAddr, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let handle = thread::spawn(move || {
        let mut conns: Vec<(TcpStream, Vec<u8>, bool)> = Vec::new();
        let mut buf = [0u8; 8192];
        while !stop.load(Ordering::Relaxed) {
            while let Ok((stream, _)) = listener.accept() {
                let _ = stream.set_nonblocking(true);
                conns.push((stream, Vec::new(), false));
            }
            let mut progressed = false;
            conns.retain_mut(|(stream, out, read_eof)| {
                if !*read_eof {
                    loop {
                        match stream.read(&mut buf) {
                            Ok(0) => {
                                *read_eof = true;
                                progressed = true;
                                break;
                            }
                            Ok(n) => {
                                out.extend_from_slice(&buf[..n]);
                                progressed = true;
                            }
                            Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                            Err(_) => return false,
                        }
                    }
                }
                while !out.is_empty() {
                    match stream.write(out) {
                        Ok(0) => return false,
                        Ok(n) => {
                            out.drain(..n);
                            progressed = true;
                        }
                        Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                        Err(_) => return false,
                    }
                }
                if *read_eof && out.is_empty() {
                    let _ = stream.shutdown(Shutdown::Write);
                    return false;
                }
                true
            });
            if !progressed {
                thread::sleep(Duration::from_millis(2));
            }
        }
    });
    (addr, handle)
}

/// Single-threaded non-blocking UDP echo server.
fn single_thread_udp_echo(stop: Arc<AtomicBool>) -> (SocketAddr, thread::JoinHandle<()>) {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    socket.set_nonblocking(true).unwrap();
    let handle = thread::spawn(move || {
        let mut buf = [0u8; 4096];
        while !stop.load(Ordering::Relaxed) {
            match socket.recv_from(&mut buf) {
                Ok((n, from)) => {
                    let _ = socket.send_to(&buf[..n], from);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(2));
                }
                Err(_) => break,
            }
        }
    });
    (addr, handle)
}

/// Proves O(1) threads under 300 simultaneously active TCP + UDP sessions
/// and zero leaked file descriptors after shutdown.
#[test]
fn o1_threads_under_high_fanout_and_zero_fd_leaks() {
    let _exclusive = PROCESS_LOCK.write().unwrap();
    let baseline_fds = open_fds();
    let baseline_threads = thread_count();

    let stop = Arc::new(AtomicBool::new(false));
    let (tcp_backend, tcp_srv) = single_thread_tcp_echo(Arc::clone(&stop));
    let (udp_backend, udp_srv) = single_thread_udp_echo(Arc::clone(&stop));

    let tcp_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp_addr = tcp_listener.local_addr().unwrap();
    let tcp_serving = tcp::serve(
        tcp_listener,
        Config::new().max_connections(512),
        move |conn| {
            if let Ok(dest) = TcpStream::connect(tcp_backend) {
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
            .max_connections(512)
            .idle(Duration::from_secs(30)),
        move |conn| {
            if let Ok(dest) = UdpSocket::bind("127.0.0.1:0")
                && dest.connect(udp_backend).is_ok()
            {
                conn.join(dest);
            }
        },
    )
    .unwrap();

    // Open 150 concurrent TCP connections and 150 concurrent UDP sessions.
    let mut tcp_clients: Vec<TcpStream> = (0..150)
        .map(|i| {
            let mut c = TcpStream::connect(tcp_addr).unwrap();
            c.set_read_timeout(Some(PATIENCE)).unwrap();
            let msg = format!("tcp-{i:03}");
            c.write_all(msg.as_bytes()).unwrap();
            let mut echo = [0u8; 7];
            c.read_exact(&mut echo).unwrap();
            assert_eq!(&echo, msg.as_bytes());
            c
        })
        .collect();

    let udp_clients: Vec<UdpSocket> = (0..150)
        .map(|i| {
            let s = UdpSocket::bind("127.0.0.1:0").unwrap();
            s.connect(udp_addr).unwrap();
            s.set_read_timeout(Some(PATIENCE)).unwrap();
            let msg = format!("udp-{i:03}");
            s.send(msg.as_bytes()).unwrap();
            let mut echo = [0u8; 7];
            let n = s.recv(&mut echo).unwrap();
            assert_eq!(&echo[..n], msg.as_bytes());
            s
        })
        .collect();

    // With 300 active connections open, thread growth must be tiny (O(1) loops
    // + a handful of reused cached decision workers, nowhere near 300-450).
    let peak_threads = thread_count();
    assert!(
        peak_threads - baseline_threads < 40,
        "expected O(1) threads for 300 open sessions, saw +{} (baseline {baseline_threads}, peak {peak_threads})",
        peak_threads - baseline_threads
    );
    assert_eq!(tcp_serving.stats().active, 150);
    assert_eq!(udp_serving.stats().active, 150);

    // Every TCP client still responds while all 300 are open.
    for (i, c) in tcp_clients.iter_mut().enumerate() {
        let msg = format!("ok-{i:04}");
        c.write_all(msg.as_bytes()).unwrap();
        let mut echo = [0u8; 7];
        c.read_exact(&mut echo).unwrap();
        assert_eq!(&echo, msg.as_bytes());
    }

    drop(tcp_clients);
    drop(udp_clients);
    let tcp_stats = tcp_serving.drain(Some(PATIENCE));
    assert_eq!(tcp_stats.active, 0);
    assert_eq!(tcp_stats.joined, 150);
    drop(udp_serving);

    stop.store(true, Ordering::Relaxed);
    tcp_srv.join().unwrap();
    udp_srv.join().unwrap();

    // Verify zero leaked descriptors.
    let final_fds = open_fds();
    assert_eq!(
        final_fds,
        baseline_fds,
        "leaked {} file descriptors (baseline {baseline_fds}, final {final_fds})",
        final_fds.saturating_sub(baseline_fds)
    );
}

/// Blasts hard TCP `RST` resets during backpressured transfers while healthy
/// checksummed streams share the exact same `epoll` loop and `splice` pipe.
/// Any leftover byte in the shared pipe would immediately corrupt a healthy
/// stream.
#[test]
fn rst_storms_during_backpressure_never_corrupt_shared_splice_pipe() {
    let _shared = PROCESS_LOCK.read().unwrap();

    // Echo backend with small receive buffers so transfers hit real backpressure.
    let backend = TcpListener::bind("127.0.0.1:0").unwrap();
    small_buf(backend.as_raw_fd(), libc::SO_RCVBUF);
    let backend_addr = backend.local_addr().unwrap();
    let stop_backend = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop_backend);
    backend.set_nonblocking(true).unwrap();
    let backend_handle = thread::spawn(move || {
        while !stop_flag.load(Ordering::Relaxed) {
            match backend.accept() {
                Ok((mut conn, _)) => {
                    let _ = conn.set_nonblocking(false);
                    thread::spawn(move || {
                        let mut buf = [0u8; 8192];
                        while let Ok(n) = conn.read(&mut buf) {
                            if n == 0 {
                                break;
                            }
                            if conn.write_all(&buf[..n]).is_err() {
                                break;
                            }
                        }
                    });
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(2));
                }
                Err(_) => break,
            }
        }
    });

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let serving = tcp::serve(
        listener,
        Config::new()
            .max_connections(64)
            .idle(Duration::from_secs(3)),
        move |conn| {
            if let Ok(dest) = TcpStream::connect(backend_addr) {
                small_buf(dest.as_raw_fd(), libc::SO_SNDBUF);
                conn.join(dest);
            }
        },
    )
    .unwrap();

    thread::scope(|scope| {
        // 4 threads blasting abusive RSTs mid-transfer.
        for _ in 0..4 {
            scope.spawn(|| {
                let garbage = vec![0xAAu8; 128 * 1024];
                for _ in 0..20 {
                    if let Ok(mut c) = TcpStream::connect(addr) {
                        abort_on_drop(&c);
                        let _ = c.set_nonblocking(true);
                        let _ = c.write(&garbage);
                        // Drop immediately -> sends hard TCP RST mid-flight.
                    }
                }
            });
        }
        // 4 threads running strict integrity-checked streams concurrently on
        // the exact same `epoll` loop + shared pipe.
        for worker in 0u8..4 {
            scope.spawn(move || {
                for iter in 0u8..12 {
                    let pattern = 0x20u8.wrapping_add(worker * 16 + iter);
                    let payload = vec![pattern; 96 * 1024];
                    let mut c = TcpStream::connect(addr).unwrap();
                    c.set_read_timeout(Some(PATIENCE)).unwrap();
                    let mut writer = c.try_clone().unwrap();
                    let sent = payload.clone();
                    let w = thread::spawn(move || {
                        writer.write_all(&sent).unwrap();
                        writer.shutdown(Shutdown::Write).unwrap();
                    });
                    let mut got = Vec::with_capacity(payload.len());
                    c.read_to_end(&mut got).unwrap();
                    w.join().unwrap();
                    assert_eq!(got.len(), payload.len(), "length mismatch worker {worker} iter {iter}");
                    assert!(
                        got.iter().all(|&b| b == pattern),
                        "byte corruption detected on shared splice pipe (worker {worker} iter {iter})"
                    );
                }
            });
        }
    });

    let stats = serving.drain(Some(PATIENCE));
    assert_eq!(stats.active, 0);
    stop_backend.store(true, Ordering::Relaxed);
    backend_handle.join().unwrap();
}

/// Panics inside the caller's `each` decision function never leak slots,
/// never break `max_connections`, and never hang shutdown.
#[test]
fn panicking_decision_functions_never_leak_slots_or_hang() {
    support::silence_expected_panics();
    let _shared = PROCESS_LOCK.read().unwrap();

    // TCP panic recovery with tight max_connections = 3.
    let tcp_backend = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp_to = tcp_backend.local_addr().unwrap();
    thread::spawn(move || {
        for mut conn in tcp_backend.incoming().flatten() {
            let mut b = [0u8; 4];
            if conn.read_exact(&mut b).is_ok() {
                let _ = conn.write_all(b"GOOD");
            }
        }
    });
    let tcp_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp_addr = tcp_listener.local_addr().unwrap();
    let tcp_serving = tcp::serve(
        tcp_listener,
        Config::new().max_connections(3),
        move |conn| {
            if conn.number() % 2 == 1 {
                panic!(
                    "{}decision panic on tcp {}",
                    support::EXPECTED_PANIC_PREFIX,
                    conn.number()
                );
            }
            conn.join(TcpStream::connect(tcp_to).unwrap());
        },
    )
    .unwrap();

    let mut successes = 0;
    for _ in 0..24 {
        let mut c = TcpStream::connect(tcp_addr).unwrap();
        c.set_read_timeout(Some(PATIENCE)).unwrap();
        let _ = c.write_all(b"ping");
        let mut reply = [0u8; 4];
        if c.read_exact(&mut reply).is_ok() {
            assert_eq!(&reply, b"GOOD");
            successes += 1;
        }
    }
    assert_eq!(successes, 12);
    let tcp_stats = tcp_serving.drain(Some(PATIENCE));
    assert_eq!(tcp_stats.active, 0);

    // UDP panic recovery with tight max_connections = 3.
    let udp_backend = UdpSocket::bind("127.0.0.1:0").unwrap();
    let udp_to = udp_backend.local_addr().unwrap();
    thread::spawn(move || {
        let mut buf = [0u8; 64];
        while let Ok((n, from)) = udp_backend.recv_from(&mut buf) {
            let _ = udp_backend.send_to(&buf[..n].to_ascii_uppercase(), from);
        }
    });
    let udp_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let udp_addr = udp_socket.local_addr().unwrap();
    let udp_serving = udp::serve(
        udp_socket,
        Config::new()
            .max_connections(3)
            .idle(Duration::from_millis(80)),
        move |conn| {
            if conn.first() == b"panic" {
                panic!(
                    "{}decision panic on udp {}",
                    support::EXPECTED_PANIC_PREFIX,
                    conn.number()
                );
            }
            let dest = UdpSocket::bind("127.0.0.1:0").unwrap();
            dest.connect(udp_to).unwrap();
            conn.join(dest);
        },
    )
    .unwrap();

    // Trigger 10 panicking senders first (far exceeding max_connections = 3).
    for _ in 0..10 {
        let s = UdpSocket::bind("127.0.0.1:0").unwrap();
        s.send_to(b"panic", udp_addr).unwrap();
    }
    thread::sleep(Duration::from_millis(50));
    // All 3 slots must still be completely usable (test two waves of 3).
    for _wave in 0..2 {
        for _ in 0..3 {
            let s = UdpSocket::bind("127.0.0.1:0").unwrap();
            s.connect(udp_addr).unwrap();
            s.set_read_timeout(Some(PATIENCE)).unwrap();
            s.send(b"ok").unwrap();
            let mut buf = [0u8; 8];
            let n = s.recv(&mut buf).unwrap();
            assert_eq!(&buf[..n], b"OK");
        }
        thread::sleep(Duration::from_millis(120));
    }
    let udp_stats = udp_serving.drain(Some(PATIENCE));
    assert_eq!(udp_stats.active, 0);
}

/// High short-lived connection churn under a 1-hour idle timeout exercises
/// `Deadlines::compact` and confirms exact accounting.
#[test]
fn high_churn_under_long_idle_keeps_exact_counts() {
    let _shared = PROCESS_LOCK.read().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let (backend, srv) = single_thread_tcp_echo(Arc::clone(&stop));

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let serving = tcp::serve(
        listener,
        Config::new()
            .max_connections(128)
            .idle(Duration::from_secs(3600)),
        move |conn| {
            if let Ok(dest) = TcpStream::connect(backend) {
                conn.join(dest);
            }
        },
    )
    .unwrap();

    let total_ok = Arc::new(AtomicUsize::new(0));
    thread::scope(|scope| {
        for _ in 0..6 {
            let total_ok = Arc::clone(&total_ok);
            scope.spawn(move || {
                for _ in 0..80 {
                    let mut c = TcpStream::connect(addr).unwrap();
                    c.set_read_timeout(Some(PATIENCE)).unwrap();
                    c.write_all(b"churn").unwrap();
                    let mut echo = [0u8; 5];
                    c.read_exact(&mut echo).unwrap();
                    assert_eq!(&echo, b"churn");
                    total_ok.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });

    assert_eq!(total_ok.load(Ordering::Relaxed), 480);
    let stats = serving.drain(Some(PATIENCE));
    assert_eq!(stats.active, 0);
    assert_eq!(stats.accepted, 480);
    assert_eq!(stats.joined, 480);
    assert_eq!(stats.sent, 480 * 5);
    assert_eq!(stats.received, 480 * 5);

    stop.store(true, Ordering::Relaxed);
    srv.join().unwrap();
}

/// Repeatedly drops and drains `Serving` and `Bridge` while traffic hammers
/// them continuously, catching any shutdown race or hang.
#[test]
fn repeated_drop_and_drain_under_fire_never_hang() {
    let _shared = PROCESS_LOCK.read().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let (tcp_backend, tcp_srv) = single_thread_tcp_echo(Arc::clone(&stop));
    let (udp_backend, udp_srv) = single_thread_udp_echo(Arc::clone(&stop));

    for round in 0..10 {
        let tcp_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let tcp_addr = tcp_listener.local_addr().unwrap();
        let cfg = Config::new()
            .max_connections(32)
            .idle(Duration::from_secs(5));
        let tcp_serving = tcp::serve(tcp_listener, cfg.clone(), move |conn| {
            if let Ok(dest) = TcpStream::connect(tcp_backend) {
                conn.join(dest);
            }
        })
        .unwrap();

        let udp_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let udp_addr = udp_socket.local_addr().unwrap();
        let udp_serving = udp::serve(udp_socket, cfg.clone(), move |conn| {
            if let Ok(dest) = UdpSocket::bind("127.0.0.1:0")
                && dest.connect(udp_backend).is_ok()
            {
                conn.join(dest);
            }
        })
        .unwrap();

        let bridge = Bridge::new(cfg).unwrap();
        let (b_tx, _b_rx) = mpsc::channel();
        for _ in 0..4 {
            if let Ok((a, b)) = std::os::unix::net::UnixStream::pair() {
                let b_tx = b_tx.clone();
                let _ = bridge
                    .pair(a, b)
                    .on_end(move |ended| {
                        let _ = b_tx.send(ended);
                    })
                    .join();
            }
        }

        let hammer_stop = Arc::new(AtomicBool::new(false));
        let mut hammers = Vec::new();
        for _ in 0..3 {
            let hammer_stop = Arc::clone(&hammer_stop);
            hammers.push(thread::spawn(move || {
                let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
                let _ = sender.set_nonblocking(true);
                while !hammer_stop.load(Ordering::Relaxed) {
                    if let Ok(mut c) =
                        TcpStream::connect_timeout(&tcp_addr, Duration::from_millis(50))
                    {
                        let _ = c.set_write_timeout(Some(Duration::from_millis(50)));
                        let _ = c.write_all(b"fire");
                    }
                    let _ = sender.send_to(b"fire", udp_addr);
                }
            }));
        }

        thread::sleep(Duration::from_millis(15));
        let started = Instant::now();
        if round % 2 == 0 {
            drop(tcp_serving);
            drop(udp_serving);
            drop(bridge);
        } else {
            let _ = tcp_serving.drain(Some(Duration::from_millis(40)));
            let _ = udp_serving.drain(Some(Duration::from_millis(40)));
            let _ = bridge.drain(Some(Duration::from_millis(40)));
        }
        assert!(started.elapsed() < PATIENCE, "round {round} hung on stop");

        hammer_stop.store(true, Ordering::Relaxed);
        for h in hammers {
            h.join().unwrap();
        }
    }

    stop.store(true, Ordering::Relaxed);
    tcp_srv.join().unwrap();
    udp_srv.join().unwrap();
}

fn rss_kib() -> u64 {
    let status = fs::read_to_string("/proc/self/status").unwrap();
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

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn range(&mut self, bound: u64) -> u64 {
        self.next_u64() % bound
    }
}

/// Deterministic seeded multi-transport chaos test (TCP + UDP + `Bridge`):
/// mixes integrity-checked streams with hard `RST` storms, random
/// `Handle::close`, `max_bytes`/`max_duration`/`idle` expirations, rejected
/// connections, and panicking decision/`on_end` callbacks — proving zero byte
/// corruption, exact active-slot recovery, zero fd leaks, and O(1) threads.
#[test]
#[ignore]
fn seeded_multi_transport_chaos_preserves_all_invariants() {
    use std::os::unix::net::UnixStream;

    support::silence_expected_panics();
    let _exclusive = PROCESS_LOCK.write().unwrap();
    let baseline_fds = open_fds();
    let baseline_threads = thread_count();

    let stop = Arc::new(AtomicBool::new(false));
    let (tcp_backend, tcp_srv) = single_thread_tcp_echo(Arc::clone(&stop));
    let (udp_backend, udp_srv) = single_thread_udp_echo(Arc::clone(&stop));

    let tcp_panics = Arc::new(AtomicUsize::new(0));
    let tcp_panics_hook = Arc::clone(&tcp_panics);
    let tcp_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp_addr = tcp_listener.local_addr().unwrap();
    let tcp_serving = tcp::serve(
        tcp_listener,
        Config::new()
            .max_connections(64)
            .idle(Duration::from_millis(250))
            .on_event(move |ev| {
                if matches!(ev, Event::DecisionPanicked { .. }) {
                    tcp_panics_hook.fetch_add(1, Ordering::Relaxed);
                }
            }),
        move |conn| {
            let id = conn.number();
            // First byte selects: b'I' = integrity-checked healthy stream, b'C' = chaos stream.
            let mut tag = [0u8; 1];
            let mut client = conn.client();
            if client.read_exact(&mut tag).is_err() {
                return;
            }
            if tag[0] == b'I' {
                if let Ok(dest) = TcpStream::connect(tcp_backend) {
                    conn.prepend(tag).join(dest);
                }
                return;
            }
            // Chaos connection: mix panics, rejections, caps, and panicking `on_end`.
            match id % 7 {
                0 => panic!(
                    "{}chaos tcp decision panic #{id}",
                    support::EXPECTED_PANIC_PREFIX
                ),
                1 => {} // drop without joining
                2 => {
                    if let Ok(dest) = TcpStream::connect(tcp_backend) {
                        conn.prepend(tag).max_bytes(512).join(dest);
                    }
                }
                3 => {
                    if let Ok(dest) = TcpStream::connect(tcp_backend) {
                        conn.prepend(tag)
                            .max_duration(Duration::from_millis(40))
                            .join(dest);
                    }
                }
                4 => {
                    if let Ok(dest) = TcpStream::connect(tcp_backend) {
                        conn.prepend(tag)
                            .on_end(move |_| {
                                panic!(
                                    "{}chaos tcp on_end panic #{id}",
                                    support::EXPECTED_PANIC_PREFIX
                                )
                            })
                            .join(dest);
                    }
                }
                _ => {
                    if let Ok(dest) = TcpStream::connect(tcp_backend) {
                        conn.prepend(tag).join(dest);
                    }
                }
            }
        },
    )
    .unwrap();

    let udp_panics = Arc::new(AtomicUsize::new(0));
    let udp_panics_hook = Arc::clone(&udp_panics);
    let udp_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let udp_addr = udp_socket.local_addr().unwrap();
    let udp_serving = udp::serve(
        udp_socket,
        Config::new()
            .max_connections(64)
            .idle(Duration::from_millis(200))
            .on_event(move |ev| {
                if matches!(ev, Event::DecisionPanicked { .. }) {
                    udp_panics_hook.fetch_add(1, Ordering::Relaxed);
                }
            }),
        move |conn| {
            let id = conn.number();
            if conn.first().starts_with(b"PANIC") {
                panic!(
                    "{}chaos udp decision panic #{id}",
                    support::EXPECTED_PANIC_PREFIX
                );
            }
            if conn.first().starts_with(b"DROP") {
                return;
            }
            let Ok(dest) = UdpSocket::bind("127.0.0.1:0") else {
                return;
            };
            if dest.connect(udp_backend).is_err() {
                return;
            }
            if conn.first().starts_with(b"CAP") {
                conn.max_bytes(32)
                    .on_end(move |_| {
                        if id.is_multiple_of(3) {
                            panic!(
                                "{}chaos udp on_end panic #{id}",
                                support::EXPECTED_PANIC_PREFIX
                            );
                        }
                    })
                    .join(dest);
            } else {
                conn.join(dest);
            }
        },
    )
    .unwrap();

    let bridge = Bridge::new(
        Config::new()
            .max_connections(64)
            .idle(Duration::from_millis(250)),
    )
    .unwrap();

    let tcp_handle = tcp_serving.handle();
    let udp_handle = udp_serving.handle();
    let bridge_handle = bridge.handle();
    let chaos_done = Arc::new(AtomicBool::new(false));
    let integrity_tcp_ok = Arc::new(AtomicUsize::new(0));
    let integrity_udp_ok = Arc::new(AtomicUsize::new(0));
    let integrity_bridge_ok = Arc::new(AtomicUsize::new(0));

    thread::scope(|scope| {
        // 1. Integrity-checked TCP streams sharing the loop with chaos traffic.
        for worker in 0u8..3 {
            let ok = Arc::clone(&integrity_tcp_ok);
            scope.spawn(move || {
                let mut rng = Rng::new(0x1111_2222_3333_4444 ^ u64::from(worker));
                for iter in 0u16..40 {
                    let len = 128 + (rng.range(32 * 1024) as usize);
                    let fill =
                        0x21u8.wrapping_add(worker.wrapping_mul(37).wrapping_add(iter as u8));
                    let mut payload = vec![fill; len];
                    payload[0] = b'I';

                    let mut c = TcpStream::connect(tcp_addr).unwrap();
                    c.set_read_timeout(Some(PATIENCE)).unwrap();
                    let mut w = c.try_clone().unwrap();
                    let send_copy = payload.clone();
                    let wt = thread::spawn(move || {
                        let _ = w.write_all(&send_copy);
                        let _ = w.shutdown(Shutdown::Write);
                    });
                    let mut got = Vec::with_capacity(len);
                    let _ = c.read_to_end(&mut got);
                    wt.join().unwrap();
                    // A random `Handle::close` may truncate a stream; every byte
                    // received must still match the exact prefix with zero corruption.
                    assert!(
                        got.len() <= payload.len() && got == payload[..got.len()],
                        "TCP byte corruption detected (worker {worker} iter {iter}, got {} of {})",
                        got.len(),
                        payload.len()
                    );
                    if got.len() == payload.len() {
                        ok.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
        }

        // 2. Chaos TCP attackers (RSTs, slow writers, caps, panics).
        for attacker in 0u64..3 {
            scope.spawn(move || {
                let mut rng = Rng::new(0xCAFE_BABE_0000_0001 ^ attacker);
                let junk = vec![b'C'; 48 * 1024];
                for _ in 0..80 {
                    if let Ok(mut c) = TcpStream::connect(tcp_addr) {
                        let mode = rng.range(4);
                        if mode == 0 {
                            abort_on_drop(&c);
                            let _ = c.set_nonblocking(true);
                            let _ = c.write(&junk);
                        } else if mode == 1 {
                            let _ = c.write_all(&junk[..1024]);
                            let _ = c.shutdown(Shutdown::Write);
                            let _ = c.set_read_timeout(Some(Duration::from_millis(80)));
                            let mut sink = [0u8; 512];
                            let _ = c.read(&mut sink);
                        } else {
                            let _ = c.write_all(b"Cshort");
                            let _ = c.shutdown(Shutdown::Write);
                        }
                    }
                }
            });
        }

        // 3. UDP integrity + chaos senders.
        for worker in 0u64..2 {
            let ok = Arc::clone(&integrity_udp_ok);
            scope.spawn(move || {
                let mut rng = Rng::new(0x5555_AAAA_0000_0001 ^ worker);
                for iter in 0..60u32 {
                    let s = UdpSocket::bind("127.0.0.1:0").unwrap();
                    s.connect(udp_addr).unwrap();
                    s.set_read_timeout(Some(Duration::from_millis(200)))
                        .unwrap();
                    match rng.range(5) {
                        0 => {
                            let _ = s.send(b"PANIC-trigger");
                        }
                        1 => {
                            let _ = s.send(b"DROP-trigger");
                        }
                        2 => {
                            let _ = s.send(b"CAP-0123456789abcdef");
                            let mut buf = [0u8; 64];
                            let _ = s.recv(&mut buf);
                        }
                        _ => {
                            let msg = format!("OK-{worker}-{iter:04}");
                            s.send(msg.as_bytes()).unwrap();
                            let mut buf = [0u8; 64];
                            if let Ok(n) = s.recv(&mut buf) {
                                assert_eq!(&buf[..n], msg.as_bytes(), "UDP corruption");
                                ok.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                    }
                }
            });
        }

        // 4. Bridge integrity + chaos pairs.
        let bridge_ref = &bridge;
        let bridge_ok = Arc::clone(&integrity_bridge_ok);
        scope.spawn(move || {
            let mut rng = Rng::new(0x9999_8888_7777_6666);
            for iter in 0u32..160 {
                let (mut a_peer, a) = UnixStream::pair().unwrap();
                let (b, mut b_peer) = UnixStream::pair().unwrap();
                let mut pair = bridge_ref.pair(a, b);
                let capped = iter.is_multiple_of(5);
                if capped {
                    pair = pair.max_bytes(256);
                }
                if iter.is_multiple_of(11) {
                    pair = pair.on_end(|_| {
                        panic!(
                            "{}chaos bridge on_end panic",
                            support::EXPECTED_PANIC_PREFIX
                        )
                    });
                }
                let Ok(_id) = pair.join() else {
                    continue;
                };
                let len = 64 + (rng.range(4096) as usize);
                let byte = 0x30u8.wrapping_add((iter % 90) as u8);
                let payload = vec![byte; len];
                let _ = a_peer.write_all(&payload);
                let _ = a_peer.shutdown(Shutdown::Write);
                let _ = b_peer.shutdown(Shutdown::Write);
                let _ = b_peer.set_read_timeout(Some(PATIENCE));
                let mut got = Vec::new();
                let _ = b_peer.read_to_end(&mut got);
                assert!(
                    got.len() <= payload.len() && got.iter().all(|&c| c == byte),
                    "Bridge byte corruption on iter {iter}"
                );
                if capped {
                    assert!(got.len() <= 256);
                } else if got.len() == payload.len() {
                    bridge_ok.fetch_add(1, Ordering::Relaxed);
                }
            }
        });

        // 5. Saboteur firing random `Handle::close` against live & stale IDs.
        let done_flag = Arc::clone(&chaos_done);
        let saboteur = scope.spawn(move || {
            let mut rng = Rng::new(0xDEAD_BEEF_1234_5678);
            while !done_flag.load(Ordering::Relaxed) {
                let tcp_max = tcp_handle.stats().accepted.max(1);
                let udp_max = udp_handle.stats().accepted.max(1);
                let br_max = bridge_handle.stats().accepted.max(1);
                // Mostly target high IDs so healthy streams make strong progress while
                // still exercising live and in-flight evictions.
                if rng.range(4) == 0 {
                    tcp_handle.close(1 + rng.range(tcp_max + 4));
                }
                if rng.range(4) == 0 {
                    udp_handle.close(1 + rng.range(udp_max + 4));
                }
                if rng.range(4) == 0 {
                    bridge_handle.close(1 + rng.range(br_max + 4));
                }
                thread::sleep(Duration::from_millis(3));
            }
        });

        // Wait briefly so saboteur fires during active workers, then stop it when
        // scoped traffic threads finish (we stop it right after joining traffic).
        thread::sleep(Duration::from_millis(10));
        // Signal saboteur once the heavy traffic loops finish via a monitor:
        // keep it running ~120ms so it overlaps the bulk of the chaos wave.
        thread::sleep(Duration::from_millis(120));
        chaos_done.store(true, Ordering::Relaxed);
        saboteur.join().unwrap();
    });

    let peak_threads = thread_count();
    assert!(
        peak_threads.saturating_sub(baseline_threads) < 64,
        "thread count exploded under chaos: baseline={baseline_threads}, peak={peak_threads}"
    );
    assert!(integrity_tcp_ok.load(Ordering::Relaxed) > 0);
    assert!(integrity_udp_ok.load(Ordering::Relaxed) > 0);
    assert!(integrity_bridge_ok.load(Ordering::Relaxed) > 0);
    assert!(tcp_panics.load(Ordering::Relaxed) > 0);
    assert!(udp_panics.load(Ordering::Relaxed) > 0);

    let tcp_stats = tcp_serving.drain(Some(Duration::from_secs(2)));
    let udp_stats = udp_serving.drain(Some(Duration::from_secs(2)));
    let bridge_stats = bridge.drain(Some(Duration::from_secs(2)));
    assert_eq!(tcp_stats.active, 0);
    assert_eq!(udp_stats.active, 0);
    assert_eq!(bridge_stats.active, 0);
    assert!(tcp_stats.joined <= tcp_stats.accepted);
    assert!(udp_stats.joined <= udp_stats.accepted);
    assert!(bridge_stats.joined <= bridge_stats.accepted);

    stop.store(true, Ordering::Relaxed);
    tcp_srv.join().unwrap();
    udp_srv.join().unwrap();

    let final_fds = open_fds();
    assert_eq!(
        final_fds, baseline_fds,
        "chaos leaked fds (baseline={baseline_fds}, final={final_fds})"
    );
}

/// Sustained high-churn soak across TCP (3,000 connections under a 1-hour idle
/// timeout hammering `Deadlines::compact`), UDP (1,200 expiring sessions), and
/// `Bridge` (2,000 pairs) verifying exact byte accounting, zero fd drift, O(1)
/// threads, and bounded RSS growth.
#[test]
#[ignore]
fn sustained_churn_soak_keeps_zero_fd_drift_and_bounded_rss() {
    use std::os::unix::net::UnixStream;

    let _exclusive = PROCESS_LOCK.write().unwrap();
    let baseline_fds = open_fds();
    let baseline_threads = thread_count();
    let rss_before = rss_kib();

    let stop = Arc::new(AtomicBool::new(false));
    let (tcp_backend, tcp_srv) = single_thread_tcp_echo(Arc::clone(&stop));
    let (udp_backend, udp_srv) = single_thread_udp_echo(Arc::clone(&stop));

    let tcp_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp_addr = tcp_listener.local_addr().unwrap();
    let tcp_serving = tcp::serve(
        tcp_listener,
        Config::new()
            .max_connections(256)
            .idle(Duration::from_secs(3600)),
        move |conn| {
            if let Ok(dest) = TcpStream::connect(tcp_backend) {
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
            .max_connections(256)
            .idle(Duration::from_millis(60)),
        move |conn| {
            if let Ok(dest) = UdpSocket::bind("127.0.0.1:0")
                && dest.connect(udp_backend).is_ok()
            {
                conn.join(dest);
            }
        },
    )
    .unwrap();

    let bridge = Bridge::new(
        Config::new()
            .max_connections(256)
            .idle(Duration::from_secs(3600)),
    )
    .unwrap();

    let tcp_total = 3_000usize;
    let udp_total = 1_200usize;
    let bridge_total = 2_000usize;
    let bridge_bytes = Arc::new(AtomicU64::new(0));

    thread::scope(|scope| {
        // TCP soak: 6 threads x 500 = 3,000 connections.
        for _ in 0..6 {
            scope.spawn(|| {
                let msg = b"soak-tcp-16bytes";
                let mut reply = [0u8; 16];
                for _ in 0..(tcp_total / 6) {
                    let mut c = TcpStream::connect(tcp_addr).unwrap();
                    c.set_read_timeout(Some(PATIENCE)).unwrap();
                    c.write_all(msg).unwrap();
                    c.read_exact(&mut reply).unwrap();
                    assert_eq!(&reply, msg);
                }
            });
        }

        // UDP soak: 6 waves x 200 = 1,200 distinct sessions expiring cleanly on 60ms idle.
        let udp_handle = udp_serving.handle();
        scope.spawn(move || {
            let mut buf = [0u8; 32];
            for wave in 0..6 {
                // Keep all 200 sockets alive during the wave so the OS cannot
                // recycle an ephemeral port onto an still-open UDP session.
                let mut sockets = Vec::with_capacity(udp_total / 6);
                for i in 0..(udp_total / 6) {
                    let s = UdpSocket::bind("127.0.0.1:0").unwrap();
                    s.connect(udp_addr).unwrap();
                    s.set_read_timeout(Some(PATIENCE)).unwrap();
                    let msg = format!("u-{wave}-{i:03}");
                    s.send(msg.as_bytes()).unwrap();
                    let n = s.recv(&mut buf).unwrap();
                    assert_eq!(&buf[..n], msg.as_bytes());
                    sockets.push(s);
                }
                drop(sockets);
                let deadline = Instant::now() + PATIENCE;
                while udp_handle.stats().active > 0 && Instant::now() < deadline {
                    thread::sleep(Duration::from_millis(10));
                }
                assert_eq!(udp_handle.stats().active, 0);
            }
        });

        // Bridge soak: 4 threads x 500 = 2,000 UnixStream pairs.
        let bridge_ref = &bridge;
        for _ in 0..4 {
            let bytes = Arc::clone(&bridge_bytes);
            scope.spawn(move || {
                let msg = b"bridge-soak-payload-24b!";
                let mut got = Vec::with_capacity(24);
                for _ in 0..(bridge_total / 4) {
                    let (mut a_peer, mut a) = UnixStream::pair().unwrap();
                    let (mut b, mut b_peer) = UnixStream::pair().unwrap();
                    loop {
                        match bridge_ref.join(a, b) {
                            Ok(_) => break,
                            Err(err) => {
                                (a, b) = err.into_streams();
                                thread::yield_now();
                            }
                        }
                    }
                    a_peer.write_all(msg).unwrap();
                    a_peer.shutdown(Shutdown::Write).unwrap();
                    b_peer.shutdown(Shutdown::Write).unwrap();
                    got.clear();
                    b_peer.read_to_end(&mut got).unwrap();
                    assert_eq!(got, msg);
                    bytes.fetch_add(msg.len() as u64, Ordering::Relaxed);
                }
            });
        }
    });

    let peak_threads = thread_count();
    let tcp_stats = tcp_serving.drain(Some(PATIENCE));
    let udp_stats = udp_serving.drain(Some(PATIENCE));
    let bridge_stats = bridge.drain(Some(PATIENCE));

    assert_eq!(tcp_stats.active, 0);
    assert_eq!(tcp_stats.accepted, tcp_total as u64);
    assert_eq!(tcp_stats.joined, tcp_total as u64);
    assert_eq!(tcp_stats.sent, (tcp_total * 16) as u64);
    assert_eq!(tcp_stats.received, (tcp_total * 16) as u64);

    assert_eq!(udp_stats.active, 0);
    assert_eq!(udp_stats.accepted, udp_total as u64);
    assert_eq!(udp_stats.joined, udp_total as u64);

    assert_eq!(bridge_stats.active, 0);
    assert_eq!(bridge_stats.accepted, bridge_total as u64);
    assert_eq!(bridge_stats.joined, bridge_total as u64);
    assert_eq!(bridge_stats.sent, bridge_bytes.load(Ordering::Relaxed));

    stop.store(true, Ordering::Relaxed);
    tcp_srv.join().unwrap();
    udp_srv.join().unwrap();

    let final_fds = open_fds();
    let rss_after = rss_kib();
    let rss_growth = rss_after.saturating_sub(rss_before);
    println!(
        "[soak] 6,200 sessions (3000 TCP + 1200 UDP + 2000 Bridge): threads +{}, RSS +{} KiB, fds {} -> {}",
        peak_threads.saturating_sub(baseline_threads),
        rss_growth,
        baseline_fds,
        final_fds
    );
    assert_eq!(
        final_fds, baseline_fds,
        "soak leaked fds (baseline={baseline_fds}, final={final_fds})"
    );
    assert!(
        peak_threads.saturating_sub(baseline_threads) < 64,
        "soak thread growth too high: baseline={baseline_threads}, peak={peak_threads}"
    );
    assert!(
        rss_growth < 32 * 1024,
        "soak RSS grew unexpectedly: +{rss_growth} KiB (before={rss_before}, after={rss_after})"
    );
}
