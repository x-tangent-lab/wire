//! Adversarial robustness tests that deliberately try to break `wire`:
//! thread/fd accounting under hundreds of live connections, hard TCP `RST`
//! storms during backpressure on the shared `splice(2)` pipe, panics inside
//! callers' decision functions, high connection churn under long idle
//! timeouts, and repeated `drop`/`drain` under continuous load.

use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::os::fd::AsRawFd;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, RwLock, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use wire::{Bridge, Config, tcp, udp};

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
        let mut conns: Vec<(TcpStream, Vec<u8>)> = Vec::new();
        let mut buf = [0u8; 8192];
        while !stop.load(Ordering::Relaxed) {
            while let Ok((stream, _)) = listener.accept() {
                let _ = stream.set_nonblocking(true);
                conns.push((stream, Vec::new()));
            }
            let mut progressed = false;
            conns.retain_mut(|(stream, out)| {
                loop {
                    match stream.read(&mut buf) {
                        Ok(0) => return false,
                        Ok(n) => {
                            out.extend_from_slice(&buf[..n]);
                            progressed = true;
                        }
                        Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                        Err(_) => return false,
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
                panic!("intentional decision panic on tcp {}", conn.number());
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
                panic!("intentional decision panic on udp {}", conn.number());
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
