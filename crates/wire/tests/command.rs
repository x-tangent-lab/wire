//! The `wire` command, run as a user runs it: what it prints for each
//! connection, what it refuses to serve, its `clic` flags and config formats,
//! and how it shuts down cleanly.

use std::fs;
use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::process::Command;
use std::sync::mpsc;
use std::thread;

use support::SocketDir;
use trial::Trial;

mod support;
mod trial;

fn sock_dir(name: &str) -> SocketDir {
    SocketDir::new("cmd", name)
}

/// Starts the command on a TOML file that holds this text, followed by extra
/// CLI arguments.
fn start(name: &str, text: &str, args: &[&str]) -> Trial {
    let file = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("command-{}-{name}.toml", std::process::id()));
    fs::write(&file, text).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_wire"));
    trial::start(command.arg("-c").arg(&file).args(args)).unwrap()
}

/// A TCP server that sends back in upper case the first bytes that its
/// first connection sends, and one byte more, so that the two ways carry
/// different amounts. It listens no more once that is done.
fn shout_once() -> (SocketAddr, thread::JoinHandle<()>) {
    use std::os::fd::AsRawFd;

    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = server.local_addr().unwrap();
    let serving = thread::spawn(move || {
        let (mut connection, _) = server.accept().unwrap();
        // Take the listener out of TCP_LISTEN immediately so a sibling test's
        // concurrent fork/exec cannot keep accepting connections briefly on an
        // inherited CLOEXEC fd after `drop(server)`.
        // SAFETY: `server` is a valid listening socket fd owned by this thread.
        unsafe {
            libc::shutdown(server.as_raw_fd(), libc::SHUT_RDWR);
        }
        drop(server);
        let mut bytes = [0u8; 16];
        let count = connection.read(&mut bytes).unwrap();
        connection
            .write_all(&bytes[..count].to_ascii_uppercase())
            .unwrap();
        connection.write_all(b"!").unwrap();
    });
    (address, serving)
}

/// Sends `ping` over TCP, finishes sending, and returns all that comes
/// back.
fn ping(to: &str) -> String {
    let mut client = TcpStream::connect(to).unwrap();
    client.write_all(b"ping").unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    let mut answer = String::new();
    client.read_to_string(&mut answer).unwrap();
    answer
}

/// The command says where it listens, which a file may leave to the system,
/// then when each connection is joined to the other address, and what it
/// carried each way when it ends. A connection that finds nothing at the
/// other address is said too. The other address may be a name, which is
/// looked up for each connection, and each of its addresses is tried. CLI
/// overrides merge on top of `-c` files.
#[test]
fn it_says_where_it_listens_and_what_each_connection_carried() {
    let (to, serving) = shout_once();
    // A name that leads to this machine, over IPv6 first on many of them,
    // where this server does not listen.
    let to = format!("localhost:{}", to.port());
    let file = "[forwards.web]\nlisten = \"127.0.0.1:0\"\nto = \"127.0.0.1:9\"\n";
    let forward = start("carried", file, &[&format!("--forwards.web.to={to}")]);
    let line = || forward.line().expect("a line");

    let listening = line();
    let from = listening.strip_prefix("listening on ").expect("where");
    assert_ne!(from.parse::<SocketAddr>().unwrap().port(), 0);

    assert_eq!(ping(from), "PING!");
    assert_eq!(line(), format!("{from} 1 joined"));
    assert_eq!(line(), format!("{from} 1 ended sent 4 received 5"));

    // Nothing listens at the other address any more.
    serving.join().unwrap();
    let mut client = TcpStream::connect(from).unwrap();
    assert_eq!(client.read(&mut [0u8; 8]).unwrap_or(0), 0);
    let got = line();
    assert!(
        got.starts_with(&format!("{from} 2 unreachable: ")),
        "expected unreachable line, got: {got:?}"
    );
}

/// One description names several forwards, of TCP and of UDP, each under a
/// name. Each line says which one it is about, by the address it listens on.
/// For UDP, a connection is all that one sender writes: it is joined at the
/// sender's first datagram, and ends once it has been quiet for the time of
/// the file.
#[test]
fn it_serves_every_forward_of_its_file_and_tells_them_apart() {
    let (to, _serving) = shout_once();
    // A server that sends back each datagram in upper case, and one byte
    // more.
    let server = UdpSocket::bind("127.0.0.1:0").unwrap();
    let datagrams_to = server.local_addr().unwrap();
    thread::spawn(move || {
        let mut bytes = [0u8; 16];
        while let Ok((count, from)) = server.recv_from(&mut bytes) {
            let mut answer = bytes[..count].to_ascii_uppercase();
            answer.push(b'!');
            let _ = server.send_to(&answer, from);
        }
    });
    let file = format!(
        "[forwards.tcp]\nlisten = \"127.0.0.1:0\"\nto = \"{to}\"\n\n\
         [forwards.udp]\nlisten = \"127.0.0.1:0\"\nto = \"{datagrams_to}\"\n\
         protocol = \"udp\"\nidle = \"600ms\"\n"
    );
    let forward = start("several", &file, &[]);
    let line = || forward.line().expect("a line");

    // In the order of their names.
    let (first, second) = (line(), line());
    let from = first.strip_prefix("listening on ").expect("where");
    let datagrams = second.strip_prefix("listening on ").expect("where");
    let datagrams_from = datagrams.strip_suffix("/udp").expect("which protocol");

    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    sender.connect(datagrams_from).unwrap();
    for _ in 0..2 {
        sender.send(b"ping").unwrap();
        let mut answer = [0u8; 16];
        let count = sender.recv(&mut answer).unwrap();
        assert_eq!(&answer[..count], b"PING!");
    }
    assert_eq!(line(), format!("{datagrams} 1 joined"));
    let ended = line();
    if ended != format!("{datagrams} 1 ended sent 8 received 10") {
        let next1 = forward.line();
        let next2 = forward.line();
        panic!(
            "unexpected udp line for sender {:?} -> {datagrams}: got={ended:?} next1={next1:?} next2={next2:?}",
            sender.local_addr()
        );
    }

    assert_eq!(ping(from), "PING!");
    assert_eq!(line(), format!("{from} 1 joined"));
    assert_eq!(line(), format!("{from} 1 ended sent 4 received 5"));
}

/// JSON config files, bare `key=value` overrides, `--unset`, built-in
/// `--help`/`--print-config` meta-flags, and exit code 2 on CLI usage errors
/// all work via `clic` 2.0.
#[test]
fn supports_json_config_unset_bare_overrides_and_meta_flags() {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let json = dir.join(format!("command-meta-{}.json", std::process::id()));
    fs::write(
        &json,
        r#"{
            "forwards": {
                "old": { "listen": "127.0.0.1:0", "to": "127.0.0.1:9" },
                "web": { "listen": "127.0.0.1:0", "to": "127.0.0.1:9" }
            }
        }"#,
    )
    .unwrap();

    // `--print-config` with `--unset` and bare override exits 0 and shows provenance.
    let output = Command::new(env!("CARGO_BIN_EXE_wire"))
        .arg("-c")
        .arg(&json)
        .args(["--unset", "forwards.old", "forwards.web.to=127.0.0.1:8080"])
        .arg("--print-config")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    let printed = String::from_utf8(output.stdout).unwrap();
    assert!(!printed.contains("[forwards.old]"), "{printed}");
    assert!(printed.contains("[forwards.web]"), "{printed}");
    assert!(printed.contains("127.0.0.1:8080"), "{printed}");
    assert!(printed.contains("protocol = \"tcp\""), "{printed}");

    // `--help` exits 0.
    let help = Command::new(env!("CARGO_BIN_EXE_wire"))
        .arg("--help")
        .output()
        .unwrap();
    assert_eq!(help.status.code(), Some(0));
    assert!(
        String::from_utf8(help.stdout)
            .unwrap()
            .contains("--forwards")
    );

    // Unknown CLI option exits 2 (usage error).
    let bad = Command::new(env!("CARGO_BIN_EXE_wire"))
        .arg("--no-such-flag")
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(2));
    assert!(
        String::from_utf8(bad.stderr)
            .unwrap()
            .contains("--no-such-flag")
    );
}

/// A key that the description does not have, a destination that names no
/// port (including an unbracketed IPv6 literal), a malformed `listen`, a key
/// of the other protocol, a description with no forward, forwards given as a
/// list, and an address that is taken each end the command before anything
/// is served or created on disk.
#[test]
fn a_file_that_is_wrong_serves_nothing_and_says_what_is_wrong() {
    let holder = TcpListener::bind("127.0.0.1:0").unwrap();
    let taken = holder.local_addr().unwrap();
    let free = "[forwards.free]\nlisten = \"127.0.0.1:0\"";
    let to = "to = \"127.0.0.1:9\"";
    let folder = sock_dir("bad");
    let never_created = folder.join("never.sock");
    let held_file = folder.join("held.txt");
    fs::write(&held_file, "not a socket").unwrap();

    for (name, text, said) in [
        ("key", format!("{free}\n{to}\nmax = 3\n"), "`max`"),
        ("none", "[forwards]\n".to_owned(), "must not be empty"),
        (
            "listed",
            format!("[[forwards]]\nlisten = \"127.0.0.1:0\"\n{to}\n"),
            "a table with a name",
        ),
        (
            "port",
            format!("{free}\nto = \"example.com\"\n"),
            "`to` is `example.com`",
        ),
        (
            "ipv6-no-port",
            format!("{free}\nto = \"::1\"\n"),
            "`to` is `::1`",
        ),
        (
            "bad-listen",
            format!(
                "[forwards.a]\nlisten = \"./command-never-created.sock\"\n{to}\n\n\
                 [forwards.b]\nlisten = \"not-an-address\"\n{to}\n"
            ),
            "`forwards.b`: `listen` is `not-an-address`",
        ),
        (
            "protocol",
            format!("{free}\n{to}\nprotocol = \"sctp\"\n"),
            "`sctp`",
        ),
        (
            "connect",
            format!("{free}\n{to}\nprotocol = \"udp\"\nconnect_limit = \"1s\"\n"),
            "`connect_limit` is for TCP",
        ),
        (
            "keepalive-udp",
            format!("{free}\n{to}\nprotocol = \"udp\"\nkeepalive = \"30s\"\n"),
            "`keepalive` is for TCP",
        ),
        (
            "workers-unix",
            format!("[forwards.u]\nlisten = \"./command-never-created.sock\"\n{to}\nworkers = 2\n"),
            "`workers` greater than 1",
        ),
        (
            "source-unix",
            format!("{free}\nto = \"/tmp/a.sock\"\nsource = \"127.0.0.2\"\n"),
            "`source` requires a TCP or UDP destination",
        ),
        (
            "mode-tcp",
            format!("{free}\n{to}\nmode = \"0660\"\n"),
            "`mode` is only for a Unix listening socket",
        ),
        (
            "mode-bad-octal",
            format!(
                "[forwards.u]\nlisten = \"./command-never-created.sock\"\n{to}\nmode = \"0888\"\n"
            ),
            "not a valid octal mode",
        ),
        (
            "mode-overflow",
            format!(
                "[forwards.u]\nlisten = \"./command-never-created.sock\"\n{to}\nmode = \"1777\"\n"
            ),
            "exceeds 0777",
        ),
        (
            "vsock-udp",
            format!("{free}\nto = \"vsock://1:9000\"\nprotocol = \"udp\"\n"),
            if cfg!(target_os = "linux") {
                "vsock socket carries a stream"
            } else {
                "only supported on Linux"
            },
        ),
        (
            "vsock-to-any",
            format!("{free}\nto = \"vsock://any:0\"\n"),
            if cfg!(target_os = "linux") {
                "concrete vsock CID and port"
            } else {
                "only supported on Linux"
            },
        ),
        (
            "taken",
            format!(
                "[forwards.a]\nlisten = \"{}\"\n{to}\n\n\
                 [forwards.taken]\nlisten = \"{taken}\"\n{to}\n",
                never_created.display()
            ),
            &taken.to_string(),
        ),
        // Datagrams, toward the path of a Unix socket.
        (
            "stream",
            format!("{free}\nto = \"/tmp/a.sock\"\nprotocol = \"udp\"\n"),
            "carries a stream",
        ),
        // A path where something is that is no socket: a regular file.
        (
            "held",
            format!(
                "[forwards.held]\nlisten = \"{}\"\n{to}\n",
                held_file.display()
            ),
            "held.txt: ",
        ),
    ] {
        let forward = start(name, &text, &[]);
        assert_eq!(forward.line(), None, "{name}");
        let (status, complaint) = forward.ended().expect("the command ends");
        assert_eq!(status, Some(1), "{name}");
        assert!(complaint.contains(said), "{name}: {complaint}");
    }
    assert!(
        !never_created.exists(),
        "failed startup must not leave a Unix socket behind"
    );
}

/// Either end of a forward may be a Unix socket, which the file names by
/// its path. A path that does not start at the root starts at the folder of
/// the file. A socket left after a `SIGKILL` is replaced by the next run.
#[test]
fn either_end_of_a_forward_may_be_a_unix_socket() {
    let folder = sock_dir("unix");
    let (inside, outside) = (folder.join("in.sock"), folder.join("out.sock"));

    let (to, _serving) = shout_once();
    // The same server, on a Unix socket.
    let server = UnixListener::bind(&outside).unwrap();
    thread::spawn(move || {
        let (mut connection, _) = server.accept().unwrap();
        let mut bytes = [0u8; 16];
        let count = connection.read(&mut bytes).unwrap();
        let mut answer = bytes[..count].to_ascii_uppercase();
        answer.push(b'!');
        connection.write_all(&answer).unwrap();
    });
    let file = folder.join("forward.toml");
    let text = format!(
        "[forwards.in]\nlisten = \"./in.sock\"\nto = \"{to}\"\nmode = \"0660\"\n\n\
         [forwards.out]\nlisten = \"127.0.0.1:0\"\nto = \"./out.sock\"\n"
    );
    fs::write(&file, text).unwrap();
    let start = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_wire"));
        trial::start(command.arg("-c").arg(&file)).unwrap()
    };
    let forward = start();
    let line = || forward.line().expect("a line");

    let (from, other) = (inside.display().to_string(), line());
    let other = other
        .strip_prefix("listening on ")
        .expect("where")
        .to_owned();
    assert_eq!(other, from);
    let listening = line();
    let from_tcp = listening.strip_prefix("listening on ").expect("where");

    // Verify initial Unix socket permissions and in-place SIGHUP chmod.
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let meta = fs::symlink_metadata(&inside).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o660);
        let ino_before = meta.ino();

        fs::write(
            &file,
            format!(
                "[forwards.in]\nlisten = \"./in.sock\"\nto = \"{to}\"\nmode = \"0600\"\n\n\
                 [forwards.out]\nlisten = \"127.0.0.1:0\"\nto = \"./out.sock\"\n"
            ),
        )
        .unwrap();
        forward.reload();
        assert_eq!(line(), "reloaded");
        let after = fs::symlink_metadata(&inside).unwrap();
        assert_eq!(after.permissions().mode() & 0o777, 0o600);
        assert_eq!(after.ino(), ino_before, "SIGHUP chmod should not rebind");
    }

    let mut client = UnixStream::connect(&inside).unwrap();
    client.write_all(b"ping").unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    let mut answer = String::new();
    client.read_to_string(&mut answer).unwrap();
    assert_eq!(answer, "PING!");
    assert_eq!(line(), format!("{from} 1 joined"));
    assert_eq!(line(), format!("{from} 1 ended sent 4 received 5"));

    assert_eq!(ping(from_tcp), "PING!");
    assert_eq!(line(), format!("{from_tcp} 1 joined"));
    assert_eq!(line(), format!("{from_tcp} 1 ended sent 4 received 5"));

    // Killed with SIGKILL, it leaves its socket; the next run replaces it.
    drop(forward);
    assert!(inside.exists());
    let again = start();
    assert_eq!(again.line(), Some(format!("listening on {from}")));
}

/// On `SIGTERM`, the command ends every active connection, prints its final
/// byte counts, removes Unix socket files it created, and exits with 0.
#[test]
fn sigterm_ends_connections_removes_sockets_and_exits_zero() {
    let folder = sock_dir("sigterm");
    let sock = folder.join("in.sock");

    // Server that reads one message, replies, and holds the connection open.
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let to = server.local_addr().unwrap();
    thread::spawn(move || {
        let (mut connection, _) = server.accept().unwrap();
        let mut buf = [0u8; 4];
        connection.read_exact(&mut buf).unwrap();
        connection.write_all(b"PONG!").unwrap();
        let _ = connection.read_to_end(&mut Vec::new());
    });

    let file = folder.join("forward.toml");
    let text = format!("[forwards.in]\nlisten = \"./in.sock\"\nto = \"{to}\"\n");
    fs::write(&file, text).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_wire"));
    let forward = trial::start(command.arg("-c").arg(&file)).unwrap();

    let from = sock.display().to_string();
    assert_eq!(forward.line(), Some(format!("listening on {from}")));

    let mut client = UnixStream::connect(&sock).unwrap();
    client.write_all(b"ping").unwrap();
    let mut reply = [0u8; 5];
    client.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"PONG!");
    assert_eq!(forward.line(), Some(format!("{from} 1 joined")));

    forward.terminate();

    assert_eq!(
        forward.line(),
        Some(format!("{from} 1 ended sent 4 received 5"))
    );
    assert_eq!(forward.line(), None);
    let (status, complaint) = forward.ended().expect("command exits cleanly");
    assert_eq!(status, Some(0), "{complaint}");
    assert!(complaint.is_empty(), "{complaint}");
    assert!(
        !sock.exists(),
        "Unix socket should be removed on clean stop"
    );
    assert!(matches!(client.read(&mut [0u8; 8]), Ok(0) | Err(_)));
}

/// `--format json`, `-q`/`--quiet`, `workers`, `source`, `keepalive`,
/// `max_bytes`, and `--drain` all work from the CLI.
#[test]
fn json_format_quiet_workers_source_limits_and_drain() {
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let to = server.local_addr().unwrap();
    let (peer_tx, peer_rx) = mpsc::channel();
    thread::spawn(move || {
        for conn in server.incoming().flatten() {
            let peer_tx = peer_tx.clone();
            thread::spawn(move || {
                let _ = peer_tx.send(conn.peer_addr().unwrap().ip());
                let mut conn = conn;
                let mut buf = [0u8; 64];
                while let Ok(n) = conn.read(&mut buf) {
                    if n == 0 {
                        break;
                    }
                    if conn.write_all(&buf[..n].to_ascii_uppercase()).is_err() {
                        break;
                    }
                }
            });
        }
    });

    // 1. JSON format + workers=2 + source + keepalive + max_bytes + --drain.
    let source_ip = support::ALT_LOOPBACK_STR;
    let file = format!(
        "[forwards.web]\nlisten = \"127.0.0.1:0\"\nto = \"{to}\"\n\
         workers = 2\nsource = \"{source_ip}\"\nkeepalive = \"30s\"\nmax_bytes = 8\n"
    );
    let forward = start("json", &file, &["--format", "json", "--drain", "2s"]);
    let listening = forward.line().expect("listening json");
    assert!(listening.contains(r#""event":"listening""#), "{listening}");
    let place = listening
        .split(r#""place":""#)
        .nth(1)
        .unwrap()
        .split('"')
        .next()
        .unwrap()
        .to_owned();

    let mut client = TcpStream::connect(&place).unwrap();
    client.write_all(b"ping").unwrap();
    let mut reply = [0u8; 4];
    client.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"PING");
    assert_eq!(
        peer_rx.recv().unwrap(),
        std::net::IpAddr::V4(support::ALT_LOOPBACK.into())
    );
    let joined = forward.line().expect("joined json");
    assert!(joined.contains(r#""event":"joined""#), "{joined}");
    let ended = forward.line().expect("ended json");
    assert!(
        ended.contains(r#""event":"ended""#)
            && ended.contains(r#""sent":4"#)
            && ended.contains(r#""received":4"#),
        "{ended}"
    );

    forward.terminate();
    let (status, complaint) = forward.ended().expect("exits cleanly on drain");
    assert_eq!(status, Some(0), "{complaint}");

    // 2. `-q` suppresses all stdout lines while forwarding still works.
    let quiet_server = TcpListener::bind("127.0.0.1:0").unwrap();
    let quiet_to = quiet_server.local_addr().unwrap();
    thread::spawn(move || {
        let (mut c, _) = quiet_server.accept().unwrap();
        let mut b = [0u8; 4];
        c.read_exact(&mut b).unwrap();
        c.write_all(b"OK!!").unwrap();
    });
    let fixed_addr = free_addr();
    let qfile = format!("[forwards.q]\nlisten = \"{fixed_addr}\"\nto = \"{quiet_to}\"\n");
    let qforward = start("quiet", &qfile, &["-q"]);
    let mut client = loop {
        match TcpStream::connect(fixed_addr) {
            Ok(c) => break c,
            Err(_) => thread::sleep(std::time::Duration::from_millis(10)),
        }
    };
    client.write_all(b"ping").unwrap();
    let mut got = [0u8; 4];
    client.read_exact(&mut got).unwrap();
    assert_eq!(&got, b"OK!!");
    qforward.terminate();
    assert_eq!(qforward.line(), None);
    assert_eq!(qforward.ended().unwrap().0, Some(0));
}

/// A simple tagged TCP echo server replying `<tag>:<payload>`.
fn tagged_server(tag: &'static str) -> SocketAddr {
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = server.local_addr().unwrap();
    thread::spawn(move || {
        for stream in server.incoming().flatten() {
            thread::spawn(move || {
                let mut stream = stream;
                let mut got = String::new();
                if stream.read_to_string(&mut got).is_ok() {
                    let _ = stream.write_all(format!("{tag}:{got}").as_bytes());
                }
            });
        }
    });
    addr
}

/// Reserves a free loopback address (on Linux, a unique `127.0.1.x` IP so
/// parallel tests binding `127.0.0.1:0` cannot steal the port before `wire`
/// binds it; on macOS, `127.0.0.1`).
/// Calls `shutdown(SHUT_RDWR)` before dropping so a sibling test's concurrent
/// `fork`/`exec` cannot briefly keep the probe listening on an inherited fd.
fn free_addr() -> SocketAddr {
    use std::os::fd::AsRawFd;
    #[cfg(target_os = "linux")]
    let ip = {
        use std::sync::atomic::{AtomicU8, Ordering};
        static OCTET: AtomicU8 = AtomicU8::new(10);
        [127, 0, 1, OCTET.fetch_add(1, Ordering::Relaxed)]
    };
    #[cfg(not(target_os = "linux"))]
    let ip = [127, 0, 0, 1];
    let probe = TcpListener::bind(SocketAddr::from((ip, 0))).unwrap();
    let addr = probe.local_addr().unwrap();
    // SAFETY: `probe` is a valid listening socket fd owned by this function.
    unsafe {
        libc::shutdown(probe.as_raw_fd(), libc::SHUT_RDWR);
    }
    addr
}

/// `SIGHUP` reloads `-c` config files: hot-swaps targets with zero listener
/// downtime, adds new forwards, drops removed ones, and keeps running if the
/// edited config is invalid.
#[test]
fn sighup_reloads_config_file_and_survives_invalid_reload() {
    let backend_a = tagged_server("A");
    let backend_b = tagged_server("B");
    let web_addr = free_addr();
    let drop_addr = free_addr();
    let extra_addr = free_addr();

    let file = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("command-sighup-{}.toml", std::process::id()));
    fs::write(
        &file,
        format!(
            "[forwards.dropme]\nlisten = \"{drop_addr}\"\nto = \"{backend_a}\"\n\n\
             [forwards.web]\nlisten = \"{web_addr}\"\nto = \"{backend_a}\"\n"
        ),
    )
    .unwrap();

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wire"));
    let forward = trial::start(cmd.arg("-c").arg(&file)).unwrap();
    assert_eq!(forward.line(), Some(format!("listening on {drop_addr}")));
    assert_eq!(forward.line(), Some(format!("listening on {web_addr}")));

    assert_eq!(ping(&web_addr.to_string()), "A:ping");
    let _ = forward.line(); // joined
    let _ = forward.line(); // ended
    assert_eq!(ping(&drop_addr.to_string()), "A:ping");
    let _ = forward.line();
    let _ = forward.line();

    // Update config: hot-swap `web` -> backend_b, drop `dropme`, add `extra`.
    fs::write(
        &file,
        format!(
            "[forwards.extra]\nlisten = \"{extra_addr}\"\nto = \"{backend_b}\"\n\n\
             [forwards.web]\nlisten = \"{web_addr}\"\nto = \"{backend_b}\"\n"
        ),
    )
    .unwrap();
    forward.reload();
    assert_eq!(forward.line(), Some(format!("listening on {extra_addr}")));
    assert_eq!(forward.line(), Some("reloaded".to_owned()));

    assert_eq!(ping(&web_addr.to_string()), "B:ping");
    let _ = forward.line();
    let _ = forward.line();
    assert_eq!(ping(&extra_addr.to_string()), "B:ping");
    let _ = forward.line();
    let _ = forward.line();
    assert_eq!(
        TcpStream::connect(drop_addr).unwrap_err().kind(),
        std::io::ErrorKind::ConnectionRefused
    );

    // Corrupt config file and send SIGHUP: running forwards stay alive.
    fs::write(&file, "[forwards.broken\n").unwrap();
    forward.reload();
    thread::sleep(std::time::Duration::from_millis(80));
    assert_eq!(ping(&web_addr.to_string()), "B:ping");
    let _ = forward.line();
    let _ = forward.line();

    forward.terminate();
    let (status, stderr) = forward.ended().expect("exits cleanly");
    assert_eq!(status, Some(0));
    assert!(stderr.contains("reload failed"), "{stderr}");
}

/// Without any `-c` config file, `SIGHUP` prints a clear notice on stderr
/// and leaves running forwards untouched.
#[test]
fn sighup_without_config_file_prints_notice_and_keeps_serving() {
    let backend = tagged_server("CLI");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wire"));
    let forward = trial::start(cmd.args([
        "forwards.web.listen=127.0.0.1:0".to_owned(),
        format!("forwards.web.to={backend}"),
    ]))
    .unwrap();
    let listening = forward.line().expect("listening");
    let addr = listening.strip_prefix("listening on ").unwrap().to_owned();

    forward.reload();
    thread::sleep(std::time::Duration::from_millis(50));
    assert_eq!(ping(&addr), "CLI:ping");
    let _ = forward.line();
    let _ = forward.line();

    forward.terminate();
    let (status, stderr) = forward.ended().expect("exits cleanly");
    assert_eq!(status, Some(0));
    assert!(
        stderr.contains("SIGHUP ignored: no config file was given"),
        "{stderr}"
    );
}

/// `--control` allows starting with zero forwards, enforces `0o600`
/// permissions, supports `add`/`drop`/`list`/`stats`, rejects invalid
/// requests cleanly, and removes its socket file on `SIGTERM`.
#[test]
fn control_socket_supports_add_drop_list_stats_and_cleans_up() {
    use std::io::{BufRead, BufReader};
    use std::os::unix::fs::PermissionsExt;

    let folder = sock_dir("ctl");
    let ctl_path = folder.join("wire.ctl");

    let backend = tagged_server("CTL");
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wire"));
    let forward = trial::start(cmd.arg("--control").arg(&ctl_path)).unwrap();

    // Wait until the control socket is bound, `chmod`'d, and serving requests.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let ctl = loop {
        match UnixStream::connect(&ctl_path) {
            Ok(stream) => break stream,
            Err(_) if std::time::Instant::now() < deadline => {
                thread::sleep(std::time::Duration::from_millis(10));
            }
            Err(err) => panic!("control socket never became ready: {err}"),
        }
    };
    let mut reader = BufReader::new(ctl.try_clone().unwrap());
    let mut writer = ctl;
    let ask_ctl =
        |reader: &mut BufReader<UnixStream>, writer: &mut UnixStream, req: &str| -> String {
            writeln!(writer, "{req}").unwrap();
            writer.flush().unwrap();
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            line
        };

    // Empty initially, and socket file has owner-only `0o600` permissions.
    assert_eq!(ask_ctl(&mut reader, &mut writer, "list"), "ok 0\n");
    let mode = fs::symlink_metadata(&ctl_path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777;
    assert_eq!(mode, 0o600);

    // Add a forward dynamically.
    let added = ask_ctl(
        &mut reader,
        &mut writer,
        &format!("add web listen=127.0.0.1:0 to={backend}"),
    );
    let place = added
        .strip_prefix("ok web ")
        .expect(&added)
        .trim()
        .to_owned();
    assert_eq!(forward.line(), Some(format!("listening on {place}")));

    // Duplicate name rejected.
    let dup = ask_ctl(
        &mut reader,
        &mut writer,
        &format!("add web listen=127.0.0.1:0 to={backend}"),
    );
    assert!(dup.starts_with("err forward `web` already exists"), "{dup}");

    // Unknown command rejected.
    assert!(ask_ctl(&mut reader, &mut writer, "nope").starts_with("err unknown command"));

    // Send traffic through the dynamically added forward.
    assert_eq!(ping(&place), "CTL:ping");
    assert_eq!(forward.line(), Some(format!("{place} 1 joined")));
    assert_eq!(
        forward.line(),
        Some(format!("{place} 1 ended sent 4 received 8"))
    );

    // `list` shows it.
    assert_eq!(ask_ctl(&mut reader, &mut writer, "list"), "ok 1\n");
    let mut row = String::new();
    reader.read_line(&mut row).unwrap();
    assert_eq!(row, format!("web {place} -> {backend}\n"));

    // `stats web` shows exact counters (`on_end` emits before `release` drops `active`).
    let expected = "web active=0 accepted=1 joined=1 sent=4 received=8\n";
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    let mut row = String::new();
    loop {
        assert_eq!(ask_ctl(&mut reader, &mut writer, "stats web"), "ok 1\n");
        row.clear();
        reader.read_line(&mut row).unwrap();
        if row == expected || std::time::Instant::now() >= deadline {
            break;
        }
        thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(row, expected);

    // Add a Unix forward dynamically with explicit `mode=0600` and drop it.
    let dyn_sock = folder.join("dyn.sock");
    let added_unix = ask_ctl(
        &mut reader,
        &mut writer,
        &format!(
            "add unix listen={} to={backend} mode=0600",
            dyn_sock.display()
        ),
    );
    assert_eq!(added_unix, format!("ok unix {}\n", dyn_sock.display()));
    assert_eq!(
        forward.line(),
        Some(format!("listening on {}", dyn_sock.display()))
    );
    assert_eq!(
        fs::symlink_metadata(&dyn_sock)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(ask_ctl(&mut reader, &mut writer, "drop unix"), "ok unix\n");
    assert!(!dyn_sock.exists());

    // Drop the forward dynamically and verify the port closes.
    assert_eq!(ask_ctl(&mut reader, &mut writer, "drop web"), "ok web\n");
    assert!(ask_ctl(&mut reader, &mut writer, "drop web").starts_with("err unknown forward"));
    assert_eq!(
        TcpStream::connect(&place).unwrap_err().kind(),
        std::io::ErrorKind::ConnectionRefused
    );
    drop((reader, writer));

    forward.terminate();
    let (status, complaint) = forward.ended().expect("exits cleanly");
    assert_eq!(status, Some(0), "{complaint}");
    assert!(
        !ctl_path.exists(),
        "control socket should be removed on stop"
    );
}

/// Waits until a Unix socket path exists on disk, failing after 5 seconds.
/// Waits until a listening Unix socket accepts connections at `path` (up to 5 s).
///
/// Checking `path.exists()` alone can race the window between `bind()` and
/// `listen()`, where BSD/macOS returns `ECONNREFUSED`.
fn wait_for_path(path: &Path) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if UnixStream::connect(path).is_ok() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "socket did not start listening at {}",
            path.display()
        );
        thread::sleep(std::time::Duration::from_millis(10));
    }
}

/// Sends one control request and returns the first response line.
fn ask_control(
    reader: &mut std::io::BufReader<UnixStream>,
    writer: &mut UnixStream,
    req: &str,
) -> String {
    use std::io::BufRead;
    writeln!(writer, "{req}").unwrap();
    writer.flush().unwrap();
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    line
}

/// Control-added forwards survive `SIGHUP` config reloads untouched (even when
/// the config file defines a same-named forward or removes all config
/// forwards), and `drop <name> drain=<duration>` refuses new connections while
/// letting an active connection finish cleanly.
#[test]
fn control_forwards_survive_sighup_reload_and_support_drain() {
    use std::io::BufReader;
    use std::sync::{Arc, Barrier};

    let folder = sock_dir("ctl-hup");
    let cfg_path = folder.join("forward.toml");
    let ctl_path = folder.join("wire.ctl");

    let backend_a = tagged_server("A");
    let backend_b = tagged_server("B");
    let cfg_addr = free_addr();

    fs::write(
        &cfg_path,
        format!("[forwards.cfg]\nlisten = \"{cfg_addr}\"\nto = \"{backend_a}\"\n"),
    )
    .unwrap();

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wire"));
    let forward =
        trial::start(cmd.arg("-c").arg(&cfg_path).arg("--control").arg(&ctl_path)).unwrap();
    assert_eq!(forward.line(), Some(format!("listening on {cfg_addr}")));
    wait_for_path(&ctl_path);

    let ctl = UnixStream::connect(&ctl_path).unwrap();
    let mut reader = BufReader::new(ctl.try_clone().unwrap());
    let mut writer = ctl;

    // Add a control-managed forward `dyn` pointing to backend A.
    let added = ask_control(
        &mut reader,
        &mut writer,
        &format!("add dyn listen=127.0.0.1:0 to={backend_a}"),
    );
    let dyn_place = added
        .strip_prefix("ok dyn ")
        .expect(&added)
        .trim()
        .to_owned();
    assert_eq!(forward.line(), Some(format!("listening on {dyn_place}")));

    // Reload config: hot-swap `cfg` -> backend B AND include a conflicting
    // `[forwards.dyn]` entry pointing to backend B. `dyn` must stay untouched.
    fs::write(
        &cfg_path,
        format!(
            "[forwards.cfg]\nlisten = \"{cfg_addr}\"\nto = \"{backend_b}\"\n\n\
             [forwards.dyn]\nlisten = \"127.0.0.1:0\"\nto = \"{backend_b}\"\n"
        ),
    )
    .unwrap();
    forward.reload();
    assert_eq!(forward.line(), Some("reloaded".to_owned()));

    assert_eq!(ping(&cfg_addr.to_string()), "B:ping");
    let _ = forward.line(); // joined
    let _ = forward.line(); // ended
    assert_eq!(ping(&dyn_place), "A:ping");
    let _ = forward.line();
    let _ = forward.line();

    // Reload config with zero config forwards (valid because `--control` is on):
    // `cfg` stops, while control-managed `dyn` continues serving.
    fs::write(&cfg_path, "[forwards]\n").unwrap();
    forward.reload();
    assert_eq!(forward.line(), Some("reloaded".to_owned()));
    assert_eq!(
        TcpStream::connect(cfg_addr).unwrap_err().kind(),
        std::io::ErrorKind::ConnectionRefused
    );
    assert_eq!(ping(&dyn_place), "A:ping");
    let _ = forward.line();
    let _ = forward.line();

    // Now test `drop <name> drain=2s`: start a gated backend that waits until
    // we release it before answering.
    let gate_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let gate_addr = gate_listener.local_addr().unwrap();
    let accepted = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let accepted_bg = Arc::clone(&accepted);
    let release_bg = Arc::clone(&release);
    let gate_thread = thread::spawn(move || {
        let (mut stream, _) = gate_listener.accept().unwrap();
        let mut buf = [0u8; 4];
        stream.read_exact(&mut buf).unwrap();
        accepted_bg.wait();
        release_bg.wait();
        stream.write_all(b"DRAINED").unwrap();
    });

    let added_slow = ask_control(
        &mut reader,
        &mut writer,
        &format!("add slow listen=127.0.0.1:0 to={gate_addr}"),
    );
    let slow_place = added_slow
        .strip_prefix("ok slow ")
        .expect(&added_slow)
        .trim()
        .to_owned();
    assert_eq!(forward.line(), Some(format!("listening on {slow_place}")));

    let mut active = TcpStream::connect(&slow_place).unwrap();
    active
        .set_read_timeout(Some(std::time::Duration::from_secs(5)))
        .unwrap();
    active.write_all(b"hold").unwrap();
    accepted.wait();

    // Drop with a 2s drain on a separate control connection while `active` is open.
    let ctl_for_drop = ctl_path.clone();
    let drop_thread = thread::spawn(move || {
        let mut s = UnixStream::connect(&ctl_for_drop).unwrap();
        let mut r = BufReader::new(s.try_clone().unwrap());
        let started = std::time::Instant::now();
        let reply = ask_control(&mut r, &mut s, "drop slow drain=2s");
        (reply, started.elapsed())
    });

    // Wait for `slow`'s listener to close while `active` is still draining.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if let Err(err) = TcpStream::connect(&slow_place)
            && err.kind() == std::io::ErrorKind::ConnectionRefused
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "draining listener did not close"
        );
        thread::sleep(std::time::Duration::from_millis(10));
    }

    // Release the backend; `active` must receive its full reply and `drop` finishes promptly.
    release.wait();
    let mut got = [0u8; 7];
    active.read_exact(&mut got).unwrap();
    assert_eq!(&got, b"DRAINED");
    drop(active);

    let (drop_reply, drop_elapsed) = drop_thread.join().unwrap();
    assert_eq!(drop_reply, "ok slow\n");
    assert!(
        drop_elapsed < std::time::Duration::from_secs(2),
        "drain should return as soon as active connection ends, took {drop_elapsed:?}"
    );
    gate_thread.join().unwrap();
    drop((reader, writer));

    forward.terminate();
    let (status, stderr) = forward.ended().expect("exits cleanly");
    assert_eq!(status, Some(0), "{stderr}");
    assert!(
        stderr.contains("reload skipped `dyn`"),
        "expected skipped-control notice on stderr, got: {stderr}"
    );
    assert!(!ctl_path.exists());
}

/// Adversarial `--control` clients (oversized >8 KiB lines with or without
/// newline, invalid UTF-8, silent/partial-line stalled peers, and rapid
/// `add`/`drop` churn under concurrent traffic) never hang, delay other
/// clients or `SIGTERM`, or corrupt `wire`.
#[test]
fn control_socket_survives_adversarial_clients_and_churn() {
    use std::io::{BufRead, BufReader};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    let folder = sock_dir("ctl-str");
    let ctl_path = folder.join("wire.ctl");

    let tcp_backend = tagged_server("CHURN");
    let udp_backend = UdpSocket::bind("127.0.0.1:0").unwrap();
    let udp_to = udp_backend.local_addr().unwrap();
    let stop_udp = Arc::new(AtomicBool::new(false));
    let stop_udp_bg = Arc::clone(&stop_udp);
    udp_backend
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let udp_thread = thread::spawn(move || {
        let mut buf = [0u8; 64];
        while !stop_udp_bg.load(Ordering::Relaxed) {
            if let Ok((n, from)) = udp_backend.recv_from(&mut buf) {
                let _ = udp_backend.send_to(&buf[..n].to_ascii_uppercase(), from);
            }
        }
    });

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wire"));
    let forward = trial::start(cmd.arg("-q").arg("--control").arg(&ctl_path)).unwrap();
    wait_for_path(&ctl_path);

    // 1. Oversized (> 8192 byte) command lines (with and without `\n`) are
    // rejected immediately and close only that client cleanly.
    for suffix in ["\n", ""] {
        let mut bad = UnixStream::connect(&ctl_path).unwrap();
        bad.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let big = format!("add {}{suffix}", "a".repeat(9_000));
        bad.write_all(big.as_bytes()).unwrap();
        bad.flush().unwrap();
        let mut reply = String::new();
        BufReader::new(&bad).read_line(&mut reply).unwrap();
        assert!(
            reply.contains("exceeds 8192 bytes"),
            "unexpected oversized reply: {reply}"
        );
    }

    // 2. Invalid UTF-8 produces an error line without killing the session.
    {
        let mut client = UnixStream::connect(&ctl_path).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client.write_all(b"add \xff\xfe\n").unwrap();
        client.flush().unwrap();
        let mut reader = BufReader::new(client.try_clone().unwrap());
        let mut reply = String::new();
        reader.read_line(&mut reply).unwrap();
        assert!(
            reply.contains("valid UTF-8"),
            "unexpected utf-8 reply: {reply}"
        );
        assert_eq!(ask_control(&mut reader, &mut client, "list"), "ok 0\n");
    }

    // 3. Silent and partial-line stalled clients never delay another client or SIGTERM.
    let stalled_silent = UnixStream::connect(&ctl_path).unwrap();
    let mut stalled_partial = UnixStream::connect(&ctl_path).unwrap();
    stalled_partial.write_all(b"add unfinished").unwrap();
    stalled_partial.flush().unwrap();
    thread::sleep(Duration::from_millis(20));
    {
        let started = Instant::now();
        let mut next = UnixStream::connect(&ctl_path).unwrap();
        next.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut reader = BufReader::new(next.try_clone().unwrap());
        assert_eq!(ask_control(&mut reader, &mut next, "list"), "ok 0\n");
        let waited = started.elapsed();
        assert!(
            waited < Duration::from_millis(500),
            "stalled clients must not block other control clients, waited {waited:?}"
        );
    }

    // 4. Rapid add/traffic/stats/drop churn (TCP and UDP) under concurrent hits.
    {
        let mut ctl = UnixStream::connect(&ctl_path).unwrap();
        ctl.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut reader = BufReader::new(ctl.try_clone().unwrap());

        for round in 0..16 {
            let name = format!("f{round}");
            if round % 2 == 0 {
                let added = ask_control(
                    &mut reader,
                    &mut ctl,
                    &format!("add {name} listen=127.0.0.1:0 to={tcp_backend}"),
                );
                let place = added
                    .strip_prefix(&format!("ok {name} "))
                    .expect(&added)
                    .trim()
                    .to_owned();
                let addr: std::net::SocketAddr = place.parse().unwrap();
                assert_eq!(ping(&place), "CHURN:ping");
                // Hammer concurrently while dropping to verify no shutdown race.
                let stop_hammer = Arc::new(AtomicBool::new(false));
                let stop_h = Arc::clone(&stop_hammer);
                let hammer = thread::spawn(move || {
                    while !stop_h.load(Ordering::Relaxed) {
                        if let Ok(mut c) =
                            TcpStream::connect_timeout(&addr, Duration::from_millis(20))
                        {
                            let _ = c.write_all(b"ping");
                        }
                    }
                });
                thread::sleep(Duration::from_millis(5));
                assert_eq!(
                    ask_control(&mut reader, &mut ctl, &format!("drop {name}")),
                    format!("ok {name}\n")
                );
                stop_hammer.store(true, Ordering::Relaxed);
                hammer.join().unwrap();
            } else {
                let added = ask_control(
                    &mut reader,
                    &mut ctl,
                    &format!("add {name} listen=127.0.0.1:0 to={udp_to} protocol=udp idle=2s"),
                );
                let place = added
                    .strip_prefix(&format!("ok {name} "))
                    .expect(&added)
                    .trim()
                    .strip_suffix("/udp")
                    .expect(&added)
                    .to_owned();
                let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
                sender.connect(&place).unwrap();
                sender
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                sender.send(b"yo").unwrap();
                let mut buf = [0u8; 16];
                let n = sender.recv(&mut buf).unwrap();
                assert_eq!(&buf[..n], b"YO");
                assert_eq!(
                    ask_control(&mut reader, &mut ctl, &format!("drop {name}")),
                    format!("ok {name}\n")
                );
            }
        }
        assert_eq!(ask_control(&mut reader, &mut ctl, "list"), "ok 0\n");
    }

    // SIGTERM still completes immediately even while stalled clients remain connected.
    let term_started = Instant::now();
    forward.terminate();
    let (status, stderr) = forward.ended().expect("exits cleanly");
    assert_eq!(status, Some(0), "{stderr}");
    assert!(
        term_started.elapsed() < Duration::from_millis(500),
        "SIGTERM delayed by stalled control clients: {:?}",
        term_started.elapsed()
    );
    drop((stalled_silent, stalled_partial));
    assert!(!ctl_path.exists());

    stop_udp.store(true, Ordering::Relaxed);
    udp_thread.join().unwrap();
}

/// Shortened CLI arguments (`-l`/`-t`/`-p`/`-w`/`-d`/`--idle`/`--mode` for
/// the default forward and `--f.<name>.*` / `f.<name>.*` for named forwards)
/// work end-to-end via `clic` 2.0 remapping.
#[test]
fn shortened_cli_flags_and_f_prefix_work_end_to_end() {
    use std::os::unix::fs::PermissionsExt;

    let backend_a = tagged_server("A");
    let backend_b = tagged_server("B");

    // 1. Single TCP forward with `-l`, `-t`, `-d`.
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wire"));
    let forward = trial::start(cmd.args([
        "-l",
        "127.0.0.1:0",
        "-t",
        &backend_a.to_string(),
        "-d",
        "1s",
    ]))
    .unwrap();
    let listening = forward.line().expect("listening");
    let addr = listening.strip_prefix("listening on ").unwrap().to_owned();
    assert_eq!(ping(&addr), "A:ping");
    let _ = forward.line();
    let _ = forward.line();
    forward.terminate();
    let (status, stderr) = forward.ended().expect("exits cleanly");
    assert_eq!(status, Some(0), "{stderr}");

    // 2. Single UDP forward with `-l`, `-t`, `-p udp`, `-w 2`, `--idle 2s`.
    let udp_backend = UdpSocket::bind("127.0.0.1:0").unwrap();
    let udp_to = udp_backend.local_addr().unwrap();
    thread::spawn(move || {
        let mut buf = [0u8; 64];
        while let Ok((n, from)) = udp_backend.recv_from(&mut buf) {
            let _ = udp_backend.send_to(&buf[..n].to_ascii_uppercase(), from);
        }
    });
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wire"));
    let forward = trial::start(cmd.args([
        "-l",
        "127.0.0.1:0",
        "-t",
        &udp_to.to_string(),
        "-p",
        "udp",
        "-w",
        "2",
        "--idle",
        "2s",
    ]))
    .unwrap();
    let listening = forward.line().expect("listening");
    let udp_addr = listening
        .strip_prefix("listening on ")
        .unwrap()
        .strip_suffix("/udp")
        .unwrap()
        .to_owned();
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    sender.connect(&udp_addr).unwrap();
    sender
        .set_read_timeout(Some(std::time::Duration::from_secs(2)))
        .unwrap();
    sender.send(b"short").unwrap();
    let mut reply = [0u8; 16];
    let n = sender.recv(&mut reply).unwrap();
    assert_eq!(&reply[..n], b"SHORT");
    forward.terminate();
    assert_eq!(forward.ended().unwrap().0, Some(0));

    // 3. Config override using `--f.<name>.to=...` plus a Unix forward via `-l`/`--mode`.
    let folder = sock_dir("short");
    let cfg_path = folder.join("forward.toml");
    let sock_path = folder.join("short.sock");
    fs::write(
        &cfg_path,
        format!("[forwards.web]\nlisten = \"127.0.0.1:0\"\nto = \"{backend_a}\"\n"),
    )
    .unwrap();

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wire"));
    let forward = trial::start(cmd.args([
        "-c",
        cfg_path.to_str().unwrap(),
        &format!("--f.web.to={backend_b}"),
        "-l",
        sock_path.to_str().unwrap(),
        "-t",
        &backend_a.to_string(),
        "--mode",
        "0600",
    ]))
    .unwrap();
    // Alphabetical order: `default` (Unix) then `web` (TCP).
    assert_eq!(
        forward.line(),
        Some(format!("listening on {}", sock_path.display()))
    );
    let web_line = forward.line().expect("web listening");
    let web_addr = web_line.strip_prefix("listening on ").unwrap().to_owned();

    assert_eq!(
        fs::symlink_metadata(&sock_path)
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(ping(&web_addr), "B:ping");
    let mut unix_client = UnixStream::connect(&sock_path).unwrap();
    unix_client.write_all(b"ping").unwrap();
    unix_client.shutdown(Shutdown::Write).unwrap();
    let mut got = String::new();
    unix_client.read_to_string(&mut got).unwrap();
    assert_eq!(got, "A:ping");

    forward.terminate();
    assert_eq!(forward.ended().unwrap().0, Some(0));
    assert!(!sock_path.exists());
}

/// An unread or stalled stdout pipe never freezes forwarding or `SIGTERM`
/// shutdown, and dropped lines are reported once stdout resumes draining.
#[test]
fn stalled_stdout_never_freezes_forwarding_and_reports_drops() {
    use std::io::ErrorKind;
    use std::process::Stdio;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    let folder = sock_dir("stalled");
    let backend_sock = folder.join("backend.sock");
    let listen_sock1 = folder.join("in1.sock");
    let listen_sock2 = folder.join("in2.sock");

    // Single-threaded non-blocking Unix echo server so thousands of short
    // connections consume zero TCP ephemeral ports and zero extra threads.
    let stop_backend = Arc::new(AtomicBool::new(false));
    let stop_flag = Arc::clone(&stop_backend);
    let listener = UnixListener::bind(&backend_sock).unwrap();
    listener.set_nonblocking(true).unwrap();
    let backend_thread = thread::spawn(move || {
        let mut conns: Vec<(UnixStream, Vec<u8>)> = Vec::new();
        let mut buf = [0u8; 256];
        while !stop_flag.load(Ordering::Relaxed) {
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
                        Err(err) if err.kind() == ErrorKind::WouldBlock => break,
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
                        Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                        Err(_) => return false,
                    }
                }
                true
            });
            if !progressed {
                thread::sleep(Duration::from_millis(1));
            }
        }
    });

    // 1. Overflow both the kernel pipe (~64 KiB) and the 4096-line queue while
    //    stdout is unread; established and new connections keep flowing, and
    //    draining stdout reveals a `dropped N lines` notice.
    let mut child = Command::new(env!("CARGO_BIN_EXE_wire"))
        .args([
            "-l",
            listen_sock1.to_str().unwrap(),
            "-t",
            backend_sock.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut stdout = child.stdout.take().unwrap();

    let mut steady = loop {
        match UnixStream::connect(&listen_sock1) {
            Ok(s) => break s,
            Err(_) => thread::sleep(Duration::from_millis(10)),
        }
    };
    steady
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    steady.write_all(b"hi").unwrap();
    let mut echo = [0u8; 2];
    steady.read_exact(&mut echo).unwrap();
    assert_eq!(&echo, b"hi");

    // 3,000 short connections produce ~6,000 event lines (well past the pipe + 4096 queue).
    thread::scope(|scope| {
        for _ in 0..4 {
            let sock = &listen_sock1;
            scope.spawn(move || {
                for _ in 0..750 {
                    let mut c = UnixStream::connect(sock).unwrap();
                    c.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                    c.write_all(b"p").unwrap();
                    let mut b = [0u8; 1];
                    c.read_exact(&mut b).unwrap();
                    assert_eq!(&b, b"p");
                }
            });
        }
    });

    // Established connection still echoes promptly while stdout is still stalled.
    steady.write_all(b"ok").unwrap();
    steady.read_exact(&mut echo).unwrap();
    assert_eq!(&echo, b"ok");
    drop(steady);

    // Now drain stdout on a thread, terminate wire, and verify the drop notice appeared.
    let reader = thread::spawn(move || {
        let mut text = String::new();
        let _ = stdout.read_to_string(&mut text);
        text
    });
    // Allow the writer thread to unblock and flush the dropped summary before SIGTERM.
    thread::sleep(Duration::from_millis(100));
    // SAFETY: `child.id()` is the live child process owned by this test.
    unsafe {
        libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
    }
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(0));
    let logged = reader.join().unwrap();
    assert!(
        logged.lines().any(|l| l.starts_with("dropped ")),
        "expected dropped-lines notice once stdout resumed"
    );

    // 2. SIGTERM also exits promptly when stdout stays unread until process exit.
    let mut child2 = Command::new(env!("CARGO_BIN_EXE_wire"))
        .args([
            "-l",
            listen_sock2.to_str().unwrap(),
            "-t",
            backend_sock.to_str().unwrap(),
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _unread_stdout = child2.stdout.take().unwrap();
    let mut first = loop {
        match UnixStream::connect(&listen_sock2) {
            Ok(s) => break s,
            Err(_) => thread::sleep(Duration::from_millis(10)),
        }
    };
    first
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    first.write_all(b"a").unwrap();
    let mut b = [0u8; 1];
    first.read_exact(&mut b).unwrap();
    drop(first);

    // Fill the kernel pipe (~64 KiB) so the writer thread is blocked in `write`.
    thread::scope(|scope| {
        for _ in 0..4 {
            let sock = &listen_sock2;
            scope.spawn(move || {
                let mut b = [0u8; 1];
                for _ in 0..300 {
                    let mut c = UnixStream::connect(sock).unwrap();
                    c.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                    c.write_all(b"x").unwrap();
                    c.read_exact(&mut b).unwrap();
                }
            });
        }
    });

    let term_started = Instant::now();
    // SAFETY: `child2.id()` is the live child process owned by this test.
    unsafe {
        libc::kill(child2.id() as libc::pid_t, libc::SIGTERM);
    }
    let status2 = child2.wait().unwrap();
    assert_eq!(status2.code(), Some(0));
    assert!(
        term_started.elapsed() < Duration::from_secs(2),
        "SIGTERM hung on stalled stdout: {:?}",
        term_started.elapsed()
    );

    stop_backend.store(true, Ordering::Relaxed);
    backend_thread.join().unwrap();
}

/// Reloading a forward onto an occupied address leaves the existing forward
/// untouched; renaming a forward on the same address carries over the listener
/// with zero downtime (and rebinds cleanly when listener settings also change);
/// moving a forward off a port while another takes that port succeeds.
#[test]
fn sighup_preserves_forward_on_occupied_move_and_allows_renames() {
    use std::io::{BufRead, BufReader};

    let folder = sock_dir("reload");
    let cfg_path = folder.join("forward.toml");
    let ctl_path = folder.join("wire.ctl");

    let backend_a = tagged_server("A");
    let backend_b = tagged_server("B");
    let addr_one = free_addr();
    let addr_two = free_addr();
    // Hold an occupied port that a bad reload will try to move onto.
    let occupied = TcpListener::bind("127.0.0.1:0").unwrap();
    let occupied_addr = occupied.local_addr().unwrap();

    fs::write(
        &cfg_path,
        format!("[forwards.old]\nlisten = \"{addr_one}\"\nto = \"{backend_a}\"\n"),
    )
    .unwrap();

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wire"));
    let forward =
        trial::start(cmd.arg("-c").arg(&cfg_path).arg("--control").arg(&ctl_path)).unwrap();
    assert_eq!(forward.line(), Some(format!("listening on {addr_one}")));
    wait_for_path(&ctl_path);

    let ctl = UnixStream::connect(&ctl_path).unwrap();
    let mut reader = BufReader::new(ctl.try_clone().unwrap());
    let mut writer = ctl;

    // 1. Move `old` onto `occupied_addr`: reload fails, `old` stays alive on `addr_one`.
    fs::write(
        &cfg_path,
        format!("[forwards.old]\nlisten = \"{occupied_addr}\"\nto = \"{backend_a}\"\n"),
    )
    .unwrap();
    forward.reload();
    thread::sleep(std::time::Duration::from_millis(80));
    assert_eq!(ping(&addr_one.to_string()), "A:ping");
    let _ = forward.line(); // joined
    let _ = forward.line(); // ended
    assert_eq!(ask_control(&mut reader, &mut writer, "list"), "ok 1\n");
    let mut row = String::new();
    reader.read_line(&mut row).unwrap();
    assert_eq!(row, format!("old {addr_one} -> {backend_a}\n"));

    // 2. Rename `old` -> `renamed` on the same address while also hot-swapping target.
    fs::write(
        &cfg_path,
        format!("[forwards.renamed]\nlisten = \"{addr_one}\"\nto = \"{backend_b}\"\n"),
    )
    .unwrap();
    forward.reload();
    assert_eq!(forward.line(), Some("reloaded".to_owned()));
    assert_eq!(ping(&addr_one.to_string()), "B:ping");
    let _ = forward.line();
    let _ = forward.line();
    assert_eq!(ask_control(&mut reader, &mut writer, "list"), "ok 1\n");
    row.clear();
    reader.read_line(&mut row).unwrap();
    assert_eq!(row, format!("renamed {addr_one} -> {backend_b}\n"));

    // 3. Rename `renamed` -> `multi` on the same address while also changing `workers = 2`.
    fs::write(
        &cfg_path,
        format!("[forwards.multi]\nlisten = \"{addr_one}\"\nto = \"{backend_a}\"\nworkers = 2\n"),
    )
    .unwrap();
    forward.reload();
    assert_eq!(forward.line(), Some(format!("listening on {addr_one}")));
    assert_eq!(forward.line(), Some("reloaded".to_owned()));
    assert_eq!(ping(&addr_one.to_string()), "A:ping");
    let _ = forward.line();
    let _ = forward.line();

    // 4. Move `multi` from `addr_one` to `addr_two` while adding `takeover` on `addr_one`.
    fs::write(
        &cfg_path,
        format!(
            "[forwards.multi]\nlisten = \"{addr_two}\"\nto = \"{backend_a}\"\n\n\
             [forwards.takeover]\nlisten = \"{addr_one}\"\nto = \"{backend_b}\"\n"
        ),
    )
    .unwrap();
    forward.reload();
    let l1 = forward.line().unwrap();
    let l2 = forward.line().unwrap();
    assert!(
        (l1 == format!("listening on {addr_two}") && l2 == format!("listening on {addr_one}"))
            || (l1 == format!("listening on {addr_one}")
                && l2 == format!("listening on {addr_two}")),
        "unexpected listening lines: {l1:?}, {l2:?}"
    );
    assert_eq!(forward.line(), Some("reloaded".to_owned()));
    assert_eq!(ping(&addr_two.to_string()), "A:ping");
    let _ = forward.line();
    let _ = forward.line();
    assert_eq!(ping(&addr_one.to_string()), "B:ping");
    let _ = forward.line();
    let _ = forward.line();

    drop((reader, writer, occupied));
    forward.terminate();
    let (status, stderr) = forward.ended().expect("exits cleanly");
    assert_eq!(status, Some(0), "{stderr}");
    assert!(stderr.contains("reload failed"), "{stderr}");
}

/// Control `drop ... drain=<dur>` and `-d` shutdown drains never block other
/// control clients or signals: other clients answer immediately, `SIGTERM`
/// escalates in-flight drains cleanly, and a second `SIGTERM` aborts `-d`
/// shutdown early while still emitting `ended` and cleaning up Unix sockets.
#[test]
fn drains_never_block_control_clients_or_second_signal_escalation() {
    use std::io::{BufRead, BufReader};
    use std::time::{Duration, Instant};

    // Backend that accepts connections, echoes one 4-byte greeting, and holds
    // them open until the peer closes.
    let hold_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let hold_addr = hold_listener.local_addr().unwrap();
    thread::spawn(move || {
        for mut conn in hold_listener.incoming().flatten() {
            thread::spawn(move || {
                let mut buf = [0u8; 4];
                if conn.read_exact(&mut buf).is_ok() {
                    let _ = conn.write_all(b"HELD");
                    let _ = conn.read_to_end(&mut Vec::new());
                }
            });
        }
    });

    // 1. `drop default drain=6s` must not block another client's `list` or `SIGTERM`.
    let folder = sock_dir("drain");
    let ctl_path = folder.join("wire.ctl");

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wire"));
    let forward = trial::start(cmd.args([
        "-l",
        "127.0.0.1:0",
        "-t",
        &hold_addr.to_string(),
        "--control",
        ctl_path.to_str().unwrap(),
    ]))
    .unwrap();
    let listening = forward.line().expect("listening");
    let listen_addr = listening.strip_prefix("listening on ").unwrap().to_owned();
    wait_for_path(&ctl_path);

    let mut held = TcpStream::connect(&listen_addr).unwrap();
    held.write_all(b"hold").unwrap();
    let mut ack = [0u8; 4];
    held.read_exact(&mut ack).unwrap();
    assert_eq!(&ack, b"HELD");
    assert_eq!(forward.line(), Some(format!("{listen_addr} 1 joined")));

    // Start a 6s drain on control client #1.
    let ctl_for_drop = ctl_path.clone();
    let drop_client = thread::spawn(move || {
        let mut s = UnixStream::connect(&ctl_for_drop).unwrap();
        let _ = writeln!(s, "drop default drain=6s");
        let _ = s.flush();
        let mut r = BufReader::new(s);
        let mut line = String::new();
        let _ = r.read_line(&mut line);
        line
    });

    // Wait until the draining listener refuses new connections.
    let deadline = Instant::now() + Duration::from_secs(2);
    while TcpStream::connect(&listen_addr).is_ok() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }

    // Control client #2 gets `list` immediately during the 6s drain.
    let list_started = Instant::now();
    let mut ctl2 = UnixStream::connect(&ctl_path).unwrap();
    ctl2.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut r2 = BufReader::new(ctl2.try_clone().unwrap());
    assert_eq!(ask_control(&mut r2, &mut ctl2, "list"), "ok 0\n");
    assert!(
        list_started.elapsed() < Duration::from_millis(500),
        "list blocked during drain: {:?}",
        list_started.elapsed()
    );
    drop((r2, ctl2));

    // SIGTERM escalates the in-flight 6s drain immediately and exits cleanly.
    let term_started = Instant::now();
    forward.terminate();
    let expected_end = format!("{listen_addr} 1 ended sent 4 received 4");
    let mut saw_end = false;
    while let Some(line) = forward.line() {
        if line == expected_end {
            saw_end = true;
            break;
        }
    }
    assert!(saw_end, "expected `{expected_end}` before exit");
    let (status, stderr) = forward.ended().expect("exits promptly");
    assert_eq!(status, Some(0), "{stderr}");
    assert!(
        term_started.elapsed() < Duration::from_secs(2),
        "SIGTERM waited for 6s control drain: {:?}",
        term_started.elapsed()
    );
    let _ = drop_client.join();
    drop(held);
    assert!(!ctl_path.exists());

    // 2. Second SIGTERM aborts a `-d 10s` shutdown drain cleanly and removes Unix socket.
    let sock_path = folder.join("drain.sock");
    let mut cmd2 = Command::new(env!("CARGO_BIN_EXE_wire"));
    let forward2 = trial::start(cmd2.args([
        "-l",
        sock_path.to_str().unwrap(),
        "-t",
        &hold_addr.to_string(),
        "-d",
        "10s",
    ]))
    .unwrap();
    let from_sock = sock_path.display().to_string();
    assert_eq!(forward2.line(), Some(format!("listening on {from_sock}")));

    let mut held2 = UnixStream::connect(&sock_path).unwrap();
    held2.write_all(b"hold").unwrap();
    held2.read_exact(&mut ack).unwrap();
    assert_eq!(&ack, b"HELD");
    assert_eq!(forward2.line(), Some(format!("{from_sock} 1 joined")));

    // First SIGTERM enters 10s drain (closes listener, keeps active stream alive).
    forward2.terminate();
    let deadline = Instant::now() + Duration::from_secs(2);
    while UnixStream::connect(&sock_path).is_ok() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        UnixStream::connect(&sock_path).is_err(),
        "draining listener should refuse new connections"
    );

    // Second SIGTERM escalates immediately, emitting `ended` and unlinking the socket.
    let second_started = Instant::now();
    forward2.terminate();
    let expected_end2 = format!("{from_sock} 1 ended sent 4 received 4");
    let mut saw_end2 = false;
    while let Some(line) = forward2.line() {
        if line == expected_end2 {
            saw_end2 = true;
            break;
        }
    }
    assert!(saw_end2, "expected `{expected_end2}` before exit");
    let (status2, stderr2) = forward2.ended().expect("exits promptly on second SIGTERM");
    assert_eq!(status2, Some(0), "{stderr2}");
    assert!(
        second_started.elapsed() < Duration::from_secs(2),
        "second SIGTERM did not escalate 10s drain: {:?}",
        second_started.elapsed()
    );
    assert!(
        !sock_path.exists(),
        "Unix socket should still be removed on escalated shutdown"
    );
    drop(held2);
}
