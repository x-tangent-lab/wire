//! Each test serves a real UDP socket on the loopback, and joins its
//! senders to servers that are on the loopback too.

use std::collections::BTreeSet;
use std::net::{SocketAddr, UdpSocket};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use port_forward::Serving;
use port_forward::udp::{self, Connection};

/// Longer than anything here takes, so that a failure is not a hang.
const PATIENCE: Duration = Duration::from_secs(5);

/// A quiet time that no test reaches by accident.
const NEVER_QUIET: Duration = Duration::from_secs(60);

/// What the function of a connection tells once the connection has ended:
/// its number, and the bytes it carried each way.
type Ended = (u64, (u64, u64));

/// Serves a free port of this address, and joins every sender to `to`
/// through a socket of its own. Returns the address that is served, and
/// what tells the end of each connection.
fn serve(
    address: &str,
    max_connections: usize,
    idle: Duration,
    to: SocketAddr,
) -> (SocketAddr, Receiver<Ended>, Serving) {
    let (teller, ended) = mpsc::channel();
    let each = move |connection: Connection<'_>| {
        let number = connection.number();
        let _ = teller.send((number, connection.join(toward(to))));
    };
    let socket = UdpSocket::bind((address, 0)).unwrap();
    let address = socket.local_addr().unwrap();
    let serving = udp::serve(socket, max_connections, idle, each).unwrap();
    (address, ended, serving)
}

/// A socket of the loopback that is connected to this address.
fn toward(address: SocketAddr) -> UdpSocket {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.connect(address).unwrap();
    socket.set_read_timeout(Some(PATIENCE)).unwrap();
    socket
}

/// A server on this address of the loopback, which sends each datagram back
/// in upper case to whoever sent it. It notes who that was.
struct Shout {
    address: SocketAddr,
    heard: Arc<Mutex<Heard>>,
}

/// The datagrams that a server heard, each with who sent it.
type Heard = Vec<(SocketAddr, Vec<u8>)>;

impl Shout {
    fn at(address: &str) -> Shout {
        let socket = UdpSocket::bind(address).unwrap();
        let address = socket.local_addr().unwrap();
        let heard = Arc::new(Mutex::new(Vec::new()));
        let noted = Arc::clone(&heard);
        thread::spawn(move || {
            let mut buffer = vec![0u8; 65536];
            while let Ok((length, from)) = socket.recv_from(&mut buffer) {
                noted
                    .lock()
                    .unwrap()
                    .push((from, buffer[..length].to_vec()));
                let _ = socket.send_to(&buffer[..length].to_ascii_uppercase(), from);
            }
        });
        Shout { address, heard }
    }

    /// The addresses that it heard from: one for each connection.
    fn sources(&self) -> BTreeSet<SocketAddr> {
        let heard = self.heard.lock().unwrap();
        heard.iter().map(|(from, _)| *from).collect()
    }

    /// What it heard, in the order it came.
    fn heard(&self) -> Vec<Vec<u8>> {
        let heard = self.heard.lock().unwrap();
        heard.iter().map(|(_, datagram)| datagram.clone()).collect()
    }
}

/// Sends one datagram on a connected socket and returns the answer.
fn ask(socket: &UdpSocket, datagram: &[u8]) -> Vec<u8> {
    socket.send(datagram).unwrap();
    let mut answer = vec![0u8; 65536];
    let length = socket.recv(&mut answer).expect("an answer");
    answer.truncate(length);
    answer
}

/// Every sender is a connection of its own, with a socket of its own toward
/// the destination, and gets its answers whole, whatever their length. The
/// socket listens on every address of the machine, and an answer comes from
/// the address that its sender wrote to: a sender that is connected to that
/// address takes no other.
#[test]
fn each_sender_gets_its_own_answers_from_the_address_it_wrote_to() {
    let shout = Shout::at("127.0.0.1:0");
    let quiet = Duration::from_millis(500);
    let (served, ended, _serving) = serve("0.0.0.0", 64, quiet, shout.address);
    // Another address of this machine than the one an answer would leave
    // from by itself.
    let written_to = SocketAddr::from(([127, 0, 0, 2], served.port()));

    let mut carried = 0;
    let senders: Vec<UdpSocket> = (0..20).map(|_| toward(written_to)).collect();
    for (number, sender) in senders.iter().enumerate() {
        let long = format!("line {number} ").repeat(6000);
        for datagram in [format!("ping {number}"), String::new(), long] {
            assert_eq!(
                ask(sender, datagram.as_bytes()),
                datagram.to_uppercase().as_bytes(),
                "sender {number}"
            );
            carried += datagram.len() as u64;
        }
    }
    assert_eq!(shout.sources().len(), 20);

    // Each connection ends once it is quiet, and says what it carried.
    let mut numbers = BTreeSet::new();
    let mut total = 0;
    for _ in 0..20 {
        let (number, (sent, received)) = ended.recv_timeout(PATIENCE).unwrap();
        assert_eq!(sent, received, "connection {number}");
        numbers.insert(number);
        total += sent;
    }
    assert_eq!(numbers, (1..=20).collect());
    assert_eq!(total, carried);
}

/// A connection lasts for as long as its sender writes, however long that
/// is, and ends once neither side has sent anything for the quiet time. The
/// sender's next datagram then starts another.
#[test]
fn a_connection_lasts_while_it_carries_and_ends_once_it_is_quiet() {
    let shout = Shout::at("127.0.0.1:0");
    let quiet = Duration::from_millis(400);
    let (served, ended, _serving) = serve("127.0.0.1", 64, quiet, shout.address);
    let sender = toward(served);

    // Longer than the quiet time, with less than it between two datagrams.
    for _ in 0..8 {
        assert_eq!(ask(&sender, b"more"), b"MORE");
        thread::sleep(Duration::from_millis(150));
    }
    assert_eq!(shout.sources().len(), 1);
    assert!(ended.try_recv().is_err());

    let started = Instant::now();
    assert_eq!(ended.recv_timeout(PATIENCE), Ok((1, (32, 32))));
    assert!(started.elapsed() < quiet + Duration::from_millis(300));

    assert_eq!(ask(&sender, b"again"), b"AGAIN");
    assert_eq!(shout.sources().len(), 2);
    assert_eq!(ended.recv_timeout(PATIENCE), Ok((2, (5, 5))));
}

/// No more connections are served at the same time than allowed. The
/// datagrams of a sender that finds no room are lost.
#[test]
fn serves_no_more_connections_at_once_than_it_may() {
    let shout = Shout::at("127.0.0.1:0");
    let (served, _ended, _serving) = serve("127.0.0.1", 3, NEVER_QUIET, shout.address);
    let senders: Vec<UdpSocket> = (0..6).map(|_| toward(served)).collect();
    for sender in &senders[..3] {
        assert_eq!(ask(sender, b"room"), b"ROOM");
    }
    for sender in &senders[3..] {
        sender.send(b"none").unwrap();
        sender
            .set_read_timeout(Some(Duration::from_millis(200)))
            .unwrap();
        assert!(sender.recv(&mut [0u8; 8]).is_err());
    }
    // The ones that have a connection go on.
    assert_eq!(ask(&senders[0], b"still"), b"STILL");
    assert_eq!(shout.sources().len(), 3);
}

/// What a sender writes while the caller's function has not joined its
/// connection yet is kept, and goes on in the order it came.
#[test]
fn what_a_sender_writes_before_it_is_joined_is_kept_in_order() {
    let shout = Shout::at("127.0.0.1:0");
    let to = shout.address;
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    let served = socket.local_addr().unwrap();
    let _serving = udp::serve(socket, 64, NEVER_QUIET, move |connection| {
        thread::sleep(Duration::from_millis(200));
        connection.join(toward(to));
    })
    .unwrap();

    let sender = toward(served);
    let words: [&[u8]; 4] = [b"one", b"two", b"three", b"four"];
    for word in words {
        sender.send(word).unwrap();
    }
    let mut answer = [0u8; 16];
    for word in words {
        let length = sender.recv(&mut answer).unwrap();
        assert_eq!(&answer[..length], word.to_ascii_uppercase());
    }
    assert_eq!(shout.heard(), words);
}

/// When nobody listens at the destination, the network says so. That ends
/// no connection: once somebody listens there, the same connection reaches
/// it.
#[test]
fn an_error_of_the_network_does_not_end_a_connection() {
    // An address where nobody listens: a socket had it, and gave it back.
    let nobody = UdpSocket::bind("127.0.0.1:0").unwrap();
    let to = nobody.local_addr().unwrap();
    drop(nobody);
    let (served, ended, serving) = serve("127.0.0.1", 64, NEVER_QUIET, to);

    let sender = toward(served);
    for _ in 0..3 {
        sender.send(b"lost").unwrap();
        thread::sleep(Duration::from_millis(50));
    }
    let shout = Shout::at(&to.to_string());
    assert_eq!(ask(&sender, b"heard"), b"HEARD");
    assert_eq!(shout.sources().len(), 1);

    // One connection carried it all: the three that were lost count as sent.
    drop(serving);
    assert_eq!(ended.try_recv(), Ok((1, (17, 5))));
    assert!(ended.try_recv().is_err());
}

/// Dropping it ends every connection and closes the socket, and returns
/// once the function of each connection has returned.
#[test]
fn dropping_it_ends_every_connection_and_closes_the_socket() {
    let shout = Shout::at("127.0.0.1:0");
    let (served, ended, serving) = serve("127.0.0.1", 64, NEVER_QUIET, shout.address);
    let senders: Vec<UdpSocket> = (0..5).map(|_| toward(served)).collect();
    for sender in &senders {
        assert_eq!(ask(sender, b"ping"), b"PING");
    }

    let started = Instant::now();
    drop(serving);
    assert!(started.elapsed() < PATIENCE);
    let numbers: BTreeSet<u64> = ended.try_iter().map(|(number, _)| number).collect();
    assert_eq!(numbers, (1..=5).collect());
    // The address is free: another socket takes it.
    UdpSocket::bind(served).unwrap();
}
