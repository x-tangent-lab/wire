//! The `port-forward` command: listens at the address that a file names, and
//! carries each connection to the address that the file names for it.

use std::env;
use std::error::Error;
use std::io::{self, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::ExitCode;
use std::thread;
use std::time::Duration;

use port_forward::Serving;
use serde::Deserialize;

/// What a file describes.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Serve {
    /// The address to listen on. With port 0, the system chooses a free one.
    listen: SocketAddr,
    /// The address that each connection is carried to.
    to: SocketAddr,
    /// How long that address may take to accept a connection.
    #[serde(with = "humantime_serde", default = "ten_seconds")]
    connect_limit: Duration,
    /// How many connections are carried at the same time.
    #[serde(default = "sixty_four")]
    max_connections: usize,
}

/// The limit on connecting of a file that names none.
fn ten_seconds() -> Duration {
    Duration::from_secs(10)
}

/// The number of connections at once of a file that names none.
fn sixty_four() -> usize {
    64
}

fn main() -> ExitCode {
    let failure = match cli_support::file("port-forward", "serve", env::args_os().skip(1)) {
        Ok(file) => match start(&file) {
            // The connections are carried on other threads, until the
            // command is killed.
            Ok(_serving) => loop {
                thread::park();
            },
            Err(error) => error.to_string(),
        },
        Err(usage) => usage,
    };
    eprintln!("port-forward: {failure}");
    ExitCode::FAILURE
}

/// Starts to serve what a file describes, and says where it listens.
fn start(file: &Path) -> Result<Serving, Box<dyn Error>> {
    let serve: Serve = cli_support::read(file)?;
    let Serve { listen, to, .. } = serve;
    let listener = TcpListener::bind(listen).map_err(|error| format!("{listen}: {error}"))?;
    say(&format!("listening on {}", listener.local_addr()?));
    let each = move |connection: port_forward::Connection<'_>| {
        let number = connection.number();
        match TcpStream::connect_timeout(&to, serve.connect_limit) {
            Ok(reached) => {
                say(&format!("{number} joined"));
                let (sent, received) = connection.join(reached);
                say(&format!("{number} ended sent {sent} received {received}"));
            }
            Err(error) => say(&format!("{number} unreachable: {error}")),
        }
    };
    Ok(port_forward::serve(listener, serve.max_connections, each)?)
}

/// Prints one line. A reader that has left is not an error.
fn say(line: &str) {
    let _ = writeln!(io::stdout(), "{line}");
}
