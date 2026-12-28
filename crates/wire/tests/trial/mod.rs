//! Starts a command in a test, gives the lines it prints as they come, and
//! kills it when the test lets go of it.

use std::io::{self, BufRead, BufReader, Read};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

/// How long a command is waited for: longer than a test takes, so that a
/// failure is not a hang.
const PATIENCE: Duration = Duration::from_secs(5);

/// A command that was started. It is killed when this is dropped.
pub struct Trial {
    command: Child,
    /// The lines that the command prints, as they come.
    printed: Receiver<String>,
}

/// Starts a command with nothing to read, and gathers the lines it prints.
pub fn start(command: &mut Command) -> io::Result<Trial> {
    let mut command = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let (sender, printed) = mpsc::channel();
    if let Some(output) = command.stdout.take() {
        thread::spawn(move || {
            for line in BufReader::new(output).lines().map_while(Result::ok) {
                let _ = sender.send(line);
            }
        });
    }
    Ok(Trial { command, printed })
}

impl Trial {
    /// The next line that the command prints. It is `None` when the command
    /// has ended without one more, or when none comes within five seconds.
    pub fn line(&self) -> Option<String> {
        self.printed.recv_timeout(PATIENCE).ok()
    }

    /// Sends `SIGTERM` to the running command without waiting for it.
    pub fn terminate(&self) {
        self.signal(libc::SIGTERM);
    }

    /// Sends `SIGHUP` to the running command without waiting for it.
    pub fn reload(&self) {
        self.signal(libc::SIGHUP);
    }

    fn signal(&self, sig: libc::c_int) {
        if let Ok(pid) = libc::pid_t::try_from(self.command.id()) {
            // SAFETY: `pid` is the positive process ID of our own child.
            unsafe {
                libc::kill(pid, sig);
            }
        }
    }

    /// Waits for the command to end by itself. Returns its status, which is
    /// `None` when a signal ended it, and what it wrote on its standard
    /// error. The whole is `None` when it goes on for five seconds.
    pub fn ended(mut self) -> Option<(Option<i32>, String)> {
        let asked = Instant::now();
        let status = loop {
            match self.command.try_wait() {
                Ok(Some(status)) => break status,
                Ok(None) if asked.elapsed() < PATIENCE => thread::sleep(Duration::from_millis(10)),
                _ => return None,
            }
        };
        let mut complaint = String::new();
        if let Some(mut errors) = self.command.stderr.take() {
            let _ = errors.read_to_string(&mut complaint);
        }
        Some((status.code(), complaint))
    }
}

impl Drop for Trial {
    fn drop(&mut self) {
        let _ = self.command.kill();
        let _ = self.command.wait();
    }
}
