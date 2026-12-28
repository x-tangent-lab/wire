//! Linux `AF_VSOCK` streams: serves a listening vsock socket, and joins each
//! connection it accepts to another stream (TCP, Unix, or vsock).

use std::fmt;
use std::io::{self, Read, Write};
use std::mem;
use std::net::Shutdown;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::ptr;
use std::str::FromStr;
use std::time::Duration;

use crate::socket::{self, Keepalive};
use crate::stream::carried::Carried;
use crate::stream::{self, Listening, Stream};
use crate::{Config, Serving};

/// Wildcard CID matching any context ID when binding.
pub const CID_ANY: u32 = libc::VMADDR_CID_ANY;

/// Hypervisor CID (`0`).
pub const CID_HYPERVISOR: u32 = libc::VMADDR_CID_HYPERVISOR;

/// Loopback CID (`1`) for local vsock testing on the same host.
pub const CID_LOCAL: u32 = libc::VMADDR_CID_LOCAL;

/// Host CID (`2`) reached from inside a guest VM.
pub const CID_HOST: u32 = libc::VMADDR_CID_HOST;

/// Wildcard port (`u32::MAX`) asking the kernel to pick a free port on bind.
pub const PORT_ANY: u32 = u32::MAX;

/// A Linux `AF_VSOCK` context ID and port.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Addr {
    /// Context identifier (e.g. [`CID_ANY`], [`CID_LOCAL`], [`CID_HOST`], or a guest CID).
    pub cid: u32,
    /// Port number (or [`PORT_ANY`] when asking the kernel to choose a free port).
    pub port: u32,
}

impl Addr {
    /// Creates a vsock address from a CID and port.
    pub const fn new(cid: u32, port: u32) -> Addr {
        Addr { cid, port }
    }
}

impl fmt::Display for Addr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "vsock://{}:{}", self.cid, self.port)
    }
}

/// Error returned when parsing a [`vsock::Addr`](Addr) from text fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseAddrError(String);

impl fmt::Display for ParseAddrError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ParseAddrError {}

impl FromStr for Addr {
    type Err = ParseAddrError;

    /// Parses `vsock://<cid>:<port>`, where `<cid>` is `any`, `local`, `host`,
    /// `hypervisor`, or a 32-bit unsigned integer, and `<port>` is `any` or a
    /// 32-bit unsigned integer.
    fn from_str(text: &str) -> Result<Addr, ParseAddrError> {
        let rest = text
            .strip_prefix("vsock://")
            .ok_or_else(|| ParseAddrError("expected `vsock://<cid>:<port>`".into()))?;
        let (cid_text, port_text) = rest
            .rsplit_once(':')
            .ok_or_else(|| ParseAddrError("expected `vsock://<cid>:<port>`".into()))?;
        let cid = match cid_text {
            "any" => CID_ANY,
            "hypervisor" => CID_HYPERVISOR,
            "local" => CID_LOCAL,
            "host" => CID_HOST,
            other => other
                .parse::<u32>()
                .map_err(|_| ParseAddrError(format!("invalid vsock CID `{other}`")))?,
        };
        let port = match port_text {
            "any" => PORT_ANY,
            other => other
                .parse::<u32>()
                .map_err(|_| ParseAddrError(format!("invalid vsock port `{other}`")))?,
        };
        Ok(Addr { cid, port })
    }
}

/// A listening `AF_VSOCK` stream socket.
#[derive(Debug)]
pub struct VsockListener {
    fd: OwnedFd,
}

impl VsockListener {
    /// Binds and listens at `addr`. Pass [`PORT_ANY`] as the port to let the
    /// kernel choose a free ephemeral port.
    pub fn bind(addr: Addr) -> io::Result<VsockListener> {
        let fd = socket::open_socket(libc::AF_VSOCK, libc::SOCK_STREAM | libc::SOCK_CLOEXEC)?;
        let raw = raw_vm(addr);
        // SAFETY: `raw` is a fully initialized `sockaddr_vm`.
        let rc = unsafe {
            libc::bind(
                fd.as_raw_fd(),
                ptr::from_ref(&raw).cast(),
                size_of::<libc::sockaddr_vm>() as libc::socklen_t,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` is a valid bound vsock stream socket.
        let rc = unsafe { libc::listen(fd.as_raw_fd(), 1024) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(VsockListener { fd })
    }

    /// Returns the local address this listener is bound to.
    pub fn local_addr(&self) -> io::Result<Addr> {
        sockname(self.fd.as_fd(), libc::getsockname)
    }

    /// Accepts one incoming vsock connection.
    pub fn accept(&self) -> io::Result<(VsockStream, Addr)> {
        // SAFETY: zeroed `sockaddr_vm` is valid storage for `accept4`.
        let mut peer: libc::sockaddr_vm = unsafe { mem::zeroed() };
        let mut len = size_of::<libc::sockaddr_vm>() as libc::socklen_t;
        // SAFETY: `peer` holds `len` writable bytes; `SOCK_CLOEXEC` prevents leaks across exec.
        let fd = unsafe {
            libc::accept4(
                self.fd.as_raw_fd(),
                ptr::from_mut(&mut peer).cast(),
                &raw mut len,
                libc::SOCK_CLOEXEC,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fd` is a newly accepted valid file descriptor.
        let stream = VsockStream {
            fd: unsafe { OwnedFd::from_raw_fd(fd) },
        };
        Ok((stream, Addr::new(peer.svm_cid, peer.svm_port)))
    }

    /// Moves this listener into or out of non-blocking mode.
    pub fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        socket::set_nonblocking(self.fd.as_fd(), nonblocking)
    }
}

impl AsFd for VsockListener {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl From<OwnedFd> for VsockListener {
    fn from(fd: OwnedFd) -> VsockListener {
        VsockListener { fd }
    }
}

impl From<VsockListener> for OwnedFd {
    fn from(listener: VsockListener) -> OwnedFd {
        listener.fd
    }
}

impl Listening for VsockListener {
    type Client = VsockStream;

    fn never_wait(&self) -> io::Result<()> {
        self.set_nonblocking(true)
    }

    fn accept(&self) -> io::Result<VsockStream> {
        let (client, _) = VsockListener::accept(self)?;
        client.set_nonblocking(false)?;
        Ok(client)
    }
}

/// A connected `AF_VSOCK` stream socket.
#[derive(Debug)]
pub struct VsockStream {
    fd: OwnedFd,
}

impl VsockStream {
    /// Connects to a listening vsock socket at `addr`.
    pub fn connect(addr: Addr) -> io::Result<VsockStream> {
        let fd = socket::open_socket(libc::AF_VSOCK, libc::SOCK_STREAM | libc::SOCK_CLOEXEC)?;
        let raw = raw_vm(addr);
        // SAFETY: `raw` is a fully initialized `sockaddr_vm`.
        let rc = unsafe {
            libc::connect(
                fd.as_raw_fd(),
                ptr::from_ref(&raw).cast(),
                size_of::<libc::sockaddr_vm>() as libc::socklen_t,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(VsockStream { fd })
    }

    /// Connects to a listening vsock socket at `addr` within `timeout`.
    pub fn connect_timeout(addr: Addr, timeout: Duration) -> io::Result<VsockStream> {
        let fd = socket::open_socket(
            libc::AF_VSOCK,
            libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
        )?;
        let raw = raw_vm(addr);
        socket::connect_nonblocking(
            fd.as_fd(),
            ptr::from_ref(&raw).cast(),
            size_of::<libc::sockaddr_vm>() as libc::socklen_t,
            timeout,
        )?;
        socket::set_nonblocking(fd.as_fd(), false)?;
        Ok(VsockStream { fd })
    }

    /// Returns the local vsock address of this stream.
    pub fn local_addr(&self) -> io::Result<Addr> {
        sockname(self.fd.as_fd(), libc::getsockname)
    }

    /// Returns the remote vsock address of this stream.
    pub fn peer_addr(&self) -> io::Result<Addr> {
        sockname(self.fd.as_fd(), libc::getpeername)
    }

    /// Shuts down the read, write, or both halves of this stream.
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        let how = match how {
            Shutdown::Read => libc::SHUT_RD,
            Shutdown::Write => libc::SHUT_WR,
            Shutdown::Both => libc::SHUT_RDWR,
        };
        // SAFETY: `self.fd` is a valid socket descriptor.
        let rc = unsafe { libc::shutdown(self.fd.as_raw_fd(), how) };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    /// Moves this stream into or out of non-blocking mode.
    pub fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        socket::set_nonblocking(self.fd.as_fd(), nonblocking)
    }

    /// Sets the read timeout (`SO_RCVTIMEO`) on this stream.
    pub fn set_read_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        socket::set_timeout(self.fd.as_fd(), libc::SO_RCVTIMEO, dur)
    }

    /// Creates a new independently owned handle to the underlying vsock
    /// socket.
    pub fn try_clone(&self) -> io::Result<VsockStream> {
        Ok(VsockStream {
            fd: socket::dup_cloexec(self.fd.as_fd())?,
        })
    }

    /// Sets the write timeout (`SO_SNDTIMEO`) on this stream.
    pub fn set_write_timeout(&self, dur: Option<Duration>) -> io::Result<()> {
        socket::set_timeout(self.fd.as_fd(), libc::SO_SNDTIMEO, dur)
    }
}

impl AsFd for VsockStream {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl From<OwnedFd> for VsockStream {
    fn from(fd: OwnedFd) -> VsockStream {
        VsockStream { fd }
    }
}

impl From<VsockStream> for OwnedFd {
    fn from(stream: VsockStream) -> OwnedFd {
        stream.fd
    }
}

impl Read for &VsockStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // SAFETY: `buf` is valid writable memory for `buf.len()` bytes.
        let n = unsafe { libc::read(self.fd.as_raw_fd(), buf.as_mut_ptr().cast(), buf.len()) };
        usize::try_from(n).map_err(|_| io::Error::last_os_error())
    }
}

impl Read for VsockStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&*self).read(buf)
    }
}

impl Write for &VsockStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        // SAFETY: `buf` is valid readable memory for `buf.len()` bytes.
        let n = unsafe { libc::write(self.fd.as_raw_fd(), buf.as_ptr().cast(), buf.len()) };
        usize::try_from(n).map_err(|_| io::Error::last_os_error())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Write for VsockStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (&*self).write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Stream for VsockStream {}

impl Carried for VsockStream {
    fn read_once(&self, buffer: &mut [u8]) -> io::Result<usize> {
        (&*self).read(buffer)
    }

    fn write_once(&self, bytes: &[u8]) -> io::Result<usize> {
        (&*self).write(bytes)
    }

    fn end(&self, how: Shutdown) {
        let _ = self.shutdown(how);
    }

    fn prepare_joined(&self, _keepalive: Option<Keepalive>) -> io::Result<()> {
        let _ = self.set_read_timeout(None);
        let _ = self.set_write_timeout(None);
        self.set_nonblocking(true)
    }
}

/// A connection that a listening vsock socket accepted, which the caller's
/// function decides what to do with.
pub type Connection = stream::Connection<VsockStream>;

/// Serves `listener` on an `epoll` loop configured by `config`: gives each
/// connection it accepts to `each`, on a cached worker thread.
pub fn serve(
    listener: VsockListener,
    config: Config,
    each: impl Fn(Connection) + Send + Sync + 'static,
) -> io::Result<Serving> {
    stream::serve(listener, config, each)
}

fn raw_vm(addr: Addr) -> libc::sockaddr_vm {
    // SAFETY: zeroed `sockaddr_vm` initializes all padding/reserved fields.
    let mut vm: libc::sockaddr_vm = unsafe { mem::zeroed() };
    vm.svm_family = libc::AF_VSOCK as libc::sa_family_t;
    vm.svm_cid = addr.cid;
    vm.svm_port = addr.port;
    vm
}

fn sockname(
    fd: BorrowedFd<'_>,
    query: unsafe extern "C" fn(
        libc::c_int,
        *mut libc::sockaddr,
        *mut libc::socklen_t,
    ) -> libc::c_int,
) -> io::Result<Addr> {
    // SAFETY: zeroed `sockaddr_vm` is valid writable storage for `getsockname`/`getpeername`.
    let mut vm: libc::sockaddr_vm = unsafe { mem::zeroed() };
    let mut len = size_of::<libc::sockaddr_vm>() as libc::socklen_t;
    // SAFETY: `vm` has `len` bytes available.
    let rc = unsafe { query(fd.as_raw_fd(), ptr::from_mut(&mut vm).cast(), &raw mut len) };
    if rc == 0 {
        Ok(Addr::new(vm.svm_cid, vm.svm_port))
    } else {
        Err(io::Error::last_os_error())
    }
}
