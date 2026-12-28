//! Low-level Unix socket options and helpers shared across TCP, UDP, and
//! Linux `AF_VSOCK`: raw sockaddr conversion, TCP keepalive, `SO_REUSEPORT`,
//! outbound local-address binding, and timed non-blocking connects.

use std::io;
use std::mem;
use std::net::{
    IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, TcpListener, TcpStream,
    UdpSocket,
};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::ptr;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, poll};
use rustix::io::Errno;

use crate::idle;

/// TCP keepalive parameters applied to joined TCP sockets.
///
/// Unlike an idle timeout, keepalive probes detect silently dead peers
/// (crashed hosts or dropped NAT entries) without closing healthy quiet
/// connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Keepalive {
    /// How long a TCP connection may be quiet before the first probe is sent
    /// (`TCP_KEEPIDLE`, rounded up to at least 1 second).
    pub idle: Duration,
    /// Delay between unanswered probes (`TCP_KEEPINTVL`, at least 1 second).
    pub interval: Duration,
    /// Number of unanswered probes before the connection is dropped
    /// (`TCP_KEEPCNT`, at least 1).
    pub count: u32,
}

impl Keepalive {
    /// Builds keepalive parameters from explicit `idle`, `interval`, and probe
    /// `count` (clamping `idle` and `interval` to at least 1 second, and
    /// `count` to at least 1).
    pub fn new(idle: Duration, interval: Duration, count: u32) -> Keepalive {
        Keepalive {
            idle: idle.max(Duration::from_secs(1)),
            interval: interval.max(Duration::from_secs(1)),
            count: count.max(1),
        }
    }

    /// Builds keepalive parameters from an idle time, sending 3 probes spaced
    /// at one-third of `idle` (at least 1 second apart).
    pub fn from_idle(idle: Duration) -> Keepalive {
        let idle = idle.max(Duration::from_secs(1));
        let interval = (idle / 3).max(Duration::from_secs(1));
        Keepalive::new(idle, interval, 3)
    }
}

#[cfg(target_os = "linux")]
const TCP_KEEPIDLE_OPT: libc::c_int = libc::TCP_KEEPIDLE;
#[cfg(target_os = "macos")]
const TCP_KEEPIDLE_OPT: libc::c_int = libc::TCP_KEEPALIVE;

/// Enables `SO_KEEPALIVE`, `TCP_KEEPIDLE`/`TCP_KEEPALIVE`, `TCP_KEEPINTVL`,
/// and `TCP_KEEPCNT` on a TCP socket file descriptor.
pub(crate) fn apply_keepalive(fd: BorrowedFd<'_>, keepalive: Keepalive) -> io::Result<()> {
    let raw = fd.as_raw_fd();
    let on: libc::c_int = 1;
    let idle = secs_c_int(keepalive.idle);
    let interval = secs_c_int(keepalive.interval);
    let count = keepalive.count.clamp(1, libc::c_int::MAX as u32) as libc::c_int;
    set_int_opt(raw, libc::SOL_SOCKET, libc::SO_KEEPALIVE, on)?;
    set_int_opt(raw, libc::IPPROTO_TCP, TCP_KEEPIDLE_OPT, idle)?;
    set_int_opt(raw, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, interval)?;
    set_int_opt(raw, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, count)
}

/// Binds a TCP listening socket with `SO_REUSEADDR` and `SO_REUSEPORT` so
/// multiple independent [`Serving`](crate::Serving) loops can share one port
/// across cores.
pub(crate) fn bind_tcp_reuseport(addr: SocketAddr) -> io::Result<TcpListener> {
    let domain = domain_of(addr);
    let fd = open_socket(domain, libc::SOCK_STREAM, false)?;
    set_int_opt(fd.as_raw_fd(), libc::SOL_SOCKET, libc::SO_REUSEADDR, 1)?;
    set_int_opt(fd.as_raw_fd(), libc::SOL_SOCKET, libc::SO_REUSEPORT, 1)?;
    bind_raw(fd.as_fd(), addr)?;
    // SAFETY: `fd` is a valid bound stream socket.
    let rc = unsafe { libc::listen(fd.as_raw_fd(), 1024) };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` is an owned listening TCP socket transferred to `TcpListener`.
    Ok(unsafe { TcpListener::from_raw_fd(into_raw(fd)) })
}

/// Binds a UDP socket with `SO_REUSEADDR` and `SO_REUSEPORT` so multiple
/// independent [`Serving`](crate::Serving) loops can share one port across
/// cores.
pub(crate) fn bind_udp_reuseport(addr: SocketAddr) -> io::Result<UdpSocket> {
    let domain = domain_of(addr);
    let fd = open_socket(domain, libc::SOCK_DGRAM, false)?;
    set_int_opt(fd.as_raw_fd(), libc::SOL_SOCKET, libc::SO_REUSEADDR, 1)?;
    set_int_opt(fd.as_raw_fd(), libc::SOL_SOCKET, libc::SO_REUSEPORT, 1)?;
    bind_raw(fd.as_fd(), addr)?;
    // SAFETY: `fd` is an owned bound UDP socket transferred to `UdpSocket`.
    Ok(unsafe { UdpSocket::from_raw_fd(into_raw(fd)) })
}

/// Connects a TCP stream to `target` from local IP `source` within `timeout`.
pub(crate) fn connect_tcp_from(
    source: IpAddr,
    target: SocketAddr,
    timeout: Duration,
) -> io::Result<TcpStream> {
    if source.is_ipv4() != target.is_ipv4() {
        return Err(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            "source IP family does not match target address",
        ));
    }
    let domain = domain_of(target);
    let fd = open_socket(domain, libc::SOCK_STREAM, true)?;
    bind_raw(fd.as_fd(), SocketAddr::new(source, 0))?;
    let (raw, len) = raw_sockaddr(target);
    connect_nonblocking(fd.as_fd(), ptr::from_ref(&raw).cast(), len, timeout)?;
    set_nonblocking(fd.as_fd(), false)?;
    // SAFETY: `fd` is an owned connected blocking TCP socket.
    Ok(unsafe { TcpStream::from_raw_fd(into_raw(fd)) })
}

/// Opens a UDP socket bound to local IP `source` (ephemeral port) and
/// connected to `target`.
pub(crate) fn connect_udp_from(source: IpAddr, target: SocketAddr) -> io::Result<UdpSocket> {
    if source.is_ipv4() != target.is_ipv4() {
        return Err(io::Error::new(
            io::ErrorKind::AddrNotAvailable,
            "source IP family does not match target address",
        ));
    }
    let socket = UdpSocket::bind(SocketAddr::new(source, 0))?;
    socket.connect(target)?;
    Ok(socket)
}

/// Completes a non-blocking `connect(2)` call within `timeout`.
pub(crate) fn connect_nonblocking(
    fd: BorrowedFd<'_>,
    addr: *const libc::sockaddr,
    len: libc::socklen_t,
    timeout: Duration,
) -> io::Result<()> {
    // SAFETY: `fd` is valid and `addr` points to `len` initialized sockaddr bytes.
    let rc = unsafe { libc::connect(fd.as_raw_fd(), addr, len) };
    if rc == 0 {
        return Ok(());
    }
    let error = io::Error::last_os_error();
    if error.raw_os_error() != Some(libc::EINPROGRESS) {
        return Err(error);
    }
    let deadline = Instant::now() + timeout;
    loop {
        let Some(left) = deadline.checked_duration_since(Instant::now()) else {
            return Err(io::Error::new(io::ErrorKind::TimedOut, "connect timed out"));
        };
        let spec = idle::timespec(Some(left));
        let mut watch = [PollFd::new(&fd, PollFlags::OUT)];
        match poll(&mut watch, spec.as_ref()) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::TimedOut, "connect timed out")),
            Ok(_) => break,
            Err(Errno::INTR) => {}
            Err(err) => return Err(err.into()),
        }
    }
    let mut so_error: libc::c_int = 0;
    let mut opt_len = size_of::<libc::c_int>() as libc::socklen_t;
    // SAFETY: `so_error` is a valid `c_int` matching `opt_len`.
    let rc = unsafe {
        libc::getsockopt(
            fd.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_ERROR,
            ptr::from_mut(&mut so_error).cast(),
            &raw mut opt_len,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    if so_error != 0 {
        return Err(io::Error::from_raw_os_error(so_error));
    }
    Ok(())
}

/// Duplicates a file descriptor with `FD_CLOEXEC` set atomically.
#[cfg(target_os = "linux")]
pub(crate) fn dup_cloexec(fd: BorrowedFd<'_>) -> io::Result<OwnedFd> {
    // SAFETY: `F_DUPFD_CLOEXEC` takes a minimum fd number (`0`) and returns a
    // new owned descriptor or `-1`.
    let dup = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 0) };
    if dup < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `dup` is a freshly duplicated valid owned descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(dup) })
}

/// Sets `FD_CLOEXEC` on a file descriptor.
#[cfg(not(target_os = "linux"))]
pub(crate) fn set_cloexec(fd: BorrowedFd<'_>) -> io::Result<()> {
    // SAFETY: `F_SETFD` with `FD_CLOEXEC` is safe on any valid fd.
    let rc = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, libc::FD_CLOEXEC) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Creates a non-blocking, close-on-exec pipe pair `(read, write)`.
#[cfg(not(target_os = "linux"))]
pub(crate) fn pipe_cloexec_nonblock() -> io::Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0 as libc::c_int; 2];
    // SAFETY: `fds` is a valid 2-element `c_int` array.
    if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `pipe` succeeded and returned two newly created descriptors.
    let read_fd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let write_fd = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    set_cloexec(read_fd.as_fd())?;
    set_cloexec(write_fd.as_fd())?;
    set_nonblocking(read_fd.as_fd(), true)?;
    set_nonblocking(write_fd.as_fd(), true)?;
    Ok((read_fd, write_fd))
}

/// Sets or clears `O_NONBLOCK` on a file descriptor.
pub(crate) fn set_nonblocking(fd: BorrowedFd<'_>, nonblocking: bool) -> io::Result<()> {
    let flag: libc::c_int = i32::from(nonblocking);
    // SAFETY: `FIONBIO` takes a pointer to `c_int`.
    let rc = unsafe { libc::ioctl(fd.as_raw_fd(), libc::FIONBIO, &raw const flag) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Sets `SO_RCVTIMEO` or `SO_SNDTIMEO` on a socket file descriptor.
#[cfg(any(target_os = "linux", test))]
pub(crate) fn set_timeout(
    fd: BorrowedFd<'_>,
    option: libc::c_int,
    dur: Option<Duration>,
) -> io::Result<()> {
    let tv = match dur {
        Some(d) if d.is_zero() => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot set a 0 duration timeout",
            ));
        }
        Some(d) => {
            let mut tv = libc::timeval {
                tv_sec: clamp_timeval_field(d.as_secs()),
                tv_usec: clamp_timeval_field(u64::from(d.subsec_micros())),
            };
            if tv.tv_sec == 0 && tv.tv_usec == 0 {
                tv.tv_usec = 1;
            }
            tv
        }
        None => libc::timeval {
            tv_sec: 0,
            tv_usec: 0,
        },
    };
    // SAFETY: `SO_RCVTIMEO` and `SO_SNDTIMEO` take a `libc::timeval`.
    let rc = unsafe {
        libc::setsockopt(
            fd.as_raw_fd(),
            libc::SOL_SOCKET,
            option,
            ptr::from_ref(&tv).cast(),
            size_of::<libc::timeval>() as libc::socklen_t,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// An address as the system holds it, and how many bytes of it count.
pub(crate) fn raw_sockaddr(address: SocketAddr) -> (libc::sockaddr_storage, libc::socklen_t) {
    // SAFETY: every field is a number, for which zero is a value.
    let mut storage: libc::sockaddr_storage = unsafe { mem::zeroed() };
    let length = match address {
        SocketAddr::V4(address) => {
            // SAFETY: as above.
            let mut inside: libc::sockaddr_in = unsafe { mem::zeroed() };
            #[cfg(target_os = "macos")]
            {
                inside.sin_len = size_of::<libc::sockaddr_in>() as u8;
            }
            inside.sin_family = libc::AF_INET as libc::sa_family_t;
            inside.sin_port = address.port().to_be();
            inside.sin_addr.s_addr = u32::from(*address.ip()).to_be();
            // SAFETY: `storage` is sized and aligned for any sockaddr family.
            unsafe { ptr::write(ptr::from_mut(&mut storage).cast(), inside) };
            size_of::<libc::sockaddr_in>()
        }
        SocketAddr::V6(address) => {
            // SAFETY: as above.
            let mut inside: libc::sockaddr_in6 = unsafe { mem::zeroed() };
            #[cfg(target_os = "macos")]
            {
                inside.sin6_len = size_of::<libc::sockaddr_in6>() as u8;
            }
            inside.sin6_family = libc::AF_INET6 as libc::sa_family_t;
            inside.sin6_port = address.port().to_be();
            inside.sin6_flowinfo = address.flowinfo();
            inside.sin6_addr.s6_addr = address.ip().octets();
            inside.sin6_scope_id = address.scope_id();
            // SAFETY: `storage` is sized and aligned for any sockaddr family.
            unsafe { ptr::write(ptr::from_mut(&mut storage).cast(), inside) };
            size_of::<libc::sockaddr_in6>()
        }
    };
    (storage, length as libc::socklen_t)
}

/// The address that the system wrote, or `None` for a family that is
/// neither IPv4 nor IPv6.
pub(crate) fn socket_addr(storage: &libc::sockaddr_storage) -> Option<SocketAddr> {
    match libc::c_int::from(storage.ss_family) {
        libc::AF_INET => {
            // SAFETY: the family says which address the storage holds.
            let inside: libc::sockaddr_in = unsafe { ptr::read(ptr::from_ref(storage).cast()) };
            let host = Ipv4Addr::from(u32::from_be(inside.sin_addr.s_addr));
            let port = u16::from_be(inside.sin_port);
            Some(SocketAddr::V4(SocketAddrV4::new(host, port)))
        }
        libc::AF_INET6 => {
            // SAFETY: the family says which address the storage holds.
            let inside: libc::sockaddr_in6 = unsafe { ptr::read(ptr::from_ref(storage).cast()) };
            let host = Ipv6Addr::from(inside.sin6_addr.s6_addr);
            let port = u16::from_be(inside.sin6_port);
            let (flow, scope) = (inside.sin6_flowinfo, inside.sin6_scope_id);
            Some(SocketAddr::V6(SocketAddrV6::new(host, port, flow, scope)))
        }
        _ => None,
    }
}

pub(crate) fn open_socket(
    domain: libc::c_int,
    ty: libc::c_int,
    nonblocking: bool,
) -> io::Result<OwnedFd> {
    #[cfg(target_os = "linux")]
    {
        let mut flags = ty | libc::SOCK_CLOEXEC;
        if nonblocking {
            flags |= libc::SOCK_NONBLOCK;
        }
        // SAFETY: creates a new socket descriptor; checked for `< 0` before wrapping.
        let fd = unsafe { libc::socket(domain, flags, 0) };
        if fd < 0 {
            Err(io::Error::last_os_error())
        } else {
            // SAFETY: `fd` is a newly created valid file descriptor.
            Ok(unsafe { OwnedFd::from_raw_fd(fd) })
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        // SAFETY: creates a new socket descriptor; checked for `< 0` before wrapping.
        let raw = unsafe { libc::socket(domain, ty, 0) };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `raw` is a newly created valid file descriptor.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        set_cloexec(fd.as_fd())?;
        if nonblocking {
            set_nonblocking(fd.as_fd(), true)?;
        }
        let _ = set_int_opt(fd.as_raw_fd(), libc::SOL_SOCKET, libc::SO_NOSIGPIPE, 1);
        Ok(fd)
    }
}

fn bind_raw(fd: BorrowedFd<'_>, addr: SocketAddr) -> io::Result<()> {
    let (raw, len) = raw_sockaddr(addr);
    // SAFETY: `raw` holds `len` valid sockaddr bytes for `fd`.
    let rc = unsafe { libc::bind(fd.as_raw_fd(), ptr::from_ref(&raw).cast(), len) };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn set_int_opt(
    fd: libc::c_int,
    level: libc::c_int,
    option: libc::c_int,
    value: libc::c_int,
) -> io::Result<()> {
    // SAFETY: all options used here take a `c_int`.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            level,
            option,
            ptr::from_ref(&value).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn domain_of(addr: SocketAddr) -> libc::c_int {
    match addr {
        SocketAddr::V4(_) => libc::AF_INET,
        SocketAddr::V6(_) => libc::AF_INET6,
    }
}

fn secs_c_int(d: Duration) -> libc::c_int {
    d.as_secs().clamp(1, libc::c_int::MAX as u64) as libc::c_int
}

#[cfg(any(target_os = "linux", test))]
trait TimevalField: Copy {
    fn from_u64_clamped(value: u64) -> Self;
}

#[cfg(any(target_os = "linux", test))]
impl TimevalField for i32 {
    fn from_u64_clamped(value: u64) -> Self {
        i32::try_from(value).unwrap_or(i32::MAX)
    }
}

#[cfg(any(target_os = "linux", test))]
impl TimevalField for i64 {
    fn from_u64_clamped(value: u64) -> Self {
        i64::try_from(value).unwrap_or(i64::MAX)
    }
}

#[cfg(any(target_os = "linux", test))]
fn clamp_timeval_field<T: TimevalField>(value: u64) -> T {
    T::from_u64_clamped(value)
}

fn into_raw(fd: OwnedFd) -> libc::c_int {
    use std::os::fd::IntoRawFd;
    fd.into_raw_fd()
}

#[cfg(test)]
mod tests {
    use std::os::unix::net::UnixStream;

    use super::*;

    #[test]
    fn keepalive_clamps_minimums_and_from_idle_derives_interval() {
        let clamped = Keepalive::new(Duration::ZERO, Duration::from_millis(500), 0);
        assert_eq!(clamped.idle, Duration::from_secs(1));
        assert_eq!(clamped.interval, Duration::from_secs(1));
        assert_eq!(clamped.count, 1);

        let short = Keepalive::from_idle(Duration::from_millis(200));
        assert_eq!(short.idle, Duration::from_secs(1));
        assert_eq!(short.interval, Duration::from_secs(1));
        assert_eq!(short.count, 3);

        let long = Keepalive::from_idle(Duration::from_secs(90));
        assert_eq!(long.idle, Duration::from_secs(90));
        assert_eq!(long.interval, Duration::from_secs(30));
        assert_eq!(long.count, 3);

        assert_eq!(secs_c_int(Duration::ZERO), 1);
        assert_eq!(secs_c_int(Duration::MAX), libc::c_int::MAX);
    }

    #[test]
    fn sockaddr_round_trips_v4_v6_and_rejects_other_families() {
        let samples = [
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 8080)),
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0)),
            SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::BROADCAST, u16::MAX)),
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 443, 0x1234, 7)),
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 0, 0, 0)),
        ];
        for addr in samples {
            let (raw, len) = raw_sockaddr(addr);
            match addr {
                SocketAddr::V4(_) => assert_eq!(len as usize, size_of::<libc::sockaddr_in>()),
                SocketAddr::V6(_) => assert_eq!(len as usize, size_of::<libc::sockaddr_in6>()),
            }
            assert_eq!(socket_addr(&raw), Some(addr));
        }

        // SAFETY: zeroed `sockaddr_storage` is valid POD.
        let mut other: libc::sockaddr_storage = unsafe { mem::zeroed() };
        other.ss_family = libc::AF_UNIX as libc::sa_family_t;
        assert_eq!(socket_addr(&other), None);
    }

    #[test]
    fn set_timeout_rejects_zero_and_clamps_sub_microsecond() {
        let (a, _b) = UnixStream::pair().unwrap();
        let err = set_timeout(a.as_fd(), libc::SO_RCVTIMEO, Some(Duration::ZERO)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

        set_timeout(a.as_fd(), libc::SO_RCVTIMEO, Some(Duration::from_nanos(1))).unwrap();
        set_timeout(a.as_fd(), libc::SO_RCVTIMEO, None).unwrap();
        // Verify clamping helper does not overflow at `u64::MAX`.
        assert_eq!(clamp_timeval_field::<i32>(u64::MAX), i32::MAX);
        assert_eq!(clamp_timeval_field::<i64>(u64::MAX), i64::MAX);
    }
}
