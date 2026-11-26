//! One datagram of a UDP socket, with the local address it was sent to.
//!
//! A socket that is bound to every address of a machine receives datagrams
//! for each of them. Its answer has to leave from the address that the
//! sender wrote to, or the sender does not take it for an answer. The
//! system says that address with each datagram when asked, and sends from
//! the address it is told.

use std::io;
use std::mem;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6, UdpSocket};
use std::os::fd::AsRawFd;
use std::ptr;

/// Room for the message that carries a local address, of either family,
/// aligned as its header has to be.
#[repr(C, align(8))]
struct Control([u8; 64]);

/// One datagram that a socket received.
pub(crate) struct Received {
    /// How many bytes it has.
    pub length: usize,
    /// Who sent it.
    pub from: SocketAddr,
    /// The address of the socket that it was sent to, when the system says.
    pub to: Option<IpAddr>,
}

/// Makes a socket say, with each datagram it receives, which local address
/// the datagram was sent to.
pub(crate) fn say_local_address(socket: &UdpSocket) -> io::Result<()> {
    let (level, option) = match socket.local_addr()? {
        SocketAddr::V4(_) => (libc::IPPROTO_IP, libc::IP_PKTINFO),
        SocketAddr::V6(_) => (libc::IPPROTO_IPV6, libc::IPV6_RECVPKTINFO),
    };
    let on: libc::c_int = 1;
    // SAFETY: both options take an int, which `on` is for the whole call.
    let set = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            option,
            ptr::from_ref(&on).cast(),
            size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if set == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Receives one datagram into `buffer`, without waiting on a socket that
/// does not wait.
pub(crate) fn receive(socket: &UdpSocket, buffer: &mut [u8]) -> io::Result<Received> {
    // SAFETY: every field of these two is a number or a pointer, for which
    // zero is a value.
    let mut name: libc::sockaddr_storage = unsafe { mem::zeroed() };
    let mut message: libc::msghdr = unsafe { mem::zeroed() };
    let mut control = Control([0; 64]);
    let mut piece = libc::iovec {
        iov_base: buffer.as_mut_ptr().cast(),
        iov_len: buffer.len(),
    };
    message.msg_name = ptr::from_mut(&mut name).cast();
    message.msg_namelen = size_of::<libc::sockaddr_storage>() as libc::socklen_t;
    message.msg_iov = &raw mut piece;
    message.msg_iovlen = 1;
    message.msg_control = control.0.as_mut_ptr().cast();
    message.msg_controllen = control.0.len();
    // SAFETY: the message points at `name`, `buffer` and `control`, which
    // live through the call, with the sizes they have.
    let length = unsafe { libc::recvmsg(socket.as_raw_fd(), &raw mut message, 0) };
    let length = usize::try_from(length).map_err(|_| io::Error::last_os_error())?;

    let mut to = None;
    // SAFETY: the system filled `control` up to the length it set, and these
    // macros walk the headers it wrote there. What a header carries is read
    // as bytes, since it may not be aligned.
    unsafe {
        let mut header = libc::CMSG_FIRSTHDR(&raw const message);
        while !header.is_null() {
            let carried = libc::CMSG_DATA(header);
            match ((*header).cmsg_level, (*header).cmsg_type) {
                (libc::IPPROTO_IP, libc::IP_PKTINFO) => {
                    let about: libc::in_pktinfo = ptr::read_unaligned(carried.cast());
                    // The address to answer from, in the order of the network.
                    let address = u32::from_be(about.ipi_spec_dst.s_addr);
                    to = Some(IpAddr::V4(Ipv4Addr::from(address)));
                }
                (libc::IPPROTO_IPV6, libc::IPV6_PKTINFO) => {
                    let about: libc::in6_pktinfo = ptr::read_unaligned(carried.cast());
                    to = Some(IpAddr::V6(Ipv6Addr::from(about.ipi6_addr.s6_addr)));
                }
                _ => {}
            }
            header = libc::CMSG_NXTHDR(&raw const message, header);
        }
    }
    let from = address(&name).ok_or(io::ErrorKind::InvalidData)?;
    Ok(Received { length, from, to })
}

/// Sends one datagram to `to`, from this local address of the socket when
/// one is given.
pub(crate) fn send(
    socket: &UdpSocket,
    datagram: &[u8],
    to: SocketAddr,
    from: Option<IpAddr>,
) -> io::Result<usize> {
    let Some(from) = from else {
        return socket.send_to(datagram, to);
    };
    let (mut name, name_length) = raw(to);
    // SAFETY: every field is a number or a pointer, for which zero is a
    // value.
    let mut message: libc::msghdr = unsafe { mem::zeroed() };
    let mut control = Control([0; 64]);
    let mut piece = libc::iovec {
        iov_base: datagram.as_ptr().cast_mut().cast(),
        iov_len: datagram.len(),
    };
    message.msg_name = ptr::from_mut(&mut name).cast();
    message.msg_namelen = name_length;
    message.msg_iov = &raw mut piece;
    message.msg_iovlen = 1;
    message.msg_control = control.0.as_mut_ptr().cast();
    // SAFETY: the one header is written inside `control`, which has room for
    // it and for what it carries: the length is set to exactly that first.
    // What it carries is written as bytes, since it may not be aligned.
    unsafe {
        match from {
            IpAddr::V4(from) => {
                let mut about: libc::in_pktinfo = mem::zeroed();
                about.ipi_spec_dst.s_addr = u32::from(from).to_be();
                let size = size_of::<libc::in_pktinfo>() as libc::c_uint;
                message.msg_controllen = libc::CMSG_SPACE(size) as usize;
                let header = libc::CMSG_FIRSTHDR(&raw const message);
                (*header).cmsg_level = libc::IPPROTO_IP;
                (*header).cmsg_type = libc::IP_PKTINFO;
                (*header).cmsg_len = libc::CMSG_LEN(size) as usize;
                ptr::write_unaligned(libc::CMSG_DATA(header).cast(), about);
            }
            IpAddr::V6(from) => {
                let mut about: libc::in6_pktinfo = mem::zeroed();
                about.ipi6_addr.s6_addr = from.octets();
                let size = size_of::<libc::in6_pktinfo>() as libc::c_uint;
                message.msg_controllen = libc::CMSG_SPACE(size) as usize;
                let header = libc::CMSG_FIRSTHDR(&raw const message);
                (*header).cmsg_level = libc::IPPROTO_IPV6;
                (*header).cmsg_type = libc::IPV6_PKTINFO;
                (*header).cmsg_len = libc::CMSG_LEN(size) as usize;
                ptr::write_unaligned(libc::CMSG_DATA(header).cast(), about);
            }
        }
    }
    // SAFETY: the message points at `name`, `datagram` and `control`, which
    // live through the call, with the sizes they have. Nothing is written to
    // the datagram.
    let sent = unsafe { libc::sendmsg(socket.as_raw_fd(), &raw const message, 0) };
    usize::try_from(sent).map_err(|_| io::Error::last_os_error())
}

/// An address as the system holds it, and how many bytes of it count.
fn raw(address: SocketAddr) -> (libc::sockaddr_storage, libc::socklen_t) {
    // SAFETY: every field is a number, for which zero is a value.
    let mut storage: libc::sockaddr_storage = unsafe { mem::zeroed() };
    let length = match address {
        SocketAddr::V4(address) => {
            // SAFETY: as above.
            let mut inside: libc::sockaddr_in = unsafe { mem::zeroed() };
            inside.sin_family = libc::AF_INET as libc::sa_family_t;
            inside.sin_port = address.port().to_be();
            inside.sin_addr.s_addr = u32::from(*address.ip()).to_be();
            // SAFETY: the storage is made to hold an address of any family.
            unsafe { ptr::write(ptr::from_mut(&mut storage).cast(), inside) };
            size_of::<libc::sockaddr_in>()
        }
        SocketAddr::V6(address) => {
            // SAFETY: as above.
            let mut inside: libc::sockaddr_in6 = unsafe { mem::zeroed() };
            inside.sin6_family = libc::AF_INET6 as libc::sa_family_t;
            inside.sin6_port = address.port().to_be();
            inside.sin6_flowinfo = address.flowinfo();
            inside.sin6_addr.s6_addr = address.ip().octets();
            inside.sin6_scope_id = address.scope_id();
            // SAFETY: the storage is made to hold an address of any family.
            unsafe { ptr::write(ptr::from_mut(&mut storage).cast(), inside) };
            size_of::<libc::sockaddr_in6>()
        }
    };
    (storage, length as libc::socklen_t)
}

/// The address that the system wrote, or `None` for a family that is
/// neither IPv4 nor IPv6.
fn address(storage: &libc::sockaddr_storage) -> Option<SocketAddr> {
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
