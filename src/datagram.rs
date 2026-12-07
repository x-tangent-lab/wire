//! Batched UDP datagram reception (`recvmmsg`) and sending (`sendmsg`) with
//! local-address tracking (`IP_PKTINFO` / `IPV6_RECVPKTINFO`).
//!
//! A socket that is bound to every address of a machine receives datagrams
//! for each of them. Its answer has to leave from the address that the
//! sender wrote to, or the sender does not take it for an answer. The
//! system says that address with each datagram when asked, and sends from
//! the address it is told.

use std::io;
use std::mem;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::os::fd::AsRawFd;
use std::ptr;

use crate::socket;

/// More bytes than a datagram of UDP can carry.
pub(crate) const LONGEST: usize = 65536;

/// Maximum datagrams pulled in one `recvmmsg(2)` call.
pub(crate) const BATCH: usize = 16;

/// Room for the message that carries a local address, of either family,
/// aligned as its header has to be.
#[repr(C, align(8))]
#[derive(Clone, Copy)]
struct Control([u8; 64]);

/// Pre-allocated buffers for receiving up to [`BATCH`] datagrams with their
/// local destination addresses in a single `recvmmsg(2)` syscall.
pub(crate) struct RecvBatch {
    data: Vec<u8>,
    names: Vec<libc::sockaddr_storage>,
    controls: Vec<Control>,
    iovecs: Vec<libc::iovec>,
    headers: Vec<libc::mmsghdr>,
}

impl RecvBatch {
    pub(crate) fn new() -> RecvBatch {
        // SAFETY: `sockaddr_storage`, `iovec`, and `mmsghdr` are plain C POD
        // structs for which zero is a valid representation.
        let names = vec![unsafe { mem::zeroed() }; BATCH];
        let iovecs = vec![unsafe { mem::zeroed() }; BATCH];
        let headers = vec![unsafe { mem::zeroed() }; BATCH];
        RecvBatch {
            data: vec![0u8; BATCH * LONGEST],
            names,
            controls: vec![Control([0; 64]); BATCH],
            iovecs,
            headers,
        }
    }

    /// Receives up to [`BATCH`] ready datagrams without blocking, returning
    /// how many arrived.
    pub(crate) fn receive(&mut self, socket: &UdpSocket) -> io::Result<usize> {
        let base_data = self.data.as_mut_ptr();
        for i in 0..BATCH {
            // SAFETY: `i * LONGEST` stays within `self.data` (`BATCH * LONGEST`).
            self.iovecs[i] = libc::iovec {
                iov_base: unsafe { base_data.add(i * LONGEST) }.cast(),
                iov_len: LONGEST,
            };
            let hdr = &mut self.headers[i].msg_hdr;
            hdr.msg_name = ptr::from_mut(&mut self.names[i]).cast();
            hdr.msg_namelen = size_of::<libc::sockaddr_storage>() as libc::socklen_t;
            hdr.msg_iov = ptr::from_mut(&mut self.iovecs[i]);
            hdr.msg_iovlen = 1;
            hdr.msg_control = self.controls[i].0.as_mut_ptr().cast();
            hdr.msg_controllen = self.controls[i].0.len();
            hdr.msg_flags = 0;
            self.headers[i].msg_len = 0;
        }
        // SAFETY: every header points into `self.data`, `self.names`,
        // `self.iovecs`, and `self.controls`, all live for the whole call.
        let count = unsafe {
            libc::recvmmsg(
                socket.as_raw_fd(),
                self.headers.as_mut_ptr(),
                BATCH as libc::c_uint,
                libc::MSG_DONTWAIT,
                ptr::null_mut(),
            )
        };
        usize::try_from(count).map_err(|_| io::Error::last_os_error())
    }

    /// Reads the `index`-th datagram from the most recent [`receive`](Self::receive).
    pub(crate) fn get(&self, index: usize) -> Option<(&[u8], SocketAddr, Option<IpAddr>)> {
        let mmsg = self.headers.get(index)?;
        let length = (mmsg.msg_len as usize).min(LONGEST);
        let start = index * LONGEST;
        let payload = self.data.get(start..start + length)?;
        let from = socket::socket_addr(&self.names[index])?;
        let to = extract_local_address(&mmsg.msg_hdr);
        Some((payload, from, to))
    }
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

/// Extracts `IP_PKTINFO` or `IPV6_PKTINFO` from a populated `msghdr`.
fn extract_local_address(message: &libc::msghdr) -> Option<IpAddr> {
    let mut to = None;
    // SAFETY: the kernel wrote control headers up to `msg_controllen`, and
    // `CMSG_FIRSTHDR`/`CMSG_NXTHDR` walk them within bounds.
    unsafe {
        let mut header = libc::CMSG_FIRSTHDR(ptr::from_ref(message));
        while !header.is_null() {
            let carried = libc::CMSG_DATA(header);
            match ((*header).cmsg_level, (*header).cmsg_type) {
                (libc::IPPROTO_IP, libc::IP_PKTINFO) => {
                    let about: libc::in_pktinfo = ptr::read_unaligned(carried.cast());
                    let address = u32::from_be(about.ipi_spec_dst.s_addr);
                    to = Some(IpAddr::V4(Ipv4Addr::from(address)));
                }
                (libc::IPPROTO_IPV6, libc::IPV6_PKTINFO) => {
                    let about: libc::in6_pktinfo = ptr::read_unaligned(carried.cast());
                    to = Some(IpAddr::V6(Ipv6Addr::from(about.ipi6_addr.s6_addr)));
                }
                _ => {}
            }
            header = libc::CMSG_NXTHDR(ptr::from_ref(message), header);
        }
    }
    to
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
    let (mut name, name_length) = socket::raw_sockaddr(to);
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
