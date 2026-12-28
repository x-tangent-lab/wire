//! Batched UDP datagram reception and sending with local-address tracking
//! (`IP_PKTINFO` / `IPV6_RECVPKTINFO`).
//!
//! Uses `recvmmsg(2)` / `sendmmsg(2)` on Linux and non-blocking `recvmsg(2)` /
//! `sendmsg(2)` loops on macOS behind the same batch slab interface.
//!
//! A socket that is bound to every address of a machine receives datagrams
//! for each of them. Its answer has to leave from the address that the
//! sender wrote to, or the sender does not take it for an answer. The
//! system says that address with each datagram when asked, and sends from
//! the address it is told.

use std::io;
use std::mem;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::ops::Range;
use std::os::fd::AsRawFd;
use std::ptr;

use crate::socket;

/// More bytes than a datagram of UDP can carry.
pub(crate) const LONGEST: usize = 65536;

/// Maximum datagrams moved in one receive or reply batch.
pub(crate) const BATCH: usize = 16;

/// Non-blocking flag type differs between glibc (`c_int`) and musl (`c_uint`).
#[cfg(all(target_os = "linux", target_env = "musl"))]
const MMSG_DONTWAIT: libc::c_uint = libc::MSG_DONTWAIT as libc::c_uint;
#[cfg(all(target_os = "linux", not(target_env = "musl")))]
const MMSG_DONTWAIT: libc::c_int = libc::MSG_DONTWAIT;

#[cfg(any(target_env = "musl", target_os = "macos"))]
const fn cmsg_len(n: usize) -> libc::socklen_t {
    n as libc::socklen_t
}

#[cfg(not(any(target_env = "musl", target_os = "macos")))]
const fn cmsg_len(n: usize) -> usize {
    n
}

#[cfg(any(target_env = "musl", target_os = "macos"))]
const fn cmsg_len_u32(n: u32) -> libc::socklen_t {
    n
}

#[cfg(not(any(target_env = "musl", target_os = "macos")))]
const fn cmsg_len_u32(n: u32) -> usize {
    n as usize
}

/// Room for the message that carries a local address, of either family,
/// aligned as its header has to be.
#[repr(C, align(8))]
#[derive(Clone, Copy)]
struct Control([u8; 64]);

/// Pre-allocated buffers for receiving up to [`BATCH`] datagrams with their
/// local destination addresses.
#[cfg(target_os = "linux")]
pub(crate) struct RecvBatch {
    data: Vec<u8>,
    names: Vec<libc::sockaddr_storage>,
    controls: Vec<Control>,
    iovecs: Vec<libc::iovec>,
    headers: Vec<libc::mmsghdr>,
}

#[cfg(target_os = "linux")]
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
        let base_names = self.names.as_mut_ptr();
        let base_controls = self.controls.as_mut_ptr();
        let base_iovecs = self.iovecs.as_mut_ptr();
        let base_headers = self.headers.as_mut_ptr();
        for i in 0..BATCH {
            // SAFETY: `i < BATCH` and every backing vector was allocated with
            // capacity and length `BATCH` (`BATCH * LONGEST` for `data`).
            unsafe {
                *base_iovecs.add(i) = libc::iovec {
                    iov_base: base_data.add(i * LONGEST).cast(),
                    iov_len: LONGEST,
                };
                let hdr = &mut (*base_headers.add(i)).msg_hdr;
                hdr.msg_name = base_names.add(i).cast();
                hdr.msg_namelen = size_of::<libc::sockaddr_storage>() as libc::socklen_t;
                hdr.msg_iov = base_iovecs.add(i);
                hdr.msg_iovlen = 1;
                hdr.msg_control = (*base_controls.add(i)).0.as_mut_ptr().cast();
                hdr.msg_controllen = cmsg_len((*base_controls.add(i)).0.len());
                hdr.msg_flags = 0;
                (*base_headers.add(i)).msg_len = 0;
            }
        }
        // SAFETY: every header points into `self.data`, `self.names`,
        // `self.iovecs`, and `self.controls`, all live and unaliased for the
        // duration of the call.
        let count = unsafe {
            libc::recvmmsg(
                socket.as_raw_fd(),
                base_headers,
                BATCH as libc::c_uint,
                MMSG_DONTWAIT,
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

/// Pre-allocated buffers for receiving up to [`BATCH`] datagrams with their
/// local destination addresses via non-blocking `recvmsg(2)`.
#[cfg(not(target_os = "linux"))]
pub(crate) struct RecvBatch {
    data: Vec<u8>,
    names: Vec<libc::sockaddr_storage>,
    lengths: [usize; BATCH],
    locals: [Option<IpAddr>; BATCH],
}

#[cfg(not(target_os = "linux"))]
impl RecvBatch {
    pub(crate) fn new() -> RecvBatch {
        // SAFETY: `sockaddr_storage` is a plain C POD struct where zero is valid.
        let names = vec![unsafe { mem::zeroed() }; BATCH];
        RecvBatch {
            data: vec![0u8; BATCH * LONGEST],
            names,
            lengths: [0; BATCH],
            locals: [None; BATCH],
        }
    }

    /// Receives up to [`BATCH`] ready datagrams without blocking, returning
    /// how many arrived.
    pub(crate) fn receive(&mut self, socket: &UdpSocket) -> io::Result<usize> {
        let mut count = 0usize;
        let mut control = Control([0; 64]);
        while count < BATCH {
            let start = count * LONGEST;
            let mut iov = libc::iovec {
                iov_base: self.data[start..start + LONGEST].as_mut_ptr().cast(),
                iov_len: LONGEST,
            };
            // SAFETY: zeroed `msghdr` is valid POD before populating pointers.
            let mut hdr: libc::msghdr = unsafe { mem::zeroed() };
            hdr.msg_name = ptr::from_mut(&mut self.names[count]).cast();
            hdr.msg_namelen = size_of::<libc::sockaddr_storage>() as libc::socklen_t;
            hdr.msg_iov = &raw mut iov;
            hdr.msg_iovlen = 1;
            hdr.msg_control = control.0.as_mut_ptr().cast();
            hdr.msg_controllen = cmsg_len(control.0.len());
            // SAFETY: all pointers in `hdr` stay live and unaliased for the call.
            let n = unsafe { libc::recvmsg(socket.as_raw_fd(), &raw mut hdr, libc::MSG_DONTWAIT) };
            if n >= 0 {
                self.lengths[count] = (n as usize).min(LONGEST);
                self.locals[count] = extract_local_address(&hdr);
                count += 1;
            } else {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if count > 0 {
                    return Ok(count);
                }
                return Err(err);
            }
        }
        Ok(count)
    }

    /// Reads the `index`-th datagram from the most recent [`receive`](Self::receive).
    pub(crate) fn get(&self, index: usize) -> Option<(&[u8], SocketAddr, Option<IpAddr>)> {
        let length = (*self.lengths.get(index)?).min(LONGEST);
        let start = index * LONGEST;
        let payload = self.data.get(start..start + length)?;
        let from = socket::socket_addr(&self.names[index])?;
        let to = self.locals[index];
        Some((payload, from, to))
    }
}

/// Routing and accounting metadata for one queued reply datagram.
#[derive(Clone, Copy)]
struct ReplyMeta {
    session_id: u64,
    to: SocketAddr,
    from: Option<IpAddr>,
    len: usize,
}

/// Pre-allocated slab for receiving replies from connected destination sockets
/// via `recvmmsg(2)` and sending them back through the served socket in a
/// single `sendmmsg(2)` call with per-message `IP_PKTINFO` / `IPV6_RECVPKTINFO`.
#[cfg(target_os = "linux")]
pub(crate) struct ReplyBatch {
    data: Vec<u8>,
    names: Vec<libc::sockaddr_storage>,
    controls: Vec<Control>,
    iovecs: Vec<libc::iovec>,
    headers: Vec<libc::mmsghdr>,
    meta: Vec<ReplyMeta>,
}

#[cfg(target_os = "linux")]
impl ReplyBatch {
    pub(crate) fn new() -> ReplyBatch {
        // SAFETY: `sockaddr_storage`, `iovec`, and `mmsghdr` are plain C POD
        // structs for which zero is a valid representation.
        let names = vec![unsafe { mem::zeroed() }; BATCH];
        let iovecs = vec![unsafe { mem::zeroed() }; BATCH];
        let headers = vec![unsafe { mem::zeroed() }; BATCH];
        ReplyBatch {
            data: vec![0u8; BATCH * LONGEST],
            names,
            controls: vec![Control([0; 64]); BATCH],
            iovecs,
            headers,
            meta: Vec::with_capacity(BATCH),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.meta.is_empty()
    }

    pub(crate) fn is_full(&self) -> bool {
        self.meta.len() >= BATCH
    }

    pub(crate) fn clear(&mut self) {
        self.meta.clear();
    }

    /// Receives up to the remaining free slots directly from a connected
    /// destination socket using `recvmmsg(2)` and returns the filled slot
    /// range. The caller must call [`commit`](Self::commit) for each slot to
    /// include in the next [`flush`](Self::flush).
    pub(crate) fn recv_into(&mut self, dest: &UdpSocket) -> io::Result<Range<usize>> {
        let start = self.meta.len();
        let avail = BATCH.saturating_sub(start);
        if avail == 0 {
            return Ok(start..start);
        }
        let base_data = self.data.as_mut_ptr();
        let base_iovecs = self.iovecs.as_mut_ptr();
        let base_headers = self.headers.as_mut_ptr();
        for i in start..BATCH {
            // SAFETY: `i < BATCH` and every backing vector has length `BATCH`
            // (`BATCH * LONGEST` for `data`).
            unsafe {
                *base_iovecs.add(i) = libc::iovec {
                    iov_base: base_data.add(i * LONGEST).cast(),
                    iov_len: LONGEST,
                };
                let mut hdr: libc::msghdr = mem::zeroed();
                hdr.msg_iov = base_iovecs.add(i);
                hdr.msg_iovlen = 1;
                (*base_headers.add(i)).msg_hdr = hdr;
                (*base_headers.add(i)).msg_len = 0;
            }
        }
        // SAFETY: `headers[start..BATCH]` and the iovecs/data regions they
        // reference remain live and unaliased for the whole call.
        let count = unsafe {
            libc::recvmmsg(
                dest.as_raw_fd(),
                base_headers.add(start),
                avail as libc::c_uint,
                MMSG_DONTWAIT,
                ptr::null_mut(),
            )
        };
        let count = usize::try_from(count).map_err(|_| io::Error::last_os_error())?;
        Ok(start..start + count)
    }

    /// Returns the byte length of the reply received into `slot`.
    pub(crate) fn slot_len(&self, slot: usize) -> usize {
        (self.headers[slot].msg_len as usize).min(LONGEST)
    }

    /// Commits a received slot into the outgoing `sendmmsg(2)` batch.
    pub(crate) fn commit(
        &mut self,
        slot: usize,
        session_id: u64,
        to: SocketAddr,
        from: Option<IpAddr>,
    ) {
        debug_assert_eq!(slot, self.meta.len());
        let len = self.slot_len(slot);
        self.meta.push(ReplyMeta {
            session_id,
            to,
            from,
            len,
        });
    }

    /// Sends all committed replies through `socket` using `sendmmsg(2)` and
    /// calls `on_sent(session_id, bytes)` for each datagram accepted by the
    /// kernel.
    pub(crate) fn flush(&mut self, socket: &UdpSocket, mut on_sent: impl FnMut(u64, u64)) {
        let total = self.meta.len();
        if total == 0 {
            return;
        }
        let base_data = self.data.as_ptr();
        let base_names = self.names.as_mut_ptr();
        let base_controls = self.controls.as_mut_ptr();
        let base_iovecs = self.iovecs.as_mut_ptr();
        let base_headers = self.headers.as_mut_ptr();
        for (i, meta) in self.meta.iter().enumerate() {
            let (name, name_len) = socket::raw_sockaddr(meta.to);
            // SAFETY: `i < total <= BATCH`, `meta.len <= LONGEST`, and all
            // backing slices are pre-allocated and stay at fixed addresses.
            unsafe {
                *base_iovecs.add(i) = libc::iovec {
                    iov_base: base_data.add(i * LONGEST).cast_mut().cast(),
                    iov_len: meta.len,
                };
                *base_names.add(i) = name;
                let mut hdr: libc::msghdr = mem::zeroed();
                hdr.msg_name = base_names.add(i).cast();
                hdr.msg_namelen = name_len;
                hdr.msg_iov = base_iovecs.add(i);
                hdr.msg_iovlen = 1;
                if let Some(from) = meta.from {
                    write_local_address(&mut hdr, base_controls.add(i), from);
                }
                (*base_headers.add(i)).msg_hdr = hdr;
                (*base_headers.add(i)).msg_len = 0;
            }
        }

        let mut offset = 0usize;
        while offset < total {
            // SAFETY: `headers[offset..total]` and every payload/name/control
            // buffer they reference remain live for the duration of the call.
            let sent = unsafe {
                libc::sendmmsg(
                    socket.as_raw_fd(),
                    base_headers.add(offset),
                    (total - offset) as libc::c_uint,
                    MMSG_DONTWAIT,
                )
            };
            if sent > 0 {
                let sent = sent as usize;
                for meta in &self.meta[offset..offset + sent] {
                    on_sent(meta.session_id, meta.len as u64);
                }
                offset += sent;
            } else if sent == 0 {
                break;
            } else {
                let error = io::Error::last_os_error();
                match error.kind() {
                    io::ErrorKind::Interrupted => continue,
                    io::ErrorKind::WouldBlock => break,
                    // Skip a single failing datagram (e.g. EPERM/ENETUNREACH)
                    // so remaining senders in the batch still get their replies.
                    _ => offset += 1,
                }
            }
        }
        self.meta.clear();
    }
}

/// Pre-allocated slab for receiving replies from connected destination sockets
/// and sending them back through the served socket via `sendmsg(2)` with
/// per-message `IP_PKTINFO` / `IPV6_PKTINFO`.
#[cfg(not(target_os = "linux"))]
pub(crate) struct ReplyBatch {
    data: Vec<u8>,
    lengths: [usize; BATCH],
    meta: Vec<ReplyMeta>,
}

#[cfg(not(target_os = "linux"))]
impl ReplyBatch {
    pub(crate) fn new() -> ReplyBatch {
        ReplyBatch {
            data: vec![0u8; BATCH * LONGEST],
            lengths: [0; BATCH],
            meta: Vec::with_capacity(BATCH),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.meta.is_empty()
    }

    pub(crate) fn is_full(&self) -> bool {
        self.meta.len() >= BATCH
    }

    pub(crate) fn clear(&mut self) {
        self.meta.clear();
    }

    /// Receives up to the remaining free slots directly from a connected
    /// destination socket without blocking.
    pub(crate) fn recv_into(&mut self, dest: &UdpSocket) -> io::Result<Range<usize>> {
        let start = self.meta.len();
        let mut count = 0usize;
        while start + count < BATCH {
            let slot = start + count;
            let buf_start = slot * LONGEST;
            // SAFETY: `self.data[buf_start..buf_start + LONGEST]` is valid writable memory.
            let n = unsafe {
                libc::recv(
                    dest.as_raw_fd(),
                    self.data[buf_start..buf_start + LONGEST]
                        .as_mut_ptr()
                        .cast(),
                    LONGEST,
                    libc::MSG_DONTWAIT,
                )
            };
            if n >= 0 {
                self.lengths[slot] = (n as usize).min(LONGEST);
                count += 1;
            } else {
                let err = io::Error::last_os_error();
                if err.kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                if count > 0 {
                    return Ok(start..start + count);
                }
                return Err(err);
            }
        }
        Ok(start..start + count)
    }

    /// Returns the byte length of the reply received into `slot`.
    pub(crate) fn slot_len(&self, slot: usize) -> usize {
        self.lengths[slot].min(LONGEST)
    }

    /// Commits a received slot into the outgoing reply batch.
    pub(crate) fn commit(
        &mut self,
        slot: usize,
        session_id: u64,
        to: SocketAddr,
        from: Option<IpAddr>,
    ) {
        debug_assert_eq!(slot, self.meta.len());
        let len = self.slot_len(slot);
        self.meta.push(ReplyMeta {
            session_id,
            to,
            from,
            len,
        });
    }

    /// Sends all committed replies through `socket` using `sendmsg(2)` and
    /// calls `on_sent(session_id, bytes)` for each datagram accepted by the
    /// kernel.
    pub(crate) fn flush(&mut self, socket: &UdpSocket, mut on_sent: impl FnMut(u64, u64)) {
        let mut control = Control([0; 64]);
        for (i, meta) in self.meta.iter().enumerate() {
            let (mut name, name_len) = socket::raw_sockaddr(meta.to);
            let mut iov = libc::iovec {
                iov_base: self.data[i * LONGEST..i * LONGEST + meta.len]
                    .as_mut_ptr()
                    .cast(),
                iov_len: meta.len,
            };
            // SAFETY: zeroed `msghdr` is valid POD before populating pointers.
            let mut hdr: libc::msghdr = unsafe { mem::zeroed() };
            hdr.msg_name = ptr::from_mut(&mut name).cast();
            hdr.msg_namelen = name_len;
            hdr.msg_iov = &raw mut iov;
            hdr.msg_iovlen = 1;
            if let Some(from) = meta.from {
                // SAFETY: `control` lives for the entire `sendmsg` call below.
                unsafe {
                    write_local_address(&mut hdr, &raw mut control, from);
                }
            }
            loop {
                // SAFETY: all buffers referenced by `hdr` live across the call.
                let sent = unsafe {
                    libc::sendmsg(socket.as_raw_fd(), &raw const hdr, libc::MSG_DONTWAIT)
                };
                if sent >= 0 {
                    on_sent(meta.session_id, meta.len as u64);
                    break;
                }
                let error = io::Error::last_os_error();
                match error.kind() {
                    io::ErrorKind::Interrupted => continue,
                    io::ErrorKind::WouldBlock => {
                        self.meta.clear();
                        return;
                    }
                    // Skip a single failing datagram so remaining senders still get replies.
                    _ => break,
                }
            }
        }
        self.meta.clear();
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
                    #[cfg(target_os = "linux")]
                    let address = u32::from_be(about.ipi_spec_dst.s_addr);
                    #[cfg(not(target_os = "linux"))]
                    let address = u32::from_be(about.ipi_addr.s_addr);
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

/// Writes an `IP_PKTINFO` or `IPV6_PKTINFO` control message into `control`
/// and attaches it to `message`.
///
/// # Safety
///
/// `control` must point to a valid, exclusively accessible `Control` buffer
/// that outlives `message`.
unsafe fn write_local_address(message: &mut libc::msghdr, control: *mut Control, from: IpAddr) {
    // SAFETY: `control` is a valid aligned 64-byte buffer, which is larger
    // than `CMSG_SPACE(sizeof(in6_pktinfo))`.
    unsafe {
        *control = Control([0; 64]);
        message.msg_control = (*control).0.as_mut_ptr().cast();
        match from {
            IpAddr::V4(from) => {
                let mut about: libc::in_pktinfo = mem::zeroed();
                about.ipi_spec_dst.s_addr = u32::from(from).to_be();
                let size = size_of::<libc::in_pktinfo>() as libc::c_uint;
                message.msg_controllen = cmsg_len_u32(libc::CMSG_SPACE(size));
                let header = libc::CMSG_FIRSTHDR(ptr::from_ref(message));
                (*header).cmsg_level = libc::IPPROTO_IP;
                (*header).cmsg_type = libc::IP_PKTINFO;
                (*header).cmsg_len = cmsg_len_u32(libc::CMSG_LEN(size));
                ptr::write_unaligned(libc::CMSG_DATA(header).cast(), about);
            }
            IpAddr::V6(from) => {
                let mut about: libc::in6_pktinfo = mem::zeroed();
                about.ipi6_addr.s6_addr = from.octets();
                let size = size_of::<libc::in6_pktinfo>() as libc::c_uint;
                message.msg_controllen = cmsg_len_u32(libc::CMSG_SPACE(size));
                let header = libc::CMSG_FIRSTHDR(ptr::from_ref(message));
                (*header).cmsg_level = libc::IPPROTO_IPV6;
                (*header).cmsg_type = libc::IPV6_PKTINFO;
                (*header).cmsg_len = cmsg_len_u32(libc::CMSG_LEN(size));
                ptr::write_unaligned(libc::CMSG_DATA(header).cast(), about);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    fn wait_receive(batch: &mut RecvBatch, socket: &UdpSocket) -> usize {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            match batch.receive(socket) {
                Ok(n) if n > 0 => return n,
                Ok(_) => {}
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
                Err(err) => panic!("unexpected receive error: {err}"),
            }
            assert!(Instant::now() < deadline, "timed out waiting for datagram");
            std::thread::yield_now();
        }
    }

    fn wait_recv_into(batch: &mut ReplyBatch, socket: &UdpSocket) -> Range<usize> {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            match batch.recv_into(socket) {
                Ok(range) if !range.is_empty() => return range,
                Ok(_) => {}
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
                Err(err) => panic!("unexpected reply recv_into error: {err}"),
            }
            assert!(Instant::now() < deadline, "timed out waiting for reply");
            std::thread::yield_now();
        }
    }

    #[test]
    fn pktinfo_round_trips_across_v4_loopbacks_and_v6() {
        // Wildcard IPv4 socket receiving on both 127.0.0.1 and 127.0.0.2.
        let served = UdpSocket::bind("0.0.0.0:0").unwrap();
        served.set_nonblocking(true).unwrap();
        say_local_address(&served).unwrap();
        let port = served.local_addr().unwrap().port();

        #[cfg(target_os = "linux")]
        let targets = [
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)),
        ];
        #[cfg(not(target_os = "linux"))]
        let targets = [IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1))];
        let senders: Vec<UdpSocket> = targets
            .iter()
            .enumerate()
            .map(|(i, &ip)| {
                let s = UdpSocket::bind("0.0.0.0:0").unwrap();
                s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                s.send_to(format!("msg-{i}").as_bytes(), SocketAddr::new(ip, port))
                    .unwrap();
                s
            })
            .collect();

        let mut recv = RecvBatch::new();
        let mut got = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while got.len() < targets.len() && std::time::Instant::now() < deadline {
            if let Ok(n) = recv.receive(&served) {
                for i in 0..n {
                    let (data, from, to) = recv.get(i).unwrap();
                    got.push((data.to_vec(), from, to));
                }
            }
        }
        assert_eq!(got.len(), targets.len());

        // Echo back through `ReplyBatch` from each extracted local address.
        let (backend_tx, backend_rx) = {
            let a = UdpSocket::bind("127.0.0.1:0").unwrap();
            let b = UdpSocket::bind("127.0.0.1:0").unwrap();
            a.connect(b.local_addr().unwrap()).unwrap();
            b.set_nonblocking(true).unwrap();
            (a, b)
        };
        let mut replies = ReplyBatch::new();
        for (idx, (payload, from, local_ip)) in got.iter().enumerate() {
            backend_tx.send(payload).unwrap();
            let range = wait_recv_into(&mut replies, &backend_rx);
            assert_eq!(range.len(), 1);
            replies.commit(range.start, idx as u64 + 1, *from, *local_ip);
        }
        let mut sent_ids = Vec::new();
        replies.flush(&served, |id, len| sent_ids.push((id, len)));
        assert_eq!(sent_ids.len(), targets.len());

        for (i, sender) in senders.iter().enumerate() {
            let mut buf = [0u8; 32];
            let (n, from) = sender.recv_from(&mut buf).unwrap();
            assert_eq!(&buf[..n], format!("msg-{i}").as_bytes());
            assert_eq!(from, SocketAddr::new(targets[i], port));
        }

        // IPv6 wildcard socket extracts `::1`.
        let v6 = UdpSocket::bind("[::]:0").unwrap();
        v6.set_nonblocking(true).unwrap();
        say_local_address(&v6).unwrap();
        let v6_port = v6.local_addr().unwrap().port();
        let v6_sender = UdpSocket::bind("[::1]:0").unwrap();
        v6_sender
            .send_to(
                b"v6",
                SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), v6_port),
            )
            .unwrap();
        let n = wait_receive(&mut recv, &v6);
        assert_eq!(n, 1);
        let (data, _, to) = recv.get(0).unwrap();
        assert_eq!(data, b"v6");
        assert_eq!(to, Some(IpAddr::V6(Ipv6Addr::LOCALHOST)));
    }

    #[test]
    fn reply_batch_skips_failing_entry_without_dropping_siblings() {
        let served = UdpSocket::bind("127.0.0.1:0").unwrap();
        served.set_nonblocking(true).unwrap();
        say_local_address(&served).unwrap();

        let good_client = UdpSocket::bind("127.0.0.1:0").unwrap();
        good_client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        let good_addr = good_client.local_addr().unwrap();

        let src = UdpSocket::bind("127.0.0.1:0").unwrap();
        let dst = UdpSocket::bind("127.0.0.1:0").unwrap();
        src.connect(dst.local_addr().unwrap()).unwrap();
        dst.set_nonblocking(true).unwrap();

        let mut batch = ReplyBatch::new();
        // Slot 0: mismatched family (IPv6 destination on IPv4 socket -> EAFNOSUPPORT).
        src.send(b"bad-dest").unwrap();
        let r0 = wait_recv_into(&mut batch, &dst);
        assert_eq!(r0.len(), 1);
        batch.commit(
            r0.start,
            1,
            SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 9),
            None,
        );

        // Slot 1: valid IPv4 sibling right after the failing entry.
        src.send(b"good-sibling").unwrap();
        let r1 = wait_recv_into(&mut batch, &dst);
        assert_eq!(r1.len(), 1);
        batch.commit(
            r1.start,
            2,
            good_addr,
            Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        );

        let mut sent = Vec::new();
        batch.flush(&served, |id, len| sent.push((id, len)));
        assert_eq!(sent, vec![(2, 12)]);
        assert!(batch.is_empty());

        let mut buf = [0u8; 32];
        let n = good_client.recv(&mut buf).unwrap();
        assert_eq!(&buf[..n], b"good-sibling");
    }
}
