//! Thin non-blocking readiness poller over Linux `epoll(7)` and macOS
//! `kqueue(2)`.
//!
//! Exposes a single uniform `add` / `modify` / `delete` / `wait` surface for
//! stream listeners, joined stream pairs, UDP sockets, and wake descriptors.

use std::os::fd::OwnedFd;

use crate::EVENT_BATCH;

/// Readiness directions watched on one registered file descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Interest {
    pub(crate) readable: bool,
    pub(crate) writable: bool,
}

impl Interest {
    pub(crate) const NONE: Interest = Interest {
        readable: false,
        writable: false,
    };

    pub(crate) const READ: Interest = Interest {
        readable: true,
        writable: false,
    };

    pub(crate) fn is_empty(self) -> bool {
        !self.readable && !self.writable
    }
}

/// One readiness notification returned by [`Poller::wait`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct Event {
    pub(crate) token: u64,
    pub(crate) readable: bool,
    pub(crate) writable: bool,
    pub(crate) error_or_hup: bool,
}

/// Platform-native non-blocking I/O readiness multiplexer.
pub(crate) struct Poller {
    fd: OwnedFd,
}

#[cfg(target_os = "linux")]
mod imp {
    use std::io;
    use std::mem::MaybeUninit;
    use std::os::fd::BorrowedFd;
    use std::time::Duration;

    use rustix::event::epoll::{self, CreateFlags, EventData, EventFlags};

    use super::{EVENT_BATCH, Event, Interest, Poller};
    use crate::idle;

    fn to_flags(interest: Interest) -> EventFlags {
        let mut flags = EventFlags::empty();
        if interest.readable {
            flags |= EventFlags::IN;
        }
        if interest.writable {
            flags |= EventFlags::OUT;
        }
        flags
    }

    impl Poller {
        pub(crate) fn new() -> io::Result<Poller> {
            let fd = epoll::create(CreateFlags::CLOEXEC)?;
            Ok(Poller { fd })
        }

        pub(crate) fn add(
            &self,
            fd: BorrowedFd<'_>,
            token: u64,
            interest: Interest,
        ) -> io::Result<()> {
            epoll::add(&self.fd, fd, EventData::new_u64(token), to_flags(interest))?;
            Ok(())
        }

        pub(crate) fn modify(
            &self,
            fd: BorrowedFd<'_>,
            token: u64,
            _prev: Interest,
            next: Interest,
        ) -> io::Result<()> {
            epoll::modify(&self.fd, fd, EventData::new_u64(token), to_flags(next))?;
            Ok(())
        }

        pub(crate) fn delete(&self, fd: BorrowedFd<'_>, _prev: Interest) -> io::Result<()> {
            epoll::delete(&self.fd, fd)?;
            Ok(())
        }

        pub(crate) fn wait(
            &self,
            events: &mut Vec<Event>,
            timeout: Option<Duration>,
        ) -> io::Result<()> {
            let spec = idle::timespec(timeout);
            let mut raw = [const { MaybeUninit::<epoll::Event>::uninit() }; EVENT_BATCH];
            let (ready, _) = epoll::wait(&self.fd, &mut raw[..], spec.as_ref())?;
            for ev in ready {
                let flags = ev.flags;
                events.push(Event {
                    token: ev.data.u64(),
                    readable: flags.contains(EventFlags::IN),
                    writable: flags.contains(EventFlags::OUT),
                    error_or_hup: flags.intersects(EventFlags::ERR | EventFlags::HUP),
                });
            }
            Ok(())
        }
    }
}

#[cfg(target_os = "macos")]
mod imp {
    use std::io;
    use std::mem;
    use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
    use std::ptr;
    use std::time::Duration;

    use super::{EVENT_BATCH, Event, Interest, Poller};
    use crate::socket;

    const MAX_WAIT: Duration = Duration::from_millis(i32::MAX as u64);

    fn make_kevent(fd: BorrowedFd<'_>, filter: i16, flags: u16, token: u64) -> libc::kevent {
        libc::kevent {
            ident: fd.as_raw_fd() as libc::uintptr_t,
            filter,
            flags,
            fflags: 0,
            data: 0,
            udata: token as usize as *mut libc::c_void,
        }
    }

    impl Poller {
        pub(crate) fn new() -> io::Result<Poller> {
            // SAFETY: `kqueue` takes no arguments and returns a new fd or `-1`.
            let raw = unsafe { libc::kqueue() };
            if raw < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: `raw` is a newly created valid file descriptor.
            let fd = unsafe { OwnedFd::from_raw_fd(raw) };
            socket::set_cloexec(fd.as_fd())?;
            Ok(Poller { fd })
        }

        pub(crate) fn add(
            &self,
            fd: BorrowedFd<'_>,
            token: u64,
            interest: Interest,
        ) -> io::Result<()> {
            self.apply_diff(fd, token, Interest::NONE, interest)
        }

        pub(crate) fn modify(
            &self,
            fd: BorrowedFd<'_>,
            token: u64,
            prev: Interest,
            next: Interest,
        ) -> io::Result<()> {
            self.apply_diff(fd, token, prev, next)
        }

        pub(crate) fn delete(&self, fd: BorrowedFd<'_>, prev: Interest) -> io::Result<()> {
            if prev.readable {
                self.remove_filter(fd, libc::EVFILT_READ)?;
            }
            if prev.writable {
                self.remove_filter(fd, libc::EVFILT_WRITE)?;
            }
            Ok(())
        }

        fn apply_diff(
            &self,
            fd: BorrowedFd<'_>,
            token: u64,
            prev: Interest,
            next: Interest,
        ) -> io::Result<()> {
            if prev.readable && !next.readable {
                self.remove_filter(fd, libc::EVFILT_READ)?;
            }
            if prev.writable && !next.writable {
                self.remove_filter(fd, libc::EVFILT_WRITE)?;
            }
            let mut adds: [libc::kevent; 2] = [
                make_kevent(fd, libc::EVFILT_READ, libc::EV_ADD | libc::EV_ENABLE, token),
                make_kevent(
                    fd,
                    libc::EVFILT_WRITE,
                    libc::EV_ADD | libc::EV_ENABLE,
                    token,
                ),
            ];
            let mut count = 0usize;
            if !prev.readable && next.readable {
                adds[count] =
                    make_kevent(fd, libc::EVFILT_READ, libc::EV_ADD | libc::EV_ENABLE, token);
                count += 1;
            }
            if !prev.writable && next.writable {
                adds[count] = make_kevent(
                    fd,
                    libc::EVFILT_WRITE,
                    libc::EV_ADD | libc::EV_ENABLE,
                    token,
                );
                count += 1;
            }
            if count == 0 {
                return Ok(());
            }
            // SAFETY: `adds[..count]` holds initialized `kevent` registrations
            // for valid descriptor `fd`; `nevents == 0` reports errors via `-1`.
            let rc = unsafe {
                libc::kevent(
                    self.fd.as_raw_fd(),
                    adds.as_ptr(),
                    count as libc::c_int,
                    ptr::null_mut(),
                    0,
                    ptr::null(),
                )
            };
            if rc < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(())
            }
        }

        fn remove_filter(&self, fd: BorrowedFd<'_>, filter: i16) -> io::Result<()> {
            let change = make_kevent(fd, filter, libc::EV_DELETE, 0);
            // SAFETY: single initialized `EV_DELETE` change with `nevents == 0`.
            let rc = unsafe {
                libc::kevent(
                    self.fd.as_raw_fd(),
                    &raw const change,
                    1,
                    ptr::null_mut(),
                    0,
                    ptr::null(),
                )
            };
            if rc < 0 {
                let err = io::Error::last_os_error();
                if err.raw_os_error() == Some(libc::ENOENT) {
                    return Ok(());
                }
                return Err(err);
            }
            Ok(())
        }

        pub(crate) fn wait(
            &self,
            events: &mut Vec<Event>,
            timeout: Option<Duration>,
        ) -> io::Result<()> {
            // SAFETY: `kevent` is a plain C POD struct where zero is valid.
            let mut raw: [libc::kevent; EVENT_BATCH] = unsafe { mem::zeroed() };
            let ts = timeout.map(|d| {
                let clamped = d.min(MAX_WAIT);
                libc::timespec {
                    tv_sec: clamped.as_secs() as libc::time_t,
                    tv_nsec: clamped.subsec_nanos() as libc::c_long,
                }
            });
            let ts_ptr = ts.as_ref().map_or(ptr::null(), ptr::from_ref);
            // SAFETY: `raw` holds `EVENT_BATCH` writable `kevent` slots and
            // `ts_ptr` is either null or points to a live `timespec`.
            let n = unsafe {
                libc::kevent(
                    self.fd.as_raw_fd(),
                    ptr::null(),
                    0,
                    raw.as_mut_ptr(),
                    EVENT_BATCH as libc::c_int,
                    ts_ptr,
                )
            };
            if n < 0 {
                return Err(io::Error::last_os_error());
            }
            for ev in &raw[..n as usize] {
                let filter = ev.filter;
                let flags = ev.flags;
                let token = ev.udata as usize as u64;
                let error_or_hup = (flags & (libc::EV_EOF | libc::EV_ERROR)) != 0;
                let (readable, writable) = match filter {
                    libc::EVFILT_READ => (true, false),
                    libc::EVFILT_WRITE => (false, true),
                    _ => continue,
                };
                events.push(Event {
                    token,
                    readable,
                    writable,
                    error_or_hup,
                });
            }
            Ok(())
        }
    }
}
