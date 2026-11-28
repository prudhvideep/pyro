use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::time::Duration;
use std::{io, ptr};

/// A token is added to the `udata` field of `kevent` and is returned by the `kqueue`.
/// It can be used to map back to the socket.
///
/// A token counter should be unique per instance of `Poll`. The responsibility of calling
/// [Token::incr] and keeping the token unique falls on the caller. A more mature
/// abstraction is in the works that relieves this burden from the user.  
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug, Hash)]
pub struct Token(pub usize);

impl From<Token> for usize {
    fn from(value: Token) -> Self {
        value.0
    }
}

impl From<usize> for Token {
    fn from(value: usize) -> Self {
        Token(value)
    }
}

impl From<Token> for RawFd {
    fn from(value: Token) -> Self {
        value.0 as i32
    }
}

impl Default for Token {
    // Initialize the token with 1
    // as 0 is reserved for the waker
    fn default() -> Self {
        Token(1)
    }
}

impl Token {
    pub const WAKER_RESERVED_TOKEN: Token = Token(0);

    #[must_use]
    pub fn incr(&mut self) -> Self {
        let t = *self;
        self.0 += 1;
        t
    }
}

#[derive(Debug)]
pub struct Events {
    buf: Vec<libc::kevent>,
}

impl Events {
    pub const DEFAULT_CAPACITY: usize = 128;

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, libc::kevent> {
        self.buf.iter()
    }

    pub fn clear(&mut self) {
        self.buf.clear();
    }

    pub fn with_capacity(capacity: usize) -> Self {
        assert!(capacity > 0);
        assert!(capacity < (i32::MAX as usize));

        Self {
            buf: Vec::with_capacity(capacity),
        }
    }
}

impl Default for Events {
    fn default() -> Self {
        Self::with_capacity(Self::DEFAULT_CAPACITY)
    }
}

impl<'a> IntoIterator for &'a Events {
    type IntoIter = std::slice::Iter<'a, libc::kevent>;
    type Item = &'a libc::kevent;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[derive(Debug)]
pub struct Poll {
    kq: OwnedFd,
}

impl Poll {
    // Init sets up kqueue
    pub fn init() -> io::Result<Self> {
        let raw = unsafe { libc::kqueue() };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }

        let kq = Self {
            kq: unsafe { OwnedFd::from_raw_fd(raw) },
        };

        // register the waker event with the kqueue
        kq.register(
            Token::WAKER_RESERVED_TOKEN,
            RawFd::from(Token::WAKER_RESERVED_TOKEN),
            libc::EVFILT_USER,
            libc::EV_CLEAR | libc::EV_ADD,
        )?;

        Ok(kq)
    }

    /// Register an event on kqueue.
    ///
    /// a token is added to each event in the udata field
    pub fn register(&self, token: Token, fd: RawFd, filter: i16, flags: u16) -> io::Result<()> {
        let changes: [libc::kevent; 1] = [libc::kevent {
            ident: fd as usize,
            filter,
            flags,
            fflags: 0,
            data: 0,
            udata: ptr::without_provenance_mut(usize::from(token)),
        }];

        let n = unsafe {
            libc::kevent(
                self.kq.as_raw_fd(),
                changes.as_ptr(),
                changes.len() as i32,
                ptr::null_mut(),
                0,
                ptr::null_mut(),
            )
        };

        if n < 0 {
            return Err(io::Error::last_os_error());
        }

        Ok(())
    }

    /// deregister an event from kqueue
    pub fn deregister(&self, fd: RawFd, filter: i16) -> io::Result<()> {
        let changes: [libc::kevent; 1] = [libc::kevent {
            ident: fd as usize,
            filter,
            flags: libc::EV_DELETE,
            fflags: 0,
            data: 0,
            udata: ptr::null_mut(),
        }];

        let n = unsafe {
            libc::kevent(
                self.kq.as_raw_fd(),
                changes.as_ptr(),
                changes.len() as i32,
                ptr::null_mut(),
                0,
                ptr::null_mut(),
            )
        };

        if n < 0 {
            return Err(io::Error::last_os_error());
        }

        Ok(())
    }

    /// Polls kqueue for `duration`
    /// Kernal populates the events buffer
    pub fn poll(&self, events: &mut Events, duration: Option<Duration>) -> io::Result<()> {
        events.clear();

        let timeout = duration.as_ref().map(|t| libc::timespec {
            tv_sec: t.as_secs() as i64,
            tv_nsec: t.subsec_nanos() as i64,
        });

        let n = unsafe {
            libc::kevent(
                self.kq.as_raw_fd(),
                ptr::null(),
                0,
                events.buf.as_mut_ptr(),
                events.buf.capacity() as i32,
                timeout.as_ref().map_or(ptr::null(), ptr::from_ref),
            )
        };

        if n < 0 {
            return Err(io::Error::last_os_error());
        }

        unsafe { events.buf.set_len(n as usize) };
        Ok(())
    }
}

/// Waker needs the kqueue's file descriptor to wake it.
/// `as_fd` returns a borrowed file descriptor (fd)
/// with lifetime tied to the owned fd.
impl AsFd for Poll {
    fn as_fd(&self) -> std::os::unix::prelude::BorrowedFd<'_> {
        self.kq.as_fd()
    }
}

#[derive(Debug)]
pub struct Waker(OwnedFd);

impl Waker {
    pub fn try_new(poll: &Poll) -> Result<Self, io::Error> {
        Ok(Self(poll.as_fd().try_clone_to_owned()?))
    }

    pub fn as_raw_fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }

    pub fn get_fd(self) -> OwnedFd {
        self.0
    }

    pub fn wake(&self) -> io::Result<()> {
        // Add a user event to the kqueue
        let changes: [libc::kevent; 1] = [libc::kevent {
            ident: usize::from(Token::WAKER_RESERVED_TOKEN),
            filter: libc::EVFILT_USER,
            flags: 0,
            fflags: libc::NOTE_TRIGGER,
            data: 0,
            udata: ptr::without_provenance_mut(usize::from(Token::WAKER_RESERVED_TOKEN)),
        }];

        let n = unsafe {
            libc::kevent(
                self.as_raw_fd(),
                changes.as_ptr(),
                changes.len() as i32,
                ptr::null_mut(),
                0,
                ptr::null_mut(),
            )
        };

        if n < 0 {
            return Err(io::Error::last_os_error());
        }

        Ok(())
    }
}
