use std::collections::VecDeque;
use std::ops::RangeFrom;
use std::os::fd::{AsFd, AsRawFd, OwnedFd, RawFd};
use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::{io, ptr};

use crate::poll::{Poll, Token};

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

#[derive(Debug)]
pub struct JobId(u64);

impl From<u64> for JobId {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

#[derive(Debug)]
#[non_exhaustive]
pub enum RequestKind {
    FileRead(PathBuf),
    FileWrite(PathBuf, Vec<u8>),
}

#[derive(Debug)]
pub struct Job {
    id: JobId,
    request: RequestKind,
}

impl Job {
    pub fn new(id: JobId, request: RequestKind) -> Self {
        Self { id, request }
    }
}

#[derive(Debug)]
pub struct BlockingQueue {
    queue: Mutex<VecDeque<Job>>,
    condvar: Condvar,
}

impl BlockingQueue {
    pub const DEFAULT_CAPACITY: usize = 12;

    fn new() -> Self {
        Self {
            queue: Mutex::new(VecDeque::<Job>::with_capacity(Self::DEFAULT_CAPACITY)),
            condvar: Condvar::new(),
        }
    }

    fn push(&self, job: Job) {
        self.queue.lock().unwrap().push_back(job);
        self.condvar.notify_one();
    }

    fn pop(&self) -> Job {
        let guard = self.queue.lock().unwrap();

        let mut queue = self.condvar.wait_while(guard, |q| q.is_empty()).unwrap();
        queue.pop_front().unwrap()
    }
}

#[derive(Debug)]
pub struct BlockingPool {
    queue: Arc<BlockingQueue>,
    counter: RangeFrom<u64>,
    workers: Vec<JoinHandle<Result<(), io::Error>>>,
}

impl BlockingPool {
    fn handle_request(request: RequestKind) -> Result<(), io::Error> {
        match request {
            RequestKind::FileRead(path) => {
                let buf = std::fs::read(path)?;
                println!("File read {:?}", String::from_utf8(buf));
                Ok(())
            },
            RequestKind::FileWrite(path, buf) => {
                std::fs::write(path, buf)?;
                Ok(())
            },
        }
    }

    pub fn try_new(num_threads: usize, poll: &Poll) -> Result<Self, io::Error> {
        let waker = Arc::new(Waker::try_new(poll)?);
        let mut workers = Vec::with_capacity(num_threads);
        let queue = Arc::new(BlockingQueue::new());

        for _ in 0..num_threads {
            let waker_clone = Arc::clone(&waker);
            let queue_clone = Arc::clone(&queue);

            let handle = std::thread::spawn(move || {
                loop {
                    let job = queue_clone.pop();

                    #[allow(unused)]
                    Self::handle_request(job.request);

                    #[allow(unused)]
                    waker_clone.wake();
                }
            });

            workers.push(handle);
        }

        Ok(Self {
            queue,
            counter: RangeFrom { start: 0 },
            workers,
        })
    }

    // submit a job to the pool
    pub fn submit(&mut self, request: RequestKind) {
        let next_jid = self.counter.next();

        if let Some(id) = next_jid {
            self.queue.push(Job {
                id: JobId::from(id),
                request,
            });
        }
    }
}
