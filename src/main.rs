use std::collections::HashMap;
use std::io::{self, Read};
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::time::Duration;

use pyro::poll::{Events, Poll, Token, Waker};

#[derive(Debug)]
#[non_exhaustive]
enum Source {
    TcpListener(std::net::TcpListener),
    TcpStream(std::net::TcpStream),
    UdpSocket(std::net::UdpSocket),
    FileIo,
}

fn process_events(
    poll: &mut Poll,
    events: &mut Events,
    token_counter: &mut Token,
    registry: &mut HashMap<Token, Source>,
) -> io::Result<()> {
    // A byte array to read the data from a socket
    // allocated in the function frame and reused
    let mut buf: [u8; 1024] = [0; 1024];

    for event in events.iter() {
        if let Some(conn) = registry.get_mut(&Token::from(event.udata.addr())) {
            match conn {
                Source::TcpListener(listener) => {
                    let (stream, addr) = listener.accept()?;
                    println!("received conn from addr {:?}", addr);

                    let next_token = token_counter.incr();
                    // make the tcp stream non blocking
                    stream.set_nonblocking(true)?;
                    // register read intreast on this stream to kqueue
                    poll.register(
                        next_token,
                        stream.as_raw_fd(),
                        libc::EVFILT_READ,
                        libc::EV_ADD | libc::EV_ENABLE,
                    )?;
                    // update the registry
                    registry.insert(next_token, Source::TcpStream(stream));
                },
                Source::TcpStream(stream) => {
                    // read the message from the stream
                    match stream.read(&mut buf) {
                        Ok(0) => {
                            // Conn got disconnected
                            // Remove from regsitry
                            println!("Disconnected!!");
                            registry.remove(&Token::from(event.udata.addr()));
                        },
                        Ok(n) => {
                            println!("Received : {:?}", String::from_utf8_lossy(&buf[..n]))
                        },
                        Err(e) => match e.kind() {
                            io::ErrorKind::WouldBlock => {},
                            _ => {
                                eprintln!("read error {}", e);
                                registry.remove(&Token::from(event.udata.addr()));
                            },
                        },
                    }
                },
                Source::UdpSocket(socket) => {
                    match socket.recv(&mut buf) {
                        Ok(n) => {
                            // Received a n byte datagram
                            println!("Udp datagram : {:?}", String::from_utf8_lossy(&buf[..n]))
                        },
                        Err(e) => {
                            eprintln!("read error {}", e);
                            registry.remove(&Token::from(event.udata.addr()));
                        },
                    }
                },
                Source::FileIo => {
                    println!("Woken from the thread")
                },
            }
        }
    }

    // drain the events
    events.clear();

    Ok(())
}

fn main() -> io::Result<()> {
    // init a token counter
    let mut token_counter = Token::default();
    // setup the kqueue
    let mut poll = Poll::init()?;

    let mut events = Events::with_capacity(64);
    let mut registry = HashMap::<Token, Source>::new();

    let waker = Arc::new(Waker::try_new(&poll)?);
    let worker_waker = Arc::<Waker>::clone(&waker);
    registry.insert(Token::WAKER_RESERVED_TOKEN, Source::FileIo);

    std::thread::spawn(move || {
        // sleep for 2 sec
        // wake the event loop

        loop {
            std::thread::sleep(Duration::from_secs(2));
            println!("Calling wake");
            if let Err(e) = worker_waker.wake() {
                eprintln!("{}", e)
            }
        }
    });

    // Bind a tcp listener to `127.0.0.1:6969`
    // Make the listener non blocking
    let listener = std::net::TcpListener::bind("127.0.0.1:6969")?;
    listener.set_nonblocking(true)?;

    // Bind a udp socket to `127.0.0.1:6970`
    // Make the socket non blocking
    let udp_socket = std::net::UdpSocket::bind("127.0.0.1:6970")?;
    udp_socket.set_nonblocking(true)?;

    // register read intreast for the tcp listener
    let next_token = token_counter.incr();
    poll.register(
        next_token,
        listener.as_raw_fd(),
        libc::EVFILT_READ,
        libc::EV_ADD | libc::EV_ENABLE,
    )?;
    registry.insert(next_token, Source::TcpListener(listener));

    // register read intreast for the udp socket
    let next_token = token_counter.incr();
    poll.register(
        next_token,
        udp_socket.as_raw_fd(),
        libc::EVFILT_READ,
        libc::EV_ADD | libc::EV_ENABLE,
    )?;
    registry.insert(next_token, Source::UdpSocket(udp_socket));

    loop {
        poll.poll(&mut events, None)?;

        if !events.is_empty() {
            process_events(&mut poll, &mut events, &mut token_counter, &mut registry)?;
        }
    }
}
