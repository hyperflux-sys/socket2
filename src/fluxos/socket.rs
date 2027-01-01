//! Sockets on top of `std::net`, which is the only network interface of FluxOS.
//!
//! There is TCP over IPv4 only. Options that FluxOS does not have return an error. Each one
//! also calls a function that does not exist, so a program that can reach it does not link
//! until it says that it copes with the error: see `accept_unsupported!` of
//! `hyperflux-fluxos`.

use std::fmt;
use std::io::{self, ErrorKind, IoSlice, IoSliceMut, Read, Write};
use std::mem::MaybeUninit;
use std::net::{self, Shutdown, SocketAddr};
use std::os::fluxos::net::{Pollable, TcpStreamExt};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::sys::c_int;
use crate::{Domain, Protocol, SockAddr, TcpKeepalive, Type};

macro_rules! unsupported {
    ($name: ident) => {{
        extern "C" {
            fn $name();
        }
        // SAFETY: the program defines it, as a function that does nothing.
        unsafe { $name() };
        Err(io::ErrorKind::Unsupported.into())
    }};
}

fn error<T>(kind: ErrorKind, message: &'static str) -> io::Result<T> {
    Err(io::Error::new(kind, message))
}

enum State {
    /// Also a socket that is not connected yet.
    Stream(net::TcpStream),
    /// Since `bind`. It can still become a stream.
    Listener(net::TcpListener),
}

impl State {
    fn share(&self) -> State {
        // It cannot fail: clones are only references.
        match self {
            State::Stream(stream) => State::Stream(stream.try_clone().expect("clone a stream")),
            State::Listener(listener) => {
                State::Listener(listener.try_clone().expect("clone a listener"))
            }
        }
    }
}

struct Shared {
    state: Mutex<State>,
    /// The program chose the port itself.
    chose_port: AtomicBool,
    reuse_address: AtomicBool,
}

/// Owned wrapper around a system socket.
///
/// On FluxOS, it is a [`std::net::TcpStream`] or, after `bind`, a
/// [`std::net::TcpListener`]. `From` converts to both. For a socket of the wrong kind, it
/// gives an unconnected stream, or panics because there is no listener without an address.
pub struct Socket(Arc<Shared>);

impl Socket {
    fn from_state(state: State) -> Socket {
        Socket(Arc::new(Shared {
            state: Mutex::new(state),
            chose_port: AtomicBool::new(false),
            reuse_address: AtomicBool::new(false),
        }))
    }

    pub(crate) fn share(&self) -> Socket {
        Socket(Arc::clone(&self.0))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// For calls that can wait, without the lock.
    fn stream(&self) -> io::Result<net::TcpStream> {
        match &*self.lock() {
            State::Stream(stream) => stream.try_clone(),
            State::Listener(_) => error(ErrorKind::NotConnected, "the socket is not connected"),
        }
    }

    /// As `stream`.
    fn listener(&self) -> io::Result<net::TcpListener> {
        match &*self.lock() {
            State::Stream(_) => error(ErrorKind::InvalidInput, "the socket does not listen"),
            State::Listener(listener) => listener.try_clone(),
        }
    }

    /// Creates a new socket and sets common flags.
    pub fn new(domain: Domain, ty: Type, protocol: Option<Protocol>) -> io::Result<Socket> {
        Socket::new_raw(domain, ty, protocol)
    }

    /// Creates a new socket.
    pub fn new_raw(domain: Domain, ty: Type, protocol: Option<Protocol>) -> io::Result<Socket> {
        if domain != Domain::IPV4 {
            return error(ErrorKind::Unsupported, "FluxOS has only IPv4 sockets");
        }
        if ty != Type::STREAM || protocol.is_some_and(|protocol| protocol != Protocol::TCP) {
            return error(ErrorKind::Unsupported, "FluxOS has only TCP sockets");
        }
        Ok(Self::from_state(State::Stream(
            net::TcpStream::unconnected(),
        )))
    }

    /// Binds this socket to the specified address. On FluxOS, connections can arrive from
    /// here on, before `listen`.
    pub fn bind(&self, address: &SockAddr) -> io::Result<()> {
        let mut state = self.lock();
        let State::Stream(stream) = &*state else {
            return error(ErrorKind::InvalidInput, "the socket is bound already");
        };
        if stream.local_addr()?.port() != 0 {
            return error(ErrorKind::InvalidInput, "the socket is connected already");
        }
        let address = socket_address(address);
        let listener = net::TcpListener::bind(address)?;
        listener.set_nonblocking(stream.nonblocking())?;
        self.0
            .chose_port
            .store(address.port() != 0, Ordering::Relaxed);
        *state = State::Listener(listener);
        Ok(())
    }

    /// A stream to connect, and whether it is nonblocking.
    fn stream_to_connect(&self) -> io::Result<net::TcpStream> {
        let mut state = self.lock();
        if let State::Listener(listener) = &*state {
            if self.0.chose_port.load(Ordering::Relaxed) {
                return error(
                    ErrorKind::Unsupported,
                    "FluxOS chooses the port of a socket that connects",
                );
            }
            *state = State::Stream(stream_like(listener)?);
        }
        match &*state {
            State::Stream(stream) => stream.try_clone(),
            State::Listener(_) => unreachable!("it was replaced"),
        }
    }

    /// Initiate a connection on this socket to the specified address. If the socket is
    /// nonblocking, this returns `ErrorKind::WouldBlock` when the connection is on its way.
    /// On Linux, that is the error `EINPROGRESS`.
    pub fn connect(&self, address: &SockAddr) -> io::Result<()> {
        let stream = self.stream_to_connect()?;
        stream.start_connect(&socket_address(address))?;
        if stream.nonblocking() {
            return Err(ErrorKind::WouldBlock.into());
        }
        finish_connecting(&stream, None)
    }

    /// Initiate a connection on this socket to the specified address, only
    /// only waiting for a certain period of time for the connection to be
    /// established.
    pub fn connect_timeout(&self, address: &SockAddr, timeout: Duration) -> io::Result<()> {
        if timeout.is_zero() {
            return error(ErrorKind::InvalidInput, "cannot set a 0 duration timeout");
        }
        let stream = self.stream_to_connect()?;
        stream.start_connect(&socket_address(address))?;
        finish_connecting(&stream, Some(timeout))
    }

    /// Mark a socket as ready to accept incoming connection requests. FluxOS has a fixed
    /// backlog.
    pub fn listen(&self, _backlog: c_int) -> io::Result<()> {
        if matches!(&*self.lock(), State::Stream(_)) {
            self.bind(&SocketAddr::from(([0, 0, 0, 0], 0)).into())?;
        }
        Ok(())
    }

    /// Accept a new incoming connection from this listener.
    pub fn accept(&self) -> io::Result<(Socket, SockAddr)> {
        let (stream, address) = self.listener()?.accept()?;
        Ok((stream.into(), address.into()))
    }

    /// Accept a new incoming connection from this listener.
    pub fn accept_raw(&self) -> io::Result<(Socket, SockAddr)> {
        self.accept()
    }

    /// Returns the socket address of the local half of this socket.
    pub fn local_addr(&self) -> io::Result<SockAddr> {
        match &*self.lock() {
            State::Stream(stream) => stream.local_addr(),
            State::Listener(listener) => listener.local_addr(),
        }
        .map(SockAddr::from)
    }

    /// Returns the socket address of the remote peer of this socket.
    pub fn peer_addr(&self) -> io::Result<SockAddr> {
        self.stream()?.peer_addr().map(SockAddr::from)
    }

    /// Returns the [`Type`] of this socket.
    pub fn r#type(&self) -> io::Result<Type> {
        Ok(Type::STREAM)
    }

    /// Creates a new independently owned handle to the underlying socket.
    pub fn try_clone(&self) -> io::Result<Socket> {
        Ok(self.share())
    }

    /// Returns true if this socket is set to nonblocking mode, false otherwise.
    pub fn nonblocking(&self) -> io::Result<bool> {
        Ok(match &*self.lock() {
            State::Stream(stream) => stream.nonblocking(),
            State::Listener(listener) => listener.nonblocking(),
        })
    }

    /// Moves this socket into or out of nonblocking mode.
    pub fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        match &*self.lock() {
            State::Stream(stream) => stream.set_nonblocking(nonblocking),
            State::Listener(listener) => listener.set_nonblocking(nonblocking),
        }
    }

    /// Shuts down the read, write, or both halves of this connection.
    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        self.stream()?.shutdown(how)
    }

    /// Receives data on the socket from the remote address to which it is
    /// connected.
    pub fn recv(&self, buf: &mut [MaybeUninit<u8>]) -> io::Result<usize> {
        // SAFETY: as in `peek`.
        (&self.stream()?).read(unsafe { assume_init(buf) })
    }

    /// Receives data on the socket from the remote address to which it is
    /// connected, without removing that data from the queue.
    pub fn peek(&self, buf: &mut [MaybeUninit<u8>]) -> io::Result<usize> {
        // SAFETY: on FluxOS, `std` only writes to the buffer.
        self.stream()?.peek(unsafe { assume_init(buf) })
    }

    /// Returns the sender of the data at the beginning of the receive queue. This is for
    /// UDP, which FluxOS does not have yet.
    pub fn peek_sender(&self) -> io::Result<SockAddr> {
        error(ErrorKind::Unsupported, "FluxOS has only TCP sockets")
    }

    /// Sends data on the socket to a connected peer.
    pub fn send(&self, buf: &[u8]) -> io::Result<usize> {
        (&self.stream()?).write(buf)
    }

    /// Sends data on the socket to a connected peer.
    pub fn send_vectored(&self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        (&self.stream()?).write_vectored(bufs)
    }

    /// Get the value of the `SO_ERROR` option on this socket.
    pub fn take_error(&self) -> io::Result<Option<io::Error>> {
        match &*self.lock() {
            State::Stream(stream) => stream.take_error(),
            State::Listener(listener) => listener.take_error(),
        }
    }

    /// Whether the socket sends keepalive packets. On FluxOS, it never does.
    pub fn keepalive(&self) -> io::Result<bool> {
        Ok(false)
    }

    /// FluxOS cannot send keepalive packets.
    pub fn set_keepalive(&self, keepalive: bool) -> io::Result<()> {
        if !keepalive {
            return Ok(());
        }
        unsupported!(fluxos_unsupported_net_set_keepalive)
    }

    /// FluxOS cannot send keepalive packets.
    pub fn set_tcp_keepalive(&self, _: &TcpKeepalive) -> io::Result<()> {
        self.set_keepalive(true)
    }

    /// How long closing waits. On FluxOS, it never does.
    pub fn linger(&self) -> io::Result<Option<Duration>> {
        Ok(None)
    }

    /// FluxOS always sends the rest in the background.
    pub fn set_linger(&self, linger: Option<Duration>) -> io::Result<()> {
        if linger.is_none() {
            return Ok(());
        }
        unsupported!(fluxos_unsupported_net_set_linger)
    }

    /// Whether the program has set `set_tcp_nodelay`.
    pub fn tcp_nodelay(&self) -> io::Result<bool> {
        match &*self.lock() {
            State::Stream(stream) => stream.nodelay(),
            State::Listener(_) => Ok(false),
        }
    }

    /// FluxOS sends everything at once, whatever the program sets here.
    pub fn set_tcp_nodelay(&self, nodelay: bool) -> io::Result<()> {
        match &*self.lock() {
            State::Stream(stream) => stream.set_nodelay(nodelay),
            State::Listener(_) => Ok(()),
        }
    }

    /// Whether the program has set `set_reuse_address`.
    pub fn reuse_address(&self) -> io::Result<bool> {
        Ok(self.0.reuse_address.load(Ordering::Relaxed))
    }

    /// On FluxOS, a port is free as soon as nobody listens there, whatever the program sets
    /// here.
    pub fn set_reuse_address(&self, reuse: bool) -> io::Result<()> {
        self.0.reuse_address.store(reuse, Ordering::Relaxed);
        Ok(())
    }

    /// The program cannot ask FluxOS for the size of its buffers.
    pub fn recv_buffer_size(&self) -> io::Result<usize> {
        unsupported!(fluxos_unsupported_net_buffer_size)
    }

    /// FluxOS chooses the size of its buffers.
    pub fn set_recv_buffer_size(&self, _: usize) -> io::Result<()> {
        unsupported!(fluxos_unsupported_net_buffer_size)
    }

    /// As [`recv_buffer_size`](Self::recv_buffer_size).
    pub fn send_buffer_size(&self) -> io::Result<usize> {
        unsupported!(fluxos_unsupported_net_buffer_size)
    }

    /// FluxOS chooses the size of its buffers.
    pub fn set_send_buffer_size(&self, _: usize) -> io::Result<()> {
        unsupported!(fluxos_unsupported_net_buffer_size)
    }

    /// Get value for the `SO_RCVTIMEO` option on this socket.
    pub fn read_timeout(&self) -> io::Result<Option<Duration>> {
        self.stream()?.read_timeout()
    }

    /// Set value for the `SO_RCVTIMEO` option on this socket.
    pub fn set_read_timeout(&self, duration: Option<Duration>) -> io::Result<()> {
        self.stream()?.set_read_timeout(duration)
    }

    /// Get value for the `SO_SNDTIMEO` option on this socket.
    pub fn write_timeout(&self) -> io::Result<Option<Duration>> {
        self.stream()?.write_timeout()
    }

    /// Set value for the `SO_SNDTIMEO` option on this socket.
    pub fn set_write_timeout(&self, duration: Option<Duration>) -> io::Result<()> {
        self.stream()?.set_write_timeout(duration)
    }

    /// Get the value of the `IP_TTL` option for this socket.
    pub fn ttl_v4(&self) -> io::Result<u32> {
        match &*self.lock() {
            State::Stream(stream) => stream.ttl(),
            State::Listener(listener) => listener.ttl(),
        }
    }

    /// FluxOS chooses the TTL.
    pub fn set_ttl_v4(&self, _: u32) -> io::Result<()> {
        unsupported!(fluxos_unsupported_net_set_ttl)
    }

    /// Get the value of the `IP_TOS` option for this socket. FluxOS sends 0.
    pub fn tos_v4(&self) -> io::Result<u32> {
        Ok(0)
    }

    /// FluxOS always sends 0.
    pub fn set_tos_v4(&self, _: u32) -> io::Result<()> {
        unsupported!(fluxos_unsupported_net_set_tos)
    }
}

fn socket_address(address: &SockAddr) -> SocketAddr {
    address.as_socket().expect("there are no others")
}

/// A new stream instead of a socket that is bound, with the same settings.
fn stream_like(listener: &net::TcpListener) -> io::Result<net::TcpStream> {
    let stream = net::TcpStream::unconnected();
    stream.set_nonblocking(listener.nonblocking())?;
    Ok(stream)
}

/// Waits until the other end has answered.
fn finish_connecting(stream: &net::TcpStream, timeout: Option<Duration>) -> io::Result<()> {
    let poller = std::os::fluxos::net::Poller::new()?;
    stream.register(&poller, 0, false, true)?;
    let count = poller.wait(&mut [Default::default()], timeout);
    stream.deregister(&poller)?;
    if count? == 0 {
        // As on Linux, the connection can still come later. `std` cannot stop it.
        return Err(ErrorKind::TimedOut.into());
    }
    match stream.take_error()? {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// # Safety
/// The buffer is only written.
unsafe fn assume_init(buf: &mut [MaybeUninit<u8>]) -> &mut [u8] {
    // SAFETY: both have the same layout.
    unsafe { &mut *(buf as *mut [MaybeUninit<u8>] as *mut [u8]) }
}

impl Read for Socket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&*self).read(buf)
    }

    fn read_vectored(&mut self, bufs: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        (&*self).read_vectored(bufs)
    }
}

impl<'a> Read for &'a Socket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&self.stream()?).read(buf)
    }

    fn read_vectored(&mut self, bufs: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        (&self.stream()?).read_vectored(bufs)
    }
}

impl Write for Socket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.send(buf)
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.send_vectored(bufs)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> Write for &'a Socket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.send(buf)
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.send_vectored(bufs)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl fmt::Debug for Socket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Socket")
            .field("local_addr", &self.local_addr().ok())
            .field("peer_addr", &self.peer_addr().ok())
            .finish()
    }
}

impl From<net::TcpStream> for Socket {
    fn from(stream: net::TcpStream) -> Socket {
        Socket::from_state(State::Stream(stream))
    }
}

impl From<net::TcpListener> for Socket {
    fn from(listener: net::TcpListener) -> Socket {
        Socket::from_state(State::Listener(listener))
    }
}

impl From<Socket> for net::TcpStream {
    fn from(socket: Socket) -> net::TcpStream {
        match socket.lock().share() {
            State::Stream(stream) => stream,
            State::Listener(listener) => stream_like(&listener).expect("create a stream"),
        }
    }
}

impl From<Socket> for net::TcpListener {
    fn from(socket: Socket) -> net::TcpListener {
        match socket.lock().share() {
            State::Stream(_) => panic!("call `bind` before converting the socket to a listener"),
            State::Listener(listener) => listener,
        }
    }
}
