use std::fmt;
use std::marker::PhantomData;
use std::net;
use std::ops::Deref;

use crate::Socket;

/// What [`SockRef`] can refer to, instead of everything with a file descriptor on Unix.
pub trait AsSocket {
    /// Returns a socket that shares the connection or the listener with this value. Dropping
    /// it does not close them.
    fn as_socket(&self) -> Socket;
}

impl AsSocket for Socket {
    fn as_socket(&self) -> Socket {
        self.share()
    }
}

impl AsSocket for net::TcpStream {
    fn as_socket(&self) -> Socket {
        // It cannot fail: clones are only references.
        self.try_clone().expect("clone a stream").into()
    }
}

impl AsSocket for net::TcpListener {
    fn as_socket(&self) -> Socket {
        // As above.
        self.try_clone().expect("clone a listener").into()
    }
}

/// A reference to a [`Socket`] that can be used to configure socket types other
/// than the `Socket` type itself.
pub struct SockRef<'s> {
    socket: Socket,
    _lifetime: PhantomData<&'s Socket>,
}

impl<'s> Deref for SockRef<'s> {
    type Target = Socket;

    fn deref(&self) -> &Self::Target {
        &self.socket
    }
}

impl<'s, S: AsSocket> From<&'s S> for SockRef<'s> {
    fn from(socket: &'s S) -> Self {
        SockRef {
            socket: socket.as_socket(),
            _lifetime: PhantomData,
        }
    }
}

impl fmt::Debug for SockRef<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SockRef")
            .field("local_addr", &self.socket.local_addr().ok())
            .field("peer_addr", &self.socket.peer_addr().ok())
            .finish()
    }
}
