use std::net::{SocketAddr, SocketAddrV4, SocketAddrV6};

use crate::Domain;

/// The address of a socket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SockAddr(SocketAddr);

impl SockAddr {
    /// Returns this address's `Domain`.
    pub const fn domain(&self) -> Domain {
        Domain::for_address(self.0)
    }

    /// Returns true if this address is an IPv4 address.
    pub const fn is_ipv4(&self) -> bool {
        self.0.is_ipv4()
    }

    /// Returns true if this address is an IPv6 address.
    pub const fn is_ipv6(&self) -> bool {
        self.0.is_ipv6()
    }

    /// Returns true if this address is of a unix socket. FluxOS has none.
    pub const fn is_unix(&self) -> bool {
        false
    }

    /// Returns this address as a `SocketAddr`.
    pub const fn as_socket(&self) -> Option<SocketAddr> {
        Some(self.0)
    }

    /// Returns this address as a [`SocketAddrV4`] if it is an IPv4 address.
    pub const fn as_socket_ipv4(&self) -> Option<SocketAddrV4> {
        match self.0 {
            SocketAddr::V4(address) => Some(address),
            SocketAddr::V6(_) => None,
        }
    }

    /// Returns this address as a [`SocketAddrV6`] if it is an IPv6 address.
    pub const fn as_socket_ipv6(&self) -> Option<SocketAddrV6> {
        match self.0 {
            SocketAddr::V4(_) => None,
            SocketAddr::V6(address) => Some(address),
        }
    }
}

impl From<SocketAddr> for SockAddr {
    fn from(address: SocketAddr) -> SockAddr {
        SockAddr(address)
    }
}

impl From<SocketAddrV4> for SockAddr {
    fn from(address: SocketAddrV4) -> SockAddr {
        SockAddr(address.into())
    }
}

impl From<SocketAddrV6> for SockAddr {
    fn from(address: SocketAddrV6) -> SockAddr {
        SockAddr(address.into())
    }
}
