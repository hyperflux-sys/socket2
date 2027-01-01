//! Numbers for the types of this crate. FluxOS has none of its own.

#[allow(non_camel_case_types)]
pub(crate) type c_int = i32;

pub(crate) const AF_UNIX: c_int = 1;
pub(crate) const AF_INET: c_int = 2;
pub(crate) const AF_INET6: c_int = 10;
pub(crate) const SOCK_STREAM: c_int = 1;
pub(crate) const SOCK_DGRAM: c_int = 2;
#[cfg(feature = "all")]
pub(crate) const SOCK_RAW: c_int = 3;
#[cfg(feature = "all")]
pub(crate) const SOCK_SEQPACKET: c_int = 5;
pub(crate) const IPPROTO_ICMP: c_int = 1;
pub(crate) const IPPROTO_TCP: c_int = 6;
pub(crate) const IPPROTO_UDP: c_int = 17;
pub(crate) const IPPROTO_ICMPV6: c_int = 58;

mod names {
    pub(super) use super::*;
}

impl_debug!(
    crate::Domain,
    names::AF_UNIX,
    names::AF_INET,
    names::AF_INET6,
);

impl_debug!(crate::Type, names::SOCK_STREAM, names::SOCK_DGRAM,);

impl_debug!(
    crate::Protocol,
    names::IPPROTO_ICMP,
    names::IPPROTO_ICMPV6,
    names::IPPROTO_TCP,
    names::IPPROTO_UDP,
);
