/*
 * Copyright 2026 Ada Morgan, John Regan and the libudp contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use crate::handle::multicast;
use crate::utils::config::SocketConfig;
use bytes::BytesMut;
use libc::c_int;
use rustix::io::Errno;
use socket2::{Domain, MsgHdr, SockAddr, SockAddrStorage, SockRef, Socket, Type};
use std::io::{self, IoSlice};
use std::mem;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::os::fd::AsRawFd;

fn new_socket(domain: Domain, kind: Type) -> io::Result<Socket> {
    #[cfg(target_os = "macos")]
    {
        let socket = Socket::new(domain, kind, None)?;
        socket.set_nonblocking(true)?;
        Ok(socket)
    }
    #[cfg(not(target_os = "macos"))]
    Socket::new(domain, kind.nonblocking(), None)
}

pub(crate) fn datagram(config: &SocketConfig) -> io::Result<UdpSocket> {
    let address = config
        .local_address()
        .unwrap_or_else(|| match config.remote_address() {
            Some(SocketAddr::V6(_)) => SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), 0),
            _ => SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 0),
        });
    let socket = new_socket(Domain::for_address(address), Type::DGRAM)?;
    if config.is_address_shared() {
        #[cfg(target_os = "freebsd")]
        socket.set_reuse_port_lb(true)?;
        #[cfg(not(target_os = "freebsd"))]
        socket.set_reuse_port(true)?;
    }
    if address.is_ipv6() {
        if let Err(error) = socket.set_only_v6(false) {
            if error.raw_os_error() != Some(Errno::AFNOSUPPORT.raw_os_error()) {
                return Err(error);
            }
        }
    }
    if address.is_ipv6() {
        enable(&socket, libc::IPPROTO_IPV6, libc::IPV6_RECVPKTINFO)?;
        #[cfg(target_os = "linux")]
        enable(&socket, libc::IPPROTO_IPV6, libc::IPV6_RECVERR)?;
    }
    if address.is_ipv4() || cfg!(target_os = "linux") {
        #[cfg(not(target_os = "freebsd"))]
        enable(&socket, libc::IPPROTO_IP, libc::IP_PKTINFO)?;
        #[cfg(target_os = "freebsd")]
        enable(&socket, libc::IPPROTO_IP, libc::IP_RECVDSTADDR)?;
        #[cfg(target_os = "linux")]
        enable(&socket, libc::IPPROTO_IP, libc::IP_RECVERR)?;
    }
    if config.is_broadcast_enabled() {
        socket.set_broadcast(true)?;
    }
    if let Some(size) = config.receive_buffer_size() {
        socket.set_recv_buffer_size(size)?;
    }
    if let Some(size) = config.send_buffer_size() {
        socket.set_send_buffer_size(size)?;
    }
    socket.bind(&SockAddr::from(address))?;
    multicast::configure(&socket, config)?;
    if let Some(remote_address) = config.remote_address() {
        socket.connect(&SockAddr::from(remote_address))?;
    }
    Ok(UdpSocket::from(socket))
}

fn enable(socket: &Socket, level: c_int, name: c_int) -> io::Result<()> {
    let value: c_int = 1;
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            name,
            (&raw const value).cast(),
            mem::size_of::<c_int>() as libc::socklen_t,
        )
    };
    if result == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// The control messages of one datagram, aligned like a `cmsghdr`.
#[repr(C, align(8))]
pub(crate) struct Control([u8; 128]);

impl Control {
    pub(crate) fn new() -> Self {
        Self([0; 128])
    }

    pub(crate) fn as_mut_ptr(&mut self) -> *mut libc::c_void {
        self.0.as_mut_ptr().cast()
    }

    /// Writes the control message that sends a datagram from the `address`, returning its length.
    pub(crate) fn set_source(&mut self, address: SocketAddr) -> usize {
        match address.ip().to_canonical() {
            #[cfg(not(target_os = "freebsd"))]
            IpAddr::V4(address) => {
                let mut info: libc::in_pktinfo = unsafe { mem::zeroed() };
                info.ipi_spec_dst.s_addr = u32::from_ne_bytes(address.octets());
                self.write(libc::IPPROTO_IP, libc::IP_PKTINFO, info)
            }
            #[cfg(target_os = "freebsd")]
            IpAddr::V4(address) => {
                let info = libc::in_addr {
                    s_addr: u32::from_ne_bytes(address.octets()),
                };
                self.write(libc::IPPROTO_IP, libc::IP_SENDSRCADDR, info)
            }
            IpAddr::V6(address) => {
                let mut info: libc::in6_pktinfo = unsafe { mem::zeroed() };
                info.ipi6_addr.s6_addr = address.octets();
                self.write(libc::IPPROTO_IPV6, libc::IPV6_PKTINFO, info)
            }
        }
    }

    fn write<T>(&mut self, level: c_int, kind: c_int, value: T) -> usize {
        self.0.fill(0);
        let header = self.0.as_mut_ptr().cast::<libc::cmsghdr>();
        unsafe {
            (*header).cmsg_len = libc::CMSG_LEN(mem::size_of::<T>() as u32) as _;
            (*header).cmsg_level = level;
            (*header).cmsg_type = kind;
            libc::CMSG_DATA(header).cast::<T>().write_unaligned(value);
            libc::CMSG_SPACE(mem::size_of::<T>() as u32) as usize
        }
    }
}

/// Finds the address that a received datagram was sent to, with the port of the `local` address.
///
/// # Safety
///
/// The control messages of the `header` must have been filled by the kernel.
pub(crate) unsafe fn destination(header: &libc::msghdr, local: SocketAddr) -> Option<SocketAddr> {
    let mut message = unsafe { libc::CMSG_FIRSTHDR(header) };
    while let Some(control) = unsafe { message.as_ref() } {
        let data = unsafe { libc::CMSG_DATA(control) };
        let address = match (control.cmsg_level, control.cmsg_type) {
            #[cfg(not(target_os = "freebsd"))]
            (libc::IPPROTO_IP, libc::IP_PKTINFO) => {
                let info = unsafe { data.cast::<libc::in_pktinfo>().read_unaligned() };
                Some(IpAddr::V4(Ipv4Addr::from(
                    info.ipi_addr.s_addr.to_ne_bytes(),
                )))
            }
            #[cfg(target_os = "freebsd")]
            (libc::IPPROTO_IP, libc::IP_RECVDSTADDR) => {
                let info = unsafe { data.cast::<libc::in_addr>().read_unaligned() };
                Some(IpAddr::V4(Ipv4Addr::from(info.s_addr.to_ne_bytes())))
            }
            (libc::IPPROTO_IPV6, libc::IPV6_PKTINFO) => {
                let info = unsafe { data.cast::<libc::in6_pktinfo>().read_unaligned() };
                Some(IpAddr::V6(Ipv6Addr::from(info.ipi6_addr.s6_addr)))
            }
            _ => None,
        };
        if let Some(address) = address {
            let address = match (address, local) {
                (IpAddr::V4(address), SocketAddr::V6(_)) => IpAddr::V6(address.to_ipv6_mapped()),
                _ => address,
            };
            return Some(SocketAddr::new(address, local.port()));
        }
        message = unsafe { libc::CMSG_NXTHDR(header, message) };
    }
    None
}

/// Receives a datagram, returning its length, its sender and the address it was sent to.
pub(crate) fn receive_from(
    socket: &UdpSocket,
    buffer: &mut BytesMut,
    limit: usize,
    local: SocketAddr,
) -> io::Result<(usize, SocketAddr, Option<SocketAddr>)> {
    loop {
        let spare = buffer.spare_capacity_mut();
        let mut vector = libc::iovec {
            iov_base: spare.as_mut_ptr().cast(),
            iov_len: limit.min(spare.len()),
        };
        let mut address = SockAddrStorage::zeroed();
        let mut control = Control::new();
        let mut header: libc::msghdr = unsafe { mem::zeroed() };
        header.msg_name = (&raw mut address).cast();
        header.msg_namelen = mem::size_of::<SockAddrStorage>() as libc::socklen_t;
        header.msg_iov = &raw mut vector;
        header.msg_iovlen = 1;
        header.msg_control = control.as_mut_ptr();
        header.msg_controllen = mem::size_of::<Control>() as _;
        let length = unsafe { libc::recvmsg(socket.as_raw_fd(), &mut header, 0) };
        if length < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        let length = length as usize;
        unsafe { buffer.set_len(buffer.len() + length) };
        let sender = unsafe { SockAddr::new(address, header.msg_namelen) };
        let sender = sender.as_socket().ok_or(io::ErrorKind::InvalidData)?;
        return Ok((length, sender, unsafe { destination(&header, local) }));
    }
}

/// Whether the `error` tells that a sent datagram could not be delivered.
pub(crate) fn is_unreachable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
    )
}

/// Receives the errors that were reported for sent datagrams, each with the address the datagram was sent to.
///
/// Returns `false` if there were none.
#[cfg(target_os = "linux")]
pub(crate) fn receive_errors(
    socket: &impl AsRawFd,
    mut callback: impl FnMut(io::Error, Option<SocketAddr>),
) -> bool {
    let mut found = false;
    loop {
        let mut address = SockAddrStorage::zeroed();
        let mut control = Control::new();
        let mut header: libc::msghdr = unsafe { mem::zeroed() };
        header.msg_name = (&raw mut address).cast();
        header.msg_namelen = mem::size_of::<SockAddrStorage>() as libc::socklen_t;
        header.msg_control = control.as_mut_ptr();
        header.msg_controllen = mem::size_of::<Control>() as _;
        let length = unsafe {
            libc::recvmsg(
                socket.as_raw_fd(),
                &mut header,
                libc::MSG_ERRQUEUE | libc::MSG_DONTWAIT,
            )
        };
        if length < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return found;
        }
        let address = unsafe { SockAddr::new(address, header.msg_namelen) }.as_socket();
        let mut message = unsafe { libc::CMSG_FIRSTHDR(&header) };
        while let Some(control) = unsafe { message.as_ref() } {
            if matches!(
                (control.cmsg_level, control.cmsg_type),
                (libc::IPPROTO_IP, libc::IP_RECVERR) | (libc::IPPROTO_IPV6, libc::IPV6_RECVERR)
            ) {
                let error = unsafe {
                    libc::CMSG_DATA(control)
                        .cast::<libc::sock_extended_err>()
                        .read_unaligned()
                };
                found = true;
                callback(io::Error::from_raw_os_error(error.ee_errno as i32), address);
            }
            message = unsafe { libc::CMSG_NXTHDR(&header, message) };
        }
    }
}

/// Sends a datagram to the `address`, from the `local` address if there is one.
pub(crate) fn send_to(
    socket: &UdpSocket,
    data: &[u8],
    address: SocketAddr,
    local: Option<SocketAddr>,
) -> io::Result<usize> {
    let Some(local) = local else {
        return socket.send_to(data, address);
    };
    let mut control = Control::new();
    let length = control.set_source(local);
    let address = SockAddr::from(address);
    let buffers = [IoSlice::new(data)];
    let message = MsgHdr::new()
        .with_addr(&address)
        .with_buffers(&buffers)
        .with_control(&control.0[..length]);
    SockRef::from(socket).sendmsg(&message, 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    use std::os::fd::AsFd;
    use std::time::Duration;

    fn await_ready(fd: &impl AsFd, events: PollFlags) {
        let timeout = Timespec {
            tv_sec: 5,
            tv_nsec: 0,
        };
        assert_eq!(
            poll(&mut [PollFd::new(fd, events)], Some(&timeout)).unwrap(),
            1
        );
    }

    fn datagram_config() -> SocketConfig {
        SocketConfig {
            address: Some("127.0.0.1:0".parse().unwrap()),
            remote_address: None,
            is_address_shared: false,
            is_broadcast_enabled: false,
            topic_groups: Vec::new(),
            network_interface: None,
            max_age: None,
            is_loopback_enabled: true,
            receive_buffer_size: None,
            send_buffer_size: None,
            afk_timeout: None,
            timeout: Duration::from_secs(30),
        }
    }

    #[test]
    fn datagram() {
        let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
        let config = SocketConfig {
            remote_address: Some(peer.local_addr().unwrap()),
            is_address_shared: true,
            is_broadcast_enabled: true,
            receive_buffer_size: Some(65536),
            send_buffer_size: Some(32768),
            ..datagram_config()
        };
        let socket = super::datagram(&config).unwrap();
        assert_eq!(socket.peer_addr().unwrap(), peer.local_addr().unwrap());
        assert!(socket.broadcast().unwrap());
        assert!(SockRef::from(&socket).recv_buffer_size().unwrap() >= 65536);
        assert!(SockRef::from(&socket).send_buffer_size().unwrap() >= 32768);
        assert_eq!(
            socket.recv(&mut [0; 1]).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        let shared = SocketConfig {
            address: Some(socket.local_addr().unwrap()),
            remote_address: None,
            ..config
        };
        assert!(super::datagram(&shared).is_ok());
        assert!(
            super::datagram(&SocketConfig {
                is_address_shared: false,
                ..shared
            })
            .is_err()
        );
    }

    #[test]
    fn receive_from() {
        let server = super::datagram(&datagram_config()).unwrap();
        let local = server.local_addr().unwrap();
        assert_eq!(
            super::receive_from(&server, &mut BytesMut::with_capacity(4), 4, local)
                .unwrap_err()
                .kind(),
            io::ErrorKind::WouldBlock
        );
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        client.send_to(b"hello world", local).unwrap();
        await_ready(&server, PollFlags::IN);

        let mut buffer = BytesMut::with_capacity(5);
        let (length, address, destination) =
            super::receive_from(&server, &mut buffer, 5, local).unwrap();
        assert_eq!(length, 5);
        assert_eq!(address, client.local_addr().unwrap());
        assert_eq!(destination, Some(local));
        assert_eq!(&buffer[..], b"hello");
    }

    #[test]
    fn local_address() {
        let config = SocketConfig {
            address: Some("0.0.0.0:0".parse().unwrap()),
            ..datagram_config()
        };
        let server = super::datagram(&config).unwrap();
        let port = server.local_addr().unwrap().port();
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        client.send_to(b"ping", ("127.0.0.1", port)).unwrap();
        await_ready(&server, PollFlags::IN);

        let mut buffer = BytesMut::with_capacity(16);
        let (_, address, local) =
            super::receive_from(&server, &mut buffer, 16, server.local_addr().unwrap()).unwrap();
        assert_eq!(local, Some(SocketAddr::from(([127, 0, 0, 1], port))));

        super::send_to(&server, b"pong", address, local).unwrap();
        let (length, source) = client.recv_from(&mut [0; 16]).unwrap();
        assert_eq!(length, 4);
        assert_eq!(source, local.unwrap());
    }

    #[test]
    fn local_address_v6() {
        let config = SocketConfig {
            address: Some("[::]:0".parse().unwrap()),
            ..datagram_config()
        };
        let Ok(server) = super::datagram(&config) else {
            return;
        };
        let local = server.local_addr().unwrap();
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        client
            .send_to(b"ping", ("127.0.0.1", local.port()))
            .unwrap();
        await_ready(&server, PollFlags::IN);

        let mut buffer = BytesMut::with_capacity(16);
        let (_, address, destination) =
            super::receive_from(&server, &mut buffer, 16, local).unwrap();
        let mapped = SocketAddr::new(Ipv4Addr::LOCALHOST.to_ipv6_mapped().into(), local.port());
        assert_eq!(destination, Some(mapped));

        super::send_to(&server, b"pong", address, destination).unwrap();
        let (_, source) = client.recv_from(&mut [0; 16]).unwrap();
        assert_eq!(source, SocketAddr::from(([127, 0, 0, 1], local.port())));
    }

    #[test]
    fn receive_limit() {
        let server = super::datagram(&datagram_config()).unwrap();
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        client
            .send_to(b"hello world", server.local_addr().unwrap())
            .unwrap();
        await_ready(&server, PollFlags::IN);

        let mut buffer = BytesMut::with_capacity(64);
        let (length, _, _) =
            super::receive_from(&server, &mut buffer, 4, server.local_addr().unwrap()).unwrap();
        assert_eq!(length, 4);
        assert_eq!(&buffer[..], b"hell");
    }
}
