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
use socket2::{Domain, SockAddr, Socket, Type};
use std::io;
use std::mem;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::os::windows::io::AsRawSocket;
use std::ptr;
use std::sync::OnceLock;
use windows_sys::Win32::Networking::WinSock::{
    CMSGHDR, IN_ADDR, IN_ADDR_0, IN_PKTINFO, IN6_ADDR, IN6_ADDR_0, IN6_PKTINFO, IP_PKTINFO,
    IPPROTO_IP, IPPROTO_IPV6, IPV6_PKTINFO, LPFN_WSARECVMSG, SIO_GET_EXTENSION_FUNCTION_POINTER,
    SO_EXCLUSIVEADDRUSE, SOCKET, SOCKET_ERROR, SOL_SOCKET, WSABUF, WSAGetLastError,
    WSAID_WSARECVMSG, WSAIoctl, setsockopt,
};

pub(crate) fn datagram(config: &SocketConfig) -> io::Result<UdpSocket> {
    let address = config
        .local_address()
        .unwrap_or_else(|| match config.remote_address() {
            Some(SocketAddr::V6(_)) => SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), 0),
            _ => SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 0),
        });
    let socket = Socket::new(Domain::for_address(address), Type::DGRAM, None)?;
    if config.is_address_shared() {
        socket.set_reuse_address(true)?;
    } else {
        exclusive_address(&socket)?;
    }
    if address.is_ipv6() {
        socket.set_only_v6(false)?;
        set_option(&socket, IPPROTO_IPV6, IPV6_PKTINFO, 1)?;
    }
    set_option(&socket, IPPROTO_IP, IP_PKTINFO, 1)?;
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

fn exclusive_address(socket: &Socket) -> io::Result<()> {
    set_option(socket, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, 1)
}

fn set_option(socket: &Socket, level: i32, name: i32, value: i32) -> io::Result<()> {
    let data = unsafe {
        setsockopt(
            socket.as_raw_socket() as SOCKET,
            level,
            name,
            (&value as *const i32).cast(),
            size_of::<i32>() as i32,
        )
    };
    if data == SOCKET_ERROR {
        Err(last_error())
    } else {
        Ok(())
    }
}

/// The `WSARecvMsg` extension function, which is found once from the first socket that receives a message.
pub(crate) fn receive_message(socket: SOCKET) -> LPFN_WSARECVMSG {
    static FUNCTION: OnceLock<LPFN_WSARECVMSG> = OnceLock::new();
    *FUNCTION.get_or_init(|| {
        let id = WSAID_WSARECVMSG;
        let mut function: LPFN_WSARECVMSG = None;
        let mut returned = 0;
        unsafe {
            WSAIoctl(
                socket,
                SIO_GET_EXTENSION_FUNCTION_POINTER,
                (&raw const id).cast(),
                mem::size_of_val(&id) as u32,
                (&raw mut function).cast(),
                mem::size_of::<LPFN_WSARECVMSG>() as u32,
                &mut returned,
                ptr::null_mut(),
                None,
            )
        };
        function
    })
}

const fn align(length: usize) -> usize {
    (length + mem::align_of::<usize>() - 1) & !(mem::align_of::<usize>() - 1)
}

const DATA_OFFSET: usize = align(mem::size_of::<CMSGHDR>());

/// The control messages of one datagram, aligned like a `CMSGHDR`.
#[repr(C, align(8))]
pub(crate) struct Control([u8; 64]);

impl Control {
    pub(crate) fn new() -> Self {
        Self([0; 64])
    }

    pub(crate) fn buffer(&mut self, length: usize) -> WSABUF {
        WSABUF {
            len: length as u32,
            buf: self.0.as_mut_ptr(),
        }
    }

    /// Writes the control message that sends a datagram from the `address`, returning its length.
    pub(crate) fn set_source(&mut self, address: SocketAddr) -> usize {
        match address.ip().to_canonical() {
            IpAddr::V4(address) => {
                let info = IN_PKTINFO {
                    ipi_addr: IN_ADDR {
                        S_un: IN_ADDR_0 {
                            S_addr: u32::from_ne_bytes(address.octets()),
                        },
                    },
                    ipi_ifindex: 0,
                };
                self.write(IPPROTO_IP, IP_PKTINFO, info)
            }
            IpAddr::V6(address) => {
                let info = IN6_PKTINFO {
                    ipi6_addr: IN6_ADDR {
                        u: IN6_ADDR_0 {
                            Byte: address.octets(),
                        },
                    },
                    ipi6_ifindex: 0,
                };
                self.write(IPPROTO_IPV6, IPV6_PKTINFO, info)
            }
        }
    }

    fn write<T>(&mut self, level: i32, kind: i32, value: T) -> usize {
        self.0.fill(0);
        let header = CMSGHDR {
            cmsg_len: DATA_OFFSET + mem::size_of::<T>(),
            cmsg_level: level,
            cmsg_type: kind,
        };
        unsafe {
            self.0
                .as_mut_ptr()
                .cast::<CMSGHDR>()
                .write_unaligned(header);
            self.0
                .as_mut_ptr()
                .add(DATA_OFFSET)
                .cast::<T>()
                .write_unaligned(value);
        }
        align(DATA_OFFSET + mem::size_of::<T>())
    }

    /// Finds the address that a received datagram was sent to, in the first `length` bytes, with the port of the
    /// `local` address.
    pub(crate) fn destination(&self, length: usize, local: SocketAddr) -> Option<SocketAddr> {
        let length = length.min(self.0.len());
        let mut offset = 0;
        while offset + DATA_OFFSET <= length {
            let header = unsafe {
                self.0
                    .as_ptr()
                    .add(offset)
                    .cast::<CMSGHDR>()
                    .read_unaligned()
            };
            if header.cmsg_len < DATA_OFFSET || offset + header.cmsg_len > length {
                return None;
            }
            let data = unsafe { self.0.as_ptr().add(offset + DATA_OFFSET) };
            let address = match (header.cmsg_level, header.cmsg_type) {
                (IPPROTO_IP, IP_PKTINFO)
                    if header.cmsg_len >= DATA_OFFSET + mem::size_of::<IN_PKTINFO>() =>
                {
                    let info = unsafe { data.cast::<IN_PKTINFO>().read_unaligned() };
                    Some(IpAddr::V4(Ipv4Addr::from(
                        unsafe { info.ipi_addr.S_un.S_addr }.to_ne_bytes(),
                    )))
                }
                (IPPROTO_IPV6, IPV6_PKTINFO)
                    if header.cmsg_len >= DATA_OFFSET + mem::size_of::<IN6_PKTINFO>() =>
                {
                    let info = unsafe { data.cast::<IN6_PKTINFO>().read_unaligned() };
                    Some(IpAddr::V6(Ipv6Addr::from(unsafe { info.ipi6_addr.u.Byte })))
                }
                _ => None,
            };
            if let Some(address) = address {
                let address = match (address, local) {
                    (IpAddr::V4(address), SocketAddr::V6(_)) => {
                        IpAddr::V6(address.to_ipv6_mapped())
                    }
                    _ => address,
                };
                return Some(SocketAddr::new(address, local.port()));
            }
            offset += align(header.cmsg_len);
        }
        None
    }
}

pub(crate) fn last_error() -> io::Error {
    io::Error::from_raw_os_error(unsafe { WSAGetLastError() })
}

#[cfg(test)]
mod tests {
    use super::*;
    use socket2::SockRef;
    use std::time::Duration;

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

        let exclusive = SocketConfig {
            address: Some(socket.local_addr().unwrap()),
            remote_address: None,
            ..config
        };
        assert!(super::datagram(&exclusive).is_err());
        assert!(
            super::datagram(&SocketConfig {
                is_address_shared: true,
                ..exclusive
            })
            .is_err()
        );
    }

    #[test]
    fn shared() {
        let first = super::datagram(&SocketConfig {
            is_address_shared: true,
            ..datagram_config()
        })
        .unwrap();
        let shared = SocketConfig {
            address: Some(first.local_addr().unwrap()),
            is_address_shared: true,
            ..datagram_config()
        };
        assert!(super::datagram(&shared).is_ok());
    }
}
