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

use crate::utils::config::SocketConfig;
#[cfg(not(target_os = "macos"))]
use socket2::InterfaceIndexOrAddress;
use socket2::Socket;
use std::io;
use std::net::{IpAddr, Ipv4Addr};

/// Whether an IPv6 socket accepts only the options of IPv6, and joins the topic groups of IPv4 by their IPv4-mapped
/// IPv6 addresses.
const IS_IPV6_ONLY: bool = cfg!(any(target_os = "macos", target_os = "freebsd"));

/// Sets the options of the topic groups on the bound `socket` and joins the topic groups of the `config`.
///
/// On Linux and Windows the options of IPv4 are set on an IPv6 socket too, as it also joins the topic groups of IPv4.
pub(crate) fn configure(socket: &Socket, config: &SocketConfig) -> io::Result<()> {
    let is_ipv6 = socket.local_addr()?.is_ipv6();
    let is_ipv4 = !is_ipv6 || !IS_IPV6_ONLY;
    // The index `0` is the interface of the operating system, which macOS rejects.
    if let Some(index) = config.network_interface().filter(|&index| index != 0) {
        if is_ipv4 {
            set_network_interface_v4(socket, index)?;
        }
        if is_ipv6 {
            socket.set_multicast_if_v6(index)?;
        }
    }
    if let Some(max_age) = config.max_age() {
        if is_ipv4 {
            socket.set_multicast_ttl_v4(max_age)?;
        }
        if is_ipv6 {
            socket.set_multicast_hops_v6(max_age)?;
        }
    }
    if !config.is_loopback_enabled() {
        if is_ipv4 {
            socket.set_multicast_loop_v4(false)?;
        }
        if is_ipv6 {
            socket.set_multicast_loop_v6(false)?;
        }
    }
    for &address in config.topic_groups() {
        join(socket, address, config.network_interface())?;
    }
    Ok(())
}

/// Joins the topic group of the `address`, with the option of its own family and not of the family of the socket.
pub(crate) fn join(socket: &Socket, address: IpAddr, interface: Option<u32>) -> io::Result<()> {
    let index = interface.unwrap_or(0);
    match group(socket, address)? {
        IpAddr::V4(address) => join_v4(socket, &address, index),
        IpAddr::V6(address) => socket.join_multicast_v6(&address, index),
    }
}

/// Leaves the topic group of the `address`, with the option of its own family and not of the family of the socket.
pub(crate) fn leave(socket: &Socket, address: IpAddr, interface: Option<u32>) -> io::Result<()> {
    let index = interface.unwrap_or(0);
    match group(socket, address)? {
        IpAddr::V4(address) => leave_v4(socket, &address, index),
        IpAddr::V6(address) => socket.leave_multicast_v6(&address, index),
    }
}

/// Gets the address of the topic group of the `address` for the family of the `socket`.
fn group(socket: &Socket, address: IpAddr) -> io::Result<IpAddr> {
    match address.to_canonical() {
        IpAddr::V4(address) if IS_IPV6_ONLY && socket.local_addr()?.is_ipv6() => {
            Ok(IpAddr::V6(address.to_ipv6_mapped()))
        }
        address => Ok(address),
    }
}

#[cfg(not(target_os = "macos"))]
fn join_v4(socket: &Socket, address: &Ipv4Addr, index: u32) -> io::Result<()> {
    socket.join_multicast_v4_n(address, &InterfaceIndexOrAddress::Index(index))
}

#[cfg(not(target_os = "macos"))]
fn leave_v4(socket: &Socket, address: &Ipv4Addr, index: u32) -> io::Result<()> {
    socket.leave_multicast_v4_n(address, &InterfaceIndexOrAddress::Index(index))
}

// The index in `IP_ADD_MEMBERSHIP` is ignored, so a request of RFC 3678 is used, which requires one.
#[cfg(target_os = "macos")]
fn join_v4(socket: &Socket, address: &Ipv4Addr, index: u32) -> io::Result<()> {
    if index == 0 {
        return socket.join_multicast_v4(address, &Ipv4Addr::UNSPECIFIED);
    }
    set_option(
        socket,
        libc::IPPROTO_IP,
        libc::MCAST_JOIN_GROUP,
        &group_request(address, index),
    )
}

#[cfg(target_os = "macos")]
fn leave_v4(socket: &Socket, address: &Ipv4Addr, index: u32) -> io::Result<()> {
    if index == 0 {
        return socket.leave_multicast_v4(address, &Ipv4Addr::UNSPECIFIED);
    }
    set_option(
        socket,
        libc::IPPROTO_IP,
        libc::MCAST_LEAVE_GROUP,
        &group_request(address, index),
    )
}

#[cfg(target_os = "macos")]
fn group_request(address: &Ipv4Addr, index: u32) -> libc::group_req {
    let group = socket2::SockAddr::from(std::net::SocketAddrV4::new(*address, 0));
    libc::group_req {
        gr_interface: index,
        // SAFETY: The address points to a `sockaddr_storage`, which is valid for reads.
        gr_group: unsafe { group.as_ptr().cast::<libc::sockaddr_storage>().read() },
    }
}

#[cfg(windows)]
fn set_network_interface_v4(socket: &Socket, index: u32) -> io::Result<()> {
    // An address in `0.0.0.0/8` is the index of the interface.
    socket.set_multicast_if_v4(&index.into())
}

#[cfg(unix)]
fn set_network_interface_v4(socket: &Socket, index: u32) -> io::Result<()> {
    let request = libc::ip_mreqn {
        imr_multiaddr: libc::in_addr { s_addr: 0 },
        imr_address: libc::in_addr { s_addr: 0 },
        imr_ifindex: index as _,
    };
    set_option(socket, libc::IPPROTO_IP, libc::IP_MULTICAST_IF, &request)
}

#[cfg(unix)]
fn set_option<T>(socket: &Socket, level: i32, name: i32, value: &T) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    // SAFETY: The value is valid for its size, and the descriptor is the one of the socket.
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            level,
            name,
            (value as *const T).cast(),
            size_of::<T>() as libc::socklen_t,
        )
    };
    if result == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handle::socket;
    use socket2::SockRef;
    use std::net::{Ipv4Addr, Ipv6Addr};
    use std::time::Duration;

    fn config(address: &str, topic_groups: Vec<IpAddr>) -> SocketConfig {
        SocketConfig {
            address: Some(address.parse().unwrap()),
            remote_address: None,
            is_address_shared: false,
            is_broadcast_enabled: false,
            topic_groups,
            network_interface: Some(0),
            max_age: Some(4),
            is_loopback_enabled: false,
            receive_buffer_size: None,
            send_buffer_size: None,
            afk_timeout: None,
            timeout: Duration::from_secs(30),
        }
    }

    #[test]
    fn configure() {
        let group = IpAddr::V4(Ipv4Addr::new(239, 255, 0, 1));
        let socket = socket::datagram(&config("0.0.0.0:0", vec![group])).unwrap();
        let socket = SockRef::from(&socket);
        assert_eq!(socket.multicast_ttl_v4().unwrap(), 4);
        assert!(!socket.multicast_loop_v4().unwrap());

        assert!(leave(&socket, group, Some(0)).is_ok());
        assert!(leave(&socket, group, Some(0)).is_err());
        assert!(join(&socket, group, None).is_ok());
    }

    #[test]
    fn configure_v6() {
        if std::net::UdpSocket::bind("[::1]:0").is_err() {
            return;
        }
        let socket = socket::datagram(&config("[::]:0", Vec::new())).unwrap();
        let socket = SockRef::from(&socket);
        assert_eq!(socket.multicast_hops_v6().unwrap(), 4);
        assert!(!socket.multicast_loop_v6().unwrap());

        let group = IpAddr::V4(Ipv4Addr::new(239, 255, 0, 2));
        let joined = join(&socket, group, Some(0));
        // FreeBSD joins the topic groups of IPv4 on an IPv6 socket since 16.0.
        if cfg!(target_os = "freebsd") && joined.is_err() {
            return;
        }
        joined.unwrap();
        assert!(leave(&socket, group, Some(0)).is_ok());
        let mapped = IpAddr::V6(Ipv4Addr::new(239, 255, 0, 2).to_ipv6_mapped());
        assert!(join(&socket, mapped, None).is_ok());
        assert!(leave(&socket, group, None).is_ok());

        let group = IpAddr::V6(Ipv6Addr::new(0xff15, 0, 0, 0, 0, 0, 0, 1));
        if join(&socket, group, None).is_ok() {
            assert!(leave(&socket, group, None).is_ok());
        }
    }

    #[cfg(windows)]
    fn loopback() -> u32 {
        1
    }

    #[cfg(unix)]
    fn loopback() -> u32 {
        let name = if cfg!(target_os = "linux") {
            c"lo"
        } else {
            c"lo0"
        };
        // SAFETY: The name is a valid C string.
        unsafe { libc::if_nametoindex(name.as_ptr()) }
    }

    #[test]
    fn network_interface() {
        let index = loopback();
        assert_ne!(index, 0);
        let group = IpAddr::V4(Ipv4Addr::new(239, 255, 0, 4));
        let socket = socket::datagram(&SocketConfig {
            network_interface: Some(index),
            ..config("0.0.0.0:0", vec![group])
        })
        .unwrap();
        let socket = SockRef::from(&socket);
        assert!(leave(&socket, group, Some(index)).is_ok());
        assert!(leave(&socket, group, Some(index)).is_err());
    }
}
