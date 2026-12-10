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

use crate::handle::Request;
use crate::handle::socket::{self, Control};
use bytes::BytesMut;
use socket2::{SockAddr, SockAddrStorage};
use std::any::Any;
use std::mem;
use std::net::SocketAddr;
use std::ptr;

/// Once submitted, the message must not be moved out of its box or released until the kernel has completed the
/// operation.
pub struct Message {
    header: libc::msghdr,
    vector: libc::iovec,
    address: SockAddrStorage,
    control: Control,
    content: BytesMut,
}

impl Message {
    pub(crate) fn receive(message: Option<Box<Self>>, capacity: usize) -> Box<Self> {
        let content = BytesMut::with_capacity(capacity);
        let mut message = Self::new(message, content);
        message.vector.iov_base = message.content.spare_capacity_mut().as_mut_ptr().cast();
        message.vector.iov_len = message.content.capacity();
        message.link(mem::size_of::<SockAddrStorage>() as libc::socklen_t);
        message.header.msg_control = message.control.as_mut_ptr();
        message.header.msg_controllen = mem::size_of::<Control>() as _;
        message
    }

    pub(crate) fn send(
        message: Option<Box<Self>>,
        packet: crate::Message,
        has_remote: bool,
    ) -> Box<Self> {
        let address = SockAddr::from(packet.address());
        let local_address = packet.local_address().filter(|_| !has_remote);
        let mut message = Self::new(message, packet.into_data());
        if let Some(local_address) = local_address {
            let length = message.control.set_source(local_address);
            message.header.msg_control = message.control.as_mut_ptr();
            message.header.msg_controllen = length as _;
        }
        message.vector.iov_base = message.content.as_ptr().cast_mut().cast();
        message.vector.iov_len = message.content.len();
        let length = if has_remote { 0 } else { address.len() };
        unsafe {
            ptr::copy_nonoverlapping(
                address.as_ptr().cast::<u8>(),
                ptr::addr_of_mut!(message.address).cast::<u8>(),
                length as usize,
            );
        }
        message.link(length);
        message
    }

    pub(crate) fn header(&mut self) -> *mut libc::msghdr {
        &mut self.header
    }

    /// Completes a received message, returning its data, its sender and the address it was sent to, with the port of
    /// the `local` address.
    pub(crate) fn complete(
        &mut self,
        length: usize,
        local: SocketAddr,
    ) -> (BytesMut, Option<SocketAddr>, Option<SocketAddr>) {
        unsafe { self.content.set_len(length.min(self.content.capacity())) };
        let destination = unsafe { socket::destination(&self.header, local) };
        let storage = mem::replace(&mut self.address, SockAddrStorage::zeroed());
        let address = unsafe { SockAddr::new(storage, self.header.msg_namelen) };
        (
            mem::take(&mut self.content),
            address.as_socket(),
            destination,
        )
    }

    pub(crate) fn take_content(&mut self) -> BytesMut {
        mem::take(&mut self.content)
    }

    fn new(message: Option<Box<Self>>, content: BytesMut) -> Box<Self> {
        let value = Self {
            header: unsafe { mem::zeroed() },
            vector: unsafe { mem::zeroed() },
            address: SockAddrStorage::zeroed(),
            control: Control::new(),
            content,
        };
        match message {
            Some(mut message) => {
                *message = value;
                message
            }
            None => Box::new(value),
        }
    }

    fn link(&mut self, name_length: libc::socklen_t) {
        self.header.msg_name = if name_length == 0 {
            ptr::null_mut()
        } else {
            ptr::addr_of_mut!(self.address).cast()
        };
        self.header.msg_namelen = name_length;
        self.header.msg_iov = &mut self.vector;
        self.header.msg_iovlen = 1;
    }
}

impl Request for Message {
    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}
