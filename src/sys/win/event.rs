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

//! The completed operations of sockets reported by the I/O completion port.
use crate::Message;
use crate::handle::socket::{self, Control};
use crate::handle::{Completion, Request};
use bytes::{BufMut, BytesMut};
use socket2::{SockAddr, SockAddrStorage};
use std::any::Any;
use std::io;
use std::mem;
use std::net::SocketAddr;
use std::ptr;
use windows_sys::Win32::Foundation::ERROR_MORE_DATA;
use windows_sys::Win32::Networking::WinSock::{
    SOCKADDR, SOCKET, SOCKET_ERROR, WSABUF, WSAEOPNOTSUPP, WSAMSG, WSASend, WSASendMsg, WSASendTo,
    WSASetLastError,
};
use windows_sys::Win32::System::IO::OVERLAPPED;

/// Once submitted, the event must not be moved or released until Windows has completed the operation.
/// The event is found again from its `OVERLAPPED`, which must stay the first field.
#[repr(C)]
pub struct Event {
    overlapped: OVERLAPPED,
    content: BytesMut,
    address: SockAddrStorage,
    address_length: i32,
    vector: WSABUF,
    message: WSAMSG,
    control: Control,
    control_length: usize,
    opcode: u32,
    result: i32,
    error: Option<io::Error>,
}

impl Event {
    pub(crate) const RECEIVE: u32 = 1 << 0;
    pub(crate) const SEND: u32 = 1 << 1;

    pub(crate) fn receive(event: Option<Box<Self>>, content: BytesMut) -> Box<Self> {
        let mut event = Self::new(event, content, Event::RECEIVE);
        event.address_length = mem::size_of::<SockAddrStorage>() as i32;
        event.control_length = mem::size_of::<Control>();
        event
    }

    pub(crate) fn send(event: Option<Box<Self>>, packet: Message, has_remote: bool) -> Box<Self> {
        let address = SockAddr::from(packet.address());
        let local_address = packet.local_address().filter(|_| !has_remote);
        let mut event = Self::new(event, packet.into_data(), Event::SEND);
        if let Some(local_address) = local_address {
            event.control_length = event.control.set_source(local_address);
        }
        if !has_remote {
            unsafe {
                ptr::copy_nonoverlapping(
                    address.as_ptr().cast::<u8>(),
                    ptr::addr_of_mut!(event.address).cast::<u8>(),
                    address.len() as usize,
                );
            }
            event.address_length = address.len();
        }
        event
    }

    fn new(event: Option<Box<Self>>, content: BytesMut, opcode: u32) -> Box<Self> {
        let value = Self {
            overlapped: unsafe { mem::zeroed() },
            content,
            address: SockAddrStorage::zeroed(),
            address_length: 0,
            vector: WSABUF {
                len: 0,
                buf: ptr::null_mut(),
            },
            message: unsafe { mem::zeroed() },
            control: Control::new(),
            control_length: 0,
            opcode,
            result: 0,
            error: None,
        };
        match event {
            Some(mut event) => {
                *event = value;
                event
            }
            None => Box::new(value),
        }
    }

    pub(crate) fn opcode(&self) -> u32 {
        self.opcode
    }

    pub(crate) fn result(&self) -> i32 {
        self.result
    }

    /// Takes the error that the operation failed with, with the address of the remote side if Windows tells it.
    pub(crate) fn take_error(&mut self) -> Option<(io::Error, Option<SocketAddr>)> {
        let error = self.error.take()?;
        let storage = mem::replace(&mut self.address, SockAddrStorage::zeroed());
        let address = unsafe { SockAddr::new(storage, self.message.namelen) }.as_socket();
        Some((error, address))
    }

    pub(crate) fn size(&self) -> usize {
        self.content.len()
    }

    /// Takes a received message, with the address it was sent to, with the port of the `local` address.
    pub(crate) fn take_message(&mut self, local: SocketAddr) -> Option<Message> {
        let storage = mem::replace(&mut self.address, SockAddrStorage::zeroed());
        let address = unsafe { SockAddr::new(storage, self.message.namelen) }.as_socket()?;
        let destination = self
            .control
            .destination(self.message.Control.len as usize, local);
        Some(Message::received(
            self.content.split(),
            address,
            destination,
        ))
    }

    pub(crate) fn take_content(&mut self) -> BytesMut {
        mem::take(&mut self.content)
    }

    fn link(&mut self, buffer: WSABUF) {
        self.vector = buffer;
        self.message = WSAMSG {
            name: ptr::addr_of_mut!(self.address).cast::<SOCKADDR>(),
            namelen: self.address_length,
            lpBuffers: &raw mut self.vector,
            dwBufferCount: 1,
            Control: self.control.buffer(self.control_length),
            dwFlags: 0,
        };
    }

    pub(crate) fn start(&mut self, socket: SOCKET) -> i32 {
        self.overlapped = unsafe { mem::zeroed() };
        unsafe {
            match self.opcode {
                Event::RECEIVE => {
                    let chunk = self.content.spare_capacity_mut();
                    let buffer = WSABUF {
                        len: chunk.len() as u32,
                        buf: chunk.as_mut_ptr().cast(),
                    };
                    self.link(buffer);
                    let Some(receive) = socket::receive_message(socket) else {
                        WSASetLastError(WSAEOPNOTSUPP);
                        return SOCKET_ERROR;
                    };
                    receive(
                        socket,
                        &mut self.message,
                        ptr::null_mut(),
                        &mut self.overlapped,
                        None,
                    )
                }
                _ if self.control_length > 0 => {
                    let buffer = WSABUF {
                        len: self.content.len() as u32,
                        buf: self.content.as_mut_ptr(),
                    };
                    self.link(buffer);
                    WSASendMsg(
                        socket,
                        &self.message,
                        0,
                        ptr::null_mut(),
                        &mut self.overlapped,
                        None,
                    )
                }
                _ => {
                    let buffer = WSABUF {
                        len: self.content.len() as u32,
                        buf: self.content.as_mut_ptr(),
                    };
                    if self.address_length == 0 {
                        WSASend(
                            socket,
                            &buffer,
                            1,
                            ptr::null_mut(),
                            0,
                            &mut self.overlapped,
                            None,
                        )
                    } else {
                        WSASendTo(
                            socket,
                            &buffer,
                            1,
                            ptr::null_mut(),
                            0,
                            ptr::addr_of!(self.address).cast::<SOCKADDR>(),
                            self.address_length,
                            &mut self.overlapped,
                            None,
                        )
                    }
                }
            }
        }
    }

    pub(crate) fn from_completion(completion: Completion) -> io::Result<Box<Self>> {
        let (mut event, length, error) = completion.into_parts::<Self>()?;
        if let Some(error) = error {
            if error.raw_os_error() != Some(ERROR_MORE_DATA as i32) {
                event.result = error.raw_os_error().unwrap_or(SOCKET_ERROR);
                event.error = Some(error);
                return Ok(event);
            }
        }
        if event.opcode == Event::RECEIVE {
            unsafe { event.content.advance_mut(length) };
        }
        Ok(event)
    }
}

impl Request for Event {
    fn overlapped(&mut self) -> *mut OVERLAPPED {
        &raw mut self.overlapped
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}
