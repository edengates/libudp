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

use bytes::BytesMut;
use std::net::SocketAddr;

/// Represents a message received from or sent to a UDP socket.
///
/// The address is the sender of a received message and the recipient of a sent message.
#[derive(Debug)]
pub struct Message {
    data: BytesMut,
    address: SocketAddr,
    local_address: Option<SocketAddr>,
}

impl Message {
    /// Creates a new [`Message`] with the provided `data` and `address`.
    pub fn new(data: BytesMut, address: SocketAddr) -> Self {
        Self {
            data,
            address,
            local_address: None,
        }
    }

    pub(crate) fn received(
        data: BytesMut,
        address: SocketAddr,
        local_address: Option<SocketAddr>,
    ) -> Self {
        Self {
            data,
            address,
            local_address,
        }
    }

    /// Sets the local address of this message, the address it is sent from.
    ///
    /// On a socket that is bound to a wildcard address, a reply should be sent from the
    /// [`local_address`](Self::local_address) of the message it replies to. Ignored on a socket that is bound to a
    /// specific address or connected to a remote address.
    pub fn set_local_address(mut self, address: SocketAddr) -> Self {
        self.local_address = Some(address);
        self
    }

    /// The raw data of this message.
    pub fn data(&self) -> &BytesMut {
        &self.data
    }

    /// The socket address of this message, the sender of a received message or the recipient of a sent message.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// The local address of this message, the address a received message was sent to or the address a sent message
    /// is sent from.
    ///
    /// `None` if the operating system does not tell it, or, for a sent message, if it chooses the address itself.
    pub fn local_address(&self) -> Option<SocketAddr> {
        self.local_address
    }

    /// Consumes this message, returning its raw data.
    pub fn into_data(self) -> BytesMut {
        self.data
    }
}
