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
    content: BytesMut,
    address: SocketAddr,
}

impl Message {
    /// Creates a new [`Message`] with the provided `content` and `address`.
    pub fn new(content: BytesMut, address: SocketAddr) -> Self {
        Self { content, address }
    }

    /// The raw content of this message.
    pub fn data(&self) -> &BytesMut {
        &self.content
    }

    /// The socket address of this message, the sender of a received message or the recipient of a sent message.
    pub fn socket_address(&self) -> SocketAddr {
        self.address
    }

    /// Consumes this message, returning its raw content.
    pub fn into_content(self) -> BytesMut {
        self.content
    }
}
