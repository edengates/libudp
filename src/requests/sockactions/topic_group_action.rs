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

use crate::requests::sockactions::SocketAction;
use crate::utils::Buffer;
use std::cell::RefCell;
use std::io;
use std::net::IpAddr;

/// Joins or leaves a topic group once it is executed.
#[must_use]
pub(crate) struct TopicGroupAction<'a> {
    buffer: &'a RefCell<Buffer>,
    address: IpAddr,
    interface: Option<u32>,
    is_joined: bool,
}

impl<'a> TopicGroupAction<'a> {
    pub(crate) fn new(
        buffer: &'a RefCell<Buffer>,
        address: IpAddr,
        interface: Option<u32>,
        is_joined: bool,
    ) -> Self {
        Self {
            buffer,
            address,
            interface,
            is_joined,
        }
    }
}

impl SocketAction<()> for TopicGroupAction<'_> {
    fn complete(self) -> io::Result<()> {
        let mut buffer = self.buffer.borrow_mut();
        if self.is_joined {
            buffer.join_topic_group(self.address, self.interface)
        } else {
            buffer.leave_topic_group(self.address, self.interface)
        }
    }
}
