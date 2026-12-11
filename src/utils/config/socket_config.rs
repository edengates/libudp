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

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

#[derive(Clone)]
pub struct SocketConfig {
    pub(crate) address: Option<SocketAddr>,
    pub(crate) remote_address: Option<SocketAddr>,
    pub(crate) is_address_shared: bool,
    pub(crate) is_broadcast_enabled: bool,
    pub(crate) topic_groups: Vec<IpAddr>,
    pub(crate) network_interface: Option<u32>,
    pub(crate) max_age: Option<u32>,
    pub(crate) is_loopback_enabled: bool,
    pub(crate) receive_buffer_size: Option<usize>,
    pub(crate) send_buffer_size: Option<usize>,
    pub(crate) afk_timeout: Option<Duration>,
    pub(crate) timeout: Duration,
}

impl SocketConfig {
    pub fn local_address(&self) -> Option<SocketAddr> {
        self.address
    }

    pub fn remote_address(&self) -> Option<SocketAddr> {
        self.remote_address
    }

    pub fn is_address_shared(&self) -> bool {
        self.is_address_shared
    }

    pub fn is_broadcast_enabled(&self) -> bool {
        self.is_broadcast_enabled
    }

    pub fn topic_groups(&self) -> &[IpAddr] {
        &self.topic_groups
    }

    pub fn network_interface(&self) -> Option<u32> {
        self.network_interface
    }

    pub fn max_age(&self) -> Option<u32> {
        self.max_age
    }

    pub fn is_loopback_enabled(&self) -> bool {
        self.is_loopback_enabled
    }

    pub fn receive_buffer_size(&self) -> Option<usize> {
        self.receive_buffer_size
    }

    pub fn send_buffer_size(&self) -> Option<usize> {
        self.send_buffer_size
    }

    pub fn afk_timeout(&self) -> Option<Duration> {
        self.afk_timeout
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }
}
