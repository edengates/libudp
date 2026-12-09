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

use crate::events::{Event, GenericEvent};
use std::io;
use std::net::SocketAddr;

/// Indicates that the socket of a [`DatagramChannel`] reported an error, for example that a message could not be
/// delivered because the port of the remote side is unreachable.
///
/// The channel stays open.
///
/// [`DatagramChannel`]: crate::entities::channel::middleman::DatagramChannel
#[derive(Debug)]
pub struct ErrorEvent {
    error: io::Error,
    address: Option<SocketAddr>,
}

impl ErrorEvent {
    pub(crate) const IDENTIFIER: usize = 1 << 5;

    pub(crate) fn new(error: io::Error, address: Option<SocketAddr>) -> Self {
        Self { error, address }
    }

    /// The error that was reported, for example [`ConnectionRefused`] or [`HostUnreachable`].
    ///
    /// [`ConnectionRefused`]: io::ErrorKind::ConnectionRefused
    /// [`HostUnreachable`]: io::ErrorKind::HostUnreachable
    pub fn error(&self) -> &io::Error {
        &self.error
    }

    /// The address of the remote side that the failed message was sent to, or `None` if the operating system does not
    /// tell it.
    pub fn address(&self) -> Option<SocketAddr> {
        self.address
    }
}

impl GenericEvent for ErrorEvent {}

impl Event for ErrorEvent {
    fn identifier(&self) -> usize {
        Self::IDENTIFIER
    }
}
