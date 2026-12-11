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

use crate::Message;
use crate::handle::event::Event;
use crate::handle::{Completion, CompletionService, Request};
use crate::utils::concurrent::{SHUTDOWN, ScheduledExecutorService};
use bytes::BytesMut;
use log::error;
use rustc_hash::FxHashMap;
use std::collections::VecDeque;
use std::io;
use std::mem;
use std::os::windows::io::AsRawSocket;
use windows_sys::Win32::Networking::WinSock::{
    SOCKET, SOCKET_ERROR, WSA_IO_PENDING, WSAGetLastError,
};
use windows_sys::Win32::System::IO::OVERLAPPED_ENTRY;

/// The buffers of a [`ScheduledExecutorService`] for the completed operations it receives, and for the operations
/// that are still pending.
pub struct EventArray {
    pub(crate) entries: Vec<OVERLAPPED_ENTRY>,
    pub(crate) requests: FxHashMap<usize, Box<dyn Request>>,
    #[allow(clippy::vec_box)]
    pub(crate) events: Vec<Box<Event>>,
    pub(crate) remainders: VecDeque<BytesMut>,
}

impl EventArray {
    pub(crate) fn new(_port: &CompletionService, capacity: usize) -> Self {
        Self {
            // SAFETY: An all-zero `OVERLAPPED_ENTRY` is valid, it only has integers and pointers.
            entries: vec![unsafe { mem::zeroed() }; capacity.max(1)],
            requests: FxHashMap::default(),
            events: Vec::new(),
            remainders: VecDeque::new(),
        }
    }
}

impl Drop for EventArray {
    fn drop(&mut self) {
        if !self.requests.is_empty() {
            mem::forget(mem::take(&mut self.requests));
        }
    }
}

impl ScheduledExecutorService {
    /// The number of operations that have been submitted and have not completed yet.
    pub fn pending(&self) -> usize {
        self.array.requests.len()
    }

    /// Waits for operations to complete, at most until the next scheduled task is due, and passes them to their
    /// handlers.
    pub fn run_worker(&mut self) -> io::Result<()> {
        let mut entries = mem::take(&mut self.array.entries);
        let data = self.port.poll(&mut entries, self.queue.timeout());
        if let Ok(count) = data {
            for entry in &entries[..count] {
                self.handle(entry);
            }
        }
        self.array.entries = entries;
        data.map(|_| ())
    }

    pub(crate) fn receive_from<S: AsRawSocket>(
        &mut self,
        socket: &S,
        capacity: usize,
    ) -> io::Result<()> {
        let remainders = &mut self.array.remainders;
        let content = if remainders
            .front_mut()
            .is_some_and(|remainder| remainder.try_reclaim(capacity))
        {
            remainders.pop_front().unwrap_or_default()
        } else {
            if remainders.len() > self.array.requests.len() {
                remainders.pop_front();
            }
            BytesMut::with_capacity(capacity)
        };
        let event = Event::receive(self.array.events.pop(), content);
        self.submit_request(event, |event| event.start(socket.as_raw_socket() as SOCKET))
    }

    pub(crate) fn send_to<S: AsRawSocket>(
        &mut self,
        socket: &S,
        packet: Message,
        has_remote: bool,
    ) -> io::Result<()> {
        let event = Event::send(self.array.events.pop(), packet, has_remote);
        self.submit_request(event, |event| event.start(socket.as_raw_socket() as SOCKET))
    }

    /// Submits an operation for the handler that is being handled.
    ///
    /// The `call` starts the operation with the [`overlapped`](Request::overlapped) of the request and returns the
    /// result of the Win32 function. The request is kept until the operation has completed, then it is passed to the
    /// handler in a [`Completion`].
    ///
    /// # Errors
    ///
    /// Returns the error of the operation if it failed to start.
    pub fn submit_request<R, F>(&mut self, request: Box<R>, call: F) -> io::Result<()>
    where
        R: Request,
        F: FnOnce(&mut R) -> i32,
    {
        let request = Box::into_raw(request);
        // SAFETY: The pointer comes from `Box::into_raw` just above, so it is valid and nothing else refers to it.
        let response = call(unsafe { &mut *request });
        if response == SOCKET_ERROR {
            // SAFETY: It takes no arguments, and the last error is the one of this thread.
            let code = unsafe { WSAGetLastError() };
            if code != WSA_IO_PENDING {
                // SAFETY: The pointer comes from `Box::into_raw` above, and it is not used again. The operation did not
                // start, so the system does not refer to the request.
                drop(unsafe { Box::from_raw(request) });
                return Err(io::Error::from_raw_os_error(code));
            }
        }
        // SAFETY: The pointer comes from `Box::into_raw` above and this is the only place that takes it back, as the
        // branch above returned. It is the same allocation, so the `overlapped` that the system refers to does not move.
        let mut request: Box<dyn Request> = unsafe { Box::from_raw(request) };
        self.array
            .requests
            .insert(request.overlapped() as usize, request);
        Ok(())
    }

    fn handle(&mut self, entry: &OVERLAPPED_ENTRY) {
        if entry.lpOverlapped.is_null() {
            self.is_shutdown |= entry.lpCompletionKey == SHUTDOWN;
            return;
        }
        let Some(request) = self.array.requests.remove(&(entry.lpOverlapped as usize)) else {
            return;
        };
        let completion = Completion::new(request, entry.dwNumberOfBytesTransferred as usize);
        self.handle_event(entry.lpCompletionKey, |handle, manager| {
            handle.handle(manager, completion).unwrap_or(false)
        });
    }

    /// Closes all handlers and waits for the operations that are still pending.
    ///
    /// If the port fails here, the packets that are still pending are lost.
    pub fn close(&mut self) {
        let mut entries = mem::take(&mut self.array.entries);
        self.close_sockets();
        while !self.array.requests.is_empty() {
            let count = match self.port.poll(&mut entries, u32::MAX) {
                Ok(count) => count,
                Err(error) => {
                    error!(error:% = error; "Encountered error in socket worker");
                    return;
                }
            };
            for entry in &entries[..count] {
                if !entry.lpOverlapped.is_null() {
                    self.array.requests.remove(&(entry.lpOverlapped as usize));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handle::SocketHandler;
    use crate::handle::socket;
    use crate::utils::concurrent::Dispatcher;
    use crate::utils::config::SocketConfig;
    use bytes::BytesMut;
    use std::net::UdpSocket;
    use std::os::windows::io::{AsSocket, BorrowedSocket};
    use std::sync::Arc;
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::time::Duration;

    type Start = Box<dyn FnOnce(&mut ScheduledExecutorService, &UdpSocket) -> io::Result<()>>;

    struct Collector {
        socket: UdpSocket,
        sender: Sender<Box<Event>>,
        start: Option<Start>,
    }

    impl SocketHandler for Collector {
        fn socket(&self) -> BorrowedSocket<'_> {
            self.socket.as_socket()
        }

        fn on_registered(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
            if let Some(start) = self.start.take() {
                start(manager, &self.socket)?;
            }
            Ok(true)
        }

        fn handle(
            &mut self,
            _manager: &mut ScheduledExecutorService,
            completion: Completion,
        ) -> io::Result<bool> {
            self.sender.send(Event::from_completion(completion)?).ok();
            Ok(true)
        }
    }

    fn manager() -> ScheduledExecutorService {
        let port = Arc::new(CompletionService::new().unwrap());
        let dispatcher = Dispatcher::new(&port).0;
        ScheduledExecutorService::new(port, dispatcher, 64)
    }

    fn config() -> SocketConfig {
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

    fn register(
        manager: &mut ScheduledExecutorService,
        socket: UdpSocket,
        start: Start,
    ) -> Receiver<Box<Event>> {
        let (sender, receiver) = mpsc::channel();
        manager
            .register(Box::new(Collector {
                socket,
                sender,
                start: Some(start),
            }))
            .unwrap();
        receiver
    }

    fn on_success(
        manager: &mut ScheduledExecutorService,
        receiver: &Receiver<Box<Event>>,
    ) -> Box<Event> {
        manager.run_worker().unwrap();
        receiver.recv_timeout(Duration::from_secs(5)).unwrap()
    }

    #[test]
    fn receive() {
        let mut manager = manager();
        let socket = socket::datagram(&config()).unwrap();
        let address = socket.local_addr().unwrap();
        let receiver = register(
            &mut manager,
            socket,
            Box::new(|manager, socket| manager.receive_from(socket, 16)),
        );
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();

        client.send_to(b"ping", address).unwrap();

        let mut event = on_success(&mut manager, &receiver);
        assert_eq!(event.opcode(), Event::RECEIVE);
        assert_eq!(event.result(), 0);
        let message = event.take_message(address).unwrap();
        assert_eq!(&message.data()[..], b"ping");
        assert_eq!(message.address(), client.local_addr().unwrap());
        assert_eq!(message.local_address(), Some(address));
    }

    #[test]
    fn truncate() {
        let mut manager = manager();
        let socket = socket::datagram(&config()).unwrap();
        let address = socket.local_addr().unwrap();
        let receiver = register(
            &mut manager,
            socket,
            Box::new(|manager, socket| manager.receive_from(socket, 4)),
        );
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();

        client.send_to(b"hello world", address).unwrap();

        let message = on_success(&mut manager, &receiver)
            .take_message(address)
            .unwrap();
        assert_eq!(&message.data()[..], b"hell");
    }

    #[test]
    fn send() {
        let mut manager = manager();
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let socket = socket::datagram(&config()).unwrap();
        let address = socket.local_addr().unwrap();
        let target = client.local_addr().unwrap();
        let receiver = register(
            &mut manager,
            socket,
            Box::new(move |manager, socket| {
                manager.send_to(
                    socket,
                    Message::new(BytesMut::from(&b"pong"[..]), target),
                    false,
                )
            }),
        );

        let event = on_success(&mut manager, &receiver);
        assert_eq!(event.opcode(), Event::SEND);
        assert_eq!(event.result(), 0);

        let mut data = [0; 16];
        let (length, sender) = client.recv_from(&mut data).unwrap();
        assert_eq!(&data[..length], b"pong");
        assert_eq!(sender, address);
    }

    #[test]
    fn connected() {
        let mut manager = manager();
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let target = client.local_addr().unwrap();
        let socket = socket::datagram(&SocketConfig {
            remote_address: Some(target),
            ..config()
        })
        .unwrap();
        let receiver = register(
            &mut manager,
            socket,
            Box::new(move |manager, socket| {
                manager.send_to(
                    socket,
                    Message::new(BytesMut::from(&b"pong"[..]), target),
                    true,
                )
            }),
        );

        assert_eq!(on_success(&mut manager, &receiver).result(), 0);

        let mut data = [0; 16];
        let (length, _) = client.recv_from(&mut data).unwrap();
        assert_eq!(&data[..length], b"pong");
    }

    #[test]
    fn close() {
        let mut manager = manager();
        let socket = socket::datagram(&config()).unwrap();
        let _receiver = register(
            &mut manager,
            socket,
            Box::new(|manager, socket| manager.receive_from(socket, 16)),
        );
        assert_eq!(manager.pending(), 1);

        manager.close();

        assert_eq!(manager.pending(), 0);
    }
}
