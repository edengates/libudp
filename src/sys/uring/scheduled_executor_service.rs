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

use crate::handle;
use crate::handle::Request;
use crate::handle::event::Event;
use crate::handle::uring::{CompletionService, Message, event};
use crate::utils::concurrent::{DISPATCH, SHUTDOWN, ScheduledExecutorService};
use bytes::BytesMut;
use io_uring::{cqueue, opcode, squeue, types};
use std::io;
use std::os::fd::AsRawFd;

fn user_data(key: usize, opcode: u8) -> u64 {
    ((key as u64) << 32) | ((opcode as u64) << 16)
}

fn ring(port: &handle::CompletionService) -> io::Result<&CompletionService> {
    match port {
        handle::CompletionService::IoUring(port) => Ok(port),
        handle::CompletionService::Epoll(_) => Err(io::ErrorKind::Unsupported.into()),
    }
}

pub(crate) fn run_worker(
    manager: &mut ScheduledExecutorService,
    port: &CompletionService,
) -> io::Result<()> {
    let mut is_shutdown = false;
    let data = port.poll(manager.queue.timeout(), |res, flags, user_data| {
        match user_data as usize {
            DISPATCH => {}
            SHUTDOWN => is_shutdown = true,
            _ => complete(manager, res, flags, user_data),
        }
    });
    manager.is_shutdown |= is_shutdown;
    data.map(|_| ())
}

pub(crate) fn close(manager: &mut ScheduledExecutorService, port: &CompletionService) {
    if manager.array.response_total > 0 {
        let sqe = opcode::AsyncCancel2::new(types::CancelBuilder::any().all())
            .build()
            .user_data(user_data(DISPATCH, opcode::AsyncCancel2::CODE));
        if port.enqueue_sqe(sqe).is_err() {
            return;
        }
    }
    while manager.array.response_total > 0 {
        let data = port.poll(u32::MAX, |_, _, user_data| {
            let key = (user_data >> 32) as usize;
            if key > SHUTDOWN {
                manager.array.response_total -= 1;
                manager.array.requests.remove(&user_data);
            }
        });
        if data.is_err() {
            return;
        }
    }
}

fn complete(manager: &mut ScheduledExecutorService, res: i32, flags: u32, user_data: u64) {
    let key = (user_data >> 32) as usize;
    let opcode = (user_data >> 16) as u8;
    if key <= SHUTDOWN {
        return;
    }
    let more = cqueue::more(flags);
    if !more {
        manager.array.response_total -= 1;
    }
    let request = manager.array.requests.remove(&user_data);
    let event = event::Event::new(opcode, res, None, more).with_request(request);
    manager.handle_event(key, |handle, manager| {
        matches!(handle.handle(manager, Ok(Event::IoUring(event))), Ok(true))
    });
}

impl ScheduledExecutorService {
    pub(crate) fn receive_from<S: AsRawFd>(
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
        let mut message = Message::receive(self.array.messages.pop(), content);
        let recv = opcode::RecvMsg::new(types::Fd(socket.as_raw_fd()), message.header());
        self.submit_request(recv.build(), opcode::RecvMsg::CODE, message)
    }

    pub(crate) fn send_to<S: AsRawFd>(
        &mut self,
        socket: &S,
        packet: crate::Message,
        has_remote: bool,
    ) -> io::Result<()> {
        let mut message = Message::send(self.array.messages.pop(), packet, has_remote);
        let send = opcode::SendMsg::new(types::Fd(socket.as_raw_fd()), message.header());
        self.submit_request(send.build(), opcode::SendMsg::CODE, message)
    }

    /// Queues the `entry` for the handler that is being handled.
    ///
    /// The `opcode` is the code of the operation of the `entry`. The request is kept until the operation has completed,
    /// then it is passed to the handler with the event, see [`Event::into_request`](crate::handle::event::Event).
    ///
    /// # Errors
    ///
    /// Returns [`Unsupported`](io::ErrorKind::Unsupported) if this executor uses epoll, or the error of the queue.
    pub fn submit_request(
        &mut self,
        entry: squeue::Entry,
        opcode: u8,
        request: Box<dyn Request>,
    ) -> io::Result<()> {
        let port = ring(&self.port)?;
        let user_data = user_data(self.socket_id, opcode) | self.array.next_slot() as u64;
        port.enqueue_sqe(entry.user_data(user_data))?;
        self.array.requests.insert(user_data, request);
        self.array.response_total += 1;
        Ok(())
    }

    /// Cancels all pending operations on `socket`.
    ///
    /// # Errors
    ///
    /// Returns [`Unsupported`](io::ErrorKind::Unsupported) if this executor uses epoll, or the error of the queue.
    pub fn cancel<S: AsRawFd>(&mut self, socket: &S) -> io::Result<()> {
        let port = ring(&self.port)?;
        let cancel = opcode::AsyncCancel2::new(
            types::CancelBuilder::fd(types::Fd(socket.as_raw_fd())).all(),
        );
        port.enqueue_sqe(
            cancel
                .build()
                .user_data(user_data(DISPATCH, opcode::AsyncCancel2::CODE)),
        )?;
        port.submit().map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handle::socket;
    use crate::handle::{Completion, SocketHandler};
    use crate::utils::concurrent::Dispatcher;
    use crate::utils::config::SocketConfig;
    use bytes::BytesMut;
    use std::net::UdpSocket;
    use std::os::fd::{AsFd, BorrowedFd};
    use std::sync::Arc;
    use std::sync::mpsc::{self, Receiver, Sender};
    use std::time::Duration;

    type Start = Box<dyn FnOnce(&mut ScheduledExecutorService, &UdpSocket) -> io::Result<()>>;
    type Outcome = (u8, i32, Option<Box<Message>>);

    struct Collector {
        socket: UdpSocket,
        sender: Sender<Outcome>,
        start: Option<Start>,
    }

    impl SocketHandler for Collector {
        fn socket(&self) -> BorrowedFd<'_> {
            self.socket.as_fd()
        }

        fn on_registered(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
            self.socket.set_nonblocking(false)?;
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
            let Ok(Event::IoUring(packet)) = completion else {
                return Ok(false);
            };
            self.sender
                .send((
                    packet.opcode(),
                    packet.result(),
                    packet.into_request::<Message>(),
                ))
                .ok();
            Ok(true)
        }
    }

    fn manager() -> ScheduledExecutorService {
        let port = Arc::new(CompletionService::new_factory()(64).unwrap());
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
    ) -> Receiver<Outcome> {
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

    fn on_success(manager: &mut ScheduledExecutorService, receiver: &Receiver<Outcome>) -> Outcome {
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

        let (opcode, result, message) = on_success(&mut manager, &receiver);
        assert_eq!(opcode, opcode::RecvMsg::CODE);
        assert_eq!(result, 4);
        let (content, sender, destination) = message.unwrap().complete(result as usize, address);
        assert_eq!(&content[..], b"ping");
        assert_eq!(sender, Some(client.local_addr().unwrap()));
        assert_eq!(destination, Some(address));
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

        let (_, result, message) = on_success(&mut manager, &receiver);
        let (content, _, _) = message.unwrap().complete(result as usize, address);
        assert_eq!(&content[..], b"hell");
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
                    crate::Message::new(BytesMut::from(&b"pong"[..]), target),
                    false,
                )
            }),
        );

        let (opcode, result, message) = on_success(&mut manager, &receiver);
        assert_eq!(opcode, opcode::SendMsg::CODE);
        assert_eq!(result, 4);
        assert_eq!(&message.unwrap().take_content()[..], b"pong");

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
                    crate::Message::new(BytesMut::from(&b"pong"[..]), target),
                    true,
                )
            }),
        );

        assert_eq!(on_success(&mut manager, &receiver).1, 4);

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
