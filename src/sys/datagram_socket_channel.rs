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

use crate::entities::channel::mixin::middleman::DatagramChannelMixin;
use crate::handle::socket;
use crate::handle::{self, Completion, READABLE, SocketHandler, WRITABLE};
use crate::utils::concurrent::ScheduledExecutorService;
use crate::{Message, SocketManager};
use std::collections::VecDeque;
use std::io;
use std::net::UdpSocket;
use std::os::fd::{AsFd, BorrowedFd};
use std::rc::Rc;

pub struct DatagramSocketChannel {
    socket: Rc<UdpSocket>,
    channel: Rc<DatagramChannelMixin>,
    has_remote: bool,
    pending: VecDeque<Message>,
    flags: u32,
    closing: bool,
}

impl DatagramSocketChannel {
    pub(crate) fn new(socket: UdpSocket, socket_manager: SocketManager) -> Self {
        let has_remote = socket_manager.remote_address().is_some();
        let socket = Rc::new(socket);
        let channel = Rc::new(DatagramChannelMixin::new(socket_manager));
        channel.buffer().borrow_mut().attach(
            Rc::downgrade(&socket),
            channel.socket_manager().topic_groups(),
        );
        Self {
            socket,
            channel,
            has_remote,
            pending: VecDeque::new(),
            flags: 0,
            closing: false,
        }
    }

    fn enable_flag(&mut self, manager: &mut ScheduledExecutorService, flag: u32) -> io::Result<()> {
        if self.flags & flag != 0 {
            return Ok(());
        }
        self.flags |= flag;
        self.submit(manager, flag)
    }

    fn disable_flag(
        &mut self,
        manager: &mut ScheduledExecutorService,
        flag: u32,
    ) -> io::Result<()> {
        if self.flags & flag == 0 {
            return Ok(());
        }
        self.flags &= !flag;
        self.submit(manager, flag)
    }

    fn submit(&self, manager: &mut ScheduledExecutorService, flag: u32) -> io::Result<()> {
        handle::submit(manager, &self.socket, self.flags, flag)
    }

    fn ready(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        self.channel.ready(manager);
        self.execute(manager)
    }

    fn next_packet(&mut self) {
        let limit = self.channel.socket_manager().packet_limit();
        let mut buffer = self.channel.buffer().borrow_mut();
        let mut packet = buffer.read(limit);
        self.pending.extend(packet.drain(..));
        buffer.reuse(packet);
    }

    fn send(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        if self.pending.is_empty() {
            self.next_packet();
            if self.pending.is_empty() {
                return Ok(false);
            }
        }
        while let Some(packet) = self.pending.front() {
            let data = if self.has_remote {
                self.socket.send(packet.data())
            } else {
                socket::send_to(
                    &self.socket,
                    packet.data(),
                    packet.address(),
                    packet.local_address(),
                )
            };
            match data {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                Err(error) => self.unreachable(manager, error)?,
            }
            let length = self
                .pending
                .pop_front()
                .map_or(0, |packet| packet.data().len());
            self.channel.handle_response(length);
        }
        Ok(true)
    }

    /// Fires an [`ErrorEvent`](crate::events::ErrorEvent) for each datagram that could not be delivered, or returns
    /// the `error` if it is not about one.
    fn unreachable(
        &self,
        manager: &mut ScheduledExecutorService,
        error: io::Error,
    ) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        if socket::receive_errors(&self.socket, |error, address| {
            self.channel.error(manager, error, address)
        }) {
            return Ok(());
        }
        if !socket::is_unreachable(&error) {
            return Err(error);
        }
        self.channel.error(
            manager,
            error,
            self.channel.socket_manager().remote_address(),
        );
        Ok(())
    }

    fn read(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        let buffer_size = self.channel.socket_manager().buffer_size();
        let local_address = self.channel.socket_manager().local_address();
        for _ in 0..self.channel.socket_manager().chunk_limit() {
            let data = {
                let buffer = manager.read_buffer();
                buffer.reserve(buffer_size);
                socket::receive_from(&self.socket, buffer, buffer_size, local_address)
                    .map(|(_, address, local_address)| (address, local_address, buffer.split()))
            };
            match data {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => {
                    if self.unreachable(manager, error).is_err() {
                        return Ok(false);
                    }
                }
                Ok((address, local_address, content)) => {
                    self.channel
                        .read(manager, Message::received(content, address, local_address));
                    if self.channel.is_connected() || {
                        let buffer = self.channel.buffer().borrow();
                        !buffer.is_open() || buffer.is_deafened()
                    } {
                        break;
                    }
                }
            }
        }
        self.execute(manager)
    }
}

impl SocketHandler for DatagramSocketChannel {
    fn execute(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        self.channel.execute(manager);
        while self.send(manager)? {
            self.channel.execute(manager);
        }
        if self.pending.is_empty() {
            self.disable_flag(manager, WRITABLE)?;
        } else {
            self.enable_flag(manager, WRITABLE)?;
        }
        let (is_open, is_deafened) = {
            let buffer = self.channel.buffer().borrow();
            (buffer.is_open(), buffer.is_deafened())
        };
        if !self.channel.is_connected() && is_open && !is_deafened {
            self.enable_flag(manager, READABLE)?;
        } else {
            self.disable_flag(manager, READABLE)?;
        }
        if !is_open && !self.pending.is_empty() && !self.closing {
            self.closing = true;
            manager.close_after(self.channel.socket_manager().shutdown_timeout());
        }
        Ok(is_open || !self.pending.is_empty())
    }

    fn socket(&self) -> BorrowedFd<'_> {
        self.socket.as_fd()
    }

    fn on_registered(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        self.ready(manager)
    }

    fn handle(
        &mut self,
        manager: &mut ScheduledExecutorService,
        completion: Completion,
    ) -> io::Result<bool> {
        let packet = completion?;
        #[cfg(target_os = "linux")]
        if packet.is_error() {
            socket::receive_errors(&self.socket, |error, address| {
                self.channel.error(manager, error, address)
            });
        }
        if packet.is_readable() {
            return self.read(manager);
        }
        self.execute(manager)
    }

    fn shutdown(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        self.channel.buffer().borrow_mut().close();
        self.execute(manager)
    }

    fn check_expired(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        self.channel.check_expired(manager);
        self.execute(manager)
    }

    fn close(&mut self, manager: &mut ScheduledExecutorService) {
        self.channel.close(manager);
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::DefaultSocketManagerBuilder;
    use crate::entities::channel::middleman::DatagramChannel;
    use crate::handle::CompletionService;
    use crate::hooks::{EventListener, ListenerAdapter};
    use crate::requests::sockactions::SocketAction;
    use crate::utils::concurrent::{Dispatcher, ScheduledThreadPoolExecutor};
    use crate::utils::config::SocketConfig;
    use std::sync::Arc;
    use std::time::Duration;

    #[derive(Clone)]
    struct EchoAdapter;

    impl EventListener<Message, Message> for EchoAdapter {}

    impl ListenerAdapter<Message, Message> for EchoAdapter {
        async fn on_message_received(
            &mut self,
            channel: &mut DatagramChannel<Message, Message>,
            message: Message,
        ) -> io::Result<()> {
            channel.send_message(message).complete()
        }

        async fn write(
            &mut self,
            channel: &mut DatagramChannel<Message, Message>,
            message: Message,
        ) -> io::Result<()> {
            channel.write(message)
        }
    }

    fn manager() -> ScheduledExecutorService {
        let port = Arc::new(CompletionService::epoll_factory()(64).unwrap());
        let dispatcher = Dispatcher::new(&port).0;
        ScheduledExecutorService::new(port, dispatcher, 64)
    }

    fn socket_manager(builder: DefaultSocketManagerBuilder) -> SocketManager {
        let pool =
            ScheduledThreadPoolExecutor::with_factory(1, 64, CompletionService::epoll_factory());
        builder
            .set_socket_pool(pool.unwrap())
            .set_local_address("127.0.0.1:0".parse().unwrap())
            .add_event_listener(EchoAdapter)
            .build()
            .unwrap()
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

    #[test]
    fn echo() {
        let socket = socket::datagram(&config()).unwrap();
        let address = socket.local_addr().unwrap();
        let mut manager = manager();
        let socket_manager = socket_manager(DefaultSocketManagerBuilder::new());
        manager
            .register(Box::new(DatagramSocketChannel::new(socket, socket_manager)))
            .unwrap();
        manager.schedule(Duration::from_secs(5), |_| ());

        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client.send_to(b"ping", address).unwrap();
        manager.run_worker().unwrap();
        manager.execute();

        let mut data = [0; 16];
        let (length, sender) = client.recv_from(&mut data).unwrap();
        assert_eq!(&data[..length], b"ping");
        assert_eq!(sender, address);
    }

    #[test]
    fn connected() {
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let remote_address = client.local_addr().unwrap();
        let socket = socket::datagram(&SocketConfig {
            remote_address: Some(remote_address),
            ..config()
        })
        .unwrap();
        let address = socket.local_addr().unwrap();
        let mut manager = manager();
        let socket_manager =
            socket_manager(DefaultSocketManagerBuilder::new().set_remote_address(remote_address));
        manager
            .register(Box::new(DatagramSocketChannel::new(socket, socket_manager)))
            .unwrap();
        manager.schedule(Duration::from_secs(5), |_| ());

        client.send_to(b"ping", address).unwrap();
        manager.run_worker().unwrap();
        manager.execute();

        let mut data = [0; 16];
        let (length, sender) = client.recv_from(&mut data).unwrap();
        assert_eq!(&data[..length], b"ping");
        assert_eq!(sender, address);
    }
}
