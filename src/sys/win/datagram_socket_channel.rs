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
use crate::handle::event::Event;
use crate::handle::{BorrowedSocket, Completion, SocketHandler};
use crate::utils::concurrent::ScheduledExecutorService;
use crate::{Message, SocketManager};
use std::collections::VecDeque;
use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::os::windows::io::AsSocket;
use std::rc::Rc;
use windows_sys::Win32::Foundation::ERROR_OPERATION_ABORTED;

pub struct DatagramSocketChannel {
    socket: Rc<UdpSocket>,
    channel: Rc<DatagramChannelMixin>,
    has_remote: bool,
    pending: VecDeque<Message>,
    sending: usize,
    receiving: usize,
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
            sending: 0,
            receiving: 0,
            closing: false,
        }
    }

    fn is_ignored(result: i32) -> bool {
        result == ERROR_OPERATION_ABORTED as i32
    }

    /// Fires an [`ErrorEvent`](crate::events::ErrorEvent) for a datagram that could not be delivered, or returns the
    /// `error` if it is not about one.
    fn unreachable(
        &self,
        manager: &mut ScheduledExecutorService,
        error: io::Error,
        address: Option<SocketAddr>,
    ) -> io::Result<()> {
        let error = match error.kind() {
            io::ErrorKind::ConnectionReset => {
                io::Error::new(io::ErrorKind::ConnectionRefused, error)
            }
            io::ErrorKind::ConnectionRefused
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable => error,
            _ => return Err(error),
        };
        let address = address.or(self.channel.socket_manager().remote_address());
        self.channel.error(manager, error, address);
        Ok(())
    }

    fn next_packet(&mut self) {
        let limit = self.channel.socket_manager().packet_limit();
        let mut buffer = self.channel.buffer().borrow_mut();
        let mut packet = buffer.read(limit);
        self.pending.extend(packet.drain(..));
        buffer.reuse(packet);
    }
}

impl SocketHandler for DatagramSocketChannel {
    fn execute(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        self.channel.execute(manager);
        let limit = self.channel.socket_manager().chunk_limit();
        while self.sending < limit {
            if self.pending.is_empty() {
                self.next_packet();
            }
            let Some(packet) = self.pending.pop_front() else {
                break;
            };
            manager.send_to(&*self.socket, packet, self.has_remote)?;
            self.sending += 1;
        }
        let (is_open, is_deafened) = {
            let buffer = self.channel.buffer().borrow();
            (buffer.is_open(), buffer.is_deafened())
        };
        if !self.channel.is_connected() && is_open && !is_deafened {
            while self.receiving < limit {
                match manager
                    .receive_from(&*self.socket, self.channel.socket_manager().buffer_size())
                {
                    Ok(()) => self.receiving += 1,
                    Err(error) => self.unreachable(manager, error, None)?,
                }
            }
        }
        let is_sending = self.sending > 0 || !self.pending.is_empty();
        if !is_open && is_sending && !self.closing {
            self.closing = true;
            manager.close_after(self.channel.socket_manager().shutdown_timeout());
        }
        Ok(is_open || is_sending)
    }

    fn socket(&self) -> BorrowedSocket<'_> {
        self.socket.as_socket()
    }

    fn on_registered(&mut self, manager: &mut ScheduledExecutorService) -> io::Result<bool> {
        self.channel.ready(manager);
        self.execute(manager)
    }

    fn handle(
        &mut self,
        manager: &mut ScheduledExecutorService,
        completion: Completion,
    ) -> io::Result<bool> {
        let Ok(mut event) = Event::from_completion(completion) else {
            return Ok(false);
        };
        let result = event.result();
        match event.opcode() {
            Event::RECEIVE => {
                self.receiving -= 1;
                if result == 0 {
                    let message = event.take_message(self.channel.socket_manager().local_address());
                    manager.array.remainders.push_back(event.take_content());
                    manager.array.events.push(event);
                    if let Some(message) = message {
                        self.channel.read(manager, message);
                    }
                } else if !Self::is_ignored(result) {
                    let error = event.take_error();
                    manager.array.events.push(event);
                    if let Some((error, address)) = error {
                        if self.unreachable(manager, error, address).is_err() {
                            return Ok(false);
                        }
                    }
                }
            }
            Event::SEND => {
                self.sending -= 1;
                let is_sent = result == 0
                    || match event.take_error() {
                        Some((error, _)) if !Self::is_ignored(result) => {
                            self.unreachable(manager, error, None).is_ok()
                        }
                        _ => false,
                    };
                if is_sent {
                    self.channel.handle_response(event.size());
                }
                manager.array.events.push(event);
                if !is_sent && !Self::is_ignored(result) {
                    return Ok(false);
                }
            }
            _ => return Ok(false),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DefaultSocketManagerBuilder;
    use crate::entities::channel::middleman::DatagramChannel;
    use crate::handle::CompletionService;
    use crate::handle::socket;
    use crate::hooks::{EventListener, ListenerAdapter};
    use crate::requests::sockactions::SocketAction;
    use crate::utils::concurrent::{Dispatcher, ScheduledThreadPoolExecutor};
    use crate::utils::config::SocketConfig;
    use std::sync::Arc;
    use std::thread;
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
        let port = Arc::new(CompletionService::new().unwrap());
        let dispatcher = Dispatcher::new(&port).0;
        ScheduledExecutorService::new(port, dispatcher, 64)
    }

    fn socket_manager(builder: DefaultSocketManagerBuilder) -> SocketManager {
        builder
            .set_socket_pool(ScheduledThreadPoolExecutor::new(1, 64).unwrap())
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

    fn exchange(
        manager: &mut ScheduledExecutorService,
        client: UdpSocket,
        address: std::net::SocketAddr,
    ) {
        let client = thread::spawn(move || {
            client
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            for message in [&b"ping"[..], b"pong"] {
                client.send_to(message, address).unwrap();
                let mut data = [0; 16];
                let (length, sender) = client.recv_from(&mut data).unwrap();
                assert_eq!(&data[..length], message);
                assert_eq!(sender, address);
            }
        });
        while !client.is_finished() {
            manager.schedule(Duration::from_millis(10), |_| ());
            manager.run_worker().unwrap();
            manager.execute();
        }
        client.join().unwrap();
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

        exchange(
            &mut manager,
            UdpSocket::bind("127.0.0.1:0").unwrap(),
            address,
        );
        assert_eq!(manager.socket_count(), 1);

        manager.close();
        assert_eq!(manager.pending(), 0);
    }

    #[test]
    fn connected() {
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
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

        exchange(&mut manager, client, address);
        manager.close();
        assert_eq!(manager.pending(), 0);
    }
}
