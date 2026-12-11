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

use crate::entities::channel::concrete::ThreadChannel;
use crate::events::Sealed;
use crate::handle::{self, socket};
use crate::hooks::ListenerAdapter;
use crate::requests::BufferedSink;
use crate::socket_manager::sync;
use crate::utils::concurrent::ScheduledThreadPoolExecutor;
use crate::utils::config::{SocketConfig, ThreadingConfig};
use crate::utils::{
    Buffer, EventManager, EventManagerProvider, EventManagerProxy, EventQueue,
    InterfacedEventManager,
};
use crate::{Message, SocketManager};
use std::any::Any;
use std::cell::RefCell;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

type PipelineFactory<P> = Arc<
    dyn Fn(
            &SocketManager,
            &Rc<RefCell<Buffer>>,
            &ThreadChannel<Message, Message>,
            &Rc<EventQueue<Message>>,
        ) -> P
        + Send
        + Sync,
>;

/// Used to create new instances of [`SocketManager`].
pub struct DefaultSocketManagerBuilder<P = Rc<BufferedSink>> {
    pub(crate) socket_pool: Option<ScheduledThreadPoolExecutor>,
    pub(crate) factory: PipelineFactory<P>,
    listeners: usize,
    address: Option<SocketAddr>,
    remote_address: Option<SocketAddr>,
    is_address_shared: bool,
    is_broadcast_enabled: bool,
    topic_groups: Vec<IpAddr>,
    network_interface: Option<u32>,
    max_age: Option<u32>,
    is_loopback_enabled: bool,
    receive_buffer_size: Option<usize>,
    send_buffer_size: Option<usize>,
    buffer_size: usize,
    threshold: usize,
    large_threshold: usize,
    shutdown_timeout: Duration,
    chunk_limit: usize,
    packet_limit: usize,
    is_power_suppressed_enabled: bool,
    afk_timeout: Option<Duration>,
    timeout: Duration,
}

impl Default for DefaultSocketManagerBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl DefaultSocketManagerBuilder {
    /// Creates a [`DefaultSocketManagerBuilder`] with recommended default settings.
    ///
    /// Note that these defaults can potentially change in the future.
    pub fn new() -> Self {
        Self {
            socket_pool: None,
            factory: Arc::new(BufferedSink::new),
            listeners: 0,
            address: None,
            remote_address: None,
            is_address_shared: false,
            is_broadcast_enabled: false,
            topic_groups: Vec::new(),
            network_interface: None,
            max_age: None,
            is_loopback_enabled: true,
            receive_buffer_size: None,
            send_buffer_size: None,
            buffer_size: 4096,
            threshold: 32 * 1024,
            large_threshold: 64 * 1024,
            shutdown_timeout: Duration::from_secs(15),
            chunk_limit: 16,
            packet_limit: 1024,
            is_power_suppressed_enabled: false,
            afk_timeout: None,
            timeout: Duration::from_secs(30),
        }
    }
}

impl<P: EventManager> DefaultSocketManagerBuilder<P> {
    /// Sets the local address the socket is bound to.
    ///
    /// Default: `0.0.0.0:0`, or `[::]:0` if the [`remote_address`](Self::set_remote_address) is an IPv6 address
    pub fn set_local_address(mut self, address: SocketAddr) -> Self {
        self.address = Some(address);
        self
    }

    /// Sets the peer address the socket is connected to.
    ///
    /// A connected socket only receives the messages of this address.
    ///
    /// Default: `None` (not connected)
    pub fn set_remote_address(mut self, remote_address: SocketAddr) -> Self {
        self.remote_address = Some(remote_address);
        self
    }

    /// Sets value for the `SO_REUSEPORT` option on the socket.
    ///
    /// This allows multiple threads to bind to the same port. On Windows this uses `SO_REUSEADDR` instead of
    /// `SO_EXCLUSIVEADDRUSE`. On FreeBSD this uses `SO_REUSEPORT_LB` instead, so incoming messages are distributed evenly.
    ///
    /// Default: `false`
    pub fn set_address_shared(mut self, is_address_shared: bool) -> Self {
        self.is_address_shared = is_address_shared;
        self
    }

    /// Sets value for the `SO_BROADCAST` option on the socket.
    ///
    /// Default: `false`
    pub fn set_broadcast_enabled(mut self, is_broadcast_enabled: bool) -> Self {
        self.is_broadcast_enabled = is_broadcast_enabled;
        self
    }

    /// Adds the topic group the socket joins once it is bound, with the `IP_ADD_MEMBERSHIP` or `IPV6_ADD_MEMBERSHIP`
    /// option for the family of its `address`.
    ///
    /// A channel can join and leave topic groups later, see [`DatagramChannel::join_topic_group`].
    ///
    /// [`DatagramChannel::join_topic_group`]: crate::entities::channel::middleman::DatagramChannel::join_topic_group
    pub fn add_topic_group(mut self, address: IpAddr) -> Self {
        self.topic_groups.push(address.to_canonical());
        self
    }

    /// Sets the index of the network interface for the topic groups, with the `IP_MULTICAST_IF` or
    /// `IPV6_MULTICAST_IF` option.
    ///
    /// Default: `None` (chosen by the operating system)
    pub fn set_network_interface(mut self, index: u32) -> Self {
        self.network_interface = Some(index);
        self
    }

    /// Sets value for the `IP_MULTICAST_TTL` and `IPV6_MULTICAST_HOPS` options on the socket.
    ///
    /// This is the number of routers that a message sent to a topic group may pass.
    ///
    /// Default: `None` (`1`, chosen by the operating system)
    pub fn set_max_age(mut self, max_age: u32) -> Self {
        self.max_age = Some(max_age);
        self
    }

    /// Sets value for the `IP_MULTICAST_LOOP` and `IPV6_MULTICAST_LOOP` options on the socket.
    ///
    /// When enabled, the messages sent to a topic group are also received by the sockets of this host in that group.
    ///
    /// Default: `true`
    pub fn set_loopback_enabled(mut self, is_loopback_enabled: bool) -> Self {
        self.is_loopback_enabled = is_loopback_enabled;
        self
    }

    /// Sets value for the `SO_RCVBUF` option on the socket.
    ///
    /// Changes the size of the operating system's receive buffer associated with the socket.
    ///
    /// Default: `None` (the value of the operating system)
    pub fn set_receive_buffer_size(mut self, receive_buffer_size: usize) -> Self {
        self.receive_buffer_size = Some(receive_buffer_size);
        self
    }

    /// Sets value for the `SO_SNDBUF` option on the socket.
    ///
    /// Changes the size of the operating system's send buffer associated with the socket.
    ///
    /// Default: `None` (the value of the operating system)
    pub fn set_send_buffer_size(mut self, send_buffer_size: usize) -> Self {
        self.send_buffer_size = Some(send_buffer_size);
        self
    }

    /// Sets the size, in bytes, of the buffer used to read messages.
    ///
    /// Every read uses this size. A message that is larger is cut off.
    ///
    /// Default: `4096`
    pub fn set_buffer_size(mut self, buffer_size: usize) -> Self {
        self.buffer_size = buffer_size;
        self
    }

    /// Decides the total number of queued bytes at which a channel in slow mode should leave slow mode.
    ///
    /// Once the write buffer of the channel drops below this threshold, a [`ChannelUpdateSlowmodeEvent`] is fired
    /// again. See [`set_large_threshold`](Self::set_large_threshold).
    ///
    /// Default: `32768`
    ///
    /// [`ChannelUpdateSlowmodeEvent`]: crate::events::channel::update::ChannelUpdateSlowmodeEvent
    pub fn set_threshold(mut self, threshold: usize) -> Self {
        self.threshold = threshold;
        self
    }

    /// Decides the total number of queued bytes at which a channel should start to use slow mode.
    ///
    /// Once the write buffer of the channel exceeds this threshold, a [`ChannelUpdateSlowmodeEvent`] is fired.
    ///
    /// Default: `65536`
    ///
    /// [`ChannelUpdateSlowmodeEvent`]: crate::events::channel::update::ChannelUpdateSlowmodeEvent
    pub fn set_large_threshold(mut self, large_threshold: usize) -> Self {
        self.large_threshold = large_threshold;
        self
    }

    /// Sets the maximum time that [`SocketManager::shutdown`] and a closed channel wait for pending messages, before
    /// the socket is closed and the pool is shut down.
    ///
    /// Default: `15` seconds
    pub fn set_shutdown_timeout(mut self, shutdown_timeout: Duration) -> Self {
        self.shutdown_timeout = shutdown_timeout;
        self
    }

    /// Sets the maximum number of messages to read per read loop.
    ///
    /// Default: `16`
    pub fn set_chunk_limit(mut self, chunk_limit: usize) -> Self {
        self.chunk_limit = chunk_limit;
        self
    }

    /// Sets the maximum number of messages taken from the write buffer at once.
    ///
    /// Default: `1024`
    pub fn set_packet_limit(mut self, packet_limit: usize) -> Self {
        self.packet_limit = packet_limit;
        self
    }

    /// Whether the system may suppress the power of the threads of the [`socket_pool`](Self::set_socket_pool).
    ///
    /// If `false`, Windows is asked to run these threads at full speed, so they are not moved to the efficiency cores
    /// and slowed down under load. Other platforms ignore this setting.
    ///
    /// Default: `false`
    pub fn set_power_suppressed_enabled(mut self, enable: bool) -> Self {
        self.is_power_suppressed_enabled = enable;
        self
    }

    /// Sets the AFK timeout of the channel.
    ///
    /// A [`ChannelTimeoutEvent`] is fired after each period of this length without read or write.
    ///
    /// Default: `None` (disabled)
    ///
    /// [`ChannelTimeoutEvent`]: crate::events::channel::ChannelTimeoutEvent
    pub fn set_afk_timeout(mut self, afk_timeout: Duration) -> Self {
        self.afk_timeout = Some(afk_timeout);
        self
    }

    /// Sets the maximum time that the listeners of a closed channel may still handle the remaining events.
    ///
    /// The time starts with the [`ChannelDisconnectEvent`], after it the processing is cancelled.
    ///
    /// Default: `30` seconds
    ///
    /// [`ChannelDisconnectEvent`]: crate::events::channel::ChannelDisconnectEvent
    pub fn set_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets the [`ScheduledThreadPoolExecutor`] that should be used for the socket.
    ///
    /// Only change this pool if you know what you're doing.
    ///
    /// Default: Shared [`ScheduledThreadPoolExecutor`] with (`2 *` [`available_parallelism`]) shards.
    ///
    /// [`available_parallelism`]: std::thread::available_parallelism
    pub fn set_socket_pool(mut self, socket_pool: ScheduledThreadPoolExecutor) -> Self {
        self.socket_pool = Some(socket_pool);
        self
    }

    /// Adds the listener to the list of listeners that will be used to populate the [`SocketManager`] object.
    ///
    /// The channel uses its own clone of the listener. Listeners are called in the order they are added.
    pub fn add_event_listener<L, O, E>(
        self,
        listener: L,
    ) -> DefaultSocketManagerBuilder<InterfacedEventManager<P, L, O, E>>
    where
        L: ListenerAdapter<P::Output, O, E> + Clone + Sync + 'static,
        O: Any + Send,
        E: ?Sized + Sealed,
    {
        self.add_event_listener_provider::<_, L, O, E>(move || listener.clone())
    }

    /// Adds the provided listener provider to the list of listener providers that will be used to create listeners.
    ///
    /// On channel creation the provider must return a listener, which will be used, along all other listeners, to
    /// populate the listeners of that channel.
    pub fn add_event_listener_provider<F, L, O, E>(
        self,
        provider: F,
    ) -> DefaultSocketManagerBuilder<InterfacedEventManager<P, L, O, E>>
    where
        F: Fn() -> L + Send + Sync + 'static,
        L: ListenerAdapter<P::Output, O, E> + 'static,
        O: Any + Send,
        E: ?Sized + Sealed,
    {
        let factory = Arc::clone(&self.factory);
        self.set_factory(Arc::new(
            move |socket_manager, buffer, thread_channel, inbound| {
                let lower = factory(socket_manager, buffer, thread_channel, inbound);
                InterfacedEventManager::new(
                    lower,
                    provider(),
                    socket_manager,
                    buffer,
                    thread_channel,
                )
            },
        ))
    }

    fn set_factory<Q>(self, factory: PipelineFactory<Q>) -> DefaultSocketManagerBuilder<Q> {
        DefaultSocketManagerBuilder {
            socket_pool: self.socket_pool,
            factory,
            listeners: self.listeners + 1,
            address: self.address,
            remote_address: self.remote_address,
            is_address_shared: self.is_address_shared,
            is_broadcast_enabled: self.is_broadcast_enabled,
            topic_groups: self.topic_groups,
            network_interface: self.network_interface,
            max_age: self.max_age,
            is_loopback_enabled: self.is_loopback_enabled,
            receive_buffer_size: self.receive_buffer_size,
            send_buffer_size: self.send_buffer_size,
            buffer_size: self.buffer_size,
            threshold: self.threshold,
            large_threshold: self.large_threshold,
            shutdown_timeout: self.shutdown_timeout,
            chunk_limit: self.chunk_limit,
            packet_limit: self.packet_limit,
            is_power_suppressed_enabled: self.is_power_suppressed_enabled,
            afk_timeout: self.afk_timeout,
            timeout: self.timeout,
        }
    }

    /// Builds a new [`SocketManager`] instance, which binds its socket.
    ///
    /// # Errors
    ///
    /// Fails with [`InvalidInput`] if no listener was added, or if the default socket pool cannot be created or the
    /// socket cannot be bound.
    ///
    /// [`InvalidInput`]: io::ErrorKind::InvalidInput
    pub fn build(self) -> io::Result<SocketManager> {
        let (threading_config, socket_config, provider) = self.configure()?;
        let socket = socket::datagram(&socket_config)?;
        let address = socket.local_addr()?;
        let socket_manager = SocketManager::new(threading_config, socket_config, address, provider);
        let pool = socket_manager.socket_pool().provide();
        sync(handle::bind(pool, socket, socket_manager.clone()))?;
        Ok(socket_manager)
    }

    /// Creates the configurations of a new [`SocketManager`], without its socket.
    pub(crate) fn configure(
        self,
    ) -> io::Result<(ThreadingConfig, SocketConfig, EventManagerProvider)> {
        if self.listeners == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let factory = self.factory;
        let provider: EventManagerProvider =
            Arc::new(move |socket_manager, buffer, thread_channel, inbound| {
                Rc::new(RefCell::new(factory(
                    socket_manager,
                    buffer,
                    thread_channel,
                    inbound,
                ))) as Rc<dyn EventManagerProxy>
            });
        let socket_pool = match self.socket_pool {
            Some(socket_pool) => socket_pool,
            None => ScheduledThreadPoolExecutor::new(0, 64)?,
        };
        let threading_config = ThreadingConfig {
            socket_pool,
            buffer_size: self.buffer_size,
            threshold: self.threshold,
            large_threshold: self.large_threshold,
            shutdown_timeout: self.shutdown_timeout,
            chunk_limit: self.chunk_limit,
            packet_limit: self.packet_limit,
            is_power_suppressed_enabled: self.is_power_suppressed_enabled,
        };
        #[cfg(windows)]
        for shard in threading_config.socket_pool().shards() {
            let is_power_suppressed_enabled = threading_config.is_power_suppressed_enabled();
            shard.execute(move || handle::set_power_suppressed(is_power_suppressed_enabled))?;
        }
        let socket_config = SocketConfig {
            address: self.address,
            remote_address: self.remote_address,
            is_address_shared: self.is_address_shared,
            is_broadcast_enabled: self.is_broadcast_enabled,
            topic_groups: self.topic_groups,
            network_interface: self.network_interface,
            max_age: self.max_age,
            is_loopback_enabled: self.is_loopback_enabled,
            receive_buffer_size: self.receive_buffer_size,
            send_buffer_size: self.send_buffer_size,
            afk_timeout: self.afk_timeout,
            timeout: self.timeout,
        };
        Ok((threading_config, socket_config, provider))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::entities::channel::middleman::DatagramChannel;
    use crate::hooks::EventListener;
    use crate::requests::sockactions::SocketAction;
    use std::net::UdpSocket;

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

    fn pool() -> ScheduledThreadPoolExecutor {
        #[cfg(target_os = "linux")]
        return ScheduledThreadPoolExecutor::with_factory(
            1,
            64,
            crate::handle::CompletionService::epoll_factory(),
        )
        .unwrap();
        #[cfg(not(target_os = "linux"))]
        ScheduledThreadPoolExecutor::new(1, 64).unwrap()
    }

    #[test]
    fn build() {
        assert_eq!(
            DefaultSocketManagerBuilder::new()
                .build()
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::InvalidInput)
        );
    }

    #[test]
    fn bind() {
        let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
        let remote_address = peer.local_addr().unwrap();
        let manager = DefaultSocketManagerBuilder::new()
            .set_socket_pool(pool())
            .set_local_address("127.0.0.1:0".parse().unwrap())
            .set_remote_address(remote_address)
            .set_address_shared(true)
            .set_broadcast_enabled(true)
            .set_receive_buffer_size(65536)
            .set_send_buffer_size(32768)
            .set_buffer_size(8192)
            .set_afk_timeout(Duration::from_secs(5))
            .add_event_listener(EchoAdapter)
            .build()
            .unwrap();

        assert_ne!(manager.local_address().port(), 0);
        assert_eq!(manager.remote_address(), Some(remote_address));
        assert!(manager.is_address_shared());
        assert!(manager.is_broadcast_enabled());
        assert_eq!(manager.receive_buffer_size(), Some(65536));
        assert_eq!(manager.send_buffer_size(), Some(32768));
        assert_eq!(manager.buffer_size(), 8192);
        assert_eq!(manager.afk_timeout(), Some(Duration::from_secs(5)));
        let channel = &manager.channels::<Message, Message>()[0];
        assert_eq!(channel.local_address(), Some(manager.local_address()));
        assert_eq!(channel.remote_address(), Some(remote_address));
        manager.shutdown_now().unwrap();
    }

    #[test]
    fn echo() {
        exchange(pool());
    }

    #[test]
    fn native() {
        exchange(ScheduledThreadPoolExecutor::new(1, 64).unwrap());
    }

    fn exchange(pool: ScheduledThreadPoolExecutor) {
        let manager = DefaultSocketManagerBuilder::new()
            .set_socket_pool(pool)
            .set_local_address("127.0.0.1:0".parse().unwrap())
            .add_event_listener(EchoAdapter)
            .build()
            .unwrap();
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client.send_to(b"ping", manager.local_address()).unwrap();

        let mut data = [0; 16];
        let (length, sender) = client.recv_from(&mut data).unwrap();
        assert_eq!(&data[..length], b"ping");
        assert_eq!(sender, manager.local_address());
        let channel = &manager.channels::<Message, Message>()[0];
        assert_eq!(channel.local_address(), Some(manager.local_address()));
        assert_eq!(channel.remote_address(), None);
        manager.shutdown_now().unwrap();
    }
}
