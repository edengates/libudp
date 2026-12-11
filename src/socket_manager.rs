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
use crate::entities::channel::concrete::ThreadChannel;
use crate::utils::cache::ChannelCacheView;
use crate::utils::concurrent::ScheduledThreadPoolExecutor;
use crate::utils::config::{SocketConfig, ThreadingConfig};
use crate::utils::{Buffer, EventManagerProvider, EventManagerProxy, EventQueue};
use std::cell::RefCell;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::rc::Rc;
use std::sync::mpsc::Receiver;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use typedmap::TypedDashMap;

/// The core of libudp. Acts as a manager for the channel of a UDP socket. All parts of the API can be accessed
/// starting from this struct.
///
/// To create new instances use the [`DefaultSocketManagerBuilder`](crate::DefaultSocketManagerBuilder).
#[derive(Clone)]
pub struct SocketManager {
    inner: Arc<SocketManagerImpl>,
}

struct SocketManagerImpl {
    threading_config: ThreadingConfig,
    socket_config: SocketConfig,
    address: SocketAddr,
    provider: EventManagerProvider,
    context_map: OnceLock<TypedDashMap>,
    channel_cache: ChannelCacheView,
}

impl SocketManager {
    pub(crate) fn new(
        threading_config: ThreadingConfig,
        socket_config: SocketConfig,
        address: SocketAddr,
        provider: EventManagerProvider,
    ) -> Self {
        Self {
            inner: Arc::new(SocketManagerImpl {
                threading_config,
                socket_config,
                address,
                provider,
                context_map: OnceLock::new(),
                channel_cache: ChannelCacheView::default(),
            }),
        }
    }

    /// This value is the local address the socket is bound to.
    ///
    /// If the socket was requested with port `0`, this has the port that the operating system assigned.
    pub fn local_address(&self) -> SocketAddr {
        self.inner.address
    }

    /// This value is the peer address the socket is connected to, or `None` if not connected.
    pub fn remote_address(&self) -> Option<SocketAddr> {
        self.inner.socket_config.remote_address()
    }

    /// Used to determine whether or not `SO_REUSEPORT` is set on the socket.
    pub fn is_address_shared(&self) -> bool {
        self.inner.socket_config.is_address_shared()
    }

    /// Used to determine whether or not `SO_BROADCAST` is set on the socket.
    pub fn is_broadcast_enabled(&self) -> bool {
        self.inner.socket_config.is_broadcast_enabled()
    }

    /// The topic groups that the socket joined once it was bound.
    ///
    /// The topic groups that a channel joins or leaves later are not included, see
    /// [`DatagramChannel::joined_topic_groups`].
    ///
    /// [`DatagramChannel::joined_topic_groups`]: crate::entities::channel::middleman::DatagramChannel::joined_topic_groups
    pub fn topic_groups(&self) -> &[IpAddr] {
        self.inner.socket_config.topic_groups()
    }

    /// Gets the index of the network interface used for the topic groups, or `None` for the interface of the operating
    /// system.
    pub fn network_interface(&self) -> Option<u32> {
        self.inner.socket_config.network_interface()
    }

    /// Gets the value of the `IP_MULTICAST_TTL` and `IPV6_MULTICAST_HOPS` options used for the socket, or `None` for
    /// the value of the operating system.
    pub fn max_age(&self) -> Option<u32> {
        self.inner.socket_config.max_age()
    }

    /// Used to determine whether or not `IP_MULTICAST_LOOP` and `IPV6_MULTICAST_LOOP` are set on the socket.
    pub fn is_loopback_enabled(&self) -> bool {
        self.inner.socket_config.is_loopback_enabled()
    }

    /// Gets the value of the `SO_RCVBUF` option used for the socket, or `None` for the value of the operating system.
    pub fn receive_buffer_size(&self) -> Option<usize> {
        self.inner.socket_config.receive_buffer_size()
    }

    /// Gets the value of the `SO_SNDBUF` option used for the socket, or `None` for the value of the operating system.
    pub fn send_buffer_size(&self) -> Option<usize> {
        self.inner.socket_config.send_buffer_size()
    }

    /// This value is the AFK timeout of the channel, or `None` if disabled.
    pub fn afk_timeout(&self) -> Option<Duration> {
        self.inner.socket_config.afk_timeout()
    }

    /// This value is the maximum time that the listeners of a closed channel may still handle the remaining events.
    pub fn timeout(&self) -> Duration {
        self.inner.socket_config.timeout()
    }

    /// [`ScheduledThreadPoolExecutor`] used for the socket.
    pub fn socket_pool(&self) -> &ScheduledThreadPoolExecutor {
        self.inner.threading_config.socket_pool()
    }

    /// This value is the size, in bytes, of the buffer used to read messages.
    pub fn buffer_size(&self) -> usize {
        self.inner.threading_config.buffer_size()
    }

    /// This value is the total number of queued bytes at which a channel in slow mode leaves slow mode.
    pub fn threshold(&self) -> usize {
        self.inner.threading_config.threshold()
    }

    /// This value is the total number of queued bytes at which a channel starts to use slow mode.
    pub fn large_threshold(&self) -> usize {
        self.inner.threading_config.large_threshold()
    }

    /// This value is the maximum time that [`shutdown`](Self::shutdown) and a closed channel wait for pending
    /// messages.
    pub fn shutdown_timeout(&self) -> Duration {
        self.inner.threading_config.shutdown_timeout()
    }

    /// This value is the maximum number of messages to read per read loop.
    pub fn chunk_limit(&self) -> usize {
        self.inner.threading_config.chunk_limit()
    }

    /// This value is the maximum number of messages taken from the write buffer at once.
    pub fn packet_limit(&self) -> usize {
        self.inner.threading_config.packet_limit()
    }

    /// Used to determine whether or not the system may suppress the power of the pool threads.
    pub fn is_power_suppressed_enabled(&self) -> bool {
        self.inner.threading_config.is_power_suppressed_enabled()
    }

    /// The data mappings to use in this [`SocketManager`], shared by all its channels.
    pub fn context_map(&self) -> &TypedDashMap {
        self.inner.context_map.get_or_init(TypedDashMap::new)
    }

    /// [`ChannelCacheView`] of all cached channels of this [`SocketManager`].
    pub fn channel_cache(&self) -> &ChannelCacheView {
        &self.inner.channel_cache
    }

    /// Gets all channels of this [`SocketManager`].
    ///
    /// This copies the backing store into a list. This means every call creates a new list with O(n) complexity. It is
    /// recommended to store this into a local variable or use [`channel_cache`](Self::channel_cache) and use its more
    /// efficient versions of handling these values.
    pub fn channels<N: 'static, P: 'static>(&self) -> Vec<ThreadChannel<N, P>> {
        self.inner.channel_cache.to_vec()
    }

    /// Gets a channel that has the same id as the one provided.
    ///
    /// If there is no channel with an id that matches the provided one, then this returns `None`.
    pub fn channel_by_id<N: 'static, P: 'static>(&self, id: u64) -> Option<ThreadChannel<N, P>> {
        self.inner.channel_cache.element_by_id(id)
    }

    pub(crate) fn proxy(
        &self,
        buffer: &Rc<RefCell<Buffer>>,
        thread_channel: &ThreadChannel<Message, Message>,
        inbound: &Rc<EventQueue<Message>>,
    ) -> Rc<dyn EventManagerProxy> {
        (self.inner.provider)(self, buffer, thread_channel, inbound)
    }

    /// Shuts down this [`SocketManager`], closing its channel.
    ///
    /// After this command is issued the [`SocketManager`] can not be used anymore. Already enqueued messages are still
    /// going to be sent, for at most the [`shutdown_timeout`](Self::shutdown_timeout). If you want this instance to
    /// shut down without sending, use [`shutdown_now`](Self::shutdown_now).
    pub fn shutdown(&self) {
        self.inner.threading_config.shutdown()
    }

    /// Shuts down this [`SocketManager`] instantly, closing its channel.
    ///
    /// This will also cancel all queued messages. If you want this instance to shut down without cancelling enqueued
    /// messages, use [`shutdown`](Self::shutdown).
    ///
    /// # Errors
    ///
    /// Returns an error if one of the shards could not be shut down.
    pub fn shutdown_now(&self) -> io::Result<()> {
        self.inner.threading_config.shutdown_now()
    }

    /// Blocks the current thread until the shutdown has completed.
    ///
    /// This will not implicitly call [`shutdown`](Self::shutdown), you are responsible to ensure that the shutdown
    /// process has started. Returns `false` if the `timeout` elapsed first.
    pub fn await_shutdown(&self, timeout: Duration) -> bool {
        self.inner.threading_config.await_shutdown(timeout)
    }
}

pub(crate) fn sync(data: Receiver<io::Result<()>>) -> io::Result<()> {
    data.recv()
        .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?
}
