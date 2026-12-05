# libudp

This open source library is intended for implementing UDP sockets in Rust using the native I/O APIs
of each operating system. It provides event based functionality to implement protocols of any kind, allowing for
effective and scalable applications.

## Overview

The core concepts of libudp have been developed to make building scalable sockets easy:

1. Event System  
    Providing simple events for every socket, to respond to new messages, disconnects and timeouts without much hassle.
2. Socket Actions  
    Easy to use way of sending messages, letting you choose between callbacks and blocking.
3. Event Loops  
    Using the native I/O API of each system: IOCP on Windows, io_uring or epoll on Linux, and kqueue on macOS and FreeBSD.

## Installation

This library is available on crates.io. The latest version is always shown in the
[GitHub Release](https://github.com/edengates/libudp/releases/latest).

The minimum Rust version supported by libudp is Rust 1.86.

```toml
[dependencies]
libudp = "$version" # replace $version with the latest version
bytes = "1" # required for the BytesMut contents of the messages received and sent by the listeners
```

## Getting started

There are a number of [examples](https://github.com/edengates/libudp/tree/master/examples) to introduce you to
libudp. You can also take a look at the [Documentation](https://docs.rs/libudp).

Every socket implemented by libudp starts out using the
[DefaultSocketManagerBuilder](https://docs.rs/libudp/latest/libudp/struct.DefaultSocketManagerBuilder.html). The
builder provides a set of settings for the socket, the thread pool, the buffers and the timeouts it wants to use:

* `set_local_address` and `set_remote_address` - Choose the address the socket is bound to, and the address it is connected to
* `set_address_shared` and `set_broadcast_enabled` - Choose whether the port is shared with other sockets and whether
  messages may be sent to a broadcast address
* `set_receive_buffer_size` and `set_send_buffer_size` - Choose the sizes of the buffers of the operating system
* `set_buffer_size` - Choose the size, in bytes, of the buffer used to read a message
* `set_threshold` and `set_large_threshold` - Choose when a channel enters and leaves slow mode
* `set_chunk_limit` and `set_packet_limit` - Choose the maximum number of messages to read per read loop, and to take
  from the write buffer at once
* `set_socket_pool` - Choose the thread pool that serves the socket
* `set_power_suppressed_enabled` - Choose whether the system may suppress the power of the threads of the socket pool,
  which only affects Windows
* `set_afk_timeout`, `set_shutdown_timeout` and `set_timeout` - Choose how long a channel may stay idle, how long it
  may take to flush its messages, and how long the listeners may handle the remaining events after it is closed
* `add_event_listener` and `add_event_listener_provider` - Choose the listeners that receive the events of the socket

Here are some possible use-cases:

### Example: Message Logging

Simply logging messages to the console. Making use of `DefaultSocketManagerBuilder`, the intended entry point for every
socket, whether it is bound to an address or connected to one.

Starting your server and attaching an event listener:

```rust
// The channel uses its own clone of the listener, so it has to implement Clone
#[derive(Clone)]
struct MessageLoggerExample;

// This listener has no user defined events, so the default methods pass them all on
impl EventListener<Message, Message> for MessageLoggerExample {}

impl ListenerAdapter<Message, Message> for MessageLoggerExample {
    // Gets called for every message received from the socket
    async fn on_message_received(&mut self, _channel: &mut DatagramChannel<Message, Message>, message: Message) -> io::Result<()> {
        // The content is the raw bytes of the datagram, the address is the sender of the message
        println!("[message] {}: {}", message.socket_address(), String::from_utf8_lossy(message.data()));
        Ok(())
    }

    // Gets called for every message sent by the next listener, this one passes it on to the socket unchanged
    async fn write(&mut self, channel: &mut DatagramChannel<Message, Message>, message: Message) -> io::Result<()> {
        channel.write(message)
    }
}

fn main() -> io::Result<()> {
    // On this builder, you are adding all your event listeners and socket configuration
    let manager = DefaultSocketManagerBuilder::new()
        .set_local_address("127.0.0.1:8080".parse().unwrap())
        .add_event_listener(MessageLoggerExample)
        .build()?;

    // The socket manager returns the address the socket is bound to
    println!("Listening on address: {}", manager.local_address());

    // The channel is handled on the thread pool, so the main thread can wait here until Enter is pressed
    io::stdin().read_line(&mut String::new())?;

    // Already enqueued messages are still going to be sent before the channel is closed
    manager.shutdown();
    Ok(())
}
```
You can find a more thorough example with the
[MessageLoggerExample](https://github.com/edengates/libudp/blob/master/examples/message_logger.rs) struct.

### Example: Message Create

Simply sending a message to an address. Making use of the same `DefaultSocketManagerBuilder`, this time connecting the
socket to the address.

Starting your client and sending a message once the socket is ready:

```rust
// The channel uses its own clone of the listener, so it has to implement Clone
#[derive(Clone)]
struct MessageCreateExample {
    address: SocketAddr,
}

// This listener has no user defined events, so the default methods pass them all on
impl EventListener<Message, Message> for MessageCreateExample {}

impl ListenerAdapter<Message, Message> for MessageCreateExample {
    // Gets called once the socket is bound
    async fn on_ready(&mut self, channel: &mut DatagramChannel<Message, Message>) -> io::Result<()> {
        // send_message(...) creates a MessageCreateAction, nothing is sent until you queue it
        let message = Message::new(BytesMut::from(&b"ping"[..]), self.address);
        channel.send_message(message).queue(
            |_| println!("[sent] ping"),
            |error| eprintln!("The message could not be sent: {}", error),
        )
    }

    // Gets called for every reply of the address, this one prints it and closes the channel
    async fn on_message_received(&mut self, channel: &mut DatagramChannel<Message, Message>, message: Message) -> io::Result<()> {
        println!("[reply] {}", String::from_utf8_lossy(message.data()));
        channel.close();
        Ok(())
    }

    // Gets called for every message sent by the next listener, this one passes it on to the socket unchanged
    async fn write(&mut self, channel: &mut DatagramChannel<Message, Message>, message: Message) -> io::Result<()> {
        channel.write(message)
    }
}

fn main() -> io::Result<()> {
    let address: SocketAddr = "127.0.0.1:8080".parse().unwrap();

    // A connected socket only receives the messages of the address it is connected to
    let manager = DefaultSocketManagerBuilder::new()
        .set_remote_address(address)
        .add_event_listener(MessageCreateExample { address })
        .build()?;

    // The channel is handled on the thread pool, so the main thread can wait here until Enter is pressed
    io::stdin().read_line(&mut String::new())?;

    // Already enqueued messages are still going to be sent before the channel is closed
    manager.shutdown();
    Ok(())
}
```

You can find a more thorough example with the
[MessageCreateExample](https://github.com/edengates/libudp/blob/master/examples/message_create.rs) struct.

## SocketAction

In this library, the `SocketAction` trait is used as a message builder for all operations on a channel. This trait
represents a lazy message builder, as shown in this simple example:

```rust
channel.send_message(Message::new(BytesMut::from("Hello Friend!"), address)) // Create the message
    .queue(|_| (), |_| ())?; // Send the message
```

> [!IMPORTANT]
> The final call to `queue(...)` sends the message. You can also send the message synchronously with `complete()` or
> as a future with `submit()`.
>
> Only `queue(...)` reports what the next listener did with the message: its callbacks are called once that listener
> has handled it, and a message it fails to handle, for example because it can not be encoded, is reported to the
> failure callback without closing the channel. The callbacks may run later, so they have to be `'static`.

The `SocketAction` trait also supports a number of operators to avoid callback hell:

* `map`
  Convert the result of the `SocketAction` to a different value
* `flat_map`
  Chain another `SocketAction` on the result
* `on_error_map`
  Supply a fallback value when the `SocketAction` fails
* `on_error_flat_map`
  Supply a fallback `SocketAction` when the `SocketAction` fails

As well as combinators like:

* `and`
  Require another `SocketAction` to complete successfully

Example:

```rust
fn greet<'a>(
    channel: &'a mut DatagramChannel<Message, Message>,
    friend: SocketAddr,
    target: &'a mut DatagramChannel<Message, Message>,
    address: SocketAddr,
) -> impl SocketAction<String> + 'a {
    channel.send_message(Message::new(BytesMut::from("Hello Friend!"), friend)) // send the greeting
        .flat_map(move |_| target.send_message(Message::new(BytesMut::from("A friend was greeted!"), address))) // then tell the target
        .map(|_| String::from("The friend was greeted")) // then return the result
        .on_error_map(|error| error.to_string()) // or the reason why it failed
}
```

This could then be used in code:

```rust
greet(channel, friend, target, address).queue(|result| println!("{result}"), |_| ())?;
```

Every `DatagramChannel` is also a `Sink` of [futures-sink](https://docs.rs/futures-sink), so with the `SinkExt` trait
of the [futures](https://docs.rs/futures) crate you can send a message with `channel.send(message).await`.

## Using Events

Your listeners have to implement the `EventListener` trait, which handles any `GenericEvent` fired by the previous
listener in `on_generic_event`. For convenience, we also included the `ListenerAdapter` trait, which comes with a wide
set of predefined functions targeted at specific event-types.

Any type that implements `GenericEvent` can be fired with `on_generic_event(...)`:

```rust
struct CustomEvent;

impl GenericEvent for CustomEvent {}

channel.on_generic_event(Box::new(CustomEvent));
```

Examples

Using `EventListener`, which receives every `GenericEvent`:

```rust
impl EventListener<Message, Message> for MessageLoggerExample {
    async fn on_generic_event(&mut self, channel: &mut DatagramChannel<Message, Message>, event: Box<dyn GenericEvent>) -> io::Result<()> {
        if event.is::<CustomEvent>() {
            println!("[event] CustomEvent");
        }
        channel.on_generic_event(event);
        Ok(())
    }
}
```

Using `EventListener` with a specific event-type, every other event is passed on to the next listener:

```rust
impl EventListener<Message, Message, CustomEvent> for MessageLoggerExample {
    async fn on_generic_event(&mut self, _channel: &mut DatagramChannel<Message, Message>, _event: Box<CustomEvent>) -> io::Result<()> {
        println!("[event] CustomEvent");
        Ok(())
    }
}

impl ListenerAdapter<Message, Message, CustomEvent> for MessageLoggerExample {
    // ...
}
```

## Contributing to libudp

If you want to contribute to libudp, make sure to base your branch off of the master branch (or a feature-branch) and
create your PR into that same branch.

Please follow the [Contributing Guidelines](.github/CONTRIBUTING.md).
