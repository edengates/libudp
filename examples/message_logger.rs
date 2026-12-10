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

use libudp::entities::channel::middleman::DatagramChannel;
use libudp::hooks::{EventListener, ListenerAdapter};
use libudp::{DefaultSocketManagerBuilder, Message};
use std::{env, io};

// The channel uses its own clone of the listener, so it has to implement Clone
#[derive(Clone)]
struct MessageLoggerExample;

// This listener has no user defined events, so the default methods pass them all on
impl EventListener<Message, Message> for MessageLoggerExample {}

impl ListenerAdapter<Message, Message> for MessageLoggerExample {
    // This overrides the method called on_message_received in the ListenerAdapter trait
    // Your IDE (such as RustRover) can automatically generate this override for you, by simply typing
    // "on_message" and auto-completing it!
    async fn on_message_received(
        &mut self,
        _channel: &mut DatagramChannel<Message, Message>,
        message: Message,
    ) -> io::Result<()> {
        // The content is the raw bytes of the datagram, this converts it to a readable string,
        // the address is the sender of the message
        println!(
            "[message] {}: {}",
            message.address(),
            String::from_utf8_lossy(message.data())
        );
        Ok(())
    }

    // Gets called once the slow mode of the channel changed, the new slow mode is returned by is_locked()
    async fn on_channel_update_slowmode(
        &mut self,
        channel: &mut DatagramChannel<Message, Message>,
    ) -> io::Result<()> {
        println!("The channel slow mode is {}", channel.is_locked());
        Ok(())
    }

    // This overrides the method called write in the ListenerAdapter trait
    // It handles every message sent by the next listener, this one passes it on to the socket unchanged
    async fn write(
        &mut self,
        channel: &mut DatagramChannel<Message, Message>,
        message: Message,
    ) -> io::Result<()> {
        channel.write(message)
    }
}

fn main() -> io::Result<()> {
    // The address to bind to, it can be provided from the command line
    let address = env::args()
        .nth(1)
        .unwrap_or_else(|| String::from("127.0.0.1:8080"));

    // To start the socket manager, you have to use the DefaultSocketManagerBuilder.
    let manager = DefaultSocketManagerBuilder::new()
        // On this builder, you are setting the address the socket is bound to
        .set_local_address(address.parse().map_err(|_| io::ErrorKind::InvalidInput)?)
        // and adding all your event listeners
        .add_event_listener(MessageLoggerExample)
        // You can do lots of configuration before starting, checkout all the setters on the
        // DefaultSocketManagerBuilder struct!
        // Once you're done configuring your socket manager, call build to bind the socket and start it.
        .build()?;

    // The socket manager returns the address the socket is bound to
    println!("Listening on address: {}", manager.local_address());

    // The channel is handled on the thread pool, so the main thread can wait here until Enter is pressed
    io::stdin().read_line(&mut String::new())?;

    // Already enqueued messages are still going to be sent before the channel is closed
    manager.shutdown();
    Ok(())
}
