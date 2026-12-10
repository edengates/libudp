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

use bytes::BytesMut;
use libudp::entities::channel::middleman::DatagramChannel;
use libudp::hooks::{EventListener, ListenerAdapter};
use libudp::requests::sockactions::SocketAction;
use libudp::{DefaultSocketManagerBuilder, Message};
use std::net::SocketAddr;
use std::{env, io};

// The channel uses its own clone of the listener, so it has to implement Clone
#[derive(Clone)]
struct MessageCreateExample {
    address: SocketAddr,
    content: String,
}

// This listener has no user defined events, so the default methods pass them all on
impl EventListener<Message, Message> for MessageCreateExample {}

impl ListenerAdapter<Message, Message> for MessageCreateExample {
    // This overrides the method called on_ready in the ListenerAdapter trait
    // It gets called once the socket is bound
    async fn on_ready(
        &mut self,
        channel: &mut DatagramChannel<Message, Message>,
    ) -> io::Result<()> {
        // send_message(...) creates a MessageCreateAction, nothing is sent until you queue it
        // queue(...) sends the message to the next listener, or to the socket if there is none, and calls one of the
        // callbacks with the result. They run after on_ready has returned, so they can not borrow self: clone what
        // they need
        let content = self.content.clone();
        let message = Message::new(BytesMut::from(content.as_bytes()), self.address);
        channel.send_message(message).queue(
            move |_| println!("[sent] {content}"),
            |error| eprintln!("The message could not be sent: {error}"),
        )
    }

    // Gets called for every reply of the address, this one prints it and closes the channel
    async fn on_message_received(
        &mut self,
        channel: &mut DatagramChannel<Message, Message>,
        message: Message,
    ) -> io::Result<()> {
        println!("[reply] {}", String::from_utf8_lossy(message.data()));
        channel.close();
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
    // The address to send to and the content of the message, both can be provided from the command line
    let address: SocketAddr = env::args()
        .nth(1)
        .unwrap_or_else(|| String::from("127.0.0.1:8080"))
        .parse()
        .map_err(|_| io::ErrorKind::InvalidInput)?;
    let content = env::args().nth(2).unwrap_or_else(|| String::from("ping"));

    // To start the socket manager, you have to use the DefaultSocketManagerBuilder.
    let manager = DefaultSocketManagerBuilder::new()
        // A connected socket only receives the messages of the address it is connected to
        .set_remote_address(address)
        // On this builder, you are adding all your event listeners
        .add_event_listener(MessageCreateExample { address, content })
        // Once you're done configuring your socket manager, call build to bind the socket and start it.
        .build()?;

    println!("Sending to address: {}", address);

    // The channel is handled on the thread pool, so the main thread can wait here until Enter is pressed
    io::stdin().read_line(&mut String::new())?;

    // Already enqueued messages are still going to be sent before the channel is closed
    manager.shutdown();
    Ok(())
}
