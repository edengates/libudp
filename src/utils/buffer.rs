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
use std::{io, mem};

#[derive(Default)]
pub struct Buffer {
    queued: Vec<Message>,
    ready: Vec<Message>,
    closed: bool,
    size: usize,
    slowmode: bool,
    slowmode_changed: bool,
    deafened: bool,
}

impl Buffer {
    fn update(&mut self, threshold: usize, large_threshold: usize) {
        let slowmode = if self.slowmode {
            self.size >= threshold
        } else {
            self.size > large_threshold
        };
        self.slowmode_changed |= slowmode != self.slowmode;
        self.slowmode = slowmode;
    }

    pub fn write(
        &mut self,
        message: Message,
        threshold: usize,
        large_threshold: usize,
    ) -> io::Result<()> {
        if self.closed {
            return Err(io::ErrorKind::NotConnected.into());
        }
        self.size += message.data().len();
        self.update(threshold, large_threshold);
        self.queued.push(message);
        Ok(())
    }

    pub fn skip(&mut self, size: usize, threshold: usize, large_threshold: usize) {
        self.size -= size;
        self.update(threshold, large_threshold);
    }

    pub fn emit(&mut self) {
        if self.ready.is_empty() {
            mem::swap(&mut self.ready, &mut self.queued);
        } else {
            self.ready.append(&mut self.queued);
        }
    }

    pub fn read(&mut self, limit: usize) -> Vec<Message> {
        if self.ready.len() <= limit {
            mem::take(&mut self.ready)
        } else {
            let rest = self.ready.split_off(limit);
            mem::replace(&mut self.ready, rest)
        }
    }

    pub fn reuse(&mut self, mut packet: Vec<Message>) {
        if self.queued.capacity() == 0 {
            packet.clear();
            self.queued = packet;
        }
    }

    pub fn take_slowmode_change(&mut self) -> bool {
        mem::take(&mut self.slowmode_changed)
    }

    pub fn is_slowmode(&self) -> bool {
        self.slowmode
    }

    pub fn bytes_queued(&self) -> usize {
        self.size
    }

    pub fn close(&mut self) {
        self.closed = true;
    }

    pub fn is_open(&self) -> bool {
        !self.closed
    }

    pub fn set_deafened(&mut self, deafened: bool) {
        self.deafened = deafened;
    }

    pub fn is_deafened(&self) -> bool {
        self.deafened
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;

    fn message(length: usize) -> Message {
        Message::new(BytesMut::zeroed(length), "127.0.0.1:1".parse().unwrap())
    }

    #[test]
    fn slowmode() {
        let mut buffer = Buffer::default();
        buffer
            .write(message(40 * 1024), 32 * 1024, 64 * 1024)
            .unwrap();
        assert!(!buffer.is_slowmode());
        buffer
            .write(message(40 * 1024), 32 * 1024, 64 * 1024)
            .unwrap();
        assert!(buffer.is_slowmode());
        assert!(buffer.take_slowmode_change());
        assert_eq!(buffer.bytes_queued(), 80 * 1024);

        buffer.skip(40 * 1024, 32 * 1024, 64 * 1024);
        assert_eq!(buffer.bytes_queued(), 40 * 1024);
        assert!(buffer.is_slowmode());
        assert!(!buffer.take_slowmode_change());

        buffer.skip(10 * 1024, 32 * 1024, 64 * 1024);
        assert!(!buffer.is_slowmode());
        assert!(buffer.take_slowmode_change());
    }

    #[test]
    fn read() {
        let mut buffer = Buffer::default();
        buffer.write(message(1), 32 * 1024, 64 * 1024).unwrap();
        buffer.write(message(2), 32 * 1024, 64 * 1024).unwrap();
        buffer.write(message(3), 32 * 1024, 64 * 1024).unwrap();
        assert!(buffer.read(usize::MAX).is_empty());

        buffer.emit();
        assert_eq!(buffer.read(2).len(), 2);
        assert_eq!(buffer.read(2).len(), 1);

        buffer.close();
        assert!(buffer.write(message(1), 32 * 1024, 64 * 1024).is_err());
    }
}
