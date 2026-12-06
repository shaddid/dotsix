//! One connection's send side and its receive tasks.

use std::sync::Arc;

use bytes::Bytes;
use dotsix_protocol::ids::ConnectionId;
use quinn::{Connection, RecvStream, SendStream};
use tokio::sync::mpsc;

use crate::config::MAX_FRAME;
use crate::{Channel, Counters, Event, Sink};

pub(crate) const HEADER: usize = 5;
pub(crate) const TAG_LIFECYCLE: u8 = 0;
pub(crate) const TAG_CONTROL: u8 = 1;
pub(crate) const TAG_HELLO: u8 = 2;

/// Sends on one connection. Cheap to clone; usable from any thread.
#[derive(Clone)]
pub struct Link {
    conn: ConnectionId,
    connection: Connection,
    frames: mpsc::UnboundedSender<(u8, Vec<u8>)>,
    counters: Arc<Counters>,
}

impl core::fmt::Debug for Link {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Link")
            .field("conn", &self.conn)
            .field("remote", &self.connection.remote_address())
            .finish()
    }
}

impl Link {
    /// Starts the writer for `send` and returns the link.
    pub(crate) fn new(
        conn: ConnectionId,
        connection: Connection,
        send: SendStream,
        counters: Arc<Counters>,
    ) -> Self {
        let (frames, queue) = mpsc::unbounded_channel();
        tokio::spawn(write_frames(send, queue));
        Self {
            conn,
            connection,
            frames,
            counters,
        }
    }

    /// The connection this link sends on.
    pub fn conn(&self) -> ConnectionId {
        self.conn
    }

    /// The largest state message the path carries now.
    pub fn max_state_bytes(&self) -> Option<usize> {
        self.connection.max_datagram_size()
    }

    /// Queues `bytes` on `channel`. Returns false if the message was refused:
    /// a state message larger than the path allows, or a closed connection.
    pub fn send(&self, channel: Channel, bytes: Vec<u8>) -> bool {
        let len = bytes.len() as u64;
        let sent = match channel {
            Channel::State => match self.connection.send_datagram(Bytes::from(bytes)) {
                Ok(()) => {
                    Counters::add(&self.counters.datagrams_sent, 1);
                    true
                }
                Err(_) => {
                    Counters::add(&self.counters.datagram_failures, 1);
                    false
                }
            },
            Channel::Lifecycle => self.frames.send((TAG_LIFECYCLE, bytes)).is_ok(),
            Channel::Control => self.frames.send((TAG_CONTROL, bytes)).is_ok(),
        };
        if sent {
            if channel != Channel::State {
                Counters::add(&self.counters.frames_sent, 1);
            }
            Counters::add(&self.counters.bytes_sent, len);
        }
        sent
    }

    pub(crate) fn send_hello(&self) -> bool {
        self.frames
            .send((TAG_HELLO, self.conn.0.to_le_bytes().to_vec()))
            .is_ok()
    }

    /// Closes the connection at once; queued frames may be lost.
    pub fn close(&self) {
        self.connection.close(0u32.into(), b"done");
    }

    /// Whether the connection has closed.
    pub fn is_closed(&self) -> bool {
        self.connection.close_reason().is_some()
    }

    /// Receives datagrams and frames until the connection closes, then
    /// records its packet counts and reports the close.
    pub(crate) async fn receive(self, recv: RecvStream, sink: Sink) {
        let datagrams = {
            let link = self.clone();
            let sink = Arc::clone(&sink);
            tokio::spawn(async move {
                while let Ok(datagram) = link.connection.read_datagram().await {
                    Counters::add(&link.counters.datagrams_received, 1);
                    Counters::add(&link.counters.bytes_received, datagram.len() as u64);
                    sink(Event::Message {
                        conn: link.conn,
                        channel: Channel::State,
                        bytes: datagram.to_vec(),
                    });
                }
            })
        };
        read_frames(recv, &self, &sink).await;
        let _ = datagrams.await;
        let path = self.connection.stats().path;
        Counters::add(&self.counters.sent_packets, path.sent_packets);
        Counters::add(&self.counters.lost_packets, path.lost_packets);
        sink(Event::Closed(self.conn));
    }
}

async fn write_frames(mut send: SendStream, mut queue: mpsc::UnboundedReceiver<(u8, Vec<u8>)>) {
    let mut buffer = Vec::new();
    while let Some(first) = queue.recv().await {
        buffer.clear();
        let mut next = Some(first);
        // Coalesce whatever is queued into one write.
        while let Some((tag, bytes)) = next {
            buffer.push(tag);
            buffer.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            buffer.extend_from_slice(&bytes);
            next = if buffer.len() < 64 * 1024 {
                queue.try_recv().ok()
            } else {
                None
            };
        }
        if send.write_all(&buffer).await.is_err() {
            return;
        }
    }
    let _ = send.finish();
}

/// Reads one frame header and payload. `None` at the end of the stream or on
/// a malformed frame.
pub(crate) async fn read_frame(recv: &mut RecvStream) -> Option<(u8, Vec<u8>)> {
    let mut header = [0u8; HEADER];
    recv.read_exact(&mut header).await.ok()?;
    let len = u32::from_le_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if len > MAX_FRAME {
        return None;
    }
    let mut bytes = vec![0u8; len];
    recv.read_exact(&mut bytes).await.ok()?;
    Some((header[0], bytes))
}

/// Parses a hello frame's connection id.
pub(crate) fn hello(frame: &(u8, Vec<u8>)) -> Option<ConnectionId> {
    match frame {
        (TAG_HELLO, bytes) => Some(ConnectionId(u32::from_le_bytes(
            bytes.as_slice().try_into().ok()?,
        ))),
        _ => None,
    }
}

async fn read_frames(mut recv: RecvStream, link: &Link, sink: &Sink) {
    while let Some((tag, bytes)) = read_frame(&mut recv).await {
        let channel = match tag {
            TAG_LIFECYCLE => Channel::Lifecycle,
            TAG_CONTROL => Channel::Control,
            _ => break,
        };
        Counters::add(&link.counters.frames_received, 1);
        Counters::add(&link.counters.bytes_received, bytes.len() as u64);
        sink(Event::Message {
            conn: link.conn,
            channel,
            bytes,
        });
    }
    // A malformed or finished stream ends the session.
    link.connection.close(1u32.into(), b"stream ended");
}
