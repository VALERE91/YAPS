//! Player client over WebTransport, for browsers (WebAssembly) and native tests.
//!
//! The same protocol as the raw QUIC client (`pubsub-client`): one bidirectional control
//! stream, one unidirectional stream per reliable topic, datagrams for unreliable topics. Only
//! the transport differs: a WebTransport session over HTTP/3, which is what a browser offers
//! instead of raw UDP. The `web-transport` crate runs it on quinn natively and on the browser's
//! `WebTransport` API under WebAssembly, so this code is tested natively and shipped to the web
//! unchanged.
//!
//! Players only publish and receive; topics and subscriptions come from a dedicated server
//! (and the broker's relevancy). [`connect`] returns a [`Publisher`] and an [`Events`] stream,
//! which can be driven from different tasks.

use std::collections::{HashMap, VecDeque};

use bytes::{Buf, Bytes, BytesMut};
use futures::future::LocalBoxFuture;
use futures::stream::{FuturesUnordered, StreamExt};
use pubsub_proto::{
    ClientSession, DatagramWriter, Event as ProtoEvent, FrameReader, Reliability, Role,
    ServerMessage, TopicStreamReader, put_frame_header, put_stream_header, read_datagram,
};
use web_transport::{ClientBuilder, RecvStream, SendStream, Session};

pub use pubsub_proto::{ClientId, TopicAlias};

#[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
mod web;

/// Largest datagram this client sends. The browser API does not expose the path's limit to
/// this crate; 1100 bytes fit under QUIC's 1200-byte minimum with HTTP/3 and QUIC headers.
const MAX_DATAGRAM: usize = 1100;
/// Largest chunk read from a stream at once.
const READ_CHUNK: usize = 64 * 1024;
/// Largest control frame or reliable message accepted.
const MAX_FRAME: usize = 1 << 20;

/// Why connecting or a session failed.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The WebTransport session or a stream failed.
    #[error("transport: {0}")]
    Transport(String),
    /// The broker sent something this client cannot decode, or refused us.
    #[error("protocol: {0}")]
    Protocol(String),
}

fn transport(e: impl std::fmt::Display) -> Error {
    Error::Transport(e.to_string())
}

/// What the broker sent.
#[derive(Debug, Clone, PartialEq)]
pub enum Event {
    /// Now subscribed to a topic (by a dedicated server or relevancy).
    TopicDiscovered {
        /// Alias to publish and receive on.
        topic: TopicAlias,
        /// Its name.
        name: String,
        /// Stream (reliable) or datagram (unreliable) topic.
        reliable: bool,
    },
    /// No longer subscribed to a topic.
    TopicLost {
        /// Alias.
        topic: TopicAlias,
    },
    /// A message on a subscribed topic.
    Message {
        /// Alias.
        topic: TopicAlias,
        /// Payload.
        payload: Bytes,
    },
    /// The session ended; no more events.
    Disconnected {
        /// Why.
        reason: String,
    },
}

/// Connects to a broker's WebTransport endpoint as a player.
///
/// `cert_sha256`: pin a self-signed certificate by its SHA-256 (browsers accept this for
/// certificates valid at most 14 days); `None` verifies against the platform's roots.
///
/// # Errors
/// If the session cannot be established or the broker refuses the hello.
pub async fn connect(
    url: url::Url,
    cert_sha256: Option<Vec<u8>>,
    token: &[u8],
) -> Result<(ClientId, Publisher, Events), Error> {
    let builder = ClientBuilder::new();
    let client = match cert_sha256 {
        Some(hash) => builder.with_server_certificate_hashes(vec![hash]),
        None => builder.with_system_roots(),
    }
    .map_err(transport)?;
    let session = client.connect(url).await.map_err(transport)?;
    let (mut control, mut recv) = session.open_bi().await.map_err(transport)?;
    let mut proto = ClientSession::new(Role::Player);
    let mut buf = BytesMut::new();
    proto.hello(Bytes::copy_from_slice(token)).encode(&mut buf);
    write_all(&mut control, buf.freeze()).await?;

    let mut frames = FrameReader::new(MAX_FRAME);
    // Frames after the welcome stay in `frames` for `Events`.
    let id = loop {
        while proto.client().is_none()
            && let Some(body) = frames.next_frame().map_err(protocol)?
        {
            let msg = ServerMessage::decode(body).map_err(protocol)?;
            if let ProtoEvent::Error { reason, .. } = proto.handle(msg).map_err(protocol)? {
                return Err(Error::Protocol(reason));
            }
        }
        if let Some(id) = proto.client() {
            break id;
        }
        let chunk = recv
            .read(READ_CHUNK)
            .await
            .map_err(transport)?
            .ok_or_else(|| Error::Protocol("refused".into()))?;
        frames.buffer_mut().extend_from_slice(&chunk);
    };

    let events = Events {
        proto,
        frames,
        pending: VecDeque::new(),
        inputs: FuturesUnordered::new(),
        ended: false,
    };
    events.inputs.push(read_control(recv));
    events.inputs.push(read_datagram_next(session.clone()));
    events.inputs.push(accept_next(session.clone()));
    let publisher = Publisher {
        session,
        _control: control,
        streams: HashMap::new(),
    };
    Ok((id, publisher, events))
}

fn protocol(e: impl std::fmt::Display) -> Error {
    Error::Protocol(e.to_string())
}

async fn write_all(stream: &mut SendStream, mut data: Bytes) -> Result<(), Error> {
    while data.has_remaining() {
        stream.write_buf(&mut data).await.map_err(transport)?;
    }
    Ok(())
}

/// Sends a player's messages: datagrams for unreliable topics, one stream per reliable topic.
pub struct Publisher {
    session: Session,
    /// The control stream: dropping it would finish it, which the broker reads as leaving.
    _control: SendStream,
    streams: HashMap<TopicAlias, SendStream>,
}

impl Publisher {
    /// Publishes on an unreliable topic (one datagram; lost or late ones are not resent).
    ///
    /// # Errors
    /// If the payload does not fit a datagram or the session is gone.
    pub async fn publish_unreliable(&self, topic: TopicAlias, payload: &[u8]) -> Result<(), Error> {
        let mut w = DatagramWriter::new(MAX_DATAGRAM);
        if !w.push(topic, None, payload).map_err(protocol)? {
            return Err(Error::Protocol("payload too large for a datagram".into()));
        }
        let d = w.take().unwrap_or_default();
        self.session.send_datagram(d).await.map_err(transport)
    }

    /// Publishes on a reliable topic, in order with this player's earlier messages on it.
    ///
    /// # Errors
    /// If the stream or the session failed.
    pub async fn publish_reliable(
        &mut self,
        topic: TopicAlias,
        payload: &[u8],
    ) -> Result<(), Error> {
        let mut frame = BytesMut::new();
        if !self.streams.contains_key(&topic) {
            let s = self.session.open_uni().await.map_err(transport)?;
            self.streams.insert(topic, s);
            put_stream_header(&mut frame, topic);
        }
        put_frame_header(&mut frame, None, payload.len());
        frame.extend_from_slice(payload);
        let Some(stream) = self.streams.get_mut(&topic) else {
            return Ok(());
        };
        let written = write_all(stream, frame.freeze()).await;
        if written.is_err() {
            // The broker stopped this stream: the next message opens another.
            self.streams.remove(&topic);
        }
        written
    }
}

/// One thing the session produced.
enum Input {
    Control(RecvStream, Result<Option<Bytes>, Error>),
    Datagram(Session, Result<Bytes, Error>),
    Accepted(Session, Result<RecvStream, Error>),
    Topic(RecvStream, TopicStreamReader, Result<Option<Bytes>, Error>),
}

fn read_control(mut recv: RecvStream) -> LocalBoxFuture<'static, Input> {
    Box::pin(async move {
        let r = recv.read(READ_CHUNK).await.map_err(transport);
        Input::Control(recv, r)
    })
}

fn read_datagram_next(session: Session) -> LocalBoxFuture<'static, Input> {
    Box::pin(async move {
        let r = session.recv_datagram().await.map_err(transport);
        Input::Datagram(session, r)
    })
}

fn accept_next(session: Session) -> LocalBoxFuture<'static, Input> {
    Box::pin(async move {
        let r = session.accept_uni().await.map_err(transport);
        Input::Accepted(session, r)
    })
}

fn read_topic(mut recv: RecvStream, reader: TopicStreamReader) -> LocalBoxFuture<'static, Input> {
    Box::pin(async move {
        let r = recv.read(READ_CHUNK).await.map_err(transport);
        Input::Topic(recv, reader, r)
    })
}

/// The broker's events: control messages, datagrams and topic streams, merged in arrival order.
/// Single-threaded (no task is spawned), so it runs in a browser's event loop as is.
pub struct Events {
    proto: ClientSession,
    frames: FrameReader,
    pending: VecDeque<Event>,
    inputs: FuturesUnordered<LocalBoxFuture<'static, Input>>,
    ended: bool,
}

impl Events {
    /// The next event; after [`Event::Disconnected`], `None`.
    pub async fn next(&mut self) -> Option<Event> {
        loop {
            if let Some(e) = self.pending.pop_front() {
                return Some(e);
            }
            if self.ended {
                return None;
            }
            let Some(input) = self.inputs.next().await else {
                return Some(self.end("session closed"));
            };
            if let Err(e) = self.handle(input) {
                return Some(self.end(&e.to_string()));
            }
        }
    }

    fn end(&mut self, reason: &str) -> Event {
        self.ended = true;
        self.inputs.clear();
        Event::Disconnected {
            reason: reason.to_owned(),
        }
    }

    fn handle(&mut self, input: Input) -> Result<(), Error> {
        match input {
            Input::Control(recv, r) => {
                let chunk = r?.ok_or_else(|| Error::Transport("control stream ended".into()))?;
                self.frames.buffer_mut().extend_from_slice(&chunk);
                while let Some(body) = self.frames.next_frame().map_err(protocol)? {
                    let msg = ServerMessage::decode(body).map_err(protocol)?;
                    let event = self.proto.handle(msg).map_err(protocol)?;
                    self.control_event(&event);
                }
                self.inputs.push(read_control(recv));
            }
            Input::Datagram(session, r) => {
                for m in read_datagram(r?, false) {
                    let m = m.map_err(protocol)?;
                    self.message(m.topic, m.payload);
                }
                self.inputs.push(read_datagram_next(session));
            }
            Input::Accepted(session, r) => {
                let s = r?;
                self.inputs
                    .push(read_topic(s, TopicStreamReader::new(MAX_FRAME, false)));
                self.inputs.push(accept_next(session));
            }
            Input::Topic(recv, mut reader, r) => match r {
                // A finished or reset topic stream ends only that topic's stream.
                Ok(None) | Err(_) => {}
                Ok(Some(chunk)) => {
                    reader.buffer_mut().extend_from_slice(&chunk);
                    while let Some(m) = reader.next_message().map_err(protocol)? {
                        self.message(m.topic, m.payload);
                    }
                    self.inputs.push(read_topic(recv, reader));
                }
            },
        }
        Ok(())
    }

    fn control_event(&mut self, event: &ProtoEvent) {
        let e = match *event {
            ProtoEvent::TopicDiscovered { topic } => {
                let Some(info) = self.proto.topic(topic) else {
                    return;
                };
                Event::TopicDiscovered {
                    topic,
                    name: info.name.as_str().to_owned(),
                    reliable: info.reliability == Reliability::Reliable,
                }
            }
            ProtoEvent::TopicLost { topic } => Event::TopicLost { topic },
            _ => return,
        };
        self.pending.push_back(e);
    }

    fn message(&mut self, topic: TopicAlias, payload: Bytes) {
        if self.proto.topic(topic).is_some_and(|t| t.subscribed) {
            self.pending.push_back(Event::Message { topic, payload });
        }
    }
}
