//! End-to-end tests: a real broker on localhost and raw QUIC clients driven with
//! `pubsub-proto` (the client library comes in a later milestone).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use pubsub_proto::{
    ClientId, ClientSession, DatagramWriter, ErrorCode, Event, FrameReader, Message, Position,
    Reliability, Request, RequestId, Role, ServerMessage, TopicAlias, TopicName, TopicStreamReader,
    WorldPlacement, put_frame_header, put_stream_header, read_datagram,
};
use pubsub_server::{Config, Server};
use quinn::crypto::rustls::QuicClientConfig;
use tokio::io::AsyncReadExt;
use tokio::time::timeout;

const T: Duration = Duration::from_secs(5);
const TOKEN: &str = "secret";

struct Broker {
    addr: SocketAddr,
    client_config: quinn::ClientConfig,
}

/// Starts a broker (inside the test runtime).
fn broker(tweak: impl FnOnce(&mut Config)) -> Broker {
    // RUST_LOG=pubsub_server=debug shows broker logs for a failing test.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let mut config = Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        server_tokens: vec![TOKEN.into()],
        ..Config::default()
    };
    config.tls.dev = true;
    // CI runs these tests both ways.
    config.batch_send = std::env::var_os("YAPS_BATCH_SEND").is_some();
    config.relevancy.tick_hz = 100;
    tweak(&mut config);
    let server = Server::bind(config).unwrap();
    let addr = server.local_addr().unwrap();

    let mut roots = rustls::RootCertStore::empty();
    roots.add(server.certificate().clone()).unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    tls.alpn_protocols = vec![pubsub_proto::ALPN.to_vec()];
    let mut client_config =
        quinn::ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls).unwrap()));
    // Like pubsub-client: a lost CONNECTION_CLOSE is only re-sent in answer to a packet from us.
    let mut transport = quinn::TransportConfig::default();
    transport.keep_alive_interval(Some(Duration::from_millis(200)));
    client_config.transport_config(Arc::new(transport));

    tokio::spawn(async move { server.run().await });
    Broker {
        addr,
        client_config,
    }
}

struct Client {
    conn: quinn::Connection,
    send: quinn::SendStream,
    recv: quinn::RecvStream,
    frames: FrameReader,
    session: ClientSession,
    streams: HashMap<TopicAlias, quinn::SendStream>,
    id: ClientId,
}

impl Client {
    /// Connects and completes the handshake; returns the broker's verdict on failure.
    async fn connect(b: &Broker, role: Role, token: &str) -> Result<Self, ErrorCode> {
        let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        endpoint.set_default_client_config(b.client_config.clone());
        let conn = endpoint
            .connect(b.addr, "localhost")
            .unwrap()
            .await
            .unwrap();
        let (send, recv) = conn.open_bi().await.unwrap();
        let mut c = Self {
            conn,
            send,
            recv,
            frames: FrameReader::new(4096),
            session: ClientSession::new(role),
            streams: HashMap::new(),
            id: ClientId(0),
        };
        let hello = c.session.hello(Bytes::copy_from_slice(token.as_bytes()));
        c.write(&hello_bytes(&hello)).await;
        match c.try_event().await? {
            Event::Connected { client } => {
                c.id = client;
                Ok(c)
            }
            Event::Error { code, .. } => Err(code),
            e => panic!("unexpected {e:?}"),
        }
    }

    async fn write(&mut self, bytes: &[u8]) {
        self.send.write_all(bytes).await.unwrap();
    }

    async fn event(&mut self) -> Event {
        self.try_event().await.expect("connection closed")
    }

    /// Next control event, or the broker's close code if it closed the connection (a fatal
    /// error closes immediately, so the close can overtake the error frame).
    async fn try_event(&mut self) -> Result<Event, ErrorCode> {
        loop {
            if let Some(body) = self.frames.next_frame().unwrap() {
                let msg = ServerMessage::decode(body).unwrap();
                return Ok(self.session.handle(msg).unwrap());
            }
            self.frames.buffer_mut().reserve(4096);
            let read = timeout(T, self.recv.read_buf(self.frames.buffer_mut()))
                .await
                .expect("timed out waiting for a control event");
            match read {
                Ok(n) if n > 0 => {}
                _ => match self.conn.close_reason() {
                    Some(quinn::ConnectionError::ApplicationClosed(c)) => {
                        let code = u32::try_from(c.error_code.into_inner()).unwrap();
                        return Err(ErrorCode(code));
                    }
                    other => panic!("control stream ended: {other:?}"),
                },
            }
        }
    }

    /// Skips events until one matches.
    async fn until(&mut self, pred: impl Fn(&Event) -> bool) -> Event {
        loop {
            let e = self.event().await;
            if pred(&e) {
                return e;
            }
        }
    }

    async fn request(&mut self, request: Request) -> RequestId {
        let (id, msg) = self.session.request(request).unwrap();
        let mut buf = BytesMut::new();
        msg.encode(&mut buf);
        self.write(&buf).await;
        id
    }

    /// Sends a request and waits for its reply (`Ok`, `TopicCreated` or `Error`).
    async fn call(&mut self, request: Request) -> Event {
        let id = self.request(request).await;
        self.until(|e| match e {
            Event::Ok { request } | Event::TopicCreated { request, .. } => *request == id,
            Event::Error { request, .. } => *request == Some(id),
            _ => false,
        })
        .await
    }

    async fn create(
        &mut self,
        name: &str,
        reliability: Reliability,
        placement: impl Into<pubsub_proto::Placement>,
    ) -> TopicAlias {
        let req = Request::CreateTopic {
            name: TopicName::new(name).unwrap(),
            reliability,
            placement: placement.into(),
        };
        match self.call(req).await {
            Event::TopicCreated { topic, .. } => topic,
            e => panic!("create failed: {e:?}"),
        }
    }

    async fn discovered(&mut self, topic: TopicAlias) {
        self.until(|e| *e == Event::TopicDiscovered { topic }).await;
    }

    async fn publish_reliable(&mut self, topic: TopicAlias, payload: &[u8]) {
        if !self.streams.contains_key(&topic) {
            let mut s = self.conn.open_uni().await.unwrap();
            let mut h = Vec::new();
            put_stream_header(&mut h, topic);
            s.write_all(&h).await.unwrap();
            self.streams.insert(topic, s);
        }
        let mut frame = Vec::new();
        put_frame_header(&mut frame, None, payload.len());
        frame.extend_from_slice(payload);
        self.streams
            .get_mut(&topic)
            .unwrap()
            .write_all(&frame)
            .await
            .unwrap();
    }

    fn publish_datagram(&self, topic: TopicAlias, payload: &[u8]) {
        let mut w = DatagramWriter::new(1200);
        assert!(w.push(topic, None, payload).unwrap());
        self.conn.send_datagram(w.take().unwrap()).unwrap();
    }

    fn send_position(&mut self, client: ClientId, position: Position) {
        let update = self.session.client_position(client, position).unwrap();
        let mut w = DatagramWriter::new(1200);
        assert!(w.push_position(&update).unwrap());
        self.conn.send_datagram(w.take().unwrap()).unwrap();
    }

    async fn datagram(&self) -> Vec<Message> {
        let d = timeout(T, self.conn.read_datagram())
            .await
            .unwrap()
            .unwrap();
        read_datagram(d, self.session.receives_publisher())
            .collect::<Result<_, _>>()
            .unwrap()
    }

    /// Accepts the next topic stream and reads `n` messages from it.
    async fn stream_messages(&self, n: usize) -> Vec<Message> {
        let mut recv = timeout(T, self.conn.accept_uni()).await.unwrap().unwrap();
        let mut r = TopicStreamReader::new(1 << 20, self.session.receives_publisher());
        let mut out = Vec::new();
        while out.len() < n {
            while let Some(m) = r.next_message().unwrap() {
                out.push(m);
            }
            if out.len() >= n {
                break;
            }
            r.buffer_mut().reserve(4096);
            let read = timeout(T, recv.read_buf(r.buffer_mut()))
                .await
                .unwrap()
                .unwrap();
            assert!(read > 0, "stream ended early");
        }
        out
    }

    /// The broker's close code, or `None` if its close was lost and the keepalive then drew a
    /// stateless reset (the broker had already forgotten the connection; seen on Windows CI).
    async fn close_code(&self) -> Option<u64> {
        match timeout(T, self.conn.closed()).await.unwrap() {
            quinn::ConnectionError::ApplicationClosed(c) => Some(c.error_code.into_inner()),
            quinn::ConnectionError::Reset => None,
            e => panic!("unexpected close: {e}"),
        }
    }
}

fn hello_bytes(msg: &pubsub_proto::ClientMessage) -> BytesMut {
    let mut buf = BytesMut::new();
    msg.encode(&mut buf);
    buf
}

fn pos(x: f32) -> Position {
    Position {
        world: 1,
        x,
        y: 0.0,
        z: 0.0,
    }
}

#[tokio::test]
async fn auth_and_roles() {
    let b = broker(|_| {});
    assert_eq!(
        Client::connect(&b, Role::DedicatedServer, "wrong")
            .await
            .err(),
        Some(ErrorCode::AUTH_FAILED)
    );
    let mut player = Client::connect(&b, Role::Player, "").await.unwrap();
    assert_ne!(player.id, ClientId(0));

    // A player bypassing its local check gets NOT_PERMITTED, without being disconnected.
    let mut buf = BytesMut::new();
    pubsub_proto::ClientMessage::Request {
        id: RequestId(std::num::NonZeroU32::new(1).unwrap()),
        request: Request::DeleteTopic {
            topic: TopicAlias(1),
        },
    }
    .encode(&mut buf);
    player.write(&buf).await;
    assert!(matches!(
        player.event().await,
        Event::Error {
            code: ErrorCode::NOT_PERMITTED,
            ..
        }
    ));

    let mut server = Client::connect(&b, Role::DedicatedServer, TOKEN)
        .await
        .unwrap();
    // Player-targeted requests refuse dedicated servers and unknown clients.
    let topic = server.create("x", Reliability::Reliable, None).await;
    let me = server.id;
    assert!(matches!(
        server
            .call(Request::SubscribeClient { client: me, topic })
            .await,
        Event::Error {
            code: ErrorCode::NOT_PERMITTED,
            ..
        }
    ));
    assert!(matches!(
        server
            .call(Request::SubscribeClient {
                client: ClientId(9999),
                topic
            })
            .await,
        Event::Error {
            code: ErrorCode::UNKNOWN_CLIENT,
            ..
        }
    ));
}

#[tokio::test]
async fn create_is_idempotent_and_checks_attributes() {
    let b = broker(|_| {});
    let mut s = Client::connect(&b, Role::DedicatedServer, TOKEN)
        .await
        .unwrap();
    let a = s.create("t", Reliability::Reliable, None).await;
    assert_eq!(s.create("t", Reliability::Reliable, None).await, a);
    let req = Request::CreateTopic {
        name: TopicName::new("t").unwrap(),
        reliability: Reliability::Unreliable,
        placement: pubsub_proto::Placement::None,
    };
    assert!(matches!(
        s.call(req).await,
        Event::Error {
            code: ErrorCode::TOPIC_MISMATCH,
            ..
        }
    ));
    assert!(matches!(
        s.call(Request::DeleteTopic { topic: a }).await,
        Event::Ok { .. }
    ));
    assert!(matches!(
        s.call(Request::DeleteTopic { topic: a }).await,
        Event::Error {
            code: ErrorCode::UNKNOWN_TOPIC,
            ..
        }
    ));
}

#[tokio::test]
async fn reliable_fanout_with_publisher_ids() {
    let b = broker(|_| {});
    let mut server = Client::connect(&b, Role::DedicatedServer, TOKEN)
        .await
        .unwrap();
    let filter = pubsub_proto::TopicFilter::new("game/#").unwrap();
    assert!(matches!(
        server.call(Request::Subscribe { filter }).await,
        Event::Ok { .. }
    ));
    let mut player = Client::connect(&b, Role::Player, "").await.unwrap();

    // The live filter subscribes the server to a topic created after it.
    let topic = server
        .create("game/chat", Reliability::Reliable, None)
        .await;
    server.discovered(topic).await;

    let client = player.id;
    assert!(matches!(
        server
            .call(Request::SubscribeClient { client, topic })
            .await,
        Event::Ok { .. }
    ));
    player.discovered(topic).await;

    for m in [&b"one"[..], b"two", b"three"] {
        server.publish_reliable(topic, m).await;
    }
    let got = player.stream_messages(3).await;
    let payloads: Vec<_> = got.iter().map(|m| &m.payload[..]).collect();
    assert_eq!(payloads, [&b"one"[..], b"two", b"three"]);
    assert!(
        got.iter()
            .all(|m| m.topic == topic && m.publisher.is_none())
    );

    // The player publishes back; the server sees who sent it, and never its own messages.
    player.publish_reliable(topic, b"hi").await;
    let got = server.stream_messages(1).await;
    assert_eq!(&got[0].payload[..], b"hi");
    assert_eq!(got[0].publisher, Some(player.id));
}

#[tokio::test]
async fn unreliable_datagrams_and_retained_value() {
    let b = broker(|_| {});
    let mut server = Client::connect(&b, Role::DedicatedServer, TOKEN)
        .await
        .unwrap();
    let mut player = Client::connect(&b, Role::Player, "").await.unwrap();
    let topic = server.create("state", Reliability::Unreliable, None).await;

    server.publish_datagram(topic, b"v1");
    // Let the broker process it before the player subscribes.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let client = player.id;
    server
        .call(Request::SubscribeClient { client, topic })
        .await;
    player.discovered(topic).await;
    let got = player.datagram().await;
    assert_eq!(
        (got[0].topic, &got[0].payload[..]),
        (topic, &b"v1"[..]),
        "retained value"
    );

    server.publish_datagram(topic, b"v2");
    assert_eq!(&player.datagram().await[0].payload[..], b"v2");
}

/// PΔ: a late subscriber gets the retained value as a keyframe, then deltas against it.
#[tokio::test]
async fn xor_delta_on_unreliable_topics() {
    let b = broker(|c| c.xor_delta_keyframe = Some(30));
    let mut server = Client::connect(&b, Role::DedicatedServer, TOKEN)
        .await
        .unwrap();
    let mut player = Client::connect(&b, Role::Player, "").await.unwrap();
    let topic = server.create("state", Reliability::Unreliable, None).await;
    server.publish_datagram(topic, b"position 0001 yaw 90");
    server.publish_datagram(topic, b"position 0002 yaw 90");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let client = player.id;
    server
        .call(Request::SubscribeClient { client, topic })
        .await;
    player.discovered(topic).await;
    let mut dec = pubsub_proto::XorDecoder::default();
    let key = player.datagram().await.remove(0).payload;
    assert_eq!(&dec.decode(&key).unwrap()[..], b"position 0002 yaw 90");

    let next = b"position 0003 yaw 90";
    server.publish_datagram(topic, next);
    let delta = player.datagram().await.remove(0).payload;
    assert!(delta.len() < next.len(), "delta is {} bytes", delta.len());
    assert_eq!(&dec.decode(&delta).unwrap()[..], next);
}

#[tokio::test]
async fn relevancy_discovers_and_loses_world_topic() {
    let b = broker(|_| {});
    let mut server = Client::connect(&b, Role::DedicatedServer, TOKEN)
        .await
        .unwrap();
    let mut player = Client::connect(&b, Role::Player, "").await.unwrap();
    let placement = WorldPlacement {
        position: pos(0.0),
        radius: 10.0,
    };
    let topic = server
        .create("zone/a", Reliability::Unreliable, Some(placement))
        .await;

    server.send_position(player.id, pos(5.0));
    player.discovered(topic).await;
    server.send_position(player.id, pos(100.0));
    assert_eq!(player.event().await, Event::TopicLost { topic });

    // Cleared players lose relevancy topics too.
    server.send_position(player.id, pos(0.0));
    player.discovered(topic).await;
    let client = player.id;
    server.call(Request::ClearClientPosition { client }).await;
    assert_eq!(player.event().await, Event::TopicLost { topic });
}

// Multi-threaded: on one thread the flood starves the player's endpoint, its socket buffer
// overflows and the broker's single CONNECTION_CLOSE packet can be lost (idle timeout then).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_consumer_is_kicked() {
    let b = broker(|c| c.max_outbox_bytes = 64 * 1024);
    let mut server = Client::connect(&b, Role::DedicatedServer, TOKEN)
        .await
        .unwrap();
    let mut player = Client::connect(&b, Role::Player, "").await.unwrap();
    let topic = server.create("flood", Reliability::Reliable, None).await;
    let client = player.id;
    server
        .call(Request::SubscribeClient { client, topic })
        .await;
    player.discovered(topic).await;

    // The player never reads its topic streams: flow control fills, then the outbox overflows.
    let chunk = vec![0u8; 32 * 1024];
    let flood = async {
        for _ in 0..400 {
            server.publish_reliable(topic, &chunk).await;
        }
    };
    let code = tokio::select! {
        c = player.close_code() => c,
        () = flood => player.close_code().await,
    };
    // A reset still means the broker dropped the player; only the code is lost with the close.
    if let Some(code) = code {
        assert_eq!(code, u64::from(ErrorCode::SLOW_CONSUMER.0));
    }
}
