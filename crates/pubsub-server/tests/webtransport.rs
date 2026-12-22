//! Cross-play: a browser-style player over WebTransport (HTTP/3) and a native dedicated server
//! over raw QUIC, on one broker, exchanging reliable and unreliable messages both ways.
//! The WebTransport client is web-transport-quinn's, the same protocol a browser speaks; it
//! pins the dev certificate by hash, as a browser's `serverCertificateHashes` does.

use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use pubsub_net::{RecvStream as _, SendStream as _, Session};
use pubsub_proto::{
    ClientId, ClientSession, DatagramWriter, Event, FrameReader, Message, Reliability, Request,
    Role, ServerMessage, TopicAlias, TopicName, TopicStreamReader, put_frame_header,
    put_stream_header, read_datagram,
};
use pubsub_server::{Config, Server, WebTransportConfig};
use quinn::crypto::rustls::QuicClientConfig;
use tokio::time::timeout;

const T: Duration = Duration::from_secs(5);
const TOKEN: &str = "secret";

/// A client over any session: the control stream, the protocol state, its topic streams.
struct Client<S: Session> {
    conn: S,
    send: S::Send,
    recv: S::Recv,
    frames: FrameReader,
    session: ClientSession,
    streams: std::collections::HashMap<TopicAlias, S::Send>,
    id: ClientId,
}

impl<S: Session> Client<S> {
    async fn hello(conn: S, send: S::Send, recv: S::Recv, role: Role, token: &str) -> Self {
        let mut c = Self {
            conn,
            send,
            recv,
            frames: FrameReader::new(4096),
            session: ClientSession::new(role),
            streams: std::collections::HashMap::new(),
            id: ClientId(0),
        };
        let hello = c.session.hello(Bytes::copy_from_slice(token.as_bytes()));
        c.write_msg(&hello).await;
        match c.event().await {
            Event::Connected { client } => c.id = client,
            e => panic!("unexpected {e:?}"),
        }
        c
    }

    async fn write_msg(&mut self, msg: &pubsub_proto::ClientMessage) {
        let mut buf = BytesMut::new();
        msg.encode(&mut buf);
        self.send.write_all(&buf).await.unwrap();
    }

    async fn event(&mut self) -> Event {
        loop {
            if let Some(body) = self.frames.next_frame().unwrap() {
                return self
                    .session
                    .handle(ServerMessage::decode(body).unwrap())
                    .unwrap();
            }
            let chunk = timeout(T, self.recv.read_chunk())
                .await
                .expect("timed out waiting for a control event")
                .unwrap()
                .expect("control stream ended");
            self.frames.buffer_mut().extend_from_slice(&chunk);
        }
    }

    async fn until(&mut self, pred: impl Fn(&Event) -> bool) -> Event {
        loop {
            let e = self.event().await;
            if pred(&e) {
                return e;
            }
        }
    }

    async fn call(&mut self, request: Request) -> Event {
        let (id, msg) = self.session.request(request).unwrap();
        self.write_msg(&msg).await;
        self.until(|e| match e {
            Event::Ok { request } | Event::TopicCreated { request, .. } => *request == id,
            Event::Error { request, .. } => *request == Some(id),
            _ => false,
        })
        .await
    }

    async fn create(&mut self, name: &str, reliability: Reliability) -> TopicAlias {
        let req = Request::CreateTopic {
            name: TopicName::new(name).unwrap(),
            reliability,
            placement: None.into(),
        };
        match self.call(req).await {
            Event::TopicCreated { topic, .. } => topic,
            e => panic!("create failed: {e:?}"),
        }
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
        let s = self.streams.get_mut(&topic).unwrap();
        s.write_all(&frame).await.unwrap();
    }

    fn publish_datagram(&self, topic: TopicAlias, payload: &[u8]) {
        let mut w = DatagramWriter::new(self.conn.max_datagram_size().unwrap());
        assert!(w.push(topic, None, payload).unwrap());
        self.conn.send_datagram(w.take().unwrap());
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

    async fn stream_messages(&self, n: usize) -> Vec<Message> {
        let mut recv = timeout(T, self.conn.accept_uni()).await.unwrap().unwrap();
        let mut r = TopicStreamReader::new(1 << 20, self.session.receives_publisher());
        let mut out = Vec::new();
        loop {
            while let Some(m) = r.next_message().unwrap() {
                out.push(m);
            }
            if out.len() >= n {
                return out;
            }
            let chunk = timeout(T, recv.read_chunk())
                .await
                .unwrap()
                .unwrap()
                .expect("stream ended early");
            r.buffer_mut().extend_from_slice(&chunk);
        }
    }
}

#[tokio::test]
async fn browser_player_and_native_server_play_together() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let mut config = Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        server_tokens: vec![TOKEN.into()],
        webtransport: Some(WebTransportConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
        }),
        ..Config::default()
    };
    config.tls.dev = true;
    // CI runs these tests both ways.
    config.batch_send = std::env::var_os("YAPS_BATCH_SEND").is_some();
    let server = Server::bind(config).unwrap();
    let quic_addr = server.local_addr().unwrap();
    let wt_addr = server.webtransport_local_addr().unwrap();
    let hash = server.certificate_sha256().to_vec();
    let cert = server.certificate().clone();
    tokio::spawn(async move { server.run().await });

    // Native dedicated server: raw QUIC, the certificate pinned as a root.
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    tls.alpn_protocols = vec![pubsub_proto::ALPN.to_vec()];
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        QuicClientConfig::try_from(tls).unwrap(),
    )));
    let conn = endpoint
        .connect(quic_addr, "localhost")
        .unwrap()
        .await
        .unwrap();
    let (send, recv) = conn.open_bi().await.unwrap();
    let mut native = Client::hello(conn, send, recv, Role::DedicatedServer, TOKEN).await;

    // Browser-style player: WebTransport, the certificate pinned by its SHA-256 hash.
    let wt = web_transport_quinn::ClientBuilder::new()
        .with_server_certificate_hashes(vec![hash])
        .unwrap();
    let url: url::Url = format!("https://127.0.0.1:{}/", wt_addr.port())
        .parse()
        .unwrap();
    let session = wt.connect(url).await.unwrap();
    let (send, recv) = session.open_bi().await.unwrap();
    let mut browser = Client::hello(session, send, recv, Role::Player, "").await;

    let chat = native.create("game/chat", Reliability::Reliable).await;
    let moves = native.create("game/moves", Reliability::Unreliable).await;
    let filter = pubsub_proto::TopicFilter::new("game/#").unwrap();
    native.call(Request::Subscribe { filter }).await;
    for topic in [chat, moves] {
        let client = browser.id;
        native
            .call(Request::SubscribeClient { client, topic })
            .await;
        browser
            .until(|e| *e == Event::TopicDiscovered { topic })
            .await;
    }

    // Native to browser: a reliable topic stream and a datagram.
    native.publish_reliable(chat, b"hello browser").await;
    let got = browser.stream_messages(1).await;
    assert_eq!(
        (got[0].topic, &got[0].payload[..]),
        (chat, &b"hello browser"[..])
    );
    native.publish_datagram(moves, b"pos 1");
    assert_eq!(&browser.datagram().await[0].payload[..], b"pos 1");

    // Browser to native: the server sees the browser player as the publisher.
    browser.publish_reliable(chat, b"hello native").await;
    let got = native.stream_messages(1).await;
    assert_eq!(&got[0].payload[..], b"hello native");
    assert_eq!(got[0].publisher, Some(browser.id));
    browser.publish_datagram(moves, b"pos 2");
    let got = native.datagram().await;
    assert_eq!(
        (&got[0].payload[..], got[0].publisher),
        (&b"pos 2"[..], Some(browser.id))
    );
}
