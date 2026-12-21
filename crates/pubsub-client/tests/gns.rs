//! The client library over `GameNetworkingSockets`, against an in-process broker serving QUIC
//! and GNS at once. Run with `--features gns`.
#![cfg(feature = "gns")]

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use pubsub_client::{
    Client, ClientConfig, ClientEvent, Error, ErrorCode, Reliability, Reply, Request, Role,
    TopicAlias, TopicName, Transport,
};
use pubsub_server::{Config, GnsConfig, Server};
use rustls::pki_types::CertificateDer;
use tokio::time::timeout;

const T: Duration = Duration::from_secs(10);

struct Broker {
    quic: SocketAddr,
    gns: SocketAddr,
    cert: CertificateDer<'static>,
}

/// GNS has no ephemeral ports: borrow one from the OS (racy, fine for tests).
fn free_port() -> SocketAddr {
    std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

fn broker(tweak: impl FnOnce(&mut Config)) -> Broker {
    // RUST_LOG=pubsub_server=debug,pubsub_net=debug shows broker logs for a failing test.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    let mut config = Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        server_tokens: vec!["secret".into()],
        gns: Some(GnsConfig {
            listen: free_port(),
            insecure: true,
            poll_us: None,
            topic_lanes: 8,
        }),
        ..Config::default()
    };
    config.tls.dev = true;
    tweak(&mut config);
    let server = Server::bind(config).unwrap();
    let b = Broker {
        quic: server.local_addr().unwrap(),
        gns: server.gns_local_addr().unwrap(),
        cert: server.certificate().clone(),
    };
    tokio::spawn(async move { server.run().await });
    b
}

fn config(b: &Broker, role: Role, transport: Transport) -> ClientConfig {
    let server = match transport {
        Transport::Quic => b.quic,
        Transport::Gns => b.gns,
    };
    let mut c = ClientConfig::new(server, "localhost", role).with_pinned_cert(b.cert.clone());
    c.transport = transport;
    if role == Role::DedicatedServer {
        c = c.with_token("secret");
    }
    c
}

async fn until(c: &mut Client, pred: impl Fn(&ClientEvent) -> bool) -> ClientEvent {
    loop {
        let e = timeout(T, c.next_event())
            .await
            .expect("timed out")
            .expect("events ended");
        if pred(&e) {
            return e;
        }
    }
}

async fn message(c: &mut Client) -> pubsub_client::Message {
    match until(c, |e| matches!(e, ClientEvent::Message(_))).await {
        ClientEvent::Message(m) => m,
        _ => unreachable!(),
    }
}

async fn subscribe(server: &Client, player: &mut Client, topic: TopicAlias) {
    let req = Request::SubscribeClient {
        client: player.id(),
        topic,
    };
    assert_eq!(server.call(req).await.unwrap(), Reply::Ok);
    until(
        player,
        |e| matches!(e, ClientEvent::TopicDiscovered { topic: t, .. } if *t == topic),
    )
    .await;
}

#[tokio::test]
async fn bad_token_is_rejected() {
    let b = broker(|_| {});
    let c = config(&b, Role::DedicatedServer, Transport::Gns).with_token("nope");
    let err = Client::connect(c).await.unwrap_err();
    assert!(
        matches!(
            err,
            Error::Rejected {
                code: ErrorCode::AUTH_FAILED,
                ..
            }
        ),
        "{err:?}"
    );
}

/// A GNS dedicated server and a QUIC player on one broker, both channels, a payload large
/// enough to be split over several GNS messages, and publishes in both directions.
#[tokio::test]
async fn gns_and_quic_clients_share_a_broker() {
    let b = broker(|_| {});
    let mut server = Client::connect(config(&b, Role::DedicatedServer, Transport::Gns))
        .await
        .unwrap();
    let mut player = Client::connect(config(&b, Role::Player, Transport::Quic))
        .await
        .unwrap();
    let mut gns_player = Client::connect(config(&b, Role::Player, Transport::Gns))
        .await
        .unwrap();

    let name = |s: &str| TopicName::new(s).unwrap();
    let chat = server
        .create_topic(name("chat"), Reliability::Reliable, None)
        .await
        .unwrap();
    let state = server
        .create_topic(name("state"), Reliability::Unreliable, None)
        .await
        .unwrap();
    for topic in [chat, state] {
        subscribe(&server, &mut player, topic).await;
        subscribe(&server, &mut gns_player, topic).await;
    }

    let big = Bytes::from(vec![7u8; 600 * 1024]);
    server.publish(chat, big.clone()).unwrap();
    server.publish(chat, "after").unwrap();
    for p in [&mut player, &mut gns_player] {
        assert_eq!(message(p).await.payload, big);
        assert_eq!(message(p).await.payload, "after");
    }
    // Unreliable may drop, but not on an idle localhost: retry a few times to be safe.
    for p in [&mut player, &mut gns_player] {
        let got = timeout(T, async {
            loop {
                server.publish(state, "pos").unwrap();
                if let Ok(Some(ClientEvent::Message(m))) =
                    timeout(Duration::from_millis(100), p.next_event()).await
                {
                    return m;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!((got.topic, &got.payload[..]), (state, &b"pos"[..]));
    }

    // Player to dedicated server over GNS, publisher id attached.
    let input = server
        .create_topic(name("input"), Reliability::Reliable, None)
        .await
        .unwrap();
    server
        .call(Request::Subscribe {
            filter: pubsub_client::TopicFilter::new("input").unwrap(),
        })
        .await
        .unwrap();
    subscribe(&server, &mut gns_player, input).await;
    gns_player.publish(input, "jump").unwrap();
    let m = message(&mut server).await;
    assert_eq!(
        (m.topic, m.publisher, &m.payload[..]),
        (input, Some(gns_player.id()), &b"jump"[..])
    );
}

#[tokio::test]
async fn slow_gns_consumer_is_kicked_with_its_reason() {
    let b = broker(|c| c.max_outbox_bytes = 64 * 1024);
    let mut server = Client::connect(config(&b, Role::DedicatedServer, Transport::Gns))
        .await
        .unwrap();
    let mut player = Client::connect(config(&b, Role::Player, Transport::Gns))
        .await
        .unwrap();
    let flood = server
        .create_topic(
            TopicName::new("flood").unwrap(),
            Reliability::Reliable,
            None,
        )
        .await
        .unwrap();
    subscribe(&server, &mut player, flood).await;
    // The player stops reading: its events, its inbox, GNS's buffers and finally the broker's
    // send buffer fill up. The dedicated server sees the player leave.
    let chunk = Bytes::from(vec![0u8; 32 * 1024]);
    let id = player.id();
    timeout(Duration::from_secs(30), async {
        loop {
            let _ = server.publish(flood, chunk.clone());
            tokio::time::sleep(Duration::from_micros(500)).await;
            while let Some(e) = server.try_next_event() {
                if e == (ClientEvent::ClientDisconnected { client: id }) {
                    return;
                }
            }
        }
    })
    .await
    .expect("not kicked");
    let end = until(&mut player, |e| {
        matches!(e, ClientEvent::Disconnected { .. })
    })
    .await;
    assert!(
        matches!(
            end,
            ClientEvent::Disconnected {
                code: Some(ErrorCode::SLOW_CONSUMER),
                ..
            }
        ),
        "{end:?}"
    );
}

/// Reliable topics spread over many GNS lanes (lanes >= 8 need the vendored GNS fix), and the
/// per-connection setting (one shared QUIC stream, one GNS lane): every topic arrives
/// complete and in order on both transports.
#[tokio::test]
async fn isolation_settings_deliver_every_topic_in_order() {
    for isolation in [
        pubsub_server::Isolation::Topic,
        pubsub_server::Isolation::Connection,
    ] {
        let b = broker(|c| {
            c.isolation = isolation;
            if let Some(g) = &mut c.gns {
                g.topic_lanes = 32;
            }
        });
        let server = Client::connect(config(&b, Role::DedicatedServer, Transport::Quic))
            .await
            .unwrap();
        let mut players = [
            Client::connect(config(&b, Role::Player, Transport::Quic))
                .await
                .unwrap(),
            Client::connect(config(&b, Role::Player, Transport::Gns))
                .await
                .unwrap(),
        ];
        let mut topics = Vec::new();
        for i in 0..40 {
            let name = TopicName::new(format!("t{i}")).unwrap();
            let t = server
                .create_topic(name, Reliability::Reliable, None)
                .await
                .unwrap();
            for p in &mut players {
                subscribe(&server, p, t).await;
            }
            topics.push(t);
        }
        for round in 0..3u8 {
            for &t in &topics {
                server.publish(t, vec![round]).unwrap();
            }
        }
        for p in &mut players {
            let mut next = std::collections::HashMap::new();
            for _ in 0..topics.len() * 3 {
                let m = message(p).await;
                let want = next.entry(m.topic).or_insert(0u8);
                assert_eq!(m.payload[..], [*want], "{isolation:?} topic {:?}", m.topic);
                *want += 1;
            }
        }
    }
}
