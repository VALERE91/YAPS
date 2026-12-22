//! Cross-play, natively: the browser client code (this crate, here on quinn) joins a broker as a
//! player next to a native dedicated server (`pubsub-client` over raw QUIC). The dedicated
//! server gives the player topics, and messages flow both ways on both channels.

use std::time::Duration;

use pubsub_client::{
    Client, ClientConfig, ClientEvent, Reliability, Request, Role, TopicFilter, TopicName,
};
use pubsub_server::{Config, Server, WebTransportConfig};
use pubsub_web::Event;
use tokio::time::timeout;

const T: Duration = Duration::from_secs(5);
const TOKEN: &str = "secret";

async fn server_event(c: &mut Client, pred: impl Fn(&ClientEvent) -> bool) -> ClientEvent {
    loop {
        let e = timeout(T, c.next_event()).await.unwrap().unwrap();
        if pred(&e) {
            return e;
        }
    }
}

async fn player_event(e: &mut pubsub_web::Events, pred: impl Fn(&Event) -> bool) -> Event {
    loop {
        let ev = timeout(T, e.next()).await.unwrap().unwrap();
        if pred(&ev) {
            return ev;
        }
    }
}

#[tokio::test]
async fn web_player_and_native_server_share_topics() {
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
    let broker = Server::bind(config).unwrap();
    let quic = broker.local_addr().unwrap();
    let wt = broker.webtransport_local_addr().unwrap();
    let hash = broker.certificate_sha256().to_vec();
    let cert = broker.certificate().clone();
    tokio::spawn(async move { broker.run().await });

    let mut server = Client::connect(
        ClientConfig::new(quic, "localhost", Role::DedicatedServer)
            .with_pinned_cert(cert)
            .with_token(TOKEN),
    )
    .await
    .unwrap();
    let filter = TopicFilter::new("game/#").unwrap();
    server.call(Request::Subscribe { filter }).await.unwrap();

    let url = format!("https://127.0.0.1:{}/", wt.port()).parse().unwrap();
    let (me, publisher, mut events) = pubsub_web::connect(url, Some(hash), b"").await.unwrap();
    let mut publisher = publisher;
    server_event(
        &mut server,
        |e| matches!(e, ClientEvent::ClientConnected { client, .. } if *client == me),
    )
    .await;

    let chat = server
        .create_topic(
            TopicName::new("game/chat").unwrap(),
            Reliability::Reliable,
            None,
        )
        .await
        .unwrap();
    let moves = server
        .create_topic(
            TopicName::new("game/moves").unwrap(),
            Reliability::Unreliable,
            None,
        )
        .await
        .unwrap();
    for (topic, name, reliable) in [(chat, "game/chat", true), (moves, "game/moves", false)] {
        let client = me;
        server
            .call(Request::SubscribeClient { client, topic })
            .await
            .unwrap();
        let want = Event::TopicDiscovered {
            topic,
            name: name.into(),
            reliable,
        };
        player_event(&mut events, |e| *e == want).await;
    }

    server.publish(chat, &b"welcome"[..]).unwrap();
    server.publish(moves, &b"pos 1"[..]).unwrap();
    // Datagrams and stream messages race: collect both in any order.
    let mut got = Vec::new();
    while got.len() < 2 {
        if let Event::Message { topic, payload } =
            player_event(&mut events, |e| matches!(e, Event::Message { .. })).await
        {
            got.push((topic, payload));
        }
    }
    got.sort_by_key(|(t, _)| t.0);
    assert_eq!(got, [(chat, "welcome".into()), (moves, "pos 1".into())]);

    publisher.publish_reliable(chat, b"gg").await.unwrap();
    publisher.publish_unreliable(moves, b"pos 2").await.unwrap();
    let mut got = Vec::new();
    while got.len() < 2 {
        if let ClientEvent::Message(m) =
            server_event(&mut server, |e| matches!(e, ClientEvent::Message(_))).await
        {
            got.push((m.topic, m.payload, m.publisher));
        }
    }
    got.sort_by_key(|(t, ..)| t.0);
    assert_eq!(
        got,
        [
            (chat, "gg".into(), Some(me)),
            (moves, "pos 2".into(), Some(me))
        ]
    );
}
