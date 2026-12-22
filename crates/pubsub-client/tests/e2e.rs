//! Client library against a real in-process broker.

use std::net::SocketAddr;
use std::time::Duration;

use pubsub_client::{
    Client, ClientConfig, ClientEvent, Error, ErrorCode, Placement, Position, PublishError,
    Reliability, Reply, Request, Role, SyncClient, TopicAlias, TopicFilter, TopicName,
    WorldPlacement,
};
use pubsub_server::{Config, Server};
use rustls::pki_types::CertificateDer;
use tokio::time::timeout;

const T: Duration = Duration::from_secs(5);
const TOKEN: &[u8] = b"secret";

fn broker() -> (SocketAddr, CertificateDer<'static>) {
    broker_with(|_| {})
}

fn broker_with(tweak: impl FnOnce(&mut Config)) -> (SocketAddr, CertificateDer<'static>) {
    let mut config = Config {
        listen: "127.0.0.1:0".parse().unwrap(),
        server_tokens: vec!["secret".into()],
        ..Config::default()
    };
    config.tls.dev = true;
    // CI runs these tests both ways.
    config.batch_send = std::env::var_os("YAPS_BATCH_SEND").is_some();
    config.relevancy.tick_hz = 100;
    tweak(&mut config);
    let server = Server::bind(config).unwrap();
    let out = (server.local_addr().unwrap(), server.certificate().clone());
    tokio::spawn(async move { server.run().await });
    out
}

fn config(b: &(SocketAddr, CertificateDer<'static>), role: Role) -> ClientConfig {
    ClientConfig::new(b.0, "localhost", role)
        .with_pinned_cert(b.1.clone())
        .with_token(if role == Role::DedicatedServer {
            TOKEN
        } else {
            b""
        })
}

fn name(s: &str) -> TopicName {
    TopicName::new(s).unwrap()
}

async fn next(c: &mut Client) -> ClientEvent {
    timeout(T, c.next_event())
        .await
        .expect("timed out")
        .expect("events ended")
}

async fn until(c: &mut Client, pred: impl Fn(&ClientEvent) -> bool) -> ClientEvent {
    loop {
        let e = next(c).await;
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

async fn discovered(c: &mut Client, topic: TopicAlias) {
    until(
        c,
        |e| matches!(e, ClientEvent::TopicDiscovered { topic: t, .. } if *t == topic),
    )
    .await;
}

#[tokio::test]
async fn bad_token_is_rejected() {
    let b = broker();
    let err = Client::connect(config(&b, Role::DedicatedServer).with_token("nope"))
        .await
        .unwrap_err();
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

#[tokio::test]
async fn publish_both_channels_both_directions() {
    let b = broker();
    let server = Client::connect(config(&b, Role::DedicatedServer))
        .await
        .unwrap();
    let mut player = Client::connect(config(&b, Role::Player)).await.unwrap();

    let chat = server
        .create_topic(name("chat"), Reliability::Reliable, None)
        .await
        .unwrap();
    let state = server
        .create_topic(name("state"), Reliability::Unreliable, None)
        .await
        .unwrap();
    for topic in [chat, state] {
        let req = Request::SubscribeClient {
            client: player.id(),
            topic,
        };
        assert_eq!(server.call(req).await.unwrap(), Reply::Ok);
        discovered(&mut player, topic).await;
    }
    assert_eq!(
        player.topic(chat).unwrap().reliability,
        Reliability::Reliable
    );

    // The server publishes without being subscribed (it created the topics).
    server.publish(chat, &b"hello"[..]).unwrap();
    server.publish(state, &b"pos"[..]).unwrap();
    let mut got = [message(&mut player).await, message(&mut player).await];
    got.sort_by_key(|m| m.topic);
    assert_eq!(
        (&got[0].payload[..], &got[1].payload[..]),
        (&b"hello"[..], &b"pos"[..])
    );
    assert!(got.iter().all(|m| m.publisher.is_none()));

    // The player answers on a subscribed topic; the server sees the publisher via a filter.
    let mut server = server;
    let filter = TopicFilter::new("chat").unwrap();
    server.call(Request::Subscribe { filter }).await.unwrap();
    discovered(&mut server, chat).await;
    player.publish(chat, &b"hi back"[..]).unwrap();
    let m = message(&mut server).await;
    assert_eq!(
        (&m.payload[..], m.publisher),
        (&b"hi back"[..], Some(player.id()))
    );
}

#[tokio::test]
async fn local_errors() {
    let b = broker();
    let server = Client::connect(config(&b, Role::DedicatedServer))
        .await
        .unwrap();
    let player = Client::connect(config(&b, Role::Player)).await.unwrap();

    assert_eq!(
        player.publish(TopicAlias(42), &b"x"[..]),
        Err(PublishError::UnknownTopic(TopicAlias(42)))
    );
    assert!(matches!(
        player.call(Request::DeleteTopic { topic: TopicAlias(1) }).await,
        Err(Error::Session(e)) if e.code == ErrorCode::NOT_PERMITTED
    ));
    assert!(player.set_client_position(player.id(), pos(0.0)).is_err());

    let state = server
        .create_topic(name("s"), Reliability::Unreliable, None)
        .await
        .unwrap();
    assert!(matches!(
        server.publish(state, vec![0u8; 5000]),
        Err(PublishError::PayloadTooLarge { len: 5000, .. })
    ));
    // Broker-side refusal comes back as Error::Request.
    assert!(matches!(
        server
            .call(Request::DeleteTopic {
                topic: TopicAlias(999)
            })
            .await,
        Err(Error::Request {
            code: ErrorCode::UNKNOWN_TOPIC,
            ..
        })
    ));
}

fn pos(x: f32) -> Position {
    Position {
        world: 0,
        x,
        y: 0.0,
        z: 0.0,
    }
}

#[tokio::test]
async fn positions_drive_relevancy() {
    let b = broker();
    let server = Client::connect(config(&b, Role::DedicatedServer))
        .await
        .unwrap();
    let mut player = Client::connect(config(&b, Role::Player)).await.unwrap();
    let placement = WorldPlacement {
        position: pos(0.0),
        radius: 10.0,
    };
    let zone = server
        .create_topic(name("zone"), Reliability::Unreliable, Some(placement))
        .await
        .unwrap();
    server.set_client_position(player.id(), pos(3.0)).unwrap();
    discovered(&mut player, zone).await;
    // Moving the topic away (not the player) also ends relevancy.
    let far = WorldPlacement {
        position: pos(500.0),
        radius: 10.0,
    };
    server.set_topic_placement(zone, far).unwrap();
    assert_eq!(
        next(&mut player).await,
        ClientEvent::TopicLost { topic: zone }
    );
}

#[tokio::test]
async fn disconnect_is_reported() {
    let b = broker();
    let server = Client::connect(config(&b, Role::DedicatedServer))
        .await
        .unwrap();
    let mut player = Client::connect(config(&b, Role::Player)).await.unwrap();
    let flood = server
        .create_topic(name("f"), Reliability::Reliable, None)
        .await
        .unwrap();
    server
        .call(Request::SubscribeClient {
            client: player.id(),
            topic: flood,
        })
        .await
        .unwrap();
    discovered(&mut player, flood).await;
    drop(server);
    // Our own close is reported too, with no broker code.
    player.close();
    assert!(matches!(
        until(&mut player, |e| matches!(
            e,
            ClientEvent::Disconnected { .. }
        ))
        .await,
        ClientEvent::Disconnected {
            code: Some(ErrorCode(0)) | None,
            ..
        }
    ));
    assert_eq!(timeout(T, player.next_event()).await.unwrap(), None);
}

#[test]
fn sync_client_game_loop() {
    // The broker runs on its own runtime; the SyncClients bring theirs.
    let rt = tokio::runtime::Runtime::new().unwrap();
    let b = {
        let _guard = rt.enter();
        broker()
    };
    let server = SyncClient::connect(config(&b, Role::DedicatedServer), 1).unwrap();
    let mut player = SyncClient::connect(config(&b, Role::Player), 1).unwrap();

    let topic = server
        .create_topic(name("tick"), Reliability::Reliable, None)
        .unwrap();
    server
        .call(Request::SubscribeClient {
            client: player.id(),
            topic,
        })
        .unwrap();

    let mut events = Vec::new();
    let mut published = false;
    let deadline = std::time::Instant::now() + T;
    // A frame loop: poll, react, publish.
    let payload = loop {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out: {events:?}"
        );
        player.poll_events(&mut events);
        if !published
            && events
                .iter()
                .any(|e| matches!(e, ClientEvent::TopicDiscovered { .. }))
        {
            server.publish(topic, &b"frame"[..]).unwrap();
            published = true;
        }
        if let Some(ClientEvent::Message(m)) =
            events.iter().find(|e| matches!(e, ClientEvent::Message(_)))
        {
            break m.payload.clone();
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    assert_eq!(&payload[..], b"frame");
}

#[tokio::test]
async fn clients_can_share_an_endpoint() {
    let b = broker();
    let endpoint = pubsub_client::quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    let server = Client::connect_on(&endpoint, config(&b, Role::DedicatedServer))
        .await
        .unwrap();
    let mut player = Client::connect_on(&endpoint, config(&b, Role::Player))
        .await
        .unwrap();
    let topic = server
        .create_topic(name("shared"), Reliability::Reliable, None)
        .await
        .unwrap();
    server
        .call(Request::SubscribeClient {
            client: player.id(),
            topic,
        })
        .await
        .unwrap();
    discovered(&mut player, topic).await;
    server.publish(topic, &b"same socket"[..]).unwrap();
    assert_eq!(&message(&mut player).await.payload[..], b"same socket");
}

#[tokio::test]
async fn servers_see_presence() {
    let b = broker();
    let early = Client::connect(config(&b, Role::Player)).await.unwrap();
    let mut server = Client::connect(config(&b, Role::DedicatedServer))
        .await
        .unwrap();
    // Snapshot of who was already there.
    assert_eq!(
        next(&mut server).await,
        ClientEvent::ClientConnected {
            client: early.id(),
            role: Role::Player
        }
    );
    let late = Client::connect(config(&b, Role::Player)).await.unwrap();
    assert_eq!(
        next(&mut server).await,
        ClientEvent::ClientConnected {
            client: late.id(),
            role: Role::Player
        }
    );
    let id = late.id();
    late.close();
    assert_eq!(
        next(&mut server).await,
        ClientEvent::ClientDisconnected { client: id }
    );
}

#[tokio::test]
async fn servers_exceed_the_player_stream_cap() {
    // More reliable topics than a player's 1024-stream cap, in both directions: one server
    // publishes on each (server -> broker streams), another receives them all through a filter
    // (broker -> server streams).
    const N: usize = 1100;
    let b = broker();
    let publisher = Client::connect(config(&b, Role::DedicatedServer))
        .await
        .unwrap();
    let mut receiver = Client::connect(config(&b, Role::DedicatedServer))
        .await
        .unwrap();
    receiver
        .call(Request::Subscribe {
            filter: TopicFilter::new("many/#").unwrap(),
        })
        .await
        .unwrap();
    // Over the cap, the send loop used to block on open_uni forever, stalling control too.
    let run = async {
        for i in 0..N {
            let t = publisher
                .create_topic(name(&format!("many/{i}")), Reliability::Reliable, None)
                .await
                .unwrap();
            publisher.publish(t, &b"x"[..]).unwrap();
        }
        for _ in 0..N {
            message(&mut receiver).await;
        }
    };
    timeout(Duration::from_secs(30), run)
        .await
        .expect("stalled at the stream cap");
}

/// Waits until every topic in `want` was discovered (`lost` = false) or lost, in any order
/// (they come from different shards); panics if a topic in `forbid` is discovered meanwhile.
async fn expect(c: &mut Client, lost: bool, want: &[TopicAlias], forbid: &[TopicAlias]) {
    let mut left: Vec<TopicAlias> = want.to_vec();
    while !left.is_empty() {
        match next(c).await {
            ClientEvent::TopicDiscovered { topic, .. } if !lost || forbid.contains(&topic) => {
                assert!(!forbid.contains(&topic), "{topic:?} discovered too early");
                left.retain(|t| *t != topic);
            }
            ClientEvent::TopicLost { topic } if lost => left.retain(|t| *t != topic),
            _ => {}
        }
    }
}

/// An entity as a topic subtree: only the root is placed; plain children follow it, a child
/// with its own radius is a level of detail, children created later join, and deleting the
/// root takes its children away.
#[tokio::test]
async fn hierarchical_relevancy() {
    let b = broker();
    let server = Client::connect(config(&b, Role::DedicatedServer))
        .await
        .unwrap();
    let mut player = Client::connect(config(&b, Role::Player)).await.unwrap();
    let root = server
        .create_topic(
            name("P7"),
            Reliability::Reliable,
            WorldPlacement {
                position: pos(0.0),
                radius: 100.0,
            },
        )
        .await
        .unwrap();
    let transform = server
        .create_topic(name("P7/Transform/Position"), Reliability::Unreliable, None)
        .await
        .unwrap();
    let life = server
        .create_topic(
            name("P7/Life"),
            Reliability::Reliable,
            Placement::Radius(30.0),
        )
        .await
        .unwrap();

    // In the root's radius, outside Life's: the root and its plain child, not Life.
    server.set_client_position(player.id(), pos(50.0)).unwrap();
    expect(&mut player, false, &[root, transform], &[life]).await;
    // Close enough for Life.
    server.set_client_position(player.id(), pos(10.0)).unwrap();
    expect(&mut player, false, &[life], &[]).await;
    // A child created later reaches players already in range.
    let score = server
        .create_topic(name("P7/Score"), Reliability::Reliable, None)
        .await
        .unwrap();
    expect(&mut player, false, &[score], &[]).await;
    server.publish(life, "hp").unwrap();
    assert_eq!(message(&mut player).await.payload, "hp");

    // The entity moves away: everything goes, Life's position followed the root's.
    server
        .set_topic_placement(
            root,
            WorldPlacement {
                position: pos(1000.0),
                radius: 100.0,
            },
        )
        .unwrap();
    expect(&mut player, true, &[root, transform, life, score], &[]).await;

    // Back in range, then the root is deleted: its children go with it.
    server
        .set_topic_placement(
            root,
            WorldPlacement {
                position: pos(0.0),
                radius: 100.0,
            },
        )
        .unwrap();
    expect(&mut player, false, &[root, transform, life, score], &[]).await;
    server
        .call(Request::DeleteTopic { topic: root })
        .await
        .unwrap();
    expect(&mut player, true, &[root, transform, life, score], &[]).await;
}

/// Children created before their root is placed attach when it appears.
#[tokio::test]
async fn children_attach_to_a_root_placed_later() {
    let b = broker();
    let server = Client::connect(config(&b, Role::DedicatedServer))
        .await
        .unwrap();
    let mut player = Client::connect(config(&b, Role::Player)).await.unwrap();
    server.set_client_position(player.id(), pos(0.0)).unwrap();
    let hp = server
        .create_topic(name("E1/Hp"), Reliability::Reliable, None)
        .await
        .unwrap();
    let root = server
        .create_topic(
            name("E1"),
            Reliability::Reliable,
            WorldPlacement {
                position: pos(1.0),
                radius: 10.0,
            },
        )
        .await
        .unwrap();
    expect(&mut player, false, &[root, hp], &[]).await;
}

async fn object_update(c: &mut Client) -> Vec<(TopicAlias, bytes::Bytes)> {
    match until(c, |e| matches!(e, ClientEvent::Object { .. })).await {
        ClientEvent::Object { fields, .. } => fields,
        _ => unreachable!(),
    }
}

#[tokio::test]
async fn objects_are_atomic_per_level_of_detail() {
    objects_case(broker()).await;
}

#[tokio::test]
async fn objects_over_a_shared_stream() {
    objects_case(broker_with(|c| {
        c.isolation = pubsub_server::Isolation::Connection;
    }))
    .await;
}

async fn objects_case(b: (SocketAddr, CertificateDer<'static>)) {
    use pubsub_client::{ObjectField, ObjectType};
    let server = Client::connect(config(&b, Role::DedicatedServer))
        .await
        .unwrap();
    let mut player = Client::connect(config(&b, Role::Player)).await.unwrap();
    let field = |n: &str, reliability, level| ObjectField {
        name: n.into(),
        reliability,
        level,
    };
    let ty = ObjectType::new(
        name("Player"),
        vec![30.0, 12.0],
        vec![
            field("Spawn", Reliability::Reliable, 0),
            field("T", Reliability::Unreliable, 0),
            field("Life", Reliability::Reliable, 1),
        ],
    )
    .unwrap();
    let id = server.register_object_type(ty.clone()).await.unwrap();
    assert_eq!(server.register_object_type(ty).await.unwrap(), id);
    let (obj, f) = server
        .create_object(id, name("P1"), pos(0.0))
        .await
        .unwrap();
    let (spawn, t, life) = (f[0], f[1], f[2]);
    assert_eq!(server.topic(life).unwrap().name.as_str(), "P1/Life");
    // Same name again, or a plain topic over the root, is refused.
    assert!(
        server
            .create_object(id, name("P1"), pos(0.0))
            .await
            .is_err()
    );
    assert!(
        server
            .create_topic(name("P1"), Reliability::Reliable, None)
            .await
            .is_err()
    );
    assert!(matches!(
        server.publish_object(obj, &[(TopicAlias(999), b"x")]),
        Err(PublishError::NotAField(_))
    ));
    assert!(matches!(
        server.publish_object(obj, &[(t, &[0; 2000])]),
        Err(PublishError::PayloadTooLarge { .. })
    ));
    server
        .publish_object(obj, &[(spawn, b"hello"), (life, b"100")])
        .unwrap();

    // 20 m away: level 0 only. The snapshot holds Spawn, not Life.
    server.set_client_position(player.id(), pos(20.0)).unwrap();
    until(
        &mut player,
        |e| matches!(e, ClientEvent::TopicDiscovered { topic, object: true, .. } if *topic == obj),
    )
    .await;
    assert_eq!(object_update(&mut player).await, [(spawn, "hello".into())]);
    // An update across levels is cut to what the player sees, still one event.
    server
        .publish_object(obj, &[(spawn, b"again"), (life, b"90")])
        .unwrap();
    assert_eq!(object_update(&mut player).await, [(spawn, "again".into())]);
    server.publish_object(obj, &[(t, b"pos")]).unwrap();
    assert_eq!(object_update(&mut player).await, [(t, "pos".into())]);

    // 5 m away: level 1 appears, as a snapshot of its retained fields.
    server.set_client_position(player.id(), pos(5.0)).unwrap();
    assert_eq!(object_update(&mut player).await, [(life, "90".into())]);
    // Now whole updates arrive whole.
    server
        .publish_object(obj, &[(spawn, b"s"), (life, b"80")])
        .unwrap();
    assert_eq!(
        object_update(&mut player).await,
        [(spawn, "s".into()), (life, "80".into())]
    );

    // Deleting the object deletes its fields.
    assert!(
        server
            .call(Request::DeleteTopic { topic: life })
            .await
            .is_err()
    );
    assert_eq!(
        server
            .call(Request::DeleteTopic { topic: obj })
            .await
            .unwrap(),
        Reply::Ok
    );
    let mut lost = Vec::new();
    while lost.len() < 4 {
        if let ClientEvent::TopicLost { topic } = next(&mut player).await {
            lost.push(topic);
        }
    }
    lost.sort();
    let mut want = vec![obj, spawn, t, life];
    want.sort();
    assert_eq!(lost, want);
}

/// A player that allows fewer concurrent streams than it has reliable topics must still get
/// everything: the broker spills the topics it cannot open a stream for onto one shared
/// stream instead of waiting for credit (which stalled datagrams and every other topic).
#[tokio::test]
async fn topics_beyond_the_stream_limit_still_flow() {
    const TOPICS: usize = 10;
    const ROUNDS: u8 = 5;
    let b = broker();
    let server = Client::connect(config(&b, Role::DedicatedServer))
        .await
        .unwrap();
    let mut cfg = config(&b, Role::Player);
    cfg.max_uni_streams = 4;
    let mut player = Client::connect(cfg).await.unwrap();
    let mut topics = Vec::new();
    for i in 0..TOPICS {
        let t = server
            .create_topic(name(&format!("r{i}")), Reliability::Reliable, None)
            .await
            .unwrap();
        topics.push(t);
    }
    let state = server
        .create_topic(name("state"), Reliability::Unreliable, None)
        .await
        .unwrap();
    for &topic in topics.iter().chain([&state]) {
        let req = Request::SubscribeClient {
            client: player.id(),
            topic,
        };
        assert_eq!(server.call(req).await.unwrap(), Reply::Ok);
        discovered(&mut player, topic).await;
    }
    for round in 0..ROUNDS {
        for &t in &topics {
            server.publish(t, vec![round]).unwrap();
        }
        server.publish(state, vec![round]).unwrap();
    }
    let mut next_round = std::collections::HashMap::new();
    let (mut reliable, mut datagrams) = (0, 0);
    while reliable < TOPICS * usize::from(ROUNDS) {
        let m = message(&mut player).await;
        if m.topic == state {
            datagrams += 1;
            continue;
        }
        let want = next_round.entry(m.topic).or_insert(0u8);
        assert_eq!(m.payload[0], *want, "topic {:?} out of order", m.topic);
        *want += 1;
        reliable += 1;
    }
    assert!(next_round.values().all(|&n| n == ROUNDS));
    // Datagrams may be dropped on purpose, but not all of them: they were never stalled.
    while datagrams == 0 {
        if message(&mut player).await.topic == state {
            datagrams += 1;
        }
    }
}
