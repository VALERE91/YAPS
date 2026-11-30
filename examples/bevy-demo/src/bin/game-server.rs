//! Authoritative game server + god view.
//!
//! Connects as a dedicated server, creates one world topic per AI, and on every
//! `ClientConnected` gives the player an avatar topic plus input and seen topics. Every tick it
//! moves everything, publishes positions, and feeds them to the broker's relevancy. The window
//! shows the whole map, each player's radius, and lines to the topics the broker actually
//! subscribed that player to (as reported on `seen/<id>`).
//!
//! Usage: `game-server --token secret [--broker 127.0.0.1:4433] [--cert cert.der]`

use std::collections::HashMap;
use std::fmt::Write;

use bevy::camera::ScalingMode;
use bevy::prelude::*;
use bevy_demo::{
    AI_SPEED, AIS, LEAVE_K, PLAYER_SPEED, RADIUS, Rng, TICK_HZ, WORLD, client_config,
    decode_aliases, encode_pos, position,
};
use pubsub_client::{
    ClientEvent, ClientId, Reliability, Request, Role, SyncClient, TopicAlias, TopicFilter,
    TopicName, WorldPlacement,
};

#[derive(Resource)]
struct Net(SyncClient);

struct Player {
    topic: TopicAlias,
    input: TopicAlias,
    seen_topic: TopicAlias,
    dir: Vec2,
    /// Aliases the broker currently subscribes this player to, as the player reports them.
    seen: Vec<TopicAlias>,
}

#[derive(Resource)]
struct Sim {
    /// Position of every world topic (AIs and players).
    pos: HashMap<TopicAlias, Vec2>,
    /// AI topic and velocity.
    ais: Vec<(TopicAlias, Vec2)>,
    players: HashMap<ClientId, Player>,
    rng: Rng,
    events: Vec<ClientEvent>,
}

fn main() {
    let net = SyncClient::connect(client_config(Role::DedicatedServer), 2)
        .expect("connecting to the broker (is it running, and is --token in server_tokens?)");
    for filter in ["input/#", "seen/#"] {
        net.call(Request::Subscribe {
            filter: TopicFilter::new(filter).expect("valid filter"),
        })
        .expect("subscribe");
    }
    let mut rng = Rng::new(0x5eed);
    let mut sim = Sim {
        pos: HashMap::new(),
        ais: Vec::with_capacity(AIS),
        players: HashMap::new(),
        rng: rng.clone(),
        events: Vec::new(),
    };
    let half = WORLD / 2.0;
    for i in 0..AIS {
        let p = Vec2::new(rng.range(-half, half), rng.range(-half, half));
        let topic = create(&net, &format!("ai/{i}"), Reliability::Unreliable, Some(p));
        sim.pos.insert(topic, p);
        sim.ais.push((topic, random_dir(&mut rng) * AI_SPEED));
    }
    sim.rng = rng;

    App::new()
        .add_plugins(DefaultPlugins.set(WindowPlugin {
            primary_window: Some(Window {
                title: "pubsub demo: game server (god view)".into(),
                resolution: (900, 900).into(),
                ..default()
            }),
            ..default()
        }))
        .insert_resource(Time::<Fixed>::from_hz(TICK_HZ))
        .insert_resource(ClearColor(Color::srgb(0.06, 0.07, 0.09)))
        .insert_resource(Net(net))
        .insert_resource(sim)
        .add_systems(Startup, setup)
        .add_systems(Update, (network, draw, hud, bevy_demo::screenshot))
        .add_systems(FixedUpdate, simulate)
        .run();
}

fn create(net: &SyncClient, name: &str, reliability: Reliability, at: Option<Vec2>) -> TopicAlias {
    let world = at.map(|p| WorldPlacement {
        position: position(p.x, p.y),
        radius: RADIUS,
    });
    net.create_topic(
        TopicName::new(name).expect("valid name"),
        reliability,
        world,
    )
    .expect("create topic")
}

fn random_dir(rng: &mut Rng) -> Vec2 {
    Vec2::from_angle(rng.range(0.0, std::f32::consts::TAU))
}

fn setup(mut commands: Commands) {
    commands.spawn((
        Camera2d,
        Projection::Orthographic(OrthographicProjection {
            scaling_mode: ScalingMode::AutoMin {
                min_width: WORLD + 100.0,
                min_height: WORLD + 100.0,
            },
            ..OrthographicProjection::default_2d()
        }),
    ));
    commands.spawn((
        Text::new(""),
        TextFont::from_font_size(14.0),
        Node {
            position_type: PositionType::Absolute,
            top: Val::Px(8.0),
            left: Val::Px(8.0),
            ..default()
        },
    ));
}

fn network(mut net: ResMut<Net>, mut sim: ResMut<Sim>, mut exit: MessageWriter<AppExit>) {
    let sim = &mut *sim;
    sim.events.clear();
    net.0.poll_events(&mut sim.events);
    for event in sim.events.drain(..) {
        match event {
            ClientEvent::ClientConnected {
                client,
                role: Role::Player,
            } => {
                // shortcut: blocking round trips inside a frame (~ms per join); fine for a demo,
                // a real server would use send_request and handle the replies as events.
                let half = WORLD / 2.0;
                let p = Vec2::new(
                    sim.rng.range(-half, half) * 0.5,
                    sim.rng.range(-half, half) * 0.5,
                );
                let id = client.0;
                let n = &net.0;
                let topic = create(n, &format!("player/{id}"), Reliability::Unreliable, Some(p));
                let input = create(n, &format!("input/{id}"), Reliability::Unreliable, None);
                let seen_topic = create(n, &format!("seen/{id}"), Reliability::Reliable, None);
                for t in [input, seen_topic] {
                    let _ = n.call(Request::SubscribeClient { client, topic: t });
                }
                let _ = n.set_client_position(client, position(p.x, p.y));
                sim.pos.insert(topic, p);
                sim.players.insert(
                    client,
                    Player {
                        topic,
                        input,
                        seen_topic,
                        dir: Vec2::ZERO,
                        seen: Vec::new(),
                    },
                );
                info!("player {id} joined");
            }
            ClientEvent::ClientDisconnected { client } => {
                if let Some(p) = sim.players.remove(&client) {
                    sim.pos.remove(&p.topic);
                    for topic in [p.topic, p.input, p.seen_topic] {
                        let _ = net.0.send_request(Request::DeleteTopic { topic });
                    }
                    info!("player {} left", client.0);
                }
            }
            ClientEvent::Message(m) => {
                let Some(p) = m.publisher.and_then(|c| sim.players.get_mut(&c)) else {
                    continue;
                };
                if m.topic == p.input && m.payload.len() == 2 {
                    let d = Vec2::new(
                        f32::from(m.payload[0].cast_signed()),
                        f32::from(m.payload[1].cast_signed()),
                    );
                    p.dir = d.normalize_or_zero();
                } else if m.topic == p.seen_topic {
                    p.seen = decode_aliases(&m.payload);
                }
            }
            ClientEvent::Disconnected { reason, .. } => {
                error!("broker connection lost: {reason}");
                exit.write(AppExit::error());
            }
            _ => {}
        }
    }
}

fn simulate(time: Res<Time>, net: Res<Net>, mut sim: ResMut<Sim>) {
    let dt = time.delta_secs();
    let half = WORLD / 2.0;
    let Sim {
        pos,
        ais,
        players,
        rng,
        ..
    } = &mut *sim;
    for (topic, vel) in ais.iter_mut() {
        // Wander: turn now and then, bounce off the map edges.
        if rng.next_f32() < 0.01 {
            *vel = random_dir(rng) * AI_SPEED;
        }
        let p = pos.get_mut(topic).expect("every AI has a position");
        *p += *vel * dt;
        if p.x.abs() > half {
            vel.x = -vel.x;
        }
        if p.y.abs() > half {
            vel.y = -vel.y;
        }
        *p = p.clamp(Vec2::splat(-half), Vec2::splat(half));
    }
    for (client, player) in players.iter() {
        let p = pos
            .get_mut(&player.topic)
            .expect("every player has a position");
        *p = (*p + player.dir * PLAYER_SPEED * dt).clamp(Vec2::splat(-half), Vec2::splat(half));
        let _ = net.0.set_client_position(*client, position(p.x, p.y));
    }
    // Publish state and move the topics in relevancy.
    for (&topic, p) in pos.iter() {
        let _ = net.0.publish(topic, encode_pos(p.x, p.y));
        let _ = net.0.set_topic_placement(
            topic,
            WorldPlacement {
                position: position(p.x, p.y),
                radius: RADIUS,
            },
        );
    }
}

fn player_color(id: ClientId) -> Color {
    #[allow(clippy::cast_precision_loss)]
    Color::hsl((id.0 * 67 % 360) as f32, 0.85, 0.6)
}

fn draw(sim: Res<Sim>, mut gizmos: Gizmos) {
    gizmos.rect_2d(Vec2::ZERO, Vec2::splat(WORLD), Color::srgb(0.3, 0.3, 0.35));
    let seen_by_someone: std::collections::HashSet<TopicAlias> = sim
        .players
        .values()
        .flat_map(|p| p.seen.iter().copied())
        .collect();
    for (topic, _) in &sim.ais {
        let p = sim.pos[topic];
        let c = if seen_by_someone.contains(topic) {
            Color::srgb(1.0, 0.6, 0.2)
        } else {
            Color::srgb(0.4, 0.4, 0.45)
        };
        gizmos.circle_2d(p, 6.0, c);
    }
    for (&id, player) in &sim.players {
        let p = sim.pos[&player.topic];
        let c = player_color(id);
        gizmos.circle_2d(p, 12.0, c);
        gizmos.circle_2d(p, RADIUS, c.with_alpha(0.6));
        gizmos.circle_2d(p, RADIUS * LEAVE_K, c.with_alpha(0.2));
        for t in &player.seen {
            if let Some(&q) = sim.pos.get(t) {
                gizmos.line_2d(p, q, c.with_alpha(0.35));
            }
        }
    }
}

fn hud(sim: Res<Sim>, mut text: Single<&mut Text>) {
    let mut s = format!(
        "God view: {} AIs, {} players. Orange = an AI some player is subscribed to.\n\
         Lines = the broker's real subscriptions, as each player reports them.\n",
        sim.ais.len(),
        sim.players.len()
    );
    let mut ids: Vec<_> = sim.players.keys().copied().collect();
    ids.sort_unstable();
    for id in ids {
        let _ = writeln!(s, "player {}: {} topics", id.0, sim.players[&id].seen.len());
    }
    text.0 = s;
}
