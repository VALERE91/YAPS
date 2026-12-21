//! Player client: draws only the topics the broker subscribed it to.
//!
//! Relevancy is the only reason anything appears here: a green ring marks a topic just
//! discovered, a red ring one just lost. Move with WASD / arrows, or pass `--bot` to wander.
//!
//! Usage: `game-client [--bot] [--broker 127.0.0.1:4433] [--cert cert.der] [--screenshot out.png]`

use std::collections::HashMap;

use bevy::camera::ScalingMode;
use bevy::prelude::*;
use bevy_demo::{LEAVE_K, RADIUS, Rng, TICK_HZ, WORLD, client_config, decode_pos, encode_aliases};
use pubsub_client::{ClientEvent, ClientId, Role, SyncClient, TopicAlias};

/// How long the discover / lose rings stay visible, seconds.
const FLASH: f32 = 0.6;

#[derive(Resource)]
struct Net(SyncClient);

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Ai,
    Player(ClientId),
    Me,
}

struct Remote {
    kind: Kind,
    /// Latest received position.
    target: Option<Vec2>,
    /// Smoothed, drawn position.
    shown: Option<Vec2>,
    discovered_at: f32,
}

struct Bot {
    rng: Rng,
    dir: Vec2,
    turn_at: f32,
}

#[derive(Resource)]
struct View {
    me: ClientId,
    input: Option<TopicAlias>,
    seen_topic: Option<TopicAlias>,
    remotes: HashMap<TopicAlias, Remote>,
    /// Where and when topics were lost, for the fade-out ring.
    ghosts: Vec<(Vec2, f32)>,
    seen_dirty: bool,
    discovered: u64,
    lost: u64,
    bot: Option<Bot>,
    events: Vec<ClientEvent>,
}

impl View {
    fn my_pos(&self) -> Option<Vec2> {
        self.remotes
            .values()
            .find(|r| r.kind == Kind::Me)
            .and_then(|r| r.shown)
    }
}

fn main() {
    let net = SyncClient::connect(client_config(Role::Player), 1)
        .expect("connecting to the broker (is it running?)");
    let me = net.id();
    let bot = flag_bot().then(|| Bot {
        rng: Rng::new(u64::from(me.0) * 0x9e37_79b9),
        dir: Vec2::ZERO,
        turn_at: 0.0,
    });
    let title = format!(
        "pubsub demo: player {}{}",
        me.0,
        if bot.is_some() { " (bot)" } else { "" }
    );
    App::new()
        .add_plugins(DefaultPlugins.set(WindowPlugin {
            primary_window: Some(Window {
                title,
                resolution: (640, 640).into(),
                ..default()
            }),
            ..default()
        }))
        .insert_resource(Time::<Fixed>::from_hz(TICK_HZ))
        .insert_resource(ClearColor(Color::srgb(0.05, 0.06, 0.08)))
        .insert_resource(Net(net))
        .insert_resource(View {
            me,
            input: None,
            seen_topic: None,
            remotes: HashMap::new(),
            ghosts: Vec::new(),
            seen_dirty: false,
            discovered: 0,
            lost: 0,
            bot,
            events: Vec::new(),
        })
        .add_systems(Startup, setup)
        .add_systems(
            Update,
            (
                network,
                (smooth, follow, draw, hud).chain(),
                bevy_demo::screenshot,
            ),
        )
        .add_systems(FixedUpdate, send_input)
        .run();
}

fn flag_bot() -> bool {
    bevy_demo::flag("--bot")
}

fn setup(mut commands: Commands) {
    commands.spawn((
        Camera2d,
        Projection::Orthographic(OrthographicProjection {
            // Show well past the radius, so it is visible that nothing beyond it is drawn.
            scaling_mode: ScalingMode::AutoMin {
                min_width: RADIUS * 3.6,
                min_height: RADIUS * 3.6,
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

fn network(
    time: Res<Time>,
    mut net: ResMut<Net>,
    mut view: ResMut<View>,
    mut exit: MessageWriter<AppExit>,
) {
    let now = time.elapsed_secs();
    let view = &mut *view;
    view.events.clear();
    net.0.poll_events(&mut view.events);
    let me = view.me.0.to_string();
    for event in view.events.drain(..) {
        match event {
            ClientEvent::TopicDiscovered { topic, name, .. } => {
                let (prefix, id) = name.as_str().split_once('/').unwrap_or_default();
                let kind = match prefix {
                    "input" if id == me => {
                        view.input = Some(topic);
                        continue;
                    }
                    "seen" if id == me => {
                        view.seen_topic = Some(topic);
                        view.seen_dirty = true;
                        continue;
                    }
                    "ai" => Kind::Ai,
                    "player" if id == me => Kind::Me,
                    "player" => Kind::Player(ClientId(id.parse().unwrap_or_default())),
                    _ => continue,
                };
                view.remotes.insert(
                    topic,
                    Remote {
                        kind,
                        target: None,
                        shown: None,
                        discovered_at: now,
                    },
                );
                view.discovered += 1;
                view.seen_dirty = true;
            }
            ClientEvent::TopicLost { topic } => {
                if let Some(r) = view.remotes.remove(&topic) {
                    if let Some(p) = r.shown {
                        view.ghosts.push((p, now));
                    }
                    view.lost += 1;
                    view.seen_dirty = true;
                }
            }
            ClientEvent::Message(m) => {
                if let (Some(r), Some((x, y))) =
                    (view.remotes.get_mut(&m.topic), decode_pos(&m.payload))
                {
                    r.target = Some(Vec2::new(x, y));
                }
            }
            ClientEvent::Disconnected { reason, .. } => {
                error!("broker connection lost: {reason}");
                exit.write(AppExit::error());
            }
            _ => {}
        }
    }
    // Report our subscriptions to the god view whenever they change.
    if view.seen_dirty
        && let Some(seen) = view.seen_topic
    {
        let payload = encode_aliases(view.remotes.keys().copied());
        view.seen_dirty = net.0.publish(seen, payload).is_err();
    }
}

fn send_input(
    time: Res<Time>,
    keys: Res<ButtonInput<KeyCode>>,
    net: Res<Net>,
    mut view: ResMut<View>,
) {
    let now = time.elapsed_secs();
    let my_pos = view.my_pos();
    let dir = if let Some(bot) = &mut view.bot {
        if now >= bot.turn_at {
            // Head back toward the middle when close to an edge, else pick a random heading.
            let edge = my_pos.is_some_and(|p| p.abs().max_element() > WORLD * 0.42);
            bot.dir = match my_pos {
                Some(p) if edge => -p.normalize_or_zero(),
                _ => Vec2::from_angle(bot.rng.range(0.0, std::f32::consts::TAU)),
            };
            bot.turn_at = now + bot.rng.range(1.5, 4.0);
        }
        bot.dir
    } else {
        let key = |a: KeyCode, b: KeyCode| keys.pressed(a) || keys.pressed(b);
        Vec2::new(
            f32::from(i8::from(key(KeyCode::KeyD, KeyCode::ArrowRight)))
                - f32::from(i8::from(key(KeyCode::KeyA, KeyCode::ArrowLeft))),
            f32::from(i8::from(key(KeyCode::KeyW, KeyCode::ArrowUp)))
                - f32::from(i8::from(key(KeyCode::KeyS, KeyCode::ArrowDown))),
        )
    };
    if let Some(input) = view.input {
        // Scale to i8 so diagonal bot headings keep their angle; the server normalizes.
        #[allow(clippy::cast_possible_truncation)]
        let q = |v: f32| (v * 127.0).round() as i8;
        let _ = net.0.publish(
            input,
            vec![q(dir.x).cast_unsigned(), q(dir.y).cast_unsigned()],
        );
    }
}

fn smooth(time: Res<Time>, mut view: ResMut<View>) {
    let k = 1.0 - (-15.0 * time.delta_secs()).exp();
    for r in view.remotes.values_mut() {
        r.shown = match (r.shown, r.target) {
            (Some(s), Some(t)) => Some(s.lerp(t, k)),
            (None, t) => t,
            (s, None) => s,
        };
    }
    let now = time.elapsed_secs();
    view.ghosts.retain(|(_, at)| now - at < FLASH);
}

fn follow(view: Res<View>, mut camera: Single<&mut Transform, With<Camera2d>>) {
    if let Some(p) = view.my_pos() {
        camera.translation = p.extend(camera.translation.z);
    }
}

fn draw(time: Res<Time>, view: Res<View>, mut gizmos: Gizmos) {
    let now = time.elapsed_secs();
    // Map edge and a coarse grid, so motion is visible even with nothing around.
    let grid = Color::srgb(0.13, 0.14, 0.17);
    let half = WORLD / 2.0;
    let mut v = -half;
    while v <= half {
        gizmos.line_2d(Vec2::new(v, -half), Vec2::new(v, half), grid);
        gizmos.line_2d(Vec2::new(-half, v), Vec2::new(half, v), grid);
        v += RADIUS / 2.0;
    }
    gizmos.rect_2d(Vec2::ZERO, Vec2::splat(WORLD), Color::srgb(0.4, 0.4, 0.45));
    if let Some(p) = view.my_pos() {
        gizmos.circle_2d(p, RADIUS, Color::srgba(0.4, 0.8, 1.0, 0.5));
        gizmos.circle_2d(p, RADIUS * LEAVE_K, Color::srgba(0.4, 0.8, 1.0, 0.15));
    }
    for r in view.remotes.values() {
        let Some(p) = r.shown else { continue };
        let (size, color) = match r.kind {
            Kind::Ai => (6.0, Color::srgb(1.0, 0.6, 0.2)),
            Kind::Player(id) =>
            {
                #[allow(clippy::cast_precision_loss)]
                (11.0, Color::hsl((id.0 * 67 % 360) as f32, 0.85, 0.6))
            }
            Kind::Me => (13.0, Color::WHITE),
        };
        gizmos.circle_2d(p, size, color);
        let age = now - r.discovered_at;
        if age < FLASH {
            let t = age / FLASH;
            gizmos.circle_2d(p, size + 30.0 * t, Color::srgba(0.3, 1.0, 0.4, 1.0 - t));
        }
    }
    for &(p, at) in &view.ghosts {
        let t = (now - at) / FLASH;
        gizmos.circle_2d(p, 6.0 + 24.0 * t, Color::srgba(1.0, 0.25, 0.25, 1.0 - t));
    }
}

fn hud(view: Res<View>, mut text: Single<&mut Text>) {
    let ais = view.remotes.values().filter(|r| r.kind == Kind::Ai).count();
    let players = view
        .remotes
        .values()
        .filter(|r| matches!(r.kind, Kind::Player(_)))
        .count();
    text.0 = format!(
        "player {}{}  |  subscribed: {ais} AIs, {players} other players\n\
         discovered {}  lost {}  (green = discovered, red = lost)\n\
         Only topics relevancy subscribed us to are drawn.{}",
        view.me.0,
        if view.bot.is_some() { " (bot)" } else { "" },
        view.discovered,
        view.lost,
        if view.bot.is_some() {
            ""
        } else {
            "  WASD to move."
        },
    );
}
