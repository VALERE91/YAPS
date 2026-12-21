//! Windowed player: third person, Kenney models. The own player is predicted from local
//! inputs and reconciled with the server's acknowledged state; everyone else is interpolated
//! [`INTERP_TICKS`] behind the newest state.
//!
//! Everything drawn arrived through relevancy: players beyond [`RADIUS`] are not replicated
//! at all, and health bars exist only within [`LIFE_RADIUS`] (level of detail). F turns the
//! fog off to show it, R draws both radii.
//!
//! Controls: WASD move, mouse aim (click to capture, Esc to release), click or space to fire,
//! F12 saves a screenshot (`--screenshot <path>`: one after 10 s, for figures).
//!
//! Usage: `arena-client [--transport quic|gns] [--broker addr] [--cert cert.der]`

use std::collections::{HashMap, VecDeque};
use std::f32::consts::{FRAC_PI_2, PI};
use std::fmt::Write;
use std::time::Duration;

use arena_3d::{
    ARENA, INTERP_TICKS, Input, Kill, LIFE_RADIUS, Life, Obstacle, Prop, RADIUS, Shot, Spawn,
    State, TICK_HZ, TopicKind, arena, arg, client_config, forward, step,
};
use bevy::input::mouse::AccumulatedMouseMotion;
use bevy::pbr::{DistanceFog, FogFalloff};
use bevy::prelude::*;
use bevy::render::view::screenshot::{Screenshot, save_to_disk};
use bevy::window::{CursorGrabMode, CursorOptions, PrimaryWindow};
use bevy::world_serialization::{WorldAssetRoot, WorldInstanceReady};
use pubsub_client::{ClientEvent, ClientId, Role, SyncClient, TopicAlias};

const SKY: Color = Color::srgb(0.62, 0.78, 0.93);
const CHARACTER: &str = "mini-arena/character-soldier.glb";
const BLASTER: &str = "blaster-kit/blaster-a.glb";
const BONES: [&str; 7] = [
    "root",
    "torso",
    "head",
    "arm-left",
    "arm-right",
    "leg-left",
    "leg-right",
];
/// The soldier model is 0.84 m tall.
const CHARACTER_SCALE: f32 = 2.0;
/// Shots and health bars are drawn at this height.
const CHEST: f32 = 1.2;
/// Seconds a tracer stays visible.
const TRACER: f32 = 0.12;
/// Kill feed lines stay this long, seconds.
const FEED: f32 = 6.0;

#[derive(Resource)]
struct Net(SyncClient);

/// What we know about a player, own included.
#[derive(Default)]
struct Player {
    /// Recent states, oldest first.
    snaps: VecDeque<State>,
    /// Only within the health radius.
    life: Option<Life>,
    spawn: Option<Spawn>,
    entity: Option<Entity>,
}

#[derive(Resource)]
struct Game {
    me: ClientId,
    map: Vec<Obstacle>,
    topics: HashMap<TopicAlias, TopicKind>,
    input: Option<TopicAlias>,
    players: HashMap<ClientId, Player>,
    seq: u32,
    /// Inputs sent and not yet acknowledged by the server.
    history: VecDeque<Input>,
    predicted: Option<Vec2>,
    /// Visual offset left by a misprediction, decays to zero.
    correction: Vec2,
    yaw: f32,
    moving: bool,
    /// Estimated current server tick, advanced locally between states.
    server_tick: f64,
    newest_tick: u32,
    tracers: Vec<(Shot, f32)>,
    feed: VecDeque<(Kill, f32)>,
    discovered: u64,
    lost: u64,
    fog: bool,
    radii: bool,
    events: Vec<ClientEvent>,
}

#[derive(Resource)]
struct Anims {
    graph: Handle<AnimationGraph>,
    idle: AnimationNodeIndex,
    walk: AnimationNodeIndex,
    die: AnimationNodeIndex,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Pose {
    Idle,
    Walk,
    Dead,
}

#[derive(Component)]
struct Avatar {
    id: ClientId,
    /// The scene's animation player, once spawned.
    animator: Option<Entity>,
    pose: Option<Pose>,
}

/// A character's bones and their rest pose. Clips only key some bones (idle: the arms; die
/// also rotates the root to lie down), so each frame starts from rest, or the last clip's pose
/// sticks on the bones the next one ignores (a respawned player stayed lying down).
#[derive(Component)]
struct Bones(Vec<(Entity, Transform)>);

#[derive(Component)]
struct Hud;

fn main() {
    let net = SyncClient::connect(client_config(Role::Player), 1)
        .expect("connecting to the broker (is it running?)");
    let me = net.id();
    App::new()
        .add_plugins(
            DefaultPlugins
                .set(WindowPlugin {
                    primary_window: Some(Window {
                        title: format!("pubsub arena: P{}", me.0),
                        resolution: (1280, 720).into(),
                        ..default()
                    }),
                    ..default()
                })
                // Found wherever the binary runs from.
                .set(AssetPlugin {
                    file_path: concat!(env!("CARGO_MANIFEST_DIR"), "/assets").into(),
                    ..default()
                }),
        )
        .insert_resource(Time::<Fixed>::from_hz(TICK_HZ))
        .insert_resource(ClearColor(SKY))
        .insert_resource(GlobalAmbientLight {
            color: Color::WHITE,
            brightness: 600.0,
            ..default()
        })
        .insert_resource(Net(net))
        .insert_resource(Game {
            me,
            map: arena(),
            topics: HashMap::new(),
            input: None,
            players: HashMap::new(),
            seq: 0,
            history: VecDeque::new(),
            predicted: None,
            correction: Vec2::ZERO,
            yaw: 0.0,
            moving: false,
            server_tick: 0.0,
            newest_tick: 0,
            tracers: Vec::new(),
            feed: VecDeque::new(),
            discovered: 0,
            lost: 0,
            fog: true,
            radii: false,
            events: Vec::new(),
        })
        .add_systems(Startup, setup)
        .add_systems(
            Update,
            (
                (controls, network, place, follow, rest_pose, animate).chain(),
                draw,
                hud,
                screenshot,
            ),
        )
        .add_systems(FixedUpdate, send_input)
        .run();
}

fn setup(
    mut commands: Commands,
    assets: Res<AssetServer>,
    mut meshes: ResMut<Assets<Mesh>>,
    mut materials: ResMut<Assets<StandardMaterial>>,
    mut graphs: ResMut<Assets<AnimationGraph>>,
    game: Res<Game>,
) {
    commands.spawn((
        Camera3d::default(),
        Transform::from_xyz(0.0, 30.0, 30.0).looking_at(Vec3::ZERO, Vec3::Y),
        fog(),
    ));
    commands.spawn((
        DirectionalLight {
            illuminance: 9000.0,
            shadow_maps_enabled: true,
            ..default()
        },
        Transform::from_xyz(30.0, 60.0, 20.0).looking_at(Vec3::ZERO, Vec3::Y),
    ));
    commands.spawn((
        Mesh3d(meshes.add(Plane3d::default().mesh().size(ARENA + 8.0, ARENA + 8.0))),
        MeshMaterial3d(materials.add(StandardMaterial {
            base_color: Color::srgb(0.55, 0.72, 0.42),
            perceptual_roughness: 1.0,
            ..default()
        })),
    ));
    for o in &game.map {
        let (path, scale) = match o.prop {
            Prop::Border => ("mini-arena/wall.glb", Vec3::new(4.0, 3.0, 3.0)),
            Prop::Wall => ("mini-arena/wall.glb", Vec3::splat(3.0)),
            Prop::Column => ("mini-arena/column.glb", Vec3::new(3.0, 4.0, 3.0)),
            Prop::Crate => ("blaster-kit/crate-wide.glb", Vec3::splat(4.0)),
            Prop::Tree => ("mini-arena/tree.glb", Vec3::splat(2.5)),
            Prop::Statue => ("mini-arena/statue.glb", Vec3::splat(3.0)),
        };
        let yaw = if o.turned { FRAC_PI_2 } else { 0.0 };
        commands.spawn((
            WorldAssetRoot(assets.load(GltfAssetLabel::Scene(0).from_asset(path))),
            Transform::from_xyz(o.at.x, 0.0, o.at.y)
                .with_rotation(Quat::from_rotation_y(yaw))
                .with_scale(scale),
        ));
    }
    // holding-right, walk, die (clip order in the glTF file).
    let clips = [13, 2, 9].map(|i| assets.load(GltfAssetLabel::Animation(i).from_asset(CHARACTER)));
    let (graph, nodes) = AnimationGraph::from_clips(clips);
    commands.insert_resource(Anims {
        graph: graphs.add(graph),
        idle: nodes[0],
        walk: nodes[1],
        die: nodes[2],
    });
    commands.spawn((
        Hud,
        Text::new(""),
        TextFont::from_font_size(15.0),
        TextShadow::default(),
        Node {
            position_type: PositionType::Absolute,
            top: Val::Px(10.0),
            left: Val::Px(10.0),
            ..default()
        },
    ));
}

fn fog() -> DistanceFog {
    // Fades out just inside the relevancy radius, so players appear out of the haze.
    DistanceFog {
        color: SKY,
        falloff: FogFalloff::Linear {
            start: RADIUS * 0.55,
            end: RADIUS + 4.0,
        },
        ..default()
    }
}

fn controls(
    keys: Res<ButtonInput<KeyCode>>,
    mouse: Res<ButtonInput<MouseButton>>,
    motion: Res<AccumulatedMouseMotion>,
    mut cursor: Single<&mut CursorOptions, With<PrimaryWindow>>,
    camera: Single<Entity, With<Camera3d>>,
    mut game: ResMut<Game>,
    mut commands: Commands,
) {
    let grabbed = cursor.grab_mode != CursorGrabMode::None;
    if mouse.just_pressed(MouseButton::Left) && !grabbed {
        cursor.grab_mode = CursorGrabMode::Locked;
        cursor.visible = false;
    }
    if keys.just_pressed(KeyCode::Escape) {
        cursor.grab_mode = CursorGrabMode::None;
        cursor.visible = true;
    }
    if grabbed {
        game.yaw -= motion.delta.x * 0.003;
    }
    // Keyboard turning too, for trackpads.
    let turn = f32::from(i8::from(keys.pressed(KeyCode::KeyQ)))
        - f32::from(i8::from(keys.pressed(KeyCode::KeyE)));
    game.yaw += turn * 0.04;
    if keys.just_pressed(KeyCode::KeyF) {
        game.fog = !game.fog;
        if game.fog {
            commands.entity(*camera).insert(fog());
        } else {
            commands.entity(*camera).remove::<DistanceFog>();
        }
    }
    if keys.just_pressed(KeyCode::KeyR) {
        game.radii = !game.radii;
    }
}

fn send_input(
    keys: Res<ButtonInput<KeyCode>>,
    mouse: Res<ButtonInput<MouseButton>>,
    cursor: Single<&CursorOptions, With<PrimaryWindow>>,
    net: Res<Net>,
    mut game: ResMut<Game>,
) {
    let Some(topic) = game.input else { return };
    let key = |k: KeyCode| f32::from(i8::from(keys.pressed(k)));
    let mv = Vec2::new(
        key(KeyCode::KeyD) - key(KeyCode::KeyA),
        key(KeyCode::KeyW) - key(KeyCode::KeyS),
    );
    let fire = keys.pressed(KeyCode::Space)
        || (cursor.grab_mode != CursorGrabMode::None && mouse.pressed(MouseButton::Left));
    game.seq += 1;
    let input = Input {
        seq: game.seq,
        mv,
        yaw: game.yaw,
        fire,
    }
    .quantized();
    let _ = net.0.publish(topic, input.encode());
    game.history.push_back(input);
    if game.history.len() > 120 {
        game.history.pop_front();
    }
    let dead = game
        .players
        .get(&game.me)
        .and_then(|p| p.snaps.back())
        .is_some_and(|s| s.dead);
    if let Some(p) = game.predicted
        && !dead
    {
        let to = step(&game.map, p, input.mv, input.yaw);
        game.moving = to.distance_squared(p) > 1e-6;
        game.predicted = Some(to);
    }
}

fn network(
    time: Res<Time>,
    mut net: ResMut<Net>,
    mut game: ResMut<Game>,
    mut commands: Commands,
    assets: Res<AssetServer>,
    mut exit: MessageWriter<AppExit>,
) {
    let now = time.elapsed_secs();
    let g = &mut *game;
    g.events.clear();
    net.0.poll_events(&mut g.events);
    for e in std::mem::take(&mut g.events)
        .into_iter()
        .flat_map(arena_3d::unpack)
    {
        match e {
            ClientEvent::TopicDiscovered { topic, name, .. } => {
                g.discovered += 1;
                if let Some(k) = TopicKind::parse(name.as_str()) {
                    if k == TopicKind::Input(g.me) {
                        g.input = Some(topic);
                    }
                    g.topics.insert(topic, k);
                }
            }
            ClientEvent::TopicLost { topic } => {
                g.lost += 1;
                match g.topics.remove(&topic) {
                    Some(TopicKind::Root(id)) => {
                        if let Some(e) = g.players.remove(&id).and_then(|p| p.entity) {
                            commands.entity(e).despawn();
                        }
                    }
                    Some(TopicKind::Life(id)) => {
                        if let Some(p) = g.players.get_mut(&id) {
                            p.life = None;
                        }
                    }
                    _ => {}
                }
            }
            ClientEvent::Message(m) => match g.topics.get(&m.topic).copied() {
                Some(TopicKind::State(id)) => {
                    if let Some(s) = State::decode(&m.payload) {
                        on_state(g, id, s, &mut commands, &assets);
                    }
                }
                Some(TopicKind::Life(id)) => {
                    g.players.entry(id).or_default().life = Life::decode(&m.payload);
                }
                Some(TopicKind::Root(id) | TopicKind::Spawn(id)) => {
                    g.players.entry(id).or_default().spawn = Spawn::decode(&m.payload);
                }
                Some(TopicKind::Shot(_)) => {
                    // Retained shots replay on discovery: keep only fresh ones.
                    if let Some(s) = Shot::decode(&m.payload)
                        && s.tick + 10 >= g.newest_tick
                    {
                        g.tracers.push((s, now));
                    }
                }
                Some(TopicKind::Feed) => {
                    if let Some(k) = Kill::decode(&m.payload) {
                        g.feed.push_back((k, now));
                    }
                }
                _ => {}
            },
            ClientEvent::Disconnected { reason, .. } => {
                error!("broker connection lost: {reason}");
                exit.write(AppExit::error());
            }
            _ => {}
        }
    }
    g.tracers.retain(|(_, at)| now - at < TRACER);
    while g.feed.front().is_some_and(|(_, at)| now - at > FEED) {
        g.feed.pop_front();
    }
    // Advance the server clock estimate; pull it toward the newest tick seen.
    g.server_tick += f64::from(time.delta_secs()) * TICK_HZ;
    let newest = f64::from(g.newest_tick);
    if (newest - g.server_tick).abs() > 5.0 {
        g.server_tick = newest;
    } else {
        g.server_tick += (newest - g.server_tick) * 0.05;
    }
}

fn on_state(g: &mut Game, id: ClientId, s: State, commands: &mut Commands, assets: &AssetServer) {
    g.newest_tick = g.newest_tick.max(s.tick);
    let p = g.players.entry(id).or_default();
    if p.snaps.back().is_some_and(|last| last.tick >= s.tick) {
        return; // datagrams can arrive out of order
    }
    p.snaps.push_back(s);
    if p.snaps.len() > 16 {
        p.snaps.pop_front();
    }
    if p.entity.is_none() {
        let e = commands
            .spawn((
                WorldAssetRoot(assets.load(GltfAssetLabel::Scene(0).from_asset(CHARACTER))),
                Transform::from_xyz(s.pos.x, 0.0, s.pos.y).with_scale(Vec3::splat(CHARACTER_SCALE)),
                Avatar {
                    id,
                    animator: None,
                    pose: None,
                },
            ))
            .observe(on_ready)
            // Model units: the soldier faces +Z, its right is -X, the right arm at x = -0.1 and
            // the shoulders 0.29 high. On the root, not the arm bone: the animated bone's
            // frame turned any offset back inside the body.
            .with_child((
                WorldAssetRoot(assets.load(GltfAssetLabel::Scene(0).from_asset(BLASTER))),
                Transform::from_xyz(-0.2, 0.27, 0.2).with_scale(Vec3::splat(0.5)),
            ))
            .id();
        p.entity = Some(e);
    }
    if id == g.me {
        // Reconcile: the server's state plus the inputs it has not applied yet.
        g.history.retain(|i| i.seq > s.ack);
        let mut at = s.pos;
        if !s.dead {
            for i in &g.history {
                at = step(&g.map, at, i.mv, i.yaw);
            }
        }
        if let Some(old) = g.predicted {
            g.correction += old - at;
        }
        // Teleports (respawn) snap instead of sliding across the map.
        if g.correction.length() > 2.0 {
            g.correction = Vec2::ZERO;
        }
        g.predicted = Some(at);
    }
}

/// Gives a freshly spawned character its animation graph.
fn on_ready(
    ready: On<WorldInstanceReady>,
    children: Query<&Children>,
    nodes: Query<(Has<AnimationPlayer>, Option<&Name>, &Transform)>,
    mut avatars: Query<&mut Avatar>,
    anims: Res<Anims>,
    mut commands: Commands,
) {
    let root = ready.entity;
    let mut bones = Vec::new();
    for e in children.iter_descendants(root) {
        let Ok((animator, name, t)) = nodes.get(e) else {
            continue;
        };
        if name.is_some_and(|n| BONES.contains(&n.as_str())) {
            bones.push((e, *t));
        }
        if animator {
            commands.entity(e).insert((
                AnimationGraphHandle(anims.graph.clone()),
                AnimationTransitions::new(),
            ));
            if let Ok(mut a) = avatars.get_mut(root) {
                a.animator = Some(e);
            }
        }
    }
    commands.entity(root).insert(Bones(bones));
}

/// Positions every avatar: own at the predicted position, others interpolated.
fn place(time: Res<Time>, mut game: ResMut<Game>, mut avatars: Query<(&Avatar, &mut Transform)>) {
    let g = &mut *game;
    g.correction *= (-10.0 * time.delta_secs()).exp();
    let render_tick = g.server_tick - INTERP_TICKS;
    for (a, mut t) in &mut avatars {
        let (pos, yaw) = if a.id == g.me {
            let Some(p) = g.predicted else { continue };
            (p + g.correction, g.yaw)
        } else {
            let Some(p) = g.players.get(&a.id) else {
                continue;
            };
            let Some(s) = interpolate(&p.snaps, render_tick) else {
                continue;
            };
            s
        };
        t.translation = Vec3::new(pos.x, 0.0, pos.y);
        // The model faces +Z; yaw 0 faces -Z.
        t.rotation = Quat::from_rotation_y(yaw + PI);
    }
}

/// Position and yaw at `tick`, between the two states around it (held at the ends).
fn interpolate(snaps: &VecDeque<State>, tick: f64) -> Option<(Vec2, f32)> {
    let last = snaps.back()?;
    let Some(i) = snaps.iter().position(|s| f64::from(s.tick) > tick) else {
        return Some((last.pos, last.yaw));
    };
    let b = snaps[i];
    let Some(a) = i.checked_sub(1).map(|j| snaps[j]) else {
        return Some((b.pos, b.yaw));
    };
    #[allow(clippy::cast_possible_truncation)]
    let k = ((tick - f64::from(a.tick)) / f64::from(b.tick - a.tick)) as f32;
    if a.pos.distance(b.pos) > 3.0 {
        return Some((b.pos, b.yaw)); // respawned
    }
    let dyaw = (b.yaw - a.yaw + PI).rem_euclid(2.0 * PI) - PI;
    Some((a.pos.lerp(b.pos, k), a.yaw + dyaw * k))
}

fn follow(game: Res<Game>, mut camera: Single<&mut Transform, With<Camera3d>>) {
    let Some(p) = game.predicted else { return };
    let p = p + game.correction;
    let f = forward(game.yaw);
    let (f3, right) = (Vec3::new(f.x, 0.0, f.y), Vec3::new(-f.y, 0.0, f.x));
    let target = Vec3::new(p.x, 1.6, p.y);
    camera.translation = target - f3 * 6.0 + Vec3::Y * 2.2 + right * 0.9;
    camera.look_at(target + f3 * 6.0 + right * 0.9, Vec3::Y);
}

fn animate(
    game: Res<Game>,
    anims: Res<Anims>,
    mut avatars: Query<&mut Avatar>,
    mut players: Query<(&mut AnimationPlayer, &mut AnimationTransitions)>,
) {
    for mut a in &mut avatars {
        let Some(animator) = a.animator else { continue };
        let last = game.players.get(&a.id).and_then(|p| p.snaps.back());
        let pose = match last {
            Some(s) if s.dead => Pose::Dead,
            _ if a.id == game.me && game.moving => Pose::Walk,
            Some(s) if a.id != game.me && s.moving => Pose::Walk,
            _ => Pose::Idle,
        };
        if a.pose == Some(pose) {
            continue;
        }
        let Ok((mut player, mut transitions)) = players.get_mut(animator) else {
            continue;
        };
        let (node, repeat) = match pose {
            Pose::Idle => (anims.idle, true),
            Pose::Walk => (anims.walk, true),
            Pose::Dead => (anims.die, false),
        };
        let active = transitions.play(&mut player, node, Duration::from_millis(150));
        if repeat {
            active.repeat();
        }
        a.pose = Some(pose);
    }
}

/// Runs before the animation systems (`PostUpdate`), which then pose what their clips key.
fn rest_pose(bones: Query<&Bones>, mut transforms: Query<&mut Transform, Without<Avatar>>) {
    for b in &bones {
        for (e, rest) in &b.0 {
            if let Ok(mut t) = transforms.get_mut(*e) {
                *t = *rest;
            }
        }
    }
}

fn hue(game: &Game, id: ClientId) -> Color {
    let h = game
        .players
        .get(&id)
        .and_then(|p| p.spawn.as_ref())
        .map_or(0, |s| s.hue);
    Color::hsl(f32::from(h), 0.9, 0.55)
}

fn draw(
    game: Res<Game>,
    avatars: Query<(&Avatar, &Transform)>,
    camera: Single<&Transform, With<Camera3d>>,
    mut gizmos: Gizmos,
) {
    let grid = Color::srgba(0.0, 0.0, 0.0, 0.08);
    let h = ARENA / 2.0;
    let mut v = -h;
    while v <= h {
        gizmos.line(Vec3::new(v, 0.01, -h), Vec3::new(v, 0.01, h), grid);
        gizmos.line(Vec3::new(-h, 0.01, v), Vec3::new(h, 0.01, v), grid);
        v += 4.0;
    }
    let flat = |at: Vec3| Isometry3d::new(at, Quat::from_rotation_x(FRAC_PI_2));
    let right = camera.right().as_vec3();
    for (a, t) in &avatars {
        let base = t.translation + Vec3::Y * 0.03;
        gizmos.circle(flat(base), 0.6, hue(&game, a.id));
        if a.id == game.me {
            if game.radii {
                gizmos.circle(flat(base), RADIUS, Color::srgb(0.2, 0.5, 1.0));
                gizmos.circle(flat(base), LIFE_RADIUS, Color::srgb(1.0, 0.3, 0.3));
            }
            continue;
        }
        // Health bars only where relevancy delivers health (level of detail).
        if let Some(life) = game.players.get(&a.id).and_then(|p| p.life) {
            let mid = t.translation + Vec3::Y * 2.1;
            let (left, end) = (mid - right * 0.5, mid + right * 0.5);
            gizmos.line(left, end, Color::srgb(0.3, 0.0, 0.0));
            let full = left.lerp(end, f32::from(life.hp) / 100.0);
            for dy in [0.0, 0.03, 0.06] {
                let up = Vec3::Y * dy;
                gizmos.line(left + up, full + up, Color::srgb(0.2, 1.0, 0.3));
            }
        }
    }
    for (s, _) in &game.tracers {
        let c = if s.hit {
            Color::srgb(1.0, 0.25, 0.2)
        } else {
            Color::srgb(1.0, 0.9, 0.3)
        };
        gizmos.line(
            Vec3::new(s.from.x, CHEST, s.from.y),
            Vec3::new(s.to.x, CHEST, s.to.y),
            c,
        );
    }
}

fn hud(game: Res<Game>, net: Res<Net>, mut text: Single<&mut Text, With<Hud>>) {
    let me = game.players.get(&game.me);
    let life = me.and_then(|p| p.life).unwrap_or_default();
    let others = game
        .players
        .iter()
        .filter(|(id, p)| **id != game.me && !p.snaps.is_empty());
    let (seen, with_life) = others.fold((0, 0), |(n, l), (_, p)| {
        (n + 1, l + usize::from(p.life.is_some()))
    });
    let rtt = net.0.stats().map_or_else(
        || "n/a (GNS)".into(),
        |s| format!("{:.1} ms", s.path.rtt.as_secs_f64() * 1000.0),
    );
    let mut s = format!(
        "P{}   HP {}   kills {}   deaths {}\n\
         replicated players: {seen} (health known: {with_life})   topics: {}   \
         discovered {}  lost {}   RTT {rtt}\n\
         WASD move, mouse aim (click to capture), click/space fire, Q/E turn, \
         F fog {}, R radii\n",
        game.me.0,
        life.hp,
        life.kills,
        life.deaths,
        game.topics.len(),
        game.discovered,
        game.lost,
        if game.fog { "on" } else { "off" },
    );
    for (k, _) in &game.feed {
        let _ = writeln!(s, "P{} eliminated P{}", k.killer.0, k.victim.0);
    }
    text.0 = s;
}

/// F12, or `--screenshot <path>` once after 10 s.
fn screenshot(
    time: Res<Time>,
    keys: Res<ButtonInput<KeyCode>>,
    mut done: Local<bool>,
    mut commands: Commands,
) {
    let path = if keys.just_pressed(KeyCode::F12) {
        format!("arena-{}.png", time.elapsed().as_millis())
    } else if !*done
        && time.elapsed_secs() > 10.0
        && let Some(p) = arg("--screenshot")
    {
        *done = true;
        p
    } else {
        return;
    };
    commands
        .spawn(Screenshot::primary_window())
        .observe(save_to_disk(path));
}
