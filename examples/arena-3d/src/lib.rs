//! Shared rules of the arena: map, movement, shooting, topic names and payloads. The server
//! simulates with them, the windowed client predicts its own player with the same code, and
//! bots aim with the same line-of-sight test.
//!
//! Topics (all created by the game server; `{id}` is the player's client id):
//! - `P{id}`: the player's root, placed in the world with radius [`RADIUS`]. Reliable,
//!   retained: [`Spawn`] info. Every topic below inherits its position.
//! - `P{id}/T`: unreliable, 30 Hz [`State`] (position, yaw, last applied input).
//! - `P{id}/Life`: reliable, retained [`Life`], level of detail: only within [`LIFE_RADIUS`].
//! - `P{id}/Shot`: reliable [`Shot`] events (tracers).
//! - `input/{id}`: unreliable [`Input`], player -> server.
//! - `game/feed`: reliable kill feed ([`Kill`]), every player.
//!
//! With `arena-server --objects` each player is a pubsub object of type [`player_type`]
//! instead: the root carries no value, [`Spawn`] moves to `P{id}/Spawn`, and every update
//! (spawn and health together, a state, a shot) is one atomic object update. `Life` keeps
//! its 12 m level of detail as the type's second level. Clients handle both modes.

use std::net::SocketAddr;

pub use bevy::math::Vec2;
use pubsub_client::{
    CertificateDer, ClientConfig, ClientEvent, ClientId, Message, ObjectField, ObjectType,
    Position, Reliability, Role, TopicName, WorldPlacement,
};

/// Square arena edge, centered on the origin (meters).
pub const ARENA: f32 = 100.0;
/// Relevancy radius of a player and everything under it.
pub const RADIUS: f32 = 30.0;
/// Health is replicated only this close (level of detail).
pub const LIFE_RADIUS: f32 = 12.0;
/// Simulation and publish rate.
pub const TICK_HZ: f64 = 30.0;
/// Seconds per tick.
pub const DT: f32 = 1.0 / 30.0;
/// Run speed, m/s.
pub const SPEED: f32 = 6.0;
/// Player collision radius.
pub const BODY: f32 = 0.4;
/// Hit radius around a player for shots.
pub const HIT: f32 = 0.5;
/// Hitscan range.
pub const RANGE: f32 = 40.0;
/// Seconds between shots.
pub const COOLDOWN: f32 = 0.25;
/// Damage per hit (out of 100).
pub const DAMAGE: u8 = 20;
/// Seconds dead before respawning.
pub const RESPAWN: f32 = 3.0;
/// Remote players are drawn this many ticks behind the newest state (~100 ms).
pub const INTERP_TICKS: f64 = 3.0;

/// What a prop looks like; the client maps it to a Kenney model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Prop {
    /// Border wall segment.
    Border,
    /// Short wall.
    Wall,
    /// Tall column.
    Column,
    /// Long crate.
    Crate,
    /// Tree (only the trunk collides).
    Tree,
    /// Center statue.
    Statue,
}

/// A prop and its axis-aligned collision box (XZ plane). `turned`: rotated 90°.
#[derive(Debug, Clone, Copy)]
pub struct Obstacle {
    /// Model.
    pub prop: Prop,
    /// Center.
    pub at: Vec2,
    /// Half extents of the collision box.
    pub half: Vec2,
    /// Rotated a quarter turn (half extents already swapped).
    pub turned: bool,
}

/// The arena: the same on every process (fixed seed).
#[must_use]
pub fn arena() -> Vec<Obstacle> {
    let h = ARENA / 2.0;
    let mut out = Vec::new();
    // Border: 4 m segments, collision handled by clamping to the arena.
    let mut v = -h + 2.0;
    while v < h {
        for (at, turned) in [
            (Vec2::new(v, -h - 1.0), false),
            (Vec2::new(v, h + 1.0), false),
            (Vec2::new(-h - 1.0, v), true),
            (Vec2::new(h + 1.0, v), true),
        ] {
            out.push(Obstacle {
                prop: Prop::Border,
                at,
                half: Vec2::ZERO,
                turned,
            });
        }
        v += 4.0;
    }
    out.push(Obstacle {
        prop: Prop::Statue,
        at: Vec2::ZERO,
        half: Vec2::splat(1.1),
        turned: false,
    });
    let mut rng = Rng::new(0xa2e7a);
    let kinds = [
        (Prop::Wall, Vec2::new(1.5, 0.9)),
        (Prop::Column, Vec2::new(0.9, 0.9)),
        (Prop::Crate, Vec2::new(1.1, 2.4)),
        (Prop::Tree, Vec2::new(0.4, 0.4)),
    ];
    let mut placed = 0;
    while placed < 90 {
        let (prop, half) = kinds[placed % kinds.len()];
        let turned = rng.next_f32() < 0.5;
        let half = if turned {
            Vec2::new(half.y, half.x)
        } else {
            half
        };
        let at = Vec2::new(rng.range(-h + 4.0, h - 4.0), rng.range(-h + 4.0, h - 4.0));
        // Keep 3 m of walkway around every prop.
        let clear = out
            .iter()
            .filter(|o| o.prop != Prop::Border)
            .all(|o| !(o.at - at).abs().cmplt(o.half + half + 3.0).all());
        if clear {
            out.push(Obstacle {
                prop,
                at,
                half,
                turned,
            });
            placed += 1;
        }
    }
    out
}

/// Unit forward vector (XZ) for a yaw; yaw 0 faces -Z, as Bevy's cameras do.
#[must_use]
pub fn forward(yaw: f32) -> Vec2 {
    Vec2::new(-yaw.sin(), -yaw.cos())
}

/// Yaw that faces along `dir`.
#[must_use]
pub fn yaw_of(dir: Vec2) -> f32 {
    (-dir.x).atan2(-dir.y)
}

/// Moves a player one tick: `mv` is (strafe right, forward) in [-1, 1], relative to `yaw`.
#[must_use]
pub fn step(map: &[Obstacle], pos: Vec2, mv: Vec2, yaw: f32) -> Vec2 {
    step_dt(map, pos, mv, yaw, DT)
}

/// [`step`] for a tick of `dt` seconds (servers run at other rates in load tests).
#[must_use]
pub fn step_dt(map: &[Obstacle], pos: Vec2, mv: Vec2, yaw: f32, dt: f32) -> Vec2 {
    let f = forward(yaw);
    let right = Vec2::new(-f.y, f.x);
    let vel = (right * mv.x + f * mv.y).clamp_length_max(1.0) * SPEED;
    let mut p = pos + vel * dt;
    for o in map.iter().filter(|o| o.prop != Prop::Border) {
        let closest = p.clamp(o.at - o.half, o.at + o.half);
        let d = p - closest;
        let len = d.length();
        if len < BODY {
            p = if len > 1e-4 {
                closest + d / len * BODY
            } else {
                // Center inside the box: push out along the shallowest axis.
                let rel = p - o.at;
                let pen = o.half - rel.abs();
                if pen.x < pen.y {
                    Vec2::new(o.at.x + (o.half.x + BODY).copysign(rel.x), p.y)
                } else {
                    Vec2::new(p.x, o.at.y + (o.half.y + BODY).copysign(rel.y))
                }
            };
        }
    }
    let lim = ARENA / 2.0 - BODY;
    p.clamp(Vec2::splat(-lim), Vec2::splat(lim))
}

/// Distance along the ray `from + t * dir` (`dir` unit) to the first obstacle, at most `max`.
#[must_use]
pub fn ray(map: &[Obstacle], from: Vec2, dir: Vec2, max: f32) -> f32 {
    let mut best = max;
    for o in map.iter().filter(|o| o.prop != Prop::Border) {
        // Slab test.
        let inv = dir.recip();
        let a = (o.at - o.half - from) * inv;
        let b = (o.at + o.half - from) * inv;
        let near = a.min(b).max_element();
        let far = a.max(b).min_element();
        if near <= far && far >= 0.0 && near < best {
            best = near.max(0.0);
        }
    }
    best
}

/// Distance along the ray to a circle of radius [`HIT`] at `c`, if it is hit.
#[must_use]
pub fn ray_hits(from: Vec2, dir: Vec2, c: Vec2) -> Option<f32> {
    let t = (c - from).dot(dir);
    let miss2 = (from + dir * t).distance_squared(c);
    (t > 0.0 && miss2 <= HIT * HIT).then(|| t - (HIT * HIT - miss2).sqrt())
}

/// A free spawn point.
#[must_use]
pub fn spawn_point(map: &[Obstacle], rng: &mut Rng) -> Vec2 {
    let h = ARENA / 2.0 - 2.0;
    loop {
        let p = Vec2::new(rng.range(-h, h), rng.range(-h, h));
        if step(map, p, Vec2::ZERO, 0.0) == p {
            return p;
        }
    }
}

/// Broker position for a point of the arena (the XZ plane maps to the broker's x, y).
#[must_use]
pub fn position(p: Vec2) -> Position {
    Position {
        world: 0,
        x: p.x,
        y: p.y,
        z: 0.0,
    }
}

/// The root topic's placement.
#[must_use]
pub fn placement(p: Vec2) -> WorldPlacement {
    placement_r(p, RADIUS)
}

/// The root topic's placement with another relevancy radius (load tests: `--view`).
#[must_use]
pub fn placement_r(p: Vec2, radius: f32) -> WorldPlacement {
    WorldPlacement {
        position: position(p),
        radius,
    }
}

/// What a topic name means to the game.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopicKind {
    /// `P{id}`.
    Root(ClientId),
    /// `P{id}/T`.
    State(ClientId),
    /// `P{id}/Life`.
    Life(ClientId),
    /// `P{id}/Shot`.
    Shot(ClientId),
    /// `P{id}/Spawn` (objects mode; otherwise the spawn is the root's value).
    Spawn(ClientId),
    /// `input/{id}`.
    Input(ClientId),
    /// `game/feed`, or `game/feed/{session}` when one broker hosts several sessions.
    Feed,
}

impl TopicKind {
    /// Parses a topic name.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        if name == "game/feed" || name.starts_with("game/feed/") {
            return Some(Self::Feed);
        }
        if let Some(id) = name.strip_prefix("input/") {
            return Some(Self::Input(ClientId(id.parse().ok()?)));
        }
        let (root, child) = name.split_once('/').unwrap_or((name, ""));
        let id = ClientId(root.strip_prefix('P')?.parse().ok()?);
        Some(match child {
            "" => Self::Root(id),
            "T" => Self::State(id),
            "Life" => Self::Life(id),
            "Shot" => Self::Shot(id),
            "Spawn" => Self::Spawn(id),
            _ => return None,
        })
    }

    /// The topic's name.
    #[must_use]
    pub fn name(self) -> String {
        match self {
            Self::Root(c) => format!("P{}", c.0),
            Self::State(c) => format!("P{}/T", c.0),
            Self::Life(c) => format!("P{}/Life", c.0),
            Self::Shot(c) => format!("P{}/Shot", c.0),
            Self::Spawn(c) => format!("P{}/Spawn", c.0),
            Self::Input(c) => format!("input/{}", c.0),
            Self::Feed => "game/feed".into(),
        }
    }
}

/// A yaw quantized to a u16 turn, as in [`State::encode`].
#[must_use]
pub fn yaw_u16(yaw: f32) -> u16 {
    // Truncation is the quantization.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let q = (yaw.rem_euclid(std::f32::consts::TAU) / std::f32::consts::TAU * 65536.0) as u32;
    #[allow(clippy::cast_possible_truncation)]
    let q = q as u16;
    q
}

/// Decodes [`yaw_u16`].
#[must_use]
pub fn u16_yaw(q: u16) -> f32 {
    f32::from(q) / 65536.0 * std::f32::consts::TAU
}

/// A position as two u16 over the arena (1.5 mm steps), so successive states share more bytes.
pub fn put_pos(b: &mut Vec<u8>, p: Vec2) {
    for v in [p.x, p.y] {
        // In range after the clamp; rounding is the quantization.
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let q = ((v / ARENA + 0.5).clamp(0.0, 1.0) * 65535.0).round() as u16;
        b.extend_from_slice(&q.to_le_bytes());
    }
}

/// Decodes [`put_pos`] at byte `at`.
#[must_use]
pub fn pos_at(b: &[u8], at: usize) -> Option<Vec2> {
    let v = |at| Some(f32::from(u16::from_le_bytes(rd(b, at)?)) / 65535.0 * ARENA - ARENA / 2.0);
    Some(Vec2::new(v(at)?, v(at + 2)?))
}

/// `p` as it comes back from [`put_pos`].
#[must_use]
pub fn quantize_pos(p: Vec2) -> Vec2 {
    let mut b = Vec::with_capacity(4);
    put_pos(&mut b, p);
    pos_at(&b, 0).unwrap_or(p)
}

fn rd<const N: usize>(b: &[u8], at: usize) -> Option<[u8; N]> {
    b.get(at..at + N)?.try_into().ok()
}

fn f32_at(b: &[u8], at: usize) -> Option<f32> {
    Some(f32::from_le_bytes(rd(b, at)?))
}

/// Player input for one tick.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Input {
    /// Sequence number, one per tick.
    pub seq: u32,
    /// Strafe right / forward, each in [-1, 1].
    pub mv: Vec2,
    /// Facing.
    pub yaw: f32,
    /// Trigger held.
    pub fire: bool,
}

impl Input {
    /// 9 bytes.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        #[allow(clippy::cast_possible_truncation)]
        let q = |v: f32| (v.clamp(-1.0, 1.0) * 127.0).round() as i8;
        let mut b = self.seq.to_le_bytes().to_vec();
        b.push(q(self.mv.x).cast_unsigned());
        b.push(q(self.mv.y).cast_unsigned());
        b.extend_from_slice(&yaw_u16(self.yaw).to_le_bytes());
        b.push(u8::from(self.fire));
        b
    }

    /// Decodes [`Input::encode`]; the yaw comes back quantized.
    #[must_use]
    pub fn decode(b: &[u8]) -> Option<Self> {
        let s = |i: usize| f32::from(b[i].cast_signed()) / 127.0;
        Some(Self {
            seq: u32::from_le_bytes(rd(b, 0)?),
            mv: Vec2::new(s(4), s(5)),
            yaw: u16_yaw(u16::from_le_bytes(rd(b, 6)?)),
            fire: *b.get(8)? != 0,
        })
    }

    /// The input as the server will see it, so prediction matches the simulation exactly.
    #[must_use]
    pub fn quantized(&self) -> Self {
        Self::decode(&self.encode()).unwrap_or(*self)
    }
}

/// A player's simulated state, published every tick.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct State {
    /// Server tick.
    pub tick: u32,
    /// Last input applied (for reconciliation on the owner's side).
    pub ack: u32,
    /// Position.
    pub pos: Vec2,
    /// Facing.
    pub yaw: f32,
    /// Moved this tick.
    pub moving: bool,
    /// Dead, waiting to respawn.
    pub dead: bool,
}

impl State {
    /// 15 bytes. The position comes back quantized ([`put_pos`]).
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut b = Vec::with_capacity(15);
        b.extend_from_slice(&self.tick.to_le_bytes());
        b.extend_from_slice(&self.ack.to_le_bytes());
        put_pos(&mut b, self.pos);
        b.extend_from_slice(&yaw_u16(self.yaw).to_le_bytes());
        b.push(u8::from(self.moving) | u8::from(self.dead) << 1);
        b
    }

    /// Decodes [`State::encode`].
    #[must_use]
    pub fn decode(b: &[u8]) -> Option<Self> {
        let flags = *b.get(14)?;
        Some(Self {
            tick: u32::from_le_bytes(rd(b, 0)?),
            ack: u32::from_le_bytes(rd(b, 4)?),
            pos: pos_at(b, 8)?,
            yaw: u16_yaw(u16::from_le_bytes(rd(b, 12)?)),
            moving: flags & 1 != 0,
            dead: flags & 2 != 0,
        })
    }
}

/// Microseconds since the Unix epoch (the wall clock that server and bots share on one host).
#[must_use]
pub fn unix_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_micros()).unwrap_or(u64::MAX))
}

/// Appends the send time ([`unix_us`]) to an encoded [`State`] (`arena-server --stamp`), so a
/// receiver on the same host measures how old the state is when it arrives. Decoders ignore
/// the extra 8 bytes. It goes last, after any [`Extra`].
pub fn stamp(state: &mut Vec<u8>) {
    state.extend_from_slice(&unix_us().to_le_bytes());
}

/// The send time [`stamp`] appended to a state carrying `extra` bytes of [`Extra`], if any.
#[must_use]
pub fn stamp_of(state: &[u8], extra: usize) -> Option<u64> {
    let at = 15 + extra;
    (state.len() == at + 8).then_some(())?;
    Some(u64::from_le_bytes(state.get(at..)?.try_into().ok()?))
}

/// Chunks an [`Extra`] holds at most (128 bytes).
pub const EXTRA_CHUNKS: usize = 16;

/// Extra replicated state of an entity (`--state-bytes`), standing in for what a AA game
/// replicates beside the transform: animation, equipment, abilities. 8-byte chunks: chunk 0
/// (animation) changes every tick while the entity moves, each other one about every two
/// seconds. Changes come from a hash of entity, tick and chunk, so both servers produce the
/// same changes for the same entity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Extra {
    /// Chunk values; only the first `n` are used.
    pub chunks: [u64; EXTRA_CHUNKS],
    /// Chunks in use.
    pub n: u8,
}

/// splitmix64.
fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

impl Extra {
    /// `bytes` of extra state for entity `id`.
    ///
    /// # Panics
    /// If `bytes` is not a multiple of 8 up to 128.
    #[must_use]
    pub fn new(bytes: usize, id: ClientId) -> Self {
        assert!(
            bytes.is_multiple_of(8) && bytes <= EXTRA_CHUNKS * 8,
            "--state-bytes must be a multiple of 8 up to 128"
        );
        let mut chunks = [0; EXTRA_CHUNKS];
        for (c, v) in chunks.iter_mut().enumerate() {
            *v = mix(u64::from(id.0) << 8 | c as u64);
        }
        #[allow(clippy::cast_possible_truncation)] // at most 16
        let n = (bytes / 8) as u8;
        Self { chunks, n }
    }

    /// Bytes in use.
    #[must_use]
    pub fn len(&self) -> usize {
        usize::from(self.n) * 8
    }

    /// No extra state.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// One tick of change.
    pub fn step(&mut self, id: ClientId, tick: u32, moving: bool) {
        let n = usize::from(self.n);
        if n > 0 && moving {
            self.chunks[0] = self.chunks[0].wrapping_add(1);
        }
        for (c, v) in self.chunks.iter_mut().enumerate().take(n).skip(1) {
            let h = mix(u64::from(id.0) << 40 ^ u64::from(tick) << 8 ^ c as u64);
            // 1 in 64 ticks: about every two seconds at 30 Hz.
            if h.trailing_zeros() >= 6 {
                *v = h;
            }
        }
    }

    /// Appends the used chunks, little-endian.
    pub fn put(&self, b: &mut Vec<u8>) {
        for v in &self.chunks[..usize::from(self.n)] {
            b.extend_from_slice(&v.to_le_bytes());
        }
    }
}

/// Properties an engine tracks on an entity beside what the game sends (`--props N`), 8 bytes
/// each: the memory that change detection has to read. They are compared, never sent, so the
/// load changes CPU cost and not bytes. One in 64 changes per tick, picked by hash as in
/// [`Extra`], so every server sees the same changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Props(Vec<u64>);

impl Props {
    /// `n` properties of entity `id`.
    #[must_use]
    pub fn new(n: usize, id: ClientId) -> Self {
        // Never 0, so a new [`Shadow`] sees every property as changed.
        Self(
            (0..n as u64)
                .map(|i| mix(u64::from(id.0) << 32 | i) | 1)
                .collect(),
        )
    }

    /// One tick of change.
    pub fn step(&mut self, id: ClientId, tick: u32) {
        let n = self.0.len() as u64;
        for k in 0..n.div_ceil(64) {
            let h = mix(u64::from(id.0) << 40 ^ u64::from(tick) << 16 ^ k);
            #[allow(clippy::cast_possible_truncation)] // below n, a usize
            let i = (h % n) as usize;
            self.0[i] = h | 1;
        }
    }
}

/// The [`Props`] of one entity as last replicated, and which changed in the last
/// [`Self::update`]. A classic engine keeps one per connection and entity; engines that share
/// the work keep one per entity.
#[derive(Debug, Clone, Default)]
pub struct Shadow {
    seen: Vec<u64>,
    dirty: Vec<u64>,
}

impl Shadow {
    /// Compares every property with the shadow, copies the changed ones and records them.
    /// Returns how many changed; all of them the first time.
    pub fn update(&mut self, props: &Props) -> u32 {
        self.seen.resize(props.0.len(), 0);
        self.dirty.clear();
        for (now, seen) in props.0.chunks(64).zip(self.seen.chunks_mut(64)) {
            let mut mask = 0;
            for (i, (now, seen)) in now.iter().zip(seen).enumerate() {
                if now != seen {
                    *seen = *now;
                    mask |= 1 << i;
                }
            }
            self.dirty.push(mask);
        }
        self.dirty()
    }

    /// Properties that changed in the last update: what a connection reads when the
    /// comparison is shared.
    #[must_use]
    pub fn dirty(&self) -> u32 {
        self.dirty.iter().map(|m| m.count_ones()).sum()
    }
}

/// `n` line-of-sight rays around an entity (`--sim-rays`): per-entity simulation work, the
/// same in every server. Returns the summed distances, to be kept from being optimized out.
#[must_use]
pub fn look_around(map: &[Obstacle], pos: Vec2, n: u16) -> f32 {
    (0..n)
        .map(|i| {
            let yaw = std::f32::consts::TAU * f32::from(i) / f32::from(n);
            ray(map, pos, forward(yaw), RANGE)
        })
        .sum()
}

/// NPC client ids start here, far above real clients, so NPCs reuse the player topics
/// (`P{id}`) and code paths.
pub const NPC_BASE: u32 = 1_000_000_000;

/// Id of NPC `i` of a session (unique on a broker shared by sessions).
#[must_use]
pub fn npc_id(session: u32, i: u32) -> ClientId {
    ClientId(NPC_BASE + session * 100_000 + i)
}

/// True for an id from [`npc_id`].
#[must_use]
pub fn is_npc(id: ClientId) -> bool {
    id.0 >= NPC_BASE
}

/// NPCs engage players this close.
pub const ENGAGE: f32 = 20.0;

/// An NPC's AI: wanders, and fights the nearest player in line of sight within [`ENGAGE`].
/// It produces an [`Input`] per tick, so NPCs move and shoot by the players' rules.
#[derive(Debug, Clone)]
pub struct Brain {
    rng: Rng,
    wander: Vec2,
    wander_ticks: u32,
}

impl Brain {
    /// Brain of NPC `id`.
    #[must_use]
    pub fn new(id: ClientId) -> Self {
        Self {
            rng: Rng::new(mix(u64::from(id.0))),
            wander: Vec2::ZERO,
            wander_ticks: 0,
        }
    }

    /// This tick's input, given the positions of the living players.
    pub fn think(&mut self, map: &[Obstacle], pos: Vec2, yaw: f32, players: &[Vec2]) -> Input {
        if self.wander_ticks == 0 {
            self.wander = Vec2::new(self.rng.range(-1.0, 1.0), self.rng.range(0.2, 1.0));
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            let ticks = self.rng.range(30.0, 90.0) as u32;
            self.wander_ticks = ticks;
        }
        self.wander_ticks -= 1;
        // Perception: every player in range, then line of sight to the nearest candidates.
        let target = players
            .iter()
            .map(|&p| (p, p.distance(pos)))
            .filter(|&(p, d)| d < ENGAGE && d > 0.1 && ray(map, pos, (p - pos) / d, RANGE) >= d)
            .min_by(|a, b| a.1.total_cmp(&b.1));
        if let Some((p, _)) = target {
            return Input {
                seq: 0,
                mv: Vec2::new(self.wander.x, 0.0),
                yaw: yaw_of(p - pos) + self.rng.range(-0.15, 0.15),
                fire: self.rng.next_f32() < 0.08,
            };
        }
        let blocked =
            ray(map, pos, forward(yaw), 3.0) < 3.0 || pos.abs().max_element() > ARENA / 2.0 - 3.0;
        let yaw = if blocked {
            yaw_of(-pos) + self.rng.range(-1.0, 1.0)
        } else {
            yaw + self.wander.x * 0.05
        };
        Input {
            seq: 0,
            mv: Vec2::new(0.0, self.wander.y),
            yaw,
            fire: false,
        }
    }
}

/// Who entity `id` is: a player `P{id}` or an NPC `N{i}`, with a hue from the id.
#[must_use]
pub fn spawn_of(id: ClientId) -> Spawn {
    #[allow(clippy::cast_possible_truncation)] // below 360
    let hue = (u64::from(id.0) * 67 % 360) as u16;
    let name = if is_npc(id) {
        format!("N{}", (id.0 - NPC_BASE) % 100_000)
    } else {
        format!("P{}", id.0)
    };
    Spawn { hue, name }
}

/// Who a player is, retained on the root topic.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Spawn {
    /// Color hue, degrees.
    pub hue: u16,
    /// Display name.
    pub name: String,
}

impl Spawn {
    /// `[hue u16][name utf-8]`.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut b = self.hue.to_le_bytes().to_vec();
        b.extend_from_slice(self.name.as_bytes());
        b
    }

    /// Decodes [`Spawn::encode`].
    #[must_use]
    pub fn decode(b: &[u8]) -> Option<Self> {
        Some(Self {
            hue: u16::from_le_bytes(rd(b, 0)?),
            name: String::from_utf8_lossy(&b[2..]).into_owned(),
        })
    }
}

/// Health and score, retained.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Life {
    /// 0..=100.
    pub hp: u8,
    /// Kills.
    pub kills: u16,
    /// Deaths.
    pub deaths: u16,
}

impl Life {
    /// 5 bytes.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut b = vec![self.hp];
        b.extend_from_slice(&self.kills.to_le_bytes());
        b.extend_from_slice(&self.deaths.to_le_bytes());
        b
    }

    /// Decodes [`Life::encode`].
    #[must_use]
    pub fn decode(b: &[u8]) -> Option<Self> {
        Some(Self {
            hp: *b.first()?,
            kills: u16::from_le_bytes(rd(b, 1)?),
            deaths: u16::from_le_bytes(rd(b, 3)?),
        })
    }
}

/// A shot, for tracers.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Shot {
    /// Server tick it was fired.
    pub tick: u32,
    /// Muzzle.
    pub from: Vec2,
    /// Where it stopped.
    pub to: Vec2,
    /// It hit a player.
    pub hit: bool,
}

impl Shot {
    /// 21 bytes.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut b = self.tick.to_le_bytes().to_vec();
        for v in [self.from.x, self.from.y, self.to.x, self.to.y] {
            b.extend_from_slice(&v.to_le_bytes());
        }
        b.push(u8::from(self.hit));
        b
    }

    /// Decodes [`Shot::encode`].
    #[must_use]
    pub fn decode(b: &[u8]) -> Option<Self> {
        Some(Self {
            tick: u32::from_le_bytes(rd(b, 0)?),
            from: Vec2::new(f32_at(b, 4)?, f32_at(b, 8)?),
            to: Vec2::new(f32_at(b, 12)?, f32_at(b, 16)?),
            hit: *b.get(20)? != 0,
        })
    }
}

/// A kill, on the feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Kill {
    /// Shooter.
    pub killer: ClientId,
    /// Victim.
    pub victim: ClientId,
}

impl Kill {
    /// 8 bytes.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut b = self.killer.0.to_le_bytes().to_vec();
        b.extend_from_slice(&self.victim.0.to_le_bytes());
        b
    }

    /// Decodes [`Kill::encode`].
    #[must_use]
    pub fn decode(b: &[u8]) -> Option<Self> {
        Some(Self {
            killer: ClientId(u32::from_le_bytes(rd(b, 0)?)),
            victim: ClientId(u32::from_le_bytes(rd(b, 4)?)),
        })
    }
}

/// The player object type (objects mode) for a relevancy `radius` ([`RADIUS`] normally; Life
/// keeps the same proportion). Field order: Spawn, T, Life, Shot.
///
/// # Panics
/// Never: the type is valid.
#[must_use]
pub fn player_type(radius: f32) -> ObjectType {
    let field = |name: &str, reliability, level| ObjectField {
        name: name.into(),
        reliability,
        level,
    };
    ObjectType::new(
        TopicName::new("ArenaPlayer").expect("valid name"),
        vec![radius, radius * LIFE_RADIUS / RADIUS],
        vec![
            field("Spawn", Reliability::Reliable, 0),
            field("T", Reliability::Unreliable, 0),
            field("Life", Reliability::Reliable, 1),
            field("Shot", Reliability::Reliable, 0),
        ],
    )
    .expect("valid type")
}

/// An event, with object updates unpacked into one message per field (so game code handles
/// both modes alike).
pub fn unpack(e: ClientEvent) -> impl Iterator<Item = ClientEvent> {
    let (one, fields) = match e {
        ClientEvent::Object {
            publisher, fields, ..
        } => (None, Some((publisher, fields))),
        e => (Some(e), None),
    };
    let fields = fields.into_iter().flat_map(|(publisher, fields)| {
        fields.into_iter().map(move |(topic, payload)| {
            ClientEvent::Message(Message {
                topic,
                publisher,
                payload,
            })
        })
    });
    one.into_iter().chain(fields)
}

/// Value of `--name <value>`, if given.
#[must_use]
pub fn arg(name: &str) -> Option<String> {
    let mut args = std::env::args();
    args.find(|a| a == name)?;
    args.next()
}

/// Parsed `--name <value>`, or `default`.
///
/// # Panics
/// If the value does not parse: these are demo binaries.
#[must_use]
pub fn arg_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    arg(name).map_or(default, |v| {
        v.parse()
            .unwrap_or_else(|_| panic!("invalid value for {name}: {v}"))
    })
}

/// True if `--name` is present.
#[must_use]
pub fn flag(name: &str) -> bool {
    std::env::args().any(|a| a == name)
}

/// Client config from the command line: `--transport quic|gns` (default quic), `--broker`
/// (default `127.0.0.1:4433`; the broker's GNS address with gns), `--cert` (QUIC: the
/// broker's `--dev-cert-out` file, default `cert.der`), `--token`, `--gns-poll-us`,
/// `--xor-delta` (decode the broker's XOR delta: set it when the broker has
/// `xor_delta_keyframe`).
///
/// # Panics
/// On invalid arguments, an unreadable certificate, or gns without the `gns` feature.
#[must_use]
pub fn client_config(role: Role) -> ClientConfig {
    let broker: SocketAddr = arg_or("--broker", SocketAddr::from(([127, 0, 0, 1], 4433)));
    let mut config = ClientConfig::new(broker, "localhost", role);
    match arg("--transport").as_deref() {
        None | Some("quic") => {
            let path = arg("--cert").unwrap_or_else(|| "cert.der".into());
            let cert = std::fs::read(&path).unwrap_or_else(|e| panic!("reading {path}: {e}"));
            config = config.with_pinned_cert(CertificateDer::from(cert));
        }
        Some("gns") => {
            #[cfg(not(feature = "gns"))]
            panic!("--transport gns needs the `gns` cargo feature");
            #[cfg(feature = "gns")]
            {
                config.transport = pubsub_client::Transport::Gns;
                pubsub_client::set_gns_poll_interval(arg("--gns-poll-us").map(|v| {
                    std::time::Duration::from_micros(
                        v.parse()
                            .unwrap_or_else(|_| panic!("invalid value for --gns-poll-us: {v}")),
                    )
                }));
            }
        }
        Some(t) => panic!("unknown --transport {t} (quic or gns)"),
    }
    if let Some(token) = arg("--token") {
        config = config.with_token(token.into_bytes());
    }
    config.xor_delta = flag("--xor-delta");
    config
}

/// Tiny xorshift RNG.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    /// Seeded generator (a zero seed is replaced).
    #[must_use]
    pub fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    /// Uniform in `[0, 1)`.
    pub fn next_f32(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        #[allow(clippy::cast_precision_loss)]
        let v = (self.0 >> 40) as f32;
        v / 16_777_216.0
    }

    /// Uniform in `[lo, hi)`.
    pub fn range(&mut self, lo: f32, hi: f32) -> f32 {
        lo + (hi - lo) * self.next_f32()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payloads_round_trip() {
        let i = Input {
            seq: 7,
            mv: Vec2::new(1.0, -1.0),
            yaw: 1.0,
            fire: true,
        };
        let d = Input::decode(&i.encode()).unwrap();
        assert_eq!((d.seq, d.mv, d.fire), (7, i.mv, true));
        assert!((d.yaw - 1.0).abs() < 1e-3);
        assert_eq!(d.quantized(), d);
        let s = State {
            tick: 9,
            ack: 7,
            pos: quantize_pos(Vec2::new(3.0, -4.0)),
            yaw: 0.0,
            moving: true,
            dead: true,
        };
        assert_eq!(State::decode(&s.encode()), Some(s));
        assert!(s.pos.distance(Vec2::new(3.0, -4.0)) < 2e-3);
        assert_eq!(quantize_pos(Vec2::splat(ARENA)), Vec2::splat(ARENA / 2.0));
        let l = Life {
            hp: 80,
            kills: 3,
            deaths: 1,
        };
        assert_eq!(Life::decode(&l.encode()), Some(l));
        let sh = Shot {
            tick: 1,
            from: Vec2::ONE,
            to: Vec2::ZERO,
            hit: true,
        };
        assert_eq!(Shot::decode(&sh.encode()), Some(sh));
        let sp = Spawn {
            hue: 120,
            name: "bot 4".into(),
        };
        assert_eq!(Spawn::decode(&sp.encode()), Some(sp));
        assert_eq!(State::decode(&[0; 14]), None);
        let mut stamped = s.encode();
        assert_eq!(stamp_of(&stamped, 0), None);
        let extra = Extra::new(16, ClientId(3));
        extra.put(&mut stamped);
        assert_eq!(stamp_of(&stamped, 16), None);
        let before = unix_us();
        stamp(&mut stamped);
        assert_eq!(
            State::decode(&stamped),
            Some(s),
            "decoders ignore the stamp"
        );
        assert!(stamp_of(&stamped, 16).is_some_and(|t| t >= before && t <= unix_us()));
        assert_eq!(stamp_of(&stamped, 0), None, "the extra length must match");
    }

    #[test]
    fn extra_changes_like_a_game_entity() {
        let id = ClientId(7);
        let mut e = Extra::new(64, id);
        assert_eq!(
            (e.len(), e, Extra::new(64, id)),
            (64, e, e),
            "deterministic"
        );
        let start = e;
        let mut changes = [0u32; 8];
        for tick in 1..=300 {
            let before = e;
            e.step(id, tick, tick <= 150);
            for (c, n) in changes.iter_mut().enumerate() {
                *n += u32::from(before.chunks[c] != e.chunks[c]);
            }
        }
        assert_eq!(changes[0], 150, "animation changes while moving");
        assert!(
            changes[1..].iter().all(|&n| (1..=15).contains(&n)),
            "{changes:?}"
        );
        assert_eq!(e.chunks[8..], start.chunks[8..], "unused chunks stay");
        let mut b = Vec::new();
        e.put(&mut b);
        assert_eq!(b.len(), 64);
        assert!(Extra::new(0, id).is_empty());
        assert!(is_npc(npc_id(3, 5)) && !is_npc(ClientId(5)));
    }

    #[test]
    fn shadows_find_the_same_changes_shared_or_per_client() {
        let id = ClientId(7);
        let mut p = Props::new(130, id);
        let (mut shared, mut client) = (Shadow::default(), Shadow::default());
        assert_eq!((shared.update(&p), client.update(&p)), (130, 130));
        assert_eq!(shared.update(&p), 0, "nothing changed");
        for tick in 1..=50 {
            let before = p.clone();
            p.step(id, tick);
            let changed = before.0.iter().zip(&p.0).filter(|(a, b)| a != b).count();
            assert!((1..=3).contains(&changed));
            assert_eq!(shared.update(&p) as usize, changed);
            assert_eq!(client.update(&p), shared.dirty());
            assert_eq!(client.dirty, shared.dirty);
            assert_eq!(client.seen, p.0);
        }
        let mut none = Props::new(0, id);
        none.step(id, 1);
        assert_eq!(Shadow::default().update(&none), 0);
        assert!(look_around(&arena(), Vec2::new(3.0, 3.0), 4) > 0.0);
        assert!(look_around(&[], Vec2::ZERO, 0).abs() < f32::EPSILON);
    }

    #[test]
    fn npcs_engage_visible_players_only() {
        let mut b = Brain::new(npc_id(0, 1));
        let i = b.think(&[], Vec2::ZERO, 0.0, &[Vec2::new(10.0, 0.0)]);
        assert!(
            (i.yaw - yaw_of(Vec2::X)).abs() <= 0.15 + 1e-4,
            "faces the player"
        );
        let wall = Obstacle {
            prop: Prop::Wall,
            at: Vec2::new(5.0, 0.0),
            half: Vec2::splat(1.0),
            turned: false,
        };
        let far = b.think(&[wall], Vec2::ZERO, 0.0, &[Vec2::new(10.0, 0.0)]);
        assert!(!far.fire && far.mv.x == 0.0, "no line of sight: wanders");
    }

    #[test]
    fn topic_names_round_trip() {
        let c = ClientId(42);
        for k in [
            TopicKind::Root(c),
            TopicKind::State(c),
            TopicKind::Life(c),
            TopicKind::Shot(c),
            TopicKind::Spawn(c),
            TopicKind::Input(c),
            TopicKind::Feed,
        ] {
            assert_eq!(TopicKind::parse(&k.name()), Some(k));
        }
        assert_eq!(TopicKind::parse("game/feed/3"), Some(TopicKind::Feed));
        assert_eq!(TopicKind::parse("P42/Other"), None);
        assert_eq!(TopicKind::parse("Q1"), None);
    }

    #[test]
    fn movement_collides_and_rays_stop_at_props() {
        let full = arena();
        let col = full.iter().find(|o| o.prop == Prop::Column).unwrap();
        let map = [*col];
        // Walk into the column from its -X side for a second: stop at its face.
        let mut p = col.at - Vec2::new(col.half.x + 2.0, 0.0);
        let yaw = yaw_of(Vec2::X);
        for _ in 0..30 {
            p = step(&map, p, Vec2::new(0.0, 1.0), yaw);
        }
        assert!(
            (p.x - (col.at.x - col.half.x - BODY)).abs() < 1e-3,
            "{p} {col:?}"
        );
        // A ray toward it stops at its face.
        let from = col.at - Vec2::new(col.half.x + 5.0, 0.0);
        assert!((ray(&map, from, Vec2::X, RANGE) - 5.0).abs() < 1e-3);
        assert!(ray_hits(Vec2::ZERO, Vec2::X, Vec2::new(5.0, 0.3)).is_some());
        assert_eq!(ray_hits(Vec2::ZERO, Vec2::X, Vec2::new(5.0, 0.6)), None);
        assert_eq!(ray_hits(Vec2::ZERO, Vec2::X, Vec2::new(-5.0, 0.0)), None);
        // The arena edge holds.
        let mut q = Vec2::ZERO;
        for _ in 0..1000 {
            q = step(&[], q, Vec2::new(0.0, 1.0), 0.0);
        }
        assert!((q.y + ARENA / 2.0 - BODY).abs() < 1e-3);
        let mut rng = Rng::new(1);
        let s = spawn_point(&full, &mut rng);
        assert_eq!(step(&full, s, Vec2::ZERO, 0.0), s);
    }
}
