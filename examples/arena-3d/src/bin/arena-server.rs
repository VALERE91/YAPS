//! Authoritative arena server, headless, 30 Hz.
//!
//! For each player that connects it creates the player's topic subtree (see the crate docs),
//! then every tick: applies one queued input per player, moves them, resolves shots, publishes
//! states, and moves each player's root topic and client position in the broker. One
//! placement update per player moves its whole subtree.
//!
//! With `--objects`, each player is one pubsub object ([`arena_3d::player_type`]) and every
//! update goes out as an atomic object update.
//!
//! Load-test options: `--view <m>` (player relevancy radius, default 30: how many
//! neighbours each player sees; Life stays at 40 % of it), `--tick-hz <hz>` (default 30),
//! `--stamp` (append the send time to every state, 8 bytes, so bots measure staleness),
//! `--npcs M` (M server-driven NPCs per session, [`arena_3d::Brain`]; each has a player's
//! topics, ids from [`arena_3d::npc_id`]), `--state-bytes B` (B bytes of
//! [`arena_3d::Extra`] after every state, a multiple of 8 up to 128), `--props N` (compare N
//! [`arena_3d::Props`] per entity before publishing, once per entity: an engine's change
//! detection), `--sim-rays R` (R line-of-sight rays per entity and tick).
//!
//! Every `--report-s` seconds (default 10) it prints one JSON line, as
//! `arena-snapshot-server` does: players, NPCs, and
//! the mean time per tick spent simulating and replicating (publishing states and
//! placements to the broker).
//!
//! Several sessions on one broker: run K servers with `--sessions K --session s` (s in
//! 0..K). Server s takes the players whose client id is s modulo K, places them in broker
//! world s (relevancy never crosses worlds), and publishes its kill feed on
//! `game/feed/{s}`.
//!
//! Usage: `arena-server --token secret [--objects] [--stamp] [--view m] [--tick-hz hz]
//! [--npcs M] [--state-bytes B] [--props N] [--sim-rays R] [--report-s 10] [--sessions K --session s] [--transport quic|gns]
//! [--broker addr] [--cert cert.der]`

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use arena_3d::{
    Brain, COOLDOWN, DAMAGE, Extra, Input, Kill, Life, Obstacle, Props, RANGE, RESPAWN, Rng,
    Shadow, State, TICK_HZ, TopicKind, Vec2, arena, client_config, forward, is_npc, look_around,
    npc_id, position, ray, ray_hits, spawn_of, spawn_point, step_dt,
};
use pubsub_client::{
    ClientEvent, ClientId, ObjectTypeId, Placement, Position, Reliability, Reply, Request,
    RequestId, Role, SyncClient, TopicAlias, TopicFilter, TopicName, WorldPlacement,
};

/// Inputs queued beyond this are dropped (oldest first) to bound input latency.
const MAX_QUEUED: usize = 4;

/// The player's topics, in creation order.
const ROOT: usize = 0;
const STATE: usize = 1;
const LIFE: usize = 2;
const SHOT: usize = 3;
const INPUT: usize = 4;
/// The spawn's topic: the root itself, or the `Spawn` field in objects mode.
const SPAWN: usize = 5;
/// Pending-reply marker for a `CreateObject`.
const OBJECT: usize = usize::MAX;

type Topics = [Option<TopicAlias>; 6];

struct Player {
    topics: Topics,
    /// All topics exist and the player is in the game.
    ready: bool,
    pos: Vec2,
    yaw: f32,
    inputs: VecDeque<Input>,
    last: Input,
    moving: bool,
    life: Life,
    cooldown: f32,
    /// Seconds until respawn, while dead.
    dead_for: Option<f32>,
    /// NPCs: the AI that makes their inputs.
    brain: Option<Brain>,
    extra: Extra,
    props: Props,
    shadow: Shadow,
}

impl Player {
    /// Every topic exists (an NPC has no input topic).
    fn complete(&self) -> bool {
        self.topics
            .iter()
            .enumerate()
            .all(|(slot, t)| t.is_some() || (slot == INPUT && self.brain.is_some()))
    }
}

/// Counters over the current report period.
#[derive(Default)]
struct Period {
    ticks: u32,
    sim: Duration,
    replication: Duration,
    /// Part of `replication`: change detection, and the entities it compared.
    compare: Duration,
    compared: u64,
    dirty: u64,
}

struct Server {
    net: SyncClient,
    map: Vec<Obstacle>,
    rng: Rng,
    tick: u32,
    players: HashMap<ClientId, Player>,
    /// Topic creations in flight: which player and slot each reply fills.
    pending: HashMap<RequestId, (ClientId, usize)>,
    /// Input topic -> its player.
    inputs: HashMap<TopicAlias, ClientId>,
    feed: TopicAlias,
    /// Objects mode: the player object type.
    object_type: Option<ObjectTypeId>,
    /// `--stamp`: states carry their send time.
    stamp: bool,
    /// Player relevancy radius.
    view: f32,
    /// Seconds per tick.
    dt: f32,
    /// This server's session (and broker world) and the session count on the broker.
    session: u32,
    sessions: u32,
    /// `--state-bytes`.
    state_bytes: usize,
    /// `--props` and `--sim-rays`.
    props: usize,
    sim_rays: u16,
    period: Period,
}

/// Publishes values to some of a player's topics: one atomic object update in objects mode
/// (the broker splits it per channel), one message per topic otherwise.
fn send(net: &SyncClient, objects: bool, topics: &Topics, values: &[(usize, &[u8])]) {
    if objects {
        let Some(root) = topics[ROOT] else { return };
        let fields: Vec<_> = values
            .iter()
            .filter_map(|&(slot, v)| Some((topics[slot]?, v)))
            .collect();
        let _ = net.publish_object(root, &fields);
    } else {
        for &(slot, v) in values {
            if let Some(t) = topics[slot] {
                let _ = net.publish(t, v.to_vec());
            }
        }
    }
}

fn main() {
    let net = SyncClient::connect(client_config(Role::DedicatedServer), 2)
        .expect("connecting to the broker (is it running, and is --token in server_tokens?)");
    let sessions: u32 = arena_3d::arg_or("--sessions", 1);
    let session: u32 = arena_3d::arg_or("--session", 0);
    assert!(session < sessions, "--session must be below --sessions");
    let feed_name = if sessions > 1 {
        format!("{}/{session}", TopicKind::Feed.name())
    } else {
        TopicKind::Feed.name()
    };
    let feed = net
        .create_topic(
            TopicName::new(feed_name).expect("valid name"),
            Reliability::Reliable,
            Placement::None,
        )
        .expect("create the feed");
    let view: f32 = arena_3d::arg_or("--view", arena_3d::RADIUS);
    let tick_hz: f64 = arena_3d::arg_or("--tick-hz", TICK_HZ);
    let object_type = arena_3d::flag("--objects").then(|| {
        net.register_object_type(arena_3d::player_type(view))
            .expect("register the player object type")
    });
    let mut s = Server {
        net,
        map: arena(),
        rng: Rng::new(0x5eed),
        tick: 0,
        players: HashMap::new(),
        pending: HashMap::new(),
        inputs: HashMap::new(),
        feed,
        object_type,
        stamp: arena_3d::flag("--stamp"),
        view,
        #[allow(clippy::cast_possible_truncation)]
        dt: (1.0 / tick_hz) as f32,
        session,
        sessions,
        state_bytes: arena_3d::arg_or("--state-bytes", 0),
        props: arena_3d::arg_or("--props", 0),
        sim_rays: arena_3d::arg_or("--sim-rays", 0),
        period: Period::default(),
    };
    for i in 0..arena_3d::arg_or("--npcs", 0) {
        s.join(npc_id(session, i));
    }
    println!(
        "arena server up, {} obstacles, view {view} m, {tick_hz} Hz{}",
        s.map.len(),
        if object_type.is_some() {
            ", players as objects"
        } else {
            ""
        }
    );
    let period = Duration::from_secs_f64(1.0 / tick_hz);
    let mut deadline = Instant::now();
    let mut events = Vec::new();
    let mut report = Instant::now();
    let every = Duration::from_secs_f64(arena_3d::arg_or("--report-s", 10.0));
    loop {
        events.clear();
        s.net.poll_events(&mut events);
        for e in events.drain(..) {
            if !s.handle(e) {
                eprintln!("broker connection lost");
                std::process::exit(1);
            }
        }
        let t0 = Instant::now();
        s.simulate();
        let t1 = Instant::now();
        s.replicate();
        s.period.sim += t1 - t0;
        s.period.replication += t1.elapsed();
        s.period.ticks += 1;
        if report.elapsed() >= every {
            report = Instant::now();
            s.report();
        }
        deadline += period;
        match deadline.checked_duration_since(Instant::now()) {
            Some(d) => std::thread::sleep(d),
            // Overloaded: do not try to catch up in a burst.
            None => deadline = Instant::now(),
        }
    }
}

impl Server {
    /// Broker position of an arena point, in this session's world.
    fn position(&self, p: Vec2) -> Position {
        Position {
            world: self.session,
            ..position(p)
        }
    }

    /// The root topic's placement.
    fn placement(&self, p: Vec2) -> WorldPlacement {
        WorldPlacement {
            position: self.position(p),
            radius: self.view,
        }
    }

    /// Returns false once the broker connection is gone.
    fn handle(&mut self, e: ClientEvent) -> bool {
        match e {
            ClientEvent::ClientConnected {
                client,
                role: Role::Player,
            } if client.0 % self.sessions == self.session => self.join(client),
            ClientEvent::ClientDisconnected { client } => self.leave(client),
            ClientEvent::Reply { request, result } => {
                let Some((client, slot)) = self.pending.remove(&request) else {
                    return true;
                };
                match result {
                    Ok(Reply::TopicCreated(t)) => self.created(client, slot, t),
                    Ok(Reply::ObjectCreated { object, fields }) => {
                        self.object_created(client, object, &fields);
                    }
                    Ok(_) => {}
                    Err((code, reason)) => eprintln!("player {}: {code:?} {reason}", client.0),
                }
            }
            ClientEvent::Message(m) => {
                if let (Some(c), Some(i)) = (self.inputs.get(&m.topic), Input::decode(&m.payload))
                    && let Some(p) = self.players.get_mut(c)
                    && i.seq > p.inputs.back().unwrap_or(&p.last).seq
                {
                    p.inputs.push_back(i);
                    while p.inputs.len() > MAX_QUEUED {
                        p.inputs.pop_front();
                    }
                }
            }
            ClientEvent::Disconnected { .. } => return false,
            _ => {}
        }
        true
    }

    fn join(&mut self, client: ClientId) {
        let pos = spawn_point(&self.map, &mut self.rng);
        let topics = [
            (
                TopicKind::Root(client),
                Reliability::Reliable,
                Placement::World(self.placement(pos)),
            ),
            (
                TopicKind::State(client),
                Reliability::Unreliable,
                Placement::None,
            ),
            (
                TopicKind::Life(client),
                Reliability::Reliable,
                Placement::Radius(self.view * arena_3d::LIFE_RADIUS / arena_3d::RADIUS),
            ),
            (
                TopicKind::Shot(client),
                Reliability::Reliable,
                Placement::None,
            ),
            (
                TopicKind::Input(client),
                Reliability::Unreliable,
                Placement::None,
            ),
        ];
        // Pipelined: replies arrive as events, the tick loop never waits on the network.
        if let Some(object_type) = self.object_type {
            let request = Request::CreateObject {
                object_type,
                name: TopicName::new(TopicKind::Root(client).name()).expect("valid name"),
                position: self.position(pos),
            };
            if let Ok(id) = self.net.send_request(request) {
                self.pending.insert(id, (client, OBJECT));
            }
        }
        for (slot, (kind, reliability, placement)) in topics.into_iter().enumerate() {
            if self.object_type.is_some() && slot != INPUT {
                continue;
            }
            let request = Request::CreateTopic {
                name: TopicName::new(kind.name()).expect("valid name"),
                reliability,
                placement,
            };
            if let Ok(id) = self.net.send_request(request) {
                self.pending.insert(id, (client, slot));
            }
        }
        if !is_npc(client) {
            let _ = self.net.set_client_position(client, self.position(pos));
        }
        self.players.insert(
            client,
            Player {
                topics: [None; 6],
                ready: false,
                pos,
                yaw: self.rng.range(0.0, std::f32::consts::TAU),
                inputs: VecDeque::new(),
                last: Input::default(),
                moving: false,
                life: Life {
                    hp: 100,
                    ..Life::default()
                },
                cooldown: 0.0,
                dead_for: None,
                brain: is_npc(client).then(|| Brain::new(client)),
                extra: Extra::new(self.state_bytes, client),
                props: Props::new(self.props, client),
                shadow: Shadow::default(),
            },
        );
    }

    fn created(&mut self, client: ClientId, slot: usize, topic: TopicAlias) {
        let Some(p) = self.players.get_mut(&client) else {
            // Left before its topics existed.
            let _ = self.net.send_request(Request::DeleteTopic { topic });
            return;
        };
        p.topics[slot] = Some(topic);
        match slot {
            ROOT => {
                p.topics[SPAWN] = Some(topic);
                let spawn = spawn_of(client);
                send(&self.net, false, &p.topics, &[(SPAWN, &spawn.encode())]);
            }
            LIFE => {
                send(&self.net, false, &p.topics, &[(LIFE, &p.life.encode())]);
            }
            INPUT => {
                self.inputs.insert(topic, client);
                // Only this session's inputs: `input/#` would bring every session's to each server.
                let _ = self.net.send_request(Request::Subscribe {
                    filter: TopicFilter::new(TopicKind::Input(client).name())
                        .expect("valid filter"),
                });
                let _ = self
                    .net
                    .send_request(Request::SubscribeClient { client, topic });
                let _ = self.net.send_request(Request::SubscribeClient {
                    client,
                    topic: self.feed,
                });
            }
            _ => {}
        }
        p.ready = p.complete();
    }

    /// Objects mode: the player's object exists. Spawn and health go out as one update.
    fn object_created(&mut self, client: ClientId, object: TopicAlias, fields: &[TopicAlias]) {
        let Some(p) = self.players.get_mut(&client) else {
            let _ = self
                .net
                .send_request(Request::DeleteTopic { topic: object });
            return;
        };
        // Field order of player_type(): Spawn, T, Life, Shot.
        let &[spawn, state, life, shot] = fields else {
            eprintln!("player {}: unexpected object fields", client.0);
            return;
        };
        p.topics[ROOT] = Some(object);
        p.topics[SPAWN] = Some(spawn);
        p.topics[STATE] = Some(state);
        p.topics[LIFE] = Some(life);
        p.topics[SHOT] = Some(shot);
        let values = [
            (SPAWN, &spawn_of(client).encode()[..]),
            (LIFE, &p.life.encode()[..]),
        ];
        send(&self.net, true, &p.topics, &values);
        p.ready = p.complete();
    }

    fn leave(&mut self, client: ClientId) {
        let Some(p) = self.players.remove(&client) else {
            return;
        };
        // Deleting the root removes the subtree from everyone; children go too. An object's
        // fields go with its root (the broker refuses deleting them alone).
        let objects = self.object_type.is_some();
        for (slot, topic) in p.topics.into_iter().enumerate() {
            let Some(topic) = topic else { continue };
            if (objects && slot != ROOT && slot != INPUT) || (slot == SPAWN && !objects) {
                continue;
            }
            self.inputs.remove(&topic);
            let _ = self.net.send_request(Request::DeleteTopic { topic });
        }
    }

    fn simulate(&mut self) {
        self.tick += 1;
        let dt = self.dt;
        let mut shots = Vec::new();
        // What NPCs aim at: living players (not other NPCs).
        let targets: Vec<Vec2> = (self.players.values())
            .filter(|p| p.ready && p.brain.is_none() && p.dead_for.is_none())
            .map(|p| p.pos)
            .collect();
        for (&id, p) in &mut self.players {
            if !p.ready {
                continue;
            }
            // One input per tick; on a gap the last one repeats (and is not re-acked).
            if let Some(b) = &mut p.brain {
                p.last = b.think(&self.map, p.pos, p.yaw, &targets);
            } else if let Some(i) = p.inputs.pop_front() {
                p.last = i;
            }
            p.cooldown = (p.cooldown - dt).max(0.0);
            if let Some(t) = &mut p.dead_for {
                *t -= dt;
                p.moving = false;
                continue;
            }
            p.yaw = p.last.yaw;
            let to = step_dt(&self.map, p.pos, p.last.mv, p.yaw, dt);
            p.moving = to.distance_squared(p.pos) > 1e-6;
            p.pos = to;
            if p.last.fire && p.cooldown == 0.0 {
                p.cooldown = COOLDOWN;
                shots.push((id, p.pos, forward(p.yaw)));
            }
        }
        for (&id, p) in &mut self.players {
            p.extra.step(id, self.tick, p.moving);
            p.props.step(id, self.tick);
            std::hint::black_box(look_around(&self.map, p.pos, self.sim_rays));
        }
        for (shooter, from, dir) in shots {
            self.shoot(shooter, from, dir);
        }
        self.respawn();
    }

    /// Publishes every state and moves every root topic and client position in the broker.
    fn replicate(&mut self) {
        if self.props > 0 {
            let t = Instant::now();
            for p in self.players.values_mut().filter(|p| p.ready) {
                self.period.dirty += u64::from(p.shadow.update(&p.props));
                self.period.compared += 1;
            }
            self.period.compare += t.elapsed();
        }
        let objects = self.object_type.is_some();
        for p in self.players.values().filter(|p| p.ready) {
            let Some(root) = p.topics[ROOT] else {
                continue;
            };
            let s = State {
                tick: self.tick,
                ack: p.last.seq,
                pos: p.pos,
                yaw: p.yaw,
                moving: p.moving,
                dead: p.dead_for.is_some(),
            };
            let mut state = s.encode();
            p.extra.put(&mut state);
            if self.stamp {
                arena_3d::stamp(&mut state);
            }
            send(&self.net, objects, &p.topics, &[(STATE, &state)]);
            let _ = self.net.set_topic_placement(root, self.placement(p.pos));
        }
        for (&id, p) in self.players.iter().filter(|(id, _)| !is_npc(**id)) {
            let _ = self.net.set_client_position(id, self.position(p.pos));
        }
    }

    #[allow(clippy::cast_precision_loss)]
    fn report(&mut self) {
        let p = std::mem::take(&mut self.period);
        let per_tick = |d: Duration| d.as_secs_f64() * 1e6 / f64::from(p.ticks.max(1));
        let ready = self.players.values().filter(|p| p.ready);
        let npcs = ready.clone().filter(|p| p.brain.is_some()).count();
        let line = serde_json::json!({
            "unix_ms": arena_3d::unix_us() / 1000,
            "tick": self.tick,
            "players": ready.count() - npcs,
            "npcs": npcs,
            "ticks": p.ticks,
            "sim_us_per_tick": per_tick(p.sim),
            "replication_us_per_tick": per_tick(p.replication),
            "compare_us_per_tick": per_tick(p.compare),
            "compared_per_tick": p.compared as f64 / f64::from(p.ticks.max(1)),
            "dirty_per_tick": p.dirty as f64 / f64::from(p.ticks.max(1)),
        });
        println!("{line}");
    }

    /// Hitscan from the shooter's server-side position.
    // shortcut: no lag compensation (shots use current positions, not what the shooter saw);
    // add rewind if the game is used to study fairness rather than transport costs.
    fn shoot(&mut self, shooter: ClientId, from: Vec2, dir: Vec2) {
        let wall = ray(&self.map, from, dir, RANGE);
        let victim = self
            .players
            .iter()
            .filter(|(id, p)| **id != shooter && p.ready && p.dead_for.is_none())
            .filter_map(|(id, p)| Some((*id, ray_hits(from, dir, p.pos)?)))
            .filter(|&(_, t)| t < wall)
            .min_by(|a, b| a.1.total_cmp(&b.1));
        let dist = victim.map_or(wall, |v| v.1);
        let shot = arena_3d::Shot {
            tick: self.tick,
            from,
            to: from + dir * dist,
            hit: victim.is_some(),
        };
        let objects = self.object_type.is_some();
        send(
            &self.net,
            objects,
            &self.players[&shooter].topics,
            &[(SHOT, &shot.encode())],
        );
        let Some((vid, _)) = victim else { return };
        let v = self.players.get_mut(&vid).expect("victim exists");
        v.life.hp = v.life.hp.saturating_sub(DAMAGE);
        let killed = v.life.hp == 0;
        if killed {
            v.life.deaths += 1;
            v.dead_for = Some(RESPAWN);
        }
        send(&self.net, objects, &v.topics, &[(LIFE, &v.life.encode())]);
        if killed {
            let s = self.players.get_mut(&shooter).expect("shooter exists");
            s.life.kills += 1;
            send(&self.net, objects, &s.topics, &[(LIFE, &s.life.encode())]);
            let kill = Kill {
                killer: shooter,
                victim: vid,
            };
            let _ = self.net.publish(self.feed, kill.encode());
        }
    }

    fn respawn(&mut self) {
        let objects = self.object_type.is_some();
        for p in self.players.values_mut() {
            if p.dead_for.is_some_and(|t| t <= 0.0) {
                p.dead_for = None;
                p.pos = spawn_point(&self.map, &mut self.rng);
                p.life.hp = 100;
                send(&self.net, objects, &p.topics, &[(LIFE, &p.life.encode())]);
            }
        }
    }
}
