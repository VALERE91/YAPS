//! Headless bots: many players in one process, for load and for measurements.
//!
//! Each bot plays through the same topics as the windowed client: it reads the states that
//! relevancy delivers, aims at the nearest visible enemy (line of sight with the shared map),
//! wanders otherwise, and sends one input per tick. At the end it writes a JSON report with
//! the process's CPU and memory and the measured window, to cut the broker's resource log.
//! When the server stamps its states (`arena-server --stamp`), the report also gives their
//! staleness: from the server's publish to the bot's receipt, through the broker, on one
//! host's clock.
//!
//! Usage: `arena-bots [--bots 100] [--duration 60] [--warmup 5] [--out bots.json]
//!   [--label x] [--endpoints 8] [--transport quic|gns] [--broker addr] [--cert cert.der]
//!   [--tick-hz 30] [--fire 0.08] [--state-bytes 0]` (input rate; chance per tick to fire
//!   while engaged; the server's `--state-bytes`, to find the stamp after the extra state)

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;

use arena_3d::{
    Input, Obstacle, RANGE, Rng, State, TICK_HZ, TopicKind, Vec2, arena, arg, arg_or,
    client_config, forward, ray, yaw_of,
};
use pubsub_client::{Client, ClientEvent, ClientId, Role, TopicAlias, Transport};
use pubsub_resources::{Resources, Sampler, unix_ms};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

/// Bots engage enemies this close.
const ENGAGE: f32 = 20.0;
/// Default chance per tick to fire while engaged (`--fire`): bursts, not a held trigger.
const FIRE: f32 = 0.08;

/// Staleness histogram in microseconds: 1 µs to 60 s, 3 significant digits.
fn staleness_histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000, 3).expect("valid bounds")
}

/// What one bot saw during the measured window.
#[derive(Debug, Default, Clone, Copy)]
struct Stats {
    states: u64,
    lives: u64,
    shots: u64,
    feed: u64,
    spawns: u64,
    bytes: u64,
    inputs: u64,
    discovered: u64,
    lost: u64,
    /// Sum over ticks of the number of other players visible, for the mean.
    visible_sum: u64,
    ticks: u64,
    disconnected: bool,
}

impl Stats {
    fn add(&mut self, o: &Self) {
        self.states += o.states;
        self.lives += o.lives;
        self.shots += o.shots;
        self.feed += o.feed;
        self.spawns += o.spawns;
        self.bytes += o.bytes;
        self.inputs += o.inputs;
        self.discovered += o.discovered;
        self.lost += o.lost;
        self.visible_sum += o.visible_sum;
        self.ticks += o.ticks;
        self.disconnected |= o.disconnected;
    }
}

#[tokio::main]
async fn main() {
    let bots: usize = arg_or("--bots", 100);
    let duration = Duration::from_secs(arg_or("--duration", 60));
    let warmup = Duration::from_secs(arg_or("--warmup", 5));
    let endpoints: usize = arg_or("--endpoints", 8);
    let config = client_config(Role::Player);
    let quic: Vec<_> = (0..endpoints.max(1))
        .map(|_| pubsub_client::endpoint(([0, 0, 0, 0], 0).into(), 8 << 20))
        .collect::<Result<_, _>>()
        .expect("binding client sockets");
    let map: Arc<[Obstacle]> = arena().into();
    let gate = Arc::new(Semaphore::new(64));
    let t0 = Instant::now();
    let mut connecting = JoinSet::new();
    for i in 0..bots {
        let (cfg, endpoint, gate) = (config.clone(), quic[i % quic.len()].clone(), gate.clone());
        connecting.spawn(async move {
            let _permit = gate.acquire_owned().await;
            match cfg.transport {
                Transport::Quic => Client::connect_on(&endpoint, cfg).await,
                Transport::Gns => Client::connect(cfg).await,
            }
        });
    }
    let mut clients = Vec::with_capacity(bots);
    while let Some(r) = connecting.join_next().await {
        clients.push(r.expect("connect task").expect("connecting a bot"));
    }
    eprintln!("{bots} bots connected in {:?}", t0.elapsed());
    let measure_from = Instant::now() + warmup;
    let end = measure_from + duration;
    let mut running = JoinSet::new();
    for c in clients {
        running.spawn(play(c, map.clone(), measure_from, end));
    }
    // Resource window = the measured window.
    tokio::time::sleep_until(measure_from.into()).await;
    let window_start = unix_ms();
    let mut sampler = Sampler::start(arg("--iface").as_deref());
    while Instant::now() < end {
        tokio::time::sleep(Duration::from_secs(1).min(end - Instant::now())).await;
        sampler.sample_rss();
    }
    let resources = sampler.finish();
    let window_end = unix_ms();
    let mut total = Stats::default();
    let mut stale = staleness_histogram();
    let mut disconnects = 0;
    while let Some(r) = running.join_next().await {
        let (s, h) = r.expect("bot task");
        disconnects += u64::from(s.disconnected);
        total.add(&s);
        stale.add(&h).expect("same bounds");
    }
    report(
        bots,
        duration,
        (window_start, window_end),
        &total,
        disconnects,
        &resources,
        &stale,
    );
}

#[allow(clippy::cast_precision_loss)] // counts and microseconds stay far below 2^52
fn report(
    bots: usize,
    duration: Duration,
    window: (u64, u64),
    t: &Stats,
    disconnects: u64,
    resources: &Resources,
    stale: &Histogram<u64>,
) {
    let per_bot_s = |v: u64| v as f64 / bots.max(1) as f64 / duration.as_secs_f64().max(1e-9);
    let visible = t.visible_sum as f64 / t.ticks.max(1) as f64;
    let v = serde_json::json!({
        "scenario": {
            "bots": bots, "duration_s": duration.as_secs(),
            "transport": arg("--transport").unwrap_or_else(|| "quic".into()),
            "label": arg("--label").unwrap_or_default(),
            "tick_hz": arg_or("--tick-hz", TICK_HZ), "arena": arena_3d::ARENA,
            "fire": arg_or("--fire", FIRE),
        },
        "window_unix_ms": [window.0, window.1],
        "per_bot_per_s": {
            "states": per_bot_s(t.states), "lives": per_bot_s(t.lives),
            "shots": per_bot_s(t.shots), "feed": per_bot_s(t.feed),
            "spawns": per_bot_s(t.spawns), "payload_bytes": per_bot_s(t.bytes),
            "inputs_sent": per_bot_s(t.inputs),
            "discovered": per_bot_s(t.discovered), "lost": per_bot_s(t.lost),
        },
        "mean_visible_players": visible,
        // Server publish to bot receipt, ms (empty unless the server ran with --stamp).
        "state_staleness_ms": (!stale.is_empty()).then(|| {
            let q = |x: f64| stale.value_at_quantile(x) as f64 / 1000.0;
            serde_json::json!({
                "count": stale.len(), "mean": stale.mean() / 1000.0,
                "p50": q(0.5), "p90": q(0.9), "p99": q(0.99), "p999": q(0.999),
                "max": stale.max() as f64 / 1000.0,
            })
        }),
        "disconnects": disconnects,
        "bots_resources": resources,
    });
    let json = serde_json::to_string_pretty(&v).unwrap_or_default();
    match arg("--out") {
        Some(path) => std::fs::write(&path, json).unwrap_or_else(|e| panic!("{path}: {e}")),
        None => println!("{json}"),
    }
}

struct Bot {
    me: ClientId,
    rng: Rng,
    topics: HashMap<TopicAlias, TopicKind>,
    input: Option<TopicAlias>,
    states: HashMap<ClientId, State>,
    seq: u32,
    wander: Vec2,
    wander_until: Instant,
    /// Chance per tick to fire while engaged.
    fire: f32,
    /// Bytes of extra state after each state (`--state-bytes`, as given to the server).
    extra: usize,
}

impl Bot {
    fn decide(&mut self, map: &[Obstacle], now: Instant) -> Input {
        self.seq += 1;
        let Some(me) = self.states.get(&self.me).copied() else {
            return Input {
                seq: self.seq,
                ..Input::default()
            };
        };
        if now >= self.wander_until {
            self.wander = Vec2::new(self.rng.range(-1.0, 1.0), self.rng.range(0.2, 1.0));
            self.wander_until = now + Duration::from_secs_f32(self.rng.range(1.0, 3.0));
        }
        let target = self
            .states
            .iter()
            .filter(|(id, s)| **id != self.me && !s.dead)
            .map(|(_, s)| (s.pos, s.pos.distance(me.pos)))
            .filter(|&(p, d)| {
                d < ENGAGE && d > 0.1 && ray(map, me.pos, (p - me.pos) / d, RANGE) >= d
            })
            .min_by(|a, b| a.1.total_cmp(&b.1));
        let (yaw, fire, mv) = if let Some((p, _)) = target {
            // Imperfect aim, so fights last a few seconds.
            let yaw = yaw_of(p - me.pos) + self.rng.range(-0.15, 0.15);
            // Bursts, not a held trigger: a fight lasts seconds, not one volley.
            let fire = self.rng.next_f32() < self.fire;
            (yaw, fire, Vec2::new(self.wander.x, 0.0))
        } else {
            // Turn away from walls ahead.
            let blocked = ray(map, me.pos, forward(me.yaw), 3.0) < 3.0
                || me.pos.abs().max_element() > arena_3d::ARENA / 2.0 - 3.0;
            let yaw = if blocked {
                yaw_of(-me.pos) + self.rng.range(-1.0, 1.0)
            } else {
                me.yaw + self.wander.x * 0.05
            };
            (yaw, false, Vec2::new(0.0, self.wander.y))
        };
        Input {
            seq: self.seq,
            mv,
            yaw,
            fire,
        }
    }
}

async fn play(
    mut c: Client,
    map: Arc<[Obstacle]>,
    measure_from: Instant,
    end: Instant,
) -> (Stats, Histogram<u64>) {
    let me = c.id();
    let mut bot = Bot {
        me,
        rng: Rng::new(u64::from(me.0).wrapping_mul(0x9e37_79b9_7f4a_7c15)),
        topics: HashMap::new(),
        input: None,
        states: HashMap::new(),
        seq: 0,
        wander: Vec2::ZERO,
        wander_until: Instant::now(),
        fire: arg_or("--fire", FIRE),
        extra: arg_or("--state-bytes", 0),
    };
    let mut stats = Stats::default();
    let mut stale = staleness_histogram();
    let mut tick =
        tokio::time::interval(Duration::from_secs_f64(1.0 / arg_or("--tick-hz", TICK_HZ)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let deadline = tokio::time::sleep_until(end.into());
    tokio::pin!(deadline);
    loop {
        let measuring = Instant::now() >= measure_from;
        tokio::select! {
            () = &mut deadline => break,
            _ = tick.tick() => {
                let input = bot.decide(&map, Instant::now());
                if let Some(t) = bot.input
                    && c.publish(t, input.encode()).is_ok()
                    && measuring
                {
                    stats.inputs += 1;
                }
                if measuring {
                    stats.ticks += 1;
                    stats.visible_sum += bot.states.len().saturating_sub(1) as u64;
                }
            }
            e = c.next_event() => {
                let Some(e) = e else { break };
                if !arena_3d::unpack(e).all(|e| {
                    on_event(&mut bot, e, measuring.then_some((&mut stats, &mut stale)))
                })
                {
                    stats.disconnected = true;
                    break;
                }
            }
        }
    }
    c.close();
    (stats, stale)
}

/// Updates the bot's view, and while measuring its stats and the staleness of stamped
/// states; returns false when disconnected.
fn on_event(
    bot: &mut Bot,
    e: ClientEvent,
    measuring: Option<(&mut Stats, &mut Histogram<u64>)>,
) -> bool {
    let mut scratch = Stats::default();
    let (s, stale) = match measuring {
        Some((s, h)) => (s, Some(h)),
        None => (&mut scratch, None),
    };
    match e {
        ClientEvent::TopicDiscovered { topic, name, .. } => {
            s.discovered += 1;
            if let Some(k) = TopicKind::parse(name.as_str()) {
                if k == TopicKind::Input(bot.me) {
                    bot.input = Some(topic);
                }
                bot.topics.insert(topic, k);
            }
        }
        ClientEvent::TopicLost { topic } => {
            s.lost += 1;
            if let Some(TopicKind::State(id)) = bot.topics.remove(&topic) {
                bot.states.remove(&id);
            }
        }
        ClientEvent::Message(m) => {
            s.bytes += m.payload.len() as u64;
            match bot.topics.get(&m.topic) {
                Some(TopicKind::State(id)) => {
                    s.states += 1;
                    if let (Some(h), Some(sent)) =
                        (stale, arena_3d::stamp_of(&m.payload, bot.extra))
                    {
                        let _ = h.record(arena_3d::unix_us().saturating_sub(sent).max(1));
                    }
                    if let Some(st) = State::decode(&m.payload) {
                        bot.states.insert(*id, st);
                    }
                }
                Some(TopicKind::Life(_)) => s.lives += 1,
                Some(TopicKind::Shot(_)) => s.shots += 1,
                Some(TopicKind::Feed) => s.feed += 1,
                Some(TopicKind::Root(_) | TopicKind::Spawn(_)) => s.spawns += 1,
                _ => {}
            }
        }
        ClientEvent::Disconnected { reason, .. } => {
            eprintln!("bot {} disconnected: {reason}", bot.me.0);
            return false;
        }
        _ => {}
    }
    true
}
