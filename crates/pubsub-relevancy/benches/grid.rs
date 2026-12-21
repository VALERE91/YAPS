//! Relevancy tick cost with 10k players and 2k world topics, as a share of players move.

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, criterion_group, criterion_main};
use pubsub_proto::{ClientId, Position, TopicAlias, WorldPlacement};
use pubsub_relevancy::{Config, Relevancy};

const PLAYERS: u32 = 10_000;
const TOPICS: u32 = 2_000;
const WORLD: f32 = 4_000.0;

/// Deterministic pseudo-random coordinates (xorshift), so runs are comparable.
struct Rng(u32);

impl Rng {
    fn next(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 17;
        self.0 ^= self.0 << 5;
        // Top 24 bits map exactly into an f32 mantissa.
        #[allow(clippy::cast_precision_loss)]
        let unit = (self.0 >> 8) as f32 / (1 << 24) as f32;
        unit * WORLD
    }

    fn pos(&mut self) -> Position {
        Position {
            world: 0,
            x: self.next(),
            y: self.next(),
            z: 0.0,
        }
    }
}

fn setup(rng: &mut Rng) -> Relevancy {
    let mut r = Relevancy::new(Config::default()).unwrap();
    for t in 0..TOPICS {
        r.upsert_topic(
            TopicAlias(t + 1),
            WorldPlacement {
                position: rng.pos(),
                radius: 64.0,
            },
        );
    }
    for p in 0..PLAYERS {
        r.set_position(ClientId(p + 1), rng.pos());
    }
    let mut out = Vec::new();
    r.tick(&mut out);
    r
}

fn tick(c: &mut Criterion) {
    let mut g = c.benchmark_group("relevancy_tick_10k_players_2k_topics");
    for moving_pct in [1u32, 10, 100] {
        let mut rng = Rng(0x9e37_79b9);
        let mut r = setup(&mut rng);
        let mut out = Vec::new();
        let movers = PLAYERS * moving_pct / 100;
        g.bench_with_input(
            BenchmarkId::new("moving_pct", moving_pct),
            &movers,
            |b, &movers| {
                b.iter(|| {
                    for p in 0..movers {
                        r.set_position(ClientId(p + 1), rng.pos());
                    }
                    r.tick(&mut out);
                    black_box(out.len());
                    out.clear();
                });
            },
        );
    }
    g.finish();
}

criterion_group!(benches, tick);
criterion_main!(benches);
