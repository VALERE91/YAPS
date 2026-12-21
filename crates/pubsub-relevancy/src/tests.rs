use std::collections::{BTreeSet, HashMap};

use proptest::prelude::*;

use super::*;

const P: ClientId = ClientId(1);
const T: TopicAlias = TopicAlias(10);

fn pos(world: u32, x: f32) -> Position {
    Position {
        world,
        x,
        y: 0.0,
        z: 0.0,
    }
}

fn place(world: u32, x: f32, radius: f32) -> WorldPlacement {
    WorldPlacement {
        position: pos(world, x),
        radius,
    }
}

fn engine() -> Relevancy {
    Relevancy::new(Config {
        cell_size: 8.0,
        hysteresis: 1.5,
    })
    .unwrap()
}

fn tick(r: &mut Relevancy) -> Vec<Change> {
    let mut out = Vec::new();
    r.tick(&mut out);
    out
}

fn change(kind: ChangeKind) -> Change {
    Change {
        client: P,
        topic: T,
        kind,
    }
}

#[test]
fn rejects_bad_config() {
    for (cell_size, hysteresis) in [
        (0.0, 1.0),
        (f32::NAN, 1.0),
        (1.0, 0.9),
        (1.0, f32::INFINITY),
    ] {
        assert!(
            Relevancy::new(Config {
                cell_size,
                hysteresis
            })
            .is_err()
        );
    }
}

#[test]
fn enter_and_leave_with_hysteresis() {
    let mut r = engine();
    r.upsert_topic(T, place(0, 0.0, 10.0));
    r.set_position(P, pos(0, 20.0));
    assert_eq!(tick(&mut r), []);

    r.set_position(P, pos(0, 10.0)); // d = r: discovered
    assert_eq!(tick(&mut r), [change(ChangeKind::Discovered)]);

    r.set_position(P, pos(0, 14.0)); // r < d <= r·k: still subscribed
    assert_eq!(tick(&mut r), []);

    r.set_position(P, pos(0, 15.5)); // d > r·k: lost
    assert_eq!(tick(&mut r), [change(ChangeKind::Lost)]);

    r.set_position(P, pos(0, 14.0)); // inside the hysteresis band: not rediscovered
    assert_eq!(tick(&mut r), []);
}

#[test]
fn moving_topic_reaches_static_player() {
    let mut r = engine();
    r.set_position(P, pos(0, 100.0));
    r.upsert_topic(T, place(0, 0.0, 10.0));
    assert_eq!(tick(&mut r), []);
    r.upsert_topic(T, place(0, 95.0, 10.0));
    assert_eq!(tick(&mut r), [change(ChangeKind::Discovered)]);
    r.upsert_topic(T, place(0, 95.0, 1.0)); // radius shrinks below d / k
    assert_eq!(tick(&mut r), [change(ChangeKind::Lost)]);
}

#[test]
fn different_worlds_never_match() {
    let mut r = engine();
    r.upsert_topic(T, place(0, 0.0, 10.0));
    r.set_position(P, pos(1, 0.0));
    assert_eq!(tick(&mut r), []);
    r.set_position(P, pos(0, 0.0));
    assert_eq!(tick(&mut r), [change(ChangeKind::Discovered)]);
    r.set_position(P, pos(1, 0.0)); // world change: lost even at distance 0
    assert_eq!(tick(&mut r), [change(ChangeKind::Lost)]);
}

#[test]
fn explicit_subscription_is_sticky() {
    let mut r = engine();
    r.upsert_topic(T, place(0, 0.0, 10.0));
    assert_eq!(r.subscribe(P, T), Some(change(ChangeKind::Discovered)));
    assert_eq!(r.subscribe(P, T), None);

    // Relevancy adds then drops it: no visible change, explicit holds it.
    r.set_position(P, pos(0, 0.0));
    assert_eq!(tick(&mut r), []);
    r.set_position(P, pos(0, 100.0));
    assert_eq!(tick(&mut r), []);
    assert!(r.is_subscribed(P, T));

    // Back in range, then the explicit subscription goes: relevancy still holds it.
    r.set_position(P, pos(0, 0.0));
    assert_eq!(tick(&mut r), []);
    assert_eq!(r.unsubscribe(P, T), None);
    assert!(r.is_subscribed(P, T));
    r.set_position(P, pos(0, 100.0));
    assert_eq!(tick(&mut r), [change(ChangeKind::Lost)]);
}

#[test]
fn clear_position_drops_relevancy_but_keeps_explicit() {
    let mut r = engine();
    let other = TopicAlias(11);
    r.upsert_topic(T, place(0, 0.0, 10.0));
    r.upsert_topic(other, place(0, 0.0, 10.0));
    r.set_position(P, pos(0, 0.0));
    assert_eq!(tick(&mut r).len(), 2);
    r.subscribe(P, other);
    r.clear_position(P);
    assert_eq!(tick(&mut r), [change(ChangeKind::Lost)]);
    assert!(r.is_subscribed(P, other));
}

#[test]
fn removals_forget_silently() {
    let mut r = engine();
    r.upsert_topic(T, place(0, 0.0, 10.0));
    r.set_position(P, pos(0, 0.0));
    tick(&mut r);
    r.remove_topic(T);
    assert!(!r.is_subscribed(P, T));
    assert_eq!(tick(&mut r), []);
    assert!(r.relevant_by_topic.is_empty());

    r.upsert_topic(T, place(0, 0.0, 10.0));
    tick(&mut r);
    r.subscribe(ClientId(2), T);
    r.remove_client(P);
    r.remove_client(ClientId(2));
    assert_eq!(tick(&mut r), []);
    assert!(r.relevant_by_topic.is_empty() && r.explicit_by_topic.is_empty());
}

// ---------------------------------------------------------------- oracle property test

#[derive(Debug, Clone)]
enum Op {
    SetPos(u32, Position),
    Clear(u32),
    RemoveClient(u32),
    Upsert(u32, WorldPlacement),
    RemoveTopic(u32),
    Sub(u32, u32),
    Unsub(u32, u32),
    Tick,
}

fn op() -> impl Strategy<Value = Op> {
    let id = 0u32..6;
    let p = (0u32..2, -40.0f32..40.0, -40.0f32..40.0, -5.0f32..5.0)
        .prop_map(|(world, x, y, z)| Position { world, x, y, z });
    let pl = (p.clone(), 0.5f32..30.0)
        .prop_map(|(position, radius)| WorldPlacement { position, radius });
    prop_oneof![
        4 => (id.clone(), p).prop_map(|(c, p)| Op::SetPos(c, p)),
        1 => id.clone().prop_map(Op::Clear),
        1 => id.clone().prop_map(Op::RemoveClient),
        3 => (id.clone(), pl).prop_map(|(t, p)| Op::Upsert(t, p)),
        1 => id.clone().prop_map(Op::RemoveTopic),
        1 => (id.clone(), id.clone()).prop_map(|(c, t)| Op::Sub(c, t)),
        1 => (id.clone(), id).prop_map(|(c, t)| Op::Unsub(c, t)),
        3 => Just(Op::Tick),
    ]
}

proptest! {
    /// After every tick, compared against a brute-force check of every (player, topic) pair:
    /// - every topic within r is subscribed, none beyond r·k or in another world is;
    /// - replaying the emitted changes reproduces exactly the engine's subscriptions.
    #[test]
    fn matches_brute_force(ops in proptest::collection::vec(op(), 1..120)) {
        let k = 1.5;
        let mut r = engine();
        let mut positions: HashMap<u32, Position> = HashMap::new();
        let mut topics: HashMap<u32, WorldPlacement> = HashMap::new();
        let mut model: BTreeSet<(u32, u32)> = BTreeSet::new(); // replayed changes
        let mut out = Vec::new();
        for op in ops {
            match op {
                Op::SetPos(c, p) => { r.set_position(ClientId(c), p); positions.insert(c, p); }
                Op::Clear(c) => { r.clear_position(ClientId(c)); positions.remove(&c); }
                Op::RemoveClient(c) => {
                    r.remove_client(ClientId(c));
                    positions.remove(&c);
                    model.retain(|&(mc, _)| mc != c);
                }
                Op::Upsert(t, p) => { r.upsert_topic(TopicAlias(t), p); topics.insert(t, p); }
                Op::RemoveTopic(t) => {
                    r.remove_topic(TopicAlias(t));
                    topics.remove(&t);
                    model.retain(|&(_, mt)| mt != t);
                }
                Op::Sub(c, t) => out.extend(r.subscribe(ClientId(c), TopicAlias(t))),
                Op::Unsub(c, t) => out.extend(r.unsubscribe(ClientId(c), TopicAlias(t))),
                Op::Tick => {
                    r.tick(&mut out);
                    for (c, p) in &positions {
                        for (t, tp) in &topics {
                            let rel = r.players[&ClientId(*c)].relevant.contains(&TopicAlias(*t));
                            if within(p, &tp.position, tp.radius) {
                                prop_assert!(rel, "missed: player {c} topic {t}");
                            }
                            if !within(p, &tp.position, tp.radius * k) {
                                prop_assert!(!rel, "stale: player {c} topic {t}");
                            }
                        }
                    }
                    for (c, p) in &r.players {
                        if p.position.is_none() {
                            prop_assert!(p.relevant.is_empty(), "no position but relevant: {c:?}");
                        }
                    }
                }
            }
            for ch in out.drain(..) {
                let key = (ch.client.0, ch.topic.0);
                let fresh = match ch.kind {
                    ChangeKind::Discovered => model.insert(key),
                    ChangeKind::Lost => model.remove(&key),
                };
                prop_assert!(fresh, "duplicate change {ch:?}");
            }
            let engine_view: BTreeSet<(u32, u32)> = r
                .players
                .iter()
                .flat_map(|(c, p)| p.relevant.union(&p.explicit).map(move |t| (c.0, t.0)))
                .collect();
            prop_assert_eq!(&engine_view, &model);
        }
    }
}
