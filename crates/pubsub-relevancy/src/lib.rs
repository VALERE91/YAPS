//! Sans-IO relevancy: decides which players are subscribed to which world-based topics,
//! using squared distance with hysteresis on a uniform 3D grid.
//!
//! A player discovers a topic when `d² ≤ r²` and loses it when `d² > (r·k)²` (or when they are
//! in different worlds). Positions are applied immediately but evaluated on [`Relevancy::tick`],
//! which only re-checks what moved since the last tick.
//!
//! The engine also tracks explicit subscriptions (made by dedicated servers), so a player only
//! loses a topic when neither relevancy nor an explicit subscription holds it. It is therefore
//! the source of truth for player subscriptions; it does not know topic names or reliability.

mod grid;

use std::collections::{HashMap, HashSet};
use std::fmt;

use pubsub_proto::{ClientId, Position, TopicAlias, WorldPlacement};

use grid::{CellKey, Grid};

/// Engine configuration.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Config {
    /// Grid cell edge length. Best close to the typical topic radius.
    pub cell_size: f32,
    /// Hysteresis factor `k ≥ 1`: a topic is lost beyond `radius · k`.
    pub hysteresis: f32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            cell_size: 64.0,
            hysteresis: 1.1,
        }
    }
}

/// Rejected [`Config`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidConfig(&'static str);

impl fmt::Display for InvalidConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid relevancy config: {}", self.0)
    }
}

impl std::error::Error for InvalidConfig {}

/// Direction of a subscription change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChangeKind {
    /// The player is now subscribed: send `TopicDiscovered`.
    Discovered,
    /// The player is no longer subscribed: send `TopicLost`.
    Lost,
}

/// A change of a player's effective subscriptions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Change {
    /// Player.
    pub client: ClientId,
    /// Topic.
    pub topic: TopicAlias,
    /// Discovered or lost.
    pub kind: ChangeKind,
}

#[derive(Debug)]
struct TopicState {
    placement: WorldPlacement,
    cell: CellKey,
}

#[derive(Debug, Default)]
struct PlayerState {
    position: Option<(Position, CellKey)>,
    relevant: HashSet<TopicAlias>,
    explicit: HashSet<TopicAlias>,
}

/// The relevancy engine. Single-threaded; the server drives it from one task.
// shortcut: std SipHash maps; swap for a faster hasher if profiling shows hashing hot.
#[derive(Debug)]
pub struct Relevancy {
    hysteresis: f32,
    topic_grid: Grid<TopicAlias>,
    player_grid: Grid<ClientId>,
    topics: HashMap<TopicAlias, TopicState>,
    players: HashMap<ClientId, PlayerState>,
    relevant_by_topic: HashMap<TopicAlias, HashSet<ClientId>>,
    explicit_by_topic: HashMap<TopicAlias, HashSet<ClientId>>,
    // shortcut: per-world max radius only grows, so removing a huge topic keeps queries wide
    // until restart. Track a radius histogram if worlds mix tiny and huge radii over time.
    max_radius: HashMap<u32, f32>,
    dirty_players: HashSet<ClientId>,
    dirty_topics: HashSet<TopicAlias>,
}

fn within(a: &Position, b: &Position, radius: f32) -> bool {
    let (dx, dy, dz) = (a.x - b.x, a.y - b.y, a.z - b.z);
    a.world == b.world && dx * dx + dy * dy + dz * dz <= radius * radius
}

impl Relevancy {
    /// Creates an empty engine.
    ///
    /// # Errors
    /// If `cell_size` is not finite and positive, or `hysteresis` is not finite and `≥ 1`.
    pub fn new(config: Config) -> Result<Self, InvalidConfig> {
        if !(config.cell_size.is_finite() && config.cell_size > 0.0) {
            return Err(InvalidConfig("cell_size must be finite and > 0"));
        }
        if !(config.hysteresis.is_finite() && config.hysteresis >= 1.0) {
            return Err(InvalidConfig("hysteresis must be finite and >= 1"));
        }
        Ok(Self {
            hysteresis: config.hysteresis,
            topic_grid: Grid::new(config.cell_size),
            player_grid: Grid::new(config.cell_size),
            topics: HashMap::new(),
            players: HashMap::new(),
            relevant_by_topic: HashMap::new(),
            explicit_by_topic: HashMap::new(),
            max_radius: HashMap::new(),
            dirty_players: HashSet::new(),
            dirty_topics: HashSet::new(),
        })
    }

    /// Sets a player's position (from `SetClientPosition`). Evaluated on the next tick.
    pub fn set_position(&mut self, client: ClientId, position: Position) {
        let key = self.player_grid.key(&position);
        let p = self.players.entry(client).or_default();
        match p.position {
            Some((_, old)) if old == key => {}
            Some((_, old)) => {
                self.player_grid.remove(old, client);
                self.player_grid.insert(key, client);
            }
            None => self.player_grid.insert(key, client),
        }
        p.position = Some((position, key));
        self.dirty_players.insert(client);
    }

    /// Removes a player from relevancy (from `ClearClientPosition`). On the next tick it loses
    /// every topic relevancy gave it; explicit subscriptions stay.
    pub fn clear_position(&mut self, client: ClientId) {
        if let Some(p) = self.players.get_mut(&client)
            && let Some((_, key)) = p.position.take()
        {
            self.player_grid.remove(key, client);
            self.dirty_players.insert(client);
        }
    }

    /// Forgets a disconnected player entirely. Emits nothing: the client is gone.
    pub fn remove_client(&mut self, client: ClientId) {
        let Some(p) = self.players.remove(&client) else {
            return;
        };
        if let Some((_, key)) = p.position {
            self.player_grid.remove(key, client);
        }
        for t in &p.relevant {
            remove_from(&mut self.relevant_by_topic, *t, client);
        }
        for t in &p.explicit {
            remove_from(&mut self.explicit_by_topic, *t, client);
        }
        self.dirty_players.remove(&client);
    }

    /// Adds a world-based topic, or moves / resizes it. Evaluated on the next tick.
    pub fn upsert_topic(&mut self, topic: TopicAlias, placement: WorldPlacement) {
        let key = self.topic_grid.key(&placement.position);
        let world = placement.position.world;
        let max = self.max_radius.entry(world).or_insert(0.0);
        *max = max.max(placement.radius);
        if let Some(t) = self.topics.get_mut(&topic) {
            if t.cell != key {
                self.topic_grid.remove(t.cell, topic);
                self.topic_grid.insert(key, topic);
                t.cell = key;
            }
            t.placement = placement;
        } else {
            self.topic_grid.insert(key, topic);
            self.topics.insert(
                topic,
                TopicState {
                    placement,
                    cell: key,
                },
            );
        }
        self.dirty_topics.insert(topic);
    }

    /// Forgets a deleted topic (world-based or not), including explicit subscriptions to it.
    /// Emits nothing: the broker notifies every subscriber of the deletion itself.
    pub fn remove_topic(&mut self, topic: TopicAlias) {
        if let Some(t) = self.topics.remove(&topic) {
            self.topic_grid.remove(t.cell, topic);
        }
        for c in self.relevant_by_topic.remove(&topic).unwrap_or_default() {
            if let Some(p) = self.players.get_mut(&c) {
                p.relevant.remove(&topic);
            }
        }
        for c in self.explicit_by_topic.remove(&topic).unwrap_or_default() {
            if let Some(p) = self.players.get_mut(&c) {
                p.explicit.remove(&topic);
            }
        }
        self.dirty_topics.remove(&topic);
    }

    /// Explicit subscription (from `SubscribeClient`). Takes effect immediately; returns the
    /// change if the player was not already subscribed.
    pub fn subscribe(&mut self, client: ClientId, topic: TopicAlias) -> Option<Change> {
        let p = self.players.entry(client).or_default();
        if !p.explicit.insert(topic) {
            return None;
        }
        self.explicit_by_topic
            .entry(topic)
            .or_default()
            .insert(client);
        (!p.relevant.contains(&topic)).then_some(Change {
            client,
            topic,
            kind: ChangeKind::Discovered,
        })
    }

    /// Removes an explicit subscription (from `UnsubscribeClient`). Returns the change if the
    /// player is no longer subscribed at all.
    pub fn unsubscribe(&mut self, client: ClientId, topic: TopicAlias) -> Option<Change> {
        let p = self.players.get_mut(&client)?;
        if !p.explicit.remove(&topic) {
            return None;
        }
        remove_from(&mut self.explicit_by_topic, topic, client);
        (!p.relevant.contains(&topic)).then_some(Change {
            client,
            topic,
            kind: ChangeKind::Lost,
        })
    }

    /// True if `client` is currently subscribed to `topic` (by relevancy or explicitly).
    #[must_use]
    pub fn is_subscribed(&self, client: ClientId, topic: TopicAlias) -> bool {
        self.players
            .get(&client)
            .is_some_and(|p| p.relevant.contains(&topic) || p.explicit.contains(&topic))
    }

    /// Re-evaluates every player and topic that changed since the last tick, appending the
    /// resulting subscription changes to `out`.
    pub fn tick(&mut self, out: &mut Vec<Change>) {
        for c in std::mem::take(&mut self.dirty_players) {
            self.eval_player(c, out);
        }
        for t in std::mem::take(&mut self.dirty_topics) {
            self.eval_topic(t, out);
        }
    }

    fn eval_player(&mut self, client: ClientId, out: &mut Vec<Change>) {
        let Some(p) = self.players.get(&client) else {
            return;
        };
        let Some((pos, _)) = p.position else {
            let lost: Vec<_> = p.relevant.iter().copied().collect();
            for t in lost {
                self.leave(client, t, out);
            }
            return;
        };
        let lost: Vec<_> = p
            .relevant
            .iter()
            .copied()
            .filter(|t| {
                self.topics.get(t).is_none_or(|ts| {
                    let r = ts.placement.radius * self.hysteresis;
                    !within(&pos, &ts.placement.position, r)
                })
            })
            .collect();
        let mut found = Vec::new();
        let max = self.max_radius.get(&pos.world).copied().unwrap_or(0.0);
        self.topic_grid.query(&pos, max, |t| {
            if !p.relevant.contains(&t)
                && let Some(ts) = self.topics.get(&t)
                && within(&pos, &ts.placement.position, ts.placement.radius)
            {
                found.push(t);
            }
        });
        for t in lost {
            self.leave(client, t, out);
        }
        for t in found {
            self.enter(client, t, out);
        }
    }

    fn eval_topic(&mut self, topic: TopicAlias, out: &mut Vec<Change>) {
        let Some(ts) = self.topics.get(&topic) else {
            return;
        };
        let WorldPlacement { position, radius } = ts.placement;
        let outer = radius * self.hysteresis;
        let lost: Vec<_> = self
            .relevant_by_topic
            .get(&topic)
            .into_iter()
            .flatten()
            .copied()
            .filter(|c| {
                self.players
                    .get(c)
                    .and_then(|p| p.position)
                    .is_none_or(|(pp, _)| !within(&pp, &position, outer))
            })
            .collect();
        let mut found = Vec::new();
        self.player_grid.query(&position, radius, |c| {
            if let Some(p) = self.players.get(&c)
                && let Some((pp, _)) = p.position
                && !p.relevant.contains(&topic)
                && within(&pp, &position, radius)
            {
                found.push(c);
            }
        });
        for c in lost {
            self.leave(c, topic, out);
        }
        for c in found {
            self.enter(c, topic, out);
        }
    }

    fn enter(&mut self, client: ClientId, topic: TopicAlias, out: &mut Vec<Change>) {
        let Some(p) = self.players.get_mut(&client) else {
            return;
        };
        if !p.relevant.insert(topic) {
            return;
        }
        self.relevant_by_topic
            .entry(topic)
            .or_default()
            .insert(client);
        if !p.explicit.contains(&topic) {
            out.push(Change {
                client,
                topic,
                kind: ChangeKind::Discovered,
            });
        }
    }

    fn leave(&mut self, client: ClientId, topic: TopicAlias, out: &mut Vec<Change>) {
        let Some(p) = self.players.get_mut(&client) else {
            return;
        };
        if !p.relevant.remove(&topic) {
            return;
        }
        remove_from(&mut self.relevant_by_topic, topic, client);
        if !p.explicit.contains(&topic) {
            out.push(Change {
                client,
                topic,
                kind: ChangeKind::Lost,
            });
        }
    }
}

fn remove_from(map: &mut HashMap<TopicAlias, HashSet<ClientId>>, topic: TopicAlias, c: ClientId) {
    if let Some(set) = map.get_mut(&topic) {
        set.remove(&c);
        if set.is_empty() {
            map.remove(&topic);
        }
    }
}

#[cfg(test)]
mod tests;
