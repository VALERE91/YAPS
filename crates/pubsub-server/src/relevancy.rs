//! Drives the sans-IO relevancy engine from one task: applies position updates (latest wins),
//! explicit player subscriptions and topic lifecycle, ticks at the configured rate, and turns
//! subscription changes into shard commands.
//!
//! Hierarchies: a placed topic (root) is an engine entry. Its descendants are attached to it
//! (the registry picks the nearest placed ancestor): a plain child follows the root's
//! subscriptions (entering the root's range subscribes to it too, including children created
//! later), and a child with its own radius is its own engine entry whose position follows the
//! root's (level of detail by distance).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use pubsub_proto::{ClientId, Entity, LatestWins, PositionUpdate, TopicAlias, WorldPlacement};
use pubsub_relevancy::{Change, ChangeKind, Relevancy};
use tokio::sync::mpsc;
use tracing::debug;

use crate::server::State;
use crate::shard::ShardCmd;

/// Control commands (reliable, low rate).
#[derive(Debug, Clone, Copy)]
pub(crate) enum RelCmd {
    AddPlayer(ClientId),
    RemoveClient(ClientId),
    WorldTopic(TopicAlias, WorldPlacement),
    RemoveTopic(TopicAlias),
    Clear(ClientId),
    Subscribe(ClientId, TopicAlias),
    Unsubscribe(ClientId, TopicAlias),
    /// `topic` inherits `root`'s placement, with its own `radius` or the root's.
    Attach {
        topic: TopicAlias,
        root: TopicAlias,
        radius: Option<f32>,
    },
    /// `topic` no longer has a placed ancestor.
    Detach(TopicAlias),
}

/// A position update received on a dedicated server's datagrams (droppable).
#[derive(Debug)]
pub(crate) struct PosCmd {
    pub(crate) sender: ClientId,
    pub(crate) update: PositionUpdate,
}

struct Driver {
    engine: Relevancy,
    latest: LatestWins,
    players: HashSet<ClientId>,
    world_topics: HashSet<TopicAlias>,
    changes: Vec<Change>,
    tree: Tree,
}

/// Placed roots and the descendants attached to them.
#[derive(Default)]
struct Tree {
    /// Current placement of each root.
    placements: HashMap<TopicAlias, WorldPlacement>,
    /// Root -> attached descendants and their own radius (`None`: follows the root).
    children: HashMap<TopicAlias, HashMap<TopicAlias, Option<f32>>>,
    /// Descendant -> its root and own radius.
    parent: HashMap<TopicAlias, (TopicAlias, Option<f32>)>,
    /// Players subscribed to each engine entry (roots, children with a radius), from the
    /// changes applied so far.
    subs: HashMap<TopicAlias, HashSet<ClientId>>,
}

fn change(client: ClientId, topic: TopicAlias, kind: ChangeKind) -> Change {
    Change {
        client,
        topic,
        kind,
    }
}

pub(crate) async fn run(
    state: Arc<State>,
    engine: Relevancy,
    tick: Duration,
    mut ctrl: mpsc::UnboundedReceiver<RelCmd>,
    mut pos: mpsc::Receiver<PosCmd>,
) {
    let mut d = Driver {
        engine,
        latest: LatestWins::default(),
        players: HashSet::new(),
        world_topics: HashSet::new(),
        changes: Vec::new(),
        tree: Tree::default(),
    };
    let mut interval = tokio::time::interval(tick);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            cmd = ctrl.recv() => match cmd {
                Some(cmd) => d.control(cmd),
                None => return,
            },
            Some(p) = pos.recv() => d.position(&p),
            _ = interval.tick() => d.engine.tick(&mut d.changes),
        }
        if !d.changes.is_empty() {
            d.expand();
            apply(&state, &mut d.changes).await;
        }
    }
}

impl Driver {
    fn control(&mut self, cmd: RelCmd) {
        match cmd {
            RelCmd::AddPlayer(c) => {
                self.players.insert(c);
            }
            RelCmd::RemoveClient(c) => {
                self.players.remove(&c);
                self.latest.forget(Entity::Client(c));
                self.engine.remove_client(c);
                // shortcut: scans every engine entry per disconnect; keep a per-client index
                // if disconnect storms over many topics show up in profiles.
                for subs in self.tree.subs.values_mut() {
                    subs.remove(&c);
                }
            }
            RelCmd::WorldTopic(t, p) => {
                self.world_topics.insert(t);
                self.place(t, p);
            }
            RelCmd::RemoveTopic(t) => {
                self.world_topics.remove(&t);
                self.latest.forget(Entity::Topic(t));
                // Its subscribers hear about it from the shard (TopicLost); its children lose
                // it here (while its subscriber list still exists), and the registry
                // re-attaches them if another ancestor is placed.
                let children: Vec<_> = self
                    .tree
                    .children
                    .get(&t)
                    .map(|c| c.keys().copied().collect())
                    .unwrap_or_default();
                for child in children {
                    self.detach(child, true);
                }
                self.tree.children.remove(&t);
                self.tree.placements.remove(&t);
                self.detach(t, false);
                self.tree.subs.remove(&t);
                self.engine.remove_topic(t);
            }
            RelCmd::Attach {
                topic,
                root,
                radius,
            } => self.attach(topic, root, radius),
            RelCmd::Detach(t) => self.detach(t, true),
            RelCmd::Clear(c) => self.engine.clear_position(c),
            RelCmd::Subscribe(c, t) => self.changes.extend(self.engine.subscribe(c, t)),
            RelCmd::Unsubscribe(c, t) => self.changes.extend(self.engine.unsubscribe(c, t)),
        }
    }

    fn position(&mut self, p: &PosCmd) {
        let known = match p.update.entity() {
            Entity::Client(c) => self.players.contains(&c),
            Entity::Topic(t) => self.world_topics.contains(&t),
        };
        if !known {
            debug!(sender = p.sender.0, entity = ?p.update.entity(), "position for unknown entity dropped");
            return;
        }
        if !self.latest.accept(p.sender, &p.update) {
            return;
        }
        match p.update {
            PositionUpdate::Client {
                client, position, ..
            } => self.engine.set_position(client, position),
            PositionUpdate::Topic {
                topic, placement, ..
            } => self.place(topic, placement),
        }
    }

    /// Moves a root, and its children that have a radius of their own.
    fn place(&mut self, root: TopicAlias, p: WorldPlacement) {
        self.engine.upsert_topic(root, p);
        self.tree.placements.insert(root, p);
        if let Some(children) = self.tree.children.get(&root) {
            for (&child, &radius) in children {
                if let Some(radius) = radius {
                    self.engine.upsert_topic(
                        child,
                        WorldPlacement {
                            position: p.position,
                            radius,
                        },
                    );
                }
            }
        }
    }

    fn attach(&mut self, topic: TopicAlias, root: TopicAlias, radius: Option<f32>) {
        self.detach(topic, true);
        self.tree
            .children
            .entry(root)
            .or_default()
            .insert(topic, radius);
        self.tree.parent.insert(topic, (root, radius));
        match radius {
            // Whoever already sees the root gets the new child now.
            None => {
                for &c in self.tree.subs.get(&root).into_iter().flatten() {
                    self.changes.push(change(c, topic, ChangeKind::Discovered));
                }
            }
            Some(radius) => {
                if let Some(p) = self.tree.placements.get(&root) {
                    let placement = WorldPlacement {
                        position: p.position,
                        radius,
                    };
                    self.engine.upsert_topic(topic, placement);
                }
            }
        }
    }

    /// Unhooks `topic` from its root; with `notify`, its current subscribers lose it.
    fn detach(&mut self, topic: TopicAlias, notify: bool) {
        let Some((root, radius)) = self.tree.parent.remove(&topic) else {
            return;
        };
        if let Some(c) = self.tree.children.get_mut(&root) {
            c.remove(&topic);
        }
        let subs: Vec<ClientId> = if radius.is_some() {
            self.engine.remove_topic(topic);
            self.tree
                .subs
                .remove(&topic)
                .map(|s| s.into_iter().collect())
                .unwrap_or_default()
        } else {
            self.tree
                .subs
                .get(&root)
                .map(|s| s.iter().copied().collect())
                .unwrap_or_default()
        };
        if notify {
            for c in subs {
                self.changes.push(change(c, topic, ChangeKind::Lost));
            }
        }
    }

    /// Records engine subscriptions, and extends a root's changes to its plain children.
    fn expand(&mut self) {
        let mut extra = Vec::new();
        for ch in &self.changes {
            let is_entry = self.tree.placements.contains_key(&ch.topic)
                || self
                    .tree
                    .parent
                    .get(&ch.topic)
                    .is_some_and(|(_, r)| r.is_some());
            if !is_entry {
                continue;
            }
            let subs = self.tree.subs.entry(ch.topic).or_default();
            let fresh = match ch.kind {
                ChangeKind::Discovered => subs.insert(ch.client),
                ChangeKind::Lost => subs.remove(&ch.client),
            };
            if !fresh {
                continue;
            }
            for (&child, radius) in self.tree.children.get(&ch.topic).into_iter().flatten() {
                if radius.is_none() {
                    extra.push(change(ch.client, child, ch.kind));
                }
            }
        }
        self.changes.extend(extra);
    }
}

async fn apply(state: &State, changes: &mut Vec<Change>) {
    for ch in changes.drain(..) {
        let cmd = match ch.kind {
            ChangeKind::Discovered => {
                let Some(peer) = state.peer(ch.client) else {
                    continue;
                };
                ShardCmd::Subscribe {
                    topic: ch.topic,
                    peer,
                }
            }
            ChangeKind::Lost => ShardCmd::Unsubscribe {
                topic: ch.topic,
                client: ch.client,
            },
        };
        state.shards.send(ch.topic, cmd).await;
    }
}
