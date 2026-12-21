//! Topic shards: each task owns the topics with `alias % N == shard`, so the data path takes no
//! lock. A shard's channel is the inbox of its topics. Publishing fans the payload out to every
//! subscriber's outbox as a ref-counted `Bytes` (no copy).
//!
//! An object (root plus field topics) lives in one shard: the registry gives its field topics
//! aliases in the root's shard. An update on the root is a batch of field entries; each
//! subscriber gets the entries of the levels of detail it sees, as one batch. Its audience
//! per level is the subscriber set of one field topic of that level (relevancy subscribes a
//! level's fields together).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use pubsub_proto::{
    ClientId, Reliability, Role, ServerMessage, TopicAlias, TopicName, XorEncoder, put_batch_entry,
    read_batch,
};
use tokio::sync::mpsc;
use tracing::trace;

use crate::metrics::Metrics;
use crate::peer::Peer;

/// Commands a shard executes, in order.
#[derive(Debug)]
pub(crate) enum ShardCmd {
    Create {
        topic: TopicAlias,
        name: TopicName,
        reliability: Reliability,
    },
    /// An object's root and field topics, created together.
    CreateObject {
        root: TopicAlias,
        name: TopicName,
        levels: usize,
        fields: Vec<FieldSpec>,
    },
    Delete {
        topic: TopicAlias,
    },
    Publish {
        topic: TopicAlias,
        /// Channel the message arrived on; must match the topic's reliability.
        channel: Reliability,
        from: ClientId,
        role: Role,
        payload: Bytes,
    },
    Subscribe {
        topic: TopicAlias,
        peer: Arc<Peer>,
    },
    Unsubscribe {
        topic: TopicAlias,
        client: ClientId,
    },
    RemoveClient {
        client: ClientId,
    },
}

/// One field topic of a new object.
#[derive(Debug)]
pub(crate) struct FieldSpec {
    pub(crate) alias: TopicAlias,
    pub(crate) name: TopicName,
    pub(crate) reliability: Reliability,
    pub(crate) level: u8,
}

/// Senders to every shard.
#[derive(Debug, Clone)]
pub(crate) struct Shards(Vec<mpsc::Sender<ShardCmd>>);

impl Shards {
    /// Spawns `n` shard tasks with `capacity`-deep inboxes. `xor_keyframe`: see
    /// [`Config::xor_delta_keyframe`](crate::Config::xor_delta_keyframe).
    pub(crate) fn spawn(
        n: usize,
        capacity: usize,
        xor_keyframe: Option<u32>,
        metrics: &Arc<Metrics>,
    ) -> Self {
        Self(
            (0..n)
                .map(|_| {
                    let (tx, rx) = mpsc::channel(capacity);
                    tokio::spawn(run(rx, xor_keyframe, metrics.clone()));
                    tx
                })
                .collect(),
        )
    }

    pub(crate) fn of(&self, topic: TopicAlias) -> &mpsc::Sender<ShardCmd> {
        // u32 -> usize is lossless on every supported target.
        &self.0[topic.0 as usize % self.0.len()]
    }

    /// Sends to the shard owning `topic`, waiting if its inbox is full.
    pub(crate) async fn send(&self, topic: TopicAlias, cmd: ShardCmd) {
        // Shards only stop when the runtime shuts down.
        let _ = self.of(topic).send(cmd).await;
    }

    pub(crate) async fn remove_client(&self, client: ClientId) {
        for s in &self.0 {
            let _ = s.send(ShardCmd::RemoveClient { client }).await;
        }
    }
}

#[derive(Debug)]
struct Topic {
    name: TopicName,
    reliability: Reliability,
    subscribers: HashMap<ClientId, Arc<Peer>>,
    /// Last published value and its publisher, delivered to new subscribers.
    retained: Option<(ClientId, Bytes)>,
    /// Set on an object root.
    object: Option<Object>,
    /// On a field topic: its object root.
    field_of: Option<TopicAlias>,
    /// Delta encoder of a plain unreliable topic, when XOR delta is on.
    xor: Option<XorEncoder>,
}

#[derive(Debug)]
struct Object {
    /// Field topics: reliability and level of detail.
    fields: HashMap<TopicAlias, (Reliability, u8)>,
    /// One field topic per level whose subscribers are that level's audience (`None` if the
    /// level has no field). Level 0's audience is the root's subscribers.
    reps: Vec<Option<TopicAlias>>,
    /// Highest level each subscriber already got a snapshot of.
    seen: HashMap<ClientId, u8>,
}

impl Topic {
    fn new(name: TopicName, reliability: Reliability) -> Self {
        Self {
            name,
            reliability,
            subscribers: HashMap::new(),
            retained: None,
            object: None,
            field_of: None,
            xor: None,
        }
    }
}

#[derive(Debug)]
struct Shard {
    metrics: Arc<Metrics>,
    topics: HashMap<TopicAlias, Topic>,
    /// Reverse index so a disconnect costs O(its subscriptions), not O(topics).
    by_client: HashMap<ClientId, HashSet<TopicAlias>>,
    /// Object subscriptions changed in this batch of commands: snapshots to send after it, so
    /// a level's fields subscribed together get one snapshot.
    snapshots: Vec<(TopicAlias, Arc<Peer>)>,
    xor_keyframe: Option<u32>,
}

async fn run(mut rx: mpsc::Receiver<ShardCmd>, xor_keyframe: Option<u32>, metrics: Arc<Metrics>) {
    let mut shard = Shard {
        metrics,
        xor_keyframe,
        topics: HashMap::new(),
        by_client: HashMap::new(),
        snapshots: Vec::new(),
    };
    let mut cmds = Vec::with_capacity(256);
    while rx.recv_many(&mut cmds, 256).await > 0 {
        for cmd in cmds.drain(..) {
            shard.handle(cmd);
        }
        shard.send_snapshots();
    }
}

impl Shard {
    fn handle(&mut self, cmd: ShardCmd) {
        match cmd {
            ShardCmd::Create {
                topic,
                name,
                reliability,
            } => {
                let xor = self
                    .xor_keyframe
                    .filter(|_| reliability == Reliability::Unreliable);
                self.topics.entry(topic).or_insert_with(|| Topic {
                    xor: xor.map(|_| XorEncoder::default()),
                    ..Topic::new(name, reliability)
                });
            }
            ShardCmd::CreateObject {
                root,
                name,
                levels,
                fields,
            } => self.create_object(root, name, levels, fields),
            ShardCmd::Delete { topic } => {
                let Some(t) = self.topics.remove(&topic) else {
                    return;
                };
                for (c, peer) in t.subscribers {
                    if let Some(s) = self.by_client.get_mut(&c) {
                        s.remove(&topic);
                    }
                    lost(&peer, topic, t.reliability);
                }
            }
            ShardCmd::Publish {
                topic,
                channel,
                from,
                role,
                payload,
            } => self.publish(topic, channel, from, role, payload),
            ShardCmd::Subscribe { topic, peer } => {
                let Some(t) = self.topics.get_mut(&topic) else {
                    return;
                };
                if t.subscribers.contains_key(&peer.id) {
                    return;
                }
                peer.outbox.push_control(ServerMessage::TopicDiscovered {
                    topic,
                    name: t.name.clone(),
                    reliability: t.reliability,
                    object: t.object.is_some(),
                });
                if let Some(root) = t.field_of.or(t.object.is_some().then_some(topic)) {
                    self.snapshots.push((root, peer.clone()));
                } else if let Some((publisher, payload)) = &t.retained
                    && *publisher != peer.id
                    && peer.send_data(
                        t.reliability,
                        topic,
                        *publisher,
                        // The encoder's last payload is the retained one, as a keyframe.
                        t.xor
                            .as_ref()
                            .and_then(XorEncoder::current_key)
                            .unwrap_or_else(|| payload.clone()),
                    )
                {
                    Metrics::add(&self.metrics.kicks, 1);
                }
                self.by_client.entry(peer.id).or_default().insert(topic);
                t.subscribers.insert(peer.id, peer);
            }
            ShardCmd::Unsubscribe { topic, client } => {
                if let Some(t) = self.topics.get_mut(&topic)
                    && let Some(peer) = t.subscribers.remove(&client)
                {
                    if let Some(s) = self.by_client.get_mut(&client) {
                        s.remove(&topic);
                    }
                    lost(&peer, topic, t.reliability);
                    if let Some(root) = t.field_of.or(t.object.is_some().then_some(topic)) {
                        self.snapshots.push((root, peer));
                    }
                }
            }
            ShardCmd::RemoveClient { client } => {
                for topic in self.by_client.remove(&client).unwrap_or_default() {
                    if let Some(t) = self.topics.get_mut(&topic) {
                        t.subscribers.remove(&client);
                        if let Some(o) = &mut t.object {
                            o.seen.remove(&client);
                        }
                    }
                }
            }
        }
    }

    fn publish(
        &mut self,
        topic: TopicAlias,
        channel: Reliability,
        from: ClientId,
        role: Role,
        payload: Bytes,
    ) {
        let m = &self.metrics;
        let Some(t) = self.topics.get_mut(&topic) else {
            trace!(topic = topic.0, "publish to unknown topic dropped");
            return Metrics::add(&m.dropped, 1);
        };
        if t.object.is_some() {
            return self.publish_object(topic, channel, from, role, &payload);
        }
        if t.reliability != channel {
            trace!(topic = topic.0, "publish on the wrong channel dropped");
            return Metrics::add(&m.dropped, 1);
        }
        // Players may only publish to topics they are subscribed to.
        if role == Role::Player && !t.subscribers.contains_key(&from) {
            trace!(
                topic = topic.0,
                client = from.0,
                "unsubscribed player publish dropped"
            );
            return Metrics::add(&m.dropped, 1);
        }
        // Encoded once per topic, not per subscriber.
        let wire = match (&mut t.xor, self.xor_keyframe) {
            (Some(enc), Some(k)) => enc.encode(payload.clone(), k),
            _ => payload.clone(),
        };
        let (mut sent, mut kicks) = (0, 0);
        for (id, peer) in &t.subscribers {
            if *id != from {
                sent += 1;
                kicks += u64::from(peer.send_data(t.reliability, topic, from, wire.clone()));
            }
        }
        Metrics::add(&m.msgs_out, sent);
        Metrics::add(&m.kicks, kicks);
        t.retained = Some((from, payload));
    }
}

impl Shard {
    fn create_object(
        &mut self,
        root: TopicAlias,
        name: TopicName,
        levels: usize,
        fields: Vec<FieldSpec>,
    ) {
        let mut reps = vec![None; levels];
        let mut map = HashMap::new();
        for f in fields {
            let level = usize::from(f.level);
            if level > 0 && reps[level].is_none() {
                reps[level] = Some(f.alias);
            }
            map.insert(f.alias, (f.reliability, f.level));
            let mut t = Topic::new(f.name, f.reliability);
            t.field_of = Some(root);
            self.topics.insert(f.alias, t);
        }
        let mut t = Topic::new(name, Reliability::Reliable);
        t.object = Some(Object {
            fields: map,
            reps,
            seen: HashMap::new(),
        });
        self.topics.insert(root, t);
    }

    /// The highest level of detail `client` sees of the object `root`, `None` if it does not
    /// see the object at all.
    fn visible_level(&self, root: TopicAlias, client: ClientId) -> Option<u8> {
        let t = self.topics.get(&root)?;
        let o = t.object.as_ref()?;
        if !t.subscribers.contains_key(&client) {
            return None;
        }
        let sees = |k: &usize| {
            o.reps[*k]
                .and_then(|a| self.topics.get(&a))
                .is_some_and(|f| f.subscribers.contains_key(&client))
        };
        let level = (1..o.reps.len()).rev().find(sees).unwrap_or(0);
        // At most MAX_LEVELS (8).
        Some(u8::try_from(level).unwrap_or(u8::MAX))
    }

    /// Delivers one object update (a batch of field entries on `channel`) to each subscriber
    /// as the entries of the levels it sees, still one batch.
    fn publish_object(
        &mut self,
        root: TopicAlias,
        channel: Reliability,
        from: ClientId,
        role: Role,
        payload: &Bytes,
    ) {
        let m = self.metrics.clone();
        let Some(t) = self.topics.get(&root) else {
            return;
        };
        let Some(o) = &t.object else { return };
        if role == Role::Player && !t.subscribers.contains_key(&from) {
            trace!(topic = root.0, "unsubscribed player object update dropped");
            return Metrics::add(&m.dropped, 1);
        }
        let mut entries = Vec::new();
        let mut top = 0;
        for e in read_batch(payload.clone()) {
            let valid = e.ok().and_then(|(alias, v)| {
                let &(r, level) = o.fields.get(&alias)?;
                (r == channel).then_some((alias, level, v))
            });
            let Some(e) = valid else {
                trace!(topic = root.0, "invalid object update dropped");
                return Metrics::add(&m.dropped, 1);
            };
            top = top.max(e.1);
            entries.push(e);
        }
        if entries.is_empty() {
            return Metrics::add(&m.dropped, 1);
        }
        // One encoding per level below the update's top level, built on first use.
        let mut variants: Vec<Option<Bytes>> = vec![None; o.reps.len()];
        let (mut sent, mut kicks) = (0, 0);
        for (id, peer) in &t.subscribers {
            if *id == from {
                continue;
            }
            let level = self.visible_level(root, *id).unwrap_or(0);
            let bytes = if level >= top {
                payload.clone()
            } else {
                variants[usize::from(level)]
                    .get_or_insert_with(|| {
                        let mut b = BytesMut::new();
                        for (alias, l, v) in &entries {
                            if *l <= level {
                                put_batch_entry(&mut b, *alias, v);
                            }
                        }
                        b.freeze()
                    })
                    .clone()
            };
            if !bytes.is_empty() {
                sent += 1;
                kicks += u64::from(peer.send_data(channel, root, from, bytes));
            }
        }
        Metrics::add(&m.msgs_out, sent);
        Metrics::add(&m.kicks, kicks);
        for (alias, _, v) in entries {
            if let Some(f) = self.topics.get_mut(&alias) {
                f.retained = Some((from, v));
            }
        }
    }

    /// Sends each subscriber whose view of an object grew the retained fields of its newly
    /// visible levels: one reliable batch and one unreliable batch.
    fn send_snapshots(&mut self) {
        for (root, peer) in std::mem::take(&mut self.snapshots) {
            let level = self.visible_level(root, peer.id);
            let Some(t) = self.topics.get(&root) else {
                continue;
            };
            let Some(o) = &t.object else { continue };
            let Some(level) = level else {
                if let Some(o) = self.topics.get_mut(&root).and_then(|t| t.object.as_mut()) {
                    o.seen.remove(&peer.id);
                }
                continue;
            };
            let first = o.seen.get(&peer.id).map_or(0, |&s| s + 1);
            let (mut reliable, mut unreliable) = (BytesMut::new(), BytesMut::new());
            // shortcut: a snapshot names one publisher (the last field's); objects normally
            // have a single publisher. Split per publisher if several servers share one.
            let mut publisher = None;
            for (&alias, &(r, l)) in &o.fields {
                if l < first || l > level {
                    continue;
                }
                let Some((p, v)) = self.topics.get(&alias).and_then(|f| f.retained.as_ref()) else {
                    continue;
                };
                if *p == peer.id {
                    continue;
                }
                let out = match r {
                    Reliability::Reliable => &mut reliable,
                    Reliability::Unreliable => &mut unreliable,
                };
                put_batch_entry(out, alias, v);
                publisher = Some(*p);
            }
            if let Some(p) = publisher {
                let mut kicks = 0;
                for (r, b) in [
                    (Reliability::Reliable, reliable),
                    (Reliability::Unreliable, unreliable),
                ] {
                    if !b.is_empty() {
                        kicks += u64::from(peer.send_data(r, root, p, b.freeze()));
                    }
                }
                Metrics::add(&self.metrics.kicks, kicks);
            }
            if let Some(o) = self.topics.get_mut(&root).and_then(|t| t.object.as_mut()) {
                o.seen.insert(peer.id, level);
            }
        }
    }
}

fn lost(peer: &Peer, topic: TopicAlias, reliability: Reliability) {
    peer.outbox.push_control(ServerMessage::TopicLost { topic });
    if reliability == Reliability::Reliable {
        peer.outbox.finish_topic(topic);
    }
}
