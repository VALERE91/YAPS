//! Topic registry: names, aliases and dedicated-server filter subscriptions. Control plane
//! only (no data path). Pure state, guarded by one async mutex in the server so that
//! registry changes and the shard commands they produce are ordered together.

use std::collections::{BTreeMap, HashMap};

use pubsub_proto::{
    ClientId, ObjectType, ObjectTypeId, Placement, Reliability, TopicAlias, TopicFilter, TopicName,
};

/// Immutable topic attributes.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TopicMeta {
    pub(crate) name: TopicName,
    pub(crate) reliability: Reliability,
    /// Placed in the world: roots its subtree for relevancy.
    pub(crate) world: bool,
    /// Own relevancy radius around an inherited position (level of detail).
    pub(crate) radius: Option<f32>,
    /// Object root: its type and field topics. Field topics have `None` here.
    pub(crate) object: Option<(ObjectTypeId, Vec<TopicAlias>)>,
    /// Field topic of this object root.
    pub(crate) field_of: Option<TopicAlias>,
}

/// Why [`Registry::create_object`] failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ObjectError {
    UnknownType,
    /// The name, or a topic under it, already exists.
    NameTaken,
}

/// Result of [`Registry::create`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Created {
    /// New topic.
    New(TopicAlias),
    /// Same name and attributes already existed.
    Existing(TopicAlias),
    /// Same name with a different reliability or placement kind.
    Mismatch,
}

#[derive(Debug)]
pub(crate) struct Registry {
    /// Sorted, so a topic's descendants (`name/...`) are one range.
    names: BTreeMap<String, TopicAlias>,
    topics: HashMap<TopicAlias, TopicMeta>,
    last_alias: u32,
    filters: HashMap<ClientId, Vec<TopicFilter>>,
    types: Vec<ObjectType>,
}

/// MQTT matching: `+` matches one level, a trailing `#` matches zero or more levels.
pub(crate) fn matches(filter: &TopicFilter, name: &TopicName) -> bool {
    let mut f = filter.as_str().split('/');
    let mut n = name.as_str().split('/');
    loop {
        match (f.next(), n.next()) {
            (Some("#"), _) | (None, None) => return true,
            (Some("+"), Some(_)) => {}
            (Some(a), Some(b)) if a == b => {}
            _ => return false,
        }
    }
}

impl Registry {
    pub(crate) fn new() -> Self {
        Self {
            names: BTreeMap::new(),
            topics: HashMap::new(),
            last_alias: TopicAlias::POSITIONS.0,
            filters: HashMap::new(),
            types: Vec::new(),
        }
    }

    /// Creates a topic, or returns the existing one if its attributes agree. A world
    /// placement's position and radius change over time, so only its kind must agree.
    pub(crate) fn create(
        &mut self,
        name: &TopicName,
        reliability: Reliability,
        placement: Placement,
    ) -> Created {
        let (world, radius) = match placement {
            Placement::None => (false, None),
            Placement::World(_) => (true, None),
            Placement::Radius(r) => (false, Some(r)),
        };
        if let Some(&alias) = self.names.get(name.as_str()) {
            let meta = &self.topics[&alias];
            let same_radius = meta.radius.map(f32::to_bits) == radius.map(f32::to_bits);
            let plain = meta.object.is_none();
            return if plain && meta.reliability == reliability && meta.world == world && same_radius
            {
                Created::Existing(alias)
            } else {
                Created::Mismatch
            };
        }
        let alias = self.next_alias();
        self.names.insert(name.as_str().to_owned(), alias);
        self.topics.insert(
            alias,
            TopicMeta {
                name: name.clone(),
                reliability,
                world,
                radius,
                object: None,
                field_of: None,
            },
        );
        Created::New(alias)
    }

    /// Registers an object type, or returns the id of the identical one already registered.
    /// `None` if a different type has the same name.
    pub(crate) fn register_type(&mut self, t: ObjectType) -> Option<ObjectTypeId> {
        let id = |i: usize| ObjectTypeId(u32::try_from(i + 1).unwrap_or(u32::MAX));
        if let Some(i) = self.types.iter().position(|u| u.name() == t.name()) {
            return (self.types[i] == t).then(|| id(i));
        }
        self.types.push(t);
        Some(id(self.types.len() - 1))
    }

    pub(crate) fn object_type(&self, id: ObjectTypeId) -> Option<&ObjectType> {
        self.types.get(usize::try_from(id.0).ok()?.checked_sub(1)?)
    }

    /// Creates an object's root and field topics. Field aliases fall in the root's shard
    /// (`alias % shards`), so one shard sees every subscriber of the object.
    pub(crate) fn create_object(
        &mut self,
        ty: ObjectTypeId,
        name: &TopicName,
        shards: usize,
    ) -> Result<(TopicAlias, Vec<TopicAlias>), ObjectError> {
        let t = self
            .object_type(ty)
            .ok_or(ObjectError::UnknownType)?
            .clone();
        let fields: Vec<TopicName> = t
            .fields()
            .iter()
            .map(|f| TopicName::new(format!("{name}/{}", f.name)))
            .collect::<Result<_, _>>()
            .map_err(|_| ObjectError::NameTaken)?;
        if self.names.contains_key(name.as_str()) || !self.descendants(name.as_str()).is_empty() {
            return Err(ObjectError::NameTaken);
        }
        let root = self.next_alias();
        let shards = u32::try_from(shards.max(1)).unwrap_or(u32::MAX);
        let mut aliases = Vec::with_capacity(fields.len());
        for (f, fname) in t.fields().iter().zip(fields) {
            let alias = loop {
                let a = self.next_alias();
                if a.0 % shards == root.0 % shards {
                    break a;
                }
            };
            self.names.insert(fname.as_str().to_owned(), alias);
            self.topics.insert(
                alias,
                TopicMeta {
                    name: fname,
                    reliability: f.reliability,
                    world: false,
                    radius: (f.level > 0).then(|| t.levels()[usize::from(f.level)]),
                    object: None,
                    field_of: Some(root),
                },
            );
            aliases.push(alias);
        }
        self.names.insert(name.as_str().to_owned(), root);
        self.topics.insert(
            root,
            TopicMeta {
                name: name.clone(),
                reliability: Reliability::Reliable,
                world: true,
                radius: None,
                object: Some((ty, aliases.clone())),
                field_of: None,
            },
        );
        Ok((root, aliases))
    }

    /// The nearest placed topic strictly above `name` (`a/b/c` looks at `a/b`, then `a`).
    pub(crate) fn placed_ancestor(&self, name: &str) -> Option<TopicAlias> {
        let mut s = name;
        while let Some((parent, _)) = s.rsplit_once('/') {
            if let Some(&a) = self.names.get(parent)
                && self.topics.get(&a).is_some_and(|m| m.world)
            {
                return Some(a);
            }
            s = parent;
        }
        None
    }

    /// Topics named under `name` (`name/...`, any depth).
    pub(crate) fn descendants(&self, name: &str) -> Vec<TopicAlias> {
        let prefix = format!("{name}/");
        self.names
            .range(prefix.clone()..)
            .take_while(|(k, _)| k.starts_with(&prefix))
            .map(|(_, &a)| a)
            .collect()
    }

    /// Next free alias, never 0 (reserved) and never one in use.
    fn next_alias(&mut self) -> TopicAlias {
        loop {
            self.last_alias = self.last_alias.wrapping_add(1);
            let a = TopicAlias(self.last_alias);
            if a != TopicAlias::POSITIONS && !self.topics.contains_key(&a) {
                return a;
            }
        }
    }

    pub(crate) fn delete(&mut self, alias: TopicAlias) -> Option<TopicMeta> {
        let meta = self.topics.remove(&alias)?;
        self.names.remove(meta.name.as_str());
        Some(meta)
    }

    pub(crate) fn get(&self, alias: TopicAlias) -> Option<&TopicMeta> {
        self.topics.get(&alias)
    }

    /// Dedicated servers with a filter matching `name`.
    // shortcut: linear scan of all filters on each CreateTopic; fine for tens of servers with a
    // few filters each. Switch to a trie if filters grow into the thousands.
    pub(crate) fn filter_subscribers(&self, name: &TopicName) -> Vec<ClientId> {
        self.filters
            .iter()
            .filter(|(_, fs)| fs.iter().any(|f| matches(f, name)))
            .map(|(&c, _)| c)
            .collect()
    }

    /// Adds a filter for `client`; returns every existing topic it matches.
    pub(crate) fn add_filter(&mut self, client: ClientId, filter: TopicFilter) -> Vec<TopicAlias> {
        let topics = self.matching(&filter);
        let fs = self.filters.entry(client).or_default();
        if !fs.contains(&filter) {
            fs.push(filter);
        }
        topics
    }

    /// Removes a filter; returns the topics no remaining filter of `client` matches.
    pub(crate) fn remove_filter(
        &mut self,
        client: ClientId,
        filter: &TopicFilter,
    ) -> Vec<TopicAlias> {
        let Some(fs) = self.filters.get_mut(&client) else {
            return Vec::new();
        };
        let Some(i) = fs.iter().position(|f| f == filter) else {
            return Vec::new();
        };
        fs.swap_remove(i);
        let rest = fs.clone();
        if rest.is_empty() {
            self.filters.remove(&client);
        }
        self.matching(filter)
            .into_iter()
            .filter(|a| !rest.iter().any(|f| matches(f, &self.topics[a].name)))
            .collect()
    }

    pub(crate) fn remove_client(&mut self, client: ClientId) {
        self.filters.remove(&client);
    }

    fn matching(&self, filter: &TopicFilter) -> Vec<TopicAlias> {
        self.topics
            .iter()
            .filter(|(_, m)| matches(filter, &m.name))
            .map(|(&a, _)| a)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(s: &str) -> TopicName {
        TopicName::new(s).unwrap()
    }

    fn f(s: &str) -> TopicFilter {
        TopicFilter::new(s).unwrap()
    }

    #[test]
    fn mqtt_matching() {
        assert!(matches(&f("a/b"), &n("a/b")));
        assert!(!matches(&f("a/b"), &n("a/b/c")));
        assert!(!matches(&f("a/b/c"), &n("a/b")));
        assert!(matches(&f("a/+/c"), &n("a/x/c")));
        assert!(!matches(&f("a/+"), &n("a/x/c")));
        assert!(matches(&f("a/#"), &n("a")));
        assert!(matches(&f("a/#"), &n("a/x/y")));
        assert!(matches(&f("#"), &n("anything/at/all")));
        assert!(!matches(&f("b/#"), &n("a/b")));
    }

    fn world() -> Placement {
        Placement::World(pubsub_proto::WorldPlacement {
            position: pubsub_proto::Position {
                world: 0,
                x: 0.0,
                y: 0.0,
                z: 0.0,
            },
            radius: 10.0,
        })
    }

    #[test]
    fn nearest_placed_ancestor_and_descendants() {
        let mut r = Registry::new();
        let mut make = |name: &str, p: Placement| match r.create(&n(name), Reliability::Reliable, p)
        {
            Created::New(a) => a,
            other => panic!("{other:?}"),
        };
        let root = make("P7", world());
        let life = make("P7/Life", Placement::Radius(30.0));
        let pos = make("P7/Transform/Position", Placement::None);
        let gun = make("P7/Gun", world());
        let ammo = make("P7/Gun/Ammo", Placement::None);
        let other = make("P70/Life", Placement::None);
        assert_eq!(r.placed_ancestor("P7/Life"), Some(root));
        assert_eq!(r.placed_ancestor("P7/Transform/Position"), Some(root));
        assert_eq!(r.placed_ancestor("P7/Gun/Ammo"), Some(gun));
        assert_eq!(r.placed_ancestor("P7"), None);
        assert_eq!(r.placed_ancestor("P70/Life"), None);
        let mut d = r.descendants("P7");
        d.sort_unstable_by_key(|a| a.0);
        let mut want = vec![life, pos, gun, ammo];
        want.sort_unstable_by_key(|a| a.0);
        assert_eq!(d, want);
        assert!(!r.descendants("P7").contains(&other));
        // A child's own radius is part of its identity.
        assert_eq!(
            r.create(
                &n("P7/Life"),
                Reliability::Reliable,
                Placement::Radius(31.0)
            ),
            Created::Mismatch
        );
    }

    #[test]
    fn objects_keep_their_fields_in_the_root_shard() {
        use pubsub_proto::{ObjectField, ObjectType};
        let mut r = Registry::new();
        let field = |name: &str, level| ObjectField {
            name: name.into(),
            reliability: Reliability::Reliable,
            level,
        };
        let t = ObjectType::new(
            n("Player"),
            vec![30.0, 12.0],
            vec![field("T", 0), field("Life", 1)],
        )
        .unwrap();
        let id = r.register_type(t.clone()).unwrap();
        assert_eq!(r.register_type(t), Some(id));
        let other = ObjectType::new(n("Player"), vec![30.0], vec![field("T", 0)]).unwrap();
        assert_eq!(r.register_type(other), None);
        assert_eq!(
            r.create_object(ObjectTypeId(9), &n("P1"), 4),
            Err(ObjectError::UnknownType)
        );
        let (root, fields) = r.create_object(id, &n("P1"), 4).unwrap();
        assert_eq!(fields.len(), 2);
        assert!(fields.iter().all(|f| f.0 % 4 == root.0 % 4));
        assert_eq!(r.get(fields[1]).unwrap().radius, Some(12.0));
        assert_eq!(r.get(fields[0]).unwrap().radius, None);
        assert_eq!(r.placed_ancestor("P1/Life"), Some(root));
        assert_eq!(
            r.create_object(id, &n("P1"), 4),
            Err(ObjectError::NameTaken)
        );
        // A plain CreateTopic never adopts an object's root.
        assert_eq!(
            r.create(&n("P1"), Reliability::Reliable, world()),
            Created::Mismatch
        );
        let Created::New(_) = r.create(&n("P2/x"), Reliability::Reliable, Placement::None) else {
            panic!()
        };
        assert_eq!(
            r.create_object(id, &n("P2"), 4),
            Err(ObjectError::NameTaken)
        );
    }

    #[test]
    fn create_is_idempotent_and_detects_mismatch() {
        let mut r = Registry::new();
        let Created::New(a) = r.create(&n("x"), Reliability::Reliable, Placement::None) else {
            panic!("expected new topic");
        };
        assert_ne!(a, TopicAlias::POSITIONS);
        assert_eq!(
            r.create(&n("x"), Reliability::Reliable, Placement::None),
            Created::Existing(a)
        );
        assert_eq!(
            r.create(&n("x"), Reliability::Unreliable, Placement::None),
            Created::Mismatch
        );
        assert_eq!(
            r.create(&n("x"), Reliability::Reliable, world()),
            Created::Mismatch
        );
        assert!(r.delete(a).is_some());
        assert!(
            matches!(r.create(&n("x"), Reliability::Unreliable, Placement::None), Created::New(b) if b != a)
        );
    }

    #[test]
    fn alias_allocation_skips_zero_and_live_aliases() {
        let mut r = Registry::new();
        r.last_alias = u32::MAX - 1;
        let Created::New(a) = r.create(&n("a"), Reliability::Reliable, Placement::None) else {
            panic!()
        };
        let Created::New(b) = r.create(&n("b"), Reliability::Reliable, Placement::None) else {
            panic!()
        };
        assert_eq!((a.0, b.0), (u32::MAX, 1));
    }

    #[test]
    fn filters_track_overlap() {
        let mut r = Registry::new();
        let c = ClientId(1);
        let Created::New(ab) = r.create(&n("a/b"), Reliability::Reliable, Placement::None) else {
            panic!()
        };
        let Created::New(ac) = r.create(&n("a/c"), Reliability::Reliable, Placement::None) else {
            panic!()
        };
        let mut got = r.add_filter(c, f("a/+"));
        got.sort();
        assert_eq!(got, [ab, ac]);
        assert_eq!(r.add_filter(c, f("a/b")), [ab]);
        assert_eq!(r.filter_subscribers(&n("a/z")), [c]);
        // a/b is still covered by the "a/b" filter.
        assert_eq!(r.remove_filter(c, &f("a/+")), [ac]);
        assert_eq!(r.remove_filter(c, &f("a/b")), [ab]);
        assert_eq!(r.filter_subscribers(&n("a/b")), []);
    }
}
