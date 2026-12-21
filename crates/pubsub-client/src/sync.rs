//! Blocking facade over [`Client`] for game loops that are not async.

use bytes::Bytes;
use pubsub_proto::{
    ClientId, ObjectType, ObjectTypeId, Placement, Position, Reliability, Request, RequestId,
    TopicAlias, TopicInfo, TopicName, WorldPlacement,
};

use crate::{Client, ClientConfig, ClientEvent, Error, PublishError, Reply};

/// A [`Client`] with its own background runtime. Call [`poll_events`](Self::poll_events) once
/// per frame; `publish` and position updates never block.
#[derive(Debug)]
pub struct SyncClient {
    // Field order matters: the client (and its connection) drops before the runtime.
    client: Client,
    runtime: tokio::runtime::Runtime,
}

impl SyncClient {
    /// Starts a runtime with `worker_threads` threads and connects.
    ///
    /// # Errors
    /// See [`Client::connect`]; also fails if the runtime cannot start.
    pub fn connect(config: ClientConfig, worker_threads: usize) -> Result<Self, Error> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(worker_threads.max(1))
            .thread_name("pubsub-client")
            .enable_all()
            .build()?;
        let client = runtime.block_on(Client::connect(config))?;
        Ok(Self { client, runtime })
    }

    /// Our broker-assigned id.
    #[must_use]
    pub fn id(&self) -> ClientId {
        self.client.id()
    }

    /// See [`Client::topic`].
    #[must_use]
    pub fn topic(&self, topic: TopicAlias) -> Option<TopicInfo> {
        self.client.topic(topic)
    }

    /// See [`Client::publish`].
    ///
    /// # Errors
    /// See [`PublishError`].
    pub fn publish(
        &self,
        topic: TopicAlias,
        payload: impl Into<Bytes>,
    ) -> Result<(), PublishError> {
        self.client.publish(topic, payload)
    }

    /// Appends every ready event to `out` without blocking; returns how many were added.
    pub fn poll_events(&mut self, out: &mut Vec<ClientEvent>) -> usize {
        let before = out.len();
        while let Some(e) = self.client.try_next_event() {
            out.push(e);
        }
        out.len() - before
    }

    /// See [`Client::publish_object`].
    ///
    /// # Errors
    /// See [`PublishError`].
    pub fn publish_object(
        &self,
        object: TopicAlias,
        fields: &[(TopicAlias, &[u8])],
    ) -> Result<(), PublishError> {
        self.client.publish_object(object, fields)
    }

    /// Blocking [`Client::register_object_type`].
    ///
    /// # Errors
    /// See [`Client::call`].
    pub fn register_object_type(&self, object_type: ObjectType) -> Result<ObjectTypeId, Error> {
        self.runtime
            .block_on(self.client.register_object_type(object_type))
    }

    /// Blocking [`Client::create_object`].
    ///
    /// # Errors
    /// See [`Client::call`].
    pub fn create_object(
        &self,
        object_type: ObjectTypeId,
        name: TopicName,
        position: Position,
    ) -> Result<(TopicAlias, Vec<TopicAlias>), Error> {
        self.runtime
            .block_on(self.client.create_object(object_type, name, position))
    }

    /// See [`Client::send_request`].
    ///
    /// # Errors
    /// See [`Client::send_request`].
    pub fn send_request(&self, request: Request) -> Result<RequestId, Error> {
        self.client.send_request(request)
    }

    /// Blocking [`Client::call`]. Meant for setup, not for the frame loop.
    ///
    /// # Errors
    /// See [`Client::call`].
    pub fn call(&self, request: Request) -> Result<Reply, Error> {
        self.runtime.block_on(self.client.call(request))
    }

    /// Blocking [`Client::create_topic`].
    ///
    /// # Errors
    /// See [`Client::call`].
    pub fn create_topic(
        &self,
        name: TopicName,
        reliability: Reliability,
        placement: impl Into<Placement>,
    ) -> Result<TopicAlias, Error> {
        self.runtime
            .block_on(self.client.create_topic(name, reliability, placement))
    }

    /// See [`Client::set_client_position`].
    ///
    /// # Errors
    /// See [`Client::set_client_position`].
    pub fn set_client_position(&self, client: ClientId, position: Position) -> Result<(), Error> {
        self.client.set_client_position(client, position)
    }

    /// See [`Client::set_topic_placement`].
    ///
    /// # Errors
    /// See [`Client::set_topic_placement`].
    pub fn set_topic_placement(
        &self,
        topic: TopicAlias,
        placement: WorldPlacement,
    ) -> Result<(), Error> {
        self.client.set_topic_placement(topic, placement)
    }

    /// See [`Client::stats`].
    #[must_use]
    pub fn stats(&self) -> Option<quinn::ConnectionStats> {
        self.client.stats()
    }

    /// Closes the connection.
    pub fn close(&self) {
        self.client.close();
    }
}
