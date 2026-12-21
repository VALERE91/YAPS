//! A connected, authenticated client. Its outbox and send task come from `pubsub-net`.

use bytes::Bytes;
use pubsub_net::{Data, Outbox};
use pubsub_proto::{ClientId, ErrorCode, Reliability, Role, ServerMessage, TopicAlias};

/// The connection a peer arrived on.
#[derive(Debug, Clone)]
pub(crate) enum Link {
    Quic(quinn::Connection),
    #[cfg(feature = "gns")]
    Gns(crate::gns::GnsLink),
}

impl Link {
    fn is_closed(&self) -> bool {
        match self {
            Self::Quic(c) => c.close_reason().is_some(),
            #[cfg(feature = "gns")]
            Self::Gns(c) => c.is_closed(),
        }
    }

    pub(crate) fn close(&self, code: ErrorCode, reason: &str) {
        match self {
            Self::Quic(c) => c.close(code.0.into(), reason.as_bytes()),
            #[cfg(feature = "gns")]
            Self::Gns(c) => c.close(code, reason, false),
        }
    }
}

#[derive(Debug)]
pub(crate) struct Peer {
    pub(crate) id: ClientId,
    pub(crate) role: Role,
    pub(crate) link: Link,
    pub(crate) outbox: Outbox<ServerMessage>,
}

impl Peer {
    pub(crate) fn new(id: ClientId, role: Role, link: Link, max_bytes: usize) -> Self {
        Self {
            id,
            role,
            link,
            outbox: Outbox::new(max_bytes),
        }
    }

    /// Queues a message published by `from`. Dedicated servers get the publisher id on the
    /// wire. Unreliable values are conflated per (topic, publisher). Disconnects the peer if its
    /// reliable backlog overflows; returns true if this call did the kick.
    pub(crate) fn send_data(
        &self,
        reliability: Reliability,
        topic: TopicAlias,
        from: ClientId,
        payload: Bytes,
    ) -> bool {
        let data = Data {
            topic,
            publisher: (self.role == Role::DedicatedServer).then_some(from),
            key: from.0.into(),
            payload,
        };
        if self.outbox.push_data(reliability, data).is_ok() || self.link.is_closed() {
            return false;
        }
        self.close(ErrorCode::SLOW_CONSUMER, "slow consumer");
        true
    }

    pub(crate) fn close(&self, code: ErrorCode, reason: &str) {
        self.link.close(code, reason);
    }
}
