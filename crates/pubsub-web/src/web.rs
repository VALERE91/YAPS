//! JavaScript API (wasm-bindgen): connect, receive events through a callback, publish.
//!
//! The event loop and the publisher each run as a local task in the browser's event loop.
//! JavaScript calls `publish` at any time; messages go through a queue to the one task that
//! owns the publisher, so overlapping calls never hold a borrow across an await.
#![allow(unsafe_code)] // wasm-bindgen's generated glue

use futures::StreamExt;
use futures::channel::mpsc;
use js_sys::{Function, Object, Reflect, Uint8Array};
use wasm_bindgen::prelude::*;

use crate::{Event, TopicAlias};

/// A connected player, for JavaScript.
#[wasm_bindgen]
pub struct WebPlayer {
    id: u32,
    out: mpsc::UnboundedSender<(TopicAlias, Vec<u8>, bool)>,
}

#[wasm_bindgen]
impl WebPlayer {
    /// Connects to `url` (e.g. `https://127.0.0.1:4434/`), pinning the broker's certificate
    /// by its SHA-256 in hex (empty: the browser's roots). Each event is passed to `on_event`
    /// as an object: `{kind: "discovered", topic, name, reliable}`, `{kind: "lost", topic}`,
    /// `{kind: "message", topic, payload: Uint8Array}` or `{kind: "disconnected", reason}`.
    ///
    /// # Errors
    /// If the hash is not hex, or the session or the hello fails.
    pub async fn connect(
        url: String,
        cert_sha256_hex: String,
        on_event: Function,
    ) -> Result<WebPlayer, JsError> {
        let url = url::Url::parse(&url)?;
        let hash = if cert_sha256_hex.is_empty() {
            None
        } else {
            Some(hex(&cert_sha256_hex).ok_or_else(|| JsError::new("certificate hash: not hex"))?)
        };
        let (id, mut publisher, mut events) = crate::connect(url, hash, &[]).await?;
        let (out, mut queue) = mpsc::unbounded::<(TopicAlias, Vec<u8>, bool)>();
        wasm_bindgen_futures::spawn_local(async move {
            while let Some((topic, payload, reliable)) = queue.next().await {
                // A datagram that cannot go is lost, as on the wire; a failed reliable write
                // drops that topic's stream and the next message opens another.
                let _ = if reliable {
                    publisher.publish_reliable(topic, &payload).await
                } else {
                    publisher.publish_unreliable(topic, &payload).await
                };
            }
        });
        wasm_bindgen_futures::spawn_local(async move {
            while let Some(e) = events.next().await {
                let _ = on_event.call1(&JsValue::NULL, &to_js(&e));
            }
        });
        Ok(WebPlayer { id: id.0, out })
    }

    /// Our client id (topics such as `player/<id>` are ours).
    #[wasm_bindgen(getter)]
    pub fn id(&self) -> u32 {
        self.id
    }

    /// Queues a message on `topic`: a datagram if `reliable` is false, else on the topic's
    /// stream, in order. Use the `reliable` flag of the topic's `discovered` event.
    pub fn publish(&self, topic: u32, payload: Vec<u8>, reliable: bool) {
        let _ = self
            .out
            .unbounded_send((TopicAlias(topic), payload, reliable));
    }
}

fn to_js(e: &Event) -> JsValue {
    let o = Object::new();
    let set = |k: &str, v: JsValue| {
        let _ = Reflect::set(&o, &JsValue::from_str(k), &v);
    };
    match e {
        Event::TopicDiscovered {
            topic,
            name,
            reliable,
        } => {
            set("kind", "discovered".into());
            set("topic", topic.0.into());
            set("name", name.as_str().into());
            set("reliable", (*reliable).into());
        }
        Event::TopicLost { topic } => {
            set("kind", "lost".into());
            set("topic", topic.0.into());
        }
        Event::Message { topic, payload } => {
            set("kind", "message".into());
            set("topic", topic.0.into());
            set("payload", Uint8Array::from(&payload[..]).into());
        }
        Event::Disconnected { reason } => {
            set("kind", "disconnected".into());
            set("reason", reason.as_str().into());
        }
    }
    o.into()
}

fn hex(s: &str) -> Option<Vec<u8>> {
    let s = s.trim();
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect()
}
