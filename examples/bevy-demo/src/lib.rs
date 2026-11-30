//! Shared bits of the demo: world constants, topic names, payload formats, CLI and RNG.
//!
//! Topics (all created by the game server):
//! - `ai/<n>`, `player/<client>`: world topics, unreliable, payload = position (`x, y` f32 LE).
//!   Relevancy subscribes players to the ones within [`RADIUS`].
//! - `input/<client>`: unreliable, player → server, payload = direction (`dx, dy` i8).
//! - `seen/<client>`: reliable, player → server, payload = the aliases the player is currently
//!   subscribed to (u32 LE each), so the god view draws the broker's real subscriptions.

use std::net::SocketAddr;

use pubsub_client::{CertificateDer, ClientConfig, Position, Role, TopicAlias};

/// Square map edge length, centered on the origin.
pub const WORLD: f32 = 2000.0;
/// Relevancy radius of every world topic.
pub const RADIUS: f32 = 250.0;
/// Broker hysteresis factor (default config): a topic is lost beyond `RADIUS * LEAVE_K`.
pub const LEAVE_K: f32 = 1.1;
/// Wandering AIs.
pub const AIS: usize = 300;
/// Server simulation and publish rate.
pub const TICK_HZ: f64 = 20.0;
/// Player speed, world units per second.
pub const PLAYER_SPEED: f32 = 220.0;
/// AI speed, world units per second.
pub const AI_SPEED: f32 = 50.0;

/// World position as the broker wants it (one world, z = 0).
#[must_use]
pub fn position(x: f32, y: f32) -> Position {
    Position {
        world: 0,
        x,
        y,
        z: 0.0,
    }
}

/// Encodes a position payload.
#[must_use]
pub fn encode_pos(x: f32, y: f32) -> Vec<u8> {
    let mut b = Vec::with_capacity(8);
    b.extend_from_slice(&x.to_le_bytes());
    b.extend_from_slice(&y.to_le_bytes());
    b
}

/// Decodes a position payload.
#[must_use]
pub fn decode_pos(b: &[u8]) -> Option<(f32, f32)> {
    let b: &[u8; 8] = b.try_into().ok()?;
    Some((
        f32::from_le_bytes([b[0], b[1], b[2], b[3]]),
        f32::from_le_bytes([b[4], b[5], b[6], b[7]]),
    ))
}

/// Encodes a list of topic aliases.
#[must_use]
pub fn encode_aliases(aliases: impl IntoIterator<Item = TopicAlias>) -> Vec<u8> {
    aliases
        .into_iter()
        .flat_map(|a| a.0.to_le_bytes())
        .collect()
}

/// Decodes a list of topic aliases (a trailing partial alias is ignored).
#[must_use]
pub fn decode_aliases(b: &[u8]) -> Vec<TopicAlias> {
    b.as_chunks::<4>()
        .0
        .iter()
        .map(|c| TopicAlias(u32::from_le_bytes(*c)))
        .collect()
}

/// Value of `--name <value>`, if given.
#[must_use]
pub fn arg(name: &str) -> Option<String> {
    let mut args = std::env::args();
    args.find(|a| a == name)?;
    args.next()
}

/// True if `--name` is present.
#[must_use]
pub fn flag(name: &str) -> bool {
    std::env::args().any(|a| a == name)
}

/// Client config from `--broker` (default `127.0.0.1:4433`), `--cert` (default `cert.der`,
/// as written by `pubsub-server --dev --dev-cert-out`) and `--token`.
///
/// # Panics
/// If the address is invalid or the certificate cannot be read: this is a demo binary.
#[must_use]
pub fn client_config(role: Role) -> ClientConfig {
    let broker: SocketAddr = arg("--broker")
        .unwrap_or_else(|| "127.0.0.1:4433".into())
        .parse()
        .expect("--broker must be ip:port");
    let cert_path = arg("--cert").unwrap_or_else(|| "cert.der".into());
    let cert = std::fs::read(&cert_path).unwrap_or_else(|e| panic!("reading {cert_path}: {e}"));
    let mut config =
        ClientConfig::new(broker, "localhost", role).with_pinned_cert(CertificateDer::from(cert));
    if let Some(token) = arg("--token") {
        config = config.with_token(token.into_bytes());
    }
    config
}

/// Tiny xorshift RNG: wandering does not need a dependency.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    /// Seeded generator (a zero seed is replaced).
    #[must_use]
    pub fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    /// Uniform in `[0, 1)`.
    pub fn next_f32(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        // Top 24 bits: exactly representable in f32.
        #[allow(clippy::cast_precision_loss)]
        let v = (self.0 >> 40) as f32;
        v / 16_777_216.0
    }

    /// Uniform in `[lo, hi)`.
    pub fn range(&mut self, lo: f32, hi: f32) -> f32 {
        lo + (hi - lo) * self.next_f32()
    }
}

/// `--screenshot <path>`: saves one screenshot of the window after 10 s (for figures).
pub fn screenshot(
    time: bevy::prelude::Res<bevy::prelude::Time>,
    mut done: bevy::prelude::Local<bool>,
    mut commands: bevy::prelude::Commands,
) {
    use bevy::render::view::screenshot::{Screenshot, save_to_disk};
    if *done || time.elapsed_secs() < 10.0 {
        return;
    }
    *done = true;
    if let Some(path) = arg("--screenshot") {
        commands
            .spawn(Screenshot::primary_window())
            .observe(save_to_disk(path));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payloads_roundtrip() {
        assert_eq!(decode_pos(&encode_pos(1.5, -2.0)), Some((1.5, -2.0)));
        assert_eq!(decode_pos(&[0; 7]), None);
        let a = [TopicAlias(1), TopicAlias(70_000)];
        assert_eq!(decode_aliases(&encode_aliases(a)), a);
    }

    #[test]
    fn rng_stays_in_range() {
        let mut r = Rng::new(0);
        assert!(
            (0..10_000)
                .map(|_| r.range(-3.0, 3.0))
                .all(|v| (-3.0..3.0).contains(&v))
        );
    }
}
