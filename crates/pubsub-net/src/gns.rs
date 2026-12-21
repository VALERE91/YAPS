//! Valve `GameNetworkingSockets` (GNS) transport, the counterpart of the QUIC send path.
//!
//! GNS carries messages, not streams. Every GNS message starts with a kind byte:
//! - [`CONTROL`]: control frames, reliable, lane 0 (like the QUIC control stream).
//! - [`DATAGRAM`]: a packed datagram (same format as QUIC datagrams), unreliable, lane 1.
//! - [`TOPIC`]: `[topic alias: varint]` then a chunk of that topic's stream bytes (frames, as
//!   on a QUIC topic stream), reliable, on lane `2 + topic % topic_lanes`. Lanes are ordered,
//!   so each topic's chunks arrive in order and the receiver keeps one stream reader per
//!   topic; a stalled topic only blocks the topics sharing its lane. An object's updates use
//!   its root topic's lane. One topic lane ([`set_topic_lanes`]) is per-connection isolation,
//!   like QUIC's shared stream.
//!
//! Lanes need the patched GNS (`[patch.crates-io]`): GNS 1.6.0 mis-encodes lanes 8 and above.
//! - [`END_TOPIC`]: `[topic alias]`, on the topic's lane: the topic stream is finished.

use std::collections::HashMap;
use std::time::Duration;

pub use ::gns;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use gns::sys::ESteamNetworkingConfigValue as Cfg;
use gns::{GnsConfig, GnsConnection, GnsGlobal, GnsLane, GnsSocket, IsReady, SendFlags};
use pubsub_proto::{
    DatagramWriter, DecodeError, EncodeError, Message, TopicAlias, TopicStreamReader,
    put_frame_header, put_stream_header,
};
use tracing::debug;

use crate::{Batch, ControlFrame, Data, Outbox};

/// Control frames.
pub const CONTROL: u8 = 0;
/// A chunk of a reliable topic stream.
pub const TOPIC: u8 = 1;
/// A packed datagram.
pub const DATAGRAM: u8 = 2;
/// End of a reliable topic stream.
pub const END_TOPIC: u8 = 3;

/// Lanes for reliable topics (after the control and datagram lanes); see [`set_topic_lanes`].
static TOPIC_LANES: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(8);
/// Most topic lanes: GNS allows 255 lanes, two go to control and datagrams.
pub const MAX_TOPIC_LANES: u16 = 253;
const CONTROL_LANE: u16 = 0;
const DATAGRAM_LANE: u16 = 1;

/// Sets how many lanes reliable topics spread over (process-wide, for connections configured
/// afterwards; clamped to 1..=[`MAX_TOPIC_LANES`]). More lanes isolate more topics from each
/// other's losses, at a memory and scheduling cost per lane. Default 8.
pub fn set_topic_lanes(n: u16) {
    TOPIC_LANES.store(
        n.clamp(1, MAX_TOPIC_LANES),
        std::sync::atomic::Ordering::Relaxed,
    );
}

fn topic_lanes() -> u16 {
    TOPIC_LANES.load(std::sync::atomic::Ordering::Relaxed)
}
/// Reliable bytes GNS may hold unsent before the send loop stops draining the outbox. Past
/// it the outbox fills: `publish` reports it full, and the broker kicks slow consumers, as
/// with QUIC flow control. GNS's own buffer (`SendBufferSize`) stays a hard cap above it.
const MAX_PENDING: u32 = 2 << 20;
/// How often a backed-up send loop checks GNS's queue again.
const PENDING_POLL: Duration = Duration::from_millis(1);
/// GNS refuses messages over 512 KiB: topic bytes are split into chunks of at most this.
const MAX_CHUNK: usize = 256 * 1024;
/// shortcut: fixed datagram size under GNS's default 1300-byte packet (it fragments larger
/// unreliable messages, and losing a fragment loses all); read `MTU_DataSize` if tuned.
const MAX_DATAGRAM: usize = 1100;
/// Bytes available to a packed datagram (after the kind byte).
pub const DATAGRAM_SIZE: usize = MAX_DATAGRAM - 1;

/// Starts GNS (once per process) with settings fit for a broker. Without Steam, connections
/// are encrypted but unauthenticated: anyone on the path can impersonate either side.
///
/// # Errors
/// If GNS fails to start or rejects a setting.
pub fn init() -> Result<&'static GnsGlobal, String> {
    let global = GnsGlobal::get().map_err(|e| format!("starting GNS: {e:?}"))?;
    let u = global.utils();
    for (what, value) in [
        // Defaults cap each connection at 256 KB/s, far below a dedicated server's traffic.
        (Cfg::k_ESteamNetworkingConfig_SendRateMax, 0x1000_0000),
        // Reliable bytes GNS buffers per connection before refusing sends (default 512 KiB).
        (Cfg::k_ESteamNetworkingConfig_SendBufferSize, 16 << 20),
        (Cfg::k_ESteamNetworkingConfig_RecvBufferSize, 16 << 20),
        (Cfg::k_ESteamNetworkingConfig_RecvBufferMessages, 1 << 20),
        // 2 = neither attempt nor require authentication (no certificate without Steam).
        (Cfg::k_ESteamNetworkingConfig_IP_AllowWithoutAuth, 2),
        // The send loop already batches (linger); GNS's own Nagle (5 ms by default) would only
        // delay reliable messages further.
        (Cfg::k_ESteamNetworkingConfig_NagleTime, 0),
    ] {
        u.set_global_config_value(what, GnsConfig::Int32(value))
            .map_err(|e| format!("GNS setting {what:?}: {e:?}"))?;
    }
    Ok(global)
}

// GNS's manual poll mode, exported by the library but absent from its public headers (so
// from the generated bindings): the service thread stops, and the caller of `Poll` runs its
// work, blocking on GNS's sockets until a packet, a due timer, or a wakeup from a sending
// thread (GNS polls its wake event in both modes), for at most `ms_max_wait` ms.
#[allow(unsafe_code)]
unsafe extern "C" {
    fn SteamNetworkingSockets_SetManualPollMode(manual: bool);
    fn SteamNetworkingSockets_Poll(ms_max_wait: i32);
}

/// Microseconds GNS polling threads sleep after an empty pass (0 = busy polling), or
/// [`MANUAL`] for GNS's manual poll mode.
static POLL_IDLE_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(MANUAL);
const MANUAL: u64 = u64::MAX;
/// Longest wait in manual mode: packets, timers and sends wake it earlier, so this only
/// bounds how late a polling thread notices it should stop.
const MANUAL_MAX_WAIT_MS: i32 = 10;

/// Sets how GNS polling threads (broker and clients; one per process) wait after an empty
/// pass. `None` (default): GNS's manual poll mode, event-driven: the polling thread blocks on
/// GNS's sockets and does the work of GNS's service thread, which stops. `Some(d)`: GNS keeps
/// its service thread and the polling thread sleeps `d` between checks of the queues it
/// fills (zero spins): receive latency up to `d`, idle CPU that grows as `d` shrinks.
pub fn set_poll_interval(interval: Option<Duration>) {
    let us = interval.map_or(MANUAL, |d| {
        u64::try_from(d.as_micros()).unwrap_or(MANUAL - 1)
    });
    POLL_IDLE_US.store(us, std::sync::atomic::Ordering::Relaxed);
}

/// The polling interval set by [`set_poll_interval`] (`None`: manual poll mode).
#[must_use]
pub fn poll_interval() -> Option<Duration> {
    match POLL_IDLE_US.load(std::sync::atomic::Ordering::Relaxed) {
        MANUAL => None,
        us => Some(Duration::from_micros(us)),
    }
}

/// What a polling thread does after an empty pass: in manual mode, run GNS until there is
/// work; otherwise sleep for [`poll_interval`], or spin.
#[allow(unsafe_code)]
pub fn poll_idle() {
    let interval = poll_interval();
    // Idempotent and cheap when unchanged; switching restarts or stops GNS's service thread.
    // SAFETY: plain C calls on GNS's global state, which `init` started.
    unsafe { SteamNetworkingSockets_SetManualPollMode(interval.is_none()) };
    match interval {
        // SAFETY: as above; manual mode is on, as GNS requires for `Poll`.
        None => unsafe { SteamNetworkingSockets_Poll(MANUAL_MAX_WAIT_MS) },
        Some(Duration::ZERO) => std::hint::spin_loop(),
        Some(d) => std::thread::sleep(d),
    }
}

/// Declares this side's lanes on a new connection: control, datagrams, then the topic lanes.
///
/// # Errors
/// If the connection is gone.
pub fn configure_lanes<S: IsReady>(
    socket: &GnsSocket<S>,
    conn: GnsConnection,
) -> Result<(), String> {
    let lanes = vec![GnsLane::new(0, 1); 2 + usize::from(topic_lanes())];
    socket
        .configure_connection_lanes(conn, &lanes)
        .map_err(|e| format!("{e:?}"))
}

fn lane(topic: TopicAlias) -> u16 {
    // The modulo keeps the value below the lane count (a u16), so the cast never truncates.
    #[allow(clippy::cast_possible_truncation)]
    let l = (topic.0 % u32::from(topic_lanes())) as u16;
    2 + l
}

/// GNS application close codes start at 1000.
const APP_MIN: u32 = 1000;

/// Our error code as a GNS end reason.
#[must_use]
pub fn end_reason(code: pubsub_proto::ErrorCode) -> u32 {
    APP_MIN + code.0.min(999)
}

/// Our error code from a GNS end reason, if the application set it.
#[must_use]
pub fn error_code(end_reason: u32) -> Option<pubsub_proto::ErrorCode> {
    (APP_MIN..APP_MIN + 1000)
        .contains(&end_reason)
        .then(|| pubsub_proto::ErrorCode(end_reason - APP_MIN))
}

/// Why GNS refused a send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendError {
    /// The connection is gone.
    Gone,
    /// The peer's send buffer is full: it does not keep up (a slow consumer).
    Full,
}

/// Sends one control message right away, outside the send loop (e.g. a reject before close).
///
/// # Errors
/// If GNS refused the send.
pub fn send_control<C: ControlFrame, S: IsReady>(
    socket: &GnsSocket<S>,
    conn: GnsConnection,
    msg: &C,
) -> Result<(), SendError> {
    let mut out = Vec::new();
    control_message(&mut out, conn, std::slice::from_ref(msg));
    send(socket, out)
}

/// Drains `outbox` onto a GNS connection until a send fails, and returns why. Same batching
/// as the QUIC [`crate::send_loop`]: wait for work, linger, then send everything in one call.
/// While GNS holds more than `MAX_PENDING` unsent reliable bytes the loop waits, so a slow
/// peer backs up into the outbox, as QUIC flow control does.
pub async fn send_loop<C: ControlFrame, S: IsReady>(
    socket: &GnsSocket<S>,
    conn: GnsConnection,
    outbox: &Outbox<C>,
    linger: Duration,
) -> SendError {
    loop {
        outbox.ready().await;
        if linger.is_zero() {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(linger).await;
        }
        loop {
            match socket.get_connection_real_time_status(conn, 0) {
                Ok((s, _)) if s.pending_bytes_reliable() > MAX_PENDING => {
                    tokio::time::sleep(PENDING_POLL).await;
                }
                Ok(_) => break,
                Err(_) => return SendError::Gone,
            }
        }
        // GNS messages are not Send: they are built and handed over without an await between.
        if let Err(e) = flush(socket, conn, outbox.take()) {
            debug!("GNS send loop ended: {e:?}");
            return e;
        }
    }
}

type Out = Vec<gns::GnsNetworkMessage<gns::ToSend>>;

fn flush<C: ControlFrame, S: IsReady>(
    socket: &GnsSocket<S>,
    conn: GnsConnection,
    batch: Batch<C>,
) -> Result<(), SendError> {
    let mut out = Vec::new();
    if !batch.control.is_empty() {
        control_message(&mut out, conn, &batch.control);
    }
    datagrams(&mut out, conn, &batch.unreliable);
    topics(&mut out, conn, batch.reliable);
    for topic in batch.finish {
        let mut b = BytesMut::new();
        b.put_u8(END_TOPIC);
        put_stream_header(&mut b, topic);
        push(
            &mut out,
            conn,
            Vec::from(b),
            SendFlags::RELIABLE,
            lane(topic),
        );
    }
    send(socket, out)
}

fn send<S: IsReady>(socket: &GnsSocket<S>, out: Out) -> Result<(), SendError> {
    if out.is_empty() {
        return Ok(());
    }
    let mut result = Ok(());
    for outcome in socket.send_messages(out) {
        match outcome {
            gns::SendOutcome::Sent(_) | gns::SendOutcome::Skipped(_) => {}
            gns::SendOutcome::Failed(gns::sys::EResult::k_EResultLimitExceeded, _) => {
                result = Err(SendError::Full);
            }
            gns::SendOutcome::Failed(..) => return Err(SendError::Gone),
        }
    }
    result
}

fn push(out: &mut Out, conn: GnsConnection, bytes: Vec<u8>, flags: SendFlags, lane: u16) {
    // Only reached on a connection, so GNS is running.
    let Ok(global) = GnsGlobal::get() else { return };
    // GNS takes ownership of the buffer: no copy.
    let msg = global
        .utils()
        .allocate_message(conn, flags, bytes)
        .set_lane(lane);
    out.push(msg);
}

fn control_message<C: ControlFrame>(out: &mut Out, conn: GnsConnection, control: &[C]) {
    let mut b = BytesMut::new();
    b.put_u8(CONTROL);
    for m in control {
        m.encode_frame(&mut b);
    }
    push(out, conn, Vec::from(b), SendFlags::RELIABLE, CONTROL_LANE);
}

fn datagrams(out: &mut Out, conn: GnsConnection, data: &[Data]) {
    // The kind byte is written in place: each datagram goes to GNS without a copy.
    let mut w = DatagramWriter::with_prefix(MAX_DATAGRAM, &[DATAGRAM]);
    let flags = SendFlags::UNRELIABLE | SendFlags::NO_NAGLE;
    for d in data {
        match w.push(d.topic, d.publisher, &d.payload) {
            Ok(true) => {}
            Ok(false) => {
                if let Some(v) = w.take_vec() {
                    push(out, conn, v, flags, DATAGRAM_LANE);
                }
                let _ = w.push(d.topic, d.publisher, &d.payload);
            }
            Err(EncodeError::PayloadTooLarge { len, max }) => {
                debug!(len, max, "dropping oversized datagram payload");
            }
        }
    }
    if let Some(v) = w.take_vec() {
        push(out, conn, v, flags, DATAGRAM_LANE);
    }
}

fn topics(out: &mut Out, conn: GnsConnection, reliable: Vec<Data>) {
    // Per topic, in arrival order: frames written straight into chunks sized up front, so each
    // payload is copied once (GNS messages are contiguous buffers).
    let mut order: Vec<TopicAlias> = Vec::new();
    let mut groups: HashMap<TopicAlias, Vec<Data>> = HashMap::new();
    for d in reliable {
        groups
            .entry(d.topic)
            .or_insert_with(|| {
                order.push(d.topic);
                Vec::new()
            })
            .push(d);
    }
    let mut headers = BytesMut::new();
    for topic in order {
        let Some(group) = groups.remove(&topic) else {
            continue;
        };
        headers.clear();
        let mut ends = Vec::with_capacity(group.len());
        for d in &group {
            put_frame_header(&mut headers, d.publisher, d.payload.len());
            ends.push(headers.len());
        }
        let mut left = headers.len() + group.iter().map(|d| d.payload.len()).sum::<usize>();
        let mut chunk = BytesMut::new();
        let mut start = 0;
        for (d, end) in group.iter().zip(ends) {
            for part in [&headers[start..end], &d.payload[..]] {
                let mut part = part;
                while !part.is_empty() {
                    if chunk.is_empty() {
                        chunk.reserve(left.min(MAX_CHUNK) + 8);
                        chunk.put_u8(TOPIC);
                        put_stream_header(&mut chunk, topic);
                    }
                    let n = part.len().min(MAX_CHUNK.saturating_sub(chunk.len()).max(1));
                    chunk.put_slice(&part[..n]);
                    part = &part[n..];
                    left -= n;
                    if chunk.len() >= MAX_CHUNK {
                        let full = std::mem::take(&mut chunk);
                        push(out, conn, Vec::from(full), SendFlags::RELIABLE, lane(topic));
                    }
                }
            }
            start = end;
        }
        if !chunk.is_empty() {
            push(
                out,
                conn,
                Vec::from(chunk),
                SendFlags::RELIABLE,
                lane(topic),
            );
        }
    }
}

/// A GNS poll group for client connections: one receive call covers all of them, instead of
/// one per connection (which contends on GNS's locks and stalls a process holding hundreds of
/// connections). gns-rs only offers poll groups to listen sockets, hence the raw calls.
#[derive(Debug)]
pub struct PollGroup(gns::sys::HSteamNetPollGroup);

// Raw GNS calls. Handles are plain integers that GNS validates; a stale one makes the call fail,
// it is never dereferenced by us.
#[allow(unsafe_code)]
impl PollGroup {
    /// Creates a poll group. `_global` proves GNS is running.
    #[must_use]
    pub fn new(_global: &'static GnsGlobal) -> Option<Self> {
        // SAFETY: GNS is initialized (GnsGlobal exists); the call takes no pointers.
        let group =
            unsafe { gns::sys::SteamAPI_ISteamNetworkingSockets_CreatePollGroup(sockets()) };
        (group != gns::sys::k_HSteamNetPollGroup_Invalid).then_some(Self(group))
    }

    /// Moves a connection into the group (its pending messages follow, in order). False if the
    /// connection is gone.
    #[allow(clippy::must_use_candidate)] // callers may ignore a gone connection
    pub fn add(&self, conn: GnsConnection) -> bool {
        set_group(conn, self.0)
    }

    /// Takes a connection out of the group: GNS keeps its messages until it is added back.
    #[allow(clippy::must_use_candidate)]
    pub fn remove(&self, conn: GnsConnection) -> bool {
        set_group(conn, gns::sys::k_HSteamNetPollGroup_Invalid)
    }

    /// Hands up to `N` received messages to `f` as buffers that own the GNS message (no copy;
    /// released when the last `Bytes` referencing it drops). Returns how many.
    pub fn receive_owned<const N: usize>(&self, mut f: impl FnMut(GnsConnection, Bytes)) -> usize {
        let mut msgs = [std::ptr::null_mut::<gns::sys::SteamNetworkingMessage_t>(); N];
        let n = self.fill(&mut msgs);
        for &m in &msgs[..n] {
            let msg = OwnedMessage(m);
            let conn = msg.conn();
            f(conn, Bytes::from_owner(msg));
        }
        n
    }

    fn fill(&self, msgs: &mut [*mut gns::sys::SteamNetworkingMessage_t]) -> usize {
        let max = i32::try_from(msgs.len()).unwrap_or(i32::MAX);
        // SAFETY: `msgs` has room for `max` pointers; GNS fills the first `n`.
        let n = unsafe {
            gns::sys::SteamAPI_ISteamNetworkingSockets_ReceiveMessagesOnPollGroup(
                sockets(),
                self.0,
                msgs.as_mut_ptr(),
                max,
            )
        };
        usize::try_from(n).unwrap_or(0).min(msgs.len())
    }

    /// Hands up to `N` received messages to `f`, then releases them. Returns how many.
    pub fn receive<const N: usize>(&self, mut f: impl FnMut(GnsConnection, &[u8])) -> usize {
        let mut msgs = [std::ptr::null_mut::<gns::sys::SteamNetworkingMessage_t>(); N];
        let n = self.fill(&mut msgs);
        for &m in &msgs[..n] {
            let msg = OwnedMessage(m);
            f(msg.conn(), msg.as_ref());
        }
        n
    }
}

#[allow(unsafe_code)]
impl Drop for PollGroup {
    fn drop(&mut self) {
        // SAFETY: plain handle, validated by GNS.
        unsafe {
            gns::sys::SteamAPI_ISteamNetworkingSockets_DestroyPollGroup(sockets(), self.0);
        }
    }
}

/// A received GNS message we own until dropped.
struct OwnedMessage(*mut gns::sys::SteamNetworkingMessage_t);

// SAFETY: a received message is ours alone (GNS no longer touches it) and may be read and
// released from any thread.
#[allow(unsafe_code)]
unsafe impl Send for OwnedMessage {}
#[allow(unsafe_code)]
unsafe impl Sync for OwnedMessage {}

#[allow(unsafe_code)]
impl OwnedMessage {
    fn conn(&self) -> GnsConnection {
        // SAFETY: a valid message from ReceiveMessagesOnPollGroup.
        GnsConnection::from_raw(unsafe { (*self.0).m_conn })
    }
}

#[allow(unsafe_code)]
impl AsRef<[u8]> for OwnedMessage {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: the payload is `m_cbSize` bytes at `m_pData` (null only when empty), valid
        // until the message is released in Drop.
        unsafe {
            let msg = &*self.0;
            let len = usize::try_from(msg.m_cbSize).unwrap_or(0);
            if len == 0 || msg.m_pData.is_null() {
                &[]
            } else {
                std::slice::from_raw_parts(msg.m_pData.cast::<u8>(), len)
            }
        }
    }
}

#[allow(unsafe_code)]
impl Drop for OwnedMessage {
    fn drop(&mut self) {
        // SAFETY: released exactly once.
        unsafe { gns::sys::SteamAPI_SteamNetworkingMessage_t_Release(self.0) }
    }
}

/// A connection's bounded inbox, filled by a polling thread from a [`PollGroup`]. When full,
/// the connection leaves the group: GNS holds its messages, its receive buffer fills and drops
/// packets, and the peer's send buffer backs up, as flow control would. The polling thread
/// calls [`Inbox::resume`] each pass to drain what was spilled and rejoin the group.
#[derive(Debug)]
pub struct Inbox<T> {
    conn: GnsConnection,
    tx: std::sync::Mutex<Option<tokio::sync::mpsc::Sender<T>>>,
    /// Already received while full: at most one receive batch.
    spill: std::sync::Mutex<std::collections::VecDeque<T>>,
    paused: std::sync::atomic::AtomicBool,
}

fn lock<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl<T> Inbox<T> {
    /// An inbox of `capacity` messages for `conn`, and its receiving end.
    #[must_use]
    pub fn new(conn: GnsConnection, capacity: usize) -> (Self, tokio::sync::mpsc::Receiver<T>) {
        let (tx, rx) = tokio::sync::mpsc::channel(capacity.max(2));
        let inbox = Self {
            conn,
            tx: std::sync::Mutex::new(Some(tx)),
            spill: std::sync::Mutex::default(),
            paused: std::sync::atomic::AtomicBool::new(false),
        };
        (inbox, rx)
    }

    /// Queues a message; past a full inbox, spills it and takes the connection out of `group`.
    pub fn push(&self, msg: T, group: &PollGroup) {
        use tokio::sync::mpsc::error::TrySendError;
        let tx = lock(&self.tx);
        let Some(tx) = tx.as_ref() else { return };
        let mut spill = lock(&self.spill);
        let msg = if spill.is_empty() {
            match tx.try_send(msg) {
                Ok(()) | Err(TrySendError::Closed(_)) => return,
                Err(TrySendError::Full(m)) => m,
            }
        } else {
            msg
        };
        spill.push_back(msg);
        if !self.paused.swap(true, std::sync::atomic::Ordering::Relaxed) {
            group.remove(self.conn);
        }
    }

    /// Moves spilled messages to the inbox and rejoins `group` once half of it is free.
    pub fn resume(&self, group: &PollGroup) {
        use tokio::sync::mpsc::error::TrySendError;
        if !self.paused.load(std::sync::atomic::Ordering::Relaxed) {
            return;
        }
        let Some(tx) = lock(&self.tx).clone() else {
            return;
        };
        let mut spill = lock(&self.spill);
        while let Some(m) = spill.pop_front() {
            if let Err(e) = tx.try_send(m) {
                if let TrySendError::Full(m) = e {
                    spill.push_front(m);
                }
                return;
            }
        }
        if tx.capacity() >= tx.max_capacity() / 2 {
            self.paused
                .store(false, std::sync::atomic::Ordering::Relaxed);
            group.add(self.conn);
        }
    }

    /// Ends the inbox: the receiver sees it end after what is queued. False if already closed.
    pub fn close(&self) -> bool {
        lock(&self.tx).take().is_some()
    }

    /// True once [`close`](Self::close) was called.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        lock(&self.tx).is_none()
    }
}

#[allow(unsafe_code)]
fn set_group(conn: GnsConnection, group: gns::sys::HSteamNetPollGroup) -> bool {
    // SAFETY: plain handles, validated by GNS.
    unsafe {
        gns::sys::SteamAPI_ISteamNetworkingSockets_SetConnectionPollGroup(
            sockets(),
            raw(conn),
            group,
        )
    }
}

#[allow(unsafe_code)]
fn sockets() -> *mut gns::sys::ISteamNetworkingSockets {
    // SAFETY: returns the global interface pointer; callers hold a GnsGlobal, so GNS is up.
    unsafe { gns::sys::SteamAPI_SteamNetworkingSockets_v009() }
}

#[allow(unsafe_code)]
fn raw(conn: GnsConnection) -> gns::sys::HSteamNetConnection {
    // SAFETY: GnsConnection is #[repr(transparent)] over HSteamNetConnection; gns-rs has a
    // from_raw constructor but no getter.
    unsafe { std::mem::transmute::<GnsConnection, gns::sys::HSteamNetConnection>(conn) }
}

/// One decoded GNS message.
#[derive(Debug)]
pub enum Received {
    /// Bytes of the control stream (whole frames from our senders).
    Control(Bytes),
    /// A packed datagram.
    Datagram(Bytes),
    /// Topic messages completed by this chunk (possibly none).
    Topic(Vec<Message>),
}

/// Reassembles topic streams from [`TOPIC`] chunks.
#[derive(Debug)]
pub struct Receiver {
    topics: HashMap<TopicAlias, TopicStreamReader>,
    max_payload_len: usize,
    with_publisher: bool,
}

impl Receiver {
    /// See [`TopicStreamReader::new`] for the arguments.
    #[must_use]
    pub fn new(max_payload_len: usize, with_publisher: bool) -> Self {
        Self {
            topics: HashMap::new(),
            max_payload_len,
            with_publisher,
        }
    }

    /// Decodes one GNS message.
    ///
    /// # Errors
    /// If the message is empty, of an unknown kind, or carries a malformed topic stream.
    pub fn feed(&mut self, mut msg: Bytes) -> Result<Received, DecodeError> {
        if msg.is_empty() {
            return Err(DecodeError::UnexpectedEnd);
        }
        let kind = msg.get_u8();
        match kind {
            CONTROL => Ok(Received::Control(msg)),
            DATAGRAM => Ok(Received::Datagram(msg)),
            TOPIC | END_TOPIC => {
                // The chunk repeats the stream header: a new reader consumes it, an existing
                // one gets only the bytes after it.
                let mut body = msg.clone();
                let alias = pubsub_proto::varint::get(&mut body)?;
                let topic = u32::try_from(alias).map(TopicAlias).map_err(|_| {
                    DecodeError::InvalidValue {
                        what: "topic alias",
                        value: alias,
                    }
                })?;
                if kind == END_TOPIC {
                    self.topics.remove(&topic);
                    return Ok(Received::Topic(Vec::new()));
                }
                let reader = match self.topics.entry(topic) {
                    std::collections::hash_map::Entry::Occupied(e) => {
                        let r = e.into_mut();
                        r.push(&body);
                        r
                    }
                    std::collections::hash_map::Entry::Vacant(e) => {
                        let r = e.insert(TopicStreamReader::new(
                            self.max_payload_len,
                            self.with_publisher,
                        ));
                        r.push(&msg);
                        r
                    }
                };
                let mut out = Vec::new();
                while let Some(m) = reader.next_message()? {
                    out.push(m);
                }
                Ok(Received::Topic(out))
            }
            _ => Err(DecodeError::InvalidValue {
                what: "GNS message kind",
                value: kind.into(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(kind: u8, topic: u32, body: &[u8]) -> Bytes {
        let mut b = BytesMut::new();
        b.put_u8(kind);
        put_stream_header(&mut b, TopicAlias(topic));
        b.put_slice(body);
        b.freeze()
    }

    #[test]
    fn topic_stream_survives_chunking_and_end() {
        let mut frames = BytesMut::new();
        for p in [&b"hello"[..], b"world"] {
            put_frame_header(&mut frames, None, p.len());
            frames.put_slice(p);
        }
        let (a, b) = frames.split_at(3);
        let mut r = Receiver::new(1024, false);
        let Received::Topic(m) = r.feed(chunk(TOPIC, 7, a)).unwrap() else {
            panic!()
        };
        assert_eq!(m.len(), 0);
        let Received::Topic(m) = r.feed(chunk(TOPIC, 7, b)).unwrap() else {
            panic!()
        };
        let got: Vec<_> = m.iter().map(|m| (m.topic, m.payload.clone())).collect();
        assert_eq!(
            got,
            [
                (TopicAlias(7), Bytes::from_static(b"hello")),
                (TopicAlias(7), Bytes::from_static(b"world"))
            ]
        );
        // After END_TOPIC a new chunk starts a fresh stream.
        r.feed(chunk(END_TOPIC, 7, b"")).unwrap();
        assert!(r.topics.is_empty());
        assert!(r.feed(Bytes::new()).is_err());
        assert!(r.feed(Bytes::from_static(&[9])).is_err());
    }

    #[test]
    fn inbox_spills_in_order_and_resumes() {
        let group = PollGroup::new(init().unwrap()).unwrap();
        // An invalid handle: GNS refuses the group moves, the inbox logic is what's tested.
        let (inbox, mut rx) = Inbox::new(GnsConnection::from_raw(0), 2);
        for i in 0..5 {
            inbox.push(i, &group);
        }
        // Two queued, three spilled; resume moves none until the receiver makes room.
        inbox.resume(&group);
        let got: Vec<_> = (0..2).map(|_| rx.try_recv().unwrap()).collect();
        assert_eq!(got, [0, 1]);
        assert!(rx.try_recv().is_err());
        inbox.resume(&group);
        inbox.push(5, &group); // behind the spill, not ahead of it
        let mut got = Vec::new();
        while got.len() < 4 {
            match rx.try_recv() {
                Ok(v) => got.push(v),
                Err(_) => inbox.resume(&group),
            }
        }
        assert_eq!(got, [2, 3, 4, 5]);
        assert!(inbox.close());
        assert!(!inbox.close());
        assert!(inbox.is_closed());
        inbox.push(6, &group);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn end_reasons_round_trip() {
        let c = pubsub_proto::ErrorCode::SLOW_CONSUMER;
        assert_eq!(error_code(end_reason(c)), Some(c));
        assert_eq!(error_code(5008), None);
    }
}
