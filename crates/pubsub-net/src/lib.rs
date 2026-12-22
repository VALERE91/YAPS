//! QUIC plumbing shared by the broker and the client library: a per-connection outbox and the
//! send task that drains it.
//!
//! Producers push from any task without blocking. One send task per connection drains the
//! whole outbox in a single pass: control frames, packed datagrams, and one batched write per
//! reliable topic stream (payloads are never copied).

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::{Bytes, BytesMut};
use pubsub_proto::{
    ClientId, ClientMessage, DatagramWriter, EncodeError, Reliability, ServerMessage, TopicAlias,
    put_frame_header, put_shared_frame_header, put_shared_stream_header, put_stream_header,
};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::sync::Notify;
use tracing::{debug, info};

#[cfg(target_os = "linux")]
mod batch_socket;
#[cfg(feature = "gns")]
pub mod gns;
mod session;

pub use session::{Closed, RecvStream, SendStream, Session, WriteError};

/// QUIC transport settings for real-time game traffic, shared by the broker and the client.
///
/// quinn's defaults target bulk web transfers on a 100 ms, 100 Mbit/s path: 1.25 MB per
/// stream, an unlimited connection window, a 10 MB send window, about 1 MiB of datagram
/// buffering each way, Cubic, and a 333 ms initial RTT. Games send small, frequent messages
/// and prefer fresh state to queued state, so this profile:
/// - uses BBR, which keeps queues short instead of filling buffers until loss;
/// - starts loss detection from a 15 ms RTT estimate (as in the conference study) until
///   measured;
/// - keeps 64 KiB of outgoing and 128 KiB of incoming datagrams, so stale positions are
///   dropped rather than delivered late;
/// - bounds flow-control windows (256 KiB per stream, 4 MiB per connection, 2 MiB of unsent
///   data), plenty for game events and snapshots and a cap on memory per connection.
///
/// Delayed acknowledgments (the ACK frequency extension, every fifth packet or 10 ms) were
/// measured and left out: in the arena workload they raised CPU by 15 to 20% on both sides.
///
/// Callers add their own stream limits and timeouts.
#[must_use]
pub fn game_transport_config() -> quinn::TransportConfig {
    let mut t = quinn::TransportConfig::default();
    t.congestion_controller_factory(std::sync::Arc::new(quinn::congestion::BbrConfig::default()))
        .initial_rtt(std::time::Duration::from_millis(15))
        .datagram_send_buffer_size(64 * 1024)
        .datagram_receive_buffer_size(Some(128 * 1024))
        .stream_receive_window(quinn::VarInt::from_u32(256 * 1024))
        .receive_window(quinn::VarInt::from_u32(4 << 20))
        .send_window(2 << 20);
    t
}

/// Binds a UDP socket with kernel buffers as close to `buffer_bytes` as the OS allows.
/// Default buffers (under 1 MiB) overflow under load and the losses throttle QUIC congestion
/// control. Some systems refuse sizes above their cap instead of clamping, so the size is
/// halved until accepted.
///
/// # Errors
/// If the socket cannot be created or bound.
pub fn udp_socket(addr: SocketAddr, buffer_bytes: usize) -> std::io::Result<std::net::UdpSocket> {
    Ok(socket(addr, buffer_bytes, false)?.into())
}

fn socket(addr: SocketAddr, buffer_bytes: usize, reuse_port: bool) -> std::io::Result<Socket> {
    let socket = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))?;
    for set in [Socket::set_recv_buffer_size, Socket::set_send_buffer_size] {
        let mut size = buffer_bytes;
        while size >= 64 * 1024 && set(&socket, size).is_err() {
            size /= 2;
        }
    }
    #[cfg(target_os = "linux")]
    if reuse_port {
        socket.set_reuse_port(true)?;
    }
    #[cfg(not(target_os = "linux"))]
    let _ = reuse_port;
    socket.bind(&addr.into())?;
    Ok(socket)
}

/// A quinn endpoint on a [`udp_socket`], as a server (`Some` config) or client-only (`None`).
///
/// `batch_send`: queue outgoing packets and send up to 64 per system call, to any mix of peers
/// (`sendmmsg`). Linux only; elsewhere it has no effect.
///
/// # Errors
/// If the socket cannot be bound. Must be called inside a tokio runtime.
pub fn endpoint(
    addr: SocketAddr,
    buffer_bytes: usize,
    server: Option<quinn::ServerConfig>,
    batch_send: bool,
) -> std::io::Result<quinn::Endpoint> {
    let socket = udp_socket(addr, buffer_bytes)?;
    log_offload(&socket, server.is_some());
    new_endpoint(quinn::EndpointConfig::default(), server, socket, batch_send)
}

/// `count` server endpoints sharing one UDP port, so socket I/O runs on several threads (one
/// endpoint's driver is the ceiling near 10k clients). Linux only: elsewhere `count` is 1.
///
/// `SO_REUSEPORT` alone hashes the 4-tuple, so a client whose NAT rebinds would land on an
/// endpoint that does not know its connection. Instead each endpoint puts its index in the
/// first byte of the connection IDs it issues, and a classic BPF program steers packets by
/// that byte.
///
/// `batch_send`: see [`endpoint`]. Each socket has its own queue.
///
/// # Errors
/// If a socket cannot be bound or the BPF program attached. Must be called inside a tokio
/// runtime.
pub fn server_endpoints(
    addr: SocketAddr,
    buffer_bytes: usize,
    server: quinn::ServerConfig,
    count: usize,
    batch_send: bool,
) -> std::io::Result<Vec<quinn::Endpoint>> {
    #[cfg(target_os = "linux")]
    let count = count.clamp(1, usize::from(u8::MAX));
    #[cfg(not(target_os = "linux"))]
    let count = {
        if count > 1 {
            tracing::warn!(count, "socket sharding needs Linux; using one socket");
        }
        1
    };
    if count == 1 {
        return Ok(vec![endpoint(
            addr,
            buffer_bytes,
            Some(server),
            batch_send,
        )?]);
    }
    #[cfg(target_os = "linux")]
    {
        let first = socket(addr, buffer_bytes, true)?;
        let addr = first.local_addr()?.as_socket().unwrap_or(addr);
        reuseport::attach_cid_steering(&first, count)?;
        let mut sockets = vec![first];
        // The kernel numbers sockets in bind order: socket i must be endpoint i.
        for _ in 1..count {
            sockets.push(socket(addr, buffer_bytes, true)?);
        }
        info!(count, %addr, "UDP sockets sharded by connection ID");
        (0..=u8::MAX)
            .zip(sockets)
            .map(|(index, s)| {
                let s: std::net::UdpSocket = s.into();
                if index == 0 {
                    log_offload(&s, true);
                }
                let mut config = quinn::EndpointConfig::default();
                config.cid_generator(move || Box::new(reuseport::IndexedCid::new(index)));
                new_endpoint(config, Some(server.clone()), s, batch_send)
            })
            .collect()
    }
    #[cfg(not(target_os = "linux"))]
    unreachable!("count is 1 off Linux")
}

fn new_endpoint(
    config: quinn::EndpointConfig,
    server: Option<quinn::ServerConfig>,
    socket: std::net::UdpSocket,
    batch_send: bool,
) -> std::io::Result<quinn::Endpoint> {
    #[cfg(target_os = "linux")]
    if batch_send {
        info!("batched UDP sends (sendmmsg)");
        return quinn::Endpoint::new_with_abstract_socket(
            config,
            server,
            Arc::new(batch_socket::BatchSocket::new(socket)?),
            Arc::new(quinn::TokioRuntime),
        );
    }
    #[cfg(not(target_os = "linux"))]
    if batch_send {
        tracing::warn!("batched UDP sends need Linux; sending as usual");
    }
    quinn::Endpoint::new(config, server, socket, Arc::new(quinn::TokioRuntime))
}

fn log_offload(socket: &std::net::UdpSocket, server: bool) {
    // quinn-udp silently falls back to one datagram per syscall where the OS or NIC refuses
    // segmentation offload (common in VMs and containers): say what this host granted.
    if let Ok(s) = quinn_udp::UdpSocketState::new(socket.into()) {
        let (gso, gro) = (s.max_gso_segments(), s.gro_segments());
        if server {
            info!(
                gso,
                gro,
                "UDP offload: datagrams per send syscall (gso), per receive buffer (gro); 1 = none"
            );
        } else {
            debug!(
                gso,
                gro,
                "UDP offload: datagrams per send syscall (gso), per receive buffer (gro); 1 = none"
            );
        }
    }
}

#[cfg(target_os = "linux")]
mod reuseport {
    use std::hash::{BuildHasher, RandomState};
    use std::os::fd::AsRawFd;

    use quinn::{ConnectionId, ConnectionIdGenerator};
    use socket2::Socket;

    const CID_LEN: usize = 8;

    /// Random connection IDs whose first byte is the endpoint index.
    pub(crate) struct IndexedCid {
        index: u8,
        // SipHash of a counter under a secret per-endpoint key, like quinn's default generator.
        key: RandomState,
        counter: u64,
    }

    impl IndexedCid {
        pub(crate) fn new(index: u8) -> Self {
            Self {
                index,
                key: RandomState::new(),
                counter: 0,
            }
        }
    }

    impl ConnectionIdGenerator for IndexedCid {
        fn generate_cid(&mut self) -> ConnectionId {
            self.counter += 1;
            let mut bytes = self.key.hash_one(self.counter).to_le_bytes();
            bytes[0] = self.index;
            ConnectionId::new(&bytes)
        }

        fn cid_len(&self) -> usize {
            CID_LEN
        }

        fn cid_lifetime(&self) -> Option<std::time::Duration> {
            None
        }
    }

    /// The reuseport group's program: returns `dcid[0] % count`, the socket index. Short
    /// headers carry the destination CID at byte 1; long headers at byte 6 (after flags,
    /// version, length). A client's first Initial carries its own random CID, which spreads
    /// new connections; every later packet carries a CID this endpoint issued.
    pub(crate) fn attach_cid_steering(socket: &Socket, count: usize) -> std::io::Result<()> {
        use libc::{
            BPF_A, BPF_ABS, BPF_ALU, BPF_B, BPF_JA, BPF_JMP, BPF_JSET, BPF_K, BPF_LD, BPF_MOD,
            BPF_RET, sock_filter, sock_fprog,
        };
        // Not in libc for linux-gnu; 51 on every arch but mips/sparc/parisc.
        const SO_ATTACH_REUSEPORT_CBPF: libc::c_int = 51;
        #[allow(clippy::cast_possible_truncation)] // BPF opcodes fit in u16
        const fn op(code: u32, jt: u8, jf: u8, k: u32) -> sock_filter {
            sock_filter {
                code: code as u16,
                jt,
                jf,
                k,
            }
        }
        let count = u32::try_from(count).expect("count <= 255");
        let program = [
            op(BPF_LD | BPF_B | BPF_ABS, 0, 0, 0),      // A = header byte
            op(BPF_JMP | BPF_JSET | BPF_K, 0, 2, 0x80), // long header?
            op(BPF_LD | BPF_B | BPF_ABS, 0, 0, 6),      // yes: A = dcid[0]
            op(BPF_JMP | BPF_JA, 0, 0, 1),
            op(BPF_LD | BPF_B | BPF_ABS, 0, 0, 1), // no: A = dcid[0]
            op(BPF_ALU | BPF_MOD | BPF_K, 0, 0, count),
            op(BPF_RET | BPF_A, 0, 0, 0),
        ];
        let fprog = sock_fprog {
            len: u16::try_from(program.len()).expect("short program"),
            filter: program.as_ptr().cast_mut(),
        };
        // SAFETY: valid fd; the kernel copies the program before returning.
        #[allow(unsafe_code)]
        let rc = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                libc::SOL_SOCKET,
                SO_ATTACH_REUSEPORT_CBPF,
                std::ptr::from_ref(&fprog).cast(),
                libc::socklen_t::try_from(std::mem::size_of::<sock_fprog>()).expect("small"),
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }
}

/// A control message that can be written as a frame on the control stream.
pub trait ControlFrame {
    /// Appends the frame to `buf`.
    fn encode_frame(&self, buf: &mut BytesMut);
}

impl ControlFrame for ServerMessage {
    fn encode_frame(&self, buf: &mut BytesMut) {
        self.encode(buf);
    }
}

impl ControlFrame for ClientMessage {
    fn encode_frame(&self, buf: &mut BytesMut) {
        self.encode(buf);
    }
}

/// One topic message to send.
#[derive(Debug, Clone)]
pub struct Data {
    /// Topic alias (or [`TopicAlias::POSITIONS`]).
    pub topic: TopicAlias,
    /// Publisher id written on the wire (only toward dedicated servers).
    pub publisher: Option<ClientId>,
    /// Unreliable messages with the same `(topic, key)` replace each other while queued
    /// (e.g. key = publisher id on the broker, entity on position updates).
    pub key: u64,
    /// Payload, sent without copying on streams.
    pub payload: Bytes,
}

/// Everything queued since the last drain.
#[derive(Debug)]
pub struct Batch<C> {
    /// Control messages, in order.
    pub control: Vec<C>,
    /// Unreliable messages, latest per `(topic, key)`.
    pub unreliable: Vec<Data>,
    /// Reliable messages, in order.
    pub reliable: Vec<Data>,
    /// Reliable topic streams to close after the messages above.
    pub finish: Vec<TopicAlias>,
}

impl<C> Default for Batch<C> {
    fn default() -> Self {
        Self {
            control: Vec::new(),
            unreliable: Vec::new(),
            reliable: Vec::new(),
            finish: Vec::new(),
        }
    }
}

/// The reliable backlog would exceed the byte limit; the message was not queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Overflow;

#[derive(Debug)]
struct State<C> {
    batch: Batch<C>,
    latest: HashMap<(TopicAlias, u64), usize>,
    reliable_bytes: usize,
}

/// Pending output for one connection.
#[derive(Debug)]
pub struct Outbox<C> {
    state: Mutex<State<C>>,
    notify: Notify,
    max_reliable_bytes: usize,
}

impl<C> Outbox<C> {
    /// An outbox refusing reliable messages beyond `max_reliable_bytes` queued.
    #[must_use]
    pub fn new(max_reliable_bytes: usize) -> Self {
        Self {
            state: Mutex::new(State {
                batch: Batch::default(),
                latest: HashMap::new(),
                reliable_bytes: 0,
            }),
            notify: Notify::new(),
            max_reliable_bytes,
        }
    }

    fn lock(&self) -> MutexGuard<'_, State<C>> {
        // Every critical section leaves the state consistent, so a poisoned lock is usable.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Queues a control message.
    pub fn push_control(&self, msg: C) {
        self.lock().batch.control.push(msg);
        self.notify.notify_one();
    }

    /// Queues a topic message.
    ///
    /// # Errors
    /// [`Overflow`] if a reliable message would exceed the byte limit (it is not queued).
    pub fn push_data(&self, reliability: Reliability, data: Data) -> Result<(), Overflow> {
        let mut s = self.lock();
        match reliability {
            Reliability::Unreliable => {
                let key = (data.topic, data.key);
                if let Some(&i) = s.latest.get(&key) {
                    s.batch.unreliable[i] = data;
                } else {
                    let i = s.batch.unreliable.len();
                    s.latest.insert(key, i);
                    s.batch.unreliable.push(data);
                }
            }
            Reliability::Reliable => {
                let bytes = s.reliable_bytes + data.payload.len();
                if bytes > self.max_reliable_bytes {
                    return Err(Overflow);
                }
                s.reliable_bytes = bytes;
                s.batch.reliable.push(data);
            }
        }
        drop(s);
        self.notify.notify_one();
        Ok(())
    }

    /// Asks the send task to close a reliable topic stream after what is already queued.
    pub fn finish_topic(&self, topic: TopicAlias) {
        self.lock().batch.finish.push(topic);
        self.notify.notify_one();
    }

    /// Takes everything queued. Reliable bytes are released here: once taken they are bounded
    /// by QUIC flow control instead.
    pub fn take(&self) -> Batch<C> {
        let mut s = self.lock();
        s.latest.clear();
        s.reliable_bytes = 0;
        std::mem::take(&mut s.batch)
    }

    /// Waits until something is queued (returns at once if a push happened since the last wait).
    pub async fn ready(&self) {
        self.notify.notified().await;
    }
}

/// Drains `outbox` onto `conn` until the connection ends or a write fails.
///
/// Reliable messages go on one stream per topic, or with `shared_stream` all on one stream
/// (per-connection isolation: a loss stalls every reliable topic, like a single GNS lane).
///
/// After a wakeup the task waits `linger` (or yields once if zero) before draining, so
/// messages produced in the same instant by different tasks (e.g. one tick fanned out by
/// several shards) leave in the same packets. Fewer, fuller packets is what makes the send
/// path cheap: each packet costs a system call.
pub async fn send_loop<C: ControlFrame, S: Session>(
    conn: S,
    outbox: &Outbox<C>,
    mut control: S::Send,
    linger: std::time::Duration,
    shared_stream: bool,
) {
    let mut streams: HashMap<TopicAlias, S::Send> = HashMap::new();
    let mut buf = BytesMut::new();
    let mut overflow = Spill::default();
    loop {
        tokio::select! {
            () = outbox.ready() => {}
            () = conn.closed() => return,
        }
        if linger.is_zero() {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(linger).await;
        }
        let batch = outbox.take();
        let flushed = if shared_stream {
            flush_shared(&conn, batch, &mut control, &mut streams, &mut buf).await
        } else {
            flush(
                &conn,
                batch,
                &mut control,
                &mut streams,
                &mut overflow,
                &mut buf,
            )
            .await
        };
        if let Err(e) = flushed {
            debug!("send loop ended: {e}");
            return;
        }
    }
}

/// Topics that found no stream credit when they first needed a stream. Waiting for credit
/// would stall the whole connection (datagrams and every other topic) until the peer finishes
/// some stream; instead these topics share one stream, in the shared-stream format, and stay
/// on it so each topic remains in order. They lose isolation from each other, nothing else.
/// The first reliable topic opens that stream (while credit is surely there) and uses it
/// alone until some topic spills, so the spill costs no extra stream.
struct Spill<T> {
    stream: Option<T>,
    started: bool,
    topics: HashSet<TopicAlias>,
}

impl<T> Default for Spill<T> {
    fn default() -> Self {
        Self {
            stream: None,
            started: false,
            topics: HashSet::new(),
        }
    }
}

impl<T: SendStream> Spill<T> {
    async fn write<S: Session<Send = T>>(
        &mut self,
        conn: &S,
        mut c: Vec<Bytes>,
        buf: &mut BytesMut,
    ) -> Result<(), WriteError> {
        if self.stream.is_none() {
            let Some(s) = try_open_uni(conn) else {
                debug!(
                    dropped = c.len() / 2,
                    "no stream credit for the overflow stream"
                );
                return Ok(());
            };
            self.stream = Some(s.map_err(|_| WriteError::Lost)?);
            self.started = false;
        }
        if !self.started {
            put_shared_stream_header(buf);
            c.insert(0, buf.split().freeze());
            self.started = true;
        }
        let Some(stream) = self.stream.as_mut() else {
            return Ok(());
        };
        if let Err(e) = stream.write_all_chunks(&mut c).await {
            if e == WriteError::Lost {
                return Err(e);
            }
            // The peer stopped it: the next write opens another.
            self.stream = None;
        }
        Ok(())
    }
}

/// Opens a unidirectional stream if the peer's stream credit allows it now; `None` instead of
/// waiting for more.
fn try_open_uni<S: Session>(conn: &S) -> Option<Result<S::Send, Closed>> {
    use std::future::Future;
    let mut open = std::pin::pin!(conn.open_uni());
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    match open.as_mut().poll(&mut cx) {
        std::task::Poll::Ready(r) => Some(r),
        std::task::Poll::Pending => None,
    }
}

async fn flush<C: ControlFrame, S: Session>(
    conn: &S,
    batch: Batch<C>,
    control: &mut S::Send,
    streams: &mut HashMap<TopicAlias, S::Send>,
    overflow: &mut Spill<S::Send>,
    buf: &mut BytesMut,
) -> Result<(), WriteError> {
    if !batch.control.is_empty() {
        for m in &batch.control {
            m.encode_frame(buf);
        }
        control.write_all(&buf.split()).await?;
    }

    if !batch.unreliable.is_empty() {
        send_datagrams(conn, &batch.unreliable);
    }

    // One write per topic, in arrival order within each topic. Headers are zero-copy slices of
    // one buffer; payloads are the publisher's buffers.
    // shortcut: topics are written one after another, so a topic stalled on its stream window
    // delays the others; spawn per-topic writers if that shows up under load.
    let mut order: Vec<TopicAlias> = Vec::new();
    let mut chunks: HashMap<TopicAlias, Vec<Bytes>> = HashMap::new();
    let mut spill = Vec::new();
    for d in batch.reliable {
        if !streams.contains_key(&d.topic) && !overflow.topics.contains(&d.topic) {
            match try_open_uni(conn) {
                Some(s) if overflow.stream.is_some() => {
                    streams.insert(d.topic, s.map_err(|_| WriteError::Lost)?);
                    put_stream_header(buf, d.topic);
                    chunks.insert(d.topic, vec![buf.split().freeze()]);
                    order.push(d.topic);
                }
                Some(s) => {
                    overflow.stream = Some(s.map_err(|_| WriteError::Lost)?);
                    overflow.started = false;
                    overflow.topics.insert(d.topic);
                }
                None => {
                    overflow.topics.insert(d.topic);
                }
            }
        }
        if overflow.topics.contains(&d.topic) {
            put_shared_frame_header(buf, d.topic, d.publisher, d.payload.len());
            spill.push(buf.split().freeze());
            spill.push(d.payload);
            continue;
        }
        let c = chunks.entry(d.topic).or_insert_with(|| {
            order.push(d.topic);
            Vec::new()
        });
        put_frame_header(buf, d.publisher, d.payload.len());
        c.push(buf.split().freeze());
        c.push(d.payload);
    }
    if !spill.is_empty() {
        overflow.write(conn, spill, buf).await?;
    }
    for topic in order {
        let mut c = chunks.remove(&topic).unwrap_or_default();
        let Some(stream) = streams.get_mut(&topic) else {
            continue;
        };
        if let Err(e) = stream.write_all_chunks(&mut c).await {
            if e == WriteError::Lost {
                return Err(e);
            }
            // The peer stopped this topic stream: drop it, the next message reopens one.
            streams.remove(&topic);
        }
    }

    for topic in batch.finish {
        if let Some(mut s) = streams.remove(&topic) {
            s.finish();
        }
        overflow.topics.remove(&topic);
    }
    Ok(())
}

/// [`flush`] with every reliable message on one shared stream, kept under the reserved alias.
async fn flush_shared<C: ControlFrame, S: Session>(
    conn: &S,
    batch: Batch<C>,
    control: &mut S::Send,
    streams: &mut HashMap<TopicAlias, S::Send>,
    buf: &mut BytesMut,
) -> Result<(), WriteError> {
    let reliable = Batch {
        control: batch.control,
        unreliable: batch.unreliable,
        reliable: Vec::new(),
        finish: Vec::new(),
    };
    flush(conn, reliable, control, streams, &mut Spill::default(), buf).await?;
    if batch.reliable.is_empty() {
        return Ok(());
    }
    let key = TopicAlias::POSITIONS;
    let mut c = Vec::with_capacity(2 * batch.reliable.len() + 1);
    if let std::collections::hash_map::Entry::Vacant(e) = streams.entry(key) {
        let s = conn.open_uni().await.map_err(|_| WriteError::Lost)?;
        put_shared_stream_header(buf);
        c.push(buf.split().freeze());
        e.insert(s);
    }
    for d in batch.reliable {
        put_shared_frame_header(buf, d.topic, d.publisher, d.payload.len());
        c.push(buf.split().freeze());
        c.push(d.payload);
    }
    if let Some(stream) = streams.get_mut(&key)
        && let Err(e) = stream.write_all_chunks(&mut c).await
    {
        if e == WriteError::Lost {
            return Err(e);
        }
        // The peer stopped the stream: the next batch opens a new one.
        streams.remove(&key);
    }
    Ok(())
}

fn send_datagrams<S: Session>(conn: &S, data: &[Data]) {
    let Some(max) = conn.max_datagram_size() else {
        debug!("peer does not accept datagrams");
        return;
    };
    let mut w = DatagramWriter::new(max);
    let send = |d: Bytes| conn.send_datagram(d);
    for d in data {
        match w.push(d.topic, d.publisher, &d.payload) {
            Ok(true) => {}
            Ok(false) => {
                send(w.take().unwrap_or_default());
                // Fits in an empty datagram: push() only says no when the current one is full.
                let _ = w.push(d.topic, d.publisher, &d.payload);
            }
            Err(EncodeError::PayloadTooLarge { len, max }) => {
                debug!(len, max, "dropping oversized datagram payload");
            }
        }
    }
    if let Some(d) = w.take() {
        send(d);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(topic: u32, key: u64, payload: &'static [u8]) -> Data {
        Data {
            topic: TopicAlias(topic),
            publisher: None,
            key,
            payload: Bytes::from_static(payload),
        }
    }

    #[test]
    fn udp_socket_gets_bigger_buffers() {
        let s = udp_socket("127.0.0.1:0".parse().unwrap(), 4 << 20).unwrap();
        let s = socket2::Socket::from(s);
        // Whatever the OS cap, we end up well above the usual sub-megabyte default.
        assert!(s.recv_buffer_size().unwrap() >= 1 << 20);
    }

    #[test]
    fn unreliable_conflates_per_topic_and_key() {
        let o = Outbox::<ServerMessage>::new(100);
        for d in [
            data(1, 1, b"a"),
            data(1, 2, b"b"),
            data(1, 1, b"c"),
            data(2, 1, b"d"),
        ] {
            o.push_data(Reliability::Unreliable, d).unwrap();
        }
        let got: Vec<_> = o
            .take()
            .unreliable
            .iter()
            .map(|d| d.payload.clone())
            .collect();
        assert_eq!(got, [&b"c"[..], b"b", b"d"]);
        assert!(o.take().unreliable.is_empty());
    }

    #[test]
    fn reliable_keeps_order_and_refuses_past_limit() {
        let o = Outbox::<ServerMessage>::new(4);
        o.push_data(Reliability::Reliable, data(1, 0, b"ab"))
            .unwrap();
        o.push_data(Reliability::Reliable, data(1, 0, b"cd"))
            .unwrap();
        assert_eq!(
            o.push_data(Reliability::Reliable, data(1, 0, b"e")),
            Err(Overflow)
        );
        let b = o.take();
        assert_eq!(b.reliable.len(), 2, "refused message was not queued");
        // Taking releases the budget.
        o.push_data(Reliability::Reliable, data(1, 0, b"abcd"))
            .unwrap();
    }
}
