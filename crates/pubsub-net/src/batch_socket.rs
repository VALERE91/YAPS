//! A UDP socket for quinn that sends many packets, to any mix of clients, per system call.
//!
//! quinn sends each transmit with its own `sendmsg`, and GSO only merges packets to one client.
//! Here `try_send` copies the transmit into a queue and one task per socket empties it with
//! `sendmmsg`. One queue and one sender keep every client's packets in order.

use std::collections::HashMap;
use std::io::{self, IoSliceMut};
use std::net::{IpAddr, SocketAddr};
use std::ops::Range;
use std::os::fd::AsRawFd;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker, ready};

use quinn::udp::{EcnCodepoint, RecvMeta, Transmit, UdpSocketState};
use quinn::{AsyncUdpSocket, UdpPoller};
use tokio::io::Interest;
use tokio::sync::Notify;

/// Transmits per `sendmmsg` (each one up to 64 packets with GSO).
const BATCH: usize = 64;
/// The queue is full at either limit: `try_send` then returns `WouldBlock`, so quinn holds
/// packets back as it does when the kernel buffer is full.
const MAX_QUEUED: usize = 1024;
const MAX_QUEUED_BYTES: usize = 4 << 20;

/// A transmit whose contents are `Batch::data[range]`.
#[derive(Debug)]
struct Queued {
    range: Range<usize>,
    destination: SocketAddr,
    ecn: Option<EcnCodepoint>,
    segment_size: Option<usize>,
    src_ip: Option<IpAddr>,
}

#[derive(Debug, Default)]
struct Batch {
    data: Vec<u8>,
    transmits: Vec<Queued>,
}

impl Batch {
    fn is_full(&self) -> bool {
        self.transmits.len() >= MAX_QUEUED || self.data.len() >= MAX_QUEUED_BYTES
    }

    fn transmit(&self, q: &Queued) -> Transmit<'_> {
        Transmit {
            destination: q.destination,
            ecn: q.ecn,
            contents: &self.data[q.range.clone()],
            segment_size: q.segment_size,
            src_ip: q.src_ip,
        }
    }
}

#[derive(Debug, Default)]
struct Queue {
    batch: Batch,
    /// Pollers waiting for room, by poller id.
    waiting: HashMap<u64, Waker>,
    closed: bool,
}

#[derive(Debug)]
struct Shared {
    io: tokio::net::UdpSocket,
    state: UdpSocketState,
    queue: Mutex<Queue>,
    /// Wakes the flush task: the queue is no longer empty, or the socket was dropped.
    queued: Notify,
    last_poller: AtomicU64,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Queue> {
        // Every critical section leaves the queue consistent, so a poisoned lock is usable.
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// See the module documentation.
#[derive(Debug)]
pub(crate) struct BatchSocket(Arc<Shared>);

impl BatchSocket {
    /// Wraps `socket` and starts its flush task on the current tokio runtime.
    pub(crate) fn new(socket: std::net::UdpSocket) -> io::Result<Self> {
        let shared = Arc::new(Shared {
            // First: it makes the socket non-blocking, which tokio requires.
            state: UdpSocketState::new((&socket).into())?,
            io: tokio::net::UdpSocket::from_std(socket)?,
            queue: Mutex::default(),
            queued: Notify::new(),
            last_poller: AtomicU64::new(0),
        });
        tokio::spawn(flush_loop(shared.clone()));
        Ok(Self(shared))
    }
}

impl Drop for BatchSocket {
    fn drop(&mut self) {
        self.0.lock().closed = true;
        self.0.queued.notify_one();
    }
}

impl AsyncUdpSocket for BatchSocket {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> {
        Box::pin(Poller {
            id: self.0.last_poller.fetch_add(1, Ordering::Relaxed),
            shared: self.0.clone(),
        })
    }

    fn try_send(&self, t: &Transmit) -> io::Result<()> {
        let mut q = self.0.lock();
        if q.batch.is_full() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let start = q.batch.data.len();
        q.batch.data.extend_from_slice(t.contents);
        let range = start..q.batch.data.len();
        q.batch.transmits.push(Queued {
            range,
            destination: t.destination,
            ecn: t.ecn,
            segment_size: t.segment_size,
            src_ip: t.src_ip,
        });
        let first = q.batch.transmits.len() == 1;
        drop(q);
        if first {
            self.0.queued.notify_one();
        }
        Ok(())
    }

    fn poll_recv(
        &self,
        cx: &mut Context,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        let Shared { io, state, .. } = &*self.0;
        loop {
            ready!(io.poll_recv_ready(cx))?;
            if let Ok(n) = io.try_io(Interest::READABLE, || state.recv(io.into(), bufs, meta)) {
                return Poll::Ready(Ok(n));
            }
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.io.local_addr()
    }

    fn max_transmit_segments(&self) -> usize {
        self.0.state.max_gso_segments()
    }

    fn max_receive_segments(&self) -> usize {
        self.0.state.gro_segments()
    }

    fn may_fragment(&self) -> bool {
        self.0.state.may_fragment()
    }
}

#[derive(Debug)]
struct Poller {
    id: u64,
    shared: Arc<Shared>,
}

impl UdpPoller for Poller {
    fn poll_writable(self: Pin<&mut Self>, cx: &mut Context) -> Poll<io::Result<()>> {
        let mut q = self.shared.lock();
        if q.batch.is_full() {
            q.waiting.insert(self.id, cx.waker().clone());
            return Poll::Pending;
        }
        Poll::Ready(Ok(()))
    }
}

/// Sends what is queued until the [`BatchSocket`] is dropped and its queue is empty.
async fn flush_loop(s: Arc<Shared>) {
    let mut batch = Batch::default();
    loop {
        s.queued.notified().await;
        // Let the connections that are ready now queue their packets too. Without this the
        // task runs right after the first one and sends a batch of one.
        tokio::task::yield_now().await;
        let (waiting, closed) = {
            let mut q = s.lock();
            std::mem::swap(&mut q.batch, &mut batch);
            (std::mem::take(&mut q.waiting), q.closed)
        };
        for w in waiting.into_values() {
            w.wake();
        }
        send_all(&s, &batch).await;
        batch.data.clear();
        batch.transmits.clear();
        if closed {
            return;
        }
    }
}

async fn send_all(s: &Shared, batch: &Batch) {
    let mut rest = &batch.transmits[..];
    while !rest.is_empty() {
        let chunk = &rest[..rest.len().min(BATCH)];
        let send = || sendmmsg(&s.io, &batch.data, chunk);
        let done = match s.io.async_io(Interest::WRITABLE, send).await {
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => 0,
            // The first transmit failed. quinn-udp's own send handles it as without batching:
            // drops failed MTU probes, turns GSO off if the network card refuses it.
            Err(_) => {
                let t = batch.transmit(&chunk[0]);
                let send = || s.state.send((&s.io).into(), &t);
                let _ = s.io.async_io(Interest::WRITABLE, send).await;
                1
            }
        };
        rest = &rest[done..];
    }
}

/// Control messages of one transmit: the same ones quinn-udp sends.
#[derive(Clone)]
#[repr(C, align(8))] // the alignment of cmsghdr
struct Control {
    buf: [u8; 88], // ECN (24), segment size (24) and IPv6 source address (40)
    len: usize,
}

impl Control {
    fn new(q: &Queued) -> Self {
        let mut c = Self {
            buf: [0; 88],
            len: 0,
        };
        let ecn = q.ecn.map_or(0, |e| e as libc::c_int);
        let is_ipv4 = match q.destination.ip() {
            IpAddr::V4(_) => true,
            IpAddr::V6(ip) => ip.to_ipv4_mapped().is_some(),
        };
        if is_ipv4 {
            c.push(libc::IPPROTO_IP, libc::IP_TOS, ecn);
        } else {
            c.push(libc::IPPROTO_IPV6, libc::IPV6_TCLASS, ecn);
        }
        // Some network drivers refuse GSO with a single segment.
        if let Some(size) = q.segment_size.filter(|&s| s < q.range.len()) {
            let size = u16::try_from(size).expect("a UDP segment is under 64 KiB");
            c.push(libc::SOL_UDP, libc::UDP_SEGMENT, size);
        }
        match q.src_ip {
            Some(IpAddr::V4(ip)) => {
                let info = libc::in_pktinfo {
                    ipi_ifindex: 0,
                    ipi_spec_dst: libc::in_addr {
                        s_addr: u32::from_ne_bytes(ip.octets()),
                    },
                    ipi_addr: libc::in_addr { s_addr: 0 },
                };
                c.push(libc::IPPROTO_IP, libc::IP_PKTINFO, info);
            }
            Some(IpAddr::V6(ip)) => {
                let info = libc::in6_pktinfo {
                    ipi6_ifindex: 0,
                    ipi6_addr: libc::in6_addr {
                        s6_addr: ip.octets(),
                    },
                };
                c.push(libc::IPPROTO_IPV6, libc::IPV6_PKTINFO, info);
            }
            None => {}
        }
        c
    }

    #[allow(unsafe_code)]
    #[allow(clippy::cast_ptr_alignment)] // buf is aligned, and CMSG_SPACE keeps len aligned
    fn push<T: Copy>(&mut self, level: libc::c_int, ty: libc::c_int, value: T) {
        let size = libc::c_uint::try_from(size_of::<T>()).expect("small");
        // SAFETY: CMSG_SPACE and CMSG_LEN only compute sizes.
        let (space, len) = unsafe { (libc::CMSG_SPACE(size), libc::CMSG_LEN(size)) };
        let end = self.len + space as usize;
        assert!(end <= self.buf.len(), "control buffer too small");
        // SAFETY: the header and value fit in buf[self.len..end], just checked; buf is aligned
        // for cmsghdr and the value is written unaligned.
        unsafe {
            let header = self.buf.as_mut_ptr().add(self.len).cast::<libc::cmsghdr>();
            (*header).cmsg_level = level;
            (*header).cmsg_type = ty;
            (*header).cmsg_len = len as _;
            libc::CMSG_DATA(header).cast::<T>().write_unaligned(value);
        }
        self.len = end;
    }
}

/// Sends `transmits` (at most [`BATCH`]) with one system call. Returns how many were sent; an
/// error is about the first one.
#[allow(unsafe_code)]
fn sendmmsg(io: &tokio::net::UdpSocket, data: &[u8], transmits: &[Queued]) -> io::Result<usize> {
    // The headers point into these three, which no longer move once built.
    let addrs: Vec<socket2::SockAddr> = transmits.iter().map(|q| q.destination.into()).collect();
    let mut controls: Vec<Control> = transmits.iter().map(Control::new).collect();
    let mut iovecs: Vec<libc::iovec> = transmits
        .iter()
        .map(|q| libc::iovec {
            iov_base: data[q.range.clone()].as_ptr().cast_mut().cast(),
            iov_len: q.range.len(),
        })
        .collect();
    let mut headers: Vec<libc::mmsghdr> = addrs
        .iter()
        .zip(&mut controls)
        .zip(&mut iovecs)
        .map(|((addr, control), iovec)| {
            // SAFETY: all zeroes is a valid mmsghdr (null pointers and zero lengths).
            let mut h: libc::mmsghdr = unsafe { std::mem::zeroed() };
            h.msg_hdr.msg_name = addr.as_ptr().cast_mut().cast();
            h.msg_hdr.msg_namelen = addr.len();
            h.msg_hdr.msg_iov = iovec;
            h.msg_hdr.msg_iovlen = 1;
            h.msg_hdr.msg_control = control.buf.as_mut_ptr().cast();
            h.msg_hdr.msg_controllen = control.len as _;
            h
        })
        .collect();
    let count = libc::c_uint::try_from(headers.len()).expect("at most BATCH");
    // SAFETY: `count` valid headers, whose buffers outlive the call; the kernel only writes
    // msg_len and does not write through the name, iovec and control pointers.
    let sent = unsafe { libc::sendmmsg(io.as_raw_fd(), headers.as_mut_ptr(), count, 0) };
    usize::try_from(sent).map_err(|_| io::Error::last_os_error())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::poll_fn;
    use std::time::Duration;

    fn bind(addr: &str) -> std::net::UdpSocket {
        crate::udp_socket(addr.parse().unwrap(), 4 << 20).unwrap()
    }

    fn batch_socket(addr: &str) -> Arc<BatchSocket> {
        Arc::new(BatchSocket::new(bind(addr)).unwrap())
    }

    fn receiver(addr: &str) -> (std::net::UdpSocket, SocketAddr) {
        let s = bind(addr);
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let addr = s.local_addr().unwrap();
        (s, addr)
    }

    fn transmit(destination: SocketAddr, contents: &[u8]) -> Transmit<'_> {
        Transmit {
            destination,
            ecn: None,
            contents,
            segment_size: None,
            src_ip: None,
        }
    }

    fn recv(s: &std::net::UdpSocket) -> Vec<u8> {
        let mut buf = vec![0; 65536];
        let n = s.recv(&mut buf).expect("a datagram");
        buf.truncate(n);
        buf
    }

    /// Lets the flush task run on the test's single thread.
    async fn flushed(s: &BatchSocket) {
        while !s.0.lock().batch.transmits.is_empty() {
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    #[tokio::test]
    async fn each_client_gets_its_datagrams_whole_and_in_order() {
        let s = batch_socket("127.0.0.1:0");
        let clients: Vec<_> = (0..3).map(|_| receiver("127.0.0.1:0")).collect();
        // Several sendmmsg calls' worth, with every size different.
        let body = |i: usize, c: usize| vec![u8::try_from(i % 251).unwrap(); 1 + i * 3 + c];
        for i in 0..100 {
            for (c, (_, addr)) in clients.iter().enumerate() {
                s.try_send(&transmit(*addr, &body(i, c))).unwrap();
            }
        }
        flushed(&s).await;
        for (c, (client, _)) in clients.iter().enumerate() {
            for i in 0..100 {
                assert_eq!(recv(client), body(i, c), "client {c}, datagram {i}");
            }
        }
    }

    #[tokio::test]
    async fn a_failing_transmit_does_not_stop_the_others() {
        let s = batch_socket("127.0.0.1:0");
        let (client, addr) = receiver("127.0.0.1:0");
        s.try_send(&transmit(addr, b"before")).unwrap();
        s.try_send(&transmit(addr, &vec![0; 70_000])).unwrap(); // over UDP's limit
        s.try_send(&transmit(addr, b"after")).unwrap();
        flushed(&s).await;
        assert_eq!(recv(&client), b"before");
        assert_eq!(recv(&client), b"after");
    }

    #[tokio::test]
    async fn full_queue_blocks_then_wakes_every_poller() {
        let s = batch_socket("127.0.0.1:0");
        let (_client, addr) = receiver("127.0.0.1:0");
        let mut pollers = [s.clone().create_io_poller(), s.clone().create_io_poller()];
        for p in &mut pollers {
            poll_fn(|cx| p.as_mut().poll_writable(cx)).await.unwrap();
        }
        // The flush task shares this thread, so it cannot run in this loop.
        for _ in 0..MAX_QUEUED {
            s.try_send(&transmit(addr, b"x")).unwrap();
        }
        let e = s.try_send(&transmit(addr, b"x")).unwrap_err();
        assert_eq!(e.kind(), io::ErrorKind::WouldBlock);
        let waiting: Vec<_> = pollers
            .into_iter()
            .map(|mut p| {
                tokio::spawn(async move { poll_fn(|cx| p.as_mut().poll_writable(cx)).await })
            })
            .collect();
        for w in waiting {
            tokio::time::timeout(Duration::from_secs(5), w)
                .await
                .expect("the poller was not woken")
                .unwrap()
                .unwrap();
        }
        s.try_send(&transmit(addr, b"x")).unwrap();
    }

    #[tokio::test]
    async fn queue_is_bounded_in_bytes() {
        let s = batch_socket("127.0.0.1:0");
        let (_client, addr) = receiver("127.0.0.1:0");
        let big = vec![0; 60_000];
        let accepted = (0..MAX_QUEUED)
            .take_while(|_| s.try_send(&transmit(addr, &big)).is_ok())
            .count();
        assert_eq!(accepted, MAX_QUEUED_BYTES.div_ceil(big.len()));
    }

    #[tokio::test]
    async fn dropping_the_socket_sends_what_is_queued() {
        let s = batch_socket("127.0.0.1:0");
        let (client, addr) = receiver("127.0.0.1:0");
        s.try_send(&transmit(addr, b"bye")).unwrap();
        let shared = Arc::downgrade(&s.0);
        drop(s);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(recv(&client), b"bye");
        assert!(shared.upgrade().is_none(), "the flush task ended");
    }

    #[tokio::test]
    async fn gso_transmit_arrives_as_separate_datagrams() {
        let s = batch_socket("127.0.0.1:0");
        if s.max_transmit_segments() == 1 {
            eprintln!("skipped: no GSO on this host");
            return;
        }
        let (client, addr) = receiver("127.0.0.1:0");
        let contents: Vec<u8> = (0..3500u32).map(|i| i.to_le_bytes()[0]).collect();
        s.try_send(&transmit(addr, b"before")).unwrap();
        let mut t = transmit(addr, &contents);
        t.segment_size = Some(1000);
        s.try_send(&t).unwrap();
        s.try_send(&transmit(addr, b"after")).unwrap();
        flushed(&s).await;
        assert_eq!(recv(&client), b"before");
        for segment in contents.chunks(1000) {
            assert_eq!(recv(&client), segment);
        }
        assert_eq!(recv(&client), b"after");
    }

    /// Sends with an ECN mark and an explicit source address; checks both on arrival.
    async fn check_ecn_and_source(bind_any: &str, source: &str, client: &str) {
        let s = batch_socket(bind_any);
        let client = batch_socket(client);
        let source: IpAddr = source.parse().unwrap();
        let contents = [7; 1500];
        let mut t = transmit(client.local_addr().unwrap(), &contents);
        t.ecn = Some(EcnCodepoint::Ect0);
        t.src_ip = Some(source);
        if s.max_transmit_segments() > 1 {
            t.segment_size = Some(1000); // all three control messages together
        }
        s.try_send(&t).unwrap();
        let mut buf = vec![0; 65536];
        let mut meta = [RecvMeta::default()];
        let recv = poll_fn(|cx| client.poll_recv(cx, &mut [IoSliceMut::new(&mut buf)], &mut meta));
        let n = tokio::time::timeout(Duration::from_secs(5), recv)
            .await
            .expect("a datagram")
            .unwrap();
        assert_eq!(n, 1);
        assert_eq!(meta[0].ecn, Some(EcnCodepoint::Ect0));
        assert_eq!(meta[0].addr.ip(), source);
    }

    #[tokio::test]
    async fn ecn_and_source_address_are_kept() {
        // Loopback would pick 127.0.0.1 by itself.
        check_ecn_and_source("0.0.0.0:0", "127.0.0.2", "127.0.0.1:0").await;
        if std::net::UdpSocket::bind("[::1]:0").is_ok() {
            check_ecn_and_source("[::]:0", "::1", "[::1]:0").await;
        } else {
            eprintln!("skipped IPv6: not available on this host");
        }
    }
}
