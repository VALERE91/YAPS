//! What the send loop and the broker's read loop need from a QUIC connection, so the same code
//! serves raw QUIC (quinn) and WebTransport sessions over HTTP/3 (browsers).
//!
//! Both are generic parameters, never trait objects: the raw QUIC path compiles to the same
//! calls as before this trait existed.

use std::future::Future;

use bytes::Bytes;

/// A write ended: the connection is gone (`Lost`), or the peer stopped this stream only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum WriteError {
    /// The connection is gone.
    #[error("connection lost")]
    Lost,
    /// The peer stopped this stream (or it was closed); the connection lives on.
    #[error("stream stopped by the peer")]
    Stopped,
}

/// The connection is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("connection closed")]
pub struct Closed;

/// One QUIC connection, or one WebTransport session owning its QUIC connection.
pub trait Session: Clone + Send + Sync + 'static {
    /// Sending half of a stream.
    type Send: SendStream;
    /// Receiving half of a stream.
    type Recv: RecvStream;

    /// Opens a unidirectional stream, waiting for stream credit.
    fn open_uni(&self) -> impl Future<Output = Result<Self::Send, Closed>> + Send;
    /// The next unidirectional stream the peer opened.
    fn accept_uni(&self) -> impl Future<Output = Result<Self::Recv, Closed>> + Send;
    /// The next bidirectional stream the peer opened.
    fn accept_bi(&self) -> impl Future<Output = Result<(Self::Send, Self::Recv), Closed>> + Send;
    /// The next datagram.
    fn read_datagram(&self) -> impl Future<Output = Result<Bytes, Closed>> + Send;
    /// Sends a datagram.
    /// Fails only if the connection is gone or datagrams are off: nothing to recover.
    fn send_datagram(&self, d: Bytes);
    /// Largest datagram payload, `None` if the peer takes no datagrams.
    fn max_datagram_size(&self) -> Option<usize>;
    /// Resolves once the connection is closed.
    fn closed(&self) -> impl Future<Output = ()> + Send;
    /// True once the connection is closed.
    fn is_closed(&self) -> bool;
    /// Closes the connection with an application error code.
    fn close(&self, code: u32, reason: &[u8]);
}

/// Sending half of a stream.
pub trait SendStream: Send + Sync + 'static {
    /// Writes all of `buf`.
    fn write_all(&mut self, buf: &[u8]) -> impl Future<Output = Result<(), WriteError>> + Send;
    /// Writes all of `bufs`, zero-copy.
    fn write_all_chunks(
        &mut self,
        bufs: &mut [Bytes],
    ) -> impl Future<Output = Result<(), WriteError>> + Send;
    /// Ends the stream after what was written.
    fn finish(&mut self);
}

/// Receiving half of a stream.
pub trait RecvStream: Send + Sync + 'static {
    /// The next received chunk, `None` at the end of the stream; an error if it was reset or
    /// the connection is gone.
    fn read_chunk(&mut self) -> impl Future<Output = Result<Option<Bytes>, Closed>> + Send;
}

// ------------------------------------------------------------------------------ raw QUIC

fn quinn_write(e: &quinn::WriteError) -> WriteError {
    match e {
        quinn::WriteError::ConnectionLost(_) => WriteError::Lost,
        _ => WriteError::Stopped,
    }
}

impl Session for quinn::Connection {
    type Send = quinn::SendStream;
    type Recv = quinn::RecvStream;

    async fn open_uni(&self) -> Result<Self::Send, Closed> {
        quinn::Connection::open_uni(self).await.map_err(|_| Closed)
    }
    async fn accept_uni(&self) -> Result<Self::Recv, Closed> {
        quinn::Connection::accept_uni(self)
            .await
            .map_err(|_| Closed)
    }
    async fn accept_bi(&self) -> Result<(Self::Send, Self::Recv), Closed> {
        quinn::Connection::accept_bi(self).await.map_err(|_| Closed)
    }
    async fn read_datagram(&self) -> Result<Bytes, Closed> {
        quinn::Connection::read_datagram(self)
            .await
            .map_err(|_| Closed)
    }
    fn send_datagram(&self, d: Bytes) {
        let _ = quinn::Connection::send_datagram(self, d);
    }
    fn max_datagram_size(&self) -> Option<usize> {
        quinn::Connection::max_datagram_size(self)
    }
    async fn closed(&self) {
        quinn::Connection::closed(self).await;
    }
    fn is_closed(&self) -> bool {
        self.close_reason().is_some()
    }
    fn close(&self, code: u32, reason: &[u8]) {
        quinn::Connection::close(self, code.into(), reason);
    }
}

impl SendStream for quinn::SendStream {
    async fn write_all(&mut self, buf: &[u8]) -> Result<(), WriteError> {
        quinn::SendStream::write_all(self, buf)
            .await
            .map_err(|e| quinn_write(&e))
    }
    async fn write_all_chunks(&mut self, bufs: &mut [Bytes]) -> Result<(), WriteError> {
        quinn::SendStream::write_all_chunks(self, bufs)
            .await
            .map_err(|e| quinn_write(&e))
    }
    fn finish(&mut self) {
        let _ = quinn::SendStream::finish(self);
    }
}

impl RecvStream for quinn::RecvStream {
    async fn read_chunk(&mut self) -> Result<Option<Bytes>, Closed> {
        quinn::RecvStream::read_chunk(self, usize::MAX, true)
            .await
            .map(|c| c.map(|c| c.bytes))
            .map_err(|_| Closed)
    }
}

// ----------------------------------------------------------------------------- WebTransport

#[cfg(feature = "webtransport")]
mod wt {
    use super::{Bytes, Closed, RecvStream, SendStream, Session, WriteError};
    use web_transport_quinn as w;

    fn wt_write(e: &w::WriteError) -> WriteError {
        match e {
            w::WriteError::SessionError(_) => WriteError::Lost,
            _ => WriteError::Stopped,
        }
    }

    impl Session for w::Session {
        type Send = w::SendStream;
        type Recv = w::RecvStream;

        async fn open_uni(&self) -> Result<Self::Send, Closed> {
            w::Session::open_uni(self).await.map_err(|_| Closed)
        }
        async fn accept_uni(&self) -> Result<Self::Recv, Closed> {
            w::Session::accept_uni(self).await.map_err(|_| Closed)
        }
        async fn accept_bi(&self) -> Result<(Self::Send, Self::Recv), Closed> {
            w::Session::accept_bi(self).await.map_err(|_| Closed)
        }
        async fn read_datagram(&self) -> Result<Bytes, Closed> {
            w::Session::read_datagram(self).await.map_err(|_| Closed)
        }
        fn send_datagram(&self, d: Bytes) {
            let _ = w::Session::send_datagram(self, d);
        }
        fn max_datagram_size(&self) -> Option<usize> {
            Some(w::Session::max_datagram_size(self)).filter(|&n| n > 0)
        }
        async fn closed(&self) {
            w::Session::closed(self).await;
        }
        fn is_closed(&self) -> bool {
            self.close_reason().is_some()
        }
        fn close(&self, code: u32, reason: &[u8]) {
            w::Session::close(self, code, reason);
        }
    }

    impl SendStream for w::SendStream {
        async fn write_all(&mut self, buf: &[u8]) -> Result<(), WriteError> {
            w::SendStream::write_all(self, buf)
                .await
                .map_err(|e| wt_write(&e))
        }
        async fn write_all_chunks(&mut self, bufs: &mut [Bytes]) -> Result<(), WriteError> {
            w::SendStream::write_all_chunks(self, bufs)
                .await
                .map_err(|e| wt_write(&e))
        }
        fn finish(&mut self) {
            let _ = w::SendStream::finish(self);
        }
    }

    impl RecvStream for w::RecvStream {
        async fn read_chunk(&mut self) -> Result<Option<Bytes>, Closed> {
            w::RecvStream::read_chunk(self, usize::MAX, true)
                .await
                .map(|c| c.map(|c| c.bytes))
                .map_err(|_| Closed)
        }
    }
}
