//! A Blob value as an ordered, pull-driven stream of byte chunks.
//!
//! [`BlobBody`] is the engine boundary a raw Blob put crosses: a transport
//! (the HTTP server, the CLI, an embedded caller) hands the engine its chunks
//! as they arrive, with the length it declared, if any. [`BlobBody::bounded`]
//! applies the write's byte limit and the declared length to that stream
//! without buffering: it holds at most the one chunk its consumer is polling,
//! counts with checked arithmetic, refuses the first byte past the limit or
//! past the declared length, and refuses a stream that ends short of its
//! declared length. A consumer that stops polling stops the producer, so a
//! slow sink is backpressure, never a queue.
//!
//! Today's cell writer stores a value from one contiguous buffer, so
//! [`BoundedBlobBody::materialize`] is the single place a Blob body is
//! collected; it is bounded by the same limit. A streaming writer consumes
//! [`BoundedBlobBody`] as a stream instead and needs no other change at this
//! boundary.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};

use crate::blob::BLOB_WRITE_PAYLOAD_RESOURCE;
use crate::error::{OmniError, Result};

/// The bytes of one Blob put, as an ordered stream of chunks with the
/// length its sender declared.
pub struct BlobBody {
    declared: Option<u64>,
    chunks: Chunks,
}

// Only a complete in-memory value can be adopted without polling
// for EOF. A stream can require its buffer back to produce more.
enum Chunks {
    Complete(Bytes),
    Stream(BoxStream<'static, io::Result<Bytes>>),
}

impl BlobBody {
    /// A body read from `chunks` in order. `declared`, when present, is the
    /// exact length the stream must deliver; a stream that delivers more or
    /// fewer bytes is refused before anything is published.
    pub fn from_stream<S>(declared: Option<u64>, chunks: S) -> Self
    where
        S: Stream<Item = io::Result<Bytes>> + Send + 'static,
    {
        Self {
            declared,
            chunks: Chunks::Stream(chunks.boxed()),
        }
    }

    /// A body already held in memory: one chunk of known length.
    pub fn from_bytes(bytes: Bytes) -> Self {
        Self {
            declared: Some(bytes.len() as u64),
            chunks: Chunks::Complete(bytes),
        }
    }

    /// The length the sender declared, if any.
    pub fn declared_length(&self) -> Option<u64> {
        self.declared
    }

    /// Apply a byte limit, inclusive. A declared length over the limit is
    /// refused here, before any chunk is polled.
    pub fn bounded(self, limit: u64) -> Result<BoundedBlobBody> {
        if let Some(declared) = self.declared.filter(|declared| *declared > limit) {
            return Err(OmniError::resource_limit(
                BLOB_WRITE_PAYLOAD_RESOURCE,
                limit,
                declared,
            ));
        }
        Ok(BoundedBlobBody {
            declared: self.declared,
            limit,
            received: 0,
            chunks: Some(self.chunks),
        })
    }
}

impl std::fmt::Debug for BlobBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlobBody")
            .field("declared", &self.declared)
            .finish_non_exhaustive()
    }
}

/// A [`BlobBody`] under a byte limit. As a stream it yields each nonempty
/// chunk once the chunk is known to fit, and ends after its first error.
/// Its source is dropped at the first error or at the end, so an aborted
/// body releases its transport at once.
pub struct BoundedBlobBody {
    declared: Option<u64>,
    limit: u64,
    received: u64,
    chunks: Option<Chunks>,
}

impl BoundedBlobBody {
    /// Bytes accepted so far.
    pub fn received(&self) -> u64 {
        self.received
    }

    /// Collect one complete value for the contiguous writer. Release each
    /// frame before polling again, including the poll that discovers EOF.
    /// A caller that already owns the whole value incurs no copy.
    pub(super) async fn materialize(mut self) -> Result<Bytes> {
        if let Some(Chunks::Complete(bytes)) = self.chunks {
            return Ok(bytes);
        }
        let Some(first) = self.next().await.transpose()? else {
            return Ok(Bytes::new());
        };
        let initial = usize::try_from(self.declared.unwrap_or(self.received)).map_err(|_| {
            OmniError::resource_limit(BLOB_WRITE_PAYLOAD_RESOURCE, self.limit, self.received)
        })?;
        let limit = usize::try_from(self.limit).unwrap_or(usize::MAX);
        let mut data = Vec::with_capacity(initial);
        data.extend_from_slice(&first);
        drop(first);
        while let Some(chunk) = self.next().await.transpose()? {
            reserve_within(&mut data, chunk.len(), limit);
            data.extend_from_slice(&chunk);
        }
        data.shrink_to_fit();
        Ok(Bytes::from(data))
    }

    fn finish(&mut self) {
        self.chunks = None;
    }
}

/// Reserve room for `additional` bytes, growing by at most doubling and
/// never past `limit` unless the bytes themselves need it (they cannot: the
/// stream refuses a chunk past the limit before yielding it).
fn reserve_within(data: &mut Vec<u8>, additional: usize, limit: usize) {
    let needed = data.len().saturating_add(additional);
    if needed <= data.capacity() {
        return;
    }
    let target = needed.max(data.capacity().saturating_mul(2).min(limit));
    data.reserve_exact(target - data.len());
}

impl Stream for BoundedBlobBody {
    type Item = Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = match self.chunks.as_mut() {
            None => return Poll::Ready(None),
            Some(Chunks::Complete(bytes)) => (!bytes.is_empty()).then(|| Ok(std::mem::take(bytes))),
            Some(Chunks::Stream(chunks)) => std::task::ready!(chunks.poll_next_unpin(cx)),
        };
        match next {
            Some(Ok(chunk)) if chunk.is_empty() => {
                // A byte limit cannot bound a run of empty frames. Yield
                // after one and arrange the next poll ourselves because
                // the source returned Ready.
                cx.waker().wake_by_ref();
                Poll::Pending
            }
            Some(Ok(chunk)) => {
                let next = self.received.checked_add(chunk.len() as u64);
                let refusal = match next {
                    None => Some(OmniError::resource_limit(
                        BLOB_WRITE_PAYLOAD_RESOURCE,
                        self.limit,
                        u64::MAX,
                    )),
                    Some(next) if next > self.limit => Some(OmniError::resource_limit(
                        BLOB_WRITE_PAYLOAD_RESOURCE,
                        self.limit,
                        next,
                    )),
                    Some(next) if self.declared.is_some_and(|declared| next > declared) => Some(
                        OmniError::Io(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "Blob body exceeds its declared length",
                        ))
                        .before_effect(),
                    ),
                    Some(_) => None,
                };
                if let Some(refusal) = refusal {
                    self.finish();
                    return Poll::Ready(Some(Err(refusal)));
                }
                self.received = next.expect("checked above");
                Poll::Ready(Some(Ok(chunk)))
            }
            Some(Err(error)) => {
                self.finish();
                Poll::Ready(Some(Err(OmniError::Io(error).before_effect())))
            }
            None => {
                self.finish();
                if self
                    .declared
                    .is_some_and(|declared| declared != self.received)
                {
                    return Poll::Ready(Some(Err(OmniError::Io(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "Blob body ended before its declared length",
                    ))
                    .before_effect())));
                }
                Poll::Ready(None)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn chunks(parts: &[&'static [u8]]) -> Vec<io::Result<Bytes>> {
        parts
            .iter()
            .map(|part| Ok(Bytes::from_static(part)))
            .collect()
    }

    fn limit_of(error: OmniError) -> (u64, u64) {
        match error {
            OmniError::ResourceLimitExceeded { limit, actual, .. } => (limit, actual),
            other => panic!("expected a resource limit, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn materializes_exact_unknown_empty_and_single_chunk_bodies() {
        // An always-ready source may make no progress in bytes. A single
        // poll must return control so a waiting caller can still cancel.
        let frames = futures::stream::iter(chunks(&[b"", b"", b"a"]));
        let mut body = BlobBody::from_stream(Some(1), frames).bounded(1).unwrap();
        assert!(futures::poll!(body.next()).is_pending());
        assert_eq!(body.received(), 0);
        assert_eq!(body.materialize().await.unwrap(), &b"a"[..]);

        let parts: &[&[u8]] = &[b"ab", b"", b"cde", b"f"];
        for declared in [Some(6), None] {
            let body = BlobBody::from_stream(declared, futures::stream::iter(chunks(parts)));
            let bytes = body.bounded(6).unwrap().materialize().await.unwrap();
            assert_eq!(&bytes[..], b"abcdef");
        }
        for declared in [Some(0), None] {
            let body = BlobBody::from_stream(declared, futures::stream::iter(chunks(&[])));
            assert!(
                body.bounded(0)
                    .unwrap()
                    .materialize()
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        for data in [Bytes::new(), Bytes::from_static(b"xy")] {
            let mut body = BlobBody::from_bytes(data.clone()).bounded(2).unwrap();
            let delivered = body.next().await.transpose().unwrap();
            assert_eq!(delivered.as_ref(), (!data.is_empty()).then_some(&data));
            assert_eq!(body.received(), data.len() as u64);
            assert!(body.next().await.is_none());
            assert!(body.next().await.is_none());
        }
        let owned = Bytes::from(vec![9_u8; 64]);
        let pointer = owned.as_ptr();
        let adopted = BlobBody::from_bytes(owned)
            .bounded(64)
            .unwrap()
            .materialize()
            .await
            .unwrap();
        assert_eq!(
            adopted.as_ptr(),
            pointer,
            "an already complete value should keep its allocation"
        );
    }

    #[test]
    fn materialization_returns_each_frame_before_requesting_more() {
        use futures::FutureExt;
        use tokio::sync::{OwnedSemaphorePermit, Semaphore};

        struct Frame {
            data: [u8; 1],
            _credit: OwnedSemaphorePermit,
        }
        impl AsRef<[u8]> for Frame {
            fn as_ref(&self) -> &[u8] {
                &self.data
            }
        }

        // A producer can hold just one frame. It needs its buffer
        // back even to discover EOF. Nothing else can make progress.
        for bytes in [b"x".as_slice(), b"xy"] {
            for declared in [None, Some(bytes.len() as u64)] {
                let source = futures::stream::unfold(
                    (bytes, Arc::new(Semaphore::new(1))),
                    |(rest, slot)| async move {
                        let credit = slot.clone().acquire_owned().await.unwrap();
                        let (first, tail) = rest.split_first()?;
                        let frame = Frame {
                            data: [*first],
                            _credit: credit,
                        };
                        Some((Ok(Bytes::from_owner(frame)), (tail, slot)))
                    },
                );
                let body = BlobBody::from_stream(declared, source).bounded(2).unwrap();
                let collected = body
                    .materialize()
                    .now_or_never()
                    .expect("source is waiting for its only frame")
                    .unwrap();
                assert_eq!(collected.as_ref(), bytes);
            }
        }
    }

    #[tokio::test]
    async fn declared_over_limit_is_refused_without_polling() {
        let polled = Arc::new(AtomicU64::new(0));
        let observed = Arc::clone(&polled);
        let body = BlobBody::from_stream(
            Some(5),
            futures::stream::poll_fn(move |_| {
                observed.fetch_add(1, Ordering::SeqCst);
                Poll::Ready(None)
            }),
        );
        assert_eq!(limit_of(body.bounded(4).err().unwrap()), (4, 5));
        assert_eq!(polled.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn first_byte_past_limit_or_declared_length_is_refused_and_the_source_dropped() {
        let pulled = Arc::new(AtomicU64::new(0));
        let observed = Arc::clone(&pulled);
        let endless = futures::stream::repeat_with(move || {
            observed.fetch_add(1, Ordering::SeqCst);
            Ok(Bytes::from_static(b"xyz"))
        });
        let mut body = BlobBody::from_stream(None, endless).bounded(7).unwrap();
        assert_eq!(body.next().await.unwrap().unwrap().len(), 3);
        assert_eq!(body.next().await.unwrap().unwrap().len(), 3);
        assert_eq!(limit_of(body.next().await.unwrap().unwrap_err()), (7, 9));
        assert!(
            body.next().await.is_none(),
            "the stream ends after a refusal"
        );
        assert_eq!(pulled.load(Ordering::SeqCst), 3, "nothing is read past it");
        assert_eq!(body.received(), 6);

        let long = BlobBody::from_stream(Some(4), futures::stream::iter(chunks(&[b"abc", b"de"])));
        let error = long.bounded(10).unwrap().materialize().await.unwrap_err();
        let (error, evidence) = error.into_completion_evidence();
        assert_eq!(
            evidence,
            Some(crate::error::CompletionEvidence::BeforeEffect)
        );
        assert!(matches!(&error, OmniError::Io(e) if e.kind() == io::ErrorKind::InvalidData));
        let short = BlobBody::from_stream(Some(6), futures::stream::iter(chunks(&[b"abc", b"de"])));
        let error = short.bounded(10).unwrap().materialize().await.unwrap_err();
        let (error, evidence) = error.into_completion_evidence();
        assert_eq!(
            evidence,
            Some(crate::error::CompletionEvidence::BeforeEffect)
        );
        assert!(matches!(&error, OmniError::Io(e) if e.kind() == io::ErrorKind::UnexpectedEof));
    }

    #[tokio::test]
    async fn a_source_error_aborts_with_pre_effect_evidence() {
        let failing = futures::stream::iter([
            Ok(Bytes::from_static(b"abc")),
            Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                "peer went away",
            )),
            Ok(Bytes::from_static(b"never")),
        ]);
        let error = BlobBody::from_stream(None, failing)
            .bounded(100)
            .unwrap()
            .materialize()
            .await
            .unwrap_err();
        let (error, evidence) = error.into_completion_evidence();
        assert!(matches!(&error, OmniError::Io(e) if e.kind() == io::ErrorKind::ConnectionReset));
        assert_eq!(
            evidence,
            Some(crate::error::CompletionEvidence::BeforeEffect)
        );
    }

    #[test]
    fn growth_never_exceeds_the_limit() {
        let mut data = Vec::with_capacity(6);
        data.extend_from_slice(&[0; 6]);
        reserve_within(&mut data, 1, 10);
        assert!(
            data.capacity() >= 7 && data.capacity() <= 10,
            "{}",
            data.capacity()
        );
        let mut data = Vec::with_capacity(6);
        data.extend_from_slice(&[0; 6]);
        reserve_within(&mut data, 1, 100);
        assert_eq!(data.capacity(), 12);
    }
}
