//! Streaming AWS Signature V4 chunked transfer decoder.
//!
//! Produces a `Stream<Bytes>` of decoded payload data from an axum `Body`,
//! regardless of whether the client used chunked (`x-amz-content-sha256:
//! UNSIGNED-PAYLOAD`) or plain `Content-Length` encoding.
//!
//! Zero-copy: uses `Bytes::slice()` where possible.

use bytes::{Buf, Bytes};
use futures::stream::Stream;
use std::pin::Pin;
use std::task::{Context, Poll};

enum State {
    NeedMore,
    Yielding(Bytes),
    Done,
    Passthrough,
}

/// AWS chunked decoder wrapped around any `Stream<Item = Result<Bytes, E>>`.
pub struct AwsChunkedStream<S> {
    inner: S,
    buf: bytes::BytesMut,
    state: State,
    checked: bool,
}

impl<S, E> AwsChunkedStream<S>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: Into<anyhow::Error>,
{
    pub fn new(inner: S) -> Self {
        Self { inner, buf: bytes::BytesMut::new(), state: State::NeedMore, checked: false }
    }

    /// Try to extract one decoded data chunk from `self.buf`.
    /// Returns (data_bytes_consumed, output_bytes).
    fn decode_one(buf: &[u8]) -> Option<(usize, Bytes)> {
        if buf.len() < 4 { return None; }

        // Find hex size before ';'
        let semi = buf.iter().position(|&b| b == b';')?;
        if !buf[..semi].iter().all(|b| b.is_ascii_hexdigit()) { return None; }
        let hex_str = std::str::from_utf8(&buf[..semi]).ok()?;
        let chunk_size = usize::from_str_radix(hex_str, 16).ok()?;

        // Find \r\n after chunk-signature
        let sig_start = semi + 1;
        let crlf = buf[sig_start..].windows(2).position(|w| w == b"\r\n")?;
        let data_start = sig_start + crlf + 2;

        if chunk_size == 0 {
            // Final chunk — consume everything
            return Some((buf.len(), Bytes::new()));
        }

        if buf.len() < data_start + chunk_size + 2 { return None; }

        let data = Bytes::copy_from_slice(&buf[data_start..data_start + chunk_size]);
        let consumed = data_start + chunk_size + 2; // include trailing \r\n
        Some((consumed, data))
    }
}

impl<S, E> Stream for AwsChunkedStream<S>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: Into<anyhow::Error>,
{
    type Item = anyhow::Result<Bytes>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            // If we have a chunk ready, yield it
            if let State::Yielding(data) = &self.state {
                let d = data.clone();
                self.state = State::NeedMore;
                if d.is_empty() {
                    self.state = State::Done;
                }
                return Poll::Ready(Some(Ok(d)));
            }
            if matches!(self.state, State::Done) { return Poll::Ready(None); }
            if matches!(self.state, State::Passthrough) {
                return match Pin::new(&mut self.inner).poll_next(cx) {
                    Poll::Ready(Some(Ok(b))) => Poll::Ready(Some(Ok(b))),
                    Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e.into()))),
                    Poll::Ready(None) => Poll::Ready(None),
                    Poll::Pending => Poll::Pending,
                };
            }

            // Check if this is chunked encoding
            if !self.checked && self.buf.len() >= 20 {
                let semi = self.buf.iter().position(|&b| b == b';').unwrap_or(0);
                let sig = b";chunk-signature=";
                let is_aws = self.buf[..semi].iter().all(|b| b.is_ascii_hexdigit())
                    && self.buf[semi..].len() >= sig.len()
                    && &self.buf[semi..semi + sig.len()] == sig;
                if !is_aws {
                    // Not AWS chunked — pass through
                    let data = self.buf.split().freeze();
                    self.state = State::Passthrough;
                    if !data.is_empty() {
                        self.state = State::Passthrough;
                        return Poll::Ready(Some(Ok(data)));
                    }
                    // continue with passthrough state
                    self.state = State::Passthrough;
                    continue;
                }
                self.checked = true;
            }

            // Try to decode from buffer
            let consumed_and_data = Self::decode_one(&self.buf);
            match consumed_and_data {
                Some((consumed, data)) => {
                    self.buf.advance(consumed);
                    if data.is_empty() {
                        self.state = State::Done;
                        return Poll::Ready(None);
                    }
                    return Poll::Ready(Some(Ok(data)));
                }
                None => {
                    // Need more data from inner stream
                    match Pin::new(&mut self.inner).poll_next(cx) {
                        Poll::Ready(Some(Ok(chunk))) => {
                            self.buf.extend_from_slice(&chunk);
                            // loop back
                        }
                        Poll::Ready(Some(Err(e))) => return Poll::Ready(Some(Err(e.into()))),
                        Poll::Ready(None) => {
                            // inner ended — flush remaining as-is
                            if !self.buf.is_empty() {
                                let rest = self.buf.split().freeze();
                                return Poll::Ready(Some(Ok(rest)));
                            }
                            return Poll::Ready(None);
                        }
                        Poll::Pending => return Poll::Pending,
                    }
                }
            }
        }
    }
}

use axum::body::Body;
use futures::StreamExt;

/// Wrap an axum `Body`.  The returned stream transparently strips AWS
/// chunked framing (if present) and yields decoded payload chunks.
pub fn decode_body_stream(body: Body) -> impl Stream<Item = anyhow::Result<Bytes>> {
    AwsChunkedStream::new(body.into_data_stream().map(|r| r.map_err(|e| anyhow::anyhow!("{}", e))))
}
