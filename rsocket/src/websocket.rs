//! RSocket over WebSockets: one frame per binary message.
use crate::connection::Limits;
use crate::frame::MAX_FRAME;
use crate::socket::{self, RSocket, Responder, Transport};
use crate::{Error, Failure, Setup};
use bytes::Bytes;
use futures_util::{Sink, SinkExt, Stream, StreamExt};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

/// Connect to a `ws://` URL. See [`socket::connect`].
pub async fn connect<R: Responder>(
    url: &str,
    setup: &Setup,
    limits: Limits,
    responder: R,
) -> Result<RSocket, Error> {
    let (stream, _) = tokio_tungstenite::connect_async_with_config(url, Some(config()), true)
        .await
        .map_err(closed)?;
    socket::connect(transport(stream), setup, limits, responder)
}

/// Accept a WebSocket on a connected stream and serve it. See
/// [`socket::serve`].
pub async fn serve<S, R, A, F>(stream: S, limits: Limits, accept: A) -> Result<(), Error>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    R: Responder,
    A: FnOnce(Setup, RSocket) -> F + Send,
    F: Future<Output = Result<R, Failure>> + Send,
{
    let stream = tokio_tungstenite::accept_async_with_config(stream, Some(config()))
        .await
        .map_err(closed)?;
    socket::serve(transport(stream), limits, accept).await
}

/// Carry frames over an established WebSocket.
pub fn transport<S>(stream: WebSocketStream<S>) -> impl Transport
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    Frames(stream)
}

fn config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_FRAME))
        .max_frame_size(Some(MAX_FRAME))
}

fn closed(error: WsError) -> Error {
    Error::Closed(error.to_string())
}

struct Frames<S>(WebSocketStream<S>);

impl<S: AsyncRead + AsyncWrite + Unpin> Stream for Frames<S> {
    type Item = Result<Bytes, Error>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            return Poll::Ready(match ready!(self.0.poll_next_unpin(cx)) {
                Some(Ok(Message::Binary(frame))) => Some(Ok(frame)),
                Some(Ok(Message::Text(_))) => {
                    Some(Err(Error::Closed("frames must be binary messages".into())))
                }
                // The WebSocket answers its own pings.
                Some(Ok(_)) => continue,
                Some(Err(error)) => Some(Err(closed(error))),
                None => None,
            });
        }
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> Sink<Bytes> for Frames<S> {
    type Error = Error;
    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        self.0.poll_ready_unpin(cx).map_err(closed)
    }
    fn start_send(mut self: Pin<&mut Self>, frame: Bytes) -> Result<(), Error> {
        self.0
            .start_send_unpin(Message::Binary(frame))
            .map_err(closed)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        self.0.poll_flush_unpin(cx).map_err(closed)
    }
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Error>> {
        self.0.poll_close_unpin(cx).map_err(closed)
    }
}
