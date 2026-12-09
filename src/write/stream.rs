//! Bidirectional stream for writing blocks and its halves: the sender of the messages and
//! the stream of the responses of the service.

use std::future::poll_fn;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tonic::Streaming;

use crate::error::{Error, Result};
use crate::message::BlockMessage;
use crate::proto::{WriteBlocksRequest, WriteBlocksResponse};
use crate::write::config::WriteStreamConfig;
use crate::write::request::WriteBlockRequest;
use crate::write::response::WriteResponse;

/// Bidirectional stream for writing blocks, returned by
/// [`BlockWriter::write_blocks_stream`](crate::BlockWriter::write_blocks_stream).
///
/// The service answers every written message with a [`WriteResponse`]. To write messages and
/// receive the responses in different tasks, [`split`](Self::split) the stream.
///
/// The service ends a write call with a gRPC status, even if the writing is finished by the caller:
/// the last item of the responses is then an [`Error::Status`] with the `Unavailable` code. So
/// after [`finish`](Self::finish) it's enough to receive the responses to the written messages.
#[derive(Debug)]
pub struct BlocksWriteStream {
    /// The half which writes messages.
    sender: BlocksWriteSender,
    /// The half which receives the responses of the service.
    responses: WriteResponseStream,
    /// ID the service has assigned to the request.
    request_id: Option<String>,
}

impl BlocksWriteStream {
    /// Creates the stream from the queue the write requests are passed to the gRPC stream through,
    /// the gRPC response stream, the write stream configuration, the service's request ID and
    /// the encoded request size limit.
    pub(crate) const fn new(
        requests: mpsc::Sender<WriteBlocksRequest>,
        responses: Streaming<WriteBlocksResponse>,
        config: WriteStreamConfig,
        request_id: Option<String>,
        max_write_request_size: usize,
    ) -> Self {
        Self {
            sender: BlocksWriteSender {
                requests: Some(requests),
                config,
                sequence: 0,
                max_write_request_size,
            },
            responses: WriteResponseStream { responses },
            request_id,
        }
    }

    /// Returns the ID the service has assigned to the request: the `x-reqid` header of
    /// the response. It's useful to find the request in the logs of the service.
    #[must_use]
    pub fn request_id(&self) -> Option<&str> {
        self.request_id.as_deref()
    }

    /// Writes a message to the stream, see [`BlocksWriteSender::write_message`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Closed`] if the stream is closed or [`Error::WriteRequestTooLarge`] if the
    /// encoded request exceeds the size limit.
    pub async fn write_message(&mut self, message: BlockMessage) -> Result<String> {
        self.sender.write_message(message).await
    }

    /// Writes a message with a full request, see [`BlocksWriteSender::write_block`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::Closed`] if the stream is closed or [`Error::WriteRequestTooLarge`] if the
    /// encoded request exceeds the size limit.
    pub async fn write_block(&mut self, request: WriteBlockRequest) -> Result<()> {
        self.sender.write_block(request).await
    }

    /// Waits for the next response of the service. Returns `None` when the stream is over: after
    /// the status the service has ended the call with, see [`BlocksWriteStream`].
    pub async fn next_response(&mut self) -> Option<Result<WriteResponse>> {
        self.responses.next().await
    }

    /// Signals to the service that no more messages will be written, see
    /// [`BlocksWriteSender::finish`]. The responses can still be received.
    pub fn finish(&mut self) {
        self.sender.finish();
    }

    /// Splits the stream into the half which writes messages and the half which receives
    /// the responses, so they can be used in different tasks.
    #[must_use]
    pub fn split(self) -> (BlocksWriteSender, WriteResponseStream) {
        (self.sender, self.responses)
    }
}

/// The half of a [`BlocksWriteStream`] which writes messages.
///
/// Dropping the sender finishes the writing as well.
#[derive(Debug)]
pub struct BlocksWriteSender {
    /// Queue the write requests are passed to the gRPC stream through. It's `None` after
    /// the writing is finished: dropping the queue closes the sending side of the gRPC stream.
    requests: Option<mpsc::Sender<WriteBlocksRequest>>,
    /// Configuration the requests of [`write_message`](Self::write_message) are created from.
    config: WriteStreamConfig,
    /// Sequence number of the next message written with [`write_message`](Self::write_message).
    sequence: u64,
    /// Maximum size in bytes of an encoded write request.
    max_write_request_size: usize,
}

impl BlocksWriteSender {
    /// Writes a message to the stream described by the configuration of the write stream.
    ///
    /// Returns the feedback ID of the request: the response of the service to the message has
    /// the same [`WriteResponse::feedback_id`]. The ID is the sequence number of the message in
    /// the write stream, starting from zero, with the configured prefix: `<prefix>-<sequence>`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Closed`] if the stream is closed or [`Error::WriteRequestTooLarge`] if the
    /// encoded request exceeds the size limit.
    pub async fn write_message(&mut self, message: BlockMessage) -> Result<String> {
        let sequence = self.sequence;
        let feedback_id = self.config.feedback_id_prefix().map_or_else(
            || sequence.to_string(),
            |prefix| format!("{prefix}-{sequence}"),
        );
        let request = WriteBlockRequest::new(self.config.stream_name(), message)
            .with_stream_origin(self.config.stream_origin().unwrap_or_default())
            .with_feedback_id(feedback_id.as_str());

        self.write_block(request).await?;
        self.sequence = sequence.saturating_add(1);

        Ok(feedback_id)
    }

    /// Writes a message using a full [`WriteBlockRequest`].
    ///
    /// It can be used for edge cases where the stream configuration has to be overridden for
    /// a specific request. For normal continuous writing, use
    /// [`write_message`](Self::write_message) instead.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Closed`] if the stream is closed or [`Error::WriteRequestTooLarge`] if the
    /// encoded request exceeds the size limit. A request that exceeds the limit leaves the stream open.
    pub async fn write_block(&mut self, request: WriteBlockRequest) -> Result<()> {
        let requests = self
            .requests
            .as_ref()
            .filter(|sender| !sender.is_closed())
            .ok_or(Error::Closed)?;
        let request = WriteBlocksRequest::from(request);
        let size = request.encoded_len();
        let limit = self.max_write_request_size;
        if size > limit {
            return Err(Error::WriteRequestTooLarge { size, limit });
        }

        requests.send(request).await.map_err(|_| Error::Closed)
    }

    /// Signals to the service that no more messages will be written. The service will then close
    /// its side of the stream.
    ///
    /// Finishing the writing more than once has no effect.
    pub fn finish(&mut self) {
        self.requests = None;
    }
}

/// The half of a [`BlocksWriteStream`] which receives the responses of the service.
///
/// The stream implements [`Stream`]. For simple cases there is [`next`](Self::next), which doesn't
/// need `StreamExt` from `futures` or `tokio-stream`.
#[derive(Debug)]
pub struct WriteResponseStream {
    /// The gRPC stream of the responses of the service.
    responses: Streaming<WriteBlocksResponse>,
}

impl WriteResponseStream {
    /// Waits for the next response of the service. Returns `None` when the stream is over: after
    /// the status the service has ended the call with, see [`BlocksWriteStream`].
    pub async fn next(&mut self) -> Option<Result<WriteResponse>> {
        poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }
}

impl Stream for WriteResponseStream {
    type Item = Result<WriteResponse>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let response = ready!(Pin::new(&mut self.get_mut().responses).poll_next(cx));

        Poll::Ready(response.map(|response| WriteResponse::try_from(response?)))
    }
}
