//! Stream of the messages the service delivers for a request for blocks.

use std::collections::BTreeMap;
use std::future::poll_fn;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio_stream::Stream;
use tonic::Streaming;

use crate::enum_or_unknown::EnumOrUnknown;
use crate::error::{Error, Result};
use crate::message::BlockMessage;
use crate::proto::ReceiveBlocksResponse;
use crate::proto::receive_blocks_response::Response;
use crate::proto::receive_blocks_response::error::Kind;

/// Stream of the messages returned by [`BlockReader::get_block_stream`](crate::BlockReader::get_block_stream).
///
/// The stream implements [`Stream`], so it can be used with the combinators of `StreamExt` from
/// `futures` or `tokio-stream`. For simple cases there is [`next`](Self::next), which doesn't need
/// these crates.
///
/// The stream ends when the service finishes it, e.g. the stop target is reached, or closes it
/// without that. [`done_description`](Self::done_description) tells one from the other. A stream
/// is also over after an [`Error::Status`].
///
/// A response which doesn't conform to the protocol, e.g. a message without an ID, is
/// an [`Error::InvalidResponse`]: such an item doesn't end the stream.
///
/// The payloads are returned as they are received. If the request allows the service to compress
/// them, it's up to the caller to decompress the payloads according to
/// [`BlockMessage::compression`].
#[derive(Debug)]
pub struct BlocksStream {
    /// The gRPC stream of the responses of the service.
    responses: Streaming<ReceiveBlocksResponse>,
    /// ID the service has assigned to the request.
    request_id: Option<String>,
    /// Dictionaries received from the service by their IDs.
    zstd_dicts: BTreeMap<u64, Vec<u8>>,
    /// Description of the end of the stream given by the service.
    done: Option<String>,
    /// The last received message is delivered during a catchup.
    catchup_in_progress: bool,
    /// The gRPC stream is over and must not be polled anymore.
    finished: bool,
}

impl BlocksStream {
    /// Creates the stream from the gRPC stream of the responses of the service and the ID
    /// the service has assigned to the request.
    pub(crate) const fn new(
        responses: Streaming<ReceiveBlocksResponse>,
        request_id: Option<String>,
    ) -> Self {
        Self {
            responses,
            request_id,
            zstd_dicts: BTreeMap::new(),
            done: None,
            catchup_in_progress: false,
            finished: false,
        }
    }

    /// Waits for the next message of the stream. Returns `None` when the stream is over.
    pub async fn next(&mut self) -> Option<Result<BlockMessage>> {
        poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }

    /// Returns the ID the service has assigned to the request: the `x-reqid` header of
    /// the response. It's useful to find the request in the logs of the service.
    ///
    /// It's `None` if the service hasn't sent it, e.g. it has rejected the request.
    #[must_use]
    pub fn request_id(&self) -> Option<&str> {
        self.request_id.as_deref()
    }

    /// Returns the description the service has finished the stream with.
    ///
    /// It's `None` while the stream isn't over, and also if the stream has been closed without
    /// being finished by the service, e.g. because of a lost connection.
    #[must_use]
    pub fn done_description(&self) -> Option<&str> {
        self.done.as_deref()
    }

    /// Tells if the last message returned by the stream has been delivered during a catchup:
    /// the stream hasn't reached the start target of the request yet, see
    /// [`CatchupPolicy::CatchupStream`](crate::CatchupPolicy::CatchupStream).
    #[must_use]
    pub const fn catchup_in_progress(&self) -> bool {
        self.catchup_in_progress
    }

    /// Returns the zstd dictionary with the ID from [`BlockMessage::zstd_dict_sha3_hash`] if
    /// the service has sent it in this stream.
    #[must_use]
    pub fn zstd_dict(&self, sha3_hash: u64) -> Option<&[u8]> {
        self.zstd_dicts.get(&sha3_hash).map(Vec::as_slice)
    }
}

impl Stream for BlocksStream {
    type Item = Result<BlockMessage>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        loop {
            if this.finished {
                return Poll::Ready(None);
            }

            let response = match ready!(Pin::new(&mut this.responses).poll_next(cx)) {
                Some(Ok(response)) => response.response,
                Some(Err(status)) => {
                    // A status is the last thing a gRPC stream yields.
                    this.finished = true;
                    return Poll::Ready(Some(Err(status.into())));
                }
                None => {
                    this.finished = true;
                    return Poll::Ready(None);
                }
            };

            let item = match response {
                Some(Response::Message(result)) => {
                    this.catchup_in_progress = result.catchup_in_progress;

                    result
                        .message
                        .ok_or(Error::InvalidResponse("a result without a message"))
                        .and_then(BlockMessage::try_from)
                }
                Some(Response::Error(error)) => Err(Error::service(
                    EnumOrUnknown::<Kind>::from_i32(error.kind),
                    error.description,
                )),
                Some(Response::Done(done)) => {
                    this.done = Some(done.description);
                    this.finished = true;
                    return Poll::Ready(None);
                }
                // Dictionaries aren't items of the stream: they are kept for the caller.
                Some(Response::ZstdDict(dict)) => {
                    this.zstd_dicts.insert(dict.sha3_hash, dict.data);
                    continue;
                }
                None => Err(Error::InvalidResponse("an empty response")),
            };

            return Poll::Ready(Some(item));
        }
    }
}
