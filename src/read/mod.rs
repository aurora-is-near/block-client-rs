//! Reading blocks: the client, its requests, the stream of the messages and the descriptions of
//! the streams of the service.

use tonic::transport::Channel;

use crate::config::Config;
use crate::enum_or_unknown::EnumOrUnknown;
use crate::error::{Error, Result};
use crate::message::BlockMessage;
use crate::proto::blocks_provider_client::BlocksProviderClient;
use crate::proto::{
    GetBlockMessageRequest, ListBlockStreamsRequest, ReceiveBlocksRequest,
    get_block_message_response, list_block_streams_response,
};
use crate::transport::{self, Authorization};

pub use info::{BlockStreamInfo, BlockStreamState};
pub use request::{
    BlockMessageRequest, BlocksRequest, CatchupPolicy, DeliverySettings, ShardsFilter, StartPolicy,
    StopPolicy, StreamDeliverySettings, StreamFilter,
};
pub use stream::BlocksStream;

mod info;
mod request;
mod stream;

/// Client for reading blocks from the block service.
///
/// For writing blocks, use the [`BlockWriter`](crate::BlockWriter), and for the positions of
/// cursors, the [`CursorReader`](crate::CursorReader).
///
/// The reader is cheap to clone: the clones share the connection.
#[derive(Debug, Clone)]
pub struct BlockReader {
    /// The generated gRPC client. It's cloned for every request: the clones share the channel.
    client: BlocksProviderClient<Channel>,
    /// The token which is attached to every request.
    authorization: Authorization,
}

impl BlockReader {
    /// Creates a new instance of the `BlockReader`.
    ///
    /// The connection is established lazily, on the first request.
    ///
    /// # Errors
    ///
    /// Returns an error if the config contains values the client can't work with, the token can't be
    /// sent as a gRPC metadata value, or the URL is invalid.
    ///
    /// # Panics
    ///
    /// Panics if called outside the Tokio runtime.
    pub fn new(config: &Config) -> Result<Self> {
        Self::from_channel(config.channel()?, &config.token, config.max_message_size)
    }

    /// Creates a new instance of the `BlockReader` from an already configured gRPC channel, e.g.
    /// the one of [`Config::channel`] shared with a [`BlockWriter`](crate::BlockWriter).
    ///
    /// # Errors
    ///
    /// Returns an error if the token can't be sent as a gRPC metadata value or the max message size
    /// is zero.
    pub fn from_channel(channel: Channel, token: &str, max_message_size: usize) -> Result<Self> {
        transport::check_max_message_size(max_message_size)?;

        Ok(Self {
            client: BlocksProviderClient::new(channel)
                .max_decoding_message_size(max_message_size)
                .max_encoding_message_size(max_message_size),
            authorization: Authorization::new(token)?,
        })
    }

    /// Opens a stream of the blocks.
    ///
    /// # Errors
    ///
    /// Returns an error if the stream cannot be opened.
    pub async fn get_block_stream(&self, request: BlocksRequest) -> Result<BlocksStream> {
        let request = self
            .authorization
            .request(ReceiveBlocksRequest::from(request));
        let response = self.client.clone().receive_blocks(request).await?;
        let request_id = transport::request_id(response.metadata());

        Ok(BlocksStream::new(response.into_inner(), request_id))
    }

    /// Reads a single message of a stream.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the service answers it with an error: the kinds
    /// of such errors are [`ServiceErrorKind::GetBlockMessage`](crate::ServiceErrorKind::GetBlockMessage).
    /// A message without an ID is an [`Error::InvalidResponse`].
    pub async fn get_block_message(&self, request: BlockMessageRequest) -> Result<BlockMessage> {
        use get_block_message_response::Response;

        let request = self
            .authorization
            .request(GetBlockMessageRequest::from(request));
        let response = self
            .client
            .clone()
            .get_block_message(request)
            .await?
            .into_inner();

        match response.response {
            Some(Response::Result(result)) => result
                .message
                .ok_or(Error::InvalidResponse("a result without a message"))
                .and_then(BlockMessage::try_from),
            Some(Response::Error(error)) => Err(Error::service(
                EnumOrUnknown::<get_block_message_response::error::Kind>::from_i32(error.kind),
                error.description,
            )),
            None => Err(Error::InvalidResponse("an empty response")),
        }
    }

    /// Returns the descriptions of the streams the service provides.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the service answers it with an error: the kinds
    /// of such errors are [`ServiceErrorKind::ListBlockStreams`](crate::ServiceErrorKind::ListBlockStreams).
    pub async fn list_block_streams(&self) -> Result<Vec<BlockStreamInfo>> {
        use list_block_streams_response::Response;

        let request = self.authorization.request(ListBlockStreamsRequest {});
        let response = self
            .client
            .clone()
            .list_block_streams(request)
            .await?
            .into_inner();

        match response.response {
            Some(Response::Result(result)) => {
                Ok(result.streams.into_iter().map(Into::into).collect())
            }
            Some(Response::Error(error)) => Err(Error::service(
                EnumOrUnknown::<list_block_streams_response::error::Kind>::from_i32(
                    error.error_class,
                ),
                error.description,
            )),
            None => Err(Error::InvalidResponse("an empty response")),
        }
    }
}
