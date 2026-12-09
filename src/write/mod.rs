//! Writing blocks: the client, the configuration of a write stream, the stream itself and
//! the responses of the service.

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;

use crate::config::Config;
use crate::error::Result;
use crate::proto::blocks_writer_client::BlocksWriterClient;
use crate::transport::{self, Authorization};

pub use config::WriteStreamConfig;
pub use request::WriteBlockRequest;
pub use response::{WriteResponse, WriteStatus};
pub use stream::{BlocksWriteSender, BlocksWriteStream, WriteResponseStream};

mod config;
mod request;
mod response;
mod stream;

/// Client for writing blocks to the block service.
///
/// For reading blocks, use the [`BlockReader`](crate::BlockReader).
///
/// The writer is cheap to clone: the clones share the connection.
#[derive(Debug, Clone)]
pub struct BlockWriter {
    /// The generated gRPC client. It's cloned for every request: the clones share the channel.
    client: BlocksWriterClient<Channel>,
    /// The token which is attached to every request.
    authorization: Authorization,
    /// Maximum size in bytes of an encoded write request.
    max_write_request_size: usize,
}

impl BlockWriter {
    /// Creates a new instance of the `BlockWriter`.
    ///
    /// The connection is established lazily, on the first request.
    ///
    /// # Errors
    ///
    /// Returns an error if the config contains values the writer can't work with, the token can't be
    /// sent as a gRPC metadata value, or the URL is invalid.
    ///
    /// # Panics
    ///
    /// Panics if called outside the Tokio runtime.
    pub fn new(config: &Config) -> Result<Self> {
        Self::from_channel(config.channel()?, &config.token, config.max_message_size)
    }

    /// Creates a new instance of the `BlockWriter` from an already configured gRPC channel, e.g.
    /// the one of [`Config::channel`] shared with a [`BlockReader`](crate::BlockReader).
    ///
    /// # Errors
    ///
    /// Returns an error if the token can't be sent as a gRPC metadata value or the max message size
    /// is zero.
    pub fn from_channel(channel: Channel, token: &str, max_message_size: usize) -> Result<Self> {
        transport::check_max_message_size(max_message_size)?;
        // The gRPC message header represents the length as an unsigned 32-bit integer.
        let max_write_request_size = max_message_size.min(u32::MAX as usize);

        Ok(Self {
            client: BlocksWriterClient::new(channel)
                .max_decoding_message_size(max_message_size)
                .max_encoding_message_size(max_write_request_size),
            authorization: Authorization::new(token)?,
            max_write_request_size,
        })
    }

    /// Creates a bidirectional streaming connection for continuous block writing.
    ///
    /// # Arguments
    ///
    /// * `config` - Stream configuration specifying the target stream and settings
    ///
    /// # Usage
    ///
    /// ```no_run
    /// use block_client_rs::proto::block_message::Format;
    /// use block_client_rs::proto::write_blocks_response::write_feedback::Status;
    /// use block_client_rs::{BlockMessage, BlockMessageId, BlockWriter, Config, WriteStreamConfig};
    ///
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let writer = BlockWriter::new(&Config::new("http://localhost:4300", "TOKEN"))?;
    /// let mut stream = writer
    ///     .write_blocks_stream(WriteStreamConfig::new("my_stream"))
    ///     .await?;
    ///
    /// for height in 1..=3 {
    ///     // The payload is sent as it is: it has to be serialized in the declared format.
    ///     let payload = vec![];
    ///     let block = BlockMessage::new(
    ///         BlockMessageId::whole(height),
    ///         Format::PayloadNearBlockV2,
    ///         payload,
    ///     );
    ///
    ///     let feedback_id = stream.write_message(block).await?;
    ///
    ///     // The block is written only when the service has answered it with `WriteOk`. `None` is
    ///     // the end of the stream: the service hasn't answered.
    ///     let response = stream
    ///         .next_response()
    ///         .await
    ///         .ok_or("the stream is closed before the write is confirmed")??;
    ///
    ///     if response.feedback_id != feedback_id || response.status != Status::WriteOk {
    ///         return Err(format!("block {height} isn't written: {response:?}").into());
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if the stream cannot be established.
    pub async fn write_blocks_stream(
        &self,
        config: WriteStreamConfig,
    ) -> Result<BlocksWriteStream> {
        // The write requests are passed to the gRPC stream through the channel.
        let (requests, request_receiver) = mpsc::channel(config.buffer_size());
        let request = self
            .authorization
            .request(ReceiverStream::new(request_receiver));
        let response = self.client.clone().write_blocks(request).await?;
        let request_id = transport::request_id(response.metadata());

        Ok(BlocksWriteStream::new(
            requests,
            response.into_inner(),
            config,
            request_id,
            self.max_write_request_size,
        ))
    }
}
