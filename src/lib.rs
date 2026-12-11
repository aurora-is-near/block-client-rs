//! Client for the block storage service.
//!
//! The crate has a client for every service of the protocol:
//!
//! - [`BlockReader`] opens a stream of blocks described by a [`BlocksRequest`] and returns it as
//!   a [`BlocksStream`], which yields [`BlockMessage`]s. It also reads single messages, see
//!   [`BlockMessageRequest`], and lists the streams of the service, see [`BlockStreamInfo`].
//! - [`BlockWriter`] opens a [`BlocksWriteStream`] described by a [`WriteStreamConfig`], which
//!   [`BlockMessage`]s are written to. The service answers every written message with
//!   a [`WriteResponse`].
//! - [`CursorReader`] returns the positions of the cursors of the streams, see
//!   [`CursorPositionRequest`].
//!
//! The client knows nothing about the content of the messages. A payload is a sequence of bytes,
//! which is passed between the caller and the service as it is, together with the values which
//! describe it in the protocol: the ID of the message, the format and the compression of
//! the payload. These values aren't interpreted by the client either, see [`EnumOrUnknown`].
//! Use [`BlockMessage::try_decode_with`] to apply your own decoder to a received message.
//!
//! All the operations return [`Error`], which tells a failed request from an error returned by
//! the service and from a wrong configuration.
//!
//! This is the reference of the API. The guide with more examples is
//! the [README](https://github.com/aurora-is-near/block-client-rs#readme) of the repository.
//!
//! # Quick start
//!
//! Reading the blocks of a stream:
//!
//! ```no_run
//! use block_client_rs::{BlockReader, BlocksRequest, Config, StartPolicy};
//!
//! # async fn example() -> block_client_rs::Result<()> {
//! let config = Config::new("http://localhost:4300", "auth_token");
//! let request =
//!     BlocksRequest::new("my_stream").with_start_policy(StartPolicy::StartOnLatestAvailable);
//! let mut blocks = BlockReader::new(&config)?.get_block_stream(request).await?;
//!
//! // `None` is the end of the stream.
//! while let Some(message) = blocks.next().await {
//!     let message = message?;
//!
//!     println!(
//!         "received block with height: {}, format: {}, payload: {} bytes",
//!         message.id.height,
//!         message.format,
//!         message.payload.len()
//!     );
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Writing a block:
//!
//! ```no_run
//! use block_client_rs::proto::block_message::Format;
//! use block_client_rs::proto::write_blocks_response::write_feedback::Status;
//! use block_client_rs::{BlockMessage, BlockMessageId, BlockWriter, Config, WriteStreamConfig};
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let config = Config::new("http://localhost:4300", "auth_token");
//! let mut stream = BlockWriter::new(&config)?
//!     .write_blocks_stream(WriteStreamConfig::new("my_stream"))
//!     .await?;
//!
//! // The payload is sent as it is: it has to be the block serialized in the declared format.
//! let payload = vec![];
//! let message = BlockMessage::new(BlockMessageId::whole(42), Format::PayloadNearBlockV2, payload);
//!
//! let feedback_id = stream.write_message(message).await?;
//!
//! // The block is written only when the service has answered it with `WriteOk`. `None` is the end of
//! // the stream: the service hasn't answered.
//! let response = stream
//!     .next_response()
//!     .await
//!     .ok_or("the stream is closed before the write is confirmed")??;
//!
//! if response.feedback_id != feedback_id {
//!     return Err(format!("a response to `{}` instead of `{feedback_id}`", response.feedback_id).into());
//! }
//! if response.status != Status::WriteOk {
//!     return Err(format!("the block isn't written: {} ({})", response.status, response.error_message).into());
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Features
//!
//! - `tls` (the same as `tls-native-roots`) — TLS for `https://` URLs with the root certificates
//!   of the system. `tls-webpki-roots` uses the root certificates built into the binary instead.
//!   Without these features an `https://` URL is rejected. The certificates are chosen by these
//!   features, whatever features of `tonic` the other dependencies of an application enable.
//! - `server` — the server side of the protocol in [`proto`], e.g. for a mock of the block service
//!   in tests.
//! - `cli` — the `block-fetcher` binary, which saves blocks as JSON and decodes their payloads for
//!   that. The feature adds nothing to the library.

pub use config::Config;
pub use cursor::{CursorPositionRequest, CursorReader};
pub use enum_or_unknown::EnumOrUnknown;
pub use error::{Error, Result, ServiceErrorKind};
pub use message::{
    BlockMessage, BlockMessageId, BlockMessageKind, BlockPayloadCompression, BlockPayloadFormat,
};
pub use read::{
    BlockMessageRequest, BlockReader, BlockStreamInfo, BlockStreamState, BlocksRequest,
    BlocksStream, CatchupPolicy, DeliverySettings, ShardsFilter, StartPolicy, StopPolicy,
    StreamDeliverySettings, StreamFilter,
};
pub use write::{
    BlockWriter, BlocksWriteSender, BlocksWriteStream, WriteBlockRequest, WriteResponse,
    WriteResponseStream, WriteStatus, WriteStreamConfig,
};

mod config;
mod cursor;
mod enum_or_unknown;
mod error;
mod message;
pub mod proto;
mod read;
mod transport;
mod write;
