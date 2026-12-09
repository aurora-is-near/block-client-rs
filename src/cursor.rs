//! Reading the positions of the cursors of the streams: the client and its request.

use tonic::transport::Channel;

use crate::config::Config;
use crate::enum_or_unknown::EnumOrUnknown;
use crate::error::{Error, Result};
use crate::message::BlockMessageId;
use crate::proto::GetCursorPositionRequest;
use crate::proto::cursor_provider_client::CursorProviderClient;
use crate::proto::get_cursor_position_response::Response;
use crate::proto::get_cursor_position_response::error::Kind;
use crate::transport::{self, Authorization};

/// Client for reading the positions of the cursors of the block service.
///
/// A cursor tracks the progress of a stream. The `JetStream` based service has one cursor for every
/// stream, `js_last`: the last message written to the stream. A writer reads it to find the height
/// to continue from.
///
/// The reader is cheap to clone: the clones share the connection.
#[derive(Debug, Clone)]
pub struct CursorReader {
    /// The generated gRPC client. It's cloned for every request: the clones share the channel.
    client: CursorProviderClient<Channel>,
    /// The token which is attached to every request.
    authorization: Authorization,
}

impl CursorReader {
    /// Creates a new instance of the `CursorReader`.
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

    /// Creates a new instance of the `CursorReader` from an already configured gRPC channel, e.g.
    /// the one of [`Config::channel`] shared with a [`BlockReader`](crate::BlockReader).
    ///
    /// # Errors
    ///
    /// Returns an error if the token can't be sent as a gRPC metadata value or the max message size
    /// is zero.
    pub fn from_channel(channel: Channel, token: &str, max_message_size: usize) -> Result<Self> {
        transport::check_max_message_size(max_message_size)?;

        Ok(Self {
            client: CursorProviderClient::new(channel)
                .max_decoding_message_size(max_message_size)
                .max_encoding_message_size(max_message_size),
            authorization: Authorization::new(token)?,
        })
    }

    /// Returns the current position of a cursor: the ID of a message of the stream.
    ///
    /// # Errors
    ///
    /// Returns an error if the request fails or the service answers it with an error: the kinds
    /// of such errors are [`ServiceErrorKind::GetCursorPosition`](crate::ServiceErrorKind::GetCursorPosition).
    pub async fn get_cursor_position(
        &self,
        request: CursorPositionRequest,
    ) -> Result<BlockMessageId> {
        let request = self
            .authorization
            .request(GetCursorPositionRequest::from(request));
        let response = self
            .client
            .clone()
            .get_cursor_position(request)
            .await?
            .into_inner();

        match response.response {
            Some(Response::Result(result)) => result
                .message_id
                .map(BlockMessageId::from)
                .ok_or(Error::InvalidResponse("a result without a message ID")),
            Some(Response::Error(error)) => Err(Error::service(
                EnumOrUnknown::<Kind>::from_i32(error.kind),
                error.description,
            )),
            None => Err(Error::InvalidResponse("an empty response")),
        }
    }
}

/// Request for the position of a cursor, see [`CursorReader::get_cursor_position`].
///
/// ```
/// use block_client_rs::CursorPositionRequest;
///
/// let request = CursorPositionRequest::new("my_stream", "my_cursor");
///
/// assert_eq!(request.cursor_name, "my_cursor");
/// assert_eq!(request.stream_origin, "");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CursorPositionRequest {
    /// Name of the stream of the cursor
    pub stream_name: String,
    /// Optional clarification in case there are multiple streams with the same name but from
    /// different sources
    pub stream_origin: String,
    /// Name of the cursor
    pub cursor_name: String,
}

impl CursorPositionRequest {
    /// Creates a request for the position of the cursor of the stream.
    #[must_use]
    pub fn new<S: Into<String>, C: Into<String>>(stream_name: S, cursor_name: C) -> Self {
        Self {
            stream_name: stream_name.into(),
            stream_origin: String::new(),
            cursor_name: cursor_name.into(),
        }
    }

    /// Sets the origin of the stream.
    #[must_use]
    pub fn with_stream_origin<S: Into<String>>(mut self, stream_origin: S) -> Self {
        self.stream_origin = stream_origin.into();
        self
    }
}

impl From<CursorPositionRequest> for GetCursorPositionRequest {
    fn from(value: CursorPositionRequest) -> Self {
        Self {
            stream_name: value.stream_name,
            stream_origin: value.stream_origin,
            cursor_name: value.cursor_name,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::CursorPositionRequest;
    use crate::proto::GetCursorPositionRequest;

    #[test]
    fn request_is_converted() {
        let request = CursorPositionRequest::new("stream", "cursor").with_stream_origin("origin");

        assert_eq!(
            GetCursorPositionRequest::from(request),
            GetCursorPositionRequest {
                stream_name: "stream".to_string(),
                stream_origin: "origin".to_string(),
                cursor_name: "cursor".to_string(),
            }
        );
    }
}
