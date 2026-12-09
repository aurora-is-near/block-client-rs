//! Request for writing a message to a stream.

use crate::message::BlockMessage;
use crate::proto;
use crate::proto::write_blocks_request::{Request, WriteMessage};

/// Request for writing a message to a stream.
///
/// A message is usually written with
/// [`BlocksWriteStream::write_message`](crate::BlocksWriteStream::write_message), which creates
/// the request from the configuration of the write stream. The request is for the cases where
/// the configuration has to be overridden.
///
/// ```
/// use block_client_rs::proto::block_message::Format;
/// use block_client_rs::{BlockMessage, BlockMessageId, WriteBlockRequest};
///
/// let message = BlockMessage::new(BlockMessageId::whole(42), Format::PayloadNearBlockV2, vec![]);
/// let request = WriteBlockRequest::new("my_stream", message).with_feedback_id("block-42");
///
/// assert_eq!(request.feedback_id, "block-42");
/// assert_eq!(request.stream_origin, "");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WriteBlockRequest {
    /// Name of the stream to write to
    pub stream_name: String,
    /// Optional stream origin for disambiguation
    pub stream_origin: String,
    /// Message to write
    pub message: BlockMessage,
    /// Optional feedback ID for tracking
    pub feedback_id: String,
}

impl WriteBlockRequest {
    /// Creates a request without the optional stream origin and feedback ID.
    #[must_use]
    pub fn new<S: Into<String>>(stream_name: S, message: BlockMessage) -> Self {
        Self {
            stream_name: stream_name.into(),
            stream_origin: String::new(),
            message,
            feedback_id: String::new(),
        }
    }

    /// Sets the stream origin.
    #[must_use]
    pub fn with_stream_origin<S: Into<String>>(mut self, stream_origin: S) -> Self {
        self.stream_origin = stream_origin.into();
        self
    }

    /// Sets the feedback ID for tracking responses.
    #[must_use]
    pub fn with_feedback_id<S: Into<String>>(mut self, feedback_id: S) -> Self {
        self.feedback_id = feedback_id.into();
        self
    }
}

impl From<WriteBlockRequest> for proto::WriteBlocksRequest {
    fn from(request: WriteBlockRequest) -> Self {
        Self {
            request: Some(Request::WriteMessage(WriteMessage {
                stream_name: request.stream_name,
                stream_origin: request.stream_origin,
                message: Some(request.message.into()),
                feedback_id: request.feedback_id,
            })),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::WriteBlockRequest;
    use crate::message::{
        BlockMessage, BlockMessageId, BlockMessageKind, BlockPayloadCompression, BlockPayloadFormat,
    };
    use crate::proto;
    use crate::proto::block_message::{Format, Id, Payload};
    use crate::proto::write_blocks_request::{Request, WriteMessage};

    fn message() -> BlockMessage {
        BlockMessage::new(
            BlockMessageId::whole(42),
            Format::PayloadNearBlockV2,
            b"payload".to_vec(),
        )
    }

    #[test]
    fn optional_fields_are_empty_by_default() {
        let request = WriteBlockRequest::new("stream", message());

        assert_eq!(request.stream_name, "stream");
        assert_eq!(request.stream_origin, "");
        assert_eq!(request.feedback_id, "");
        assert_eq!(request.message, message());
    }

    #[test]
    fn request_is_converted_to_proto() {
        let request = WriteBlockRequest::new("stream", message())
            .with_stream_origin("origin")
            .with_feedback_id("fb-0");

        assert_eq!(
            proto::WriteBlocksRequest::from(request).request,
            Some(Request::WriteMessage(WriteMessage {
                stream_name: "stream".to_string(),
                stream_origin: "origin".to_string(),
                message: Some(message().into()),
                feedback_id: "fb-0".to_string(),
            }))
        );
    }

    #[test]
    fn message_with_unknown_values_is_sent_as_it_is() {
        let message = BlockMessage {
            id: BlockMessageId::new(BlockMessageKind::from_i32(100), 42, 7),
            format: BlockPayloadFormat::from_i32(200),
            compression: BlockPayloadCompression::from_i32(300),
            zstd_dict_sha3_hash: Some(400),
            payload: vec![1, 2, 3],
        };
        let request = proto::WriteBlocksRequest::from(WriteBlockRequest::new("stream", message));
        let Some(Request::WriteMessage(write_message)) = request.request else {
            panic!("expected WriteMessage request");
        };

        assert_eq!(
            write_message.message,
            Some(proto::BlockMessage {
                id: Some(Id {
                    kind: 100,
                    height: 42,
                    shard_id: 7,
                }),
                format: 200,
                compression: 300,
                payload: Some(Payload::RawPayload(vec![1, 2, 3])),
                zstd_dict_sha3_hash: Some(400),
            })
        );
    }
}
