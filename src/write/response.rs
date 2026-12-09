//! Responses of the service to the written messages.

use crate::enum_or_unknown::EnumOrUnknown;
use crate::error::Error;
use crate::message::BlockMessageId;
use crate::proto;
use crate::proto::write_blocks_response::Response;
use crate::proto::write_blocks_response::write_feedback::Status;

/// Status of a write operation, see [`Status`]. The client doesn't interpret it.
pub type WriteStatus = EnumOrUnknown<Status>;

/// Feedback of the service on a written message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteResponse {
    /// Name of the stream
    pub stream_name: String,
    /// Stream origin
    pub stream_origin: String,
    /// Write sequence number
    pub write_sequence: u64,
    /// Feedback ID of the request the response is for
    pub feedback_id: String,
    /// ID of the message the response is for, if the service has reported it
    pub message_id: Option<BlockMessageId>,
    /// Write status
    pub status: WriteStatus,
    /// Error message (if any)
    pub error_message: String,
}

impl TryFrom<proto::WriteBlocksResponse> for WriteResponse {
    type Error = Error;

    fn try_from(response: proto::WriteBlocksResponse) -> Result<Self, Error> {
        let Some(response) = response.response else {
            return Err(Error::InvalidResponse("an empty write response"));
        };
        // The pattern is irrefutable while the feedback is the only kind of the response.
        let Response::Feedback(feedback) = response;

        Ok(Self {
            stream_name: feedback.stream_name,
            stream_origin: feedback.stream_origin,
            write_sequence: feedback.write_sequence,
            feedback_id: feedback.feedback_id,
            message_id: feedback.message_id.map(Into::into),
            status: WriteStatus::from_i32(feedback.status),
            error_message: feedback.error_message,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{WriteResponse, WriteStatus};
    use crate::error::Error;
    use crate::message::BlockMessageId;
    use crate::proto;
    use crate::proto::block_message::{Id, Kind};
    use crate::proto::write_blocks_response::write_feedback::Status;
    use crate::proto::write_blocks_response::{Response, WriteFeedback};

    fn feedback() -> WriteFeedback {
        WriteFeedback {
            stream_name: "stream".to_string(),
            stream_origin: "origin".to_string(),
            write_sequence: 7,
            feedback_id: "fb-7".to_string(),
            message_id: Some(Id {
                kind: Kind::MsgChunk.into(),
                height: 42,
                shard_id: 3,
            }),
            status: Status::WriteOk.into(),
            error_message: String::new(),
        }
    }

    fn convert(feedback: WriteFeedback) -> WriteResponse {
        proto::WriteBlocksResponse {
            response: Some(Response::Feedback(feedback)),
        }
        .try_into()
        .unwrap()
    }

    #[test]
    fn feedback_is_converted_to_response() {
        assert_eq!(
            convert(feedback()),
            WriteResponse {
                stream_name: "stream".to_string(),
                stream_origin: "origin".to_string(),
                write_sequence: 7,
                feedback_id: "fb-7".to_string(),
                message_id: Some(BlockMessageId::new(Kind::MsgChunk, 42, 3)),
                status: Status::WriteOk.into(),
                error_message: String::new(),
            }
        );
    }

    #[test]
    fn feedback_without_message_id_keeps_the_answer_of_the_service() {
        let response = convert(WriteFeedback {
            message_id: None,
            status: Status::WriteBadRequest.into(),
            error_message: "no message".to_string(),
            ..feedback()
        });

        assert_eq!(response.message_id, None);
        assert_eq!(response.status, Status::WriteBadRequest);
        assert_eq!(response.error_message, "no message");
    }

    #[test]
    fn status_is_passed_as_it_is() {
        // A status which isn't known to the client.
        let status = convert(WriteFeedback {
            status: 1000,
            ..feedback()
        })
        .status;

        assert_eq!(status, WriteStatus::from_i32(1000));
        assert_eq!(status.known(), None);
    }

    #[test]
    fn empty_response_is_rejected() {
        let response = proto::WriteBlocksResponse { response: None };

        assert!(matches!(
            WriteResponse::try_from(response),
            Err(Error::InvalidResponse(_))
        ));
    }
}
