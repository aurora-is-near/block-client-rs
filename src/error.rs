//! Errors of the client and the kinds of the errors the service answers requests with.

use std::fmt;

use crate::enum_or_unknown::EnumOrUnknown;
use crate::proto::{
    get_block_message_response, get_cursor_position_response, list_block_streams_response,
    receive_blocks_response,
};

/// Result of an operation of the client.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Error of the client.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The configuration can't be used by the client.
    #[error("invalid config: {0}")]
    InvalidConfig(String),
    /// A request has failed with the gRPC status. Failures of the connection are reported as
    /// statuses as well.
    // The status isn't a `source` of the error: it's already a part of the message.
    #[error("request failed: {0}")]
    Status(Box<tonic::Status>),
    /// The service has answered a request with an error.
    #[error("the service returned an error: {kind}: {description}")]
    Service {
        /// Kind of the error.
        kind: ServiceErrorKind,
        /// Description of the error given by the service.
        description: String,
    },
    /// The service has sent a response which doesn't conform to the protocol.
    #[error("invalid response of the service: {0}")]
    InvalidResponse(&'static str),
    /// An encoded write request exceeds the size limit of the stream.
    #[error("encoded write request is {size} bytes, exceeding the {limit}-byte limit")]
    WriteRequestTooLarge {
        /// Size of the encoded request in bytes.
        size: usize,
        /// Maximum size of the encoded request in bytes.
        limit: usize,
    },
    /// The write stream doesn't accept messages anymore: it has been finished by the caller or
    /// terminated by the service. In the latter case the reason is reported by the stream of
    /// responses.
    #[error("the write stream is closed")]
    Closed,
}

impl Error {
    /// Creates an error of a configuration the client can't work with.
    pub(crate) fn invalid_config<T: Into<String>>(reason: T) -> Self {
        Self::InvalidConfig(reason.into())
    }

    /// Creates an error the service has answered a request with.
    pub(crate) fn service<K: Into<ServiceErrorKind>>(kind: K, description: String) -> Self {
        Self::Service {
            kind: kind.into(),
            description,
        }
    }
}

// The status is boxed to keep the error small, so the conversion can't be derived with `#[from]`.
impl From<tonic::Status> for Error {
    fn from(status: tonic::Status) -> Self {
        Self::Status(Box::new(status))
    }
}

/// Defines [`ServiceErrorKind`]: every request of the protocol has its own enum of the kinds of
/// errors.
macro_rules! service_error_kind {
    ($($(#[$doc:meta])* $variant:ident($kind:ty),)*) => {
        /// Kind of an error the service answers a request with.
        ///
        /// Every request of the protocol has its own kinds of errors, so the kind is a value of
        /// the enum of the request it's returned for. It can be compared with a variant of that
        /// enum directly:
        ///
        /// ```
        /// use block_client_rs::proto::receive_blocks_response::error::Kind;
        /// use block_client_rs::{EnumOrUnknown, ServiceErrorKind};
        ///
        /// let kind = ServiceErrorKind::ReceiveBlocks(EnumOrUnknown::from(Kind::CatchupRequired));
        ///
        /// assert_eq!(kind, Kind::CatchupRequired);
        /// assert_ne!(kind, Kind::AccessDenied);
        /// ```
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        #[non_exhaustive]
        pub enum ServiceErrorKind {
            $($(#[$doc])* $variant(EnumOrUnknown<$kind>),)*
        }

        impl fmt::Display for ServiceErrorKind {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self {
                    $(Self::$variant(kind) => kind.fmt(f),)*
                }
            }
        }

        $(
            impl From<EnumOrUnknown<$kind>> for ServiceErrorKind {
                fn from(kind: EnumOrUnknown<$kind>) -> Self {
                    Self::$variant(kind)
                }
            }

            impl PartialEq<$kind> for ServiceErrorKind {
                fn eq(&self, other: &$kind) -> bool {
                    matches!(self, Self::$variant(kind) if kind == other)
                }
            }
        )*
    };
}

service_error_kind! {
    /// Error of a stream of blocks, see
    /// [`BlockReader::get_block_stream`](crate::BlockReader::get_block_stream).
    ReceiveBlocks(receive_blocks_response::error::Kind),
    /// Error of a request for a message, see
    /// [`BlockReader::get_block_message`](crate::BlockReader::get_block_message).
    GetBlockMessage(get_block_message_response::error::Kind),
    /// Error of a request for the list of the streams, see
    /// [`BlockReader::list_block_streams`](crate::BlockReader::list_block_streams).
    ListBlockStreams(list_block_streams_response::error::Kind),
    /// Error of a request for the position of a cursor, see
    /// [`CursorReader::get_cursor_position`](crate::CursorReader::get_cursor_position).
    GetCursorPosition(get_cursor_position_response::error::Kind),
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::{Error, ServiceErrorKind};
    use crate::enum_or_unknown::EnumOrUnknown;
    use crate::proto::get_block_message_response::error::Kind as MessageErrorKind;
    use crate::proto::receive_blocks_response::error::Kind;

    #[test]
    fn errors_are_described() {
        let service = Error::service(
            EnumOrUnknown::from(Kind::CatchupRequired),
            "too far behind".to_string(),
        );
        let unknown = Error::service(
            EnumOrUnknown::<Kind>::from_i32(1000),
            "something new".to_string(),
        );

        assert_eq!(
            Error::invalid_config("no url").to_string(),
            "invalid config: no url"
        );
        assert_eq!(
            service.to_string(),
            "the service returned an error: CatchupRequired: too far behind"
        );
        assert_eq!(
            unknown.to_string(),
            "the service returned an error: Unknown(1000): something new"
        );
        assert_eq!(
            Error::InvalidResponse("empty response").to_string(),
            "invalid response of the service: empty response"
        );
        assert_eq!(Error::Closed.to_string(), "the write stream is closed");
    }

    #[test]
    fn status_is_described_once() {
        let error = Error::from(tonic::Status::unavailable("no connection"));

        // The status is a part of the message, so it isn't repeated in the chain of the sources.
        assert!(error.to_string().starts_with("request failed: "), "{error}");
        assert!(error.to_string().contains("no connection"), "{error}");
        assert!(error.source().is_none());
    }

    #[test]
    fn kind_is_compared_with_the_enum_of_its_request_only() {
        let kind = ServiceErrorKind::from(EnumOrUnknown::from(Kind::AccessDenied));

        assert_eq!(kind, Kind::AccessDenied);
        assert_ne!(kind, Kind::BadRequest);
        // The same name in the enum of another request is another kind.
        assert_ne!(kind, MessageErrorKind::AccessDenied);
        assert_eq!(kind.to_string(), "AccessDenied");
    }
}
