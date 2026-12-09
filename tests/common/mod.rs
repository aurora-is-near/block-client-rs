//! In-process mock of the block service for the end-to-end tests.
//!
//! The mock follows the behavior of the real service (`block-storage`) where the client depends on
//! it: the `x-reqid` header of the streaming calls, the gRPC statuses the calls end with, and
//! the numbering of the writes.

// Every test file uses its own part of the module.
#![allow(dead_code)]

use std::future::Future;
use std::net::SocketAddr;
use std::time::Duration;

use block_client_rs::Config;
use block_client_rs::proto::block_message::{Compression, Format, Id, Kind, Payload};
use block_client_rs::proto::blocks_provider_server::{BlocksProvider, BlocksProviderServer};
use block_client_rs::proto::blocks_writer_server::{BlocksWriter, BlocksWriterServer};
use block_client_rs::proto::cursor_provider_server::{CursorProvider, CursorProviderServer};
use block_client_rs::proto::get_block_message_response::error::Kind as MessageErrorKind;
use block_client_rs::proto::get_cursor_position_response::error::Kind as CursorErrorKind;
use block_client_rs::proto::list_block_streams_response::error::Kind as ListErrorKind;
use block_client_rs::proto::receive_blocks_request::CatchupPolicy;
use block_client_rs::proto::receive_blocks_response::error::Kind as ErrorKind;
use block_client_rs::proto::receive_blocks_response::{self as response, Response as Body};
use block_client_rs::proto::write_blocks_request::{Request as WriteRequest, WriteMessage};
use block_client_rs::proto::write_blocks_response::write_feedback::Status as WriteStatus;
use block_client_rs::proto::write_blocks_response::{Response as Feedback, WriteFeedback};
use block_client_rs::proto::{
    BlockMessage, BlockMessageDeliverySettings, BlockStreamInfo, BlockStreamState,
    GetBlockMessageRequest, GetBlockMessageResponse, GetCursorPositionRequest,
    GetCursorPositionResponse, ListBlockStreamsRequest, ListBlockStreamsResponse,
    ReceiveBlocksRequest, ReceiveBlocksResponse, WriteBlocksRequest, WriteBlocksResponse,
    get_block_message_response, get_cursor_position_response, list_block_streams_response,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status, Streaming};

pub const TOKEN: &str = "secret-token";
/// Two consecutive messages starting from the requested ID, then the stream is finished.
pub const STREAM_NAME: &str = "test_stream";
pub const STREAM_ORIGIN: &str = "test-origin";
/// A message with the values which aren't known to the client.
pub const FUTURE_STREAM_NAME: &str = "future_stream";
/// A message, then the stream is closed without being finished.
pub const UNFINISHED_STREAM_NAME: &str = "unfinished_stream";
/// An empty response, a message, then the gRPC status `UNAVAILABLE`.
pub const BROKEN_STREAM_NAME: &str = "broken_stream";
/// A message without an ID, a message with the ID of the whole block of height 0, then the stream
/// is finished. A request for a single message of the stream gets a message without an ID.
pub const NO_ID_STREAM_NAME: &str = "no_id_stream";
pub const DONE_DESCRIPTION: &str = "stop target reached";
pub const ZSTD_DICT: &[u8] = b"dictionary";
pub const ZSTD_DICT_HASH: u64 = 0xD1C7;
/// The messages of `STREAM_NAME` with this height and above don't exist for the requests of
/// single messages.
pub const MISSING_MESSAGE_HEIGHT: u64 = 1000;
/// The only cursor of `STREAM_NAME`, named as the cursor of the real service.
pub const CURSOR_NAME: &str = "js_last";
/// ID the mock assigns to every streaming request.
pub const REQUEST_ID: &str = "66e1a2b3c4d5e6f7";
pub const CURSOR_HEIGHT: u64 = 77;
pub const CURSOR_SHARD_ID: u64 = 5;

const TIMEOUT: Duration = Duration::from_secs(5);

type BlocksResult = Result<ReceiveBlocksResponse, Status>;

/// Address of the mock and the requests it has received.
pub struct MockService {
    pub addr: SocketAddr,
    /// Requests for streams of blocks.
    pub requested: mpsc::UnboundedReceiver<ReceiveBlocksRequest>,
    /// Write requests.
    pub written: mpsc::UnboundedReceiver<WriteMessage>,
}

/// Starts the mock of the block service on a free local port.
pub fn spawn_service() -> MockService {
    let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let (requested_sender, requested) = mpsc::unbounded_channel();
    let (written_sender, written) = mpsc::unbounded_channel();

    tokio::spawn(
        Server::builder()
            .add_service(BlocksProviderServer::new(MockProvider {
                requested: requested_sender,
            }))
            .add_service(BlocksWriterServer::new(MockWriter {
                written: written_sender,
            }))
            .add_service(CursorProviderServer::new(MockCursors))
            .serve_with_incoming(incoming),
    );

    MockService {
        addr,
        requested,
        written,
    }
}

pub fn config(addr: SocketAddr, token: &str) -> Config {
    Config::new(format!("http://{addr}"), token)
}

pub fn payload(height: u64) -> Vec<u8> {
    format!("payload-{height}").into_bytes()
}

/// Fails the test instead of hanging if the awaited event doesn't happen.
pub async fn in_time<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(TIMEOUT, future)
        .await
        .expect("the test is expected to proceed without waiting")
}

/// Creates the response of a streaming call with the header the service sends at its start.
fn streaming_response<S>(stream: S) -> Response<S> {
    let mut response = Response::new(stream);

    response
        .metadata_mut()
        .insert("x-reqid", REQUEST_ID.parse().unwrap());

    response
}

fn is_authorized<T>(request: &Request<T>) -> bool {
    let expected = format!("Bearer {TOKEN}");

    request
        .metadata()
        .get("authorization")
        .is_some_and(|value| value.as_bytes() == expected.as_bytes())
}

/// Serves the streams described by the constants of the module. Unknown streams get
/// `STREAM_NOT_FOUND`. Requests for streams without the expected bearer token get an `ACCESS_DENIED`
/// error, and the call ends with the `UNAUTHENTICATED` status, as the real service does.
///
/// The messages follow the delivery settings of a request: they are marked with the allowed
/// compression, have the required format and no payload if it's excluded. If dictionaries are
/// allowed, a dictionary is sent before the messages of a stream.
///
/// The received requests for streams are passed to the test as they are.
struct MockProvider {
    requested: mpsc::UnboundedSender<ReceiveBlocksRequest>,
}

#[tonic::async_trait]
impl BlocksProvider for MockProvider {
    async fn list_block_streams(
        &self,
        request: Request<ListBlockStreamsRequest>,
    ) -> Result<Response<ListBlockStreamsResponse>, Status> {
        use list_block_streams_response::{Error, Response as Body, Result as Streams};

        let response = if is_authorized(&request) {
            Body::Result(Streams { streams: streams() })
        } else {
            Body::Error(Error {
                error_class: ListErrorKind::AccessDenied.into(),
                description: "invalid token".to_string(),
            })
        };

        Ok(Response::new(ListBlockStreamsResponse {
            response: Some(response),
        }))
    }

    async fn get_block_message(
        &self,
        request: Request<GetBlockMessageRequest>,
    ) -> Result<Response<GetBlockMessageResponse>, Status> {
        use get_block_message_response::{Error, Response as Body, Result as Message};

        let authorized = is_authorized(&request);
        let request = request.into_inner();
        let id = request.message_id.unwrap_or_default();
        let error = |kind: MessageErrorKind, description: &str| {
            Body::Error(Error {
                kind: kind.into(),
                description: description.to_string(),
            })
        };

        let response = if !authorized {
            error(MessageErrorKind::AccessDenied, "invalid token")
        } else if request.stream_name == NO_ID_STREAM_NAME {
            Body::Result(Message {
                message: Some(without_id(block(id, None, None))),
            })
        } else if request.stream_name != STREAM_NAME {
            error(MessageErrorKind::StreamNotFound, "no such stream")
        } else if id.height >= MISSING_MESSAGE_HEIGHT {
            error(MessageErrorKind::HighId, "no such message yet")
        } else {
            Body::Result(Message {
                message: Some(block(id, request.delivery_settings.as_ref(), None)),
            })
        };

        Ok(Response::new(GetBlockMessageResponse {
            response: Some(response),
        }))
    }

    type ReceiveBlocksStream = tokio_stream::Iter<std::vec::IntoIter<BlocksResult>>;

    async fn receive_blocks(
        &self,
        request: Request<ReceiveBlocksRequest>,
    ) -> Result<Response<Self::ReceiveBlocksStream>, Status> {
        let authorized = is_authorized(&request);
        let request = request.into_inner();
        let start = request.start_target.unwrap_or_default();

        let responses = if authorized {
            match request.stream_name.as_str() {
                STREAM_NAME => blocks_for(&request),
                FUTURE_STREAM_NAME => vec![Ok(message(future_message(), false)), Ok(done())],
                UNFINISHED_STREAM_NAME => vec![Ok(message(block(start, None, None), false))],
                BROKEN_STREAM_NAME => vec![
                    Ok(ReceiveBlocksResponse { response: None }),
                    Ok(message(block(start, None, None), false)),
                    Err(Status::unavailable("backend is down")),
                ],
                NO_ID_STREAM_NAME => vec![
                    Ok(message(without_id(block(start, None, None)), false)),
                    Ok(message(block(Id::default(), None, None), false)),
                    Ok(done()),
                ],
                _ => vec![Ok(error(ErrorKind::StreamNotFound, "no such stream"))],
            }
        } else {
            vec![
                Ok(error(ErrorKind::AccessDenied, "invalid token")),
                Err(Status::unauthenticated("missing authorized bearer token")),
            ]
        };

        // The test may not be interested in the requests.
        let _ = self.requested.send(request);

        Ok(streaming_response(tokio_stream::iter(responses)))
    }
}

/// The streams the mock lists: the second one has the values which aren't known to the client
/// and no state.
fn streams() -> Vec<BlockStreamInfo> {
    vec![
        BlockStreamInfo {
            name: STREAM_NAME.to_string(),
            origin: STREAM_ORIGIN.to_string(),
            description: "blocks for the tests".to_string(),
            format: Format::PayloadAuroraBlockV2.into(),
            state: Some(BlockStreamState {
                earliest_message: Some(Id {
                    kind: Kind::MsgWhole.into(),
                    height: 1,
                    shard_id: 0,
                }),
                latest_message: Some(Id {
                    kind: Kind::MsgWhole.into(),
                    height: MISSING_MESSAGE_HEIGHT - 1,
                    shard_id: 0,
                }),
            }),
        },
        BlockStreamInfo {
            name: FUTURE_STREAM_NAME.to_string(),
            origin: String::new(),
            description: String::new(),
            format: 200,
            state: None,
        },
    ]
}

/// The first message of the stream is marked as delivered during a catchup if the request has
/// the `CATCHUP_STREAM` policy.
fn blocks_for(request: &ReceiveBlocksRequest) -> Vec<BlocksResult> {
    let start = request.start_target.unwrap_or_default();
    let content = request
        .delivery_settings
        .as_ref()
        .and_then(|settings| settings.content.as_ref());
    let with_dict =
        content.is_some_and(|content| content.allow_compression() == Compression::ZstdWithDicts);
    let dict = with_dict.then_some(ZSTD_DICT_HASH);
    let mut catchup = request.catchup_policy() == CatchupPolicy::CatchupStream;
    let mut responses = Vec::new();

    if with_dict {
        responses.push(Ok(zstd_dict()));
    }

    for height in [start.height, start.height + 1] {
        let id = Id { height, ..start };

        responses.push(Ok(message(block(id, content, dict), catchup)));
        catchup = false;
    }

    responses.push(Ok(done()));
    responses
}

/// The message of `STREAM_NAME` with the ID, delivered with the settings.
fn block(
    id: Id,
    content: Option<&BlockMessageDeliverySettings>,
    zstd_dict_sha3_hash: Option<u64>,
) -> BlockMessage {
    let content = content.copied().unwrap_or_default();

    BlockMessage {
        id: Some(id),
        format: content
            .require_format
            .unwrap_or(Format::PayloadAuroraBlockV2 as i32),
        compression: content.allow_compression,
        payload: (!content.exclude_payload).then(|| Payload::RawPayload(payload(id.height))),
        zstd_dict_sha3_hash,
    }
}

/// The message as the real service never sends it: without an ID.
fn without_id(message: BlockMessage) -> BlockMessage {
    BlockMessage {
        id: None,
        ..message
    }
}

fn future_message() -> BlockMessage {
    BlockMessage {
        id: Some(Id {
            kind: 100,
            height: 1,
            shard_id: 2,
        }),
        format: 200,
        compression: 300,
        payload: Some(Payload::RawPayload(payload(1))),
        zstd_dict_sha3_hash: None,
    }
}

fn message(message: BlockMessage, catchup_in_progress: bool) -> ReceiveBlocksResponse {
    ReceiveBlocksResponse {
        response: Some(Body::Message(response::Result {
            message: Some(message),
            catchup_in_progress,
        })),
    }
}

fn zstd_dict() -> ReceiveBlocksResponse {
    ReceiveBlocksResponse {
        response: Some(Body::ZstdDict(response::ZstdDictionary {
            data: ZSTD_DICT.to_vec(),
            sha3_hash: ZSTD_DICT_HASH,
        })),
    }
}

fn done() -> ReceiveBlocksResponse {
    ReceiveBlocksResponse {
        response: Some(Body::Done(response::Done {
            description: DONE_DESCRIPTION.to_string(),
        })),
    }
}

fn error(kind: ErrorKind, description: &str) -> ReceiveBlocksResponse {
    ReceiveBlocksResponse {
        response: Some(Body::Error(response::Error {
            kind: kind.into(),
            description: description.to_string(),
        })),
    }
}

/// Answers every write request with a feedback which repeats the values of the request. The status of
/// the feedback is `WRITE_ACCESS_DENIED` if the stream is opened without the expected bearer token,
/// and `WRITE_BAD_REQUEST` if the message has no payload.
///
/// As the real service does, the mock numbers the writes from one, and ends the call with
/// the `UNAVAILABLE` status when the client finishes the writing.
///
/// The received requests are passed to the test as they are.
struct MockWriter {
    written: mpsc::UnboundedSender<WriteMessage>,
}

#[tonic::async_trait]
impl BlocksWriter for MockWriter {
    type WriteBlocksStream = ReceiverStream<Result<WriteBlocksResponse, Status>>;

    async fn write_blocks(
        &self,
        request: Request<Streaming<WriteBlocksRequest>>,
    ) -> Result<Response<Self::WriteBlocksStream>, Status> {
        let status = if is_authorized(&request) {
            WriteStatus::WriteOk
        } else {
            WriteStatus::WriteAccessDenied
        };
        let mut requests = request.into_inner();
        let written = self.written.clone();
        let (feedbacks, feedback_stream) = mpsc::channel(16);

        tokio::spawn(async move {
            let mut write_sequence = 0;

            while let Ok(Some(request)) = requests.message().await {
                let Some(WriteRequest::WriteMessage(write_message)) = request.request else {
                    break;
                };

                write_sequence += 1;

                let response = feedback(&write_message, write_sequence, status);

                // The test may not be interested in the requests.
                let _ = written.send(write_message);

                if feedbacks.send(Ok(response)).await.is_err() {
                    return;
                }
            }

            let _ = feedbacks
                .send(Err(Status::unavailable("communication interrupted")))
                .await;
        });

        Ok(streaming_response(ReceiverStream::new(feedback_stream)))
    }
}

fn feedback(
    write_message: &WriteMessage,
    write_sequence: u64,
    status: WriteStatus,
) -> WriteBlocksResponse {
    let has_payload = write_message
        .message
        .as_ref()
        .is_some_and(|message| matches!(&message.payload, Some(Payload::RawPayload(payload)) if !payload.is_empty()));
    let (status, error_message) = if has_payload || status != WriteStatus::WriteOk {
        (status, "")
    } else {
        (
            WriteStatus::WriteBadRequest,
            "non-zero payload of RawPayload type is required",
        )
    };

    WriteBlocksResponse {
        response: Some(Feedback::Feedback(WriteFeedback {
            stream_name: write_message.stream_name.clone(),
            stream_origin: write_message.stream_origin.clone(),
            write_sequence,
            feedback_id: write_message.feedback_id.clone(),
            message_id: write_message.message.as_ref().and_then(|m| m.id),
            status: status.into(),
            error_message: error_message.to_string(),
        })),
    }
}

/// Knows the only cursor, `CURSOR_NAME` of `STREAM_NAME`. Requests without the expected bearer
/// token get an `ACCESS_DENIED` error.
struct MockCursors;

#[tonic::async_trait]
impl CursorProvider for MockCursors {
    async fn get_cursor_position(
        &self,
        request: Request<GetCursorPositionRequest>,
    ) -> Result<Response<GetCursorPositionResponse>, Status> {
        use get_cursor_position_response::{Error, Response as Body, Result as Position};

        let authorized = is_authorized(&request);
        let request = request.into_inner();
        let error = |kind: CursorErrorKind, description: &str| {
            Body::Error(Error {
                kind: kind.into(),
                description: description.to_string(),
            })
        };

        let response = if !authorized {
            error(CursorErrorKind::AccessDenied, "invalid token")
        } else if request.stream_name != STREAM_NAME {
            error(CursorErrorKind::StreamNotFound, "no such stream")
        } else if request.cursor_name != CURSOR_NAME {
            error(CursorErrorKind::CursorNotFound, "no such cursor")
        } else {
            Body::Result(Position {
                message_id: Some(Id {
                    kind: Kind::MsgChunk.into(),
                    height: CURSOR_HEIGHT,
                    shard_id: CURSOR_SHARD_ID,
                }),
            })
        };

        Ok(Response::new(GetCursorPositionResponse {
            response: Some(response),
        }))
    }
}
