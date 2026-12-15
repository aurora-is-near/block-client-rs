//! In-process mock of the block service for the end-to-end tests.
//!
//! The mock follows the behavior of the real service (`block-storage`) where the client depends on
//! it: the `x-reqid` header of the streaming calls, the gRPC statuses the calls end with, and
//! the numbering of the writes.

// Every test file uses its own part of the module.
#![allow(dead_code)]

use std::collections::HashMap;
use std::future::Future;
use std::io::Write as _;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use block_client_rs::Config;
use block_client_rs::proto::block_message::{Compression, Format, Id, Kind, Payload};
use block_client_rs::proto::blocks_provider_server::{BlocksProvider, BlocksProviderServer};
use block_client_rs::proto::blocks_writer_server::{BlocksWriter, BlocksWriterServer};
use block_client_rs::proto::cursor_provider_server::{CursorProvider, CursorProviderServer};
use block_client_rs::proto::get_block_message_response::error::Kind as MessageErrorKind;
use block_client_rs::proto::get_cursor_position_response::error::Kind as CursorErrorKind;
use block_client_rs::proto::list_block_streams_response::error::Kind as ListErrorKind;
use block_client_rs::proto::receive_blocks_request::{CatchupPolicy, StartPolicy, StopPolicy};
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
use minicbor::Encoder;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt as _};
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status, Streaming};

pub const TOKEN: &str = "secret-token";
/// Two consecutive messages starting from the requested ID, then the stream is finished.
pub const STREAM_NAME: &str = "test_stream";
pub const STREAM_ORIGIN: &str = "test-origin";
/// A message with the values which aren't known to the client. A request for a single message of
/// the stream gets this message as well.
pub const FUTURE_STREAM_NAME: &str = "future_stream";
/// The stream of `STREAM_NAME` with NEAR blocks: the payloads are the ones of `near_payload`.
pub const NEAR_STREAM_NAME: &str = "near_stream";
/// The stream of `STREAM_NAME` where the messages with odd heights have the format
/// `PAYLOAD_NEAR_BLOCK_V4`.
pub const MIXED_STREAM_NAME: &str = "mixed_stream";
/// A message, then the stream is closed without being finished. The service lists the stream
/// with the state of `STREAM_NAME`.
pub const UNFINISHED_STREAM_NAME: &str = "unfinished_stream";
/// A message, then the gRPC status `UNAVAILABLE`. The service lists the stream with the state of
/// `STREAM_NAME`.
pub const FAILING_STREAM_NAME: &str = "failing_stream";
/// The whole blocks with the heights from `SPARSE_EARLIEST_HEIGHT` to `SPARSE_LATEST_HEIGHT`,
/// except `SPARSE_ABSENT_HEIGHT`. A stream of them follows the start and stop targets of
/// a request, and the requests for single messages tell why there is no message with a height.
pub const SPARSE_STREAM_NAME: &str = "sparse_stream";
pub const SPARSE_EARLIEST_HEIGHT: u64 = 10;
pub const SPARSE_LATEST_HEIGHT: u64 = 20;
pub const SPARSE_ABSENT_HEIGHT: u64 = 15;
/// The stream of `SPARSE_STREAM_NAME` which exists with two origins: `STREAM_ORIGIN` and
/// `OTHER_STREAM_ORIGIN`.
pub const TWIN_STREAM_NAME: &str = "twin_stream";
pub const OTHER_STREAM_ORIGIN: &str = "other-origin";
/// A stream without messages. As the real service does, the mock answers a request for a single
/// message of it with `NOT_FOUND`. A stream of its messages is closed at once without being
/// finished: the real service would wait for the first message.
pub const EMPTY_STREAM_NAME: &str = "empty_stream";
/// The stream of `SPARSE_STREAM_NAME` which loses its earliest message right after the service
/// has listed it for the first time: a stream of its messages starts above
/// `SPARSE_EARLIEST_HEIGHT`, and the next lists report that.
pub const SHRUNK_STREAM_NAME: &str = "shrunk_stream";
/// A stream which loses its only message, the one of `EXPIRED_HEIGHT`, right after the service
/// has listed it for the first time: the next lists report no messages. As the real service
/// does, the mock keeps a stream of its messages open and sends nothing.
pub const EXPIRED_STREAM_NAME: &str = "expired_stream";
pub const EXPIRED_HEIGHT: u64 = 42;
/// The stream of `STREAM_NAME` which is kept open, but nothing is sent.
pub const SILENT_STREAM_NAME: &str = "silent_stream";
/// The stream of `STREAM_NAME` which is kept open after its first message, but nothing else is
/// sent.
pub const STALLED_STREAM_NAME: &str = "stalled_stream";
/// The stream of `STALLED_STREAM_NAME` which loses all its messages right after the service has
/// listed it for the first time: the next lists report no messages.
pub const CUT_STREAM_NAME: &str = "cut_stream";
/// The stream of `STREAM_NAME` where the second message is sent `SLOW_STREAM_DELAY` after
/// the first one, as a large block is on a slow connection.
pub const SLOW_STREAM_NAME: &str = "slow_stream";
/// The stream of `STREAM_NAME` which has no message with the height between its two messages,
/// and whose second message isn't sent in its time: it's sent when the service is asked for its
/// streams again, before that request is answered. So the message is on its way while
/// the request is being made, whatever the delays are.
///
/// The client may still get the answer first: the message and the answer are sent in different
/// HTTP/2 streams, which are delivered in any order. The mock can't tell what the client has
/// read, so the tests with the streams of this kind must not depend on that order.
pub const HELD_SPARSE_STREAM_NAME: &str = "held_sparse_stream";
/// The stream of `HELD_SPARSE_STREAM_NAME` which has only its first message, and which is
/// finished in the same way: when the service is asked for its streams again, before that
/// request is answered.
pub const HELD_END_STREAM_NAME: &str = "held_end_stream";
/// The stream of `HELD_SPARSE_STREAM_NAME` whose second message is sent
/// `ANSWERED_STREAM_DELAY` after that request is answered, as a block which was sent before
/// the service has been asked, but comes later than the answer.
pub const ANSWERED_SPARSE_STREAM_NAME: &str = "answered_sparse_stream";
pub const ANSWERED_STREAM_DELAY: Duration = Duration::from_millis(50);
/// The stream of `STREAM_NAME` which the service opens in `SLOW_OPEN_DELAY`, and whose first
/// message is sent as long after that.
pub const SLOW_OPEN_STREAM_NAME: &str = "slow_open_stream";
pub const SLOW_OPEN_DELAY: Duration = Duration::from_millis(500);
/// The stream of `STREAM_NAME` which has no message with the start target of a request: it sends
/// the two messages above the target, `AFTER_GAP_STREAM_DELAY` after each other, and is finished
/// after the same time.
pub const AFTER_GAP_STREAM_NAME: &str = "after_gap_stream";
pub const AFTER_GAP_STREAM_DELAY: Duration = Duration::from_millis(50);
/// The stream of `AFTER_GAP_STREAM_NAME` which fails with the gRPC status `UNAVAILABLE`
/// `SLOW_STREAM_DELAY` after its first message, as a lost connection does.
pub const BROKEN_AFTER_GAP_STREAM_NAME: &str = "broken_after_gap_stream";
pub const SLOW_STREAM_DELAY: Duration = Duration::from_millis(500);
/// An empty response, a message, then the gRPC status `UNAVAILABLE`. The service lists the stream
/// with the state of `STREAM_NAME`.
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

/// How long a test waits for what it expects to happen.
pub const TIMEOUT: Duration = Duration::from_secs(5);

type BlocksResult = Result<ReceiveBlocksResponse, Status>;

/// Address of the mock and the requests it has received.
pub struct MockService {
    pub addr: SocketAddr,
    /// What the service answers when its streams are listed not for the first time.
    pub later_lists: Arc<LaterLists>,
    /// Requests for streams of blocks.
    pub requested: mpsc::UnboundedReceiver<ReceiveBlocksRequest>,
    /// Write requests.
    pub written: mpsc::UnboundedReceiver<WriteMessage>,
}

/// What the mock answers when its streams are listed not for the first time: a test changes
/// the service after a range of blocks has been checked against the first list.
#[derive(Default)]
pub struct LaterLists(Mutex<LaterListsState>);

/// The responses of the streams which are held until the streams of the service are listed
/// again: every one is waited for by the task of its stream.
#[derive(Default)]
struct Held(Mutex<Vec<oneshot::Sender<Sent>>>);

/// Tells that a held response is sent.
type Sent = oneshot::Sender<()>;

impl Held {
    /// Waits until the streams of the service are listed again. Returns what tells that request
    /// that the held response is sent, or `None` if the service is gone.
    async fn listed(&self) -> Option<Sent> {
        let (hold, released) = oneshot::channel();

        self.0.lock().unwrap().push(hold);
        released.await.ok()
    }

    /// Lets the held responses go and waits until every one of them is sent.
    async fn release(&self) {
        let held = std::mem::take(&mut *self.0.lock().unwrap());

        for hold in held {
            let (sent, is_sent) = oneshot::channel();

            // The client of a stream may be gone: its response isn't waited for then.
            if hold.send(sent).is_ok() {
                let _ = is_sent.await;
            }
        }
    }
}

/// When a response of a stream with timed responses is sent.
#[derive(Clone, Copy)]
enum Wait {
    /// The time after the previous response.
    Time(Duration),
    /// When the streams of the service are listed again, before that request is answered.
    LaterList,
    /// `ANSWERED_STREAM_DELAY` after the streams of the service are listed again: the request
    /// isn't held, so it's answered before.
    AfterLaterList,
}

#[derive(Default, Clone)]
struct LaterListsState {
    /// How many requests fail with the gRPC status `UNAVAILABLE`.
    unavailable: usize,
    /// How many requests are answered after the delay.
    delayed: usize,
    delay: Duration,
    /// The heights of the earliest and the latest messages of the streams with the names.
    heights: HashMap<String, (u64, u64)>,
}

impl LaterLists {
    /// All the requests fail.
    pub fn fail(&self) {
        self.0.lock().unwrap().unavailable = usize::MAX;
    }

    /// The next request fails.
    pub fn fail_once(&self) {
        self.0.lock().unwrap().unavailable = 1;
    }

    /// All the requests are answered after the delay.
    pub fn delay(&self, delay: Duration) {
        let mut state = self.0.lock().unwrap();

        (state.delayed, state.delay) = (usize::MAX, delay);
    }

    /// The next request is answered after the delay.
    pub fn delay_once(&self, delay: Duration) {
        let mut state = self.0.lock().unwrap();

        (state.delayed, state.delay) = (1, delay);
    }

    pub fn set_heights(&self, stream_name: &str, earliest: u64, latest: u64) {
        let mut state = self.0.lock().unwrap();

        state
            .heights
            .insert(stream_name.to_owned(), (earliest, latest));
    }
}

/// Starts the mock of the block service on a free local port.
pub fn spawn_service() -> MockService {
    let incoming = TcpIncoming::bind(([127, 0, 0, 1], 0).into()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let later_lists = Arc::new(LaterLists::default());
    let (requested_sender, requested) = mpsc::unbounded_channel();
    let (written_sender, written) = mpsc::unbounded_channel();

    tokio::spawn(
        Server::builder()
            .add_service(BlocksProviderServer::new(MockProvider {
                requested: requested_sender,
                listed: AtomicUsize::new(0),
                later_lists: Arc::clone(&later_lists),
                held: Arc::default(),
            }))
            .add_service(BlocksWriterServer::new(MockWriter {
                written: written_sender,
            }))
            .add_service(CursorProviderServer::new(MockCursors))
            .serve_with_incoming(incoming),
    );

    MockService {
        addr,
        later_lists,
        requested,
        written,
    }
}

pub fn config(addr: SocketAddr, token: &str) -> Config {
    Config::new(format!("http://{addr}"), token)
}

/// The payload of the Aurora block with the height: a message of the Borealis bus, which is
/// a version byte, the envelope of the message and the block as a CBOR map. The block is
/// `block_json` in JSON.
pub fn payload(height: u64) -> Vec<u8> {
    let mut encoder = bus_message(0x3000, height);

    encoder
        .map(3)
        .and_then(|encoder| encoder.str("hash")?.str(&hash(height)))
        .and_then(|encoder| {
            encoder
                .str("parent_hash")?
                .str(&hash(height.saturating_sub(1)))
        })
        .and_then(|encoder| encoder.str("height")?.u64(height))
        .unwrap();

    encoder.into_writer()
}

/// The Aurora block of `payload` as JSON.
pub fn block_json(height: u64) -> String {
    format!(
        r#"{{"hash":"{}","parent_hash":"{}","height":{height}}}"#,
        hash(height),
        hash(height.saturating_sub(1))
    )
}

/// The payload of the NEAR block with the height: a message of the Borealis bus, which is
/// a version byte, the envelope of the message and a byte string with `near_block_json`
/// compressed to an LZ4 frame.
pub fn near_payload(height: u64) -> Vec<u8> {
    let mut frame = lz4::EncoderBuilder::new().build(Vec::new()).unwrap();

    frame.write_all(near_block_json(height).as_bytes()).unwrap();

    let (frame, result) = frame.finish();
    result.unwrap();

    let mut encoder = bus_message(0x2000, height);

    encoder.bytes(&frame).unwrap();
    encoder.into_writer()
}

/// The JSON of the NEAR block of `near_payload`, as its producer has written it.
pub fn near_block_json(height: u64) -> String {
    format!(r#"{{"block":{{"header":{{"height":{height}}}}},"shards":[]}}"#)
}

fn hash(height: u64) -> String {
    format!("hash_{height}")
}

/// Starts a message of the Borealis bus: the version and the envelope of the event.
fn bus_message(event_type: u16, sequential_id: u64) -> Encoder<Vec<u8>> {
    let mut encoder = Encoder::new(vec![1]);
    let (seconds, milliseconds, unique_id) = (0, 0, [0; 16]);

    encoder
        .array(5)
        .and_then(|encoder| encoder.u16(event_type)?.u64(sequential_id))
        .and_then(|encoder| encoder.u32(seconds)?.u16(milliseconds)?.bytes(&unique_id))
        .unwrap();

    encoder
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
    /// How many times the streams have been listed.
    listed: AtomicUsize,
    later_lists: Arc<LaterLists>,
    /// The responses of the streams which wait for the streams to be listed again.
    held: Arc<Held>,
}

#[tonic::async_trait]
impl BlocksProvider for MockProvider {
    async fn list_block_streams(
        &self,
        request: Request<ListBlockStreamsRequest>,
    ) -> Result<Response<ListBlockStreamsResponse>, Status> {
        use list_block_streams_response::{Error, Response as Body, Result as Streams};

        let response = if is_authorized(&request) {
            let first_list = self.listed.fetch_add(1, Ordering::Relaxed) == 0;
            let mut streams = streams(first_list);

            if !first_list {
                // The responses which wait for this request are sent before anything else is
                // done with it, so they are sent before the answer. The client may get them
                // after it.
                self.held.release().await;

                let (later, unavailable, delayed) = {
                    let mut later = self.later_lists.0.lock().unwrap();
                    let unavailable = later.unavailable > 0;
                    let delayed = later.delayed > 0;

                    later.unavailable = later.unavailable.saturating_sub(1);
                    later.delayed = later.delayed.saturating_sub(1);
                    (later.clone(), unavailable, delayed)
                };

                if delayed {
                    tokio::time::sleep(later.delay).await;
                }

                if unavailable {
                    return Err(Status::unavailable("backend is down"));
                }

                for stream in &mut streams {
                    if let Some((earliest, latest)) = later.heights.get(&stream.name) {
                        stream.state = Some(BlockStreamState {
                            earliest_message: Some(whole(*earliest)),
                            latest_message: Some(whole(*latest)),
                        });
                    }
                }
            }

            Body::Result(Streams { streams })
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
        } else if request.stream_name == SPARSE_STREAM_NAME {
            match sparse_message_error(id.height) {
                Some((kind, description)) => error(kind, description),
                None => Body::Result(Message {
                    message: Some(block(id, request.delivery_settings.as_ref(), None)),
                }),
            }
        } else if request.stream_name == EMPTY_STREAM_NAME {
            error(MessageErrorKind::NotFound, "no message with this height")
        } else if request.stream_name == FUTURE_STREAM_NAME {
            Body::Result(Message {
                message: Some(future_message()),
            })
        } else if request.stream_name == NEAR_STREAM_NAME {
            Body::Result(Message {
                message: Some(near_block(id)),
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

    type ReceiveBlocksStream = Pin<Box<dyn Stream<Item = BlocksResult> + Send>>;

    async fn receive_blocks(
        &self,
        request: Request<ReceiveBlocksRequest>,
    ) -> Result<Response<Self::ReceiveBlocksStream>, Status> {
        let authorized = is_authorized(&request);
        let request = request.into_inner();
        let start = request.start_target.unwrap_or_default();

        let timed = timed_responses(&request.stream_name, start.height);

        if authorized && request.stream_name == SLOW_OPEN_STREAM_NAME {
            // A client which doesn't wait that long cancels the request: the test doesn't get it.
            tokio::time::sleep(SLOW_OPEN_DELAY).await;
        }

        if authorized && !timed.is_empty() {
            let (responses, stream) = mpsc::channel(1);

            tokio::spawn(send_timed(timed, responses, Arc::clone(&self.held)));

            // The test may not be interested in the requests.
            let _ = self.requested.send(request);

            return Ok(streaming_response(Box::pin(ReceiverStream::new(stream))));
        }

        let responses = if authorized {
            match request.stream_name.as_str() {
                STREAM_NAME => blocks_for(&request),
                MIXED_STREAM_NAME => [start.height, start.height + 1]
                    .into_iter()
                    .map(|height| {
                        let content = BlockMessageDeliverySettings {
                            require_format: (height % 2 == 1)
                                .then_some(Format::PayloadNearBlockV4.into()),
                            ..BlockMessageDeliverySettings::default()
                        };

                        Ok(message(block(whole(height), Some(&content), None), false))
                    })
                    .chain([Ok(done())])
                    .collect(),
                NEAR_STREAM_NAME => vec![
                    Ok(message(near_block(start), false)),
                    Ok(message(
                        near_block(Id {
                            height: start.height + 1,
                            ..start
                        }),
                        false,
                    )),
                    Ok(done()),
                ],
                FUTURE_STREAM_NAME => vec![Ok(message(future_message(), false)), Ok(done())],
                UNFINISHED_STREAM_NAME | STALLED_STREAM_NAME | CUT_STREAM_NAME => {
                    vec![Ok(message(block(start, None, None), false))]
                }
                FAILING_STREAM_NAME => vec![
                    Ok(message(block(start, None, None), false)),
                    Err(Status::unavailable("backend is down")),
                ],
                SPARSE_STREAM_NAME | TWIN_STREAM_NAME => {
                    sparse_blocks_for(&request, SPARSE_EARLIEST_HEIGHT)
                }
                SHRUNK_STREAM_NAME => sparse_blocks_for(&request, SPARSE_EARLIEST_HEIGHT + 1),
                EMPTY_STREAM_NAME | EXPIRED_STREAM_NAME | SILENT_STREAM_NAME => vec![],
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

        let responses = tokio_stream::iter(responses);
        // The streams which wait for the messages that never come.
        let stays_open = [
            EXPIRED_STREAM_NAME,
            SILENT_STREAM_NAME,
            STALLED_STREAM_NAME,
            CUT_STREAM_NAME,
        ]
        .contains(&request.stream_name.as_str());

        // The test may not be interested in the requests.
        let _ = self.requested.send(request);

        Ok(streaming_response(if stays_open {
            Box::pin(responses.chain(tokio_stream::pending()))
        } else {
            Box::pin(responses)
        }))
    }
}

/// Sends the responses of a stream in their time, each after its wait, until the client is gone.
/// The channel of the responses has to have room for one response.
async fn send_timed(
    timed: Vec<(Wait, BlocksResult)>,
    responses: mpsc::Sender<BlocksResult>,
    held: Arc<Held>,
) {
    for (wait, response) in timed {
        let sent = match wait {
            Wait::Time(delay) => {
                tokio::time::sleep(delay).await;
                None
            }
            Wait::LaterList => match held.listed().await {
                Some(sent) => Some(sent),
                None => return,
            },
            Wait::AfterLaterList => {
                let Some(sent) = held.listed().await else {
                    return;
                };

                // The request is answered while the response waits for its time.
                let _ = sent.send(());
                tokio::time::sleep(ANSWERED_STREAM_DELAY).await;
                None
            }
        };

        if responses.send(response).await.is_err() {
            return;
        }

        if let Some(sent) = sent {
            // There is room in the channel again when the stream has taken the response to
            // send it to the client. The client hasn't got it yet.
            if responses.reserve().await.is_err() {
                return;
            }

            let _ = sent.send(());
        }
    }
}

/// The responses of the streams whose messages are sent in their time, each after its wait.
/// The other streams have no such responses.
fn timed_responses(stream_name: &str, start: u64) -> Vec<(Wait, BlocksResult)> {
    let after = |step: u64| message(block(whole(start + step), None, None), false);
    let at_once = Wait::Time(Duration::ZERO);
    let slow = Wait::Time(SLOW_STREAM_DELAY);
    let after_gap = Wait::Time(AFTER_GAP_STREAM_DELAY);

    match stream_name {
        SLOW_STREAM_NAME => vec![
            (at_once, Ok(after(0))),
            (slow, Ok(after(1))),
            (at_once, Ok(done())),
        ],
        HELD_SPARSE_STREAM_NAME => vec![
            (at_once, Ok(after(0))),
            (Wait::LaterList, Ok(after(2))),
            (at_once, Ok(done())),
        ],
        HELD_END_STREAM_NAME => vec![(at_once, Ok(after(0))), (Wait::LaterList, Ok(done()))],
        SLOW_OPEN_STREAM_NAME => vec![
            (Wait::Time(SLOW_OPEN_DELAY), Ok(after(0))),
            (at_once, Ok(after(1))),
            (at_once, Ok(done())),
        ],
        ANSWERED_SPARSE_STREAM_NAME => vec![
            (at_once, Ok(after(0))),
            (Wait::AfterLaterList, Ok(after(2))),
            (at_once, Ok(done())),
        ],
        AFTER_GAP_STREAM_NAME => vec![
            (at_once, Ok(after(1))),
            (after_gap, Ok(after(2))),
            (after_gap, Ok(done())),
        ],
        BROKEN_AFTER_GAP_STREAM_NAME => vec![
            (at_once, Ok(after(1))),
            (slow, Err(Status::unavailable("backend is down"))),
        ],
        _ => vec![],
    }
}

/// The streams the mock lists. The second one has the values which aren't known to the client
/// and no state. The streams after it are the ones the ranges of blocks are fetched from, see
/// the constants with their names.
pub fn streams(first_list: bool) -> Vec<BlockStreamInfo> {
    let stream = |name: &str, origin: &str, heights: Option<(u64, u64)>| BlockStreamInfo {
        name: name.to_string(),
        origin: origin.to_string(),
        description: "blocks for the tests".to_string(),
        format: Format::PayloadAuroraBlockV2.into(),
        state: Some(BlockStreamState {
            earliest_message: heights.map(|(earliest, _)| whole(earliest)),
            latest_message: heights.map(|(_, latest)| whole(latest)),
        }),
    };
    let all = Some((1, MISSING_MESSAGE_HEIGHT - 1));
    let sparse = Some((SPARSE_EARLIEST_HEIGHT, SPARSE_LATEST_HEIGHT));
    let shrunk_earliest = SPARSE_EARLIEST_HEIGHT + u64::from(!first_list);
    let expired = first_list.then_some((EXPIRED_HEIGHT, EXPIRED_HEIGHT));

    vec![
        stream(STREAM_NAME, STREAM_ORIGIN, all),
        BlockStreamInfo {
            name: FUTURE_STREAM_NAME.to_string(),
            origin: String::new(),
            description: String::new(),
            format: 200,
            state: None,
        },
        stream(NEAR_STREAM_NAME, STREAM_ORIGIN, all),
        stream(MIXED_STREAM_NAME, STREAM_ORIGIN, all),
        stream(UNFINISHED_STREAM_NAME, STREAM_ORIGIN, all),
        stream(FAILING_STREAM_NAME, STREAM_ORIGIN, all),
        stream(BROKEN_STREAM_NAME, STREAM_ORIGIN, all),
        stream(SPARSE_STREAM_NAME, STREAM_ORIGIN, sparse),
        stream(TWIN_STREAM_NAME, STREAM_ORIGIN, sparse),
        stream(TWIN_STREAM_NAME, OTHER_STREAM_ORIGIN, sparse),
        stream(EMPTY_STREAM_NAME, STREAM_ORIGIN, None),
        stream(
            SHRUNK_STREAM_NAME,
            STREAM_ORIGIN,
            Some((shrunk_earliest, SPARSE_LATEST_HEIGHT)),
        ),
        stream(EXPIRED_STREAM_NAME, STREAM_ORIGIN, expired),
        stream(SILENT_STREAM_NAME, STREAM_ORIGIN, all),
        stream(STALLED_STREAM_NAME, STREAM_ORIGIN, all),
        stream(CUT_STREAM_NAME, STREAM_ORIGIN, all.filter(|_| first_list)),
        stream(SLOW_STREAM_NAME, STREAM_ORIGIN, all),
        stream(HELD_SPARSE_STREAM_NAME, STREAM_ORIGIN, all),
        stream(HELD_END_STREAM_NAME, STREAM_ORIGIN, all),
        stream(ANSWERED_SPARSE_STREAM_NAME, STREAM_ORIGIN, all),
        stream(SLOW_OPEN_STREAM_NAME, STREAM_ORIGIN, all),
        stream(AFTER_GAP_STREAM_NAME, STREAM_ORIGIN, all),
        stream(BROKEN_AFTER_GAP_STREAM_NAME, STREAM_ORIGIN, all),
    ]
}

/// ID of the whole block with the height.
fn whole(height: u64) -> Id {
    Id {
        kind: Kind::MsgWhole.into(),
        height,
        shard_id: 0,
    }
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

/// Why `SPARSE_STREAM_NAME` has no message with the height, if it hasn't.
fn sparse_message_error(height: u64) -> Option<(MessageErrorKind, &'static str)> {
    if height < SPARSE_EARLIEST_HEIGHT {
        Some((MessageErrorKind::LowId, "below the earliest message"))
    } else if height > SPARSE_LATEST_HEIGHT {
        Some((MessageErrorKind::HighId, "no such message yet"))
    } else if height == SPARSE_ABSENT_HEIGHT {
        Some((MessageErrorKind::NotFound, "no message with this height"))
    } else {
        None
    }
}

/// The messages of `SPARSE_STREAM_NAME` from the closest one to the start target of the request
/// to the stop target, both included, then the stream is finished. Without the targets these are
/// all the messages of the stream. The messages below `earliest` aren't available anymore.
fn sparse_blocks_for(request: &ReceiveBlocksRequest, earliest: u64) -> Vec<BlocksResult> {
    let start = match request.start_policy() {
        StartPolicy::StartOnClosestToTarget => request.start_target.unwrap_or_default().height,
        _ => earliest,
    };
    let stop = match request.stop_policy() {
        StopPolicy::StopAfterTarget => request.stop_target.unwrap_or_default().height,
        _ => SPARSE_LATEST_HEIGHT,
    };

    (start.max(earliest)..=stop.min(SPARSE_LATEST_HEIGHT))
        .filter(|height| *height != SPARSE_ABSENT_HEIGHT)
        .map(|height| Ok(message(block(whole(height), None, None), false)))
        .chain([Ok(done())])
        .collect()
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

/// The message of `NEAR_STREAM_NAME` with the ID.
fn near_block(id: Id) -> BlockMessage {
    BlockMessage {
        id: Some(id),
        format: Format::PayloadNearBlockV2.into(),
        compression: Compression::None.into(),
        payload: Some(Payload::RawPayload(near_payload(id.height))),
        zstd_dict_sha3_hash: None,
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
