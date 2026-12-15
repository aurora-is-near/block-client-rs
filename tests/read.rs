//! End-to-end tests of reading blocks against the mock of the block service.

mod common;

use std::time::Duration;

use block_client_rs::proto::block_message::{Compression, Format, Id, Kind};
use block_client_rs::proto::block_stream_filter::{
    HeadersFilter, ShardList, ShardsFilter as ProtoShardsFilter,
};
use block_client_rs::proto::get_block_message_response::error::Kind as MessageErrorKind;
use block_client_rs::proto::list_block_streams_response::error::Kind as ListErrorKind;
use block_client_rs::proto::receive_blocks_request as proto_request;
use block_client_rs::proto::receive_blocks_response::error::Kind as ErrorKind;
use block_client_rs::proto::{
    BlockMessageDeliverySettings, BlockStreamDeliverySettings, BlockStreamFilter,
    ReceiveBlocksRequest,
};
use block_client_rs::{
    BlockMessage, BlockMessageId, BlockMessageKind, BlockMessageRequest, BlockPayloadCompression,
    BlockPayloadFormat, BlockReader, BlockStreamInfo, BlockStreamState, BlocksRequest,
    BlocksStream, CatchupPolicy, Config, DeliverySettings, Error, ServiceErrorKind, ShardsFilter,
    StartPolicy, StopPolicy, StreamDeliverySettings, StreamFilter,
};
use common::{
    AFTER_GAP_STREAM_NAME, ANSWERED_SPARSE_STREAM_NAME, BROKEN_AFTER_GAP_STREAM_NAME,
    BROKEN_STREAM_NAME, CUT_STREAM_NAME, DONE_DESCRIPTION, EMPTY_STREAM_NAME, EXPIRED_STREAM_NAME,
    FAILING_STREAM_NAME, FUTURE_STREAM_NAME, HELD_END_STREAM_NAME, HELD_SPARSE_STREAM_NAME,
    MISSING_MESSAGE_HEIGHT, MIXED_STREAM_NAME, NEAR_STREAM_NAME, NO_ID_STREAM_NAME,
    OTHER_STREAM_ORIGIN, REQUEST_ID, SHRUNK_STREAM_NAME, SILENT_STREAM_NAME, SLOW_OPEN_STREAM_NAME,
    SLOW_STREAM_NAME, SPARSE_STREAM_NAME, STALLED_STREAM_NAME, STREAM_NAME, STREAM_ORIGIN, TOKEN,
    TWIN_STREAM_NAME, UNFINISHED_STREAM_NAME, ZSTD_DICT, ZSTD_DICT_HASH, config, in_time, payload,
    spawn_service,
};
use tokio_stream::StreamExt as _;

fn request_from(id: BlockMessageId) -> BlocksRequest {
    BlocksRequest::new(STREAM_NAME).with_start_policy(StartPolicy::StartExactlyOnTarget(id))
}

/// Opens a stream of the mock which is started for the test.
async fn open(token: &str, request: BlocksRequest) -> BlocksStream {
    let service = spawn_service();

    BlockReader::new(&config(service.addr, token))
        .unwrap()
        .get_block_stream(request)
        .await
        .unwrap()
}

/// The message the mock serves for the ID if the request doesn't allow compression.
fn block(id: BlockMessageId) -> BlockMessage {
    BlockMessage::new(id, Format::PayloadAuroraBlockV2, payload(id.height))
}

async fn next_block(blocks: &mut BlocksStream) -> BlockMessage {
    in_time(blocks.next())
        .await
        .expect("the stream isn't over")
        .expect("the message is received")
}

#[tokio::test]
async fn reads_blocks_until_the_service_finishes_the_stream() {
    let mut blocks = open(TOKEN, request_from(BlockMessageId::whole(42))).await;

    // The service assigns an ID to the request, which helps to find it in the logs of the service.
    assert_eq!(blocks.request_id(), Some(REQUEST_ID));
    assert_eq!(blocks.done_description(), None);

    for height in [42, 43] {
        assert_eq!(
            next_block(&mut blocks).await,
            block(BlockMessageId::whole(height))
        );
    }

    // The end of the stream isn't an error.
    assert!(in_time(blocks.next()).await.is_none());
    assert_eq!(blocks.done_description(), Some(DONE_DESCRIPTION));

    // The stream stays over.
    assert!(in_time(blocks.next()).await.is_none());
}

#[tokio::test]
async fn stream_closed_without_being_finished_has_no_description() {
    let mut blocks = open(TOKEN, BlocksRequest::new(UNFINISHED_STREAM_NAME)).await;

    assert_eq!(next_block(&mut blocks).await.id.height, 0);
    assert!(in_time(blocks.next()).await.is_none());
    assert_eq!(blocks.done_description(), None);
}

#[tokio::test]
async fn stream_can_be_used_with_stream_combinators() {
    let blocks = open(TOKEN, request_from(BlockMessageId::whole(42))).await;
    let heights: Result<Vec<u64>, Error> = in_time(
        blocks
            .map(|message| message.map(|message| message.id.height))
            .collect(),
    )
    .await;

    assert_eq!(heights.unwrap(), [42, 43]);
}

#[tokio::test]
async fn reader_opens_streams_concurrently() {
    let service = spawn_service();
    let reader = BlockReader::new(&config(service.addr, TOKEN)).unwrap();
    let clone = reader.clone();
    let (first, second) = tokio::join!(
        reader.get_block_stream(request_from(BlockMessageId::whole(1))),
        clone.get_block_stream(request_from(BlockMessageId::whole(100))),
    );
    let (mut first, mut second) = (first.unwrap(), second.unwrap());

    assert_eq!(next_block(&mut second).await.id.height, 100);
    assert_eq!(next_block(&mut first).await.id.height, 1);
}

#[tokio::test]
async fn message_id_is_passed_in_both_directions() {
    let start = BlockMessageId::new(Kind::MsgChunk, 10, 3);
    let mut blocks = open(TOKEN, request_from(start)).await;

    for height in [10, 11] {
        assert_eq!(
            next_block(&mut blocks).await,
            block(BlockMessageId::new(Kind::MsgChunk, height, 3))
        );
    }
}

#[tokio::test]
async fn values_unknown_to_the_client_are_passed_as_they_are() {
    let mut blocks = open(TOKEN, BlocksRequest::new(FUTURE_STREAM_NAME)).await;
    let message = next_block(&mut blocks).await;

    assert_eq!(
        message,
        BlockMessage {
            id: BlockMessageId::new(BlockMessageKind::from_i32(100), 1, 2),
            format: BlockPayloadFormat::from_i32(200),
            compression: BlockPayloadCompression::from_i32(300),
            zstd_dict_sha3_hash: None,
            payload: payload(1),
        }
    );
    assert_eq!(message.id.kind.known(), None);
    assert_eq!(message.format.known(), None);
    assert_eq!(message.compression.known(), None);
}

#[tokio::test]
async fn compression_of_the_payloads_is_reported_to_the_caller() {
    let request = request_from(BlockMessageId::whole(7))
        .with_delivery_settings(DeliverySettings::new().with_allow_compression(Compression::Zstd));
    let mut blocks = open(TOKEN, request).await;
    let message = next_block(&mut blocks).await;

    assert_eq!(message.compression, Compression::Zstd);
    assert_eq!(message.zstd_dict_sha3_hash, None);
    // The client doesn't touch the payload.
    assert_eq!(message.payload, payload(7));
}

#[tokio::test]
async fn zstd_dictionaries_are_kept_for_the_caller() {
    let request = request_from(BlockMessageId::whole(7)).with_delivery_settings(
        DeliverySettings::new().with_allow_compression(Compression::ZstdWithDicts),
    );
    let mut blocks = open(TOKEN, request).await;

    assert_eq!(blocks.zstd_dict(ZSTD_DICT_HASH), None);

    // The dictionary is sent before the message, but it isn't an item of the stream.
    let message = next_block(&mut blocks).await;

    assert_eq!(message.id, BlockMessageId::whole(7));
    assert_eq!(message.compression, Compression::ZstdWithDicts);
    assert_eq!(message.zstd_dict_sha3_hash, Some(ZSTD_DICT_HASH));
    assert_eq!(blocks.zstd_dict(ZSTD_DICT_HASH), Some(ZSTD_DICT));
    assert_eq!(blocks.zstd_dict(ZSTD_DICT_HASH + 1), None);
}

#[tokio::test]
async fn error_of_the_service_has_its_kind() {
    let mut denied = open("wrong-token", request_from(BlockMessageId::whole(1))).await;

    let Some(Err(Error::Service { kind, description })) = in_time(denied.next()).await else {
        panic!("an error of the service is expected");
    };
    assert_eq!(kind, ErrorKind::AccessDenied);
    assert_eq!(description, "invalid token");

    // The service also ends such a call with a status, which is the last item of the stream.
    let Some(Err(Error::Status(status))) = in_time(denied.next()).await else {
        panic!("a status is expected");
    };
    assert_eq!(status.code(), tonic::Code::Unauthenticated);

    assert!(in_time(denied.next()).await.is_none());
    assert_eq!(denied.done_description(), None);

    // The default name of a stream doesn't exist: the client doesn't know any streams.
    let mut missing = open(TOKEN, BlocksRequest::new("")).await;

    let Some(Err(Error::Service { kind, .. })) = in_time(missing.next()).await else {
        panic!("an error of the service is expected");
    };
    assert_eq!(kind, ErrorKind::StreamNotFound);

    // The service closes the stream after such an error without a status.
    assert!(in_time(missing.next()).await.is_none());
}

#[tokio::test]
async fn status_ends_the_stream_but_an_invalid_response_does_not() {
    let mut blocks = open(TOKEN, BlocksRequest::new(BROKEN_STREAM_NAME)).await;

    assert!(matches!(
        in_time(blocks.next()).await,
        Some(Err(Error::InvalidResponse(_)))
    ));
    assert_eq!(next_block(&mut blocks).await.id.height, 0);

    let Some(Err(Error::Status(status))) = in_time(blocks.next()).await else {
        panic!("a status is expected");
    };
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert_eq!(status.message(), "backend is down");

    assert!(in_time(blocks.next()).await.is_none());
}

/// An ID isn't made up for a message which has none: it would be the ID of the whole block of
/// height 0, and a caller which forwards the messages would write it to another stream.
#[tokio::test]
async fn message_without_an_id_is_an_invalid_response() {
    let mut blocks = open(TOKEN, BlocksRequest::new(NO_ID_STREAM_NAME)).await;

    assert!(matches!(
        in_time(blocks.next()).await,
        Some(Err(Error::InvalidResponse(_)))
    ));
    // The same ID is a valid one if the service has sent it.
    assert_eq!(
        next_block(&mut blocks).await,
        block(BlockMessageId::whole(0))
    );
    assert!(in_time(blocks.next()).await.is_none());
    assert_eq!(blocks.done_description(), Some(DONE_DESCRIPTION));
}

#[tokio::test]
async fn single_message_without_an_id_is_an_invalid_response() {
    let service = spawn_service();
    let reader = BlockReader::new(&config(service.addr, TOKEN)).unwrap();
    let zero = BlockMessageId::whole(0);

    assert!(matches!(
        reader
            .get_block_message(BlockMessageRequest::new(NO_ID_STREAM_NAME, zero))
            .await,
        Err(Error::InvalidResponse(_))
    ));
    // The same ID is a valid one if the service has sent it.
    assert_eq!(
        reader
            .get_block_message(BlockMessageRequest::new(STREAM_NAME, zero))
            .await
            .unwrap(),
        block(zero)
    );
}

#[tokio::test]
async fn unavailable_service_is_reported_as_a_status() {
    // Nothing listens on the port after the listener is dropped.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let reader = BlockReader::new(&config(addr, TOKEN)).unwrap();
    let result = in_time(reader.get_block_stream(BlocksRequest::new(STREAM_NAME))).await;

    let Err(Error::Status(status)) = result else {
        panic!("a status is expected");
    };
    assert_eq!(status.code(), tonic::Code::Unavailable);
}

/// The TCP keepalive is enabled by default, so the other tests read with it.
#[tokio::test]
async fn reads_blocks_without_tcp_keepalive() {
    let service = spawn_service();
    let config = Config {
        tcp_keepalive: Duration::ZERO,
        ..config(service.addr, TOKEN)
    };
    let mut blocks = BlockReader::new(&config)
        .unwrap()
        .get_block_stream(request_from(BlockMessageId::whole(1)))
        .await
        .unwrap();

    assert_eq!(next_block(&mut blocks).await.id.height, 1);
}

#[tokio::test]
async fn invalid_config_is_rejected_on_construction() {
    let service = spawn_service();
    let invalid = [
        config(service.addr, "broken\ntoken"),
        Config {
            buffer_size: 0,
            ..config(service.addr, TOKEN)
        },
        Config {
            request_timeout: Duration::ZERO,
            ..config(service.addr, TOKEN)
        },
    ];

    for config in invalid {
        assert!(matches!(
            BlockReader::new(&config),
            Err(Error::InvalidConfig(_))
        ));
    }
}

/// `tonic` uses TLS for the `https` scheme only: it would connect to a URL with a misspelled scheme
/// in plain text and send the token to the mock.
#[tokio::test]
async fn url_with_a_misspelled_scheme_is_rejected() {
    let service = spawn_service();

    for scheme in ["htps", "httpss", "grpc"] {
        let config = Config::new(format!("{scheme}://{}", service.addr), TOKEN);

        assert!(
            matches!(BlockReader::new(&config), Err(Error::InvalidConfig(_))),
            "{scheme}"
        );
    }
}

/// The mock doesn't speak TLS, so the connection must fail instead of going on in plain text.
#[cfg(any(feature = "tls-native-roots", feature = "tls-webpki-roots"))]
#[tokio::test]
async fn https_url_is_never_connected_in_plain_text() {
    let service = spawn_service();
    let config = Config::new(format!("https://{}", service.addr), TOKEN);
    let reader = BlockReader::new(&config).unwrap();
    let result = in_time(reader.get_block_stream(BlocksRequest::new(STREAM_NAME))).await;

    assert!(matches!(result, Err(Error::Status(_))));
}

/// Without TLS support `tonic` would connect to an `https://` URL in plain text.
#[cfg(not(any(feature = "tls-native-roots", feature = "tls-webpki-roots")))]
#[tokio::test]
async fn https_url_is_rejected_without_tls_support() {
    let service = spawn_service();
    let config = Config::new(format!("https://{}", service.addr), TOKEN);

    assert!(matches!(
        BlockReader::new(&config),
        Err(Error::InvalidConfig(_))
    ));
}

#[tokio::test]
async fn all_settings_of_a_request_are_sent_to_the_service() {
    let mut service = spawn_service();
    let reader = BlockReader::new(&config(service.addr, TOKEN)).unwrap();
    let filter = StreamFilter::new()
        .with_exclude_headers(true)
        .with_shards(ShardsFilter::Exclude(vec![1, 2]));
    let content = DeliverySettings::new().with_require_format(Format::PayloadNearBlockV4);
    let request = BlocksRequest::new(STREAM_NAME)
        .with_stream_origin(STREAM_ORIGIN)
        .with_start_policy(StartPolicy::StartOnClosestToTarget(BlockMessageId::whole(
            5,
        )))
        .with_stop_policy(StopPolicy::AfterTarget(BlockMessageId::whole(9)))
        .with_catchup_policy(CatchupPolicy::CatchupWait)
        .with_delivery_settings(
            StreamDeliverySettings::new()
                .with_filter(filter)
                .with_content(content),
        )
        .with_catchup_delivery_settings(StreamFilter::new().with_shards(ShardsFilter::ExcludeAll))
        .with_cached_zstd_dicts([ZSTD_DICT_HASH]);
    let whole = |height| Id {
        kind: Kind::MsgWhole.into(),
        height,
        shard_id: 0,
    };

    reader.get_block_stream(request).await.unwrap();

    assert_eq!(
        in_time(service.requested.recv()).await.unwrap(),
        ReceiveBlocksRequest {
            stream_name: STREAM_NAME.to_string(),
            stream_origin: STREAM_ORIGIN.to_string(),
            start_policy: proto_request::StartPolicy::StartOnClosestToTarget.into(),
            start_target: Some(whole(5)),
            stop_policy: proto_request::StopPolicy::StopAfterTarget.into(),
            stop_target: Some(whole(9)),
            delivery_settings: Some(BlockStreamDeliverySettings {
                filter: Some(BlockStreamFilter {
                    headers_filter: Some(HeadersFilter::ExcludeHeaders(())),
                    shards_filter: Some(ProtoShardsFilter::ExcludeShardList(ShardList {
                        shards: vec![1, 2],
                    })),
                }),
                content: Some(BlockMessageDeliverySettings {
                    exclude_payload: false,
                    allow_compression: Compression::None.into(),
                    require_format: Some(Format::PayloadNearBlockV4.into()),
                }),
            }),
            catchup_policy: proto_request::CatchupPolicy::CatchupWait.into(),
            catchup_delivery_settings: Some(BlockStreamDeliverySettings {
                filter: Some(BlockStreamFilter {
                    headers_filter: None,
                    shards_filter: Some(ProtoShardsFilter::ExcludeAllShards(())),
                }),
                content: None,
            }),
            cached_zstd_dicts_sha3_hashes: vec![ZSTD_DICT_HASH],
        }
    );
}

#[tokio::test]
async fn catchup_is_reported_by_the_stream() {
    let request =
        request_from(BlockMessageId::whole(1)).with_catchup_policy(CatchupPolicy::CatchupStream);
    let mut blocks = open(TOKEN, request).await;

    assert!(!blocks.catchup_in_progress());

    // The mock delivers the first message of such a stream during a catchup.
    next_block(&mut blocks).await;
    assert!(blocks.catchup_in_progress());

    next_block(&mut blocks).await;
    assert!(!blocks.catchup_in_progress());
}

#[tokio::test]
async fn content_of_the_messages_follows_the_delivery_settings() {
    let settings = DeliverySettings::new()
        .with_exclude_payload(true)
        .with_require_format(Format::PayloadNearBlockV4);
    let request = request_from(BlockMessageId::whole(3)).with_delivery_settings(settings);
    let mut blocks = open(TOKEN, request).await;
    let message = next_block(&mut blocks).await;

    assert_eq!(message.id, BlockMessageId::whole(3));
    assert_eq!(message.format, Format::PayloadNearBlockV4);
    assert_eq!(message.payload, Vec::<u8>::new());
}

#[tokio::test]
async fn reads_a_single_message() {
    let service = spawn_service();
    let reader = BlockReader::new(&config(service.addr, TOKEN)).unwrap();
    let id = BlockMessageId::new(Kind::MsgChunk, 42, 3);

    let message = reader
        .get_block_message(BlockMessageRequest::new(STREAM_NAME, id))
        .await
        .unwrap();
    assert_eq!(message, block(id));

    let settings = DeliverySettings::new()
        .with_allow_compression(Compression::Zstd)
        .with_require_format(Format::PayloadNearBlockV4);
    let request = BlockMessageRequest::new(STREAM_NAME, id)
        .with_stream_origin(STREAM_ORIGIN)
        .with_delivery_settings(settings);
    let message = reader.get_block_message(request).await.unwrap();

    assert_eq!(message.id, id);
    assert_eq!(message.format, Format::PayloadNearBlockV4);
    assert_eq!(message.compression, Compression::Zstd);
    assert_eq!(message.payload, payload(42));
}

#[tokio::test]
async fn errors_of_a_single_message_have_their_kinds() {
    let service = spawn_service();
    let reader = BlockReader::new(&config(service.addr, TOKEN)).unwrap();
    let denied = BlockReader::new(&config(service.addr, "wrong-token")).unwrap();
    let cases = [
        (
            &reader,
            STREAM_NAME,
            MISSING_MESSAGE_HEIGHT,
            MessageErrorKind::HighId,
        ),
        (&reader, "", 1, MessageErrorKind::StreamNotFound),
        (&denied, STREAM_NAME, 1, MessageErrorKind::AccessDenied),
    ];

    for (reader, stream_name, height, expected) in cases {
        let request = BlockMessageRequest::new(stream_name, BlockMessageId::whole(height));
        let Err(Error::Service { kind, .. }) = reader.get_block_message(request).await else {
            panic!("an error of the service is expected");
        };

        assert_eq!(kind, expected);
        assert!(matches!(kind, ServiceErrorKind::GetBlockMessage(_)));
    }
}

#[tokio::test]
async fn lists_the_streams_of_the_service() {
    let service = spawn_service();
    let reader = BlockReader::new(&config(service.addr, TOKEN)).unwrap();

    let streams = reader.list_block_streams().await.unwrap();

    // The rest of the streams of the mock differ from the first one in their names, origins and
    // heights only.
    assert_eq!(
        streams[..2],
        [
            BlockStreamInfo {
                name: STREAM_NAME.to_string(),
                origin: STREAM_ORIGIN.to_string(),
                description: "blocks for the tests".to_string(),
                format: Format::PayloadAuroraBlockV2.into(),
                state: BlockStreamState {
                    earliest_message: Some(BlockMessageId::whole(1)),
                    latest_message: Some(BlockMessageId::whole(MISSING_MESSAGE_HEIGHT - 1)),
                },
            },
            // The values which aren't known to the client are kept as they are.
            BlockStreamInfo {
                name: FUTURE_STREAM_NAME.to_string(),
                origin: String::new(),
                description: String::new(),
                format: BlockPayloadFormat::from_i32(200),
                state: BlockStreamState::default(),
            },
        ]
    );

    // All the streams are returned, in the order of the service.
    let listed: Vec<(&str, &str)> = streams
        .iter()
        .map(|stream| (stream.name.as_str(), stream.origin.as_str()))
        .collect();

    assert_eq!(
        listed,
        [
            (STREAM_NAME, STREAM_ORIGIN),
            (FUTURE_STREAM_NAME, ""),
            (NEAR_STREAM_NAME, STREAM_ORIGIN),
            (MIXED_STREAM_NAME, STREAM_ORIGIN),
            (UNFINISHED_STREAM_NAME, STREAM_ORIGIN),
            (FAILING_STREAM_NAME, STREAM_ORIGIN),
            (BROKEN_STREAM_NAME, STREAM_ORIGIN),
            (SPARSE_STREAM_NAME, STREAM_ORIGIN),
            (TWIN_STREAM_NAME, STREAM_ORIGIN),
            (TWIN_STREAM_NAME, OTHER_STREAM_ORIGIN),
            (EMPTY_STREAM_NAME, STREAM_ORIGIN),
            (SHRUNK_STREAM_NAME, STREAM_ORIGIN),
            (EXPIRED_STREAM_NAME, STREAM_ORIGIN),
            (SILENT_STREAM_NAME, STREAM_ORIGIN),
            (STALLED_STREAM_NAME, STREAM_ORIGIN),
            (CUT_STREAM_NAME, STREAM_ORIGIN),
            (SLOW_STREAM_NAME, STREAM_ORIGIN),
            (HELD_SPARSE_STREAM_NAME, STREAM_ORIGIN),
            (HELD_END_STREAM_NAME, STREAM_ORIGIN),
            (ANSWERED_SPARSE_STREAM_NAME, STREAM_ORIGIN),
            (SLOW_OPEN_STREAM_NAME, STREAM_ORIGIN),
            (AFTER_GAP_STREAM_NAME, STREAM_ORIGIN),
            (BROKEN_AFTER_GAP_STREAM_NAME, STREAM_ORIGIN),
        ]
    );

    let denied = BlockReader::new(&config(service.addr, "wrong-token")).unwrap();
    let Err(Error::Service { kind, description }) = denied.list_block_streams().await else {
        panic!("an error of the service is expected");
    };

    assert_eq!(kind, ListErrorKind::AccessDenied);
    assert_eq!(description, "invalid token");
}
