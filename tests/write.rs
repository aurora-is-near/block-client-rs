//! End-to-end tests of writing blocks against the mock of the block service.

mod common;

use block_client_rs::proto::block_message::{Compression, Format, Id, Kind, Payload};
use block_client_rs::proto::write_blocks_request::WriteMessage;
use block_client_rs::proto::write_blocks_response::write_feedback::Status;
use block_client_rs::proto::{BlockMessage as ProtoBlockMessage, WriteBlocksRequest};
use block_client_rs::{
    BlockMessage, BlockMessageId, BlockMessageKind, BlockPayloadCompression, BlockPayloadFormat,
    BlockReader, BlockWriter, BlocksRequest, BlocksWriteStream, Config, Error, WriteBlockRequest,
    WriteResponse, WriteStreamConfig,
};
use common::{
    MockService, REQUEST_ID, STREAM_NAME, TOKEN, config, in_time, payload, spawn_service,
};
use prost::Message;

const MAX_MESSAGE_SIZE: usize = 1024 * 1024;

fn block(height: u64) -> BlockMessage {
    BlockMessage::new(
        BlockMessageId::whole(height),
        Format::PayloadNearBlockV2,
        payload(height),
    )
}

/// Opens a write stream of the mock which is started for the test.
async fn open(token: &str, stream_config: WriteStreamConfig) -> (BlocksWriteStream, MockService) {
    let service = spawn_service();
    let stream = BlockWriter::new(&config(service.addr, token))
        .unwrap()
        .write_blocks_stream(stream_config)
        .await
        .unwrap();

    (stream, service)
}

async fn next_response(stream: &mut BlocksWriteStream) -> WriteResponse {
    in_time(stream.next_response())
        .await
        .expect("the stream isn't closed")
        .expect("the response is received")
}

#[tokio::test]
async fn writes_messages_and_receives_responses() {
    let stream_config = WriteStreamConfig::new(STREAM_NAME)
        .with_stream_origin("test-origin")
        .with_feedback_id_prefix("fb");
    let (mut stream, mut service) = open(TOKEN, stream_config).await;

    // The service assigns an ID to the request, which helps to find it in the logs of the service.
    assert_eq!(stream.request_id(), Some(REQUEST_ID));

    let chunk_id = BlockMessageId::new(Kind::MsgChunk, 11, 3);
    let chunk = BlockMessage::new(chunk_id, Format::PayloadNearBlockV4, payload(11));
    let messages = [
        (
            block(10),
            ProtoBlockMessage {
                id: Some(Id {
                    kind: Kind::MsgWhole.into(),
                    height: 10,
                    shard_id: 0,
                }),
                format: Format::PayloadNearBlockV2.into(),
                compression: Compression::None.into(),
                payload: Some(Payload::RawPayload(payload(10))),
                zstd_dict_sha3_hash: None,
            },
        ),
        (
            chunk,
            ProtoBlockMessage {
                id: Some(Id {
                    kind: Kind::MsgChunk.into(),
                    height: 11,
                    shard_id: 3,
                }),
                format: Format::PayloadNearBlockV4.into(),
                compression: Compression::None.into(),
                payload: Some(Payload::RawPayload(payload(11))),
                zstd_dict_sha3_hash: None,
            },
        ),
    ];

    for (sequence, (message, _)) in messages.iter().enumerate() {
        let feedback_id = stream.write_message(message.clone()).await.unwrap();

        assert_eq!(feedback_id, format!("fb-{sequence}"));
    }

    for (sequence, (message, sent)) in (0_u64..).zip(messages) {
        let feedback_id = format!("fb-{sequence}");

        assert_eq!(
            in_time(service.written.recv()).await.unwrap(),
            WriteMessage {
                stream_name: STREAM_NAME.to_string(),
                stream_origin: "test-origin".to_string(),
                message: Some(sent),
                feedback_id: feedback_id.clone(),
            }
        );
        assert_eq!(
            next_response(&mut stream).await,
            WriteResponse {
                stream_name: STREAM_NAME.to_string(),
                stream_origin: "test-origin".to_string(),
                // The feedback IDs of the client start from zero, the write sequence of
                // the service starts from one.
                write_sequence: sequence + 1,
                feedback_id,
                message_id: Some(message.id),
                status: Status::WriteOk.into(),
                error_message: String::new(),
            }
        );
    }
}

#[tokio::test]
async fn values_unknown_to_the_client_are_written_as_they_are() {
    let (mut stream, mut service) = open(TOKEN, WriteStreamConfig::new(STREAM_NAME)).await;
    let message = BlockMessage {
        id: BlockMessageId::new(BlockMessageKind::from_i32(100), 1, 2),
        format: BlockPayloadFormat::from_i32(200),
        compression: BlockPayloadCompression::from_i32(300),
        zstd_dict_sha3_hash: Some(400),
        payload: payload(1),
    };

    stream.write_message(message.clone()).await.unwrap();

    assert_eq!(
        in_time(service.written.recv()).await.unwrap().message,
        Some(ProtoBlockMessage {
            id: Some(Id {
                kind: 100,
                height: 1,
                shard_id: 2,
            }),
            format: 200,
            compression: 300,
            payload: Some(Payload::RawPayload(payload(1))),
            zstd_dict_sha3_hash: Some(400),
        })
    );
    assert_eq!(
        next_response(&mut stream).await.message_id,
        Some(message.id)
    );
}

#[tokio::test]
async fn feedback_id_connects_a_response_with_the_written_message() {
    let (mut stream, _service) = open(TOKEN, WriteStreamConfig::new(STREAM_NAME)).await;

    for (sequence, height) in [("0", 1), ("1", 2)] {
        let feedback_id = stream.write_message(block(height)).await.unwrap();
        let response = next_response(&mut stream).await;

        // Without a prefix the ID is the sequence number of the message.
        assert_eq!(feedback_id, sequence);
        assert_eq!(response.feedback_id, feedback_id);
        assert_eq!(response.message_id, Some(BlockMessageId::whole(height)));
        assert_eq!(response.stream_origin, "");
    }
}

#[tokio::test]
async fn full_request_overrides_the_stream_config() {
    let stream_config = WriteStreamConfig::new(STREAM_NAME).with_feedback_id_prefix("fb");
    let (mut stream, _service) = open(TOKEN, stream_config).await;
    let request = WriteBlockRequest::new("other_stream", block(5))
        .with_stream_origin("other-origin")
        .with_feedback_id("custom-id");

    stream.write_block(request).await.unwrap();

    let response = next_response(&mut stream).await;
    assert_eq!(response.stream_name, "other_stream");
    assert_eq!(response.stream_origin, "other-origin");
    assert_eq!(response.feedback_id, "custom-id");
    assert_eq!(response.message_id, Some(BlockMessageId::whole(5)));

    // Full requests don't affect the sequence of the messages written with the stream config.
    assert_eq!(stream.write_message(block(6)).await.unwrap(), "fb-0");

    let response = next_response(&mut stream).await;
    assert_eq!(response.stream_name, STREAM_NAME);
    assert_eq!(response.feedback_id, "fb-0");
}

#[tokio::test]
async fn finished_stream_cannot_be_written_to() {
    let (mut stream, _service) = open(TOKEN, WriteStreamConfig::new(STREAM_NAME)).await;

    stream.write_message(block(1)).await.unwrap();
    stream.finish();
    // Finishing the stream once more has no effect.
    stream.finish();

    assert!(matches!(
        stream.write_message(block(2)).await,
        Err(Error::Closed)
    ));

    // The response to the message written before finishing is still delivered.
    assert_eq!(
        next_response(&mut stream).await.message_id,
        Some(BlockMessageId::whole(1))
    );

    // After that the service ends the call, and it always does it with the `UNAVAILABLE` status.
    let Some(Err(Error::Status(status))) = in_time(stream.next_response()).await else {
        panic!("a status is expected");
    };
    assert_eq!(status.code(), tonic::Code::Unavailable);

    assert!(in_time(stream.next_response()).await.is_none());
}

#[tokio::test]
async fn rejected_message_is_reported_in_its_response() {
    let (mut stream, _service) = open(TOKEN, WriteStreamConfig::new(STREAM_NAME)).await;
    let without_payload = BlockMessage::new(
        BlockMessageId::whole(1),
        Format::PayloadNearBlockV2,
        Vec::new(),
    );

    // The client sends the message as it is: it's the service which checks it.
    stream.write_message(without_payload).await.unwrap();

    let response = next_response(&mut stream).await;
    assert_eq!(response.status, Status::WriteBadRequest);
    assert!(response.error_message.contains("payload"));

    // The stream goes on after a rejected message.
    stream.write_message(block(2)).await.unwrap();
    assert_eq!(next_response(&mut stream).await.status, Status::WriteOk);
}

#[tokio::test]
async fn oversized_requests_leave_the_write_stream_open() {
    let service = spawn_service();
    let channel = config(service.addr, TOKEN).channel().unwrap();
    let valid = WriteBlockRequest::new(STREAM_NAME, block(2)).with_feedback_id("1");
    let limit = WriteBlocksRequest::from(valid).encoded_len();
    let writer = BlockWriter::from_channel(channel, TOKEN, limit).unwrap();
    let mut stream = writer
        .write_blocks_stream(WriteStreamConfig::new(STREAM_NAME))
        .await
        .unwrap();

    assert_eq!(stream.write_message(block(1)).await.unwrap(), "0");

    let oversized = BlockMessage {
        payload: vec![0; limit],
        ..block(2)
    };
    assert!(matches!(
        stream.write_message(oversized).await,
        Err(Error::WriteRequestTooLarge { size, limit: actual_limit })
            if size > limit && actual_limit == limit
    ));

    let oversized =
        WriteBlockRequest::new(STREAM_NAME, block(2)).with_feedback_id("x".repeat(limit));
    let size = WriteBlocksRequest::from(oversized.clone()).encoded_len();
    assert!(matches!(
        stream.write_block(oversized).await,
        Err(Error::WriteRequestTooLarge { size: actual_size, limit: actual_limit })
            if actual_size == size && actual_limit == limit
    ));

    assert_eq!(stream.write_message(block(2)).await.unwrap(), "1");
    for (height, feedback_id) in [(1, "0"), (2, "1")] {
        let response = next_response(&mut stream).await;
        assert_eq!(response.status, Status::WriteOk);
        assert_eq!(response.message_id, Some(BlockMessageId::whole(height)));
        assert_eq!(response.feedback_id, feedback_id);
    }
}

#[tokio::test]
async fn halves_of_the_stream_work_in_different_tasks() {
    const MESSAGES: u64 = 200;

    let (stream, _service) = open(TOKEN, WriteStreamConfig::new(STREAM_NAME)).await;
    let (mut sender, mut responses) = stream.split();

    // More messages than the queues of the stream hold are written without reading the responses
    // in the same task.
    let writing = tokio::spawn(async move {
        for height in 0..MESSAGES {
            sender.write_message(block(height)).await.unwrap();
        }
        // The sender is dropped here, which finishes the writing.
    });

    let mut heights = Vec::new();

    // The last item of the responses is the status the service ends the call with.
    while let Some(Ok(response)) = in_time(responses.next()).await {
        heights.push(response.message_id.unwrap().height);
    }

    in_time(writing).await.unwrap();
    assert_eq!(heights, (0..MESSAGES).collect::<Vec<_>>());
}

#[tokio::test]
async fn wrong_token_is_reported_as_access_denied() {
    let (mut stream, _service) = open("wrong-token", WriteStreamConfig::new(STREAM_NAME)).await;

    stream.write_message(block(1)).await.unwrap();

    assert_eq!(
        next_response(&mut stream).await.status,
        Status::WriteAccessDenied
    );
}

#[tokio::test]
async fn reader_and_writer_share_a_channel() {
    let mut service = spawn_service();
    let channel = config(service.addr, TOKEN).channel().unwrap();
    let writer = BlockWriter::from_channel(channel.clone(), TOKEN, MAX_MESSAGE_SIZE).unwrap();
    let reader = BlockReader::from_channel(channel, TOKEN, MAX_MESSAGE_SIZE).unwrap();

    let mut stream = writer
        .write_blocks_stream(WriteStreamConfig::new(STREAM_NAME))
        .await
        .unwrap();
    stream.write_message(block(1)).await.unwrap();

    assert_eq!(next_response(&mut stream).await.status, Status::WriteOk);
    assert!(in_time(service.written.recv()).await.is_some());

    let mut blocks = reader
        .get_block_stream(BlocksRequest::new(STREAM_NAME))
        .await
        .unwrap();

    assert!(in_time(blocks.next()).await.unwrap().is_ok());
}

#[tokio::test]
async fn invalid_config_is_rejected_on_construction() {
    let service = spawn_service();
    let channel = config(service.addr, TOKEN).channel().unwrap();
    let results = [
        BlockWriter::new(&config(service.addr, "broken\ntoken")),
        BlockWriter::new(&Config {
            buffer_size: 0,
            ..config(service.addr, TOKEN)
        }),
        BlockWriter::from_channel(channel.clone(), TOKEN, 0),
        BlockWriter::from_channel(channel, "broken\ntoken", MAX_MESSAGE_SIZE),
    ];

    for result in results {
        assert!(matches!(result, Err(Error::InvalidConfig(_))));
    }
}
