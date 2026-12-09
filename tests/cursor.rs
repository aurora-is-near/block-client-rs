//! End-to-end tests of reading the positions of cursors against the mock of the block service.

mod common;

use block_client_rs::proto::block_message::Kind;
use block_client_rs::proto::get_cursor_position_response::error::Kind as CursorErrorKind;
use block_client_rs::{
    BlockMessageId, BlockReader, BlocksRequest, Config, CursorPositionRequest, CursorReader, Error,
    ServiceErrorKind,
};
use common::{
    CURSOR_HEIGHT, CURSOR_NAME, CURSOR_SHARD_ID, STREAM_NAME, STREAM_ORIGIN, TOKEN, config,
    in_time, spawn_service,
};

const MAX_MESSAGE_SIZE: usize = 1024 * 1024;

#[tokio::test]
async fn returns_the_position_of_a_cursor() {
    let service = spawn_service();
    let cursors = CursorReader::new(&config(service.addr, TOKEN)).unwrap();
    let request =
        CursorPositionRequest::new(STREAM_NAME, CURSOR_NAME).with_stream_origin(STREAM_ORIGIN);

    assert_eq!(
        in_time(cursors.get_cursor_position(request)).await.unwrap(),
        BlockMessageId::new(Kind::MsgChunk, CURSOR_HEIGHT, CURSOR_SHARD_ID)
    );
}

#[tokio::test]
async fn errors_of_the_service_have_their_kinds() {
    let service = spawn_service();
    let cursors = CursorReader::new(&config(service.addr, TOKEN)).unwrap();
    let denied = CursorReader::new(&config(service.addr, "wrong-token")).unwrap();
    let cases = [
        (
            &cursors,
            STREAM_NAME,
            "missing",
            CursorErrorKind::CursorNotFound,
        ),
        (
            &cursors,
            "missing",
            CURSOR_NAME,
            CursorErrorKind::StreamNotFound,
        ),
        (
            &denied,
            STREAM_NAME,
            CURSOR_NAME,
            CursorErrorKind::AccessDenied,
        ),
    ];

    for (cursors, stream_name, cursor_name, expected) in cases {
        let request = CursorPositionRequest::new(stream_name, cursor_name);
        let Err(Error::Service { kind, .. }) = cursors.get_cursor_position(request).await else {
            panic!("an error of the service is expected");
        };

        assert_eq!(kind, expected);
        assert!(matches!(kind, ServiceErrorKind::GetCursorPosition(_)));
    }
}

#[tokio::test]
async fn cursor_reader_shares_a_channel_with_the_block_reader() {
    let service = spawn_service();
    let channel = config(service.addr, TOKEN).channel().unwrap();
    let cursors = CursorReader::from_channel(channel.clone(), TOKEN, MAX_MESSAGE_SIZE).unwrap();
    let reader = BlockReader::from_channel(channel, TOKEN, MAX_MESSAGE_SIZE).unwrap();

    // A stream is resumed from the position of its cursor.
    let position = cursors
        .get_cursor_position(CursorPositionRequest::new(STREAM_NAME, CURSOR_NAME))
        .await
        .unwrap();
    let request = BlocksRequest::new(STREAM_NAME)
        .with_start_policy(block_client_rs::StartPolicy::StartExactlyOnTarget(position));
    let mut blocks = reader.get_block_stream(request).await.unwrap();

    assert_eq!(in_time(blocks.next()).await.unwrap().unwrap().id, position);
}

#[tokio::test]
async fn invalid_config_is_rejected_on_construction() {
    let service = spawn_service();
    let channel = config(service.addr, TOKEN).channel().unwrap();
    let results = [
        CursorReader::new(&config(service.addr, "broken\ntoken")),
        CursorReader::new(&Config {
            buffer_size: 0,
            ..config(service.addr, TOKEN)
        }),
        CursorReader::from_channel(channel, TOKEN, 0),
    ];

    for result in results {
        assert!(matches!(result, Err(Error::InvalidConfig(_))));
    }
}
