# Block Client Library

`block-client-rs` is a Rust client for the block storage service. It reads and writes blocks over gRPC and supports
every request and setting of the protocol of the service.

- **Complete.** Streams of blocks, single blocks, the list of the streams, the positions of cursors and writing.
- **A transport, nothing more.** A payload is a sequence of bytes for the client: it doesn't parse blocks and
  doesn't depend on their types, so a new format of blocks doesn't need a new version of the client.
- **Typed errors.** A wrong config, a failed request and an error returned by the service are different things.
- **Async streams.** The streams implement `Stream` and also have a plain `next()`.
- **Easy to build.** No `protoc` is needed. TLS is optional.

**[API documentation](https://aurora-is-near.github.io/block-client-rs/)** is the reference of every type and method
of the crate, built from the `main` branch. This file is the guide.

## Contents

- [Installation](#installation)
- [Quick start](#quick-start)
- [Clients](#clients)
- [Service](#service)
- [Reading blocks](#reading-blocks)
  - [Request](#request)
  - [Stream](#stream)
  - [Single blocks](#single-blocks)
  - [List of the streams](#list-of-the-streams)
- [Cursors](#cursors)
- [Writing blocks](#writing-blocks)
- [Messages](#messages)
- [Errors](#errors)
- [Configuration](#configuration)
- [Examples](#examples)
- [Upgrading from 0.1](#upgrading-from-01)
- [Development](#development)
- [License](#license)

## Installation

```toml
[dependencies]
block-client-rs = { git = "https://github.com/aurora-is-near/block-client-rs.git", tag = "<version>" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The clients work on the Tokio runtime and have to be created in its context.

Neither `protoc` nor the `.proto` definitions are needed to build the crate: the code of the protocol is checked in.

| Feature                   | Description                                                                               |
|---------------------------|-------------------------------------------------------------------------------------------|
| `tls`, `tls-native-roots` | TLS for `https://` URLs with the root certificates of the system                          |
| `tls-webpki-roots`        | TLS for `https://` URLs with the root certificates built into the binary                  |
| `server`                  | The server side of the protocol in `proto`, e.g. for a mock of the block service in tests |

No feature is enabled by default.

## Quick start

Reading the blocks of a stream:

```rust
use block_client_rs::{BlockReader, BlocksRequest, Config, StartPolicy};

#[tokio::main]
async fn main() -> block_client_rs::Result<()> {
    let config = Config::new("http://producer004.nats.backend.aurora.dev:4300", "auth_token");
    let request = BlocksRequest::new("v2_mainnet_near_blocks")
        .with_start_policy(StartPolicy::StartOnLatestAvailable);
    let mut blocks = BlockReader::new(&config)?.get_block_stream(request).await?;

    // `None` is the end of the stream.
    while let Some(block_message) = blocks.next().await {
        let block_message = block_message?;

        println!(
            "received block with height: {}, format: {}, payload: {} bytes",
            block_message.id.height,
            block_message.format,
            block_message.payload.len()
        );
    }

    Ok(())
}
```

Writing a block:

```rust
use block_client_rs::proto::block_message::Format;
use block_client_rs::proto::write_blocks_response::write_feedback::Status;
use block_client_rs::{BlockMessage, BlockMessageId, BlockWriter, Config, WriteStreamConfig};

/// The payload is sent as it is: it has to be the block serialized in the declared format.
async fn write(height: u64, payload: Vec<u8>) -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::new("http://producer004.nats.backend.aurora.dev:4300", "auth_token");
    let mut stream = BlockWriter::new(&config)?
        .write_blocks_stream(WriteStreamConfig::new("v2_mainnet_near_blocks"))
        .await?;
    let block_message = BlockMessage::new(BlockMessageId::whole(height), Format::PayloadNearBlockV2, payload);

    let feedback_id = stream.write_message(block_message).await?;

    // The block is written only when the service has answered it with `WriteOk`. `None` is the end of
    // the stream: the service hasn't answered.
    let response = stream
        .next_response()
        .await
        .ok_or("the stream is closed before the write is confirmed")??;

    if response.feedback_id != feedback_id {
        return Err(format!("a response to `{}` instead of `{feedback_id}`", response.feedback_id).into());
    }
    if response.status != Status::WriteOk {
        return Err(format!("the block isn't written: {} ({})", response.status, response.error_message).into());
    }

    Ok(())
}
```

## Clients

There is a client for every service of the protocol:

| Service of the protocol | Client         | Requests                                                      |
|-------------------------|----------------|---------------------------------------------------------------|
| `BlocksProvider`        | `BlockReader`  | `get_block_stream`, `get_block_message`, `list_block_streams` |
| `BlocksWriter`          | `BlockWriter`  | `write_blocks_stream`                                         |
| `CursorProvider`        | `CursorReader` | `get_cursor_position`                                         |

All the clients work the same way:

- `new(&config)` creates a client with its own connection, see [Configuration](#configuration). The connection is
  established lazily, on the first request.
- `from_channel(channel, token, max_message_size)` creates a client on an existing connection, see
  [One connection for several clients](#one-connection-for-several-clients).
- The requests take `&self`, and a client is cheap to clone: the clones share the connection.
- The bearer token of the config is sent with every request.

Everything is imported from the root of the crate. The types of the protocol itself, including the enums used in
the examples below, are in the `proto` module.

## Service

The client implements the whole protocol, and the service,
[block-storage](https://github.com/aurora-is-near/block-storage), supports a part of it for now. The client passes
everything to the service as it is, so what isn't supported is answered or ignored by the service:

| Part of the protocol               | The service                                                                    |
|------------------------------------|--------------------------------------------------------------------------------|
| Kinds of messages                  | Only whole blocks: `BlockMessageId::whole`. The other kinds are rejected       |
| Formats of payloads                | `PAYLOAD_NEAR_BLOCK_V2` and `PAYLOAD_AURORA_BLOCK_V2`                          |
| Compression                        | Payloads are never compressed, and a compressed payload can't be written       |
| `StreamFilter`, zstd dictionaries  | Ignored                                                                        |
| Origin of a stream                 | Required by the endpoints which serve several origins, see below               |
| Cursors                            | One cursor for every stream, `js_last`: the last message of the stream         |
| Written blocks                     | Decoded and checked: the height, the order and the hashes of the blocks        |

An endpoint which serves several origins always requires the origin of a stream for writing. For reading, which is
streams of blocks, single blocks and cursors, the origin is required unless the failover between the origins is
enabled on the endpoint: then the service chooses an origin itself.

The services of the protocol can listen on different addresses, so every client has its own config.

The streaming requests get an ID from the service, which helps to find a request in the logs of the service:
`BlocksStream::request_id` and `BlocksWriteStream::request_id`.

See also the [consumer guide](https://github.com/aurora-is-near/block-storage/blob/main/docs/consumer_guide.md) and
the [producer guide](https://github.com/aurora-is-near/block-storage/blob/main/docs/producer_guide.md) of the service.

## Reading blocks

### Request

`BlocksRequest::new(stream_name)` requests all the blocks of a stream: from the earliest available one, without
a stop, with the default settings of the service. The `with_*` methods change that:

| Method                           | Default                    | Description                                              |
|----------------------------------|----------------------------|----------------------------------------------------------|
| `with_stream_origin`             | empty                      | Tells apart the streams with the same name               |
| `with_start_policy`              | `StartOnEarliestAvailable` | The message the stream starts from                       |
| `with_stop_policy`               | `Never`                    | The message the stream stops on                          |
| `with_catchup_policy`            | `CatchupPanic`             | What to do if the start target isn't available yet       |
| `with_delivery_settings`         | defaults of the service    | Which messages are delivered and what they contain       |
| `with_catchup_delivery_settings` | defaults of the service    | The same for the messages delivered during a catchup     |
| `with_cached_zstd_dicts`         | none                       | The zstd dictionaries the service doesn't have to send   |

A target of a policy is a `BlockMessageId`. For a whole block it's `BlockMessageId::whole(height)`.

| `StartPolicy`                        | The stream starts on                                               |
|--------------------------------------|--------------------------------------------------------------------|
| `StartOnEarliestAvailable`           | the earliest available message                                     |
| `StartOnLatestAvailable`             | the latest available message                                       |
| `StartExactlyOnTarget(target)`       | the target; it's an error if there is no such message              |
| `StartExactlyAfterTarget(target)`    | the message after the target; it's an error if there is no target  |
| `StartOnClosestToTarget(target)`     | the earliest available message which is not less than the target   |
| `StartOnEarliestAfterTarget(target)` | the earliest available message which is greater than the target    |

| `StopPolicy`           | The stream                                                    |
|------------------------|---------------------------------------------------------------|
| `Never`                | follows the new blocks as they arrive                         |
| `AfterTarget(target)`  | doesn't deliver the messages greater than the target          |
| `BeforeTarget(target)` | doesn't deliver the target and the messages greater than it   |

| `CatchupPolicy` | If the start target isn't available yet, the service                                          |
|-----------------|-----------------------------------------------------------------------------------------------|
| `CatchupPanic`  | returns an error                                                                              |
| `CatchupWait`   | delivers nothing until the target is available                                                |
| `CatchupStream` | delivers the messages before the target as well, see `BlocksStream::catchup_in_progress`      |

The delivery settings (`StreamDeliverySettings`) consist of two optional parts, and each of them can be passed to
`with_delivery_settings` on its own:

- `DeliverySettings` defines the content of the messages:

  | Method                   | Description                                                                         |
  |--------------------------|-------------------------------------------------------------------------------------|
  | `with_exclude_payload`   | Deliver the messages without payloads                                               |
  | `with_allow_compression` | Allow the service to compress the payloads, see [Messages](#messages)               |
  | `with_require_format`    | Require a format of the payloads; it's an error if the service can't satisfy it     |

- `StreamFilter` defines which messages are delivered:

  | Method                 | Description                                                                             |
  |------------------------|-----------------------------------------------------------------------------------------|
  | `with_exclude_headers` | Don't deliver the headers of the blocks                                                 |
  | `with_shards`          | `ShardsFilter::All`, `ExcludeAll`, `Include(shards)` or `Exclude(shards)`               |

A request with all the settings:

```rust
use block_client_rs::proto::block_message::{Compression, Format};
use block_client_rs::{
    BlockMessageId, BlocksRequest, CatchupPolicy, DeliverySettings, ShardsFilter, StartPolicy, StopPolicy,
    StreamDeliverySettings, StreamFilter,
};

fn request() -> BlocksRequest {
    let filter = StreamFilter::new()
        .with_exclude_headers(true)
        .with_shards(ShardsFilter::Include(vec![0, 1]));
    let content = DeliverySettings::new()
        .with_allow_compression(Compression::Zstd)
        .with_require_format(Format::PayloadNearBlockV2);

    BlocksRequest::new("v2_mainnet_near_blocks")
        .with_stream_origin("origin")
        .with_start_policy(StartPolicy::StartOnClosestToTarget(BlockMessageId::whole(100)))
        .with_stop_policy(StopPolicy::AfterTarget(BlockMessageId::whole(200)))
        .with_catchup_policy(CatchupPolicy::CatchupStream)
        .with_delivery_settings(StreamDeliverySettings::new().with_filter(filter).with_content(content))
        .with_catchup_delivery_settings(DeliverySettings::new().with_exclude_payload(true))
        .with_cached_zstd_dicts([0x1234])
}
```

### Stream

`BlockReader::get_block_stream` returns a `BlocksStream`. Its `next()` returns:

| Value             | Meaning                                                                                       |
|-------------------|-----------------------------------------------------------------------------------------------|
| `Some(Ok(..))`    | The next message of the stream, see [Messages](#messages)                                     |
| `Some(Err(..))`   | An error, see [Errors](#errors). The stream is over only after an `Error::Status`             |
| `None`            | The end of the stream. Every further call returns `None` as well                              |

The stream also tells about its state:

| Method                  | Description                                                                               |
|-------------------------|-------------------------------------------------------------------------------------------|
| `done_description()`    | `Some` if the service has finished the stream, `None` if it's closed without that         |
| `catchup_in_progress()` | Tells if the last received message has been delivered during a catchup                    |
| `zstd_dict(id)`         | A zstd dictionary sent by the service, see [Messages](#messages)                          |
| `request_id()`          | The ID the service has assigned to the request, see [Service](#service)                   |

```rust
use block_client_rs::BlocksStream;

async fn read(mut blocks: BlocksStream) -> block_client_rs::Result<()> {
    while let Some(block_message) = blocks.next().await {
        let block_message = block_message?;

        if blocks.catchup_in_progress() {
            println!("catching up: {:?}", block_message.id);
        }
    }

    match blocks.done_description() {
        Some(description) => println!("the stream is finished: {description}"),
        None => println!("the stream is closed, it's time to reconnect"),
    }

    Ok(())
}
```

`BlocksStream` implements `Stream`, so the combinators of `StreamExt` from `futures` or `tokio-stream` work with it:

```rust
use block_client_rs::BlocksStream;
use tokio_stream::StreamExt;

async fn heights(blocks: BlocksStream) -> block_client_rs::Result<Vec<u64>> {
    blocks
        .take(10)
        .map(|block_message| block_message.map(|block_message| block_message.id.height))
        .collect()
        .await
}
```

### Single blocks

`BlockReader::get_block_message` reads one message by its ID. The request has the origin of the stream and
the `DeliverySettings` of the message as options:

```rust
use block_client_rs::{BlockMessage, BlockMessageId, BlockMessageRequest, BlockReader, DeliverySettings};

async fn header(reader: &BlockReader, height: u64) -> block_client_rs::Result<BlockMessage> {
    let request = BlockMessageRequest::new("v2_mainnet_near_blocks", BlockMessageId::whole(height))
        .with_delivery_settings(DeliverySettings::new().with_exclude_payload(true));

    reader.get_block_message(request).await
}
```

### List of the streams

`BlockReader::list_block_streams` returns a `BlockStreamInfo` for every stream of the service: its `name`,
`origin`, `description`, the `format` of its payloads and its `state`, the IDs of the earliest and the latest
available messages.

```rust
use block_client_rs::BlockReader;

async fn print_streams(reader: &BlockReader) -> block_client_rs::Result<()> {
    for stream in reader.list_block_streams().await? {
        println!(
            "{} ({}): from {:?} to {:?}",
            stream.name, stream.format, stream.state.earliest_message, stream.state.latest_message
        );
    }

    Ok(())
}
```

## Cursors

A cursor tracks the progress of a stream. `CursorReader::get_cursor_position` returns the position of a cursor:
the ID of a message. The service has one cursor for every stream, `js_last`, which is the last message written to
the stream. A writer reads it to find the height to continue from:

```rust
use block_client_rs::proto::get_cursor_position_response::error::Kind;
use block_client_rs::{Config, CursorPositionRequest, CursorReader, Error};

/// Returns the height of the last written block, `None` if the stream is empty.
async fn last_written_height(config: &Config) -> block_client_rs::Result<Option<u64>> {
    let cursors = CursorReader::new(config)?;
    let request = CursorPositionRequest::new("v2_mainnet_near_blocks", "js_last");

    match cursors.get_cursor_position(request).await {
        Ok(position) => Ok(Some(position.height)),
        Err(Error::Service { kind, .. }) if kind == Kind::StreamIsEmpty => Ok(None),
        Err(e) => Err(e),
    }
}
```

## Writing blocks

`BlockWriter::write_blocks_stream` opens a bidirectional stream described by a `WriteStreamConfig`:

| Method                      | Default | Description                                                               |
|-----------------------------|---------|---------------------------------------------------------------------------|
| `new(stream_name)`          |         | The stream to write to                                                    |
| `with_stream_origin`        | empty   | Tells apart the streams with the same name                                |
| `with_feedback_id_prefix`   | none    | The prefix of the feedback IDs, see below                                 |
| `with_buffer_size`          | 100     | The capacity of the queue of the messages which aren't sent yet           |

`write_message` puts a message into the queue of the stream and waits if the queue is full. It returns
the feedback ID of the message: the sequence number of the message in the write stream, starting from zero, with
the configured prefix, e.g. `writer-0`.

A request which is larger than `max_message_size` isn't put into the queue: `write_message` and `write_block` return
`Error::WriteRequestTooLarge`, and the stream stays open for other requests.

The service accepts whole blocks with payloads which aren't empty or compressed, and the heights of the blocks of
a stream have to be sequential: the first one is the height after the [`js_last` cursor](#cursors).

The service answers every written message with a `WriteResponse`, which `next_response` returns:

| Field            | Description                                                                                 |
|------------------|---------------------------------------------------------------------------------------------|
| `feedback_id`    | The feedback ID of the message the response is for                                          |
| `status`         | The status of the write: a value of `proto::write_blocks_response::write_feedback::Status`  |
| `error_message`  | The description of an error, if any                                                         |
| `message_id`     | The ID of the message, if the service has reported it                                       |
| `write_sequence` | The sequence number of the write in the call, starting from one                             |
| `stream_name`, `stream_origin` | The stream the message is written to                                          |

The most important statuses:

| `Status`                               | Meaning                                                                    |
|----------------------------------------|----------------------------------------------------------------------------|
| `WriteOk`                              | The block is stored                                                        |
| `WriteSkipped`                         | The height isn't above the head of the stream, so the block isn't written. The service decides it by the height alone and doesn't compare the payload with the stored block; `error_message` has the height of the head |
| `WriteDropped`                         | The block is higher than the expected one, or its previous hash is wrong: read the cursor and continue from it |
| `WriteBackendUnavailable`, `WriteStreamUnavailable` | The block isn't written for now: retry after a delay          |
| `WriteAccessDenied`, `WriteUnknownStream` | Check the token and the name of the stream                              |
| `WriteBadRequest`, `WriteParsingErr`, `WriteValidationErr`, `WriteIncompatiblePayloadFormat` | The message is wrong |

A block is written only when the service has answered it with `WriteOk`. A stream which is closed before
the response, e.g. because the connection is lost, hasn't confirmed the write:

```rust
use block_client_rs::proto::block_message::Format;
use block_client_rs::proto::write_blocks_response::write_feedback::Status;
use block_client_rs::{BlockMessage, BlockMessageId, BlockWriter, Config, WriteStreamConfig};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

async fn write(height: u64, payload: Vec<u8>) -> Result<(), BoxError> {
    let config = Config::new("http://producer004.nats.backend.aurora.dev:4300", "auth_token");
    let stream_config = WriteStreamConfig::new("v2_mainnet_near_blocks").with_feedback_id_prefix("writer");
    let mut stream = BlockWriter::new(&config)?.write_blocks_stream(stream_config).await?;

    let block_message = BlockMessage::new(BlockMessageId::whole(height), Format::PayloadNearBlockV2, payload);
    let feedback_id = stream.write_message(block_message).await?;

    // `None` is the end of the stream: the service hasn't answered the block.
    let response = stream
        .next_response()
        .await
        .ok_or("the stream is closed before the write is confirmed")??;

    if response.feedback_id != feedback_id {
        return Err(format!("a response to `{}` instead of `{feedback_id}`", response.feedback_id).into());
    }
    if response.status != Status::WriteOk {
        return Err(format!("the block isn't written: {} ({})", response.status, response.error_message).into());
    }

    // Signals to the service that there will be no more blocks. The responses can still be received.
    stream.finish();

    Ok(())
}
```

The service ends a write call with a gRPC status, even if the writing is finished by the caller: the last item of
the responses is an `Error::Status` with the `Unavailable` code, and the stream is over after it. So after `finish`
it's enough to receive the responses to the written messages.

To write blocks and receive the responses in different tasks, split the stream into its halves. Dropping the sender
finishes the writing as well.

The status at the end of the responses is the same for a finished writing and for a lost connection. So the blocks
are written only if every feedback ID returned by `write_message` has got its `WriteOk`.

The responses have to be received while the blocks are being written: the service stops reading the blocks when
its responses aren't taken. So if the responses aren't received to the end, the writing is stopped as well.

```rust
use std::collections::HashSet;

use block_client_rs::proto::write_blocks_response::write_feedback::Status;
use block_client_rs::{BlockMessage, BlocksWriteStream, Error, WriteResponseStream};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

async fn write_all(stream: BlocksWriteStream, blocks: Vec<BlockMessage>) -> Result<(), BoxError> {
    let (mut sender, responses) = stream.split();

    // Writes the blocks and returns their feedback IDs. The sender is dropped at the end of the task, which
    // finishes the writing.
    let writing = tokio::spawn(async move {
        let mut feedback_ids = HashSet::new();

        for block_message in blocks {
            feedback_ids.insert(sender.write_message(block_message).await?);
        }

        Ok::<_, Error>(feedback_ids)
    });

    // Receives the responses while the blocks are being written.
    let (confirmed, end) = match confirmations(responses).await {
        Ok(received) => received,
        Err(error) => {
            // Nobody receives the responses anymore, so the writing is stopped instead of waiting forever.
            writing.abort();
            return Err(error);
        }
    };

    match writing.await? {
        Ok(written) if written.is_subset(&confirmed) => Ok(()),
        // A request the stream hasn't accepted, e.g. a too large one.
        Err(error) if !matches!(error, Error::Closed) => Err(error.into()),
        // The call has ended before all the blocks are confirmed: its end is the reason, e.g. a lost connection.
        _ => Err(end.map_or_else(
            || BoxError::from("the stream is closed before the writes are confirmed"),
            BoxError::from,
        )),
    }
}

/// Receives the responses to the end of the call. Returns the feedback IDs of the written blocks and the status
/// the call has ended with.
async fn confirmations(mut responses: WriteResponseStream) -> Result<(HashSet<String>, Option<Error>), BoxError> {
    let mut confirmed = HashSet::new();

    loop {
        match responses.next().await {
            Some(Ok(response)) if response.status == Status::WriteOk => {
                confirmed.insert(response.feedback_id);
            }
            Some(Ok(response)) => {
                return Err(format!(
                    "block `{}` isn't written: {} ({})",
                    response.feedback_id, response.status, response.error_message
                )
                .into());
            }
            // The status the call has ended with: the stream is over after it.
            Some(Err(end @ Error::Status(_))) => return Ok((confirmed, Some(end))),
            // Any other error is about one response, and the stream isn't over after it.
            Some(Err(error)) => return Err(error.into()),
            None => return Ok((confirmed, None)),
        }
    }
}
```

A request which differs from the configuration of the stream, e.g. for another stream or with its own feedback ID,
is written with `write_block(WriteBlockRequest::new(stream_name, block_message))`.

## Messages

The client is a transport: a payload is a sequence of bytes, which is passed between the caller and the service as it
is. The client doesn't parse, check or decompress it. The same is true for the values which describe the payload in
the protocol: they are passed in both directions without interpretation.

The read and write APIs use `BlockMessage<Vec<u8>>`, abbreviated as `BlockMessage`. To keep the message metadata
with a decoded payload, call `message.try_decode_with(decode)` to produce a `BlockMessage<T>`. Your decoder receives
the whole raw message, and the returned metadata describes the original serialized payload.

| Field of `BlockMessage` | Description                                                                              |
|-------------------------|------------------------------------------------------------------------------------------|
| `id`                    | ID of the message: `kind` (a whole block, a header, a chunk), `height` and `shard_id`     |
| `format`                | Format of the payload                                                                    |
| `compression`           | Compression of the payload                                                               |
| `zstd_dict_sha3_hash`   | ID of the zstd dictionary the payload is compressed with                                 |
| `payload`               | The payload                                                                              |

`BlockMessage::new(id, format, payload)` creates a message with a payload which isn't compressed, and
`BlockMessageId::whole(height)` is the ID of a whole block.

**Values of the protocol.** `kind`, `format` and `compression` are values of the enums of the protocol
(`proto::block_message::{Kind, Format, Compression}`) wrapped into `EnumOrUnknown`. A value which is added to
the protocol later is received and sent as well. The status of a write, the kinds of the errors of the service and
the format of a stream are such values too.

```rust
use block_client_rs::BlockPayloadFormat;
use block_client_rs::proto::block_message::Format;

fn main() {
    // A value is created from a variant of the enum and compared with it.
    let format = BlockPayloadFormat::from(Format::PayloadNearBlockV2);
    assert_eq!(format, Format::PayloadNearBlockV2);
    assert_eq!(format.known(), Some(Format::PayloadNearBlockV2));

    // A value which isn't known to this version of the client is kept as a number.
    let new_format = BlockPayloadFormat::from_i32(1000);
    assert_eq!(new_format.known(), None);
    assert_eq!(new_format.value(), 1000);
}
```

**Compression.** The service compresses the payloads only if a request allows it with
`DeliverySettings::with_allow_compression`. Then it's up to the caller to decompress them according to
`BlockMessage::compression`. For the compression with dictionaries the service sends the dictionaries in the stream:
they aren't items of the stream, `BlocksStream::zstd_dict` returns them by `BlockMessage::zstd_dict_sha3_hash`.

## Errors

All the operations return `block_client_rs::Error`:

| Variant                | Meaning                                                                                    |
|------------------------|--------------------------------------------------------------------------------------------|
| `InvalidConfig`        | A setting is out of range, the URL or token is invalid, or `https://` requires TLS support |
| `Status`               | A request has failed with the gRPC status, including the failures of the connection        |
| `Service`              | The service has answered a request with an error, which has a `kind` and a `description`   |
| `InvalidResponse`      | The service has sent a response which doesn't conform to the protocol, e.g. a message without an ID |
| `WriteRequestTooLarge` | A write request is larger than `max_message_size`: it isn't sent, the stream stays open    |
| `Closed`               | The write stream is finished by the caller or terminated by the service                    |

Every request of the protocol has its own kinds of errors, so the `kind` of `Error::Service` is a `ServiceErrorKind`:
a value of the `Kind` enum of the request the error is returned for. It's compared with a variant of that enum.

| Request                             | `ServiceErrorKind`  | Enum of the kinds                                 |
|-------------------------------------|---------------------|---------------------------------------------------|
| `BlockReader::get_block_stream`     | `ReceiveBlocks`     | `proto::receive_blocks_response::error::Kind`     |
| `BlockReader::get_block_message`    | `GetBlockMessage`   | `proto::get_block_message_response::error::Kind`  |
| `BlockReader::list_block_streams`   | `ListBlockStreams`  | `proto::list_block_streams_response::error::Kind` |
| `CursorReader::get_cursor_position` | `GetCursorPosition` | `proto::get_cursor_position_response::error::Kind`|

The errors of a stream of blocks, e.g. an unknown stream, are items of the stream. For a wrong token the service
sends such an error and also ends the call with the `Unauthenticated` status, so the stream yields both. Writing has
no such errors: the result of a write is the `status` of its `WriteResponse`.

```rust
use block_client_rs::proto::receive_blocks_response::error::Kind;
use block_client_rs::{BlocksStream, Error};

async fn read(mut blocks: BlocksStream) {
    while let Some(item) = blocks.next().await {
        match item {
            Ok(block_message) => println!("{:?}", block_message.id),
            Err(Error::Service { kind, description }) if kind == Kind::CatchupRequired => {
                println!("the start target isn't available yet: {description}");
            }
            // A status is the last item of the stream: reconnect.
            Err(Error::Status(status)) => println!("the stream is broken: {status}"),
            Err(e) => println!("{e}"),
        }
    }
}
```

## Configuration

`Config::new(url, token)` creates a config with the default settings of the connection. The fields are public:

| Field                    | Default                  | Description                                                         |
|--------------------------|--------------------------|---------------------------------------------------------------------|
| `url`                    | `http://localhost:4300`  | URL of the block service                                            |
| `token`                  | empty                    | Authorization token, sent as a bearer token with every request      |
| `connection_window_size` | 64 MiB                   | HTTP/2 connection-level flow control window size in bytes           |
| `stream_window_size`     | 64 MiB                   | HTTP/2 stream-level flow control window size in bytes               |
| `request_timeout`        | 10 seconds               | Timeout of a request; for a stream, of opening it                   |
| `connect_timeout`        | 10 seconds               | Timeout of establishing a connection                                |
| `tcp_keepalive`          | 30 seconds               | Idle time before a connection is probed, zero disables the probes   |
| `buffer_size`            | 1024                     | Capacity of the queue of pending requests (the number of requests)  |
| `max_message_size`       | 1 GiB                    | Max size of a GRPC message in bytes                                 |

All the numeric fields except `connect_timeout` and `tcp_keepalive` must be greater than zero, otherwise a client
isn't created. There are upper limits as well: 2³¹ − 1 bytes for the window sizes, which is the limit of HTTP/2,
and `usize::MAX / 8` requests for `buffer_size` and for the queue of a write stream, which is the limit of a Tokio
channel.

With `tcp_keepalive` the operating system probes an idle connection and closes it if the probes aren't answered:
about a minute after a connection is silently lost, a stream on it ends with an `Error::Status` instead of waiting
forever. The probes check the connection to the closest peer only, e.g. to a proxy in front of the service.

`Config` implements `Serialize` and `Deserialize`, so it can be a part of the config file of an application.
The timeouts and `tcp_keepalive` are `Duration`s, which are (de)serialized as numbers of whole seconds;
`tcp_keepalive` is optional in a file. A duration with a fraction of a second, e.g. 500 ms, can't be serialized:
it's an error instead of a file with another value. The `Debug` output of a config doesn't contain the token.

The scheme of the URL has to be `http` or `https`, and the URL has to have a host: any other URL, e.g. with
a misspelled `htps://`, is rejected with `Error::InvalidConfig`, because `tonic` would connect to it without
encryption. A `unix:` URL of a Unix domain socket is accepted as well.

### TLS

An `https://` URL needs one of the TLS features, see [Installation](#installation). Without them such a URL is
rejected with `Error::InvalidConfig`, because `tonic` would connect to it without encryption.

The root certificates are the ones of the enabled features of this crate, whatever features of `tonic` the other
dependencies of an application enable: with `tls-webpki-roots` alone the client doesn't need the certificates of
the system. With both features the certificates of both sources are trusted, and the ones of the system have to
exist.

### One connection for several clients

Every client created with `new` opens its own connection. If the services listen on the same address, the clients
can share one: create them from clones of a channel.

```rust
use block_client_rs::{BlockReader, BlockWriter, Config, CursorReader};

fn clients(config: &Config) -> block_client_rs::Result<(BlockReader, BlockWriter, CursorReader)> {
    let channel = config.channel()?;
    let reader = BlockReader::from_channel(channel.clone(), &config.token, config.max_message_size)?;
    let writer = BlockWriter::from_channel(channel.clone(), &config.token, config.max_message_size)?;
    let cursors = CursorReader::from_channel(channel, &config.token, config.max_message_size)?;

    Ok((reader, writer, cursors))
}
```

`from_channel` takes any `tonic` channel, so it's also the way to use a connection with custom settings.

## Examples

| Example          | Description                                                                               |
|------------------|-------------------------------------------------------------------------------------------|
| `client_read`    | Prints the descriptions of the messages received from a stream                            |
| `client_streams` | Prints the streams of the service                                                         |
| `client_write`   | Writes a message with a whole block to a stream and prints the response of the service    |

```shell
cargo run --example client_read -- --url http://localhost:4300 --token <TOKEN> --stream-name <STREAM>
```

```shell
cargo run --example client_streams -- --url http://localhost:4300 --token <TOKEN>
```

```shell
cargo run --example client_write -- --url http://localhost:4300 --token <TOKEN> \
    --stream-name <STREAM> --height <HEIGHT> --format PAYLOAD_NEAR_BLOCK_V2 --payload-path <FILE>
```

`client_write` sends the payload as it is in the file, so it has to be already serialized in the given format.
The format is its name in the protocol or its number. The command succeeds if the service answers with `WriteOk`
or `WriteSkipped`. For a skipped block it prints the reason given by the service: the block isn't written, because
its height isn't above the head of the stream.

Pass `--stream-origin <ORIGIN>` to `client_read` or `client_write` when the endpoint requires it.

## Upgrading from 0.1

The API of the crate is redesigned in `0.2`. The most common replacements are below, and the full list of
the changes is in the [changelog](CHANGELOG.md).

| `0.1`                                                      | `0.2`                                                              |
|------------------------------------------------------------|--------------------------------------------------------------------|
| `block_client_rs::types::…`, `block_client_rs::stream::…`  | everything is imported from the root of the crate                  |
| `types::proto`                                             | `proto`                                                            |
| `BlockClient::new(config)`                                 | `BlockReader::new(&config)`                                        |
| `BlocksRequestBuilder::new().with_stream_name(name)….build()` | `BlocksRequest::new(name)…`                                     |
| `blocks.next().await` returns `Result`, the end is an error | `blocks.next().await` returns `Option<Result>`, the end is `None` |
| the `ReadStream` trait has to be imported                  | no trait is needed                                                 |
| `anyhow::Error`                                            | `block_client_rs::Error`                                           |
| `message.height`                                           | `message.id.height`                                                |
| `BlockPayloadFormat::NearBlockV2`                          | `Format::PayloadNearBlockV2` from `proto::block_message`           |
| `StartPolicy::StartExactlyOnTarget(height)`                | `StartPolicy::StartExactlyOnTarget(BlockMessageId::whole(height))` |
| `DeliverySettings { allow_compression: 1, .. }`            | `DeliverySettings::new().with_allow_compression(Compression::Zstd)` |
| `Config { request_timeout: 10, .. }`                       | `Config { request_timeout: Duration::from_secs(10), .. }`          |
| `Config::stream_name`                                      | removed: the name is passed to `BlocksRequest::new`                |

The files of the configs stay the same: the timeouts are still numbers of seconds, and an unknown `stream_name` is
ignored.

## Development

```shell
cargo fmt --check
cargo clippy --all-targets
cargo test
```

The tests run against an in-process mock of the block service, see `tests/common`.

The code of the protocol in `src/generated` is generated from the `.proto` definitions of the `proto` git submodule.
The `proto` test checks that the code is generated from the current definitions, so the tests need the submodule:

```shell
git submodule update --init
```

The test compares the checksum of the definitions, not the output of the generator, so it doesn't depend on
the version of the generator. The file also has the checksum of its code, so the test fails if the code is edited
by hand. After a change of the definitions the code is regenerated with the command below, which needs `protoc`:

```shell
UPDATE_GENERATED=1 cargo test --test proto
```

The [API documentation](https://aurora-is-near.github.io/block-client-rs/) is built from the doc comments of the code:

```shell
cargo doc --no-deps --all-features --open
```

Every public item has to be documented, which is checked by the `missing_docs` lint. CI builds the documentation for
every pull request, where a broken link is an error, and publishes the documentation of the `main` branch to GitHub
Pages.

## License

[CC0 1.0 Universal](LICENSE)
