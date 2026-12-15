# Changelog

All notable changes to this project will be documented in this file.
The project adheres to [Semantic Versioning](http://semver.org/spec/v2.0.0.html).

## Unreleased

### Added

- The `block-fetcher` binary, built with the new `cli` feature: it fetches a block by its height or the blocks of
  an inclusive range of heights and saves them as JSON to a file or to stdout.
  - The payloads are decoded: the saved JSON has the blocks themselves. The formats the service has are decoded,
    `PAYLOAD_NEAR_BLOCK_V2` (the JSON of a block from its LZ4 frame) and `PAYLOAD_AURORA_BLOCK_V2` (a block
    converted from CBOR). A payload which can't be decoded is an error, and `--raw` saves the payloads as they
    are received, in Base64.
  - A range is checked against the earliest and the latest blocks of its stream before it's fetched, so
    the utility doesn't wait for the blocks which don't exist yet and doesn't save a range without its start.
    The blocks of a stream may be removed while a range is being fetched. While the service sends nothing,
    the stream is checked every `--check-interval`, 30 seconds by default: the range fails if the stream has no
    height of its rest anymore and no block which is already sent comes in the same time after that, a block
    which is only slow is waited for, and a warning tells that the output may lack the blocks below the earliest
    one. The stream of blocks is read while the stream is checked, and a check which isn't answered in time is
    made again. `--block-timeout` limits the whole wait for one block, for the first one from the request for
    the range.
  - The token is taken from the `BLOCK_FETCHER_TOKEN` environment variable.
  - The dependencies of the binary are optional, so the library doesn't get them, and the library still knows
    nothing about the content of the payloads.

## 0.2.0 - 2026-12-09

The API of the crate is redesigned, so this release is not compatible with `0.1.x`.

### Breaking changes

#### Structure of the crate

- The public API is the root of the crate and the `proto` module. The `types` and `stream` modules don't exist
  anymore: everything is imported from the root, e.g. `block_client_rs::BlocksRequest`. `types::proto` is `proto`.
- `BlockClient` is renamed to `BlockReader`. `BlockReader::new` takes `&Config`, `get_block_stream` takes `&self`.
- `BlocksRequestBuilder` is removed: a request is created with `BlocksRequest::new(stream_name)` and changed with
  its `with_*` methods. `BlocksRequest`, `DeliverySettings` and the policies are `#[non_exhaustive]`, so the settings
  are created with `DeliverySettings::new().with_allow_compression(..)`.
- The server side of the protocol in `proto` is available only with the `server` feature.

#### Streams and errors

- All the operations return `block_client_rs::Error` instead of `anyhow::Error`. The error tells a wrong config
  (`InvalidConfig`), a failed request (`Status`), an error returned by the service (`Service` with its `kind` and
  `description`) and a response which doesn't conform to the protocol (`InvalidResponse`). The kind of an error of
  the service is a value of the enum of the request the error is returned for.
- The end of a stream of blocks is not an error anymore. `BlocksStream` implements `Stream`, and
  `BlocksStream::next` returns `Option<Result<BlockMessage>>`: `None` is the end of the stream. Before, the end was
  reported with the `The stream is finished` and `Stream is empty` errors. `BlocksStream::done_description` tells if
  the stream has been finished by the service.
- The `ReadStream` trait is removed.

#### Messages

The client doesn't know anything about the content of the messages anymore: a message is passed between the caller
and the service as it is.

- `BlockPayloadFormat` is not an enum of the formats known to the client, but a value of the `Format` enum of
  the protocol wrapped into `EnumOrUnknown`: `BlockPayloadFormat::from(Format::PayloadNearBlockV2)`. The values which
  are unknown to the client are received and can be written as well. Before, they were received as `Unknown`.
- `BlockMessage` has the full ID of the message instead of `height`: `id: BlockMessageId` with `kind`, `height`
  and `shard_id`. Before, the kind and the shard were dropped on reading.
  A message with a whole block is created with `BlockMessage::new(BlockMessageId::whole(height), format, payload)`.
- `BlockMessage` has the `compression` and `zstd_dict_sha3_hash` fields. Before, they were dropped on reading, so
  a payload compressed by the service couldn't be distinguished from a raw one.
- A message the service sends without an ID is an `Error::InvalidResponse`, both in a stream and as a single
  message. Before, it was received as the block of height 0. An ID the service has sent is taken as it is, also
  the one of the whole block of height 0.
- The targets of `StartPolicy` and `StopPolicy` are `BlockMessageId` instead of the height of a whole block.
- `DeliverySettings::allow_compression` is `BlockPayloadCompression` instead of `i32`.

#### Config

- `Config::request_timeout` and `Config::connect_timeout` are `Duration` instead of a number of seconds. They are
  still (de)serialized as numbers of whole seconds, so the config files stay the same. A duration with a fraction
  of a second can't be serialized: it's an error instead of a file with another value.
- `Config::stream_name` is removed: the client didn't use it. The name of a stream is passed to `BlocksRequest::new`
  or `WriteStreamConfig::new`.
- A config with zeros in `connection_window_size`, `stream_window_size`, `request_timeout`, `buffer_size` or
  `max_message_size`, and a token which can't be sent as a GRPC metadata value are rejected with an error. So are
  the window sizes above 2³¹ − 1, the limit of HTTP/2, and a `buffer_size` above the limit of a Tokio channel.
  Before, such values led to panics, hanging streams or requests which always fail.
- An `https://` URL is rejected if the crate is built without a TLS feature. Before, the client connected to such
  a URL without encryption.
- A URL with a scheme other than `http` and `https`, e.g. a misspelled `htps://`, without a scheme or without
  a host is rejected. Before, the client connected to a URL with an unknown scheme without encryption. A `unix:`
  URL of a Unix domain socket is still accepted.

### Added

- Writing blocks to the stream, ported from the copy of the crate in `borealis-rs`: `BlockWriter` opens
  a `BlocksWriteStream` described by a `WriteStreamConfig`, the service answers every written message with
  a `WriteResponse`. The differences from the copy:
  - `BlockWriter::new` takes `&Config`, `write_blocks_stream` takes `&self`. `BlockWriter::from_channel` is always
    available, takes the token as `&str` and returns a `Result`. There is no `grpc-test-server` feature: the server
    side of the protocol is enabled with the `server` feature.
  - `write_message` returns the feedback ID of the request. A message is written as it is, so a format which isn't
    known to the client is not an error.
  - `next_response` returns `Option<Result<WriteResponse>>` instead of the response of the protocol; `None` is
    the end of the stream.
  - `finish` returns nothing, and finishing a stream twice is not an error. Writing to a stream which is finished
    or terminated by the service is an `Error::Closed`.
  - A request which is larger than `max_message_size` is rejected by `write_message` and `write_block` with
    `Error::WriteRequestTooLarge` before it's sent, and the stream stays open. Before, such a request was accepted
    and then terminated the whole write stream with an `Internal` status.
  - `WriteStreamConfig::with_buffer_size` rejects a size above the limit of a Tokio channel instead of a panic
    when the stream is opened.
  - `BlocksWriteStream::split` returns the halves of the stream, `BlocksWriteSender` and `WriteResponseStream`, which
    can be used in different tasks.
  - The `WriteStream` trait and `WriteBlockRequestBuilder` are removed, a request is created with
    `WriteBlockRequest::new(stream_name, message)`.
  - `WriteResponse` has `message_id: Option<BlockMessageId>` instead of `block_height`. A feedback without the ID of
    a message is not an error, so the status and the error message of the service aren't lost.
  - `WriteStatus` is a value of the `Status` enum of the protocol wrapped into `EnumOrUnknown`:
    `response.status == Status::WriteOk`. An unknown status is kept instead of being replaced with `WriteUnknownErr`.
- All the requests and settings of the protocol are supported:
  - `BlockReader::get_block_message` reads a single message, `BlockReader::list_block_streams` returns
    the descriptions of the streams, and `CursorReader::get_cursor_position` returns the position of a cursor.
  - A request for a stream of blocks has the origin of the stream, a filter of the messages (`StreamFilter`:
    headers and shards), the required format of the payloads, the delivery settings for a catchup and the IDs of
    the cached zstd dictionaries.
  - `BlocksStream::catchup_in_progress` tells if the last received message is delivered during a catchup.
  - `BlocksStream::request_id` and `BlocksWriteStream::request_id` return the ID the service assigns to
    a streaming request (the `x-reqid` header).
- `BlockMessage` is generic over the payload: `BlockMessage<T>`. The clients read and write `BlockMessage<Vec<u8>>`,
  which is the default, and `BlockMessage::try_decode_with` applies a decoder of the caller to a received message and
  returns a message with the decoded payload and the same ID, format and compression. The decoded payload can
  borrow from the message.
- `BlockReader::from_channel`, `CursorReader::from_channel` and `Config::channel`: the clients can share one
  connection. The clients are `Clone`.
- `Config::new(url, token)` creates a config with the default settings of the connection, and `Config::default()`
  is a working configuration. Before, all numeric fields of the default config were zeros.
- `Config::tcp_keepalive` enables the TCP keepalive, 30 seconds by default: a stream on a silently lost connection
  ends with an error instead of waiting forever. The field is optional in a serialized config.
- TLS for `https://` URLs with the `tls` (`tls-native-roots`) and `tls-webpki-roots` features. The root
  certificates are chosen by the features of this crate, whatever features of `tonic` the other dependencies of
  an application enable.
- `BlocksStream::zstd_dict` returns the zstd dictionaries sent by the service. Before, a dictionary sent by
  the service was reported as an error.
- `Clone`, `Copy`, `PartialEq` and `Eq` implementations for the request and message types where possible.
- The `client_write` and `client_streams` examples. `client_write` fails unless the service answers that the block
  is written or skipped, and prints the reason of a skip. `client_read` and `client_write` take `--stream-origin`.
- Unit tests, integration tests with a mock of the block service, and a CI workflow.
- The [API documentation](https://aurora-is-near.github.io/block-client-rs/): CI builds it from the doc comments and
  publishes the documentation of the `main` branch to GitHub Pages. Every public item of the crate is documented,
  which is checked by the `missing_docs` lint.

### Changed

- Neither `protoc` nor the `proto` submodule are needed to build the crate: the code of the protocol is checked in
  to `src/generated`. The `proto` test checks that the code is generated from the current `.proto` definitions and
  isn't edited by hand, and regenerates it. Only the `blocksapi` package of the definitions is used.
- The library doesn't depend on `anyhow`, `clap`, `chrono` and the server part of `tonic` anymore; `anyhow` isn't
  a part of the API. The error type is derived with `thiserror`.
- The `client` binary is moved to `examples` as `client_read`: `cargo run --example client_read`.
- The `Debug` output of `Config` doesn't contain the token.

### Fixed

- `clippy` errors with the current stable toolchain; the code is formatted with `rustfmt`.
- The example was spinning in a hot loop after the stream had been closed.
- The usage example in the README.

## 0.1.5 - 2026-10-12

### Breaking changes

- The `types::bus_message` module, added in `0.1.4`, is removed: `BusMessage` with its `Envelope` and the `Payload`
  trait with its implementation for `NEARBlock`. The crate has no types for the deserialization of the payloads of
  the blocks anymore.

### Changed

- The dependencies of the removed module are removed as well: `aurora-refiner-types`, `hex`, `lz4`, `num-derive`,
  `num-traits`, `rand`, `serde_cbor` and `serde_json`.
- The `proto` submodule is updated to the definitions of the payloads for nearcore 2.13.0. The `blocksapi` package,
  the only one which is included into the crate, isn't changed.
- The `client` binary doesn't deserialize the received blocks anymore: it prints their heights only.

## 0.1.0 - 2025-01-13

- Initial release with a possibility to read blocks from the stream.
