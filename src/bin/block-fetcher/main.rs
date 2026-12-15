//! Fetches blocks of a stream of the block service and saves them as JSON: a block by its height
//! or all the blocks of a range of heights.
//!
//! ```shell
//! block-fetcher --url http://localhost:4300 --stream-name <STREAM> --blocks 42
//! block-fetcher --url http://localhost:4300 --stream-name <STREAM> --blocks 100-200 \
//!     --output blocks.json
//! ```
//!
//! The token is taken from the `BLOCK_FETCHER_TOKEN` environment variable. It can be given with
//! `--token` as well, but a command line is visible to the other users of the machine and is
//! printed by `cargo run`.
//!
//! The blocks are printed to stdout unless `--output` is given. A block is saved as a JSON object,
//! and a range as a JSON array of such objects, also if the range has one block:
//!
//! ```json
//! {
//!   "id": {
//!     "kind": "MSG_WHOLE",
//!     "height": 42,
//!     "shard_id": 0
//!   },
//!   "format": "PAYLOAD_NEAR_BLOCK_V2",
//!   "compression": "COMPRESSION_NONE",
//!   "zstd_dict_sha3_hash": null,
//!   "payload": {"block":{"header":{"height":42}},"shards":[]}
//! }
//! ```
//!
//! `payload` is the block itself, decoded from the payload of the message, see [`payload`] for
//! the formats which are decoded. A payload which can't be decoded is an error. With `--raw`
//! the payloads aren't decoded: they are saved as the service has sent them, encoded with Base64,
//! as `payload_base64`.
//!
//! The values of the protocol are saved by their names in the protocol, or by their numbers if
//! this version of the client doesn't know them. `format` and `compression` describe the payload
//! as the service has sent it.
//!
//! A range may have heights without blocks: they are skipped. Both ends of a range have to be
//! between the earliest and the latest blocks of the stream, as the service lists them, so
//! the utility neither waits for the blocks which don't exist yet nor returns a part of a range
//! silently. The blocks may be removed from the stream while the range is being fetched, so
//! the range is checked again whenever the service sends nothing for `--check-interval`. A range
//! whose rest isn't in the stream anymore fails if no block which is already sent comes in
//! the same time after that, see [`range`].

use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::str::FromStr;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use block_client_rs::proto::block_message::{Compression, Format, Kind};
use block_client_rs::{
    BlockMessage, BlockMessageId, BlockMessageRequest, BlockReader, BlockStreamInfo, BlocksRequest,
    Config, EnumOrUnknown, Error, StartPolicy, StopPolicy,
};
use clap::Parser;
use serde::Serialize;
use serde::ser::{SerializeSeq as _, Serializer as _};
use serde_json::value::RawValue;

use crate::range::{Confirmed, NoBlock, RangeBlocks, Service};

mod payload;
mod range;

/// Environment variable the token is taken from if `--token` isn't given, so the token doesn't
/// have to be a part of the command line.
const TOKEN_VARIABLE: &str = "BLOCK_FETCHER_TOKEN";
/// The default of `--check-interval`, in seconds. The service sends the next block of a range at
/// once when it has one, so a longer wait is a large block on a slow connection or a range which
/// isn't in the stream anymore.
const DEFAULT_CHECK_INTERVAL: &str = "30";
/// The longest time of `--check-interval` and `--block-timeout`: a year.
const MAX_WAIT: Duration = Duration::from_hours(365 * 24);
/// Why a range isn't fetched if its stream is closed, but not finished by the service.
const CLOSED_STREAM: &str = "the stream is closed before the service has finished it";

/// Fetches blocks of a stream of the block service and saves them as JSON
// `Debug` isn't derived: the arguments have the token.
#[derive(Parser)]
#[command(name = "block-fetcher", version)]
struct Args {
    /// URL of the block service, e.g. `http://localhost:4300`
    #[arg(long)]
    url: String,
    /// Authorization token. Prefer the variable: a command line is visible to other users
    // A token may start with hyphens. Without `allow_hyphen_values` such a token is taken for
    // an unknown option, and the error about that option prints it.
    #[arg(
        long,
        env = TOKEN_VARIABLE,
        hide_env_values = true,
        allow_hyphen_values = true
    )]
    token: String,
    /// Name of the stream to fetch the blocks from
    #[arg(long)]
    stream_name: String,
    /// Origin of the stream, if the endpoint requires it
    #[arg(long, default_value = "", hide_default_value = true)]
    stream_origin: String,
    /// Height of the block to fetch, e.g. `42`, or an inclusive range of heights, e.g. `100-200`
    #[arg(long, value_name = "HEIGHT|FROM-TO")]
    blocks: Blocks,
    /// File to save the blocks to. They are printed to stdout if it isn't given
    #[arg(long, short)]
    output: Option<PathBuf>,
    /// Save the payloads as the service has sent them, encoded with Base64, instead of decoding
    /// them into the JSON of the blocks
    #[arg(long)]
    raw: bool,
    /// How long to wait for the next block of a range before checking that the stream still has
    /// the rest of the range, in seconds, e.g. `30` or `0.5`. The utility goes on waiting if it
    /// has. If it hasn't, a block which is already sent is waited for as long, then the range fails
    #[arg(
        long,
        value_name = "SECONDS",
        default_value = DEFAULT_CHECK_INTERVAL,
        value_parser = parse_seconds
    )]
    check_interval: Duration,
    /// Fail a range if the next block of it isn't received in this time, in seconds, whatever
    /// the reason is: for the first block it's the time from the request for the range. By
    /// default a block is waited for as long as the stream has the rest of the range
    #[arg(long, value_name = "SECONDS", value_parser = parse_seconds)]
    block_timeout: Option<Duration>,
}

/// Parses a time of a wait as a number of seconds, which may have a fraction. A time which is
/// longer than [`MAX_WAIT`] is rejected: a moment which is that far away may be not representable.
fn parse_seconds(value: &str) -> Result<Duration, String> {
    let seconds = value
        .parse()
        .ok()
        .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
        .filter(|seconds| !seconds.is_zero() && *seconds <= MAX_WAIT);

    seconds.ok_or_else(|| {
        format!(
            "`{value}` is not a number of seconds which is above zero and at most {}",
            MAX_WAIT.as_secs()
        )
    })
}

impl Args {
    /// Creates a request for the whole block with the height.
    fn message_request(&self, height: u64) -> BlockMessageRequest {
        BlockMessageRequest::new(self.stream_name.as_str(), BlockMessageId::whole(height))
            .with_stream_origin(self.stream_origin.as_str())
    }

    /// Creates a request for the whole blocks with the heights from `from` to `to`, both
    /// included. The service finishes such a stream itself.
    fn range_request(&self, from: u64, to: u64) -> BlocksRequest {
        BlocksRequest::new(self.stream_name.as_str())
            .with_stream_origin(self.stream_origin.as_str())
            // There may be no block with the first height of the range. The caller checks that
            // the stream has started from the first block of the range.
            .with_start_policy(StartPolicy::StartOnClosestToTarget(BlockMessageId::whole(
                from,
            )))
            .with_stop_policy(StopPolicy::AfterTarget(BlockMessageId::whole(to)))
    }

    /// Name of the destination of the blocks for the messages to the user.
    fn destination(&self) -> String {
        self.output.as_ref().map_or_else(
            || "stdout".to_owned(),
            |path| format!("`{}`", path.display()),
        )
    }

    /// Opens the destination of the blocks. A file is created, or truncated if it exists.
    fn open_output(&self) -> Result<BufWriter<Box<dyn Write + Send>>, FetchError> {
        let output: Box<dyn Write + Send> = match &self.output {
            Some(path) => Box::new(File::create(path).map_err(|error| self.output_error(error))?),
            None => Box::new(io::stdout()),
        };

        Ok(BufWriter::new(output))
    }

    /// The stream for the messages to the user: its name, with its origin if it's given.
    fn stream(&self) -> String {
        if self.stream_origin.is_empty() {
            format!("`{}`", self.stream_name)
        } else {
            format!(
                "`{}` with the origin `{}`",
                self.stream_name, self.stream_origin
            )
        }
    }

    fn output_error<E: Into<io::Error>>(&self, error: E) -> FetchError {
        FetchError::Output {
            destination: self.destination(),
            error: error.into(),
        }
    }
}

/// The blocks to fetch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Blocks {
    /// The block with the height.
    One(u64),
    /// The blocks with the heights from `from` to `to`, both included.
    Range {
        /// The first height of the range.
        from: u64,
        /// The last height of the range, not less than the first one.
        to: u64,
    },
}

impl FromStr for Blocks {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let height = |height: &str| {
            height.parse::<u64>().map_err(|_| {
                format!(
                    "`{value}` is neither a height of a block, e.g. `42`, nor a range of heights, \
                     e.g. `100-200`"
                )
            })
        };

        let Some((from, to)) = value.split_once('-') else {
            return height(value).map(Self::One);
        };
        let (from, to) = (height(from)?, height(to)?);

        if from > to {
            return Err(format!(
                "the range is empty: its first height {from} is greater than its last height {to}"
            ));
        }

        Ok(Self::Range { from, to })
    }
}

/// Failure of the utility, described for its user.
#[derive(Debug, thiserror::Error)]
enum FetchError {
    /// The client can't be created from the arguments, e.g. the URL is invalid.
    #[error("{0}")]
    Client(Error),
    /// The requested block isn't received.
    #[error("failed to fetch block {height} of the stream {stream}: {error}")]
    Block {
        /// Height of the block.
        height: u64,
        /// The stream, see [`Args::stream`].
        stream: String,
        /// The error of the client.
        error: Error,
    },
    /// The payload of the requested block isn't decoded.
    #[error("failed to decode block {height} of the stream {stream}: {reason}")]
    Decode {
        /// Height of the block.
        height: u64,
        /// The stream, see [`Args::stream`].
        stream: String,
        /// Why the payload isn't decoded, see [`SavedBlock::new`].
        reason: String,
    },
    /// The streams of the service, which a range is checked against, aren't received.
    #[error("failed to get the streams of the service: {0}")]
    Streams(Error),
    /// The service doesn't list the stream of a range.
    #[error("the service has no stream {stream}")]
    UnknownStream {
        /// The stream, see [`Args::stream`].
        stream: String,
    },
    /// The service lists several streams with the name of the stream of a range.
    #[error(
        "the service has several streams {stream}, choose one of them with `--stream-origin`: \
         {origins}"
    )]
    AmbiguousStream {
        /// The stream, see [`Args::stream`].
        stream: String,
        /// The origins of the streams.
        origins: String,
    },
    /// The service lists the stream of a range without its earliest and latest blocks.
    #[error("the service reports no blocks in the stream {stream}")]
    EmptyStream {
        /// The stream, see [`Args::stream`].
        stream: String,
    },
    /// The service lists the stream of a range with only one of its earliest and latest blocks.
    #[error(
        "the service reports the {known} block of the stream {stream}, but not the {unknown} one, \
         so a range can't be checked against the stream"
    )]
    UnknownEnd {
        /// The stream, see [`Args::stream`].
        stream: String,
        /// The block the service reports: `earliest` or `latest`.
        known: &'static str,
        /// The block the service doesn't report.
        unknown: &'static str,
    },
    /// An end of a range isn't between the earliest and the latest blocks of the stream.
    #[error(
        "block {height} is outside of the stream {stream}, which has the blocks from {earliest} \
         to {latest}"
    )]
    OutOfStream {
        /// The end of the range.
        height: u64,
        /// The stream, see [`Args::stream`].
        stream: String,
        /// Height of the earliest block of the stream.
        earliest: u64,
        /// Height of the latest block of the stream.
        latest: u64,
    },
    /// The stream has lost the start of a range after the range has been checked, so the blocks
    /// the service has sent may be not all the blocks of the range.
    #[error(
        "the stream {stream} has lost block {from}, the start of the range, while the range was \
         being fetched: its earliest block is {earliest} now"
    )]
    StartLost {
        /// The first height of the range.
        from: u64,
        /// The stream, see [`Args::stream`].
        stream: String,
        /// Height of the earliest block of the stream.
        earliest: u64,
    },
    /// The stream has lost the rest of a range while the range was being fetched: all its blocks
    /// are above the range.
    #[error(
        "the stream {stream} doesn't have the blocks {from}-{to} anymore: its earliest block is \
         {earliest} now"
    )]
    RestLost {
        /// The first height of the rest of the range.
        from: u64,
        /// The last height of the range.
        to: u64,
        /// The stream, see [`Args::stream`].
        stream: String,
        /// Height of the earliest block of the stream.
        earliest: u64,
    },
    /// A check has found that the stream has lost the rest of a range, and what has happened
    /// since then has confirmed that: no block which was sent before has come.
    #[error("{loss}, and {confirmed}")]
    Lost {
        /// What the stream has lost: [`FetchError::EmptyStream`] or [`FetchError::RestLost`].
        loss: Box<Self>,
        /// What has confirmed the loss.
        confirmed: Confirmed,
    },
    /// The blocks of a range aren't received. Nothing is written.
    #[error("failed to fetch the blocks {from}-{to} of the stream {stream}: {reason}")]
    Range {
        /// The first height of the range.
        from: u64,
        /// The last height of the range.
        to: u64,
        /// The stream, see [`Args::stream`].
        stream: String,
        /// Why the blocks aren't received.
        reason: String,
    },
    /// The stream of the blocks of a range is over before the end of the range, when a part of
    /// the blocks is already written.
    #[error(
        "failed to fetch the blocks {from}-{to} of the stream {stream}: {reason}; the output is \
         incomplete: {destination} has the first {written} block(s) of the range"
    )]
    Incomplete {
        /// The first height of the range.
        from: u64,
        /// The last height of the range.
        to: u64,
        /// The stream, see [`Args::stream`].
        stream: String,
        /// Why the stream is over.
        reason: String,
        /// The number of the written blocks.
        written: u64,
        /// The destination of the blocks.
        destination: String,
    },
    /// The blocks can't be written to their destination.
    #[error("failed to write the blocks to {destination}: {error}")]
    Output {
        /// The destination of the blocks.
        destination: String,
        /// The error of the output.
        error: io::Error,
    },
}

/// Heights of the earliest and the latest blocks of a stream as the service lists them: it may
/// report none of them, for a stream without blocks, or only one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Listed {
    earliest: Option<u64>,
    latest: Option<u64>,
}

impl Listed {
    /// Finds the stream of the arguments among the streams the service lists.
    ///
    /// Streams of different origins may have the same name. Without `--stream-origin` such
    /// a name doesn't tell which of them the range has to be checked against, so it's an error.
    fn find(streams: &[BlockStreamInfo], args: &Args) -> Result<Self, FetchError> {
        let found: Vec<&BlockStreamInfo> = streams
            .iter()
            .filter(|listed| listed.name == args.stream_name)
            .filter(|listed| args.stream_origin.is_empty() || listed.origin == args.stream_origin)
            .collect();

        match found.as_slice() {
            [] => Err(FetchError::UnknownStream {
                stream: args.stream(),
            }),
            [listed] => Ok(Self {
                earliest: listed.state.earliest_message.map(|id| id.height),
                latest: listed.state.latest_message.map(|id| id.height),
            }),
            several => {
                let origins: Vec<String> = several
                    .iter()
                    .map(|listed| format!("`{}`", listed.origin))
                    .collect();

                Err(FetchError::AmbiguousStream {
                    stream: args.stream(),
                    origins: origins.join(", "),
                })
            }
        }
    }
}

/// Heights of the earliest and the latest blocks of a stream which has blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Heights {
    earliest: u64,
    latest: u64,
}

impl Heights {
    /// Finds the stream of the arguments among the streams the service lists, and its blocks
    /// a range can be checked against.
    fn find(streams: &[BlockStreamInfo], args: &Args) -> Result<Self, FetchError> {
        let stream = || args.stream();
        let unknown_end = |known, unknown| FetchError::UnknownEnd {
            stream: stream(),
            known,
            unknown,
        };
        let listed = Listed::find(streams, args)?;

        match (listed.earliest, listed.latest) {
            (Some(earliest), Some(latest)) => Ok(Self { earliest, latest }),
            // A stream without blocks has no earliest and latest ones.
            (None, None) => Err(FetchError::EmptyStream { stream: stream() }),
            // The service reads the ends of a stream one by one, so it may report only one of
            // them. The stream has blocks then, but a range can't be checked against it.
            (Some(_), None) => Err(unknown_end("earliest", "latest")),
            (None, Some(_)) => Err(unknown_end("latest", "earliest")),
        }
    }

    /// Asks the service for its streams and finds the stream of the arguments among them.
    async fn request(reader: &BlockReader, args: &Args) -> Result<Self, FetchError> {
        let streams = reader
            .list_block_streams()
            .await
            .map_err(FetchError::Streams)?;

        Self::find(&streams, args)
    }

    /// Checks that both ends of a range are between the earliest and the latest blocks.
    fn check_range(self, from: u64, to: u64, args: &Args) -> Result<(), FetchError> {
        let outside = [from, to]
            .into_iter()
            .find(|height| *height < self.earliest || *height > self.latest);

        outside.map_or(Ok(()), |height| {
            Err(FetchError::OutOfStream {
                height,
                stream: args.stream(),
                earliest: self.earliest,
                latest: self.latest,
            })
        })
    }
}

/// A value of an enum of the protocol as it's saved: the name of the value in the protocol, or
/// its number if this version of the client doesn't know the value. It's the way the JSON mapping
/// of Protocol Buffers represents such values.
#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(untagged)]
enum ProtocolValue {
    /// Name of the value in the protocol.
    Name(&'static str),
    /// Number of a value without a name.
    Number(i32),
}

impl ProtocolValue {
    /// Creates the value with the function which returns the names of the values of its enum.
    fn new<E>(value: EnumOrUnknown<E>, name: fn(&E) -> &'static str) -> Self
    where
        E: TryFrom<i32> + Copy,
    {
        value.known().map_or_else(
            || Self::Number(value.value()),
            |known| Self::Name(name(&known)),
        )
    }
}

/// ID of a message as it's saved.
#[derive(Debug, Serialize)]
struct SavedId {
    kind: ProtocolValue,
    height: u64,
    shard_id: u64,
}

/// A message of a stream as it's saved.
#[derive(Debug, Serialize)]
struct SavedBlock {
    id: SavedId,
    /// Format of the payload as the service has sent it.
    format: ProtocolValue,
    /// Compression of the payload as the service has sent it.
    compression: ProtocolValue,
    zstd_dict_sha3_hash: Option<u64>,
    /// The JSON of the block the payload is decoded to.
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: Option<Box<RawValue>>,
    /// The payload as it's received, encoded with Base64: it's saved instead of the decoded
    /// one if the user asks for that.
    #[serde(skip_serializing_if = "Option::is_none")]
    payload_base64: Option<String>,
}

impl SavedBlock {
    /// Creates what is saved for the message: with its payload decoded, or as it is if `raw`.
    ///
    /// A payload which can't be decoded is an error, which tells why and how to save such
    /// a payload: it's never saved in another way than the user has asked for.
    fn new(message: &BlockMessage, raw: bool) -> Result<Self, String> {
        let (payload, payload_base64) = if raw {
            (None, Some(STANDARD.encode(&message.payload)))
        } else {
            let json = payload::decode(message).map_err(|error| {
                format!("{error}; `--raw` saves the payloads as they are, without decoding them")
            })?;

            (Some(json), None)
        };

        Ok(Self {
            id: SavedId {
                kind: ProtocolValue::new(message.id.kind, Kind::as_str_name),
                height: message.id.height,
                shard_id: message.id.shard_id,
            },
            format: ProtocolValue::new(message.format, Format::as_str_name),
            compression: ProtocolValue::new(message.compression, Compression::as_str_name),
            zstd_dict_sha3_hash: message.zstd_dict_sha3_hash,
            payload,
            payload_base64,
        })
    }
}

/// Fetches the requested blocks and writes them to the destination. Returns the number of
/// the written blocks.
async fn run(args: &Args) -> Result<u64, FetchError> {
    let config = Config::new(args.url.as_str(), args.token.as_str());
    let reader = BlockReader::new(&config).map_err(FetchError::Client)?;

    match args.blocks {
        Blocks::One(height) => fetch_block(&reader, args, height).await,
        Blocks::Range { from, to } => fetch_range(&reader, args, from, to).await,
    }
}

/// Fetches a block and writes it as a JSON object. The destination isn't touched unless the block
/// is received and decoded.
async fn fetch_block(reader: &BlockReader, args: &Args, height: u64) -> Result<u64, FetchError> {
    let message = reader
        .get_block_message(args.message_request(height))
        .await
        .map_err(|error| FetchError::Block {
            height,
            stream: args.stream(),
            error,
        })?;

    let block = SavedBlock::new(&message, args.raw).map_err(|reason| FetchError::Decode {
        height,
        stream: args.stream(),
        reason,
    })?;

    let mut output = args.open_output()?;

    serde_json::to_writer_pretty(&mut output, &block).map_err(|error| args.output_error(error))?;
    finish(&mut output).map_err(|error| args.output_error(error))?;

    Ok(1)
}

/// Fetches the blocks of a range with one stream and writes them as a JSON array, block by block:
/// the blocks of the range aren't kept in memory.
///
/// A stream is opened only for a range which is between the earliest and the latest blocks of
/// the stream, as the service lists them:
///
/// - the service would wait for the blocks above the latest one to appear, and a stream without
///   blocks would wait for its first block;
/// - a range which starts below the earliest block would be returned without its start.
///
/// The blocks of the stream may be removed after this check, while the range is being fetched:
/// [`RangeBlocks`] deals with that.
///
/// The destination isn't touched until all of that is checked and the stream has given its first
/// block, which is decoded, or the service has finished it without blocks. Such a range is saved
/// as well: an empty array replaces the previous content of a file. A failure after that leaves
/// a part of the array in the destination, which isn't valid JSON.
async fn fetch_range(
    reader: &BlockReader,
    args: &Args,
    from: u64,
    to: u64,
) -> Result<u64, FetchError> {
    Heights::request(reader, args)
        .await?
        .check_range(from, to, args)?;

    let failed = |reason: String| FetchError::Range {
        from,
        to,
        stream: args.stream(),
        reason,
    };
    // The time of `--block-timeout` for the first block is the whole wait for it: the stream is
    // opened and its first block is received in this time.
    let first_deadline = range::first_deadline(args);
    let service = Service::open(reader, args, from, to, first_deadline)
        .await
        .map_err(failed)?;
    let mut blocks = RangeBlocks::new(service, args, from, to, first_deadline);
    let first = match blocks.next().await {
        Ok(first) => first,
        // Nothing is written yet, so it's the failure the check has found.
        Err(NoBlock::Unavailable(error)) => return Err(error),
        Err(error) => return Err(failed(error.into_reason())),
    };

    if first.is_none() && !blocks.is_finished() {
        return Err(failed(CLOSED_STREAM.to_owned()));
    }

    // A block which can't be decoded fails the range as an error of the stream does.
    let save = |message: &BlockMessage| {
        SavedBlock::new(message, args.raw)
            .map_err(|reason| format!("block {} isn't decoded: {reason}", message.id.height))
    };
    let mut next = first.as_ref().map(save).transpose().map_err(failed)?;

    let mut output = args.open_output()?;
    let mut serializer = serde_json::Serializer::pretty(&mut output);
    let mut array = serializer
        .serialize_seq(None)
        .map_err(|error| args.output_error(error))?;
    let mut written = 0;
    let incomplete = |reason: String, written| FetchError::Incomplete {
        from,
        to,
        stream: args.stream(),
        reason,
        written,
        destination: args.destination(),
    };

    while let Some(block) = next {
        array
            .serialize_element(&block)
            .map_err(|error| args.output_error(error))?;
        written += 1;

        // Any error fails the range, also the one the stream goes on after: the blocks must not
        // be saved with a hole.
        let message = blocks
            .next()
            .await
            .map_err(|error| incomplete(error.into_reason(), written))?;

        next = message
            .as_ref()
            .map(save)
            .transpose()
            .map_err(|reason| incomplete(reason, written))?;
    }

    // A stream which is closed without being finished by the service, e.g. because the connection
    // is lost, hasn't reached the end of the range.
    if !blocks.is_finished() {
        return Err(incomplete(CLOSED_STREAM.to_owned(), written));
    }

    array.end().map_err(|error| args.output_error(error))?;
    finish(&mut output).map_err(|error| args.output_error(error))?;

    Ok(written)
}

/// Ends the output with a new line and makes sure that everything is written.
fn finish(output: &mut impl Write) -> io::Result<()> {
    writeln!(output)?;
    output.flush()
}

// One thread is enough: the requests are sent one by one. The output is written with blocking
// calls, which doesn't delay anything else.
#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = Args::parse();

    match run(&args).await {
        Ok(written) => {
            // The summary goes to stderr: stdout may be the destination of the blocks.
            eprintln!("{written} block(s) written to {}", args.destination());
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use block_client_rs::proto::block_message::{Format, Kind};
    use block_client_rs::{
        BlockMessage, BlockMessageId, BlockMessageKind, BlockPayloadCompression,
        BlockPayloadFormat, BlockStreamInfo, BlockStreamState,
    };
    use clap::{CommandFactory as _, Parser as _};
    use serde_json::json;

    use std::time::Duration;

    use super::payload::tests::near_block_message;
    use super::{Args, Blocks, Heights, MAX_WAIT, SavedBlock, TOKEN_VARIABLE, parse_seconds};

    /// Arguments for a range of the stream, with the origin if it isn't empty.
    fn args(stream_name: &str, stream_origin: &str) -> Args {
        let mut args = vec![
            "block-fetcher",
            "--url",
            "http://localhost:4300",
            "--token",
            "secret",
            "--stream-name",
            stream_name,
            "--blocks",
            "1-2",
        ];

        if !stream_origin.is_empty() {
            args.extend(["--stream-origin", stream_origin]);
        }

        Args::try_parse_from(args).unwrap()
    }

    /// A stream as the service lists it, with the heights of its earliest and latest blocks.
    fn listed(name: &str, origin: &str, heights: Option<(u64, u64)>) -> BlockStreamInfo {
        BlockStreamInfo {
            name: name.to_owned(),
            origin: origin.to_owned(),
            description: String::new(),
            format: Format::PayloadNearBlockV2.into(),
            state: BlockStreamState {
                earliest_message: heights.map(|(earliest, _)| BlockMessageId::whole(earliest)),
                latest_message: heights.map(|(_, latest)| BlockMessageId::whole(latest)),
            },
        }
    }

    #[test]
    fn arguments_are_defined_correctly() {
        Args::command().debug_assert();
    }

    #[test]
    fn height_and_range_are_parsed() {
        assert_eq!("42".parse(), Ok(Blocks::One(42)));
        assert_eq!("0".parse(), Ok(Blocks::One(0)));
        assert_eq!("100-200".parse(), Ok(Blocks::Range { from: 100, to: 200 }));
        // A range of one height is still a range: it's saved as an array.
        assert_eq!("7-7".parse(), Ok(Blocks::Range { from: 7, to: 7 }));
        assert_eq!(
            format!("0-{}", u64::MAX).parse(),
            Ok(Blocks::Range {
                from: 0,
                to: u64::MAX
            })
        );
    }

    #[test]
    fn wrong_heights_and_ranges_are_rejected_with_the_reason() {
        for value in [
            "",
            "abc",
            "-5",
            "5-",
            "1-2-3",
            "1..2",
            "1 - 2",
            "18446744073709551616",
        ] {
            let error = value.parse::<Blocks>().unwrap_err();

            assert!(
                error.starts_with(&format!("`{value}` is neither a height")),
                "{error}"
            );
        }

        assert_eq!(
            "200-100".parse::<Blocks>().unwrap_err(),
            "the range is empty: its first height 200 is greater than its last height 100"
        );
    }

    #[test]
    fn token_is_taken_from_the_arguments() {
        let args = Args::try_parse_from([
            "block-fetcher",
            "--url",
            "http://localhost:4300",
            "--token",
            "secret",
            "--stream-name",
            "stream",
            "--blocks",
            "1-2",
            "-o",
            "blocks.json",
        ])
        .unwrap();

        assert_eq!(args.token, "secret");
        assert_eq!(args.stream_origin, "");
        assert_eq!(args.blocks, Blocks::Range { from: 1, to: 2 });
        assert_eq!(args.destination(), "`blocks.json`");
    }

    /// A token is a value of `--token` whatever it starts with. Otherwise it's taken for
    /// an unknown option, and the error about that option prints the token.
    #[test]
    fn token_which_starts_with_hyphens_is_a_token() {
        for token in ["--secret-token", "-secret-token", "--"] {
            let args = Args::try_parse_from([
                "block-fetcher",
                "--url",
                "http://localhost:4300",
                "--stream-name",
                "stream",
                "--token",
                token,
                "--blocks",
                "42",
            ])
            .unwrap();

            assert_eq!(args.token, token);
            assert_eq!(args.blocks, Blocks::One(42));
        }
    }

    #[test]
    fn heights_of_a_stream_are_found_among_the_listed_streams() {
        let streams = [
            listed("other", "origin", Some((1, 2))),
            listed("stream", "origin", Some((10, 20))),
            listed("twin", "first", Some((30, 40))),
            listed("twin", "second", Some((50, 60))),
        ];
        let heights = |earliest, latest| Heights { earliest, latest };

        assert_eq!(
            Heights::find(&streams, &args("stream", "")).unwrap(),
            heights(10, 20)
        );
        assert_eq!(
            Heights::find(&streams, &args("stream", "origin")).unwrap(),
            heights(10, 20)
        );
        // The origin tells apart the streams with the same name.
        assert_eq!(
            Heights::find(&streams, &args("twin", "second")).unwrap(),
            heights(50, 60)
        );
    }

    #[test]
    fn stream_which_cannot_be_checked_is_rejected_with_the_reason() {
        let streams = [
            listed("stream", "origin", Some((10, 20))),
            listed("twin", "first", Some((30, 40))),
            listed("twin", "second", Some((50, 60))),
            listed("empty", "origin", None),
            // Only one of the ends is reported.
            BlockStreamInfo {
                state: BlockStreamState {
                    earliest_message: Some(BlockMessageId::whole(1)),
                    latest_message: None,
                },
                ..listed("without_latest", "origin", None)
            },
            BlockStreamInfo {
                state: BlockStreamState {
                    earliest_message: None,
                    latest_message: Some(BlockMessageId::whole(5)),
                },
                ..listed("without_earliest", "origin", None)
            },
        ];
        let cases = [
            (("unknown", ""), "the service has no stream `unknown`"),
            (
                ("stream", "other"),
                "the service has no stream `stream` with the origin `other`",
            ),
            (
                ("twin", ""),
                "the service has several streams `twin`, choose one of them with \
                 `--stream-origin`: `first`, `second`",
            ),
            (
                ("empty", ""),
                "the service reports no blocks in the stream `empty`",
            ),
            // Such a stream has blocks: it's the range which can't be checked.
            (
                ("without_latest", "origin"),
                "the service reports the earliest block of the stream `without_latest` with \
                 the origin `origin`, but not the latest one, so a range can't be checked \
                 against the stream",
            ),
            (
                ("without_earliest", ""),
                "the service reports the latest block of the stream `without_earliest`, but not \
                 the earliest one, so a range can't be checked against the stream",
            ),
        ];

        for ((name, origin), expected) in cases {
            let error = Heights::find(&streams, &args(name, origin)).unwrap_err();

            assert_eq!(error.to_string(), expected);
        }

        assert_eq!(
            Heights::find(&[], &args("stream", ""))
                .unwrap_err()
                .to_string(),
            "the service has no stream `stream`"
        );
    }

    #[test]
    fn range_is_checked_against_the_heights_of_the_stream() {
        let heights = Heights {
            earliest: 10,
            latest: 20,
        };
        let args = args("stream", "");

        for (from, to) in [(10, 20), (10, 10), (20, 20), (12, 17)] {
            assert!(heights.check_range(from, to, &args).is_ok(), "{from}-{to}");
        }

        for (from, to, outside) in [
            (9, 20, 9),
            (10, 21, 21),
            (21, 22, 21),
            (0, 9, 0),
            (9, 21, 9),
        ] {
            assert_eq!(
                heights
                    .check_range(from, to, &args)
                    .unwrap_err()
                    .to_string(),
                format!(
                    "block {outside} is outside of the stream `stream`, which has the blocks \
                     from 10 to 20"
                )
            );
        }
    }

    #[test]
    fn timeout_is_a_positive_number_of_seconds() {
        assert_eq!(parse_seconds("30"), Ok(Duration::from_secs(30)));
        assert_eq!(parse_seconds("0.5"), Ok(Duration::from_millis(500)));
        assert_eq!(parse_seconds("1e-3"), Ok(Duration::from_millis(1)));

        assert_eq!(parse_seconds("31536000"), Ok(MAX_WAIT));

        // Also the times which are too long for a moment that far away to be represented.
        for value in [
            "0",
            "0.0",
            "-1",
            "",
            "abc",
            "nan",
            "inf",
            "30s",
            "31536000.5",
            "1e30",
            "10000000000000000000",
        ] {
            assert_eq!(
                parse_seconds(value),
                Err(format!(
                    "`{value}` is not a number of seconds which is above zero and at most 31536000"
                ))
            );
        }

        // By default the range is checked every half a minute, and the wait isn't limited.
        let args = args("stream", "");

        assert_eq!(args.check_interval, Duration::from_secs(30));
        assert_eq!(args.block_timeout, None);
    }

    /// The value of the token is a secret: the help has the name of the variable only.
    #[test]
    fn help_has_the_variable_of_the_token_without_its_value() {
        let help = Args::command().render_long_help().to_string();

        assert!(help.contains(&format!("[env: {TOKEN_VARIABLE}]")), "{help}");
    }

    /// A NEAR block as the service sends it: the payload is `payload::tests::near_block_message`.
    fn near_block(height: u64, json: &str) -> BlockMessage {
        BlockMessage::new(
            BlockMessageId::whole(height),
            Format::PayloadNearBlockV2,
            near_block_message(height, json.as_bytes()),
        )
    }

    #[test]
    fn block_is_saved_with_the_names_of_the_protocol_and_the_decoded_payload() {
        let message = near_block(42, r#"{"block":{"header":{"height":42}},"shards":[]}"#);

        assert_eq!(
            serde_json::to_value(SavedBlock::new(&message, false).unwrap()).unwrap(),
            json!({
                "id": { "kind": "MSG_WHOLE", "height": 42, "shard_id": 0 },
                "format": "PAYLOAD_NEAR_BLOCK_V2",
                "compression": "COMPRESSION_NONE",
                "zstd_dict_sha3_hash": null,
                "payload": { "block": { "header": { "height": 42 } }, "shards": [] },
            })
        );
    }

    /// The fields are in the order of the message, so the short ones precede the payload, and
    /// the JSON of the block is the one of its producer: it isn't formatted again.
    #[test]
    fn decoded_payload_is_saved_as_it_is_written() {
        let json = r#"{"z": 1.0, "a": 12345678901234567890123}"#;
        let saved = SavedBlock::new(&near_block(1, json), false).unwrap();

        assert_eq!(
            serde_json::to_string(&saved).unwrap(),
            r#"{"id":{"kind":"MSG_WHOLE","height":1,"shard_id":0},"format":"PAYLOAD_NEAR_BLOCK_V2","compression":"COMPRESSION_NONE","zstd_dict_sha3_hash":null,"payload":"#
                .to_owned()
                + json
                + "}"
        );
        assert!(
            serde_json::to_string_pretty(&saved)
                .unwrap()
                .contains(&format!("\n  \"payload\": {json}\n")),
        );
    }

    #[test]
    fn raw_payload_is_saved_in_base64_under_its_own_name() {
        let message = BlockMessage::new(
            BlockMessageId::new(Kind::MsgChunk, 1, 2),
            Format::PayloadNearBlockV3,
            b"payload-42".to_vec(),
        );

        assert_eq!(
            serde_json::to_string(&SavedBlock::new(&message, true).unwrap()).unwrap(),
            r#"{"id":{"kind":"MSG_CHUNK","height":1,"shard_id":2},"format":"PAYLOAD_NEAR_BLOCK_V3","compression":"COMPRESSION_NONE","zstd_dict_sha3_hash":null,"payload_base64":"cGF5bG9hZC00Mg=="}"#
        );
    }

    /// Nothing the service has sent is lost, also the values which have no names for the client.
    #[test]
    fn values_unknown_to_the_client_are_saved_as_numbers() {
        let message = BlockMessage {
            id: BlockMessageId::new(BlockMessageKind::from_i32(100), u64::MAX, 7),
            format: BlockPayloadFormat::from_i32(200),
            compression: BlockPayloadCompression::from_i32(300),
            zstd_dict_sha3_hash: Some(u64::MAX),
            payload: vec![0, 255],
        };

        assert_eq!(
            serde_json::to_value(SavedBlock::new(&message, true).unwrap()).unwrap(),
            json!({
                "id": { "kind": 100, "height": u64::MAX, "shard_id": 7 },
                "format": 200,
                "compression": 300,
                "zstd_dict_sha3_hash": u64::MAX,
                "payload_base64": "AP8=",
            })
        );
    }

    /// A payload is never saved in another way than the user has asked for.
    #[test]
    fn payload_which_cannot_be_decoded_is_an_error_with_a_way_out() {
        let message = BlockMessage::new(
            BlockMessageId::whole(42),
            Format::PayloadNearBlockV3,
            b"payload-42".to_vec(),
        );

        assert_eq!(
            SavedBlock::new(&message, false).unwrap_err(),
            "the payloads of the format PAYLOAD_NEAR_BLOCK_V3 aren't decoded, only the ones of \
             PAYLOAD_NEAR_BLOCK_V2 and PAYLOAD_AURORA_BLOCK_V2 are; `--raw` saves the payloads as \
             they are, without decoding them"
        );
    }
}
