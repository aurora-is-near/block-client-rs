//! Writes a message with a whole block to the stream and prints the response of the block service.
//! The example fails unless the service answers that the block is written or skipped: the service
//! skips a block which isn't higher than the head of the stream.
//!
//! The payload is sent as it is in the file, so it has to be already serialized in the given format.
//!
//! ```shell
//! cargo run --example client_write -- --url http://localhost:4300 --token <TOKEN> \
//!     --stream-name <STREAM> --height <HEIGHT> --format <FORMAT> --payload-path <FILE>
//! ```

use std::path::PathBuf;

use anyhow::{Context, bail, ensure};
use block_client_rs::proto::block_message::Format;
use block_client_rs::proto::write_blocks_response::write_feedback::Status;
use block_client_rs::{
    BlockMessage, BlockMessageId, BlockPayloadFormat, BlockWriter, Config, WriteStreamConfig,
};
use clap::Parser;

/// Arguments of the example.
#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    /// GRPC server URL
    #[arg(long)]
    url: String,
    /// Authorization token
    #[arg(long)]
    token: String,
    /// Stream name to write to
    #[arg(long)]
    stream_name: String,
    /// Origin of the stream to write to
    #[arg(long)]
    stream_origin: Option<String>,
    /// Height of the block
    #[arg(long)]
    height: u64,
    /// Format of the payload: its name in the protocol, e.g. `PAYLOAD_NEAR_BLOCK_V2`, or its number
    #[arg(long, value_parser = parse_format)]
    format: BlockPayloadFormat,
    /// Path to the file with the payload of the block
    #[arg(long)]
    payload_path: PathBuf,
}

/// Parses the format of a payload: its name in the protocol or its number.
fn parse_format(value: &str) -> Result<BlockPayloadFormat, String> {
    if let Some(format) = Format::from_str_name(value) {
        return Ok(format.into());
    }

    value
        .parse()
        .map(BlockPayloadFormat::from_i32)
        .map_err(|_| {
            format!("`{value}` is neither a name of a format in the protocol nor a number")
        })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let message = BlockMessage::new(
        BlockMessageId::whole(args.height),
        args.format,
        std::fs::read(&args.payload_path)?,
    );

    let writer = BlockWriter::new(&Config::new(args.url, args.token))?;
    let mut stream_config = WriteStreamConfig::new(args.stream_name);

    if let Some(origin) = args.stream_origin {
        stream_config = stream_config.with_stream_origin(origin);
    }

    let mut stream = writer.write_blocks_stream(stream_config).await?;

    let feedback_id = stream.write_message(message).await?;
    println!("Queued block with feedback ID `{feedback_id}`, waiting for the response...");

    let response = stream
        .next_response()
        .await
        .context("the service closed the stream before confirming the write")??;

    ensure!(
        response.feedback_id == feedback_id,
        "expected feedback ID `{feedback_id}`, received `{}`",
        response.feedback_id
    );

    match response.status.known() {
        Some(Status::WriteOk) => println!("Write confirmed by the service ({response:?})"),
        // The service skips a block by its height alone, before it looks at the payload. So
        // the status doesn't tell that the stream has this very block: only that it isn't written.
        Some(Status::WriteSkipped) => println!(
            "The block is skipped and isn't written: {} ({response:?})",
            response.error_message
        ),
        _ => bail!(
            "write returned {} ({})",
            response.status,
            response.error_message
        ),
    }

    stream.finish();

    Ok(())
}
