//! Prints the streams of the block service.
//!
//! ```shell
//! cargo run --example client_streams -- --url http://localhost:4300 --token <TOKEN>
//! ```

use block_client_rs::{BlockReader, Config};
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
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let reader = BlockReader::new(&Config::new(args.url, args.token))?;

    for stream in reader.list_block_streams().await? {
        println!(
            "{} (origin: `{}`, format: {}): {}",
            stream.name, stream.origin, stream.format, stream.description
        );

        if let Some(id) = stream.state.earliest_message {
            println!("  the earliest message: {id:?}");
        }

        if let Some(id) = stream.state.latest_message {
            println!("  the latest message: {id:?}");
        }
    }

    Ok(())
}
