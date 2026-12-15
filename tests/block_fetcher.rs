//! End-to-end tests of the `block-fetcher` binary: it's run against the mock of the block service.

mod common;

use std::io::Read;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use block_client_rs::proto::block_message::{Id, Kind};
use block_client_rs::proto::receive_blocks_request::{StartPolicy, StopPolicy};
use common::{
    AFTER_GAP_STREAM_NAME, ANSWERED_SPARSE_STREAM_NAME, BROKEN_AFTER_GAP_STREAM_NAME,
    BROKEN_STREAM_NAME, CUT_STREAM_NAME, EMPTY_STREAM_NAME, EXPIRED_HEIGHT, EXPIRED_STREAM_NAME,
    FAILING_STREAM_NAME, FUTURE_STREAM_NAME, HELD_END_STREAM_NAME, HELD_SPARSE_STREAM_NAME,
    MISSING_MESSAGE_HEIGHT, MIXED_STREAM_NAME, NEAR_STREAM_NAME, OTHER_STREAM_ORIGIN,
    SHRUNK_STREAM_NAME, SILENT_STREAM_NAME, SLOW_OPEN_DELAY, SLOW_OPEN_STREAM_NAME,
    SLOW_STREAM_DELAY, SLOW_STREAM_NAME, SPARSE_ABSENT_HEIGHT, SPARSE_EARLIEST_HEIGHT,
    SPARSE_LATEST_HEIGHT, SPARSE_STREAM_NAME, STALLED_STREAM_NAME, STREAM_NAME, STREAM_ORIGIN,
    TIMEOUT, TOKEN, TWIN_STREAM_NAME, UNFINISHED_STREAM_NAME, block_json, near_block_json, payload,
    spawn_service,
};
use serde_json::{Value, json};

/// Environment variable the utility takes the token from.
const TOKEN_VARIABLE: &str = "BLOCK_FETCHER_TOKEN";
/// What an output file has before a run which must not touch it.
const PREVIOUS_CONTENT: &str = "the previous content";
/// The timeout of `with_block_timeout` as the utility prints it.
const BLOCK_TIMEOUT: &str = "200ms";
/// How long a request for the streams of the service isn't answered in the tests of the checks
/// which are late: much longer than a test lasts.
const LATE_LIST: Duration = Duration::from_secs(4);
/// The interval of the checks in the tests where the service sends the next event of a stream
/// when a check is started. It's also the time the check has to be answered in, and the time
/// a block is waited for after the check has found that the stream has lost the rest of
/// the range. These tests need both, so it's longer than `CHECK_INTERVAL`.
const HELD_INTERVAL: Duration = Duration::from_millis(400);
/// How the failure of a range goes on after what the stream has lost, if no block has come for
/// the interval of `with_check_interval` after a check has found that.
const SILENCE: &str =
    ", and no block has been received in 100ms since then, the time of `--check-interval`";
/// How often a run of the utility is asked if it's over.
const EXIT_POLL: Duration = Duration::from_millis(5);
/// The interval of `with_check_interval`.
const CHECK_INTERVAL: Duration = Duration::from_millis(100);
/// Exit code of a failed run.
const FAILURE: Option<i32> = Some(1);
/// Exit code of a run with wrong arguments.
const USAGE: Option<i32> = Some(2);

/// What a run of the utility has ended with.
#[derive(Debug)]
struct Finished {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

impl Finished {
    #[track_caller]
    fn assert_success(&self) {
        assert_eq!(self.code, Some(0), "{self:?}");
    }

    /// The run has failed with the message and has printed no blocks.
    #[track_caller]
    fn assert_failure(&self, message: &str) {
        assert_eq!(self.code, FAILURE, "{self:?}");
        assert_eq!(self.stderr, format!("error: {message}\n"));
        assert_eq!(self.stdout, "");
    }
}

/// Arguments of the utility for the blocks of a stream of the mock.
fn arguments(addr: SocketAddr, stream_name: &str, blocks: &str) -> Vec<String> {
    let url = format!("http://{addr}");

    [
        "--url",
        &url,
        "--token",
        TOKEN,
        "--stream-name",
        stream_name,
        "--blocks",
        blocks,
    ]
    .map(str::to_owned)
    .to_vec()
}

/// Replaces the token of the arguments.
fn with_token(arguments: Vec<String>, token: &str) -> Vec<String> {
    arguments
        .into_iter()
        .map(|argument| {
            if argument == TOKEN {
                token.to_owned()
            } else {
                argument
            }
        })
        .collect()
}

fn command(arguments: &[String]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_block-fetcher"));

    // The token of the environment of the tests must not get into the runs.
    command.args(arguments).env_remove(TOKEN_VARIABLE);
    command
}

/// A run of the utility which isn't over in its time, so its process is killed.
#[derive(Debug)]
struct Killed {
    /// What the killed process has ended with.
    status: ExitStatus,
    /// What the utility has printed before it's killed.
    stdout: String,
    stderr: String,
}

/// Runs the utility to its end. The mock of the service works in the meantime.
///
/// Fails the test instead of hanging if the run isn't over in `TIMEOUT`.
async fn finish(command: Command) -> Finished {
    match finish_in(command, TIMEOUT).await {
        Ok(finished) => finished,
        Err(killed) => panic!("the utility isn't over in {TIMEOUT:?}: {killed:?}"),
    }
}

/// Runs the utility to its end, which has to come in the given time. The process of a run
/// which lasts longer is killed and waited for, so nothing of it is left when the test fails:
/// a wait for the output of a process which never ends would never end either.
async fn finish_in(mut command: Command, time: Duration) -> Result<Finished, Killed> {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Both streams are read while the utility works: it would wait for a reader of a pipe
    // which is full.
    let stdout = read_in_background(child.stdout.take().unwrap());
    let stderr = read_in_background(child.stderr.take().unwrap());
    let status = exit_status(&mut child, time).await;
    // The process is over, and so are its streams.
    let stdout = stdout.join().unwrap();
    let stderr = stderr.join().unwrap();

    match status {
        Ok(status) => Ok(Finished {
            code: status.code(),
            stdout: String::from_utf8(stdout).unwrap(),
            stderr: String::from_utf8(stderr).unwrap(),
        }),
        Err(status) => Err(Killed {
            status,
            stdout: String::from_utf8_lossy(&stdout).into_owned(),
            stderr: String::from_utf8_lossy(&stderr).into_owned(),
        }),
    }
}

/// Reads a stream of a process to its end in a thread of its own.
fn read_in_background(mut stream: impl Read + Send + 'static) -> JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let mut bytes = Vec::new();

        stream.read_to_end(&mut bytes).unwrap();
        bytes
    })
}

/// Waits for the end of a process, which has to come in the given time. A process which isn't
/// over by then is killed and waited for: the error is what it has ended with.
async fn exit_status(child: &mut Child, time: Duration) -> Result<ExitStatus, ExitStatus> {
    let deadline = Instant::now() + time;

    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return Ok(status);
        }

        if Instant::now() >= deadline {
            child.kill().unwrap();
            return Err(child.wait().unwrap());
        }

        tokio::time::sleep(EXIT_POLL).await;
    }
}

async fn fetch(arguments: &[String]) -> Finished {
    finish(command(arguments)).await
}

/// Path of the output file of a test, which doesn't exist yet. The name is unique for a test.
fn output_path(test: &str) -> PathBuf {
    let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("block_fetcher_{test}"));

    // The file may be left by a previous run of the test.
    let _ = std::fs::remove_file(&path);
    path
}

/// Makes the utility check a range soon when the service sends nothing: the tests of such
/// streams don't have to wait for the default interval.
fn with_check_interval(arguments: Vec<String>) -> Vec<String> {
    with_interval(arguments, CHECK_INTERVAL)
}

fn with_interval(mut arguments: Vec<String>, interval: Duration) -> Vec<String> {
    arguments.extend([
        "--check-interval".to_owned(),
        interval.as_secs_f64().to_string(),
    ]);
    arguments
}

/// The warning that the output may lack the blocks, e.g. `the block with the height 2`, with
/// its reason.
fn may_lack(blocks: &str, because: &str) -> String {
    format!(
        "warning: the output may lack {blocks}: {because}, so the heights which aren't received \
         may be the ones of the blocks which were removed from the stream before they were sent, \
         not only the ones without blocks\n"
    )
}

/// The reason of the warning about a stream whose earliest block has moved.
fn earliest_is(stream_name: &str, earliest: u64) -> String {
    format!("the earliest block of the stream `{stream_name}` is {earliest} now")
}

/// The reason of the warning about a check which isn't answered.
fn not_answered(stream_name: &str) -> String {
    format!(
        "the check of the stream `{stream_name}` which was started before they were skipped \
         isn't answered"
    )
}

/// Limits the wait for a block of a range with the time of `BLOCK_TIMEOUT`.
fn with_block_timeout(arguments: Vec<String>) -> Vec<String> {
    with_timeout(arguments, "0.2")
}

/// Limits the wait for a block of a range with the number of seconds.
fn with_timeout(mut arguments: Vec<String>, seconds: &str) -> Vec<String> {
    arguments.extend(["--block-timeout".to_owned(), seconds.to_owned()]);
    arguments
}

/// Checks what a successful run has printed to stderr: the summary, and the warning before it
/// if the utility has printed one.
///
/// The warning is about what has come while a check was being made. The mock can only send
/// that when it gets the request of the check. If the utility gets it when the time of the check
/// is already over and the next check isn't started yet, nothing is skipped while a check is
/// made, so there is nothing to warn about, and the saved blocks are the same. The warning itself
/// is tested with `RangeBlocks`, where the test decides what comes when.
#[track_caller]
fn assert_summary_with_or_without_warning(finished: &Finished, warning: &str, summary: &str) {
    finished.assert_success();
    assert!(
        finished.stderr == summary || finished.stderr == format!("{warning}{summary}"),
        "{finished:?}"
    );
}

fn with_output(mut arguments: Vec<String>, path: &std::path::Path) -> Vec<String> {
    arguments.extend(["--output".to_owned(), path.to_str().unwrap().to_owned()]);
    arguments
}

/// The whole Aurora block the mock serves for the height, as the utility saves it: with
/// the decoded payload.
fn saved_block(height: u64) -> Value {
    json!({
        "id": { "kind": "MSG_WHOLE", "height": height, "shard_id": 0 },
        "format": "PAYLOAD_AURORA_BLOCK_V2",
        "compression": "COMPRESSION_NONE",
        "zstd_dict_sha3_hash": null,
        "payload": parse(&block_json(height)),
    })
}

/// The whole NEAR block the mock serves for the height, as the utility saves it.
fn saved_near_block(height: u64) -> Value {
    json!({
        "id": { "kind": "MSG_WHOLE", "height": height, "shard_id": 0 },
        "format": "PAYLOAD_NEAR_BLOCK_V2",
        "compression": "COMPRESSION_NONE",
        "zstd_dict_sha3_hash": null,
        "payload": parse(&near_block_json(height)),
    })
}

fn parse(json: &str) -> Value {
    serde_json::from_str(json).unwrap_or_else(|error| panic!("{error}: {json}"))
}

/// A run which never ends must not hang its test: its process is killed when its time is over,
/// and the test gets what the utility has printed by then.
#[tokio::test]
async fn run_which_is_not_over_in_time_is_killed() {
    const TIME: Duration = Duration::from_secs(1);

    // The check of the start of the range always fails and there is no `--block-timeout`, so
    // the utility repeats the check forever. It tells that once.
    let service = spawn_service();
    let blocks = format!("{SPARSE_ABSENT_HEIGHT}-{}", SPARSE_ABSENT_HEIGHT + 1);
    let endless = with_check_interval(arguments(service.addr, SPARSE_STREAM_NAME, &blocks));

    service.later_lists.fail();

    let started = Instant::now();
    let killed = finish_in(command(&endless), TIME).await.unwrap_err();

    assert!(started.elapsed() >= TIME, "{:?}", started.elapsed());
    assert!(!killed.status.success(), "{killed:?}");
    // The process hasn't ended itself.
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&killed.status),
        Some(9),
        "{killed:?}"
    );
    assert!(
        killed
            .stderr
            .starts_with("warning: the start of the range isn't checked yet: "),
        "{killed:?}"
    );
    assert_eq!(killed.stdout, "");

    // A run which is over in its time isn't touched.
    let finished = finish_in(command(&arguments(service.addr, STREAM_NAME, "42")), TIME)
        .await
        .unwrap();

    finished.assert_success();
    assert_eq!(parse(&finished.stdout), saved_block(42));
}

#[tokio::test]
async fn block_is_printed_to_stdout() {
    let service = spawn_service();
    let finished = fetch(&arguments(service.addr, STREAM_NAME, "42")).await;

    finished.assert_success();
    assert_eq!(parse(&finished.stdout), saved_block(42));
    // The block is converted from CBOR: the keys are in their order in the block.
    assert!(
        finished
            .stdout
            .contains(r#""payload": {"hash":"hash_42","parent_hash":"hash_41","height":42}"#),
        "{finished:?}"
    );
    assert!(finished.stdout.ends_with("}\n"), "{finished:?}");
    assert_eq!(finished.stderr, "1 block(s) written to stdout\n");
}

#[tokio::test]
async fn block_is_saved_to_a_file_instead_of_its_previous_content() {
    let service = spawn_service();
    let path = output_path("block.json");
    let mut arguments = with_output(arguments(service.addr, STREAM_NAME, "42"), &path);

    arguments.extend(["--stream-origin".to_owned(), STREAM_ORIGIN.to_owned()]);
    std::fs::write(&path, "x".repeat(10_000)).unwrap();

    let finished = fetch(&arguments).await;

    finished.assert_success();
    assert_eq!(finished.stdout, "");
    assert_eq!(
        finished.stderr,
        format!("1 block(s) written to `{}`\n", path.display())
    );
    assert_eq!(
        parse(&std::fs::read_to_string(&path).unwrap()),
        saved_block(42)
    );
}

#[tokio::test]
async fn range_is_saved_as_an_array_without_the_heights_which_have_no_blocks() {
    let mut service = spawn_service();
    let path = output_path("range.json");
    let (from, to) = (SPARSE_ABSENT_HEIGHT - 3, SPARSE_ABSENT_HEIGHT + 2);
    let mut arguments = with_output(
        arguments(service.addr, SPARSE_STREAM_NAME, &format!("{from}-{to}")),
        &path,
    );

    arguments.extend(["--stream-origin".to_owned(), STREAM_ORIGIN.to_owned()]);

    let finished = fetch(&arguments).await;
    let expected: Vec<Value> = (from..=to)
        .filter(|height| *height != SPARSE_ABSENT_HEIGHT)
        .map(saved_block)
        .collect();

    finished.assert_success();
    assert_eq!(finished.stdout, "");
    assert_eq!(
        finished.stderr,
        format!("5 block(s) written to `{}`\n", path.display())
    );
    assert_eq!(
        parse(&std::fs::read_to_string(&path).unwrap()),
        Value::Array(expected)
    );

    // The range is fetched with one stream, which the service finishes itself.
    let request = service.requested.try_recv().unwrap();
    let whole = |height| {
        Some(Id {
            kind: Kind::MsgWhole.into(),
            height,
            shard_id: 0,
        })
    };

    assert_eq!(request.stream_name, SPARSE_STREAM_NAME);
    assert_eq!(request.stream_origin, STREAM_ORIGIN);
    assert_eq!(request.start_policy(), StartPolicy::StartOnClosestToTarget);
    assert_eq!(request.start_target, whole(from));
    assert_eq!(request.stop_policy(), StopPolicy::StopAfterTarget);
    assert_eq!(request.stop_target, whole(to));
    assert!(service.requested.try_recv().is_err());
}

#[tokio::test]
async fn range_is_printed_to_stdout_as_an_array_even_with_one_or_no_blocks() {
    let service = spawn_service();
    let whole_stream = format!("{SPARSE_EARLIEST_HEIGHT}-{SPARSE_LATEST_HEIGHT}");
    let cases = [
        // Both ends of the range are the ends of the stream.
        (
            whole_stream.as_str(),
            (SPARSE_EARLIEST_HEIGHT..=SPARSE_LATEST_HEIGHT)
                .filter(|height| *height != SPARSE_ABSENT_HEIGHT)
                .collect(),
        ),
        ("12-12", vec![12]),
        // The only height of the range has no block.
        ("15-15", vec![]),
        // The range starts and ends on the height without a block.
        ("15-16", vec![16]),
        ("14-15", vec![14]),
    ];

    for (blocks, heights) in cases {
        let finished = fetch(&arguments(service.addr, SPARSE_STREAM_NAME, blocks)).await;
        let expected: Vec<Value> = heights.iter().copied().map(saved_block).collect();

        finished.assert_success();
        assert_eq!(parse(&finished.stdout), Value::Array(expected), "{blocks}");
        assert!(finished.stdout.ends_with("]\n"), "{finished:?}");
        assert_eq!(
            finished.stderr,
            format!("{} block(s) written to stdout\n", heights.len())
        );
    }
}

/// The JSON of a NEAR block is what its producer has compressed: it's saved as it is written.
#[tokio::test]
async fn near_block_is_decoded_from_its_lz4_frame() {
    let service = spawn_service();
    let finished = fetch(&arguments(service.addr, NEAR_STREAM_NAME, "42")).await;

    finished.assert_success();
    assert_eq!(parse(&finished.stdout), saved_near_block(42));
    assert!(
        finished
            .stdout
            .contains(r#""payload": {"block":{"header":{"height":42}},"shards":[]}"#),
        "{finished:?}"
    );

    let finished = fetch(&arguments(service.addr, NEAR_STREAM_NAME, "42-43")).await;

    finished.assert_success();
    assert_eq!(
        parse(&finished.stdout),
        json!([saved_near_block(42), saved_near_block(43)])
    );
}

#[tokio::test]
async fn raw_payload_is_saved_in_base64_when_it_is_asked_for() {
    let service = spawn_service();

    for (blocks, heights) in [("42", vec![42]), ("42-43", vec![42, 43])] {
        let mut arguments = arguments(service.addr, STREAM_NAME, blocks);

        arguments.push("--raw".to_owned());

        let finished = fetch(&arguments).await;
        let saved = parse(&finished.stdout);
        let saved = saved
            .as_array()
            .map_or_else(|| vec![&saved], |saved| saved.iter().collect());

        finished.assert_success();
        assert_eq!(saved.len(), heights.len());

        for (saved, height) in saved.into_iter().zip(heights) {
            let mut expected = saved_block(height);
            let expected = expected.as_object_mut().unwrap();

            expected.remove("payload");
            expected.insert(
                "payload_base64".to_owned(),
                STANDARD.encode(payload(height)).into(),
            );
            assert_eq!(saved.as_object().unwrap(), expected);
        }
    }
}

/// A payload which can't be decoded isn't saved in another way than the user asks for.
#[tokio::test]
async fn block_which_cannot_be_decoded_is_a_failure_and_the_output_is_kept() {
    let service = spawn_service();
    let path = output_path("undecodable.json");
    let mut arguments = with_output(arguments(service.addr, FUTURE_STREAM_NAME, "1"), &path);

    std::fs::write(&path, PREVIOUS_CONTENT).unwrap();

    fetch(&arguments).await.assert_failure(&format!(
        "failed to decode block 1 of the stream `{FUTURE_STREAM_NAME}`: the payload is \
         compressed with 300, and compressed payloads aren't decoded; `--raw` saves the payloads \
         as they are, without decoding them"
    ));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);

    // The values the client doesn't know don't prevent the payload from being saved as it is.
    arguments.push("--raw".to_owned());
    fetch(&arguments).await.assert_success();
    assert_eq!(
        parse(&std::fs::read_to_string(&path).unwrap()),
        json!({
            "id": { "kind": 100, "height": 1, "shard_id": 2 },
            "format": 200,
            "compression": 300,
            "zstd_dict_sha3_hash": null,
            "payload_base64": STANDARD.encode(payload(1)),
        })
    );
}

#[tokio::test]
async fn block_of_a_range_which_cannot_be_decoded_fails_the_range() {
    const REASON: &str = "the payloads of the format PAYLOAD_NEAR_BLOCK_V4 aren't decoded, only \
                          the ones of PAYLOAD_NEAR_BLOCK_V2 and PAYLOAD_AURORA_BLOCK_V2 are; \
                          `--raw` saves the payloads as they are, without decoding them";

    let service = spawn_service();
    let path = output_path("mixed.json");

    std::fs::write(&path, PREVIOUS_CONTENT).unwrap();

    // The first block of the range: nothing is written.
    let arguments_from_odd = with_output(arguments(service.addr, MIXED_STREAM_NAME, "3-4"), &path);

    fetch(&arguments_from_odd).await.assert_failure(&format!(
        "failed to fetch the blocks 3-4 of the stream `{MIXED_STREAM_NAME}`: block 3 isn't \
         decoded: {REASON}"
    ));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);

    // The second block of the range: the first one is already written.
    let arguments_from_even = with_output(arguments(service.addr, MIXED_STREAM_NAME, "2-3"), &path);

    fetch(&arguments_from_even).await.assert_failure(&format!(
        "failed to fetch the blocks 2-3 of the stream `{MIXED_STREAM_NAME}`: block 3 isn't \
         decoded: {REASON}; the output is incomplete: `{}` has the first 1 block(s) of the range",
        path.display()
    ));
    assert!(serde_json::from_str::<Value>(&std::fs::read_to_string(&path).unwrap()).is_err());
}

#[tokio::test]
async fn token_is_taken_from_the_environment() {
    let service = spawn_service();
    let arguments: Vec<String> = arguments(service.addr, STREAM_NAME, "42")
        .into_iter()
        .filter(|argument| argument != "--token" && argument != TOKEN)
        .collect();

    let mut with_token = command(&arguments);
    with_token.env(TOKEN_VARIABLE, TOKEN);
    let finished = finish(with_token).await;

    finished.assert_success();
    assert_eq!(parse(&finished.stdout), saved_block(42));

    // Without the variable the token is a required argument.
    let finished = fetch(&arguments).await;

    assert_eq!(finished.code, USAGE, "{finished:?}");
    assert!(finished.stderr.contains("--token <TOKEN>"), "{finished:?}");
}

#[tokio::test]
async fn failed_request_for_a_block_is_explained_and_nothing_is_written() {
    let service = spawn_service();
    let path = output_path("failed_block.json");
    let absent = SPARSE_ABSENT_HEIGHT.to_string();
    let missing = MISSING_MESSAGE_HEIGHT.to_string();
    let cases = [
        (STREAM_NAME, missing.as_str(), "HighId: no such message yet"),
        (
            SPARSE_STREAM_NAME,
            absent.as_str(),
            "NotFound: no message with this height",
        ),
        ("unknown_stream", "42", "StreamNotFound: no such stream"),
    ];

    for (stream_name, height, reason) in cases {
        let arguments = with_output(arguments(service.addr, stream_name, height), &path);

        fetch(&arguments).await.assert_failure(&format!(
            "failed to fetch block {height} of the stream `{stream_name}`: the service returned \
             an error: {reason}"
        ));
        assert!(!path.exists());
    }
}

#[tokio::test]
async fn wrong_token_is_reported_without_the_token() {
    let service = spawn_service();
    let cases = [
        (
            "42",
            format!("failed to fetch block 42 of the stream `{STREAM_NAME}`"),
        ),
        (
            "42-43",
            "failed to get the streams of the service".to_owned(),
        ),
    ];

    for (blocks, failure) in cases {
        let arguments = with_token(arguments(service.addr, STREAM_NAME, blocks), "wrong-token");

        fetch(&arguments).await.assert_failure(&format!(
            "{failure}: the service returned an error: AccessDenied: invalid token"
        ));
    }
}

/// Such a token would be taken for an unknown option, and the error about that option would
/// print it.
#[tokio::test]
async fn token_which_starts_with_hyphens_is_not_printed() {
    const SECRET: &str = "--secret-token-with-hyphens";

    let service = spawn_service();

    // The token is sent to the service, which rejects it.
    let rejected = with_token(arguments(service.addr, STREAM_NAME, "42"), SECRET);

    fetch(&rejected).await.assert_failure(&format!(
        "failed to fetch block 42 of the stream `{STREAM_NAME}`: the service returned an error: \
         AccessDenied: invalid token"
    ));

    // An error of the arguments doesn't have the token either.
    let wrong = with_token(arguments(service.addr, STREAM_NAME, "latest"), SECRET);
    let finished = fetch(&wrong).await;

    assert_eq!(finished.code, USAGE, "{finished:?}");
    assert!(finished.stderr.contains("--blocks"), "{finished:?}");
    assert!(!finished.stderr.contains("secret"), "{finished:?}");
    assert_eq!(finished.stdout, "");
}

/// The service would wait for the blocks above the latest one, and could return a range which
/// starts below the earliest block without its start. So such ranges are rejected before a stream
/// is opened.
#[tokio::test]
async fn range_with_an_end_outside_of_the_stream_is_rejected() {
    let mut service = spawn_service();
    let path = output_path("outside.json");
    let below = SPARSE_EARLIEST_HEIGHT - 1;
    let above = SPARSE_LATEST_HEIGHT + 1;
    let cases = [
        (format!("{below}-{SPARSE_LATEST_HEIGHT}"), below),
        (format!("{SPARSE_EARLIEST_HEIGHT}-{above}"), above),
        (format!("{above}-{}", above + 1), above),
        (format!("{below}-{above}"), below),
    ];

    std::fs::write(&path, PREVIOUS_CONTENT).unwrap();

    for (blocks, height) in cases {
        let arguments = with_output(arguments(service.addr, SPARSE_STREAM_NAME, &blocks), &path);

        fetch(&arguments).await.assert_failure(&format!(
            "block {height} is outside of the stream `{SPARSE_STREAM_NAME}`, which has \
             the blocks from {SPARSE_EARLIEST_HEIGHT} to {SPARSE_LATEST_HEIGHT}"
        ));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);
    }

    assert!(service.requested.try_recv().is_err());
}

/// A stream without blocks answers a request for a single block as it answers the one for
/// a height without a block inside a stream. A stream of its blocks would wait for the first of
/// them, so it isn't opened.
#[tokio::test]
async fn range_of_an_empty_stream_is_rejected_and_the_output_is_kept() {
    let mut service = spawn_service();
    let path = output_path("empty.json");

    std::fs::write(&path, PREVIOUS_CONTENT).unwrap();

    for blocks in ["14-16", "15-15", "0-0"] {
        let arguments = with_output(arguments(service.addr, EMPTY_STREAM_NAME, blocks), &path);

        fetch(&arguments).await.assert_failure(&format!(
            "the service reports no blocks in the stream `{EMPTY_STREAM_NAME}`"
        ));
        assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);
    }

    assert!(service.requested.try_recv().is_err());

    // The only height of a range has no block, but the stream has blocks around it: the range
    // is fetched, and it's empty.
    let absent = format!("{SPARSE_ABSENT_HEIGHT}-{SPARSE_ABSENT_HEIGHT}");
    let arguments = with_output(arguments(service.addr, SPARSE_STREAM_NAME, &absent), &path);

    fetch(&arguments).await.assert_success();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "[]\n");
    assert!(service.requested.try_recv().is_ok());
}

/// The earliest block of the stream is removed after the range has been checked, so the service
/// starts the stream from the next block. The blocks it sends aren't the whole range.
#[tokio::test]
async fn range_which_has_lost_its_start_is_a_failure_and_the_output_is_kept() {
    let mut service = spawn_service();
    let path = output_path("shrunk.json");
    let blocks = format!("{SPARSE_EARLIEST_HEIGHT}-{SPARSE_LATEST_HEIGHT}");
    let arguments = with_output(arguments(service.addr, SHRUNK_STREAM_NAME, &blocks), &path);

    std::fs::write(&path, PREVIOUS_CONTENT).unwrap();

    fetch(&arguments).await.assert_failure(&format!(
        "the stream `{SHRUNK_STREAM_NAME}` has lost block {SPARSE_EARLIEST_HEIGHT}, the start of \
         the range, while the range was being fetched: its earliest block is {} now",
        SPARSE_EARLIEST_HEIGHT + 1
    ));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);
    // The stream has been opened: the range has passed the check before it.
    assert!(service.requested.try_recv().is_ok());
}

/// The same stream, but the range starts from the block which is still there: the stream starts
/// exactly from it, so the range is complete.
#[tokio::test]
async fn range_which_starts_from_its_first_height_is_complete() {
    let service = spawn_service();
    let from = SPARSE_EARLIEST_HEIGHT + 1;
    let blocks = format!("{from}-{}", from + 1);
    let finished = fetch(&arguments(service.addr, SHRUNK_STREAM_NAME, &blocks)).await;

    finished.assert_success();
    assert_eq!(
        parse(&finished.stdout),
        json!([saved_block(from), saved_block(from + 1)])
    );
}

/// The only block of the range is removed from the stream after the range has been checked.
/// The service keeps the stream of the range open and sends nothing: it waits for a block above
/// the range. The utility doesn't wait with it: a check finds that the stream has no blocks,
/// and no block comes in the interval of the checks after that.
#[tokio::test]
async fn range_which_has_lost_its_blocks_is_a_failure_and_the_output_is_kept() {
    let mut service = spawn_service();
    let path = output_path("expired.json");
    let blocks = format!("{EXPIRED_HEIGHT}-{EXPIRED_HEIGHT}");
    let arguments = with_check_interval(with_output(
        arguments(service.addr, EXPIRED_STREAM_NAME, &blocks),
        &path,
    ));

    std::fs::write(&path, PREVIOUS_CONTENT).unwrap();

    let started = Instant::now();

    fetch(&arguments).await.assert_failure(&format!(
        "the service reports no blocks in the stream `{EXPIRED_STREAM_NAME}`{SILENCE}"
    ));
    // The check is made after the interval, and a block is waited for as long after it.
    assert!(
        started.elapsed() >= 2 * CHECK_INTERVAL,
        "{:?}",
        started.elapsed()
    );
    assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);
    // The stream has been opened: the range has passed the check before it.
    assert!(service.requested.try_recv().is_ok());
}

/// The same after the first block of the range: the rest of the range is removed.
#[tokio::test]
async fn range_which_has_lost_its_rest_is_a_failure_with_an_incomplete_output() {
    let service = spawn_service();
    let path = output_path("cut.json");
    let arguments = with_check_interval(with_output(
        arguments(service.addr, CUT_STREAM_NAME, "1-5"),
        &path,
    ));

    fetch(&arguments).await.assert_failure(&format!(
        "failed to fetch the blocks 1-5 of the stream `{CUT_STREAM_NAME}`: the service reports \
         no blocks in the stream `{CUT_STREAM_NAME}`{SILENCE}; the output is incomplete: `{}` has \
         the first 1 block(s) of the range",
        path.display()
    ));
    assert!(serde_json::from_str::<Value>(&std::fs::read_to_string(&path).unwrap()).is_err());
}

/// A block which is received for longer than the interval of the checks isn't a failure:
/// the rest of the range is in the stream, so the same stream is read to its end.
#[tokio::test]
async fn slow_block_is_waited_for_while_the_rest_of_the_range_is_in_the_stream() {
    let service = spawn_service();
    let path = output_path("slow.json");
    let arguments = with_check_interval(with_output(
        arguments(service.addr, SLOW_STREAM_NAME, "1-2"),
        &path,
    ));

    // The range is checked several times while the second block is on its way.
    assert!(SLOW_STREAM_DELAY > 3 * CHECK_INTERVAL);

    let finished = fetch(&arguments).await;

    finished.assert_success();
    assert_eq!(
        finished.stderr,
        format!("2 block(s) written to `{}`\n", path.display())
    );
    assert_eq!(
        parse(&std::fs::read_to_string(&path).unwrap()),
        json!([saved_block(1), saved_block(2)])
    );
}

/// A check of the range which fails or isn't answered tells nothing about the stream, and
/// the block which is being received isn't given up for it: a large block on a slow connection
/// delays the answers to the other requests as well.
#[tokio::test]
async fn check_which_fails_or_is_not_answered_does_not_stop_a_slow_block() {
    let unavailable = spawn_service();
    let silent = spawn_service();

    unavailable.later_lists.fail();
    // The check isn't answered until the range is over.
    silent.later_lists.delay(LATE_LIST);

    for (service, name) in [(unavailable, "unavailable"), (silent, "silent")] {
        let path = output_path(&format!("slow_check_{name}.json"));
        let arguments = with_check_interval(with_output(
            arguments(service.addr, SLOW_STREAM_NAME, "1-2"),
            &path,
        ));
        let finished = fetch(&arguments).await;

        finished.assert_success();
        assert_eq!(
            finished.stderr,
            format!("2 block(s) written to `{}`\n", path.display())
        );
        assert_eq!(
            parse(&std::fs::read_to_string(&path).unwrap()),
            json!([saved_block(1), saved_block(2)])
        );
    }
}

/// The range has no block with its second height. When its first block is received, the block is
/// removed from the stream, so the earliest block of the stream is the third one, above
/// the height which is waited for. That isn't a lost block: the range is fetched to its end.
///
/// The third block is sent after the check is answered. If it comes before the answer,
/// the range is fetched in the same way, see the next test.
#[tokio::test]
async fn height_without_a_block_is_not_a_lost_block_when_the_earliest_block_moves() {
    let service = spawn_service();
    let path = output_path("answered_sparse.json");
    let arguments = with_interval(
        with_output(
            arguments(service.addr, ANSWERED_SPARSE_STREAM_NAME, "1-3"),
            &path,
        ),
        HELD_INTERVAL,
    );

    service
        .later_lists
        .set_heights(ANSWERED_SPARSE_STREAM_NAME, 3, 4);

    let finished = fetch(&arguments).await;

    finished.assert_success();
    assert_eq!(
        parse(&std::fs::read_to_string(&path).unwrap()),
        json!([saved_block(1), saved_block(3)])
    );
    // The utility can't tell that there was no block: the user is warned, once.
    assert_eq!(
        finished.stderr,
        format!(
            "{}2 block(s) written to `{}`\n",
            may_lack(
                "the block with the height 2",
                &earliest_is(ANSWERED_SPARSE_STREAM_NAME, 3)
            ),
            path.display()
        )
    );
}

/// The same, but the block above the height without a block is on its way while the check is
/// being made: the service sends it when it gets the request of the check and answers
/// the request after that, or sends it after the answer. The block and the answer come in any
/// order, and the range is fetched in the same way in both, see the tests of `RangeBlocks` for
/// each of them.
///
/// With the earliest block above the range, the stream has lost the rest of the range by
/// the answer. If the answer comes first, the block which is on its way is waited for, so
/// the range doesn't fail. The received block isn't the one the output may lack.
#[tokio::test]
async fn answer_of_a_check_is_used_for_the_heights_skipped_while_it_was_made() {
    // The stream, and its earliest block when the check is answered: the block which is on its
    // way, and the one above it.
    for (stream_name, earliest) in [
        (HELD_SPARSE_STREAM_NAME, 3),
        (HELD_SPARSE_STREAM_NAME, 4),
        (ANSWERED_SPARSE_STREAM_NAME, 4),
    ] {
        let service = spawn_service();
        let path = output_path("late_answer.json");
        let arguments = with_interval(
            with_output(arguments(service.addr, stream_name, "1-3"), &path),
            HELD_INTERVAL,
        );

        service.later_lists.set_heights(stream_name, earliest, 5);

        let finished = fetch(&arguments).await;

        finished.assert_success();
        assert_eq!(
            parse(&std::fs::read_to_string(&path).unwrap()),
            json!([saved_block(1), saved_block(3)])
        );
        assert_eq!(
            finished.stderr,
            format!(
                "{}2 block(s) written to `{}`\n",
                may_lack(
                    "the block with the height 2",
                    &earliest_is(stream_name, earliest)
                ),
                path.display()
            )
        );
    }
}

/// The service finishes the stream without the last heights of the range when it gets
/// the request of a check, and the check isn't answered. These heights are skipped as the ones
/// below a received block are: the range is saved without them.
///
/// The warning about them, and what a check which is answered changes, are tested with
/// `RangeBlocks`: they depend on what the utility gets first.
#[tokio::test]
async fn range_is_saved_without_the_heights_its_stream_is_finished_without_during_a_check() {
    let service = spawn_service();
    let path = output_path("held_end.json");
    let late = with_check_interval(with_output(
        arguments(service.addr, HELD_END_STREAM_NAME, "1-3"),
        &path,
    ));

    service.later_lists.delay(LATE_LIST);

    let finished = fetch(&late).await;

    assert_summary_with_or_without_warning(
        &finished,
        &may_lack(
            "the blocks with the heights 2-3",
            &not_answered(HELD_END_STREAM_NAME),
        ),
        &format!("1 block(s) written to `{}`\n", path.display()),
    );
    assert_eq!(
        parse(&std::fs::read_to_string(&path).unwrap()),
        json!([saved_block(1)])
    );
}

/// The service sends the block above a height without a block when it gets the request of
/// a check, and the check isn't answered at all. The height is skipped: the range is saved
/// without it. The warning that the height isn't known to be the one without a block is tested
/// with `RangeBlocks`.
#[tokio::test]
async fn range_is_saved_without_the_height_skipped_during_a_check_without_an_answer() {
    let service = spawn_service();
    let path = output_path("no_answer.json");
    let arguments = with_check_interval(with_output(
        arguments(service.addr, HELD_SPARSE_STREAM_NAME, "1-3"),
        &path,
    ));

    service.later_lists.delay(LATE_LIST);

    let finished = fetch(&arguments).await;

    assert_summary_with_or_without_warning(
        &finished,
        &may_lack(
            "the block with the height 2",
            &not_answered(HELD_SPARSE_STREAM_NAME),
        ),
        &format!("2 block(s) written to `{}`\n", path.display()),
    );
    assert_eq!(
        parse(&std::fs::read_to_string(&path).unwrap()),
        json!([saved_block(1), saved_block(3)])
    );
}

/// A check has `--check-interval` to be answered in full. One which isn't is dropped and made
/// again, so the next one finds that the stream has lost the range.
#[tokio::test]
async fn check_which_is_not_answered_in_time_is_made_again() {
    let service = spawn_service();
    let path = output_path("late_answer_of_expired.json");
    let blocks = format!("{EXPIRED_HEIGHT}-{EXPIRED_HEIGHT}");
    let arguments = with_check_interval(with_output(
        arguments(service.addr, EXPIRED_STREAM_NAME, &blocks),
        &path,
    ));

    service.later_lists.delay_once(LATE_LIST);
    std::fs::write(&path, PREVIOUS_CONTENT).unwrap();

    let started = Instant::now();

    fetch(&arguments).await.assert_failure(&format!(
        "the service reports no blocks in the stream `{EXPIRED_STREAM_NAME}`{SILENCE}"
    ));
    assert!(started.elapsed() < LATE_LIST / 2, "{:?}", started.elapsed());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);
}

/// The blocks which come while the start of the range is being checked are kept and written
/// when the check succeeds, in their order.
#[tokio::test]
async fn blocks_are_kept_until_the_start_of_the_range_is_checked() {
    let service = spawn_service();
    let path = output_path("after_gap.json");
    let arguments = with_check_interval(with_output(
        arguments(service.addr, AFTER_GAP_STREAM_NAME, "1-3"),
        &path,
    ));

    // The first check isn't answered in its time: the stream is over before the next one.
    service.later_lists.delay_once(LATE_LIST);

    let finished = fetch(&arguments).await;

    finished.assert_success();
    assert_eq!(
        parse(&std::fs::read_to_string(&path).unwrap()),
        json!([saved_block(2), saved_block(3)])
    );
    assert_eq!(
        finished.stderr,
        format!(
            "warning: the start of the range isn't checked yet: the service hasn't answered in \
             100ms; the check is repeated every 100ms\n2 block(s) written to `{}`\n",
            path.display()
        )
    );
}

/// The stream of the blocks is read while the start of the range is being checked, so its
/// error ends the range at once: the checks which fail aren't repeated forever.
#[tokio::test]
async fn error_of_the_stream_ends_the_check_of_the_start_of_a_range_at_once() {
    let service = spawn_service();
    let path = output_path("broken_after_gap.json");
    let arguments = with_check_interval(with_output(
        arguments(service.addr, BROKEN_AFTER_GAP_STREAM_NAME, "1-3"),
        &path,
    ));

    service.later_lists.fail();
    std::fs::write(&path, PREVIOUS_CONTENT).unwrap();

    let started = Instant::now();
    let finished = fetch(&arguments).await;
    let failure = format!(
        "error: failed to fetch the blocks 1-3 of the stream `{BROKEN_AFTER_GAP_STREAM_NAME}`: \
         request failed: "
    );

    // There is no `--block-timeout`: it's the error which ends the wait.
    assert!(started.elapsed() < LATE_LIST / 2, "{:?}", started.elapsed());
    assert_eq!(finished.code, FAILURE, "{finished:?}");
    assert!(
        finished
            .stderr
            .starts_with("warning: the start of the range isn't checked yet: "),
        "{finished:?}"
    );
    assert!(finished.stderr.contains(&failure), "{finished:?}");
    assert!(finished.stderr.contains("backend is down"), "{finished:?}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);
}

/// The stream has blocks, but all of them are above the range now, and the service sends nothing:
/// no block comes in the interval of the checks after a check has found that.
#[tokio::test]
async fn range_whose_rest_is_below_the_earliest_block_is_a_failure() {
    let service = spawn_service();
    let path = output_path("below.json");
    let arguments = with_check_interval(with_output(
        arguments(service.addr, STALLED_STREAM_NAME, "1-5"),
        &path,
    ));

    service.later_lists.set_heights(STALLED_STREAM_NAME, 6, 9);

    fetch(&arguments).await.assert_failure(&format!(
        "failed to fetch the blocks 1-5 of the stream `{STALLED_STREAM_NAME}`: the stream \
         `{STALLED_STREAM_NAME}` doesn't have the blocks 2-5 anymore: its earliest block is 6 \
         now{SILENCE}; the output is incomplete: `{}` has the first 1 block(s) of the range",
        path.display()
    ));
    assert!(serde_json::from_str::<Value>(&std::fs::read_to_string(&path).unwrap()).is_err());
}

/// The range starts from a height without a block, so the stream has to be checked for
/// the start of the range when the first block is received. This check has to succeed: it's
/// repeated when it fails, and the user is told what the utility waits for.
#[tokio::test]
async fn check_of_the_start_of_a_range_is_repeated_until_it_succeeds() {
    const WARNING: &str = "warning: the start of the range isn't checked yet: failed to get \
                           the streams of the service: request failed: ";

    let blocks = format!("{SPARSE_ABSENT_HEIGHT}-{}", SPARSE_ABSENT_HEIGHT + 1);
    let path = output_path("start_check.json");

    // The check fails once.
    let service = spawn_service();
    let failing_once = with_check_interval(with_output(
        arguments(service.addr, SPARSE_STREAM_NAME, &blocks),
        &path,
    ));

    service.later_lists.fail_once();

    let finished = fetch(&failing_once).await;
    let written = format!(
        "; the check is repeated every 100ms\n1 block(s) written to `{}`\n",
        path.display()
    );

    assert_eq!(finished.code, Some(0), "{finished:?}");
    assert!(finished.stderr.starts_with(WARNING), "{finished:?}");
    assert!(finished.stderr.ends_with(&written), "{finished:?}");
    assert_eq!(
        parse(&std::fs::read_to_string(&path).unwrap()),
        json!([saved_block(SPARSE_ABSENT_HEIGHT + 1)])
    );

    // The check never succeeds: the range isn't saved without it, and `--block-timeout` ends
    // the wait.
    let service = spawn_service();
    let failing = with_block_timeout(with_check_interval(with_output(
        arguments(service.addr, SPARSE_STREAM_NAME, &blocks),
        &path,
    )));

    service.later_lists.fail();
    std::fs::write(&path, PREVIOUS_CONTENT).unwrap();

    let finished = fetch(&failing).await;
    let failure = format!(
        "; the check is repeated every 100ms\nerror: failed to fetch the blocks {blocks} of \
         the stream `{SPARSE_STREAM_NAME}`: the next block isn't received in {BLOCK_TIMEOUT}, \
         the time of `--block-timeout`\n"
    );

    assert_eq!(finished.code, FAILURE, "{finished:?}");
    assert!(finished.stderr.starts_with(WARNING), "{finished:?}");
    assert!(finished.stderr.ends_with(&failure), "{finished:?}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);
}

/// The time of `--block-timeout` is the whole wait for a block. For the first block of a range
/// it's counted from the request for the range, so it includes the time the service opens
/// the stream in: the utility doesn't wait for the stream longer than that, and it doesn't give
/// the block all the time once more when the stream is opened.
#[tokio::test]
async fn block_timeout_covers_the_opening_of_the_stream() {
    let mut service = spawn_service();
    let path = output_path("slow_open.json");
    let arguments = with_output(arguments(service.addr, SLOW_OPEN_STREAM_NAME, "1-2"), &path);
    let failure = |time: &str| {
        format!(
            "failed to fetch the blocks 1-2 of the stream `{SLOW_OPEN_STREAM_NAME}`: the next \
             block isn't received in {time}, the time of `--block-timeout`"
        )
    };

    std::fs::write(&path, PREVIOUS_CONTENT).unwrap();

    // The time is over before the stream is opened. The utility doesn't wait for it: the mock
    // tells about a request only when it has opened the stream for it.
    assert!(Duration::from_millis(100) < SLOW_OPEN_DELAY);
    fetch(&with_timeout(arguments.clone(), "0.1"))
        .await
        .assert_failure(&failure("100ms"));
    assert!(service.requested.try_recv().is_err());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);

    // The time is over after the stream is opened, before its first block comes. The block
    // comes in less than this time after the opening.
    let time = Duration::from_millis(750);

    assert!(SLOW_OPEN_DELAY < time && time < 2 * SLOW_OPEN_DELAY);
    fetch(&with_timeout(arguments.clone(), "0.75"))
        .await
        .assert_failure(&failure("750ms"));
    assert!(service.requested.try_recv().is_ok());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);

    // The range is fetched if the time is enough for both.
    let finished = fetch(&with_timeout(arguments, "3")).await;

    finished.assert_success();
    assert_eq!(
        parse(&std::fs::read_to_string(&path).unwrap()),
        json!([saved_block(1), saved_block(2)])
    );
}

/// The time of `--block-timeout` is the whole wait for a block: a check of the range which isn't
/// answered doesn't extend it.
#[tokio::test]
async fn block_timeout_covers_the_checks_of_the_range() {
    let path = output_path("late_check.json");

    for (stream_name, written) in [(SILENT_STREAM_NAME, None), (STALLED_STREAM_NAME, Some(1))] {
        // The first list of a service is the one the range is checked against before it's
        // fetched, so every run has a service of its own.
        let service = spawn_service();

        service.later_lists.delay(LATE_LIST);

        let arguments = with_check_interval(with_block_timeout(with_output(
            arguments(service.addr, stream_name, "1-5"),
            &path,
        )));
        let started = Instant::now();
        let finished = fetch(&arguments).await;
        let incomplete = written.map_or_else(String::new, |written| {
            format!(
                "; the output is incomplete: `{}` has the first {written} block(s) of the range",
                path.display()
            )
        });

        // The check is started before the time is over, and it isn't waited for.
        assert!(started.elapsed() < LATE_LIST / 2, "{:?}", started.elapsed());
        finished.assert_failure(&format!(
            "failed to fetch the blocks 1-5 of the stream `{stream_name}`: the next block isn't \
             received in {BLOCK_TIMEOUT}, the time of `--block-timeout`{incomplete}"
        ));
    }
}

/// With `--block-timeout` the wait for a block is limited, whatever the stream has.
#[tokio::test]
async fn block_timeout_fails_the_range_which_is_still_in_the_stream() {
    let service = spawn_service();
    let path = output_path("silent.json");
    let timeout = |arguments: Vec<String>| with_block_timeout(with_output(arguments, &path));

    std::fs::write(&path, PREVIOUS_CONTENT).unwrap();

    // Before the first block: nothing is written.
    let silent = timeout(arguments(service.addr, SILENT_STREAM_NAME, "1-5"));

    fetch(&silent).await.assert_failure(&format!(
        "failed to fetch the blocks 1-5 of the stream `{SILENT_STREAM_NAME}`: the next block \
         isn't received in {BLOCK_TIMEOUT}, the time of `--block-timeout`"
    ));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);

    // After the first block, also if the next one is only late.
    for stream_name in [STALLED_STREAM_NAME, SLOW_STREAM_NAME] {
        let late = timeout(arguments(service.addr, stream_name, "1-5"));

        fetch(&late).await.assert_failure(&format!(
            "failed to fetch the blocks 1-5 of the stream `{stream_name}`: the next block isn't \
             received in {BLOCK_TIMEOUT}, the time of `--block-timeout`; the output is \
             incomplete: `{}` has the first 1 block(s) of the range",
            path.display()
        ));
        assert!(serde_json::from_str::<Value>(&std::fs::read_to_string(&path).unwrap()).is_err());
    }
}

#[tokio::test]
async fn stream_of_a_range_is_chosen_by_its_origin() {
    let mut service = spawn_service();
    let twin = arguments(service.addr, TWIN_STREAM_NAME, "12-13");
    let with_origin = |arguments: &[String], origin: &str| {
        let mut arguments = arguments.to_vec();

        arguments.extend(["--stream-origin".to_owned(), origin.to_owned()]);
        arguments
    };

    // The name alone doesn't tell which of the streams the range has to be checked against.
    fetch(&twin).await.assert_failure(&format!(
        "the service has several streams `{TWIN_STREAM_NAME}`, choose one of them with \
         `--stream-origin`: `{STREAM_ORIGIN}`, `{OTHER_STREAM_ORIGIN}`"
    ));
    assert!(service.requested.try_recv().is_err());

    let finished = fetch(&with_origin(&twin, OTHER_STREAM_ORIGIN)).await;

    finished.assert_success();
    assert_eq!(
        parse(&finished.stdout),
        json!([saved_block(12), saved_block(13)])
    );
    assert_eq!(
        service.requested.try_recv().unwrap().stream_origin,
        OTHER_STREAM_ORIGIN
    );

    let sparse = arguments(service.addr, SPARSE_STREAM_NAME, "12-13");

    fetch(&with_origin(&sparse, OTHER_STREAM_ORIGIN))
        .await
        .assert_failure(&format!(
            "the service has no stream `{SPARSE_STREAM_NAME}` with the origin \
             `{OTHER_STREAM_ORIGIN}`"
        ));
    fetch(&arguments(service.addr, "unknown_stream", "12-13"))
        .await
        .assert_failure("the service has no stream `unknown_stream`");
    assert!(service.requested.try_recv().is_err());
}

#[tokio::test]
async fn range_of_a_stream_closed_before_its_end_is_a_failure() {
    let service = spawn_service();
    let path = output_path("unfinished.json");
    let arguments = with_output(
        arguments(service.addr, UNFINISHED_STREAM_NAME, "1-5"),
        &path,
    );

    fetch(&arguments).await.assert_failure(&format!(
        "failed to fetch the blocks 1-5 of the stream `{UNFINISHED_STREAM_NAME}`: the stream is \
         closed before the service has finished it; the output is incomplete: `{}` has the first \
         1 block(s) of the range",
        path.display()
    ));

    // A part of the range can't be taken for the whole range: it isn't valid JSON.
    let written = std::fs::read_to_string(&path).unwrap();

    assert!(written.contains(r#""height": 1"#), "{written}");
    assert!(
        serde_json::from_str::<Value>(&written).is_err(),
        "{written}"
    );
}

#[tokio::test]
async fn error_of_a_stream_after_its_first_block_leaves_an_incomplete_output() {
    let service = spawn_service();
    let finished = fetch(&arguments(service.addr, FAILING_STREAM_NAME, "1-5")).await;
    let failure = format!(
        "error: failed to fetch the blocks 1-5 of the stream `{FAILING_STREAM_NAME}`: request failed: "
    );

    assert_eq!(finished.code, FAILURE, "{finished:?}");
    assert!(finished.stderr.starts_with(&failure), "{finished:?}");
    assert!(finished.stderr.contains("backend is down"), "{finished:?}");
    assert!(
        finished.stderr.ends_with(
            "; the output is incomplete: stdout has the first 1 block(s) of the range\n"
        ),
        "{finished:?}"
    );
    assert!(finished.stdout.contains(r#""height": 1"#), "{finished:?}");
    assert!(serde_json::from_str::<Value>(&finished.stdout).is_err());
}

#[tokio::test]
async fn error_at_the_start_of_a_stream_fails_the_range_and_the_output_is_kept() {
    let service = spawn_service();
    let path = output_path("broken.json");
    let arguments = with_output(arguments(service.addr, BROKEN_STREAM_NAME, "1-5"), &path);

    std::fs::write(&path, PREVIOUS_CONTENT).unwrap();

    fetch(&arguments).await.assert_failure(&format!(
        "failed to fetch the blocks 1-5 of the stream `{BROKEN_STREAM_NAME}`: invalid response \
         of the service: an empty response"
    ));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), PREVIOUS_CONTENT);
}

#[tokio::test]
async fn unavailable_service_is_reported() {
    // Nothing listens on the port of a closed listener.
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let cases = [
        (
            "42",
            format!("failed to fetch block 42 of the stream `{STREAM_NAME}`"),
        ),
        ("7-9", "failed to get the streams of the service".to_owned()),
    ];

    for (blocks, failure) in cases {
        let finished = fetch(&arguments(addr, STREAM_NAME, blocks)).await;
        let expected = format!("error: {failure}: request failed: ");

        assert_eq!(finished.code, FAILURE, "{finished:?}");
        assert!(finished.stderr.starts_with(&expected), "{finished:?}");
        assert_eq!(finished.stdout, "");
    }
}

#[tokio::test]
async fn invalid_url_is_reported() {
    let mut arguments = arguments(([127, 0, 0, 1], 4300).into(), STREAM_NAME, "42");

    arguments[1] = "localhost:4300".to_owned();

    let finished = fetch(&arguments).await;

    assert_eq!(finished.code, FAILURE, "{finished:?}");
    assert!(
        finished
            .stderr
            .starts_with("error: invalid config: invalid URL of the block service: "),
        "{finished:?}"
    );
}

#[tokio::test]
async fn output_which_cannot_be_created_is_reported() {
    let service = spawn_service();
    let path = output_path("missing_directory").join("block.json");

    for blocks in ["42", "42-43"] {
        let arguments = with_output(arguments(service.addr, STREAM_NAME, blocks), &path);
        let finished = fetch(&arguments).await;
        let expected = format!(
            "error: failed to write the blocks to `{}`: ",
            path.display()
        );

        assert_eq!(finished.code, FAILURE, "{finished:?}");
        assert!(finished.stderr.starts_with(&expected), "{finished:?}");
    }
}

#[tokio::test]
async fn wrong_blocks_are_rejected_before_any_request() {
    let mut service = spawn_service();
    let cases = [
        (
            "200-100",
            "the range is empty: its first height 200 is greater than its last height 100",
        ),
        ("latest", "`latest` is neither a height of a block"),
        ("1..5", "`1..5` is neither a height of a block"),
    ];

    for (blocks, reason) in cases {
        let finished = fetch(&arguments(service.addr, SPARSE_STREAM_NAME, blocks)).await;
        let expected =
            format!("error: invalid value '{blocks}' for '--blocks <HEIGHT|FROM-TO>': {reason}");

        assert_eq!(finished.code, USAGE, "{finished:?}");
        assert!(finished.stderr.starts_with(&expected), "{finished:?}");
        assert_eq!(finished.stdout, "");
    }

    assert!(service.requested.try_recv().is_err());
}
