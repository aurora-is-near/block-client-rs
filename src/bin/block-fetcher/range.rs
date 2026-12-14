//! Reading of the blocks of a range from a stream of the service, which may lose blocks while
//! the range is being read.
//!
//! The service finishes the stream of a range at once after it has sent the block with the last
//! height of the range. If there is no block with this height, it finishes the stream when it
//! sees a block above the range. A range is over only when the service has finished its stream:
//! a received block with the last height isn't taken for the end of the range, the stream is
//! read until the service finishes it.
//!
//! The blocks of a stream are removed as they get old, from the earliest one. If the blocks of
//! the range are removed before they are sent, there may be no block above the range until a new
//! one is written, and the service keeps the stream open without a word: it waits for that
//! block. So a wait for a block can't be endless, and it can't be just limited either: a large
//! block on a slow connection takes its time. The service is asked for its streams instead:
//! a *check*.
//!
//! [`RangeBlocks`] is the one place which waits for anything while a range is read: all the waits
//! are the branches of one `select!` in [`RangeBlocks::next`]. Its rules:
//!
//! - **The stream of the blocks is read all the time**, also while a check is made and between
//!   the checks. An error of the stream ends the range at once. The blocks which can't be given
//!   out yet are kept until they can.
//! - **Every check has `--check-interval` to be answered in full.** After that the request is
//!   dropped and made again. A check which fails or isn't answered tells nothing about
//!   the stream, so it isn't a failure of the range.
//! - **The answer of a check is used for the heights the check is made for**, also if blocks are
//!   received while it's made: the check remembers the first height which wasn't received when
//!   it was started and the heights which have been skipped since then.
//! - **`--block-timeout` limits the whole wait for one block**, the checks included. Without it
//!   the wait isn't limited while nothing tells that the stream has lost the range.
//!
//! There are two kinds of checks:
//!
//! - *The start of the range.* The stream has to start from the first block of the range, and
//!   it's known only if the first received block has the first height of the range, or
//!   the stream of the service still has that height when the block is received. This check has
//!   to succeed, so it's repeated until it does, and no block is given out before that.
//! - *The rest of the range.* It's made when no block is received for `--check-interval`.
//!   The range fails only if the stream has no height of the rest of the range and nothing has
//!   been received since the check was started: the stream has no blocks, or its earliest block
//!   is above the range. If the earliest block has moved inside the rest of the range,
//!   the stream is read further: a height which isn't received is a height without a block, as it
//!   is everywhere else. Blocks may have been removed before they were sent, though, which can't
//!   be told from the outside, so the user is warned that the output may lack them. The same
//!   warning is printed if heights have been skipped while a check was made and the check hasn't
//!   been answered.

use std::collections::VecDeque;
use std::future::{Future, pending};
use std::pin::Pin;
use std::time::Duration;

use block_client_rs::{BlockMessage, BlockReader, BlockStreamInfo, BlocksStream, Error};
use tokio::time::{Instant, Sleep, sleep_until, timeout_at};

use crate::{Args, FetchError, Listed};

/// How many bytes of payloads are kept while the start of the range isn't checked: the blocks
/// can't be written before that, and the memory isn't endless.
const MAX_KEPT_BYTES: usize = 256 * 1024 * 1024;

/// The request for the streams of the service.
type Request<'a> = Pin<Box<dyn Future<Output = Result<Vec<BlockStreamInfo>, Error>> + Send + 'a>>;

/// Why the next block of a range isn't received.
#[derive(Debug)]
pub enum NoBlock {
    /// The stream of the blocks has returned an error, or the blocks can't be kept anymore.
    Failed(String),
    /// The stream of the service doesn't have the blocks which are waited for anymore: this is
    /// what a check has found.
    Unavailable(FetchError),
    /// The time of `--block-timeout` has passed.
    Timeout(String),
}

impl NoBlock {
    /// The reason for the user.
    pub fn into_reason(self) -> String {
        match self {
            Self::Failed(reason) | Self::Timeout(reason) => reason,
            Self::Unavailable(error) => error.to_string(),
        }
    }
}

/// A check which is being made.
struct Check<'a> {
    request: Request<'a>,
    /// When the request is dropped if it isn't answered in full.
    deadline: Instant,
    /// It's the check of the start of the range, not of its rest.
    start: bool,
    /// What the check is made for.
    heights: Heights,
}

/// The heights a check of the rest of a range is made for, and what has happened to them since
/// the check was started.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Heights {
    /// The first height which wasn't received when the check was started. `None` if all
    /// the heights were received.
    from: Option<u64>,
    /// The heights which have been skipped since then, as their first and last ones, in their
    /// order: a block above them has been received, or the stream has been finished without
    /// them. The received heights aren't among them.
    skipped: Vec<(u64, u64)>,
}

impl Heights {
    /// Adds the heights from `from` to `to`, which are above the ones skipped before, to
    /// the skipped ones.
    fn skip(&mut self, from: u64, to: u64) {
        match self.skipped.last_mut() {
            // No height is received between them.
            Some((_, last)) if last.checked_add(1) == Some(from) => *last = to,
            _ => self.skipped.push((from, to)),
        }
    }
}

/// Why a check has no answer.
#[derive(Debug)]
enum Unanswered {
    /// The request has failed, or the answer doesn't tell about the stream.
    Failed(String),
    /// The request isn't answered in full in time.
    Late,
}

/// What a check of the rest of a range has found.
#[derive(Debug, PartialEq, Eq)]
enum Found {
    /// The stream has no height of the rest of the range, and nothing is on its way: it's
    /// the failure of the range.
    Lost(Loss),
    /// The output may lack the blocks with the heights, which aren't received: their first and
    /// last ones, in their order.
    MayLack {
        heights: Vec<(u64, u64)>,
        /// Why the blocks may have been removed, if a check has told that.
        because: Option<Loss>,
    },
    /// Nothing to tell the user about.
    Nothing,
}

/// What a stream has lost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Loss {
    /// All its blocks.
    Empty,
    /// The blocks below the earliest one.
    Below {
        /// Height of the earliest block of the stream.
        earliest: u64,
    },
}

/// What is known about the range when a check of its rest is over.
#[derive(Debug, Clone, Copy)]
struct Progress {
    /// The first height which isn't received yet, if there is one.
    rest_from: Option<u64>,
    /// The last height of the range.
    to: u64,
    /// The stream of the blocks is over.
    ended: bool,
}

impl Found {
    /// Tells what the answer of a check means for the heights the check is made for. `None` is
    /// a check without an answer about the earliest block of the stream.
    fn new(listed: Option<Listed>, heights: Heights, now: Progress) -> Self {
        let loss = match listed {
            Some(Listed {
                earliest: None,
                latest: None,
            }) => Loss::Empty,
            Some(Listed {
                earliest: Some(earliest),
                ..
            }) => Loss::Below { earliest },
            // Nothing is known about the stream: the heights which have been skipped meanwhile
            // may be the ones without blocks as well as the ones of removed blocks.
            _ => return Self::may_lack(heights.skipped, None),
        };
        // Whether the stream has no height of the range anymore, and the last height of
        // the range which is out of the stream, if there is one.
        let (nothing_left, gone_to) = match loss {
            Loss::Empty => (true, Some(now.to)),
            Loss::Below { earliest } => (
                earliest > now.to,
                earliest.checked_sub(1).map(|below| below.min(now.to)),
            ),
        };
        // The heights which are still waited for: a stream which is over has none, the ones it
        // has been finished without are skipped.
        let rest = now
            .rest_from
            .filter(|rest_from| *rest_from <= now.to && !now.ended);

        // The stream has nothing of the rest of the range, and nothing has come since the check
        // was started, so nothing is on its way.
        if nothing_left && rest.is_some() && rest == heights.from {
            return Self::Lost(loss);
        }

        // The heights which aren't received and can't be anymore: the skipped ones and the ones
        // which are still waited for, if they are out of the stream.
        let lacking = heights
            .skipped
            .into_iter()
            .chain(rest.map(|rest| (rest, now.to)))
            .filter_map(|(from, to)| {
                let gone_to = gone_to.filter(|gone_to| from <= *gone_to)?;

                Some((from, to.min(gone_to)))
            })
            .collect();

        Self::may_lack(lacking, Some(loss))
    }

    fn may_lack(heights: Vec<(u64, u64)>, because: Option<Loss>) -> Self {
        if heights.is_empty() {
            Self::Nothing
        } else {
            Self::MayLack { heights, because }
        }
    }
}

/// What is known about the start of the stream of the blocks of a range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Start {
    /// The stream has given nothing yet.
    Awaited,
    /// The stream has given its first block or its end, and it isn't known yet if it has started
    /// from the first block of the range: the blocks aren't given out.
    Unchecked,
    /// The stream has started from the first block of the range.
    Checked,
}

/// The blocks of a range as the service sends them, see the documentation of the module.
pub struct RangeBlocks<'a> {
    /// The stream of the blocks of the range.
    blocks: BlocksStream,
    reader: &'a BlockReader,
    args: &'a Args,
    /// The first height of the range.
    from: u64,
    /// The last height of the range.
    to: u64,
    /// The received blocks which aren't given out yet.
    kept: VecDeque<BlockMessage>,
    /// The size of the payloads of the kept blocks.
    kept_bytes: usize,
    /// The first height above the received blocks: the rest of the range starts from it. `None`
    /// if there is no such height.
    rest_from: Option<u64>,
    /// What is known about the start of the stream of the blocks.
    start: Start,
    /// The stream of the blocks is over.
    ended: bool,
    /// The check which is being made: there is at most one at a time.
    check: Option<Check<'a>>,
    /// When the next check is made, unless something happens before.
    pause: Pin<Box<Sleep>>,
    /// The user is told that the start of the range isn't checked yet.
    start_warned: bool,
    /// The last height the user is warned about.
    warned_to: Option<u64>,
}

impl<'a> RangeBlocks<'a> {
    /// Creates the reader of the stream which is opened for the range.
    pub fn new(
        blocks: BlocksStream,
        reader: &'a BlockReader,
        args: &'a Args,
        from: u64,
        to: u64,
    ) -> Self {
        Self {
            blocks,
            reader,
            args,
            from,
            to,
            kept: VecDeque::new(),
            kept_bytes: 0,
            rest_from: Some(from),
            start: Start::Awaited,
            ended: false,
            check: None,
            pause: Box::pin(sleep_until(after(args.check_interval))),
            start_warned: false,
            warned_to: None,
        }
    }

    /// Tells if the service has finished the stream: it has reached the end of the range.
    pub fn is_finished(&self) -> bool {
        self.blocks.done_description().is_some()
    }

    /// Waits for the next block of the range. `None` is the end of the stream.
    ///
    /// Every wait of the reading of a range is a branch of the `select!` of this method, so
    /// nothing is waited for instead of the stream of the blocks.
    // The lint is triggered by the code generated by `tokio::select!`.
    #[allow(clippy::redundant_pub_crate)]
    pub async fn next(&mut self) -> Result<Option<BlockMessage>, NoBlock> {
        let limit = self.args.block_timeout;
        let timeout = timeout(limit.map(after), limit);

        tokio::pin!(timeout);

        loop {
            if self.start == Start::Checked
                && let Some(message) = self.kept.pop_front()
            {
                self.kept_bytes -= message.payload.len();
                return Ok(Some(message));
            }

            // A stream which is closed without being finished is a failure whatever its start
            // is. A finished one is over when its start is known and the last check is answered.
            if self.ended
                && (!self.is_finished() || (self.start == Start::Checked && self.check.is_none()))
            {
                return Ok(None);
            }

            tokio::select! {
                // What has come from the stream is taken whatever else has happened.
                biased;

                message = self.blocks.next(), if !self.ended => self.received(message)?,
                reason = &mut timeout => return Err(NoBlock::Timeout(reason)),
                answer = answer(&mut self.check, self.args) => self.checked(answer)?,
                () = &mut self.pause, if self.check.is_none() && self.has_to_check() => {
                    self.check();
                }
            }
        }
    }

    /// Takes what the stream of the blocks has given.
    fn received(&mut self, message: Option<Result<BlockMessage, Error>>) -> Result<(), NoBlock> {
        let message = message
            .transpose()
            .map_err(|error| NoBlock::Failed(error.to_string()))?;
        let first = self.start == Start::Awaited;
        let Some(message) = message else {
            self.ended = true;

            // A finished stream without blocks has started from the first block of the range
            // as well only if the stream of the service still has the first height.
            if first {
                self.start = Start::Unchecked;

                if self.is_finished() {
                    self.check();
                }
            } else if let (Some(check), Some(rest_from)) = (&mut self.check, self.rest_from)
                && rest_from <= self.to
                && self.blocks.done_description().is_some()
            {
                // The stream is finished without the heights which were waited for: for
                // the check which is being made they are skipped as the ones below a block are.
                check.heights.skip(rest_from, self.to);
            }

            return Ok(());
        };
        let height = message.id.height;

        // The heights below the block are skipped.
        if let (Some(check), Some(rest_from)) = (&mut self.check, self.rest_from)
            && height > rest_from
        {
            check.heights.skip(rest_from, height - 1);
        }

        self.rest_from = height.checked_add(1);
        self.kept_bytes += message.payload.len();
        self.kept.push_back(message);

        if first {
            if height == self.from {
                self.start = Start::Checked;
            } else {
                // A check which was started before the block tells nothing about the start.
                self.start = Start::Unchecked;
                self.check();
            }
        }

        if self.start == Start::Checked {
            // The checks of the rest of the range are made when the service is silent.
            self.pause();
        } else if self.kept_bytes > MAX_KEPT_BYTES {
            return Err(NoBlock::Failed(format!(
                "the start of the range isn't checked yet, and the {} received blocks, which can't \
                 be written before that, are larger than {MAX_KEPT_BYTES} bytes",
                self.kept.len()
            )));
        }

        Ok(())
    }

    /// Tells if a check has to be made when the pause is over.
    fn has_to_check(&self) -> bool {
        if self.start == Start::Unchecked {
            // The check of the start of the range is repeated until it succeeds.
            return true;
        }

        !self.ended && self.rest_from.is_some_and(|rest_from| rest_from <= self.to)
    }

    /// Starts a check, instead of the one which is being made if there is one.
    fn check(&mut self) {
        self.check = Some(Check {
            request: Box::pin(self.reader.list_block_streams()),
            deadline: after(self.args.check_interval),
            start: self.start == Start::Unchecked,
            heights: Heights {
                from: self.rest_from,
                skipped: Vec::new(),
            },
        });
    }

    /// Puts off the next check for `--check-interval`.
    fn pause(&mut self) {
        self.pause.as_mut().reset(after(self.args.check_interval));
    }

    /// Takes the answer of the check which is over.
    fn checked(&mut self, answer: Result<Listed, Unanswered>) -> Result<(), NoBlock> {
        let Some(check) = self.check.take() else {
            return Ok(());
        };

        match &answer {
            // The request has already taken its time: it's made again at once.
            Err(Unanswered::Late) => self.pause.as_mut().reset(Instant::now()),
            _ => self.pause(),
        }

        if check.start {
            return self.start_checked(answer);
        }

        let now = Progress {
            rest_from: self.rest_from,
            to: self.to,
            ended: self.ended,
        };

        match Found::new(answer.ok(), check.heights, now) {
            Found::Lost(loss) => Err(NoBlock::Unavailable(self.lost(loss))),
            Found::MayLack { heights, because } => {
                // The user is told about a height once.
                let heights = above(heights, self.warned_to);

                if let Some((_, last)) = heights.last() {
                    self.warned_to = Some(*last);
                    eprintln!(
                        "warning: {}",
                        warning(&self.args.stream(), &heights, because)
                    );
                }

                Ok(())
            }
            Found::Nothing => Ok(()),
        }
    }

    /// Takes the answer of a check of the start of the range: the stream has started from
    /// the first block of the range if the stream of the service still has the first height of
    /// the range.
    ///
    /// The check is started when the first block is already received, so the earliest block of
    /// the stream of the service in its answer isn't below the one the stream of the blocks has
    /// started from.
    fn start_checked(&mut self, answer: Result<Listed, Unanswered>) -> Result<(), NoBlock> {
        let unknown = match answer {
            Ok(Listed {
                earliest: Some(earliest),
                ..
            }) => {
                if earliest > self.from {
                    return Err(NoBlock::Unavailable(FetchError::StartLost {
                        from: self.from,
                        stream: self.args.stream(),
                        earliest,
                    }));
                }

                self.start = Start::Checked;
                return Ok(());
            }
            Ok(Listed {
                earliest: None,
                latest: None,
            }) => return Err(NoBlock::Unavailable(self.lost(Loss::Empty))),
            Ok(_) => "the service doesn't report the earliest block of the stream".to_owned(),
            Err(Unanswered::Failed(reason)) => reason,
            Err(Unanswered::Late) => format!(
                "the service hasn't answered in {:?}",
                self.args.check_interval
            ),
        };

        // The blocks aren't given out without this check, so the user is told what is waited for.
        if !std::mem::replace(&mut self.start_warned, true) {
            eprintln!(
                "warning: the start of the range isn't checked yet: {unknown}; the check is \
                 repeated every {:?}",
                self.args.check_interval
            );
        }

        Ok(())
    }

    /// The error of a range whose rest isn't in the stream anymore.
    fn lost(&self, loss: Loss) -> FetchError {
        let stream = self.args.stream();

        match loss {
            Loss::Empty => FetchError::EmptyStream { stream },
            Loss::Below { earliest } => FetchError::RestLost {
                from: self.rest_from.unwrap_or(self.to),
                to: self.to,
                stream,
                earliest,
            },
        }
    }
}

/// Waits for the answer of the check which is being made, forever if there is no check.
/// The request has the time of the check to be answered in full.
async fn answer(check: &mut Option<Check<'_>>, args: &Args) -> Result<Listed, Unanswered> {
    let Some(check) = check else {
        return pending().await;
    };
    let streams = timeout_at(check.deadline, &mut check.request)
        .await
        .map_err(|_| Unanswered::Late)?
        .map_err(|error| Unanswered::Failed(FetchError::Streams(error).to_string()))?;

    Listed::find(&streams, args).map_err(|error| Unanswered::Failed(error.to_string()))
}

/// Waits for the deadline of `--block-timeout`, forever if there is no deadline. Returns
/// the reason of the failure.
async fn timeout(deadline: Option<Instant>, limit: Option<Duration>) -> String {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => pending().await,
    }

    late(limit)
}

/// The reason of the failure of a wait which is limited by `--block-timeout`.
fn late(limit: Option<Duration>) -> String {
    let limit = limit.unwrap_or_default();

    format!("the next block isn't received in {limit:?}, the time of `--block-timeout`")
}

/// The moment which is the time away from now. The times of the arguments are checked to be
/// representable, see `parse_seconds`, so the fallback is only for the clock which is close to
/// its end.
fn after(time: Duration) -> Instant {
    let now = Instant::now();

    now.checked_add(time).unwrap_or(now)
}

/// Leaves the heights which are above the given one, if it's given.
fn above(heights: Vec<(u64, u64)>, height: Option<u64>) -> Vec<(u64, u64)> {
    let Some(height) = height else {
        return heights;
    };

    heights
        .into_iter()
        .filter(|(_, to)| *to > height)
        // The last height of the range is above the given one, so the next one exists.
        .map(|(from, to)| (from.max(height.saturating_add(1)), to))
        .collect()
}

/// The warning that the output may lack the blocks with the heights, which are given as their
/// first and last ones. The blocks which were being sent when they were removed are received,
/// so it's only a chance.
fn warning(stream: &str, heights: &[(u64, u64)], because: Option<Loss>) -> String {
    let because = match because {
        Some(Loss::Empty) => format!("the stream {stream} has no blocks now"),
        Some(Loss::Below { earliest }) => {
            format!("the earliest block of the stream {stream} is {earliest} now")
        }
        None => format!(
            "the check of the stream {stream} which was started before they were skipped isn't \
             answered"
        ),
    };
    let listed: Vec<String> = heights
        .iter()
        .map(|(from, to)| {
            if from == to {
                from.to_string()
            } else {
                format!("{from}-{to}")
            }
        })
        .collect();
    let blocks = match heights {
        [(from, to)] if from == to => "the block with the height",
        _ => "the blocks with the heights",
    };

    format!(
        "the output may lack {blocks} {}: {because}, so the heights which aren't received may be \
         the ones of the blocks which were removed from the stream before they were sent, not \
         only the ones without blocks",
        listed.join(", ")
    )
}

#[cfg(test)]
mod tests {
    use super::{Found, Heights, Loss, Progress, above, late, warning};
    use crate::Listed;

    /// The last height of the range.
    const TO: u64 = 20;
    /// The answer of a check about a stream without blocks.
    const EMPTY: Option<Listed> = Some(Listed {
        earliest: None,
        latest: None,
    });
    /// The answer of a check which doesn't tell the earliest block of the stream.
    const WITHOUT_EARLIEST: Option<Listed> = Some(Listed {
        earliest: None,
        latest: Some(30),
    });

    /// The answer of a check about a stream with the earliest block.
    const fn earliest(earliest: u64) -> Listed {
        Listed {
            earliest: Some(earliest),
            latest: Some(30),
        }
    }

    /// A check which was started when the heights from 10 were waited for, and the heights
    /// which have been skipped since then.
    fn heights(skipped: &[(u64, u64)]) -> Heights {
        Heights {
            from: Some(10),
            skipped: skipped.to_vec(),
        }
    }

    /// The blocks below `rest_from` are received, and the stream of the blocks isn't over.
    const fn waiting(rest_from: u64) -> Progress {
        Progress {
            rest_from: Some(rest_from),
            to: TO,
            ended: false,
        }
    }

    /// The stream of the blocks is over, and the blocks below `rest_from` are received.
    const fn over(rest_from: u64) -> Progress {
        Progress {
            rest_from: Some(rest_from),
            to: TO,
            ended: true,
        }
    }

    fn may_lack(heights: &[(u64, u64)], because: Option<Loss>) -> Found {
        Found::MayLack {
            heights: heights.to_vec(),
            because,
        }
    }

    const fn below(earliest: u64) -> Loss {
        Loss::Below { earliest }
    }

    #[test]
    fn range_is_lost_if_the_stream_has_no_height_of_its_rest_and_nothing_has_come() {
        assert_eq!(
            Found::new(EMPTY, heights(&[]), waiting(10)),
            Found::Lost(Loss::Empty)
        );
        assert_eq!(
            Found::new(Some(earliest(21)), heights(&[]), waiting(10)),
            Found::Lost(Loss::Below { earliest: 21 })
        );
        // The latest block doesn't matter then.
        let without_latest = Some(Listed {
            earliest: Some(21),
            latest: None,
        });

        assert_eq!(
            Found::new(without_latest, heights(&[]), waiting(10)),
            Found::Lost(Loss::Below { earliest: 21 })
        );
    }

    /// The last height there is has no height above it: an empty stream has lost the rest of
    /// such a range as well.
    #[test]
    fn range_which_ends_with_the_last_height_is_lost_in_an_empty_stream() {
        let last = Heights {
            from: Some(u64::MAX),
            skipped: Vec::new(),
        };
        let waiting = |rest_from| Progress {
            rest_from,
            to: u64::MAX,
            ended: false,
        };

        assert_eq!(
            Found::new(EMPTY, last.clone(), waiting(Some(u64::MAX))),
            Found::Lost(Loss::Empty)
        );
        // No block is above the range, so the earliest block doesn't tell that.
        assert_eq!(
            Found::new(
                Some(earliest(u64::MAX)),
                last.clone(),
                waiting(Some(u64::MAX))
            ),
            Found::Nothing
        );
        // The last height is received: nothing is left to lose.
        assert_eq!(Found::new(EMPTY, last, waiting(None)), Found::Nothing);

        // The heights up to the last one are named without an overflow.
        let skipped = Heights {
            from: Some(u64::MAX - 2),
            skipped: vec![(u64::MAX - 2, u64::MAX - 1)],
        };

        assert_eq!(
            Found::new(EMPTY, skipped, waiting(Some(u64::MAX))),
            may_lack(
                &[(u64::MAX - 2, u64::MAX - 1), (u64::MAX, u64::MAX)],
                Some(Loss::Empty)
            )
        );
    }

    /// The blocks which were being sent when the stream lost them are still received, so
    /// the range isn't given up while they come.
    #[test]
    fn range_is_not_lost_while_its_blocks_are_received() {
        for (answer, because) in [
            (EMPTY, Some(Loss::Empty)),
            (Some(earliest(21)), Some(below(21))),
        ] {
            // Blocks 10 and 11 have come since the check was started.
            assert_eq!(
                Found::new(answer, heights(&[]), waiting(12)),
                may_lack(&[(12, TO)], because)
            );
            // Block 12 has come, and the heights 10 and 11 are skipped.
            assert_eq!(
                Found::new(answer, heights(&[(10, 11)]), waiting(13)),
                may_lack(&[(10, 11), (13, TO)], because)
            );
        }
    }

    /// A height without a block isn't told from a block which is removed, so the stream is
    /// read further, and the user is warned.
    #[test]
    fn earliest_block_inside_the_rest_of_the_range_is_a_warning() {
        for moved_to in [11, 15, TO] {
            assert_eq!(
                Found::new(Some(earliest(moved_to)), heights(&[]), waiting(10)),
                may_lack(&[(10, moved_to - 1)], Some(below(moved_to)))
            );
        }

        // The answer comes after block 15: the heights from 10 to 14 are skipped.
        assert_eq!(
            Found::new(Some(earliest(13)), heights(&[(10, 14)]), waiting(16)),
            may_lack(&[(10, 12)], Some(below(13)))
        );
    }

    /// The blocks which have been received aren't the ones the output may lack, also if they
    /// are below the earliest block of the stream now.
    #[test]
    fn received_heights_are_not_warned_about() {
        // Blocks 10 and 11 have come, and the earliest block is 12 now.
        assert_eq!(
            Found::new(Some(earliest(12)), heights(&[]), waiting(12)),
            Found::Nothing
        );
        // Blocks 10 and 12 have come, the height 11 is skipped, and the stream is finished:
        // only the height 11 is named, though the earliest block is above the block 12.
        let finished = Progress {
            rest_from: Some(13),
            to: 12,
            ended: true,
        };

        assert_eq!(
            Found::new(Some(earliest(13)), heights(&[(11, 11)]), finished),
            may_lack(&[(11, 11)], Some(below(13)))
        );
        // The heights 11, 13 and 14 are skipped, and blocks 12 and 15 have come between them.
        assert_eq!(
            Found::new(
                Some(earliest(18)),
                heights(&[(11, 11), (13, 14)]),
                waiting(16)
            ),
            may_lack(&[(11, 11), (13, 14), (16, 17)], Some(below(18)))
        );
        // The stream still had the height the check was started for: the skipped heights are
        // the ones without blocks.
        for kept in [0, 9, 10] {
            assert_eq!(
                Found::new(Some(earliest(kept)), heights(&[(10, 14)]), waiting(16)),
                Found::Nothing
            );
        }
        // Nothing is left to wait for.
        assert_eq!(
            Found::new(Some(earliest(30)), heights(&[]), over(TO + 1)),
            Found::Nothing
        );
    }

    /// The service finishes the stream when it sees a block above the range, so the heights
    /// the stream is finished without are skipped as the ones below a received block are.
    #[test]
    fn heights_a_stream_is_finished_without_are_skipped() {
        let mut skipped = heights(&[]);

        // Block 12 has come, then the stream is finished without the heights from 13.
        skipped.skip(10, 11);
        skipped.skip(13, TO);
        assert_eq!(skipped, heights(&[(10, 11), (13, TO)]));

        // The check isn't answered, or tells that the blocks are out of the stream.
        assert_eq!(
            Found::new(None, skipped.clone(), over(13)),
            may_lack(&[(10, 11), (13, TO)], None)
        );
        assert_eq!(
            Found::new(Some(earliest(25)), skipped.clone(), over(13)),
            may_lack(&[(10, 11), (13, TO)], Some(below(25)))
        );
        assert_eq!(
            Found::new(EMPTY, skipped.clone(), over(13)),
            may_lack(&[(10, 11), (13, TO)], Some(Loss::Empty))
        );
        // The stream still has the heights: they are the ones without blocks.
        assert_eq!(
            Found::new(Some(earliest(10)), skipped, over(13)),
            Found::Nothing
        );

        // The heights which follow each other are one run of heights.
        let mut tail = heights(&[]);

        tail.skip(10, 11);
        tail.skip(12, TO);
        assert_eq!(tail, heights(&[(10, TO)]));
    }

    /// A check which isn't answered tells nothing, but the heights which have been skipped
    /// while it was made aren't known to be the ones without blocks.
    #[test]
    fn check_without_an_answer_is_a_warning_only_about_the_skipped_heights() {
        for unknown in [None, WITHOUT_EARLIEST] {
            assert_eq!(
                Found::new(unknown, heights(&[]), waiting(10)),
                Found::Nothing
            );
            assert_eq!(
                Found::new(unknown, heights(&[]), waiting(15)),
                Found::Nothing
            );
            assert_eq!(
                Found::new(unknown, heights(&[(12, 14)]), waiting(16)),
                may_lack(&[(12, 14)], None)
            );
        }
    }

    #[test]
    fn user_is_warned_about_a_height_once() {
        let heights = vec![(2, 4), (6, 6), (8, 9)];

        assert_eq!(above(heights.clone(), None), heights);
        assert_eq!(above(heights.clone(), Some(1)), heights);
        assert_eq!(above(heights.clone(), Some(3)), [(4, 4), (6, 6), (8, 9)]);
        assert_eq!(above(heights.clone(), Some(6)), [(8, 9)]);
        assert_eq!(above(heights.clone(), Some(9)), []);
        assert_eq!(above(heights, Some(u64::MAX)), []);
        assert_eq!(
            above(vec![(u64::MAX - 1, u64::MAX)], Some(u64::MAX - 1)),
            [(u64::MAX, u64::MAX)]
        );
    }

    #[test]
    fn messages_name_the_heights_and_the_argument() {
        assert_eq!(
            warning("`stream`", &[(2, 4), (6, 6)], Some(below(7))),
            "the output may lack the blocks with the heights 2-4, 6: the earliest block of \
             the stream `stream` is 7 now, so the heights which aren't received may be the ones \
             of the blocks which were removed from the stream before they were sent, not only \
             the ones without blocks"
        );
        assert!(
            warning("`stream`", &[(2, 2)], Some(Loss::Empty)).starts_with(
                "the output may lack the block with the height 2: the stream `stream` has no \
                 blocks now, so "
            )
        );
        assert!(warning("`stream`", &[(2, 4)], None).starts_with(
            "the output may lack the blocks with the heights 2-4: the check of the stream \
             `stream` which was started before they were skipped isn't answered, so "
        ));
        assert_eq!(
            late(Some(std::time::Duration::from_millis(350))),
            "the next block isn't received in 350ms, the time of `--block-timeout`"
        );
    }
}
