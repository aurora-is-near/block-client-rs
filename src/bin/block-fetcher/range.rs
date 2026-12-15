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
//!   received while it's made: the check remembers the heights which have been skipped since it
//!   was started.
//! - **`--block-timeout` limits the whole wait for one block**, the checks included. For
//!   the first block it's counted from before the stream is opened, see [`first_deadline`].
//!   Without it the wait isn't limited while nothing tells that the stream has lost the range.
//! - **Nothing but the answer of a check is waited for when the service has finished the stream.**
//!   The answer is needed only for the heights which have been skipped while the check was made,
//!   and the check has its own time, so `--block-timeout` doesn't limit this wait: the blocks
//!   are all received. Without such heights the range is over at once.
//!
//! There are two kinds of checks:
//!
//! - *The start of the range.* The stream has to start from the first block of the range, and
//!   it's known only if the first received block has the first height of the range, or
//!   the stream of the service still has that height when the block is received. This check has
//!   to succeed, so it's repeated until it does, and no block is given out before that.
//! - *The rest of the range.* It's made when no block is received for `--check-interval`.
//!   If the earliest block has moved inside the rest of the range, the stream is read further:
//!   a height which isn't received is a height without a block, as it is everywhere else. Blocks
//!   may have been removed before they were sent, though, which can't be told from the outside,
//!   so the user is warned that the output may lack them. The same warning is printed if heights
//!   have been skipped while a check was made and the check hasn't been answered.
//!
//! A check of the rest of the range may find that the stream has no height of it: the stream
//! has no blocks, or its earliest block is above the range. That isn't the failure of the range
//! yet, it's a *suspicion*: a block which the service has sent before it was removed may still be
//! on its way, and the answer of the check may have come before it. Such a block can't be
//! requested again, so the stream is read for `--check-interval` more, but not longer than
//! `--block-timeout` lets:
//!
//! - a block comes: the suspicion is over, and the range is read further. The heights below
//!   the block are skipped with the warning, as they are if the block comes before the answer;
//! - the time is over, or the service finishes the stream without a block: the range fails, as
//!   the stream has lost its rest.
//!
//! So the order in which a block and the answer of a check come doesn't matter. No check is
//! made while there is a suspicion.

use std::collections::VecDeque;
use std::fmt;
use std::future::{Future, pending};
use std::pin::Pin;
use std::time::Duration;

use block_client_rs::{BlockMessage, BlockReader, BlocksStream, Error};
use tokio::time::{Instant, Sleep, sleep_until, timeout_at};

use crate::{Args, FetchError, Listed};

/// How many bytes of payloads are kept while the start of the range isn't checked: the blocks
/// can't be written before that, and the memory isn't endless.
const MAX_KEPT_BYTES: usize = 256 * 1024 * 1024;

/// The request of a check. Its answer is what the service lists for the stream of the range, or
/// why that isn't known.
type Request<'a> = Pin<Box<dyn Future<Output = Result<Listed, String>> + Send + 'a>>;

/// Where a range is read from, and whom its warnings are for: the service and the user, see
/// [`Service`]. The tests have a source of their own, which gives the blocks and the answers of
/// the checks in the order a test needs.
pub trait Source<'a> {
    /// Waits for the next block of the stream of the range. `None` is the end of the stream.
    fn next(&mut self) -> impl Future<Output = Option<Result<BlockMessage, Error>>> + Send;

    /// Tells if the service has finished the stream: it has reached the end of the range.
    /// A stream may be over without that, e.g. because the connection is lost.
    fn is_finished(&self) -> bool;

    /// Asks the service for the earliest and the latest blocks of the stream: starts a check.
    fn check(&self) -> Request<'a>;

    /// Tells the user a warning.
    fn warn(&mut self, warning: &str);
}

/// The stream of the blocks of a range and the service which has opened it. The warnings are
/// printed to stderr.
pub struct Service<'a> {
    blocks: BlocksStream,
    reader: &'a BlockReader,
    args: &'a Args,
}

impl<'a> Service<'a> {
    /// Opens the stream of the blocks of the range. It has to be opened by `deadline`, see
    /// [`first_deadline`]. The error is the reason the stream isn't opened for.
    pub async fn open(
        reader: &'a BlockReader,
        args: &'a Args,
        from: u64,
        to: u64,
        deadline: Option<Instant>,
    ) -> Result<Self, String> {
        let opening = reader.get_block_stream(args.range_request(from, to));
        let blocks = match deadline {
            Some(deadline) => timeout_at(deadline, opening)
                .await
                .map_err(|_| late(args.block_timeout))?,
            None => opening.await,
        }
        .map_err(|error| error.to_string())?;

        Ok(Self {
            blocks,
            reader,
            args,
        })
    }
}

/// The moment `--block-timeout` ends the wait for the first block of a range at, if it's given.
/// It's taken before the stream of the range is opened: the time the service opens the stream in
/// is a part of the wait for the block.
pub fn first_deadline(args: &Args) -> Option<Instant> {
    args.block_timeout.map(after)
}

impl<'a> Source<'a> for Service<'a> {
    async fn next(&mut self) -> Option<Result<BlockMessage, Error>> {
        self.blocks.next().await
    }

    fn is_finished(&self) -> bool {
        self.blocks.done_description().is_some()
    }

    fn check(&self) -> Request<'a> {
        let (reader, args) = (self.reader, self.args);

        Box::pin(async move {
            let streams = reader
                .list_block_streams()
                .await
                .map_err(|error| FetchError::Streams(error).to_string())?;

            Listed::find(&streams, args).map_err(|error| error.to_string())
        })
    }

    fn warn(&mut self, warning: &str) {
        eprintln!("warning: {warning}");
    }
}

/// Why the next block of a range isn't received.
#[derive(Debug)]
pub enum NoBlock {
    /// The stream of the blocks has returned an error, or the blocks can't be kept anymore.
    Failed(String),
    /// The stream of the service doesn't have the blocks which are waited for anymore: this is
    /// what a check has found, and no block has come after that, see [`Suspicion`].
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

/// A check has found that the stream has lost the rest of the range, see the documentation of
/// the module. The stream of the blocks is read until the deadline: a block ends the suspicion,
/// and the range fails without one.
#[derive(Debug)]
struct Suspicion {
    /// What the stream has lost by the answer of the check.
    loss: Loss,
    /// When the wait for a block is over.
    deadline: Instant,
    /// What the end of the wait means.
    confirmed: Confirmed,
}

/// What has confirmed that the stream has lost the rest of a range, after a check has found that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Confirmed {
    /// No block has been received for the time of `--check-interval` since then.
    Silence(Duration),
    /// No block has been received since then, and the time of `--block-timeout` is over.
    Timeout(Duration),
    /// The service has finished the stream of the blocks without a block since then.
    Finished,
}

impl fmt::Display for Confirmed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Silence(time) => write!(
                formatter,
                "no block has been received in {time:?} since then, the time of `--check-interval`"
            ),
            Self::Timeout(limit) => formatter.write_str(&late(Some(*limit))),
            Self::Finished => formatter.write_str(
                "the service has finished the stream of the blocks without a block since then",
            ),
        }
    }
}

/// What has happened to the heights of the rest of a range since a check of it was started.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Heights {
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
    /// The stream has no height of the rest of the range. It's the failure of the range unless
    /// a block is on its way, see [`Suspicion`].
    Lost {
        /// What the stream has lost.
        loss: Loss,
        /// The heights which have been skipped while the check was made, as their first and
        /// last ones, in their order: the output may lack the blocks with them.
        skipped: Vec<(u64, u64)>,
    },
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

        // The part of the heights which is out of the stream, if there is one.
        let gone = |(from, to): (u64, u64)| {
            let gone_to = gone_to.filter(|gone_to| from <= *gone_to)?;

            Some((from, to.min(gone_to)))
        };
        // The heights which aren't received and can't be anymore.
        let skipped: Vec<(u64, u64)> = heights.skipped.into_iter().filter_map(gone).collect();

        // The stream has nothing of the heights which are still waited for.
        if nothing_left && rest.is_some() {
            return Self::Lost { loss, skipped };
        }

        // The stream has a part of them. The other part can't be received anymore either.
        let lacking = skipped
            .into_iter()
            .chain(rest.and_then(|rest| gone((rest, now.to))))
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
pub struct RangeBlocks<'a, S> {
    /// The stream of the blocks of the range and the service which is asked about it.
    source: S,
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
    /// The last check has found that the stream has lost the rest of the range, and a block is
    /// waited for to tell if that's so. No check is made meanwhile.
    suspicion: Option<Suspicion>,
    /// When `--block-timeout` ends the wait for the first block, see [`first_deadline`]. `None`
    /// when the first block has been waited for: the time of the next ones is counted from
    /// the moment they are asked for.
    first_deadline: Option<Instant>,
    /// When the next check is made, unless something happens before.
    pause: Pin<Box<Sleep>>,
    /// The user is told that the start of the range isn't checked yet.
    start_warned: bool,
    /// The last height the user is warned about.
    warned_to: Option<u64>,
}

impl<'a, S: Source<'a> + Send> RangeBlocks<'a, S> {
    /// Creates the reader of the range the source is of. `first_deadline` is the moment
    /// `--block-timeout` ends the wait for the first block at, if the time is counted from
    /// before the source is created, see [`first_deadline`].
    pub fn new(
        source: S,
        args: &'a Args,
        from: u64,
        to: u64,
        first_deadline: Option<Instant>,
    ) -> Self {
        Self {
            source,
            args,
            from,
            to,
            kept: VecDeque::new(),
            kept_bytes: 0,
            rest_from: Some(from),
            start: Start::Awaited,
            ended: false,
            check: None,
            suspicion: None,
            first_deadline,
            pause: Box::pin(sleep_until(after(args.check_interval))),
            start_warned: false,
            warned_to: None,
        }
    }

    /// Tells if the service has finished the stream: it has reached the end of the range.
    pub fn is_finished(&self) -> bool {
        self.source.is_finished()
    }

    /// Waits for the next block of the range. `None` is the end of the stream.
    ///
    /// Every wait of the reading of a range is a branch of the `select!` of this method, so
    /// nothing is waited for instead of the stream of the blocks.
    // The lint is triggered by the code generated by `tokio::select!`.
    #[allow(clippy::redundant_pub_crate)]
    pub async fn next(&mut self) -> Result<Option<BlockMessage>, NoBlock> {
        let limit = self.args.block_timeout;
        let deadline = self.first_deadline.take().or_else(|| limit.map(after));
        let timeout = timeout(deadline, limit);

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
            // The answer is waited for only if it has something to tell: the output may lack
            // the blocks with the heights which have been skipped while the check was made.
            if self.ended
                && (!self.is_finished() || (self.start == Start::Checked && !self.has_to_wait()))
            {
                return Ok(None);
            }

            tokio::select! {
                // What has come from the stream is taken whatever else has happened.
                biased;

                message = self.source.next(), if !self.ended => self.received(message)?,
                // It's the same moment as the one of `--block-timeout` if the wait is limited
                // by it, and what the check has found tells more than the timeout does.
                (loss, confirmed) = confirmed(self.suspicion.as_ref()) => {
                    return Err(self.lost(loss, confirmed));
                }
                // No block is waited for when the stream is over and its start is known: it's
                // the answer of the last check, which has its own time.
                reason = &mut timeout, if !(self.ended && self.start == Start::Checked) => {
                    return Err(NoBlock::Timeout(reason));
                }
                answer = answer(&mut self.check) => self.checked(answer, deadline)?,
                () = &mut self.pause, if self.is_idle() && self.has_to_check() => self.check(),
            }
        }
    }

    /// Takes what the stream of the blocks has given.
    fn received(&mut self, message: Option<Result<BlockMessage, Error>>) -> Result<(), NoBlock> {
        let message = message
            .transpose()
            .map_err(|error| NoBlock::Failed(error.to_string()))?;
        let first = self.start == Start::Awaited;
        let suspicion = self.suspicion.take();
        let Some(message) = message else {
            self.ended = true;

            // The stream has given nothing since the check has found that it has lost the rest
            // of the range, and it will give nothing: the service has finished it.
            if let Some(suspicion) = suspicion
                && self.is_finished()
            {
                return Err(self.lost(suspicion.loss, Confirmed::Finished));
            }

            // A finished stream without blocks has started from the first block of the range
            // as well only if the stream of the service still has the first height.
            if first {
                self.start = Start::Unchecked;

                if self.is_finished() {
                    self.check();
                }
            } else if let (Some(check), Some(rest_from)) = (&mut self.check, self.rest_from)
                && rest_from <= self.to
                && self.source.is_finished()
            {
                // The stream is finished without the heights which were waited for: for
                // the check which is being made they are skipped as the ones below a block are.
                check.heights.skip(rest_from, self.to);
            }

            return Ok(());
        };
        let height = message.id.height;
        // The heights below the block are skipped.
        let skipped = self
            .rest_from
            .filter(|rest_from| height > *rest_from)
            .map(|rest_from| (rest_from, height - 1));

        if let (Some(check), Some((from, to))) = (&mut self.check, skipped) {
            check.heights.skip(from, to);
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

        // The block ends the suspicion: it was sent before the stream has lost the rest of
        // the range. The heights below it are out of the stream by the answer of the check, as
        // all the heights of the rest are, so they are skipped with the warning. The answer tells
        // nothing if the start of the range has to be checked first.
        if let (Some(suspicion), Some(skipped)) = (suspicion, skipped)
            && self.start == Start::Checked
        {
            self.warn_about(vec![skipped], Some(suspicion.loss));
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

    /// Tells if the answer of the check which is being made has to be waited for when the stream
    /// of the blocks is over: heights have been skipped while the check was made.
    fn has_to_wait(&self) -> bool {
        self.check
            .as_ref()
            .is_some_and(|check| !check.heights.skipped.is_empty())
    }

    /// Tells if nothing is being found out about the stream: neither a check is being made, nor
    /// a block is waited for after one.
    const fn is_idle(&self) -> bool {
        self.check.is_none() && self.suspicion.is_none()
    }

    /// Starts a check, instead of the one which is being made if there is one.
    fn check(&mut self) {
        self.check = Some(Check {
            request: self.source.check(),
            deadline: after(self.args.check_interval),
            start: self.start == Start::Unchecked,
            heights: Heights::default(),
        });
    }

    /// Puts off the next check for `--check-interval`.
    fn pause(&mut self) {
        self.pause.as_mut().reset(after(self.args.check_interval));
    }

    /// Takes the answer of the check which is over. `limit` is the moment `--block-timeout`
    /// ends the wait for the block at, if it's given.
    fn checked(
        &mut self,
        answer: Result<Listed, Unanswered>,
        limit: Option<Instant>,
    ) -> Result<(), NoBlock> {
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

        match Found::new(answer.ok(), check.heights, self.progress()) {
            Found::Lost { loss, skipped } => {
                self.warn_about(skipped, Some(loss));
                self.suspect(loss, limit);
            }
            Found::MayLack { heights, because } => self.warn_about(heights, because),
            Found::Nothing => {}
        }

        Ok(())
    }

    /// What is known about the range now, for the answer of a check.
    const fn progress(&self) -> Progress {
        Progress {
            rest_from: self.rest_from,
            to: self.to,
            ended: self.ended,
        }
    }

    /// Starts to wait for a block after a check has found that the stream has lost the rest of
    /// the range: the time of `--check-interval`, but not longer than till `limit`, the moment
    /// `--block-timeout` ends the wait for the block at, if it's given.
    fn suspect(&mut self, loss: Loss, limit: Option<Instant>) {
        let interval = self.args.check_interval;
        let (deadline, confirmed) = match (after(interval), limit) {
            (silence, Some(limit)) if limit < silence => {
                let time = self.args.block_timeout.unwrap_or_default();

                (limit, Confirmed::Timeout(time))
            }
            (silence, _) => (silence, Confirmed::Silence(interval)),
        };

        self.suspicion = Some(Suspicion {
            loss,
            deadline,
            confirmed,
        });
    }

    /// Warns the user that the output may lack the blocks with the heights, which are given as
    /// their first and last ones. The user is told about a height once.
    fn warn_about(&mut self, heights: Vec<(u64, u64)>, because: Option<Loss>) {
        let heights = above(heights, self.warned_to);

        if let Some((_, last)) = heights.last() {
            self.warned_to = Some(*last);
            self.source
                .warn(&warning(&self.args.stream(), &heights, because));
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
            }) => return Err(NoBlock::Unavailable(self.loss(Loss::Empty))),
            Ok(_) => "the service doesn't report the earliest block of the stream".to_owned(),
            Err(Unanswered::Failed(reason)) => reason,
            Err(Unanswered::Late) => format!(
                "the service hasn't answered in {:?}",
                self.args.check_interval
            ),
        };

        // The blocks aren't given out without this check, so the user is told what is waited for.
        if !std::mem::replace(&mut self.start_warned, true) {
            self.source.warn(&format!(
                "the start of the range isn't checked yet: {unknown}; the check is repeated \
                 every {:?}",
                self.args.check_interval
            ));
        }

        Ok(())
    }

    /// The failure of a range whose rest isn't in the stream anymore, which a check has found
    /// and what has happened since then has confirmed.
    fn lost(&self, loss: Loss, confirmed: Confirmed) -> NoBlock {
        NoBlock::Unavailable(FetchError::Lost {
            loss: Box::new(self.loss(loss)),
            confirmed,
        })
    }

    /// The error which tells what the stream has lost of the range.
    fn loss(&self, loss: Loss) -> FetchError {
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
async fn answer(check: &mut Option<Check<'_>>) -> Result<Listed, Unanswered> {
    let Some(check) = check else {
        return pending().await;
    };

    timeout_at(check.deadline, &mut check.request)
        .await
        .map_err(|_| Unanswered::Late)?
        .map_err(Unanswered::Failed)
}

/// Waits until the wait for a block of a suspicion is over, forever if there is no suspicion.
/// Returns what the stream has lost, which is confirmed now.
async fn confirmed(suspicion: Option<&Suspicion>) -> (Loss, Confirmed) {
    let Some(suspicion) = suspicion else {
        return pending().await;
    };

    sleep_until(suspicion.deadline).await;

    (suspicion.loss, suspicion.confirmed)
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
    use std::collections::VecDeque;
    use std::future::{Future, poll_fn};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::Poll;
    use std::time::Duration;

    use block_client_rs::proto::block_message::Format;
    use block_client_rs::{BlockMessage, BlockMessageId, Error};
    use clap::Parser as _;
    use tokio::time::Instant;

    use super::{
        Found, Heights, Loss, NoBlock, Progress, RangeBlocks, Request, Source, above, late, warning,
    };
    use crate::{Args, Listed};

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

    /// The heights which have been skipped since a check was started.
    fn heights(skipped: &[(u64, u64)]) -> Heights {
        Heights {
            skipped: skipped.to_vec(),
        }
    }

    /// The stream has lost the rest of the range, and the output may lack the blocks with
    /// the heights which have been skipped while the check was made.
    fn lost(loss: Loss, skipped: &[(u64, u64)]) -> Found {
        Found::Lost {
            loss,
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
    fn range_is_lost_if_the_stream_has_no_height_of_its_rest() {
        assert_eq!(
            Found::new(EMPTY, heights(&[]), waiting(10)),
            lost(Loss::Empty, &[])
        );
        assert_eq!(
            Found::new(Some(earliest(21)), heights(&[]), waiting(10)),
            lost(below(21), &[])
        );
        // The latest block doesn't matter then.
        let without_latest = Some(Listed {
            earliest: Some(21),
            latest: None,
        });

        assert_eq!(
            Found::new(without_latest, heights(&[]), waiting(10)),
            lost(below(21), &[])
        );
    }

    /// The last height there is has no height above it: an empty stream has lost the rest of
    /// such a range as well.
    #[test]
    fn range_which_ends_with_the_last_height_is_lost_in_an_empty_stream() {
        let last = heights(&[]);
        let waiting = |rest_from| Progress {
            rest_from,
            to: u64::MAX,
            ended: false,
        };

        assert_eq!(
            Found::new(EMPTY, last.clone(), waiting(Some(u64::MAX))),
            lost(Loss::Empty, &[])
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
        let skipped = heights(&[(u64::MAX - 3, u64::MAX - 2)]);

        assert_eq!(
            Found::new(
                Some(earliest(u64::MAX)),
                skipped,
                waiting(Some(u64::MAX - 1))
            ),
            may_lack(
                &[(u64::MAX - 3, u64::MAX - 2), (u64::MAX - 1, u64::MAX - 1)],
                Some(below(u64::MAX))
            )
        );
    }

    /// What has come while the check was made doesn't change what the check has found for
    /// the heights which are still waited for: a block which was being sent when the stream lost
    /// it comes before the answer as well as after it. The heights which are already skipped
    /// aren't waited for.
    #[test]
    fn range_is_lost_whatever_has_come_while_the_check_was_made() {
        for (answer, loss) in [(EMPTY, Loss::Empty), (Some(earliest(21)), below(21))] {
            // Blocks 10 and 11 have come since the check was started.
            assert_eq!(
                Found::new(answer, heights(&[]), waiting(12)),
                lost(loss, &[])
            );
            // Block 12 has come, and the heights 10 and 11 are skipped.
            assert_eq!(
                Found::new(answer, heights(&[(10, 11)]), waiting(13)),
                lost(loss, &[(10, 11)])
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
        assert_eq!(
            Found::new(
                Some(earliest(21)),
                heights(&[(11, 11), (13, 14)]),
                waiting(16)
            ),
            lost(below(21), &[(11, 11), (13, 14)])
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

    /// The time of `--check-interval` in the tests of the reading of a range: its default.
    const INTERVAL: Duration = Duration::from_secs(30);

    /// What a test gives to the reader of a range. The events come one by one, in their order:
    /// an event comes only when all the ones before it have come, whatever the reader waits for.
    #[derive(Debug, Clone, Copy)]
    enum Event {
        /// The stream gives the block with the height.
        Block(u64),
        /// The service finishes the stream.
        Done,
        /// The stream is closed without being finished.
        Closed,
        /// The stream returns an error.
        Failed,
        /// Nothing comes until the reader starts a check.
        Check,
        /// The check which is being made is answered.
        Answer(Listed),
    }

    /// The source of a range which gives the events of a test. There is no service behind it,
    /// so nothing but the test decides what the reader gets first: a block, the end of
    /// the stream or the answer of a check.
    struct Script {
        events: Arc<Mutex<VecDeque<Event>>>,
        /// The stream is over, and it's finished.
        finished: bool,
        /// How many checks the reader has started.
        checks: Arc<AtomicUsize>,
        warnings: Arc<Mutex<Vec<String>>>,
    }

    impl<'a> Source<'a> for Script {
        fn next(&mut self) -> impl Future<Output = Option<Result<BlockMessage, Error>>> + Send {
            // The reader asks again after anything it has waited for, so nothing has to wake it.
            poll_fn(|_| {
                let mut events = self.events.lock().unwrap();
                let item = match events.front() {
                    Some(Event::Block(height)) => Some(Ok(block(*height))),
                    Some(Event::Failed) => Some(Err(Error::InvalidResponse("a broken response"))),
                    Some(Event::Done) => {
                        self.finished = true;
                        None
                    }
                    Some(Event::Closed) => None,
                    Some(Event::Check | Event::Answer(_)) | None => return Poll::Pending,
                };

                events.pop_front();
                drop(events);
                Poll::Ready(item)
            })
        }

        fn is_finished(&self) -> bool {
            self.finished
        }

        fn check(&self) -> Request<'a> {
            let events = Arc::clone(&self.events);

            self.checks.fetch_add(1, Ordering::Relaxed);
            // The events which wait for the check may come now.
            events
                .lock()
                .unwrap()
                .pop_front_if(|event| matches!(event, Event::Check));

            Box::pin(poll_fn(move |_| {
                let answer = events
                    .lock()
                    .unwrap()
                    .pop_front_if(|event| matches!(event, Event::Answer(_)));

                match answer {
                    Some(Event::Answer(listed)) => Poll::Ready(Ok(listed)),
                    _ => Poll::Pending,
                }
            }))
        }

        fn warn(&mut self, warning: &str) {
            self.warnings.lock().unwrap().push(warning.to_owned());
        }
    }

    /// How the reading of a range is over.
    #[derive(Debug, PartialEq, Eq)]
    enum End {
        /// The service has finished the stream.
        Finished,
        /// The stream is closed without being finished.
        Closed,
        /// See [`NoBlock`]: the variants with their reasons.
        Failed(String),
        Unavailable(String),
        Timeout(String),
    }

    /// What the reader of a range has done with the events of a test.
    #[derive(Debug)]
    struct Read {
        /// The heights of the blocks the reader has given out.
        heights: Vec<u64>,
        end: End,
        warnings: Vec<String>,
        /// How many checks the reader has started.
        checks: usize,
        /// How long the reading has taken by the clock of the test.
        time: Duration,
    }

    /// The arguments of the utility for a range of the stream `stream`, with the options.
    fn args(options: &[&str]) -> Args {
        let arguments = [
            "block-fetcher",
            "--url",
            "http://localhost:4300",
            "--token",
            "token",
            "--stream-name",
            "stream",
            "--blocks",
            "1-3",
        ];
        let args = Args::try_parse_from(arguments.iter().chain(options)).unwrap();

        assert_eq!(args.check_interval, INTERVAL);
        args
    }

    fn block(height: u64) -> BlockMessage {
        BlockMessage::new(
            BlockMessageId::whole(height),
            Format::PayloadAuroraBlockV2,
            vec![1, 2, 3],
        )
    }

    /// What a test changes in the reading of a range.
    #[derive(Debug, Clone, Copy, Default)]
    struct Reading {
        /// How long the first block is written to the output: the next one is asked for after
        /// that.
        first_write: Duration,
        /// How long before the reading the time of `--block-timeout` for the first block has
        /// been started, as it is when the stream is opened in this time.
        opened_in: Option<Duration>,
    }

    /// Reads the range with the heights from `from` to `to` to its end from the events.
    /// The clock of the test has to be stopped: the waits take no time then, and a reading
    /// which doesn't end is a failure of the test, not a test which hangs.
    async fn read(args: &Args, from: u64, to: u64, events: &[Event]) -> Read {
        read_as(args, from, to, events, Reading::default()).await
    }

    /// Reads the range as `read` does, with what the test changes in the reading.
    async fn read_as(args: &Args, from: u64, to: u64, events: &[Event], reading: Reading) -> Read {
        let checks = Arc::new(AtomicUsize::new(0));
        let warnings = Arc::new(Mutex::new(Vec::new()));
        let script = Script {
            events: Arc::new(Mutex::new(events.iter().copied().collect())),
            finished: false,
            checks: Arc::clone(&checks),
            warnings: Arc::clone(&warnings),
        };
        let started = Instant::now();
        // The time of the first block which is left when the stream is opened.
        let first_deadline = reading
            .opened_in
            .map(|opened_in| started + args.block_timeout.unwrap().checked_sub(opened_in).unwrap());
        let mut blocks = RangeBlocks::new(script, args, from, to, first_deadline);
        let mut heights = Vec::new();
        let reading = async {
            loop {
                match blocks.next().await {
                    Ok(Some(message)) => {
                        if heights.is_empty() {
                            tokio::time::sleep(reading.first_write).await;
                        }

                        heights.push(message.id.height);
                    }
                    Ok(None) if blocks.is_finished() => break End::Finished,
                    Ok(None) => break End::Closed,
                    Err(NoBlock::Failed(reason)) => break End::Failed(reason),
                    Err(NoBlock::Unavailable(error)) => break End::Unavailable(error.to_string()),
                    Err(NoBlock::Timeout(reason)) => break End::Timeout(reason),
                }
            }
        };
        let end = tokio::time::timeout(100 * INTERVAL, reading)
            .await
            .expect("the reading of the range is expected to end");
        let time = started.elapsed();
        let warnings = warnings.lock().unwrap().clone();

        Read {
            heights,
            end,
            warnings,
            checks: checks.load(Ordering::Relaxed),
            time,
        }
    }

    /// The warning about the heights of the stream `stream`.
    fn warned(heights: &[(u64, u64)], because: Loss) -> Vec<String> {
        vec![warning("`stream`", heights, Some(because))]
    }

    /// The warning about the heights of the stream `stream` which have been skipped while
    /// a check without an answer was made.
    fn warned_without_answer(heights: &[(u64, u64)]) -> Vec<String> {
        vec![warning("`stream`", heights, None)]
    }

    /// A block may come before the answer of the check which was started before it, and after
    /// it. The second one is a block which was sent before it was removed from the stream:
    /// by the answer the stream has lost the rest of the range, and the block is still on its
    /// way. The range is read in the same way in both orders, also if the check is started
    /// before the block which precedes them is received.
    #[tokio::test(start_paused = true)]
    async fn block_and_the_answer_of_a_check_come_in_any_order() {
        let args = args(&[]);
        // The earliest block of the stream by the answer: the block which comes, the one above
        // the range, and none.
        let answers = [
            (earliest(3), below(3)),
            (earliest(4), below(4)),
            (EMPTY.unwrap(), Loss::Empty),
        ];

        for (listed, loss) in answers {
            let block_first = [
                Event::Block(1),
                Event::Check,
                Event::Block(3),
                Event::Answer(listed),
                Event::Done,
            ];
            let answer_first = [
                Event::Block(1),
                Event::Check,
                Event::Answer(listed),
                Event::Block(3),
                Event::Done,
            ];

            let check_first = [
                Event::Check,
                Event::Block(1),
                Event::Answer(listed),
                Event::Block(3),
                Event::Done,
            ];

            for events in [block_first, answer_first, check_first] {
                let read = read(&args, 1, 3, &events).await;

                assert_eq!(read.end, End::Finished, "{events:?}");
                assert_eq!(read.heights, [1, 3], "{events:?}");
                assert_eq!(read.warnings, warned(&[(2, 2)], loss), "{events:?}");
                // The block has come at once, so nothing but the check is waited for.
                assert_eq!((read.checks, read.time), (1, INTERVAL), "{events:?}");
            }
        }
    }

    /// The same for the end of the stream, when the stream still has a height of the rest of
    /// the range by the answer.
    #[tokio::test(start_paused = true)]
    async fn end_of_the_stream_and_the_answer_of_a_check_come_in_any_order() {
        let args = args(&[]);
        let done_first = [
            Event::Block(1),
            Event::Check,
            Event::Done,
            Event::Answer(earliest(3)),
        ];
        let answer_first = [
            Event::Block(1),
            Event::Check,
            Event::Answer(earliest(3)),
            Event::Done,
        ];

        for events in [done_first, answer_first] {
            let read = read(&args, 1, 3, &events).await;

            assert_eq!(read.end, End::Finished, "{events:?}");
            assert_eq!(read.heights, [1], "{events:?}");
            assert_eq!(read.warnings, warned(&[(2, 2)], below(3)), "{events:?}");
        }
    }

    /// The stream has no height of the rest of the range by the answer of a check. If
    /// the service has finished the stream before the answer, the heights are skipped with
    /// a warning, as the ones a stream is finished without are. If it finishes the stream after
    /// the answer, nothing has come since the stream was found to have lost them: it's
    /// the failure of the range.
    #[tokio::test(start_paused = true)]
    async fn stream_finished_after_it_has_lost_the_rest_of_the_range_is_a_failure() {
        let args = args(&[]);
        let done_first = [
            Event::Block(1),
            Event::Check,
            Event::Done,
            Event::Answer(earliest(4)),
        ];
        let read_done_first = read(&args, 1, 3, &done_first).await;

        assert_eq!(read_done_first.end, End::Finished);
        assert_eq!(read_done_first.heights, [1]);
        assert_eq!(read_done_first.warnings, warned(&[(2, 3)], below(4)));

        for (listed, lost) in [
            (
                earliest(4),
                "the stream `stream` doesn't have the blocks 2-3 anymore: its earliest block is \
                 4 now",
            ),
            (
                EMPTY.unwrap(),
                "the service reports no blocks in the stream `stream`",
            ),
        ] {
            let answer_first = [
                Event::Block(1),
                Event::Check,
                Event::Answer(listed),
                Event::Done,
            ];
            let read = read(&args, 1, 3, &answer_first).await;

            assert_eq!(
                read.end,
                End::Unavailable(format!(
                    "{lost}, and the service has finished the stream of the blocks without \
                     a block since then"
                ))
            );
            assert_eq!(read.heights, [1]);
            assert_eq!(read.warnings, [""; 0]);
            // The end of the stream isn't waited for.
            assert_eq!((read.checks, read.time), (1, INTERVAL));
        }
    }

    /// No block comes after a check has found that the stream has lost the rest of the range.
    /// The range fails when the stream has been read for `--check-interval` more, not at once,
    /// and no check is made in this time.
    #[tokio::test(start_paused = true)]
    async fn range_fails_when_no_block_comes_after_the_stream_has_lost_its_rest() {
        let args = args(&[]);
        let silence =
            "no block has been received in 30s since then, the time of `--check-interval`";
        let cases = [
            (
                vec![Event::Block(1), Event::Check, Event::Answer(earliest(4))],
                vec![1],
                format!(
                    "the stream `stream` doesn't have the blocks 2-3 anymore: its earliest \
                     block is 4 now, and {silence}"
                ),
            ),
            (
                vec![Event::Block(1), Event::Check, Event::Answer(EMPTY.unwrap())],
                vec![1],
                format!("the service reports no blocks in the stream `stream`, and {silence}"),
            ),
            // Nothing is received at all.
            (
                vec![Event::Check, Event::Answer(EMPTY.unwrap())],
                vec![],
                format!("the service reports no blocks in the stream `stream`, and {silence}"),
            ),
        ];

        for (events, heights, reason) in cases {
            let read = read(&args, 1, 3, &events).await;

            assert_eq!(read.end, End::Unavailable(reason), "{events:?}");
            assert_eq!(read.heights, heights, "{events:?}");
            assert_eq!(read.warnings, [""; 0], "{events:?}");
            assert_eq!((read.checks, read.time), (1, 2 * INTERVAL), "{events:?}");
        }
    }

    /// `--block-timeout` limits the whole wait for a block, so the stream isn't read longer for
    /// a block which may be on its way either. The failure is still what the check has found.
    #[tokio::test(start_paused = true)]
    async fn block_timeout_limits_the_wait_for_a_block_which_may_be_on_its_way() {
        let events = [Event::Block(1), Event::Check, Event::Answer(earliest(4))];
        let lost = "the stream `stream` doesn't have the blocks 2-3 anymore: its earliest block \
                    is 4 now";

        // The time of `--block-timeout` is over before the one of `--check-interval`.
        let read_shorter = read(&args(&["--block-timeout", "40"]), 1, 3, &events).await;

        assert_eq!(
            read_shorter.end,
            End::Unavailable(format!(
                "{lost}, and the next block isn't received in 40s, the time of `--block-timeout`"
            ))
        );
        assert_eq!(read_shorter.time, Duration::from_secs(40));

        // And after it.
        let read_longer = read(&args(&["--block-timeout", "100"]), 1, 3, &events).await;

        assert_eq!(
            read_longer.end,
            End::Unavailable(format!(
                "{lost}, and no block has been received in 30s since then, the time of \
                 `--check-interval`"
            ))
        );
        assert_eq!(read_longer.time, 2 * INTERVAL);

        // A block which comes in the time is given out, and the time of the next block is
        // counted from it.
        let with_block = [
            Event::Block(1),
            Event::Check,
            Event::Answer(earliest(4)),
            Event::Block(3),
            Event::Done,
        ];
        let read = read(&args(&["--block-timeout", "40"]), 1, 3, &with_block).await;

        assert_eq!(read.end, End::Finished);
        assert_eq!(read.heights, [1, 3]);
    }

    /// A block ends the suspicion, and the rest of the range is read as before it: the stream
    /// is checked again when it's silent, and the range fails if it has lost the rest by then.
    #[tokio::test(start_paused = true)]
    async fn rest_of_the_range_is_checked_again_after_a_block_has_come() {
        let args = args(&[]);
        let events = [
            Event::Block(1),
            Event::Check,
            Event::Answer(earliest(7)),
            Event::Block(3),
            Event::Check,
            Event::Answer(earliest(7)),
        ];
        let read = read(&args, 1, 5, &events).await;

        assert_eq!(
            read.end,
            End::Unavailable(
                "the stream `stream` doesn't have the blocks 4-5 anymore: its earliest block is \
                 7 now, and no block has been received in 30s since then, the time of \
                 `--check-interval`"
                    .to_owned()
            )
        );
        assert_eq!(read.heights, [1, 3]);
        // The height which is skipped. The ones which are still waited for are in the failure.
        assert_eq!(read.warnings, warned(&[(2, 2)], below(7)));
        assert_eq!((read.checks, read.time), (2, 3 * INTERVAL));
    }

    /// A stream which is closed or fails while a block is waited for after a check is over as
    /// it is at any other time: it isn't the stream which has lost the range.
    #[tokio::test(start_paused = true)]
    async fn error_of_the_stream_is_not_the_loss_of_the_range() {
        let args = args(&[]);
        let until = [Event::Block(1), Event::Check, Event::Answer(earliest(4))];
        let closed = [&until[..], &[Event::Closed]].concat();
        let failed = [&until[..], &[Event::Failed]].concat();

        assert_eq!(read(&args, 1, 3, &closed).await.end, End::Closed);
        assert_eq!(
            read(&args, 1, 3, &failed).await.end,
            End::Failed("invalid response of the service: a broken response".to_owned())
        );
    }

    /// The first block of the stream comes after a check has found that the stream has lost
    /// the range, and it isn't the first block of the range. The start of the range is checked
    /// then, as it's for any such block: what the check before the block has found tells nothing
    /// about it.
    #[tokio::test(start_paused = true)]
    async fn start_of_the_range_is_checked_for_a_block_which_ends_a_suspicion() {
        let args = args(&[]);
        let events = [
            Event::Check,
            Event::Answer(earliest(4)),
            Event::Block(2),
            Event::Answer(earliest(2)),
        ];
        let read = read(&args, 1, 3, &events).await;

        assert_eq!(
            read.end,
            End::Unavailable(
                "the stream `stream` has lost block 1, the start of the range, while the range \
                 was being fetched: its earliest block is 2 now"
                    .to_owned()
            )
        );
        assert_eq!(read.heights, [0; 0]);
        assert_eq!(read.warnings, [""; 0]);
        assert_eq!(read.checks, 2);
    }

    /// A block above a height without a block comes, or the service finishes the stream without
    /// the last heights of the range, while a check is being made, and the check isn't answered.
    /// The heights are skipped, and the user is warned that they aren't known to be the ones
    /// without blocks. The range is over when the time of the check is: its answer is waited
    /// for, also when the stream is already finished.
    #[tokio::test(start_paused = true)]
    async fn heights_skipped_during_a_check_without_an_answer_are_warned_about() {
        let args = args(&[]);
        let block = [Event::Block(1), Event::Check, Event::Block(3), Event::Done];
        let done = [Event::Block(1), Event::Check, Event::Done];

        for (events, heights, skipped) in [
            (&block[..], &[1, 3][..], (2, 2)),
            (&done[..], &[1][..], (2, 3)),
        ] {
            let read = read(&args, 1, 3, events).await;

            assert_eq!(read.end, End::Finished, "{events:?}");
            assert_eq!(read.heights, heights, "{events:?}");
            assert_eq!(
                read.warnings,
                warned_without_answer(&[skipped]),
                "{events:?}"
            );
            // The check is started after the interval and has as long to be answered.
            assert_eq!((read.checks, read.time), (1, 2 * INTERVAL), "{events:?}");
        }
    }

    /// The first block is written to the output for so long that a check is started when
    /// the next block is asked for. The rest of the range and the end of the stream come while
    /// the check is being made, and the time of `--block-timeout` is over before the one of
    /// the check. All the blocks are received, so there is nothing to fail the range for.
    #[tokio::test(start_paused = true)]
    async fn block_timeout_does_not_fail_a_range_which_the_service_has_finished() {
        const WRITE: Duration = Duration::from_secs(53);

        let args = args(&["--block-timeout", "15"]);
        let slow = Reading {
            first_write: WRITE,
            ..Reading::default()
        };

        // No height is skipped: the answer of the check has nothing to tell, so the range is
        // over at once.
        let events = [Event::Block(1), Event::Check, Event::Block(2), Event::Done];
        let read = read_as(&args, 1, 2, &events, slow).await;

        assert_eq!(read.end, End::Finished);
        assert_eq!(read.heights, [1, 2]);
        assert_eq!(read.warnings, [""; 0]);
        assert_eq!((read.checks, read.time), (1, WRITE));

        // Heights are skipped, below a block and at the end of the range: the answer of
        // the check is waited for as long as the check has, not as `--block-timeout` lets.
        let skipped_below = [Event::Block(1), Event::Check, Event::Block(3), Event::Done];
        let skipped_at_the_end = [Event::Block(1), Event::Check, Event::Block(2), Event::Done];

        for (events, heights, skipped) in [
            (skipped_below, [1, 3], (2, 2)),
            (skipped_at_the_end, [1, 2], (3, 3)),
        ] {
            let read = read_as(&args, 1, 3, &events, slow).await;

            assert_eq!(read.end, End::Finished, "{events:?}");
            assert_eq!(read.heights, heights, "{events:?}");
            assert_eq!(
                read.warnings,
                warned_without_answer(&[skipped]),
                "{events:?}"
            );
            assert_eq!(
                (read.checks, read.time),
                (1, WRITE + INTERVAL),
                "{events:?}"
            );
        }

        // The answer which comes is used.
        let answered = [
            Event::Block(1),
            Event::Check,
            Event::Block(2),
            Event::Done,
            Event::Answer(earliest(5)),
        ];
        let read = read_as(&args, 1, 3, &answered, slow).await;

        assert_eq!(read.end, End::Finished);
        assert_eq!(read.warnings, warned(&[(3, 3)], below(5)));
        assert_eq!(read.time, WRITE);
    }

    /// `--block-timeout` still limits the wait while a block may come: the stream isn't
    /// finished, or its start isn't checked.
    #[tokio::test(start_paused = true)]
    async fn block_timeout_limits_the_wait_while_the_stream_is_not_over() {
        let args = args(&["--block-timeout", "15"]);
        let timeout = End::Timeout(
            "the next block isn't received in 15s, the time of `--block-timeout`".to_owned(),
        );

        // The stream is silent after its first block.
        let read_silent = read(&args, 1, 3, &[Event::Block(1)]).await;

        assert_eq!(read_silent.end, timeout);
        assert_eq!(read_silent.heights, [1]);

        // The service finishes the stream without blocks, and the check of the start of
        // the range isn't answered.
        let read_unchecked = read(&args, 1, 3, &[Event::Done]).await;

        assert_eq!(read_unchecked.end, timeout);
        assert_eq!(read_unchecked.time, Duration::from_secs(15));
    }

    /// The time of `--block-timeout` for the first block is counted from before the stream is
    /// opened: what is left of it when the stream is opened limits the wait for the block and
    /// the wait for a block which may be on its way. The time of the next blocks is counted
    /// from the moment they are asked for.
    #[tokio::test(start_paused = true)]
    async fn time_of_the_first_block_includes_the_opening_of_the_stream() {
        let shorter = args(&["--block-timeout", "40"]);
        let opened_late = Reading {
            opened_in: Some(Duration::from_secs(30)),
            ..Reading::default()
        };
        let timeout = End::Timeout(
            "the next block isn't received in 40s, the time of `--block-timeout`".to_owned(),
        );

        // The stream is opened in 30 seconds, so the first block has 10 seconds to come.
        let read_silent = read_as(&shorter, 1, 3, &[], opened_late).await;

        assert_eq!(read_silent.end, timeout);
        assert_eq!(read_silent.time, Duration::from_secs(10));

        // The next block has all the time.
        let read_second = read_as(&shorter, 1, 3, &[Event::Block(1)], opened_late).await;

        assert_eq!(read_second.end, timeout);
        assert_eq!(read_second.heights, [1]);
        assert_eq!(read_second.time, Duration::from_secs(40));

        // The wait for a block which may be on its way after a check: the check is started
        // after the interval, 30 seconds, and what is left of the time of the first block is
        // shorter than one more interval.
        let longer = args(&["--block-timeout", "70"]);
        let events = [Event::Check, Event::Answer(EMPTY.unwrap())];
        let read = read_as(&longer, 1, 3, &events, opened_late).await;

        assert_eq!(
            read.end,
            End::Unavailable(
                "the service reports no blocks in the stream `stream`, and the next block \
                 isn't received in 70s, the time of `--block-timeout`"
                    .to_owned()
            )
        );
        assert_eq!(read.time, Duration::from_secs(40));
    }
}
