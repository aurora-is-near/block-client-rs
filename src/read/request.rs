//! Requests for reading blocks: for a stream and for a single message, with their policies and
//! delivery settings.

use crate::message::{BlockMessageId, BlockPayloadCompression, BlockPayloadFormat};
use crate::proto::block_stream_filter::{HeadersFilter, ShardList};
use crate::proto::{
    BlockMessageDeliverySettings, BlockStreamDeliverySettings, BlockStreamFilter,
    GetBlockMessageRequest, ReceiveBlocksRequest, block_stream_filter,
    receive_blocks_request as proto,
};

/// Request for a stream of blocks.
///
/// ```
/// use block_client_rs::{BlockMessageId, BlocksRequest, CatchupPolicy, StartPolicy};
///
/// let request = BlocksRequest::new("my_stream")
///     .with_start_policy(StartPolicy::StartExactlyOnTarget(BlockMessageId::whole(42)))
///     .with_catchup_policy(CatchupPolicy::CatchupWait);
///
/// assert_eq!(request.stream_name, "my_stream");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BlocksRequest {
    /// Name of the stream to receive blocks from
    pub stream_name: String,
    /// Optional clarification in case there are multiple streams with the same name but from
    /// different sources
    pub stream_origin: String,
    /// Start policy
    pub start_policy: StartPolicy,
    /// Catchup policy
    pub catchup_policy: CatchupPolicy,
    /// Stop policy
    pub stop_policy: StopPolicy,
    /// Delivery settings. The default settings of the service are used if they aren't set.
    pub delivery_settings: Option<StreamDeliverySettings>,
    /// Delivery settings which are used during a catchup. The default settings of the service
    /// are used if they aren't set.
    pub catchup_delivery_settings: Option<StreamDeliverySettings>,
    /// IDs of the zstd dictionaries the caller already has, so the service doesn't have to send
    /// them: little-endian numbers with the first 8 bytes of the SHA-3 256 hashes of
    /// the dictionaries, see [`BlockMessage::zstd_dict_sha3_hash`](crate::BlockMessage::zstd_dict_sha3_hash).
    pub cached_zstd_dicts_sha3_hashes: Vec<u64>,
}

impl BlocksRequest {
    /// Creates a request for all the blocks of the stream: from the earliest available one, without
    /// a stop, with the default settings of the service.
    #[must_use]
    pub fn new<S: Into<String>>(stream_name: S) -> Self {
        Self {
            stream_name: stream_name.into(),
            stream_origin: String::new(),
            start_policy: StartPolicy::default(),
            catchup_policy: CatchupPolicy::default(),
            stop_policy: StopPolicy::default(),
            delivery_settings: None,
            catchup_delivery_settings: None,
            cached_zstd_dicts_sha3_hashes: Vec::new(),
        }
    }

    /// Sets the origin of the stream.
    #[must_use]
    pub fn with_stream_origin<S: Into<String>>(mut self, stream_origin: S) -> Self {
        self.stream_origin = stream_origin.into();
        self
    }

    /// Sets the start policy.
    #[must_use]
    pub const fn with_start_policy(mut self, start_policy: StartPolicy) -> Self {
        self.start_policy = start_policy;
        self
    }

    /// Sets the catchup policy.
    #[must_use]
    pub const fn with_catchup_policy(mut self, catchup_policy: CatchupPolicy) -> Self {
        self.catchup_policy = catchup_policy;
        self
    }

    /// Sets the stop policy.
    #[must_use]
    pub const fn with_stop_policy(mut self, stop_policy: StopPolicy) -> Self {
        self.stop_policy = stop_policy;
        self
    }

    /// Sets the delivery settings: [`StreamDeliverySettings`], or only one of their parts,
    /// [`DeliverySettings`] or [`StreamFilter`].
    #[must_use]
    pub fn with_delivery_settings<S: Into<StreamDeliverySettings>>(mut self, settings: S) -> Self {
        self.delivery_settings = Some(settings.into());
        self
    }

    /// Sets the delivery settings which are used during a catchup.
    #[must_use]
    pub fn with_catchup_delivery_settings<S: Into<StreamDeliverySettings>>(
        mut self,
        settings: S,
    ) -> Self {
        self.catchup_delivery_settings = Some(settings.into());
        self
    }

    /// Sets the IDs of the zstd dictionaries the caller already has.
    #[must_use]
    pub fn with_cached_zstd_dicts<I: IntoIterator<Item = u64>>(mut self, sha3_hashes: I) -> Self {
        self.cached_zstd_dicts_sha3_hashes = sha3_hashes.into_iter().collect();
        self
    }
}

/// Defines the message the stream starts from.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StartPolicy {
    /// Start on the earliest available message
    #[default]
    StartOnEarliestAvailable,
    /// Start on the latest available message
    StartOnLatestAvailable,
    /// Start exactly on target, return error if no such target
    StartExactlyOnTarget(BlockMessageId),
    /// Start on a message which comes exactly after the target, return error if no such target
    StartExactlyAfterTarget(BlockMessageId),
    /// Start on the earliest available message that is greater or equal to the target
    StartOnClosestToTarget(BlockMessageId),
    /// Start on the earliest available message that is strictly greater than target
    StartOnEarliestAfterTarget(BlockMessageId),
}

impl StartPolicy {
    /// Value of the policy in the gRPC request.
    #[must_use]
    pub const fn policy(&self) -> i32 {
        let policy = match self {
            Self::StartOnEarliestAvailable => proto::StartPolicy::StartOnEarliestAvailable,
            Self::StartOnLatestAvailable => proto::StartPolicy::StartOnLatestAvailable,
            Self::StartExactlyOnTarget(_) => proto::StartPolicy::StartExactlyOnTarget,
            Self::StartExactlyAfterTarget(_) => proto::StartPolicy::StartExactlyAfterTarget,
            Self::StartOnClosestToTarget(_) => proto::StartPolicy::StartOnClosestToTarget,
            Self::StartOnEarliestAfterTarget(_) => proto::StartPolicy::StartOnEarliestAfterTarget,
        };

        policy as i32
    }

    /// ID of the target message if the policy has one.
    #[must_use]
    pub const fn target(&self) -> Option<BlockMessageId> {
        match self {
            Self::StartOnEarliestAvailable | Self::StartOnLatestAvailable => None,
            Self::StartExactlyOnTarget(target)
            | Self::StartExactlyAfterTarget(target)
            | Self::StartOnClosestToTarget(target)
            | Self::StartOnEarliestAfterTarget(target) => Some(*target),
        }
    }
}

/// Defines when the stream has to stop.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StopPolicy {
    /// Never stop, consume new blocks as they arrive
    #[default]
    Never,
    /// Don't send messages greater than target
    AfterTarget(BlockMessageId),
    /// Don't send messages greater or equal to the target
    BeforeTarget(BlockMessageId),
}

impl StopPolicy {
    /// Value of the policy in the gRPC request.
    const fn policy(&self) -> i32 {
        let policy = match self {
            Self::Never => proto::StopPolicy::StopNever,
            Self::AfterTarget(_) => proto::StopPolicy::StopAfterTarget,
            Self::BeforeTarget(_) => proto::StopPolicy::StopBeforeTarget,
        };

        policy as i32
    }

    /// ID of the target message if the policy has one.
    const fn target(&self) -> Option<BlockMessageId> {
        match self {
            Self::Never => None,
            Self::AfterTarget(target) | Self::BeforeTarget(target) => Some(*target),
        }
    }
}

/// Defines how service should behave if the start target is not yet available.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CatchupPolicy {
    /// Return an error if the catchup is needed
    #[default]
    CatchupPanic,
    /// Don't send anything until catch up
    CatchupWait,
    /// Stream normally from whatever is available before the start target
    CatchupStream,
}

impl CatchupPolicy {
    /// Value of the policy in the gRPC request.
    const fn policy(self) -> i32 {
        let policy = match self {
            Self::CatchupPanic => proto::CatchupPolicy::CatchupPanic,
            Self::CatchupWait => proto::CatchupPolicy::CatchupWait,
            Self::CatchupStream => proto::CatchupPolicy::CatchupStream,
        };

        policy as i32
    }
}

/// Defines the content of the delivered messages.
///
/// By default, the messages are delivered with payloads, which aren't compressed, in the format
/// of the stream.
///
/// ```
/// use block_client_rs::DeliverySettings;
/// use block_client_rs::proto::block_message::Compression;
///
/// let settings = DeliverySettings::new().with_allow_compression(Compression::Zstd);
///
/// assert_eq!(settings.allow_compression, Compression::Zstd);
/// ```
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeliverySettings {
    /// Deliver the messages without payloads.
    pub exclude_payload: bool,
    /// Compression the service is allowed to apply to the payloads. The client doesn't decompress
    /// them, see [`BlockMessage::compression`](crate::BlockMessage::compression).
    pub allow_compression: BlockPayloadCompression,
    /// Format the payloads have to be delivered in. The service returns an error if it can't
    /// satisfy the requirement.
    pub require_format: Option<BlockPayloadFormat>,
}

impl DeliverySettings {
    /// Creates the default delivery settings.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets whether the messages are delivered without payloads.
    #[must_use]
    pub const fn with_exclude_payload(mut self, exclude_payload: bool) -> Self {
        self.exclude_payload = exclude_payload;
        self
    }

    /// Sets the compression the service is allowed to apply to the payloads.
    #[must_use]
    pub fn with_allow_compression<C: Into<BlockPayloadCompression>>(
        mut self,
        allow_compression: C,
    ) -> Self {
        self.allow_compression = allow_compression.into();
        self
    }

    /// Sets the format the payloads have to be delivered in.
    #[must_use]
    pub fn with_require_format<F: Into<BlockPayloadFormat>>(mut self, require_format: F) -> Self {
        self.require_format = Some(require_format.into());
        self
    }
}

impl From<DeliverySettings> for BlockMessageDeliverySettings {
    fn from(value: DeliverySettings) -> Self {
        Self {
            exclude_payload: value.exclude_payload,
            allow_compression: value.allow_compression.value(),
            require_format: value.require_format.map(BlockPayloadFormat::value),
        }
    }
}

/// Defines which messages of a stream are delivered and what they contain.
///
/// ```
/// use block_client_rs::{DeliverySettings, ShardsFilter, StreamDeliverySettings, StreamFilter};
///
/// // Only the headers of the blocks, without payloads.
/// let settings = StreamDeliverySettings::new()
///     .with_filter(StreamFilter::new().with_shards(ShardsFilter::ExcludeAll))
///     .with_content(DeliverySettings::new().with_exclude_payload(true));
///
/// assert!(settings.filter.is_some());
/// ```
#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamDeliverySettings {
    /// Filter of the messages. All the messages of the stream are delivered if it isn't set.
    pub filter: Option<StreamFilter>,
    /// Content of the delivered messages. The default settings of the service are used if it
    /// isn't set.
    pub content: Option<DeliverySettings>,
}

impl StreamDeliverySettings {
    /// Creates the settings without a filter and with the default content of the messages.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the filter of the messages.
    #[must_use]
    pub fn with_filter(mut self, filter: StreamFilter) -> Self {
        self.filter = Some(filter);
        self
    }

    /// Sets the content of the delivered messages.
    #[must_use]
    pub const fn with_content(mut self, content: DeliverySettings) -> Self {
        self.content = Some(content);
        self
    }
}

impl From<DeliverySettings> for StreamDeliverySettings {
    fn from(content: DeliverySettings) -> Self {
        Self::new().with_content(content)
    }
}

impl From<StreamFilter> for StreamDeliverySettings {
    fn from(filter: StreamFilter) -> Self {
        Self::new().with_filter(filter)
    }
}

impl From<StreamDeliverySettings> for BlockStreamDeliverySettings {
    fn from(value: StreamDeliverySettings) -> Self {
        Self {
            filter: value.filter.map(Into::into),
            content: value.content.map(Into::into),
        }
    }
}

/// Filter of the messages of a stream. By default, all the messages are delivered.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamFilter {
    /// Don't deliver the headers of the blocks.
    pub exclude_headers: bool,
    /// Shards of the blocks to deliver.
    pub shards: ShardsFilter,
}

impl StreamFilter {
    /// Creates a filter which delivers all the messages.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets whether the headers of the blocks are excluded.
    #[must_use]
    pub const fn with_exclude_headers(mut self, exclude_headers: bool) -> Self {
        self.exclude_headers = exclude_headers;
        self
    }

    /// Sets the shards of the blocks to deliver.
    #[must_use]
    pub fn with_shards(mut self, shards: ShardsFilter) -> Self {
        self.shards = shards;
        self
    }
}

impl From<StreamFilter> for BlockStreamFilter {
    fn from(value: StreamFilter) -> Self {
        let shards_filter = match value.shards {
            ShardsFilter::All => None,
            ShardsFilter::ExcludeAll => {
                Some(block_stream_filter::ShardsFilter::ExcludeAllShards(()))
            }
            ShardsFilter::Include(shards) => Some(
                block_stream_filter::ShardsFilter::IncludeShardList(ShardList { shards }),
            ),
            ShardsFilter::Exclude(shards) => Some(
                block_stream_filter::ShardsFilter::ExcludeShardList(ShardList { shards }),
            ),
        };

        Self {
            headers_filter: value
                .exclude_headers
                .then_some(HeadersFilter::ExcludeHeaders(())),
            shards_filter,
        }
    }
}

/// Defines the shards of the blocks which are delivered.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ShardsFilter {
    /// Deliver all the shards.
    #[default]
    All,
    /// Don't deliver shards.
    ExcludeAll,
    /// Deliver only the listed shards.
    Include(Vec<u64>),
    /// Deliver all the shards except the listed ones.
    Exclude(Vec<u64>),
}

impl From<BlocksRequest> for ReceiveBlocksRequest {
    fn from(value: BlocksRequest) -> Self {
        Self {
            stream_name: value.stream_name,
            stream_origin: value.stream_origin,
            start_policy: value.start_policy.policy(),
            start_target: value.start_policy.target().map(Into::into),
            stop_policy: value.stop_policy.policy(),
            stop_target: value.stop_policy.target().map(Into::into),
            delivery_settings: value.delivery_settings.map(Into::into),
            catchup_policy: value.catchup_policy.policy(),
            catchup_delivery_settings: value.catchup_delivery_settings.map(Into::into),
            cached_zstd_dicts_sha3_hashes: value.cached_zstd_dicts_sha3_hashes,
        }
    }
}

/// Request for a single message of a stream, see
/// [`BlockReader::get_block_message`](crate::BlockReader::get_block_message).
///
/// ```
/// use block_client_rs::{BlockMessageId, BlockMessageRequest, DeliverySettings};
///
/// let request = BlockMessageRequest::new("my_stream", BlockMessageId::whole(42))
///     .with_delivery_settings(DeliverySettings::new().with_exclude_payload(true));
///
/// assert_eq!(request.message_id.height, 42);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BlockMessageRequest {
    /// Name of the stream to get the message from
    pub stream_name: String,
    /// Optional clarification in case there are multiple streams with the same name but from
    /// different sources
    pub stream_origin: String,
    /// ID of the message
    pub message_id: BlockMessageId,
    /// Content of the message. The default settings of the service are used if they aren't set.
    pub delivery_settings: Option<DeliverySettings>,
}

impl BlockMessageRequest {
    /// Creates a request for the message with the default settings of the service.
    #[must_use]
    pub fn new<S: Into<String>>(stream_name: S, message_id: BlockMessageId) -> Self {
        Self {
            stream_name: stream_name.into(),
            stream_origin: String::new(),
            message_id,
            delivery_settings: None,
        }
    }

    /// Sets the origin of the stream.
    #[must_use]
    pub fn with_stream_origin<S: Into<String>>(mut self, stream_origin: S) -> Self {
        self.stream_origin = stream_origin.into();
        self
    }

    /// Sets the content of the message.
    #[must_use]
    pub const fn with_delivery_settings(mut self, delivery_settings: DeliverySettings) -> Self {
        self.delivery_settings = Some(delivery_settings);
        self
    }
}

impl From<BlockMessageRequest> for GetBlockMessageRequest {
    fn from(value: BlockMessageRequest) -> Self {
        Self {
            stream_name: value.stream_name,
            stream_origin: value.stream_origin,
            message_id: Some(value.message_id.into()),
            delivery_settings: value.delivery_settings.map(Into::into),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BlockMessageRequest, BlocksRequest, CatchupPolicy, DeliverySettings, ShardsFilter,
        StartPolicy, StopPolicy, StreamDeliverySettings, StreamFilter,
    };
    use crate::message::{BlockMessageId, BlockPayloadFormat};
    use crate::proto::block_message::{Compression, Format, Id, Kind};
    use crate::proto::block_stream_filter::{self, HeadersFilter, ShardList};
    use crate::proto::{
        BlockMessageDeliverySettings, BlockStreamDeliverySettings, BlockStreamFilter,
        GetBlockMessageRequest, ReceiveBlocksRequest, receive_blocks_request as proto,
    };

    const fn id(height: u64) -> BlockMessageId {
        BlockMessageId::whole(height)
    }

    #[test]
    fn new_request_has_the_defaults_of_the_protocol() {
        let request = ReceiveBlocksRequest::from(BlocksRequest::new("stream"));

        assert_eq!(
            request,
            ReceiveBlocksRequest {
                stream_name: "stream".to_string(),
                ..ReceiveBlocksRequest::default()
            }
        );
        assert_eq!(
            request.start_policy(),
            proto::StartPolicy::StartOnEarliestAvailable
        );
        assert_eq!(request.stop_policy(), proto::StopPolicy::StopNever);
        assert_eq!(request.catchup_policy(), proto::CatchupPolicy::CatchupPanic);
    }

    #[test]
    fn all_fields_of_the_request_are_converted() {
        let content = DeliverySettings::new()
            .with_exclude_payload(true)
            .with_allow_compression(Compression::Zstd)
            .with_require_format(Format::PayloadNearBlockV4);
        let filter = StreamFilter::new()
            .with_exclude_headers(true)
            .with_shards(ShardsFilter::Include(vec![1, 2]));
        let request = BlocksRequest::new("stream")
            .with_stream_origin("origin")
            .with_start_policy(StartPolicy::StartExactlyOnTarget(id(10)))
            .with_catchup_policy(CatchupPolicy::CatchupStream)
            .with_stop_policy(StopPolicy::BeforeTarget(BlockMessageId::new(
                Kind::MsgChunk,
                20,
                3,
            )))
            .with_delivery_settings(
                StreamDeliverySettings::new()
                    .with_filter(filter)
                    .with_content(content),
            )
            .with_catchup_delivery_settings(DeliverySettings::new().with_exclude_payload(true))
            .with_cached_zstd_dicts([7, 8]);

        assert_eq!(
            ReceiveBlocksRequest::from(request),
            ReceiveBlocksRequest {
                stream_name: "stream".to_string(),
                stream_origin: "origin".to_string(),
                start_policy: proto::StartPolicy::StartExactlyOnTarget.into(),
                start_target: Some(Id {
                    kind: Kind::MsgWhole.into(),
                    height: 10,
                    shard_id: 0,
                }),
                stop_policy: proto::StopPolicy::StopBeforeTarget.into(),
                stop_target: Some(Id {
                    kind: Kind::MsgChunk.into(),
                    height: 20,
                    shard_id: 3,
                }),
                delivery_settings: Some(BlockStreamDeliverySettings {
                    filter: Some(BlockStreamFilter {
                        headers_filter: Some(HeadersFilter::ExcludeHeaders(())),
                        shards_filter: Some(block_stream_filter::ShardsFilter::IncludeShardList(
                            ShardList { shards: vec![1, 2] }
                        )),
                    }),
                    content: Some(BlockMessageDeliverySettings {
                        exclude_payload: true,
                        allow_compression: Compression::Zstd.into(),
                        require_format: Some(Format::PayloadNearBlockV4.into()),
                    }),
                }),
                catchup_policy: proto::CatchupPolicy::CatchupStream.into(),
                catchup_delivery_settings: Some(BlockStreamDeliverySettings {
                    filter: None,
                    content: Some(BlockMessageDeliverySettings {
                        exclude_payload: true,
                        ..BlockMessageDeliverySettings::default()
                    }),
                }),
                cached_zstd_dicts_sha3_hashes: vec![7, 8],
            }
        );
    }

    #[test]
    fn delivery_settings_are_created_from_their_parts() {
        let content = DeliverySettings::new().with_exclude_payload(true);
        let filter = StreamFilter::new().with_exclude_headers(true);

        assert_eq!(
            StreamDeliverySettings::from(content),
            StreamDeliverySettings::new().with_content(content)
        );
        assert_eq!(
            StreamDeliverySettings::from(filter.clone()),
            StreamDeliverySettings::new().with_filter(filter)
        );
    }

    #[test]
    fn filters_are_converted() {
        use block_stream_filter::ShardsFilter as Proto;

        let shards = [
            (ShardsFilter::All, None),
            (ShardsFilter::ExcludeAll, Some(Proto::ExcludeAllShards(()))),
            (
                ShardsFilter::Include(vec![1]),
                Some(Proto::IncludeShardList(ShardList { shards: vec![1] })),
            ),
            (
                ShardsFilter::Exclude(vec![2, 3]),
                Some(Proto::ExcludeShardList(ShardList { shards: vec![2, 3] })),
            ),
        ];

        for (shards, expected) in shards {
            assert_eq!(
                BlockStreamFilter::from(StreamFilter::new().with_shards(shards)),
                BlockStreamFilter {
                    headers_filter: None,
                    shards_filter: expected,
                }
            );
        }

        // The filter of the service which delivers everything.
        assert_eq!(
            BlockStreamFilter::from(StreamFilter::new()),
            BlockStreamFilter::default()
        );
    }

    #[test]
    fn required_format_is_passed_as_it_is() {
        let settings =
            DeliverySettings::new().with_require_format(BlockPayloadFormat::from_i32(1000));

        assert_eq!(
            BlockMessageDeliverySettings::from(settings).require_format,
            Some(1000)
        );
        assert_eq!(
            BlockMessageDeliverySettings::from(DeliverySettings::new()),
            BlockMessageDeliverySettings::default()
        );
    }

    #[test]
    fn message_request_is_converted() {
        let id = BlockMessageId::new(Kind::MsgHeader, 42, 0);
        let settings = DeliverySettings::new().with_allow_compression(Compression::Zstd);
        let request = BlockMessageRequest::new("stream", id)
            .with_stream_origin("origin")
            .with_delivery_settings(settings);

        assert_eq!(
            GetBlockMessageRequest::from(request),
            GetBlockMessageRequest {
                stream_name: "stream".to_string(),
                stream_origin: "origin".to_string(),
                message_id: Some(id.into()),
                delivery_settings: Some(settings.into()),
            }
        );
        assert_eq!(
            GetBlockMessageRequest::from(BlockMessageRequest::new("stream", id)).delivery_settings,
            None
        );
    }

    #[test]
    fn start_policies_match_proto() {
        use proto::StartPolicy as Proto;

        let cases = [
            (
                StartPolicy::StartOnEarliestAvailable,
                Proto::StartOnEarliestAvailable,
                None,
            ),
            (
                StartPolicy::StartOnLatestAvailable,
                Proto::StartOnLatestAvailable,
                None,
            ),
            (
                StartPolicy::StartExactlyOnTarget(id(1)),
                Proto::StartExactlyOnTarget,
                Some(id(1)),
            ),
            (
                StartPolicy::StartExactlyAfterTarget(id(2)),
                Proto::StartExactlyAfterTarget,
                Some(id(2)),
            ),
            (
                StartPolicy::StartOnClosestToTarget(id(3)),
                Proto::StartOnClosestToTarget,
                Some(id(3)),
            ),
            (
                StartPolicy::StartOnEarliestAfterTarget(id(4)),
                Proto::StartOnEarliestAfterTarget,
                Some(id(4)),
            ),
        ];

        for (policy, expected, target) in cases {
            assert_eq!(policy.policy(), expected as i32);
            assert_eq!(policy.target(), target);
        }
    }

    #[test]
    fn stop_policies_match_proto() {
        use proto::StopPolicy as Proto;

        let cases = [
            (StopPolicy::Never, Proto::StopNever, None),
            (
                StopPolicy::AfterTarget(id(5)),
                Proto::StopAfterTarget,
                Some(id(5)),
            ),
            (
                StopPolicy::BeforeTarget(id(6)),
                Proto::StopBeforeTarget,
                Some(id(6)),
            ),
        ];

        for (policy, expected, target) in cases {
            assert_eq!(policy.policy(), expected as i32);
            assert_eq!(policy.target(), target);
        }
    }

    #[test]
    fn catchup_policies_match_proto() {
        use proto::CatchupPolicy as Proto;

        let cases = [
            (CatchupPolicy::CatchupPanic, Proto::CatchupPanic),
            (CatchupPolicy::CatchupWait, Proto::CatchupWait),
            (CatchupPolicy::CatchupStream, Proto::CatchupStream),
        ];

        for (policy, expected) in cases {
            assert_eq!(policy.policy(), expected as i32);
        }
    }
}
