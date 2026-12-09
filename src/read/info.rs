//! Descriptions of the streams the service provides.

use crate::message::{BlockMessageId, BlockPayloadFormat};
use crate::proto;

/// Description of a stream of the block service, see
/// [`BlockReader::list_block_streams`](crate::BlockReader::list_block_streams).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockStreamInfo {
    /// Name of the stream
    pub name: String,
    /// Origin of the stream: there can be multiple streams with the same name but from different
    /// sources
    pub origin: String,
    /// Description of the stream
    pub description: String,
    /// Format of the payloads of the stream
    pub format: BlockPayloadFormat,
    /// State of the stream
    pub state: BlockStreamState,
}

/// State of a stream of the block service.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BlockStreamState {
    /// ID of the earliest available message of the stream, if the service has reported it
    pub earliest_message: Option<BlockMessageId>,
    /// ID of the latest available message of the stream, if the service has reported it
    pub latest_message: Option<BlockMessageId>,
}

impl From<proto::BlockStreamInfo> for BlockStreamInfo {
    fn from(info: proto::BlockStreamInfo) -> Self {
        Self {
            name: info.name,
            origin: info.origin,
            description: info.description,
            format: BlockPayloadFormat::from_i32(info.format),
            state: info.state.unwrap_or_default().into(),
        }
    }
}

impl From<proto::BlockStreamState> for BlockStreamState {
    fn from(state: proto::BlockStreamState) -> Self {
        Self {
            earliest_message: state.earliest_message.map(Into::into),
            latest_message: state.latest_message.map(Into::into),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BlockStreamInfo, BlockStreamState};
    use crate::message::{BlockMessageId, BlockPayloadFormat};
    use crate::proto;
    use crate::proto::block_message::{Format, Id, Kind};

    #[test]
    fn stream_info_is_converted() {
        let info = proto::BlockStreamInfo {
            name: "stream".to_string(),
            origin: "origin".to_string(),
            description: "blocks".to_string(),
            format: Format::PayloadNearBlockV3.into(),
            state: Some(proto::BlockStreamState {
                earliest_message: Some(Id {
                    kind: Kind::MsgHeader.into(),
                    height: 10,
                    shard_id: 0,
                }),
                latest_message: None,
            }),
        };

        assert_eq!(
            BlockStreamInfo::from(info),
            BlockStreamInfo {
                name: "stream".to_string(),
                origin: "origin".to_string(),
                description: "blocks".to_string(),
                format: Format::PayloadNearBlockV3.into(),
                state: BlockStreamState {
                    earliest_message: Some(BlockMessageId::new(Kind::MsgHeader, 10, 0)),
                    latest_message: None,
                },
            }
        );
    }

    #[test]
    fn missing_state_and_unknown_format_are_kept_as_they_are() {
        let info = BlockStreamInfo::from(proto::BlockStreamInfo {
            format: 1000,
            ..proto::BlockStreamInfo::default()
        });

        assert_eq!(info.format, BlockPayloadFormat::from_i32(1000));
        assert_eq!(info.state, BlockStreamState::default());
    }
}
