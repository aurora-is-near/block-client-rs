//! Messages of the streams: what the service delivers and accepts, with the values which describe
//! a message in the protocol.

use crate::enum_or_unknown::EnumOrUnknown;
use crate::error::Error;
use crate::proto;
use crate::proto::block_message::{Compression, Format, Id, Kind, Payload};

/// Format of a payload, see [`Format`]. The client doesn't interpret it.
pub type BlockPayloadFormat = EnumOrUnknown<Format>;

/// Kind of a message, see [`Kind`]. The client doesn't interpret it.
pub type BlockMessageKind = EnumOrUnknown<Kind>;

/// Compression of a payload, see [`Compression`]. The client doesn't apply or remove it.
pub type BlockPayloadCompression = EnumOrUnknown<Compression>;

/// ID of a message in a stream.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockMessageId {
    /// Kind of the message.
    pub kind: BlockMessageKind,
    /// Height of the block.
    pub height: u64,
    /// ID of the shard.
    pub shard_id: u64,
}

impl BlockMessageId {
    /// Creates an ID of a message.
    #[must_use]
    pub fn new<K: Into<BlockMessageKind>>(kind: K, height: u64, shard_id: u64) -> Self {
        Self {
            kind: kind.into(),
            height,
            shard_id,
        }
    }

    /// Creates an ID of a message with a whole block: [`Kind::MsgWhole`].
    #[must_use]
    pub const fn whole(height: u64) -> Self {
        Self {
            kind: BlockMessageKind::from_i32(Kind::MsgWhole as i32),
            height,
            shard_id: 0,
        }
    }
}

impl From<Id> for BlockMessageId {
    fn from(id: Id) -> Self {
        Self {
            kind: BlockMessageKind::from_i32(id.kind),
            height: id.height,
            shard_id: id.shard_id,
        }
    }
}

impl From<BlockMessageId> for Id {
    fn from(id: BlockMessageId) -> Self {
        Self {
            kind: id.kind.value(),
            height: id.height,
            shard_id: id.shard_id,
        }
    }
}

/// Message of a stream.
///
/// The read and write APIs use `BlockMessage<Vec<u8>>` and pass the payload as bytes. Use
/// [`BlockMessage::try_decode_with`] to apply your own decoder to a received message.
/// The format, compression and dictionary describe the serialized payload, including after decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockMessage<T = Vec<u8>> {
    /// ID of the message.
    pub id: BlockMessageId,
    /// Format of the serialized payload.
    pub format: BlockPayloadFormat,
    /// Compression of the serialized payload.
    pub compression: BlockPayloadCompression,
    /// ID of the zstd dictionary used to compress the serialized payload. This is a little-endian
    /// number with the first 8 bytes of the SHA-3 256 hash of the dictionary.
    ///
    /// The dictionaries sent by the service are available in
    /// [`BlocksStream::zstd_dict`](crate::BlocksStream::zstd_dict).
    pub zstd_dict_sha3_hash: Option<u64>,
    /// Payload of the message.
    pub payload: T,
}

impl BlockMessage {
    /// Creates a message with a payload which isn't compressed.
    #[must_use]
    pub fn new<F: Into<BlockPayloadFormat>>(
        id: BlockMessageId,
        format: F,
        payload: Vec<u8>,
    ) -> Self {
        Self {
            id,
            format: format.into(),
            compression: Compression::None.into(),
            zstd_dict_sha3_hash: None,
            payload,
        }
    }

    /// Applies a caller-provided decoder and returns a message with the decoded payload.
    ///
    /// The decoder receives the raw message and can inspect its metadata and borrow from it.
    /// The returned message carries the original metadata, and the source remains available.
    ///
    /// # Errors
    ///
    /// Returns the error produced by `decode`.
    ///
    /// ```
    /// use block_client_rs::{BlockMessage, BlockMessageId};
    /// use block_client_rs::proto::block_message::Format;
    ///
    /// let raw = BlockMessage::new(BlockMessageId::whole(42), Format::PayloadAuroraBlockV3, b"{}".to_vec());
    /// let decoded: BlockMessage<&str> = raw.try_decode_with(|message| {
    ///     std::str::from_utf8(&message.payload)
    /// })?;
    /// assert_eq!(decoded.payload, "{}");
    /// # Ok::<(), std::str::Utf8Error>(())
    /// ```
    pub fn try_decode_with<'a, T, E>(
        &'a self,
        decode: impl FnOnce(&'a Self) -> Result<T, E>,
    ) -> Result<BlockMessage<T>, E> {
        Ok(BlockMessage {
            id: self.id,
            format: self.format,
            compression: self.compression,
            zstd_dict_sha3_hash: self.zstd_dict_sha3_hash,
            payload: decode(self)?,
        })
    }
}

/// A message of the service is converted as it is, but it has to have an ID.
///
/// A message without an ID is an [`Error::InvalidResponse`]: an ID made up for it would be the ID
/// of the whole block of height 0, which is then written to a stream if the message is forwarded.
/// An ID the service has sent is taken as it is, also if all its values are zero.
///
/// A message without a payload is delivered with an empty one: the service sends such messages
/// if the request excludes the payloads.
impl TryFrom<proto::BlockMessage> for BlockMessage {
    type Error = Error;

    fn try_from(message: proto::BlockMessage) -> Result<Self, Error> {
        let id = message
            .id
            .ok_or(Error::InvalidResponse("a message without an ID"))?;
        let payload = match message.payload {
            Some(Payload::RawPayload(payload)) => payload,
            None => Vec::new(),
        };

        Ok(Self {
            id: id.into(),
            format: BlockPayloadFormat::from_i32(message.format),
            compression: BlockPayloadCompression::from_i32(message.compression),
            zstd_dict_sha3_hash: message.zstd_dict_sha3_hash,
            payload,
        })
    }
}

impl From<BlockMessage> for proto::BlockMessage {
    fn from(message: BlockMessage) -> Self {
        Self {
            id: Some(message.id.into()),
            format: message.format.value(),
            compression: message.compression.value(),
            payload: Some(Payload::RawPayload(message.payload)),
            zstd_dict_sha3_hash: message.zstd_dict_sha3_hash,
        }
    }
}

#[cfg(test)]
mod tests {
    use prost::Message as _;

    use super::{
        BlockMessage, BlockMessageId, BlockMessageKind, BlockPayloadCompression, BlockPayloadFormat,
    };
    use crate::error::Error;
    use crate::proto;
    use crate::proto::block_message::{Compression, Format, Id, Kind, Payload};

    /// A message with the values which aren't known to the client.
    fn unknown_proto_message() -> proto::BlockMessage {
        proto::BlockMessage {
            id: Some(Id {
                kind: 100,
                height: 42,
                shard_id: 7,
            }),
            format: 200,
            compression: 300,
            payload: Some(Payload::RawPayload(vec![1, 2, 3])),
            zstd_dict_sha3_hash: Some(400),
        }
    }

    #[test]
    fn whole_block_id_has_the_whole_kind_and_no_shard() {
        let id = BlockMessageId::whole(42);

        assert_eq!(id, BlockMessageId::new(Kind::MsgWhole, 42, 0));
        assert_eq!(
            Id::from(id),
            Id {
                kind: Kind::MsgWhole.into(),
                height: 42,
                shard_id: 0
            }
        );
    }

    #[test]
    fn new_message_is_not_compressed() {
        let id = BlockMessageId::new(Kind::MsgChunk, 42, 3);
        let message = BlockMessage::new(id, Format::PayloadNearBlockV3, vec![1]);

        assert_eq!(message.id, id);
        assert_eq!(message.format, Format::PayloadNearBlockV3);
        assert_eq!(message.compression, Compression::None);
        assert_eq!(message.zstd_dict_sha3_hash, None);
        assert_eq!(message.payload, [1]);
    }

    #[test]
    fn decoding_preserves_the_original_metadata() {
        let raw = BlockMessage::try_from(unknown_proto_message()).unwrap();
        let decoded: BlockMessage<[u8; 3]> = raw
            .try_decode_with(|message| message.payload.as_slice().try_into())
            .unwrap();

        assert_eq!(
            decoded,
            BlockMessage {
                id: raw.id,
                format: raw.format,
                compression: raw.compression,
                zstd_dict_sha3_hash: raw.zstd_dict_sha3_hash,
                payload: [1, 2, 3],
            }
        );
    }

    #[test]
    fn message_is_converted_from_proto_as_it_is() {
        assert_eq!(
            BlockMessage::try_from(unknown_proto_message()).unwrap(),
            BlockMessage {
                id: BlockMessageId {
                    kind: BlockMessageKind::from_i32(100),
                    height: 42,
                    shard_id: 7,
                },
                format: BlockPayloadFormat::from_i32(200),
                compression: BlockPayloadCompression::from_i32(300),
                zstd_dict_sha3_hash: Some(400),
                payload: vec![1, 2, 3],
            }
        );
    }

    #[test]
    fn message_is_converted_to_proto_as_it_is() {
        let message = BlockMessage::try_from(unknown_proto_message()).unwrap();

        assert_eq!(proto::BlockMessage::from(message), unknown_proto_message());
    }

    /// An ID isn't made up for a message: it would be the ID of the whole block of height 0.
    #[test]
    fn message_without_an_id_is_an_invalid_response() {
        let without_id = proto::BlockMessage {
            id: None,
            ..unknown_proto_message()
        };

        assert!(matches!(
            BlockMessage::try_from(without_id),
            Err(Error::InvalidResponse("a message without an ID"))
        ));
        assert!(matches!(
            BlockMessage::try_from(proto::BlockMessage::default()),
            Err(Error::InvalidResponse(_))
        ));
    }

    /// All the values of the ID of the whole block of height 0 are the defaults of the protocol,
    /// but the ID itself is still sent, so it's told from a missing one.
    #[test]
    fn id_with_zero_values_is_accepted_as_it_is_sent() {
        let sent = proto::BlockMessage {
            id: Some(Id::default()),
            ..unknown_proto_message()
        };
        let received = proto::BlockMessage::decode(sent.encode_to_vec().as_slice()).unwrap();

        assert_eq!(received.id, Some(Id::default()));
        assert_eq!(
            BlockMessage::try_from(received).unwrap().id,
            BlockMessageId::whole(0)
        );
    }

    #[test]
    fn missing_payload_is_replaced_with_an_empty_one() {
        let message = BlockMessage::try_from(proto::BlockMessage {
            payload: None,
            ..unknown_proto_message()
        })
        .unwrap();

        assert_eq!(message.payload, Vec::<u8>::new());
    }
}
