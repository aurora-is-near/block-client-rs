//! Decoding of the payloads of the blocks into JSON.
//!
//! A payload is a message of the Borealis bus: a version byte followed by two CBOR items, see
//! <https://github.com/aurora-is-near/borealis-spec#message-format>:
//!
//! - the envelope: the type of the event, its IDs and the time it was sent at;
//! - the payload of the message, which depends on the format of the block:
//!
//!   | Format                    | Payload of the message                                    |
//!   |---------------------------|-----------------------------------------------------------|
//!   | `PAYLOAD_NEAR_BLOCK_V2`   | A byte string: the JSON of the block compressed with LZ4  |
//!   | `PAYLOAD_AURORA_BLOCK_V2` | The block itself as a CBOR item, which is converted       |
//!
//!   The byte string of a NEAR block is one LZ4 frame and nothing else: bytes after the frame,
//!   e.g. one more frame, are an error, they aren't dropped.
//!
//! Nothing of the envelope is used, so the envelope only has to be a valid CBOR item. The version
//! isn't checked either.
//!
//! The other formats and the payloads the service has compressed aren't decoded: it's an error,
//! not a payload saved in another way.

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt::Write as _;
use std::io::{self, Read as _};

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use block_client_rs::proto::block_message::{Compression, Format};
use block_client_rs::{BlockMessage, BlockPayloadCompression, BlockPayloadFormat};
use minicbor::Decoder;
use minicbor::data::{IanaTag, Type};
use minicbor::decode::Error as CborError;
use serde_json::value::RawValue;

/// The largest JSON a payload is decompressed to, in bytes: a payload which is larger than
/// that is taken for a mistake or an attack, not for a block. It's the largest message the client
/// receives by default.
const MAX_DECOMPRESSED_SIZE: usize = 1024 * 1024 * 1024;
/// How deep the items of a CBOR item may be nested: the converter is recursive.
const MAX_DEPTH: usize = 128;
/// What is put before the Base64 of a negative bignum, as RFC 8949 advises: the alphabet of
/// Base64 doesn't have it, so such a string is never the one of a positive bignum or of bytes.
const NEGATIVE_BIGNUM: &str = "~";

/// Why a payload isn't decoded.
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    /// The service has compressed the payload, though the utility doesn't allow that.
    #[error("the payload is compressed with {0}, and compressed payloads aren't decoded")]
    Compressed(String),
    /// The utility doesn't know how the blocks of the format are serialized.
    #[error(
        "the payloads of the format {0} aren't decoded, only the ones of PAYLOAD_NEAR_BLOCK_V2 \
         and PAYLOAD_AURORA_BLOCK_V2 are"
    )]
    UnsupportedFormat(String),
    /// The payload has no bytes, e.g. the message is delivered without it.
    #[error("the payload is empty")]
    Empty,
    /// The first item of the message isn't a CBOR item.
    #[error("invalid envelope: {0}")]
    Envelope(CborError),
    /// The second item of the message isn't what the format of the block needs.
    #[error("invalid payload: {0}")]
    Payload(CborError),
    /// The message goes on after its second item.
    #[error("{0} bytes are left after the payload")]
    Trailing(usize),
    /// The payload of a NEAR block isn't a complete LZ4 frame.
    #[error("the payload isn't an LZ4 frame: {0}")]
    Lz4(io::Error),
    /// The payload of a NEAR block goes on after its LZ4 frame, e.g. with one more frame.
    #[error("the payload has bytes after its LZ4 frame")]
    AfterFrame,
    /// The payload of a NEAR block is decompressed to more than [`MAX_DECOMPRESSED_SIZE`].
    #[error("the decompressed payload is larger than {MAX_DECOMPRESSED_SIZE} bytes")]
    TooLarge,
    /// The decompressed payload of a NEAR block isn't JSON.
    #[error("the payload isn't JSON: {0}")]
    Json(String),
}

/// Returns the JSON of the block the message carries.
///
/// The JSON of a NEAR block is returned as its producer has written it: it's only checked to be
/// JSON. An Aurora block is converted from CBOR, see [`write_json`].
pub fn decode(message: &BlockMessage) -> Result<Box<RawValue>, DecodeError> {
    if message.compression != Compression::None {
        return Err(DecodeError::Compressed(compression_name(
            message.compression,
        )));
    }

    let json = match message.format.known() {
        Some(Format::PayloadNearBlockV2) => near_block_json(&message.payload)?,
        Some(Format::PayloadAuroraBlockV2) => aurora_block_json(&message.payload)?,
        _ => {
            return Err(DecodeError::UnsupportedFormat(format_name(message.format)));
        }
    };

    RawValue::from_string(json).map_err(|error| DecodeError::Json(error.to_string()))
}

/// Name of the format in the protocol, or its number if the client doesn't know the format.
fn format_name(format: BlockPayloadFormat) -> String {
    format.known().map_or_else(
        || format.value().to_string(),
        |known| known.as_str_name().to_owned(),
    )
}

/// Name of the compression in the protocol, or its number if the client doesn't know it.
fn compression_name(compression: BlockPayloadCompression) -> String {
    compression.known().map_or_else(
        || compression.value().to_string(),
        |known| known.as_str_name().to_owned(),
    )
}

/// Returns the JSON of the NEAR block the message of the bus carries.
fn near_block_json(message: &[u8]) -> Result<String, DecodeError> {
    let decompressed = decompress(&near_payload(message)?)?;

    String::from_utf8(decompressed).map_err(|error| DecodeError::Json(error.to_string()))
}

/// Returns the JSON an Aurora block is converted to: the block is the payload of the message of
/// the bus itself.
fn aurora_block_json(message: &[u8]) -> Result<String, DecodeError> {
    let mut decoder = after_envelope(message)?;
    let mut json = String::new();

    write_json(&mut decoder, &mut json, BytesEncoding::Base64Url, 0)
        .map_err(DecodeError::Payload)?;
    nothing_left(&decoder)?;

    Ok(json)
}

/// Returns the payload of a message of the bus with a NEAR block: a byte string.
fn near_payload(message: &[u8]) -> Result<Cow<'_, [u8]>, DecodeError> {
    let mut decoder = after_envelope(message)?;
    let payload = bytes(&mut decoder).map_err(DecodeError::Payload)?;

    nothing_left(&decoder)?;

    Ok(payload)
}

/// Skips the version and the envelope of a message of the bus. Returns the decoder of the rest of
/// the message: its payload.
fn after_envelope(message: &[u8]) -> Result<Decoder<'_>, DecodeError> {
    let (_version, items) = message.split_first().ok_or(DecodeError::Empty)?;
    let mut decoder = Decoder::new(items);

    skip_item(&mut decoder).map_err(DecodeError::Envelope)?;

    Ok(decoder)
}

/// Checks that the message is over after its payload.
fn nothing_left(decoder: &Decoder<'_>) -> Result<(), DecodeError> {
    match decoder.input().len() - decoder.position() {
        0 => Ok(()),
        left => Err(DecodeError::Trailing(left)),
    }
}

/// Skips a CBOR item without reading its content.
fn skip_item(decoder: &mut Decoder<'_>) -> Result<(), CborError> {
    // The end of an item of an indefinite length isn't an item, but `skip` takes it for one.
    if decoder.datatype()? == Type::Break {
        return Err(CborError::type_mismatch(Type::Break).at(decoder.position()));
    }

    decoder.skip()
}

/// Reads bytes: a CBOR byte string. An array of the integers of the bytes is accepted as well:
/// this is how a serializer which isn't aware of byte strings writes them. The tags of the items
/// are ignored.
fn bytes<'b>(decoder: &mut Decoder<'b>) -> Result<Cow<'b, [u8]>, CborError> {
    skip_tags(decoder)?;

    match decoder.datatype()? {
        // The only form the producer of the blocks writes. The bytes aren't copied.
        Type::Bytes => decoder.bytes().map(Cow::Borrowed),
        Type::BytesIndef => byte_string(decoder).map(Cow::Owned),
        Type::Array | Type::ArrayIndef => {
            let mut bytes = Vec::new();
            let mut left = decoder.array()?;

            while more_items(decoder, &mut left)? {
                skip_tags(decoder)?;
                bytes.push(decoder.u8()?);
            }

            Ok(Cow::Owned(bytes))
        }
        other => Err(CborError::type_mismatch(other)
            .at(decoder.position())
            .with_message("expected bytes")),
    }
}

/// Reads a byte string of any form: of a definite length or of chunks.
fn byte_string(decoder: &mut Decoder<'_>) -> Result<Vec<u8>, CborError> {
    let mut bytes = Vec::new();

    for chunk in decoder.bytes_iter()? {
        bytes.extend_from_slice(chunk?);
    }

    Ok(bytes)
}

/// Tells if an array or a map has one more item, and counts the item. `left` is the number of
/// the items which aren't read yet: an array of an indefinite length has no such number and ends
/// with a break, which is read here.
fn more_items(decoder: &mut Decoder<'_>, left: &mut Option<u64>) -> Result<bool, CborError> {
    match left {
        Some(0) => Ok(false),
        Some(left) => {
            *left -= 1;
            Ok(true)
        }
        None if decoder.datatype()? == Type::Break => {
            decoder.skip()?;
            Ok(false)
        }
        None => Ok(true),
    }
}

/// Skips the tags of the next item.
fn skip_tags(decoder: &mut Decoder<'_>) -> Result<(), CborError> {
    while decoder.datatype()? == Type::Tag {
        decoder.tag()?;
    }

    Ok(())
}

/// Decompresses an LZ4 frame. The bytes have to be the frame and nothing else.
fn decompress(compressed: &[u8]) -> Result<Vec<u8>, DecodeError> {
    // The JSON of a block is about ten times larger than its frame.
    let capacity = compressed
        .len()
        .saturating_mul(10)
        .min(MAX_DECOMPRESSED_SIZE);
    let mut decompressed = Vec::with_capacity(capacity);
    // The decoder stops at the end of the frame, and what it returns of its input tells nothing
    // about the bytes after the frame: it reads ahead, so it may have taken them as well. So
    // the last byte is given to it apart from the others. The decoder asks for more only when
    // the frame isn't over yet, so it takes this byte only if the frame goes on to it.
    let (before_last, last) = compressed.split_at(compressed.len().saturating_sub(1));
    let mut decoder = lz4::Decoder::new(before_last.chain(last)).map_err(DecodeError::Lz4)?;
    let limit = u64::try_from(MAX_DECOMPRESSED_SIZE).unwrap_or(u64::MAX);

    // One byte above the limit is enough to know that the limit is exceeded.
    (&mut decoder)
        .take(limit.saturating_add(1))
        .read_to_end(&mut decompressed)
        .map_err(DecodeError::Lz4)?;

    if decompressed.len() > MAX_DECOMPRESSED_SIZE {
        return Err(DecodeError::TooLarge);
    }

    // A frame which is cut is read without an error, but it isn't finished.
    let (compressed, finished) = decoder.finish();

    finished.map_err(DecodeError::Lz4)?;

    let (_, last) = compressed.into_inner();

    if !last.is_empty() {
        return Err(DecodeError::AfterFrame);
    }

    Ok(decompressed)
}

/// How the byte strings of a CBOR item are written to JSON, which has no bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BytesEncoding {
    /// Base64 with the URL-safe alphabet and without padding: the default.
    Base64Url,
    /// Base64 with padding, asked for by tag 22.
    Base64,
    /// Upper-case hexadecimal digits, asked for by tag 23.
    Base16,
}

impl BytesEncoding {
    fn encode(self, bytes: &[u8]) -> String {
        match self {
            Self::Base64Url => URL_SAFE_NO_PAD.encode(bytes),
            Self::Base64 => STANDARD.encode(bytes),
            Self::Base16 => bytes.iter().fold(String::new(), |mut hex, byte| {
                // Writing to a string doesn't fail.
                let _ = write!(hex, "{byte:02X}");
                hex
            }),
        }
    }
}

/// Converts the next CBOR item to JSON and appends it to `json`, as RFC 8949 advises in
/// "Converting from CBOR to JSON":
///
/// - integers of any size, floats, strings, arrays, booleans and `null` are the same in JSON;
/// - a map is an object, and its keys are written in their order. An integer key is written as
///   a string. Keys of the other types and repeated keys are errors;
/// - a byte string is a string of its Base64 with the URL-safe alphabet and without padding.
///   Tags 22 and 23 change that to Base64 with padding and to hexadecimal digits for all
///   the byte strings of the tagged item, and tag 21 asks for the default;
/// - a bignum, which is a byte string with tag 2 or 3, is always written in the default
///   encoding, and [`NEGATIVE_BIGNUM`] is put before a negative one, the one with tag 3: its
///   sign isn't lost. A tag of a bignum is for the byte string it's a tag of, not for the items
///   of an array or a map;
/// - `undefined` is `null`, and the other tags are ignored.
///
/// What JSON can't represent is an error: a float which isn't finite, a simple value.
fn write_json(
    decoder: &mut Decoder<'_>,
    json: &mut String,
    mut encoding: BytesEncoding,
    depth: usize,
) -> Result<(), CborError> {
    let unsupported =
        |decoder: &Decoder<'_>, what: &'static str| CborError::message(what).at(decoder.position());

    if depth > MAX_DEPTH {
        return Err(unsupported(decoder, "the items are nested too deep"));
    }

    // What is put before the bytes of the item if it's a bignum.
    let mut bignum = None;

    // The tags of the item: the last tag of the encoding of the bytes is the closest one, and
    // so is the last tag of a bignum.
    while decoder.datatype()? == Type::Tag {
        match IanaTag::try_from(decoder.tag()?) {
            Ok(IanaTag::ToBase64Url) => encoding = BytesEncoding::Base64Url,
            Ok(IanaTag::ToBase64) => encoding = BytesEncoding::Base64,
            Ok(IanaTag::ToBase16) => encoding = BytesEncoding::Base16,
            Ok(IanaTag::PosBignum) => bignum = Some(""),
            Ok(IanaTag::NegBignum) => bignum = Some(NEGATIVE_BIGNUM),
            _ => {}
        }
    }

    match decoder.datatype()? {
        Type::Bool => json.push_str(if decoder.bool()? { "true" } else { "false" }),
        Type::Null => {
            decoder.null()?;
            json.push_str("null");
        }
        Type::Undefined => {
            decoder.undefined()?;
            json.push_str("null");
        }
        Type::U8
        | Type::U16
        | Type::U32
        | Type::U64
        | Type::I8
        | Type::I16
        | Type::I32
        | Type::I64
        | Type::Int => json.push_str(&decoder.int()?.to_string()),
        Type::F16 | Type::F32 | Type::F64 => {
            let float = match decoder.datatype()? {
                Type::F16 => f64::from(decoder.f16()?),
                Type::F32 => f64::from(decoder.f32()?),
                _ => decoder.f64()?,
            };
            let number = serde_json::Number::from_f64(float)
                .ok_or_else(|| unsupported(decoder, "a float which isn't finite"))?;

            json.push_str(&number.to_string());
        }
        Type::Bytes | Type::BytesIndef => {
            let bytes = byte_string(decoder)?;
            // A bignum doesn't follow the tags of an encoding.
            let (sign, encoding) =
                bignum.map_or(("", encoding), |sign| (sign, BytesEncoding::Base64Url));

            // Neither the alphabets of the encodings nor the sign have anything to escape.
            json.push('"');
            json.push_str(sign);
            json.push_str(&encoding.encode(&bytes));
            json.push('"');
        }
        Type::String | Type::StringIndef => json.push_str(&quoted(&text(decoder)?)),
        Type::Array | Type::ArrayIndef => {
            let mut left = decoder.array()?;
            let mut first = true;

            json.push('[');

            while more_items(decoder, &mut left)? {
                if !std::mem::take(&mut first) {
                    json.push(',');
                }

                write_json(decoder, json, encoding, depth + 1)?;
            }

            json.push(']');
        }
        Type::Map | Type::MapIndef => {
            let mut left = decoder.map()?;
            let mut keys = HashSet::new();

            json.push('{');

            while more_items(decoder, &mut left)? {
                let key = map_key(decoder)?;

                if !keys.is_empty() {
                    json.push(',');
                }

                json.push_str(&quoted(&key));
                json.push(':');

                if !keys.insert(key) {
                    return Err(unsupported(decoder, "a key of a map is repeated"));
                }

                write_json(decoder, json, encoding, depth + 1)?;
            }

            json.push('}');
        }
        Type::Simple => return Err(unsupported(decoder, "a simple value")),
        other => return Err(CborError::type_mismatch(other).at(decoder.position())),
    }

    Ok(())
}

/// Reads a key of a map: a text, or an integer, which is written as a text.
fn map_key(decoder: &mut Decoder<'_>) -> Result<String, CborError> {
    skip_tags(decoder)?;

    match decoder.datatype()? {
        Type::String | Type::StringIndef => text(decoder),
        Type::U8
        | Type::U16
        | Type::U32
        | Type::U64
        | Type::I8
        | Type::I16
        | Type::I32
        | Type::I64
        | Type::Int => Ok(decoder.int()?.to_string()),
        other => Err(CborError::type_mismatch(other)
            .at(decoder.position())
            .with_message("a key of a map has to be a text or an integer")),
    }
}

/// Reads a text of any form: of a definite length or of chunks.
fn text(decoder: &mut Decoder<'_>) -> Result<String, CborError> {
    decoder.str_iter()?.collect()
}

/// Writes a text as a JSON string.
fn quoted(text: &str) -> String {
    serde_json::Value::from(text).to_string()
}

#[cfg(test)]
pub mod tests {
    use std::convert::Infallible;

    use block_client_rs::proto::block_message::{Compression, Format};
    use block_client_rs::{BlockMessage, BlockMessageId, BlockPayloadFormat};
    use minicbor::Encoder;
    use minicbor::data::Tag;
    use minicbor::encode::Error as EncodeError;

    use super::{DecodeError, MAX_DEPTH, decode, decompress, near_block_json, near_payload};

    type EncodeResult = Result<(), EncodeError<Infallible>>;

    /// The version of the messages.
    const VERSION: u8 = 1;
    /// The type of the event of a NEAR block.
    const NEAR_BLOCK_EVENT: u16 = 0x2000;
    /// The type of the event of an Aurora block.
    const AURORA_BLOCK_EVENT: u16 = 0x3000;

    /// A message written by the previous implementation of the bus, `aurora-refiner-types` with
    /// `serde_cbor`.
    const GOLDEN_MESSAGE: &str = "0185192000182a00005000000000000000000000000000000000584104224d1844405e2e0000807b\
        22626c6f636b223a7b22686561646572223a7b22686569676874223a34327d7d2c22736861726473223a5b5d7d00\
        0000007d90b8c4";
    const GOLDEN_JSON: &str = r#"{"block":{"header":{"height":42}},"shards":[]}"#;

    /// The message of the bus for the JSON of a NEAR block, as its producer writes it.
    pub fn near_block_message(height: u64, json: &[u8]) -> Vec<u8> {
        message(
            &envelope(NEAR_BLOCK_EVENT, height),
            &byte_string(&compress(json)),
        )
    }

    /// The message of the bus for an Aurora block, which is the CBOR item.
    fn aurora_block_message(block: &[u8]) -> Vec<u8> {
        message(&envelope(AURORA_BLOCK_EVENT, 1), block)
    }

    fn message(envelope: &[u8], payload: &[u8]) -> Vec<u8> {
        [&[VERSION], envelope, payload].concat()
    }

    /// Encodes CBOR items.
    fn cbor(encode: impl FnOnce(&mut Encoder<Vec<u8>>) -> EncodeResult) -> Vec<u8> {
        let mut encoder = Encoder::new(Vec::new());

        encode(&mut encoder).unwrap();
        encoder.into_writer()
    }

    /// The envelope of an event sent at the first second of the time of the bus.
    fn envelope(event_type: u16, sequential_id: u64) -> Vec<u8> {
        let (seconds, milliseconds) = (0, 0);
        let unique_id = [0; 16];

        cbor(|encoder| {
            encoder
                .array(5)?
                .u16(event_type)?
                .u64(sequential_id)?
                .u32(seconds)?
                .u16(milliseconds)?
                .bytes(&unique_id)?;
            Ok(())
        })
    }

    fn byte_string(bytes: &[u8]) -> Vec<u8> {
        cbor(|encoder| encoder.bytes(bytes).map(|_| ()))
    }

    /// Compresses the data to an LZ4 frame without checksums of the blocks.
    fn compress(data: &[u8]) -> Vec<u8> {
        let mut frame = lz4::EncoderBuilder::new();

        frame.block_checksum(lz4::liblz4::BlockChecksum::NoBlockChecksum);
        compress_with(&frame, data)
    }

    /// Compresses the data to an LZ4 frame with the settings.
    fn compress_with(frame: &lz4::EncoderBuilder, data: &[u8]) -> Vec<u8> {
        let mut encoder = frame.build(Vec::new()).unwrap();

        std::io::copy(&mut std::io::Cursor::new(data), &mut encoder).unwrap();
        let (compressed, result) = encoder.finish();
        result.unwrap();
        compressed
    }

    /// Bytes which aren't compressed: a frame of them is as long as they are.
    fn noise(len: usize) -> Vec<u8> {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;

        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0]
            })
            .collect()
    }

    fn hex(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }

    fn block<F: Into<BlockPayloadFormat>>(format: F, payload: Vec<u8>) -> BlockMessage {
        BlockMessage::new(BlockMessageId::whole(42), format, payload)
    }

    /// The JSON an Aurora block with the CBOR item is decoded to.
    fn aurora_json(block_item: &[u8]) -> Result<String, DecodeError> {
        let message = block(
            Format::PayloadAuroraBlockV2,
            aurora_block_message(block_item),
        );

        decode(&message).map(|json| json.get().to_owned())
    }

    #[test]
    fn message_of_the_previous_implementation_is_read() {
        let message = hex(GOLDEN_MESSAGE);

        assert_eq!(near_block_json(&message).unwrap(), GOLDEN_JSON);
        // The messages of the tests are the same bytes.
        assert_eq!(near_block_message(42, GOLDEN_JSON.as_bytes()), message);
    }

    #[test]
    fn near_block_is_decoded_to_its_json_as_it_is_written() {
        // Neither the order of the keys nor the numbers are changed.
        let json =
            r#"{"z":1,"a":{"big":340282366920938463463374607431768211456,"float":1.0},"text":"é"}"#;
        let message = block(
            Format::PayloadNearBlockV2,
            near_block_message(42, json.as_bytes()),
        );

        assert_eq!(decode(&message).unwrap().get(), json);

        let golden = block(Format::PayloadNearBlockV2, hex(GOLDEN_MESSAGE));

        assert_eq!(decode(&golden).unwrap().get(), GOLDEN_JSON);
    }

    #[test]
    fn near_block_which_is_not_json_is_rejected() {
        for not_json in [&b"not json"[..], b"", b"{\"a\":1} {\"b\":2}", &[0xff, 0xfe]] {
            let message = block(Format::PayloadNearBlockV2, near_block_message(42, not_json));
            let error = decode(&message).unwrap_err();

            assert!(matches!(error, DecodeError::Json(_)), "{error}");
            assert!(
                error.to_string().starts_with("the payload isn't JSON: "),
                "{error}"
            );
        }
    }

    /// The utility doesn't use the envelope, so it reads a message with any envelope.
    #[test]
    fn envelope_is_not_interpreted() {
        let data = byte_string(&[1, 2, 3]);
        let unknown_event = envelope(0xffff, 1);
        let with_new_field = cbor(|encoder| {
            encoder.array(3)?.u8(1)?.u8(2)?.str("new")?;
            Ok(())
        });
        let map = cbor(|encoder| {
            encoder.map(1)?.str("type")?.u8(1)?;
            Ok(())
        });
        let nested = cbor(|encoder| {
            encoder.begin_array()?.begin_map()?.str("key")?.array(0)?;
            encoder.end()?.tag(Tag::new(5))?.null()?.end()?;
            Ok(())
        });

        for envelope in [unknown_event, with_new_field, map, nested] {
            assert_eq!(
                *near_payload(&message(&envelope, &data)).unwrap(),
                [1, 2, 3]
            );
        }

        // The version isn't checked either.
        let mut another_version = message(&envelope(NEAR_BLOCK_EVENT, 1), &data);
        another_version[0] = 2;
        assert_eq!(*near_payload(&another_version).unwrap(), [1, 2, 3]);

        // The envelope has to be an item, though: its absence isn't one, and neither are
        // the end of an item of an indefinite length and a text which isn't UTF-8.
        for not_an_item in [&[][..], &[0xff], &[0x61, 0xff], &[0x9f, 1]] {
            assert!(
                near_payload(&message(not_an_item, &data)).is_err(),
                "{not_an_item:02x?}"
            );
        }
        // Without an envelope the payload is taken for it, and the payload is what is missing.
        assert!(matches!(
            near_payload(&message(&[0xff], &data)),
            Err(DecodeError::Envelope(_))
        ));
        assert!(matches!(
            near_payload(&message(&[], &data)),
            Err(DecodeError::Payload(_))
        ));
    }

    #[test]
    fn payload_of_a_near_block_is_read_in_all_its_encodings() {
        let envelope = envelope(NEAR_BLOCK_EVENT, 1);

        // Byte strings of all the sizes of a length.
        for len in [0, 23, 24, 255, 256, 65_535, 65_536] {
            let bytes: Vec<u8> = (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect();
            let message = message(&envelope, &byte_string(&bytes));

            assert_eq!(*near_payload(&message).unwrap(), bytes);
        }
        // A byte string of chunks.
        let chunks = cbor(|encoder| {
            encoder.begin_bytes()?.bytes(&[1, 2])?.bytes(&[3])?.end()?;
            Ok(())
        });
        assert_eq!(
            *near_payload(&message(&envelope, &chunks)).unwrap(),
            [1, 2, 3]
        );
        // Arrays of the integers of the bytes.
        let integers = cbor(|encoder| {
            encoder.array(3)?.u8(1)?.u8(2)?.u8(255)?;
            Ok(())
        });
        assert_eq!(
            *near_payload(&message(&envelope, &integers)).unwrap(),
            [1, 2, 255]
        );
        let integers = cbor(|encoder| {
            encoder.begin_array()?.u8(1)?.u8(2)?.u8(3)?.end()?;
            Ok(())
        });
        assert_eq!(
            *near_payload(&message(&envelope, &integers)).unwrap(),
            [1, 2, 3]
        );
        assert_eq!(
            *near_payload(&message(&envelope, &[0x80])).unwrap(),
            [0u8; 0]
        );
        // The tags are ignored.
        let tagged = cbor(|encoder| {
            encoder.tag(Tag::new(24))?.bytes(&[1, 2, 3])?;
            Ok(())
        });
        assert_eq!(
            *near_payload(&message(&envelope, &tagged)).unwrap(),
            [1, 2, 3]
        );
        let tagged = cbor(|encoder| {
            encoder.array(2)?.tag(Tag::new(2))?.u8(1)?.u8(2)?;
            Ok(())
        });
        assert_eq!(*near_payload(&message(&envelope, &tagged)).unwrap(), [1, 2]);
    }

    #[test]
    fn invalid_messages_are_rejected() {
        let envelope = envelope(NEAR_BLOCK_EVENT, 1);
        let valid = message(&envelope, &byte_string(&[1, 2, 3]));
        assert!(near_payload(&valid).is_ok());

        // Any part of a message isn't a message.
        for len in 0..valid.len() {
            assert!(near_payload(&valid[..len]).is_err(), "{len} bytes");
        }
        assert!(matches!(near_payload(&[]), Err(DecodeError::Empty)));
        // Neither is a message with something after the payload.
        let longer = [valid.as_slice(), &[0]].concat();
        assert!(matches!(
            near_payload(&longer),
            Err(DecodeError::Trailing(1))
        ));

        let not_bytes = [
            cbor(|encoder| encoder.str("text").map(|_| ())),
            cbor(|encoder| encoder.u8(1).map(|_| ())),
            cbor(|encoder| encoder.null().map(|_| ())),
            cbor(|encoder| encoder.bool(true).map(|_| ())),
            cbor(|encoder| encoder.map(0).map(|_| ())),
            cbor(|encoder| encoder.array(1)?.u16(256).map(|_| ())),
            cbor(|encoder| encoder.array(1)?.i8(-1).map(|_| ())),
            cbor(|encoder| encoder.array(1)?.str("text").map(|_| ())),
            cbor(|encoder| encoder.array(1)?.bytes(&[1]).map(|_| ())),
            // An array which is shorter than its length, and the ones which don't end.
            cbor(|encoder| encoder.array(2)?.u8(1).map(|_| ())),
            cbor(|encoder| encoder.begin_array()?.u8(1).map(|_| ())),
            cbor(|encoder| encoder.begin_bytes()?.bytes(&[1]).map(|_| ())),
            cbor(|encoder| encoder.tag(Tag::new(24)).map(|_| ())),
        ];
        for not_bytes in not_bytes {
            let error = near_payload(&message(&envelope, &not_bytes)).unwrap_err();

            assert!(
                matches!(error, DecodeError::Payload(_)),
                "{not_bytes:02x?}: {error}"
            );
        }

        // A payload which isn't an LZ4 frame.
        assert!(matches!(near_block_json(&valid), Err(DecodeError::Lz4(_))));
        assert!(near_block_json(b"not a block").is_err());
        // A frame which is cut.
        let compressed = compress(GOLDEN_JSON.as_bytes());
        let cut = byte_string(&compressed[..compressed.len() - 5]);
        assert!(matches!(
            near_block_json(&message(&envelope, &cut)),
            Err(DecodeError::Lz4(_))
        ));
    }

    /// The decoder of the frames stops at the end of a frame, so what follows the frame would
    /// be dropped without a word, e.g. the blocks of the next frames.
    #[test]
    fn bytes_after_the_lz4_frame_are_rejected() {
        use lz4::liblz4::{BlockChecksum, BlockSize, ContentChecksum};

        let mut with_checksums = lz4::EncoderBuilder::new();
        let mut small_blocks = lz4::EncoderBuilder::new();

        with_checksums
            .block_checksum(BlockChecksum::BlockChecksumEnabled)
            .checksum(ContentChecksum::ChecksumEnabled);
        small_blocks
            .block_checksum(BlockChecksum::NoBlockChecksum)
            .checksum(ContentChecksum::NoChecksum)
            .block_size(BlockSize::Max64KB);

        // The frames of one block and of several ones, shorter and longer than what the decoder
        // reads at once, with a block and a checksum at their ends.
        let contents = [
            Vec::new(),
            GOLDEN_JSON.as_bytes().to_vec(),
            b"[1]".repeat(100_000),
            noise(31 * 1024),
            noise(200_000),
        ];
        let frames: Vec<(Vec<u8>, &Vec<u8>)> = contents
            .iter()
            .flat_map(|content| {
                [&with_checksums, &small_blocks]
                    .map(|frame| (compress_with(frame, content), content))
            })
            .collect();
        let second_frame = compress(GOLDEN_JSON.as_bytes());
        let tails = [
            vec![0],
            vec![0; 4],
            vec![0xff; 11],
            // The start of a frame, a whole frame, and more than the decoder reads at once.
            second_frame[..4].to_vec(),
            second_frame,
            noise(40_000),
        ];

        for (frame, content) in &frames {
            // The frame alone is the whole payload.
            assert_eq!(decompress(frame).unwrap(), **content);

            for tail in &tails {
                let longer = [frame.as_slice(), tail].concat();
                let result = decompress(&longer);

                // The content isn't printed: it's long.
                assert!(
                    matches!(result, Err(DecodeError::AfterFrame)),
                    "a frame of {} bytes and {} bytes after it: {:?}",
                    frame.len(),
                    tail.len(),
                    result.map(|content| content.len())
                );
            }

            // A frame without its end isn't taken for a frame with something after it.
            for cut in [1, 2, 4, 5, frame.len() - 1] {
                let result = decompress(&frame[..frame.len() - cut]);

                assert!(
                    matches!(result, Err(DecodeError::Lz4(_))),
                    "a frame of {} bytes without its last {cut}: {:?}",
                    frame.len(),
                    result.map(|content| content.len())
                );
            }
        }

        // The whole way of a payload: both frames are in the byte string of the message.
        let two_frames = [compress(b"{\"a\":1}"), compress(b"{\"b\":2}")].concat();
        let payload = message(&envelope(NEAR_BLOCK_EVENT, 42), &byte_string(&two_frames));
        let error = decode(&block(Format::PayloadNearBlockV2, payload)).unwrap_err();

        assert!(matches!(error, DecodeError::AfterFrame), "{error}");
        assert_eq!(
            error.to_string(),
            "the payload has bytes after its LZ4 frame"
        );
    }

    #[test]
    fn aurora_block_is_converted_from_cbor() {
        let block_item = cbor(|encoder| {
            encoder.map(9)?;
            encoder.str("height")?.u64(42)?;
            encoder.str("hash")?.str("0x\"quoted\"\n")?;
            encoder.str("big")?.u64(u64::MAX)?;
            encoder.str("negative")?.i64(i64::MIN)?;
            encoder.str("gas")?.f64(1.5)?;
            encoder
                .str("flags")?
                .array(3)?
                .bool(true)?
                .bool(false)?
                .null()?;
            encoder.str("bytes")?.bytes(&[0xfb, 0xff, 0xfe])?;
            encoder.str("empty")?.map(0)?;
            // The keys which aren't texts, and an item of an indefinite length.
            encoder.str("logs")?.begin_map()?;
            encoder.u8(7)?.begin_array()?.str("a")?.end()?;
            encoder.i8(-1)?.undefined()?;
            encoder.end()?;
            Ok(())
        });

        // The keys are in the order of the block.
        assert_eq!(
            aurora_json(&block_item).unwrap(),
            r#"{"height":42,"hash":"0x\"quoted\"\n","big":18446744073709551615,"#.to_owned()
                + r#""negative":-9223372036854775808,"gas":1.5,"flags":[true,false,null],"#
                + r#""bytes":"-__-","empty":{},"logs":{"7":["a"],"-1":null}}"#
        );
    }

    #[test]
    fn byte_strings_of_an_aurora_block_follow_the_tags_of_their_encoding() {
        let bytes = [0xfb, 0xff, 0xfe];
        let tagged = |tag: u64| {
            cbor(|encoder| {
                // The tag is for all the byte strings of the item, and the other tags are ignored.
                encoder.tag(Tag::new(tag))?.array(2)?;
                encoder.bytes(&bytes)?.tag(Tag::new(1000))?.bytes(&bytes)?;
                Ok(())
            })
        };

        assert_eq!(aurora_json(&tagged(21)).unwrap(), r#"["-__-","-__-"]"#);
        assert_eq!(aurora_json(&tagged(22)).unwrap(), r#"["+//+","+//+"]"#);
        assert_eq!(aurora_json(&tagged(23)).unwrap(), r#"["FBFFFE","FBFFFE"]"#);
        assert_eq!(aurora_json(&tagged(1000)).unwrap(), r#"["-__-","-__-"]"#);

        // The closest tag of an encoding wins.
        let nested = cbor(|encoder| {
            encoder.tag(Tag::new(23))?.array(2)?;
            encoder.bytes(&bytes)?.tag(Tag::new(22))?.bytes(&bytes)?;
            Ok(())
        });
        assert_eq!(aurora_json(&nested).unwrap(), r#"["FBFFFE","+//+"]"#);
    }

    /// A positive and a negative bignums with the same bytes are different numbers, so they are
    /// different strings. The bytes which aren't a bignum are written as they were.
    #[test]
    fn bignums_of_an_aurora_block_keep_their_sign() {
        // 2^64 as a positive bignum, and -2^64 - 1 as a negative one.
        let bytes = [1, 0, 0, 0, 0, 0, 0, 0, 0];
        let tagged = |tags: &[u64], bytes: &[u8]| {
            cbor(|encoder| {
                for tag in tags {
                    encoder.tag(Tag::new(*tag))?;
                }
                encoder.bytes(bytes).map(|_| ())
            })
        };

        assert_eq!(
            aurora_json(&tagged(&[], &bytes)).unwrap(),
            r#""AQAAAAAAAAAA""#
        );
        assert_eq!(
            aurora_json(&tagged(&[2], &bytes)).unwrap(),
            r#""AQAAAAAAAAAA""#
        );
        assert_eq!(
            aurora_json(&tagged(&[3], &bytes)).unwrap(),
            r#""~AQAAAAAAAAAA""#
        );

        // A bignum of chunks, and the ones without bytes: zero and -1.
        let chunks = cbor(|encoder| {
            encoder.tag(Tag::new(3))?.begin_bytes()?;
            encoder.bytes(&bytes[..1])?.bytes(&bytes[1..])?.end()?;
            Ok(())
        });

        assert_eq!(aurora_json(&chunks).unwrap(), r#""~AQAAAAAAAAAA""#);
        assert_eq!(aurora_json(&tagged(&[2], &[])).unwrap(), r#""""#);
        assert_eq!(aurora_json(&tagged(&[3], &[])).unwrap(), r#""~""#);

        // A bignum is written in the default encoding whatever the tags of an encoding are,
        // the tags which are ignored don't hide it, and the closest tag of a bignum wins.
        let bytes = [0xfb, 0xff, 0xfe];

        for (tags, json) in [
            (&[22, 2][..], r#""-__-""#),
            (&[23, 3], r#""~-__-""#),
            (&[3, 22], r#""~-__-""#),
            (&[3, 1000], r#""~-__-""#),
            (&[2, 3], r#""~-__-""#),
            (&[3, 2], r#""-__-""#),
        ] {
            assert_eq!(
                aurora_json(&tagged(tags, &bytes)).unwrap(),
                json,
                "{tags:?}"
            );
        }

        // In a block: the bytes next to the bignums follow the tag of their encoding, and a tag
        // of a bignum isn't for the items of an array or a map.
        let block_item = cbor(|encoder| {
            encoder.tag(Tag::new(23))?.map(5)?;
            encoder.str("positive")?.tag(Tag::new(2))?.bytes(&bytes)?;
            encoder.str("negative")?.tag(Tag::new(3))?.bytes(&bytes)?;
            encoder.str("bytes")?.bytes(&bytes)?;
            encoder.str("array")?.tag(Tag::new(3))?.array(1)?;
            encoder.bytes(&bytes)?;
            encoder.str("map")?.tag(Tag::new(3))?.map(1)?;
            encoder.str("bytes")?.bytes(&bytes)?;
            Ok(())
        });

        assert_eq!(
            aurora_json(&block_item).unwrap(),
            r#"{"positive":"-__-","negative":"~-__-","bytes":"FBFFFE","array":["FBFFFE"],"#
                .to_owned()
                + r#""map":{"bytes":"FBFFFE"}}"#
        );

        // A tag of a bignum doesn't make a number of what isn't bytes.
        let not_bytes = cbor(|encoder| encoder.tag(Tag::new(3))?.u8(5).map(|_| ()));

        assert_eq!(aurora_json(&not_bytes).unwrap(), "5");
    }

    #[test]
    fn aurora_block_which_json_cannot_represent_is_rejected() {
        let deep = cbor(|encoder| {
            for _ in 0..=MAX_DEPTH + 1 {
                encoder.array(1)?;
            }
            encoder.null().map(|_| ())
        });
        let cases = [
            (
                cbor(|encoder| encoder.f64(f64::NAN).map(|_| ())),
                "a float which isn't finite",
            ),
            (
                cbor(|encoder| encoder.f32(f32::INFINITY).map(|_| ())),
                "a float which isn't finite",
            ),
            (
                cbor(|encoder| encoder.simple(100).map(|_| ())),
                "a simple value",
            ),
            (
                cbor(|encoder| encoder.map(2)?.str("a")?.u8(1)?.str("a")?.u8(2).map(|_| ())),
                "a key of a map is repeated",
            ),
            // The same key as an integer and as a text.
            (
                cbor(|encoder| encoder.map(2)?.u8(1)?.u8(1)?.str("1")?.u8(2).map(|_| ())),
                "a key of a map is repeated",
            ),
            (
                cbor(|encoder| encoder.map(1)?.array(0)?.u8(1).map(|_| ())),
                "a key of a map has to be a text or an integer",
            ),
            (deep, "the items are nested too deep"),
        ];

        for (block_item, reason) in cases {
            let error = aurora_json(&block_item).unwrap_err();

            assert!(matches!(error, DecodeError::Payload(_)), "{error}");
            assert!(error.to_string().contains(reason), "{error}");
        }

        // A block which is cut, and the one with something after it.
        let block_item = cbor(|encoder| encoder.map(1)?.str("height")?.u8(1).map(|_| ()));

        for len in 0..block_item.len() {
            assert!(aurora_json(&block_item[..len]).is_err(), "{len} bytes");
        }
        assert!(matches!(
            aurora_json(&[block_item.as_slice(), &[0]].concat()),
            Err(DecodeError::Trailing(1))
        ));
        assert_eq!(aurora_json(&block_item).unwrap(), r#"{"height":1}"#);
    }

    /// There is no other way to save such a payload than the one the user asks for.
    #[test]
    fn unsupported_formats_and_compressed_payloads_are_errors() {
        let payload = near_block_message(42, GOLDEN_JSON.as_bytes());
        let formats = [
            (
                BlockPayloadFormat::from(Format::PayloadNearBlockV3),
                "PAYLOAD_NEAR_BLOCK_V3",
            ),
            (Format::PayloadNearBlockV4.into(), "PAYLOAD_NEAR_BLOCK_V4"),
            (
                Format::PayloadAuroraBlockV3.into(),
                "PAYLOAD_AURORA_BLOCK_V3",
            ),
            (BlockPayloadFormat::from_i32(200), "200"),
        ];

        for (format, name) in formats {
            assert_eq!(
                decode(&block(format, payload.clone()))
                    .unwrap_err()
                    .to_string(),
                format!(
                    "the payloads of the format {name} aren't decoded, only the ones of \
                     PAYLOAD_NEAR_BLOCK_V2 and PAYLOAD_AURORA_BLOCK_V2 are"
                )
            );
        }

        let compressions = [
            (Compression::Zstd.into(), "COMPRESSION_ZSTD"),
            (
                Compression::ZstdWithDicts.into(),
                "COMPRESSION_ZSTD_WITH_DICTS",
            ),
            (
                block_client_rs::BlockPayloadCompression::from_i32(300),
                "300",
            ),
        ];

        for (compression, name) in compressions {
            let message = BlockMessage {
                compression,
                ..block(Format::PayloadNearBlockV2, payload.clone())
            };

            assert_eq!(
                decode(&message).unwrap_err().to_string(),
                format!(
                    "the payload is compressed with {name}, and compressed payloads aren't decoded"
                )
            );
        }

        // A message which is delivered without its payload.
        let empty = block(Format::PayloadNearBlockV2, Vec::new());

        assert_eq!(
            decode(&empty).unwrap_err().to_string(),
            "the payload is empty"
        );
    }
}
