//! Values of the enums of the protocol, which the client passes through without interpreting them.

use std::fmt;
use std::marker::PhantomData;

/// Value of an enum of the block service protocol.
///
/// The client doesn't interpret such values: they are passed between the caller and the service as
/// they are. So the values which aren't known to the version of the protocol the client is built
/// with are kept and can be sent as well.
///
/// ```
/// use block_client_rs::BlockPayloadFormat;
/// use block_client_rs::proto::block_message::Format;
///
/// let format = BlockPayloadFormat::from(Format::PayloadNearBlockV2);
/// assert_eq!(format, Format::PayloadNearBlockV2);
/// assert_eq!(format.known(), Some(Format::PayloadNearBlockV2));
///
/// let new_format = BlockPayloadFormat::from_i32(1000);
/// assert_eq!(new_format.known(), None);
/// assert_eq!(new_format.value(), 1000);
/// ```
#[derive(Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct EnumOrUnknown<E> {
    /// Number of the value in the protocol.
    value: i32,
    /// The enum of the protocol the value belongs to. A variant of the enum isn't stored, so
    /// the value doesn't have to be one of them.
    marker: PhantomData<E>,
}

impl<E> EnumOrUnknown<E> {
    /// Creates the value from its number in the protocol.
    #[must_use]
    pub const fn from_i32(value: i32) -> Self {
        Self {
            value,
            marker: PhantomData,
        }
    }

    /// Number of the value in the protocol.
    #[must_use]
    pub const fn value(self) -> i32 {
        self.value
    }
}

impl<E: TryFrom<i32>> EnumOrUnknown<E> {
    /// The value as a variant of the enum. `None` if the value isn't known to the version of
    /// the protocol the client is built with.
    #[must_use]
    pub fn known(self) -> Option<E> {
        E::try_from(self.value).ok()
    }
}

impl<E: Into<i32>> From<E> for EnumOrUnknown<E> {
    fn from(value: E) -> Self {
        Self::from_i32(value.into())
    }
}

impl<E> From<EnumOrUnknown<E>> for i32 {
    fn from(value: EnumOrUnknown<E>) -> Self {
        value.value
    }
}

impl<E: Into<i32> + Copy> PartialEq<E> for EnumOrUnknown<E> {
    fn eq(&self, other: &E) -> bool {
        self.value == (*other).into()
    }
}

/// Prints the name of the variant, or `Unknown(<number>)` for an unknown value.
impl<E: TryFrom<i32> + fmt::Debug> fmt::Debug for EnumOrUnknown<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match E::try_from(self.value) {
            Ok(known) => known.fmt(f),
            Err(_) => write!(f, "Unknown({})", self.value),
        }
    }
}

impl<E: TryFrom<i32> + fmt::Debug> fmt::Display for EnumOrUnknown<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

#[cfg(test)]
mod tests {
    use super::EnumOrUnknown;
    use crate::proto::block_message::Format;

    type Value = EnumOrUnknown<Format>;

    #[test]
    fn known_value_is_converted_in_both_directions() {
        let value = Value::from(Format::PayloadAuroraBlockV3);

        assert_eq!(value, Format::PayloadAuroraBlockV3);
        assert_eq!(value.value(), Format::PayloadAuroraBlockV3 as i32);
        assert_eq!(i32::from(value), Format::PayloadAuroraBlockV3 as i32);
        assert_eq!(value.known(), Some(Format::PayloadAuroraBlockV3));
        assert_eq!(value.to_string(), "PayloadAuroraBlockV3");
    }

    #[test]
    fn unknown_value_is_kept() {
        let value = Value::from_i32(i32::MAX);

        assert_eq!(value.value(), i32::MAX);
        assert_eq!(value.known(), None);
        assert_ne!(value, Format::PayloadNearBlockV2);
        assert_eq!(value.to_string(), format!("Unknown({})", i32::MAX));
        assert_eq!(format!("{value:?}"), value.to_string());
    }

    #[test]
    fn default_is_the_zero_value_of_the_protocol() {
        assert_eq!(Value::default(), Value::from_i32(0));
    }
}
