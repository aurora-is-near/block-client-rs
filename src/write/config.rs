//! Configuration of a write stream.

use crate::error::Result;
use crate::transport;

/// Configuration of a write stream, see
/// [`BlockWriter::write_blocks_stream`](crate::BlockWriter::write_blocks_stream).
///
/// It describes where the messages written with
/// [`write_message`](crate::BlocksWriteStream::write_message) go to and how their requests are
/// identified in the responses of the service.
///
/// ```
/// use block_client_rs::WriteStreamConfig;
///
/// let config = WriteStreamConfig::new("my_stream").with_feedback_id_prefix("writer-1");
///
/// assert_eq!(config.stream_name(), "my_stream");
/// assert_eq!(config.stream_origin(), None);
/// assert_eq!(config.feedback_id_prefix(), Some("writer-1"));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteStreamConfig {
    /// Name of the stream the messages are written to.
    stream_name: String,
    /// Origin of the stream, in case there are multiple streams with the same name but from
    /// different sources.
    stream_origin: Option<String>,
    /// Prefix of the feedback IDs of the write requests: the sequence number of a message is
    /// appended to it.
    feedback_id_prefix: Option<String>,
    /// Capacity of the in-process queue of the write requests.
    buffer_size: usize,
}

impl WriteStreamConfig {
    /// The default capacity of the queue of the write requests.
    const DEFAULT_BUFFER_SIZE: usize = 100;

    /// Creates a configuration for writing to the stream, with the default settings: without
    /// an origin of the stream and a prefix of the feedback IDs.
    #[must_use]
    pub fn new<S: Into<String>>(stream_name: S) -> Self {
        Self {
            stream_name: stream_name.into(),
            stream_origin: None,
            feedback_id_prefix: None,
            buffer_size: Self::DEFAULT_BUFFER_SIZE,
        }
    }

    /// Sets the origin of the stream: a clarification in case there are multiple streams with
    /// the same name but from different sources.
    #[must_use]
    pub fn with_stream_origin<S: Into<String>>(mut self, stream_origin: S) -> Self {
        self.stream_origin = Some(stream_origin.into());
        self
    }

    /// Sets the prefix of the feedback IDs of the write requests, see
    /// [`BlocksWriteSender::write_message`](crate::BlocksWriteSender::write_message).
    #[must_use]
    pub fn with_feedback_id_prefix<S: Into<String>>(mut self, prefix: S) -> Self {
        self.feedback_id_prefix = Some(prefix.into());
        self
    }

    /// Sets the capacity of the in-process queue of the write requests, which is 100 by default.
    /// Writing a message waits while the queue is full.
    ///
    /// # Errors
    ///
    /// Returns an error if the buffer size is zero or exceeds the limit of the capacity of
    /// a Tokio channel, [`Semaphore::MAX_PERMITS`](tokio::sync::Semaphore::MAX_PERMITS).
    pub fn with_buffer_size(mut self, buffer_size: usize) -> Result<Self> {
        transport::check_buffer_size(buffer_size, "buffer size of a write stream")?;

        self.buffer_size = buffer_size;

        Ok(self)
    }

    /// Returns the stream name.
    #[must_use]
    pub fn stream_name(&self) -> &str {
        &self.stream_name
    }

    /// Returns the stream origin if configured.
    #[must_use]
    pub fn stream_origin(&self) -> Option<&str> {
        self.stream_origin.as_deref()
    }

    /// Returns the feedback ID prefix if configured.
    #[must_use]
    pub fn feedback_id_prefix(&self) -> Option<&str> {
        self.feedback_id_prefix.as_deref()
    }

    /// Returns the capacity of the in-process queue of the write requests.
    #[must_use]
    pub const fn buffer_size(&self) -> usize {
        self.buffer_size
    }
}

#[cfg(test)]
mod tests {
    use tokio::sync::Semaphore;

    use super::WriteStreamConfig;
    use crate::error::Error;

    #[test]
    fn only_stream_name_is_set_by_default() {
        let config = WriteStreamConfig::new("stream");

        assert_eq!(config.stream_name(), "stream");
        assert_eq!(config.stream_origin(), None);
        assert_eq!(config.feedback_id_prefix(), None);
        assert_eq!(config.buffer_size(), WriteStreamConfig::DEFAULT_BUFFER_SIZE);
    }

    #[test]
    fn optional_values_are_set() {
        let config = WriteStreamConfig::new("stream")
            .with_stream_origin("origin")
            .with_feedback_id_prefix("fb")
            .with_buffer_size(7)
            .unwrap();

        assert_eq!(config.stream_origin(), Some("origin"));
        assert_eq!(config.feedback_id_prefix(), Some("fb"));
        assert_eq!(config.buffer_size(), 7);
    }

    #[test]
    fn buffer_size_must_be_within_tokio_limits() {
        let config = WriteStreamConfig::new("stream");
        let max_size = Semaphore::MAX_PERMITS;

        assert_eq!(
            config
                .clone()
                .with_buffer_size(max_size)
                .unwrap()
                .buffer_size(),
            max_size
        );
        for size in [0, max_size + 1] {
            assert!(matches!(
                config.clone().with_buffer_size(size),
                Err(Error::InvalidConfig(_))
            ));
        }
    }
}
