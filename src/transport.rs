//! Parts of the gRPC transport shared by the clients for reading and writing blocks.

use std::fmt;

use tokio::sync::Semaphore;
use tonic::Request;
use tonic::metadata::{Ascii, MetadataMap, MetadataValue};

use crate::error::{Error, Result};

/// The request header with the token.
const AUTHORIZATION: &str = "authorization";
/// The response header with the ID the service assigns to a streaming request.
const REQUEST_ID: &str = "x-reqid";

/// Bearer token which is attached to every request.
#[derive(Clone)]
pub struct Authorization(MetadataValue<Ascii>);

impl Authorization {
    /// Creates the value of the `authorization` metadata from the token. The value is marked as
    /// sensitive: it's hidden in the debug output and isn't added to the HTTP/2 header compression
    /// table.
    ///
    /// Returns [`Error::InvalidConfig`] if the token can't be sent as a gRPC metadata value.
    pub fn new(token: &str) -> Result<Self> {
        // The parse error is dropped on purpose: the message must not contain the token.
        let mut value: MetadataValue<Ascii> = format!("Bearer {token}").parse().map_err(|_| {
            Error::invalid_config(
                "the authorization token contains characters not allowed in gRPC metadata",
            )
        })?;

        value.set_sensitive(true);

        Ok(Self(value))
    }

    /// Creates a request with the `authorization` metadata.
    pub fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);

        request.metadata_mut().insert(AUTHORIZATION, self.0.clone());

        request
    }
}

/// The token is a secret, so it's not printed.
impl fmt::Debug for Authorization {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Authorization(<redacted>)")
    }
}

/// Returns the ID the service has assigned to the request, if it's in the headers of the response.
pub fn request_id(headers: &MetadataMap) -> Option<String> {
    headers.get(REQUEST_ID)?.to_str().ok().map(str::to_owned)
}

/// Checks the limit of the size of a gRPC message given to a client.
pub fn check_max_message_size(max_message_size: usize) -> Result<()> {
    if max_message_size == 0 {
        return Err(Error::invalid_config(
            "max message size must be greater than zero",
        ));
    }

    Ok(())
}

/// Checks the capacity of a bounded Tokio channel.
pub fn check_buffer_size(buffer_size: usize, name: &str) -> Result<()> {
    if buffer_size == 0 {
        return Err(Error::invalid_config(format!(
            "{name} must be greater than zero"
        )));
    }
    if buffer_size > Semaphore::MAX_PERMITS {
        return Err(Error::invalid_config(format!(
            "{name} must be at most {}",
            Semaphore::MAX_PERMITS
        )));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use tonic::metadata::MetadataMap;

    use super::{AUTHORIZATION, Authorization, REQUEST_ID, request_id};

    #[test]
    fn token_is_sent_as_sensitive_bearer() {
        let request = Authorization::new("secret-token").unwrap().request(());
        let value = request.metadata().get(AUTHORIZATION).unwrap();

        assert_eq!(value.to_str().unwrap(), "Bearer secret-token");
        assert!(value.is_sensitive());
    }

    #[test]
    fn token_is_not_exposed() {
        let error = Authorization::new("secret\ntoken").unwrap_err().to_string();
        assert!(!error.contains("secret"), "{error}");

        let debug = format!("{:?}", Authorization::new("secret-token").unwrap());
        assert!(!debug.contains("secret"), "{debug}");
    }

    #[test]
    fn request_id_is_read_from_the_headers() {
        let mut headers = MetadataMap::new();
        assert_eq!(request_id(&headers), None);

        headers.insert(REQUEST_ID, "66e1a2b3c4d5e6f7".parse().unwrap());
        assert_eq!(request_id(&headers).as_deref(), Some("66e1a2b3c4d5e6f7"));
    }
}
