//! Configuration of the connection to the block service and the gRPC channel created from it.

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tonic::transport::{Channel, Endpoint, Uri};

use crate::error::{Error, Result};
use crate::transport;

/// Number of bytes in a mebibyte.
const MIB: u32 = 1024 * 1024;
/// Largest HTTP/2 flow control window, in bytes.
const MAX_HTTP2_WINDOW_SIZE: u32 = (1 << 31) - 1;
/// Limit of the requests a channel sends at the same time, see [`Endpoint::concurrency_limit`].
const CONCURRENCY_LIMIT: usize = 256;
/// The default value of [`Config::tcp_keepalive`].
const DEFAULT_TCP_KEEPALIVE: Duration = Duration::from_secs(30);
/// How often a connection is probed once it has been idle for [`Config::tcp_keepalive`]. Without
/// the interval and the number of the probes the defaults of the operating system are used, which
/// take minutes to give up on a connection.
const TCP_KEEPALIVE_PROBE_INTERVAL: Duration = Duration::from_secs(10);
/// How many probes in a row may stay unanswered before the connection is closed.
const TCP_KEEPALIVE_PROBES: u32 = 3;
/// The start of a URL of a Unix domain socket, as `tonic` recognizes it.
const UNIX_SOCKET_PREFIX: &str = "unix:";

/// Config of the connection to the block service.
#[derive(Clone, Deserialize, Serialize)]
pub struct Config {
    /// URL of the block service, e.g. `http://localhost:4300`.
    ///
    /// The scheme of the URL has to be `http` or `https`, and the URL has to have a host.
    /// An `https://` URL requires the crate to be built with TLS support, see the features of
    /// the crate.
    ///
    /// A `unix:` URL of a Unix domain socket is accepted as well, see [`Endpoint::from_shared`].
    pub url: String,
    /// Authorization token. It is sent as a bearer token with every request.
    pub token: String,
    /// HTTP/2 connection-level flow control window size in bytes. Must be greater than zero and
    /// at most 2^31 - 1, the limit of HTTP/2.
    pub connection_window_size: u32,
    /// HTTP/2 stream-level flow control window size in bytes. Must be greater than zero and
    /// at most 2^31 - 1, the limit of HTTP/2.
    pub stream_window_size: u32,
    /// Timeout of a request. Must be greater than zero.
    ///
    /// For a stream it limits the time of opening the stream, not the lifetime of the stream.
    ///
    /// It's (de)serialized as a number of whole seconds: a timeout with a fraction of a second
    /// can't be serialized.
    #[serde(with = "seconds")]
    pub request_timeout: Duration,
    /// Timeout of establishing a connection.
    ///
    /// It's (de)serialized as a number of whole seconds: a timeout with a fraction of a second
    /// can't be serialized.
    #[serde(with = "seconds")]
    pub connect_timeout: Duration,
    /// Time a connection may stay idle before the operating system starts to probe it with TCP
    /// keepalive messages. A connection which doesn't answer the probes is closed, so a stream on
    /// it ends with an error instead of waiting forever. Zero disables the probes.
    ///
    /// The probes check the connection to the closest peer only, e.g. to a proxy in front of
    /// the service.
    ///
    /// It's (de)serialized as a number of whole seconds, and it's 30 seconds if it's absent.
    /// A time with a fraction of a second can't be serialized.
    #[serde(with = "seconds", default = "default_tcp_keepalive")]
    pub tcp_keepalive: Duration,
    /// Capacity of the queue of the requests waiting to be sent. It's the number of requests, not bytes.
    /// Must be greater than zero and at most the limit of the capacity of a Tokio channel,
    /// [`Semaphore::MAX_PERMITS`](tokio::sync::Semaphore::MAX_PERMITS).
    pub buffer_size: usize,
    /// Max size of a single encoded or decoded gRPC message in bytes. Must be greater than zero.
    pub max_message_size: usize,
}

impl Config {
    /// Creates a config with the default settings of the connection.
    #[must_use]
    pub fn new<U: Into<String>, T: Into<String>>(url: U, token: T) -> Self {
        Self {
            url: url.into(),
            token: token.into(),
            ..Self::default()
        }
    }

    /// Creates a channel to the block service. The connection is established lazily, on the first
    /// request.
    ///
    /// [`BlockReader::new`](crate::BlockReader::new) and [`BlockWriter::new`](crate::BlockWriter::new)
    /// create their own channels. To read and write blocks over the same connection, create
    /// the clients from clones of one channel with `from_channel`.
    ///
    /// # Errors
    ///
    /// Returns an error if the config contains values the client can't work with, the URL is
    /// invalid or has a scheme other than `http` and `https`, or the URL requires TLS and
    /// the crate is built without it.
    ///
    /// # Panics
    ///
    /// Panics if called outside the Tokio runtime.
    pub fn channel(&self) -> Result<Channel> {
        self.validate()?;

        let tcp_keepalive = (!self.tcp_keepalive.is_zero()).then_some(self.tcp_keepalive);
        let endpoint = configure_tls(endpoint(&self.url)?)?
            .timeout(self.request_timeout)
            .connect_timeout(self.connect_timeout)
            .tcp_keepalive(tcp_keepalive)
            .tcp_keepalive_interval(tcp_keepalive.map(|_| TCP_KEEPALIVE_PROBE_INTERVAL))
            .tcp_keepalive_retries(tcp_keepalive.map(|_| TCP_KEEPALIVE_PROBES))
            .initial_connection_window_size(self.connection_window_size)
            .initial_stream_window_size(self.stream_window_size)
            .buffer_size(self.buffer_size)
            .concurrency_limit(CONCURRENCY_LIMIT);

        Ok(endpoint.connect_lazy())
    }

    /// Checks the values the client can't work with: they lead to panics, hanging streams or requests
    /// which always fail.
    fn validate(&self) -> Result<()> {
        let non_zero = [
            ("connection_window_size", self.connection_window_size == 0),
            ("stream_window_size", self.stream_window_size == 0),
            ("request_timeout", self.request_timeout.is_zero()),
            ("max_message_size", self.max_message_size == 0),
        ];

        for (name, is_zero) in non_zero {
            if is_zero {
                return Err(Error::invalid_config(format!(
                    "`{name}` must be greater than zero"
                )));
            }
        }

        for (name, size) in [
            ("connection_window_size", self.connection_window_size),
            ("stream_window_size", self.stream_window_size),
        ] {
            if size > MAX_HTTP2_WINDOW_SIZE {
                return Err(Error::invalid_config(format!(
                    "`{name}` must be at most {MAX_HTTP2_WINDOW_SIZE}"
                )));
            }
        }

        transport::check_buffer_size(self.buffer_size, "`buffer_size`")
    }
}

/// Creates an endpoint from the URL of the block service.
///
/// `tonic` encrypts a connection only if the scheme of the URL is `https`, and connects to a URL
/// with any other scheme, e.g. a misspelled `htps`, in plain text. So the scheme is checked here
/// instead of sending the token without encryption.
fn endpoint(url: &str) -> Result<Endpoint> {
    let invalid_url = |reason: String| {
        Error::invalid_config(format!("invalid URL of the block service: {reason}"))
    };

    // A Unix domain socket: `tonic` takes the path of the socket from such a URL on its own, and
    // the connection doesn't leave the machine.
    if url.starts_with(UNIX_SOCKET_PREFIX) {
        return Endpoint::from_shared(url.to_owned()).map_err(|e| invalid_url(e.to_string()));
    }

    // The URL may have credentials, so it isn't a part of the errors.
    let uri: Uri = url.parse().map_err(|e| invalid_url(format!("{e}")))?;

    match uri.scheme_str() {
        Some("http" | "https") => {}
        Some(scheme) => {
            return Err(invalid_url(format!(
                "the scheme must be `http` or `https`, but it's `{scheme}`"
            )));
        }
        None => {
            return Err(invalid_url(
                "the scheme is missing: it must be `http` or `https`".to_owned(),
            ));
        }
    }

    if uri.host().is_none_or(str::is_empty) {
        return Err(invalid_url("the host is missing".to_owned()));
    }

    Ok(Endpoint::from(uri))
}

/// Enables TLS for an `https://` URL.
///
/// Without TLS support `tonic` connects to such a URL without encryption, so the URL is rejected
/// instead of sending the token in plain text.
fn configure_tls(endpoint: Endpoint) -> Result<Endpoint> {
    if endpoint.uri().scheme_str() != Some("https") {
        return Ok(endpoint);
    }

    #[cfg(any(feature = "tls-native-roots", feature = "tls-webpki-roots"))]
    {
        // The root certificates are chosen by the features of this crate.
        // `ClientTlsConfig::with_enabled_roots` follows the features of `tonic` instead, which
        // another crate of the application may extend: the client built with the roots of
        // the binary would then need the roots of the system as well and fail without them.
        let tls = tonic::transport::ClientTlsConfig::new();
        #[cfg(feature = "tls-native-roots")]
        let tls = tls.with_native_roots();
        #[cfg(feature = "tls-webpki-roots")]
        let tls = tls.with_webpki_roots();

        endpoint
            .tls_config(tls)
            .map_err(|e| Error::invalid_config(format!("can't configure TLS: {e}")))
    }

    #[cfg(not(any(feature = "tls-native-roots", feature = "tls-webpki-roots")))]
    {
        Err(Error::invalid_config(
            "an `https://` URL requires TLS: build the crate with the `tls` feature, or create \
             a channel on your own and use `from_channel`",
        ))
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            url: "http://localhost:4300".to_string(),
            token: String::new(),
            connection_window_size: 64 * MIB,
            stream_window_size: 64 * MIB,
            request_timeout: Duration::from_secs(10),
            connect_timeout: Duration::from_secs(10),
            tcp_keepalive: DEFAULT_TCP_KEEPALIVE,
            buffer_size: 1024,
            max_message_size: 1024 * 1024 * 1024,
        }
    }
}

/// The value of [`Config::tcp_keepalive`] for a serialized config without the field: the configs
/// written before the field has appeared.
const fn default_tcp_keepalive() -> Duration {
    DEFAULT_TCP_KEEPALIVE
}

/// The token is a secret, so it's not printed.
impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("url", &self.url)
            .field("token", &"<redacted>")
            .field("connection_window_size", &self.connection_window_size)
            .field("stream_window_size", &self.stream_window_size)
            .field("request_timeout", &self.request_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("tcp_keepalive", &self.tcp_keepalive)
            .field("buffer_size", &self.buffer_size)
            .field("max_message_size", &self.max_message_size)
            .finish()
    }
}

/// (De)serialization of a duration as a number of whole seconds.
mod seconds {
    use std::time::Duration;

    use serde::ser::Error as _;
    use serde::{Deserialize, Deserializer, Serializer};

    /// Serializes the duration as the number of its whole seconds.
    ///
    /// A duration with a fraction of a second is an error: the fraction can't be kept, and without
    /// it the config would be restored with another value, e.g. half a second would become zero.
    // The signature is defined by `serde`.
    #[allow(clippy::trivially_copy_pass_by_ref)]
    pub fn serialize<S: Serializer>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
        if duration.subsec_nanos() != 0 {
            return Err(S::Error::custom(format!(
                "a duration of {duration:?} can't be serialized as a number of whole seconds"
            )));
        }

        serializer.serialize_u64(duration.as_secs())
    }

    /// Deserializes a duration from a number of seconds.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
        u64::deserialize(deserializer).map(Duration::from_secs)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{Config, MAX_HTTP2_WINDOW_SIZE};
    use crate::error::Error;
    use tokio::sync::Semaphore;

    fn invalid_config_reason(config: &Config) -> String {
        match config.validate() {
            Err(Error::InvalidConfig(reason)) => reason,
            other => panic!("expected an invalid config, got {other:?}"),
        }
    }

    #[test]
    fn default_config_is_valid() {
        Config::default().validate().unwrap();
    }

    #[test]
    fn new_config_has_default_settings() {
        let config = Config::new("http://example.com:4300", "token");

        assert_eq!(config.url, "http://example.com:4300");
        assert_eq!(config.token, "token");
        assert_eq!(config.request_timeout, Config::default().request_timeout);
        assert_eq!(config.max_message_size, Config::default().max_message_size);
    }

    #[test]
    fn zero_values_are_rejected() {
        let configs = [
            Config {
                connection_window_size: 0,
                ..Config::default()
            },
            Config {
                stream_window_size: 0,
                ..Config::default()
            },
            Config {
                request_timeout: Duration::ZERO,
                ..Config::default()
            },
            Config {
                buffer_size: 0,
                ..Config::default()
            },
            Config {
                max_message_size: 0,
                ..Config::default()
            },
        ];

        for config in configs {
            let reason = invalid_config_reason(&config);
            assert!(reason.contains("must be greater than zero"), "{reason}");
        }
    }

    #[test]
    fn values_above_the_transport_limits_are_rejected() {
        let valid = Config {
            connection_window_size: MAX_HTTP2_WINDOW_SIZE,
            stream_window_size: MAX_HTTP2_WINDOW_SIZE,
            buffer_size: Semaphore::MAX_PERMITS,
            ..Config::default()
        };
        valid.validate().unwrap();

        let invalid = [
            (
                "connection_window_size",
                Config {
                    connection_window_size: MAX_HTTP2_WINDOW_SIZE + 1,
                    ..valid.clone()
                },
            ),
            (
                "stream_window_size",
                Config {
                    stream_window_size: MAX_HTTP2_WINDOW_SIZE + 1,
                    ..valid.clone()
                },
            ),
            (
                "buffer_size",
                Config {
                    buffer_size: Semaphore::MAX_PERMITS + 1,
                    ..valid
                },
            ),
        ];

        for (field, config) in invalid {
            let reason = invalid_config_reason(&config);
            assert!(reason.contains(field), "{reason}");
        }
    }

    #[test]
    fn debug_output_does_not_expose_the_token() {
        let config = Config::new("http://localhost:4300", "secret-token");

        assert!(!format!("{config:?}").contains("secret-token"));
    }

    #[test]
    fn timeouts_are_serialized_as_seconds() {
        let config = Config {
            request_timeout: Duration::from_secs(7),
            connect_timeout: Duration::from_secs(3),
            ..Config::default()
        };
        let json = serde_json::to_value(&config).unwrap();

        assert_eq!(json["request_timeout"], 7);
        assert_eq!(json["connect_timeout"], 3);

        let restored: Config = serde_json::from_value(json).unwrap();

        assert_eq!(restored.request_timeout, Duration::from_secs(7));
        assert_eq!(restored.connect_timeout, Duration::from_secs(3));
    }

    /// Whole seconds can't keep a fraction: half a second would be restored as zero, which isn't
    /// a valid timeout of a request.
    #[test]
    fn duration_with_a_fraction_of_a_second_is_not_serialized() {
        let half_a_second = Duration::from_millis(500);
        let configs = [
            Config {
                request_timeout: half_a_second,
                ..Config::default()
            },
            Config {
                connect_timeout: Duration::from_millis(3500),
                ..Config::default()
            },
            Config {
                tcp_keepalive: Duration::from_nanos(1),
                ..Config::default()
            },
        ];

        for config in configs {
            // The config itself is valid: it's the format which can't keep it.
            config.validate().unwrap();

            let error = serde_json::to_value(&config).unwrap_err().to_string();
            assert!(error.contains("whole seconds"), "{error}");
        }
    }

    #[test]
    fn config_is_deserialized_without_the_removed_stream_name() {
        let json = serde_json::json!({
            "url": "http://localhost:4300",
            "token": "token",
            "stream_name": "the field existed before",
            "connection_window_size": 1,
            "stream_window_size": 2,
            "request_timeout": 3,
            "connect_timeout": 4,
            "buffer_size": 5,
            "max_message_size": 6,
        });
        let config: Config = serde_json::from_value(json).unwrap();

        assert_eq!(config.request_timeout, Duration::from_secs(3));
        assert_eq!(config.max_message_size, 6);
        // The field didn't exist before, so it's optional.
        assert_eq!(config.tcp_keepalive, Config::default().tcp_keepalive);
    }

    #[test]
    fn tcp_keepalive_is_serialized_as_seconds() {
        let mut json = serde_json::to_value(Config::default()).unwrap();
        assert_eq!(json["tcp_keepalive"], 30);

        json["tcp_keepalive"] = 0.into();
        let disabled: Config = serde_json::from_value(json).unwrap();

        assert_eq!(disabled.tcp_keepalive, Duration::ZERO);
        // Zero disables the keepalive: it isn't a value a client can't work with.
        disabled.validate().unwrap();
    }

    #[tokio::test]
    async fn channel_is_created_with_and_without_tcp_keepalive() {
        let enabled = Config::default();
        let disabled = Config {
            tcp_keepalive: Duration::ZERO,
            ..Config::default()
        };

        assert!(!enabled.tcp_keepalive.is_zero());
        enabled.channel().unwrap();
        disabled.channel().unwrap();
    }

    fn invalid_url_reason(url: &str) -> String {
        match Config::new(url, "token").channel() {
            Err(Error::InvalidConfig(reason)) => reason,
            other => panic!("`{url}` is expected to be rejected, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn invalid_url_is_rejected() {
        for url in ["not a url", "", "http://", "http://:4300"] {
            let reason = invalid_url_reason(url);
            assert!(reason.contains("invalid URL"), "{url}: {reason}");
        }
    }

    /// `tonic` uses TLS for the `https` scheme only and connects to a URL with any other scheme in
    /// plain text, so a misspelled scheme must not get as far as a channel.
    #[tokio::test]
    async fn url_with_a_scheme_other_than_http_and_https_is_rejected() {
        for url in [
            "htps://localhost:4300",
            "httpss://localhost:4300",
            "ftp://localhost:4300",
        ] {
            let reason = invalid_url_reason(url);
            assert!(
                reason.contains("the scheme must be `http` or `https`"),
                "{url}: {reason}"
            );
        }

        // Without a scheme `tonic` can't send a request at all.
        let reason = invalid_url_reason("localhost:4300");
        assert!(reason.contains("the scheme is missing"), "{reason}");
    }

    #[tokio::test]
    async fn url_is_not_a_part_of_an_error() {
        let reason = invalid_url_reason("htps://user:secret-password@localhost:4300");

        assert!(!reason.contains("secret-password"), "{reason}");
    }

    #[tokio::test]
    async fn urls_of_the_supported_transports_are_accepted() {
        for url in [
            "http://localhost:4300",
            "http://127.0.0.1:4300",
            "http://[::1]:4300",
            "http://example.com",
            "unix:///tmp/block-service.sock",
        ] {
            if let Err(e) = Config::new(url, "token").channel() {
                panic!("`{url}` is expected to be accepted: {e}");
            }
        }
    }

    #[tokio::test]
    async fn https_url_requires_tls_support() {
        // The case of the scheme doesn't matter: both are `https` for `tonic` as well.
        for url in ["https://localhost:4300", "HTTPS://localhost:4300"] {
            let result = Config::new(url, "token").channel();

            if cfg!(any(
                feature = "tls-native-roots",
                feature = "tls-webpki-roots"
            )) {
                result.unwrap();
            } else {
                let Err(Error::InvalidConfig(reason)) = result else {
                    panic!("`{url}` must be rejected without TLS support");
                };

                assert!(reason.contains("requires TLS"), "{reason}");
            }
        }
    }
}
