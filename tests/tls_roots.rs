//! The root certificates of an `https://` channel are chosen by the features of this crate, not by
//! the features of `tonic`.
//!
//! The features of a crate are the union of what every crate of an application asks for. So
//! `tonic` may be built with the root certificates of the system for another dependency of
//! the application, while this crate is built with `tls-webpki-roots` only. The client must not
//! need the roots of the system then: there may be none, e.g. in a minimal container.
//!
//! The dev-dependencies enable the roots of the system in `tonic`, which is the configuration
//! described above when the tests are run with `--features tls-webpki-roots`.

#![cfg(all(feature = "tls-webpki-roots", not(feature = "tls-native-roots")))]

use std::path::Path;
use std::process::Command;

use block_client_rs::Config;

/// Tells the test that it's the child process, which runs without the roots of the system.
const CHILD_VARIABLE: &str = "BLOCK_CLIENT_TLS_ROOTS_CHILD";
const TEST_NAME: &str = "https_channel_does_not_need_the_roots_of_the_system";

/// The environment of the process tells where the roots of the system are, and it can't be changed
/// safely while the other threads of the process may read it. So the test runs itself in a child
/// process with the environment of a system without the roots.
#[test]
fn https_channel_does_not_need_the_roots_of_the_system() {
    if std::env::var_os(CHILD_VARIABLE).is_some() {
        create_https_channel();
        return;
    }

    // `SSL_CERT_FILE` replaces the certificate store of the system: an empty file is a system
    // without root certificates.
    let no_roots = Path::new(env!("CARGO_TARGET_TMPDIR")).join("no-roots.pem");
    std::fs::write(&no_roots, "").unwrap();

    let output = Command::new(std::env::current_exe().unwrap())
        .args([TEST_NAME, "--exact", "--nocapture"])
        .env(CHILD_VARIABLE, "1")
        .env("SSL_CERT_FILE", &no_roots)
        .env_remove("SSL_CERT_DIR")
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "an `https://` channel isn't created without the roots of the system:\n{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn create_https_channel() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    // A channel is created inside a runtime, and it doesn't connect until the first request.
    let _guard = runtime.enter();

    Config::new("https://localhost:4300", "token")
        .channel()
        .unwrap();
}
