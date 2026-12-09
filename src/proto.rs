//! Types of the protocol of the block service.
//!
//! The module is generated from the `.proto` definitions of the service. The generated code is
//! checked in, so neither `protoc` nor the definitions are needed to build the crate. The `proto`
//! test checks that the code is generated from the current definitions, and it's also the way to
//! regenerate the code:
//!
//! ```shell
//! UPDATE_GENERATED=1 cargo test --test proto
//! ```
// The generated code has the comments of the `.proto` definitions only.
#![allow(missing_docs, clippy::all, clippy::nursery, clippy::pedantic)]

include!("generated/borealis.blocksapi.rs");
