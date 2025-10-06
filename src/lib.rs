#![cfg_attr(not(feature = "std"), no_std)]
#![deny(unsafe_code)]

//! Embedded-friendly async Stratum V2 client.
//!
//! The crate provides a transport-agnostic core that can run on top of
//! `embedded-io-async` compatible drivers (for example when using
//! [Embassy](https://embassy.dev/) on ESP/ST microcontrollers) as well as
//! adapters for async executors. The public API is centered
//! around [`Client`], which performs Stratum V2 framing over any
//! [`StratumLink`].

#[cfg(feature = "alloc")]
extern crate alloc;

pub mod client;
pub mod error;
pub mod framing;
pub mod messages;
pub mod transport;

pub use client::Client;
pub use error::{FrameError, ProtocolError};
pub use framing::{Frame, FrameHeader, DEFAULT_MAX_PAYLOAD};
pub use messages::{IncomingMessage, OutboundMessage};
pub use transport::{StratumLinkRx, StratumLinkTx};

#[cfg(feature = "stratum")]
pub use messages::sv2;

#[cfg(feature = "embassy-net")]
pub mod embassy;

#[cfg(feature = "embassy-executor")]
pub mod executor;
