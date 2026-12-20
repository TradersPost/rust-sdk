//! The Rust client for the TradersPost API: `Client::builder().build()?` (the token comes from `TRADERSPOST_TOKEN`), then one method
//! per group of operations (`client.strategies().list().owned(true).send().await?`). Every call answers `Result<T, traderspost::Error>`.
//! The `models` are what the API takes and answers. `apis` is the code OpenAPI Generator writes, kept private; `client` is written by
//! `bin/dev sdk:generate`.
#![allow(rustdoc::bare_urls)]
#![cfg_attr(docsrs, feature(doc_cfg))]

#[allow(unused_imports, dead_code, clippy::all)]
mod apis;
mod builder;
#[allow(clippy::clone_on_copy, clippy::too_many_arguments, clippy::needless_return)]
mod client;
mod compat;
mod error;
#[allow(unused_imports, clippy::all)]
pub mod models;
mod pager;
mod response;
#[cfg(feature = "streaming")]
#[cfg_attr(docsrs, doc(cfg(feature = "streaming")))]
pub mod streaming;
mod transport;

pub use builder::{ClientBuilder, DEFAULT_BASE_URL, DEFAULT_MAX_RETRIES, DEFAULT_TIMEOUT};
pub use client::*;
pub use error::{ApiError, Error, ErrorKind};
pub use pager::Pager;
/// The HTTP client of the crate, re-exported so that [`ClientBuilder::http_client`] takes the version this crate uses (a custom
/// root certificate, a proxy): `traderspost::reqwest::Client::builder()`.
pub use reqwest;
pub use response::Response;

/// The result of every call.
pub type Result<T> = std::result::Result<T, Error>;
