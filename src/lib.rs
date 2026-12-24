//! The Rust client for the TradersPost API: `Client::builder().build()?` (the token comes from `TRADERSPOST_TOKEN`), then one method
//! per group of operations (`client.strategies().list().owned(true).send().await?`). Every call answers `Result<T, traderspost::Error>`.
//! The `models` are what the API takes and answers. `apis` is the code OpenAPI Generator writes, kept private; `client` is written by
//! `bin/dev sdk:generate`.
#![allow(rustdoc::bare_urls)]
#![cfg_attr(docsrs, feature(doc_cfg))]

#[cfg(not(any(feature = "native-tls", feature = "rustls")))]
compile_error!("traderspost needs a TLS backend: keep the default feature `native-tls`, or turn on `rustls`");

#[allow(unused_imports, dead_code, clippy::all)]
mod apis;
mod builder;
#[allow(clippy::clone_on_copy, clippy::too_many_arguments, clippy::needless_return)]
mod client;
mod compat;
mod decimal;
mod error;
#[allow(unused_imports, dead_code, clippy::all)]
#[path = "models/mod.rs"]
mod generated_models;
/// What the API takes and answers. The generated `<Tag><Operation>Written`, `Previewed` and `Outcome` types of the operations that can
/// be previewed are not part of it: a call answers the written result or the preview itself.
///
/// ```compile_fail
/// use traderspost::models::StrategiesEnableOutcome;
/// ```
#[allow(unused_imports, clippy::all, hidden_glob_reexports)]
pub mod models {
    pub use crate::generated_models::*;

    crate::client::hide_wrapper_types!();
}
mod options;
pub mod oauth;
mod pager;
mod response;
mod secrets;
#[cfg(feature = "streaming")]
#[cfg_attr(docsrs, doc(cfg(feature = "streaming")))]
pub mod streaming;
mod transport;

pub use builder::{ClientBuilder, DEFAULT_BASE_URL, DEFAULT_TIMEOUT};
pub use client::*;
pub use decimal::{Decimal, DecimalError};
pub use error::{AnswerBody, ApiError, Error, ErrorKind};
pub use options::{CallOptions, ResponseInfo};
pub use pager::Pager;
/// The HTTP client of the crate, re-exported so that [`ClientBuilder::http_client`] takes the version this crate uses (a custom
/// root certificate, a proxy): `traderspost::reqwest::Client::builder()`.
pub use reqwest;
pub use response::Response;

/// The result of every call.
pub type Result<T> = std::result::Result<T, Error>;

/// A write takes an idempotency key; its preview (a dry run, which changes nothing) takes none, so there is no way to send one.
///
/// ```no_run
/// # async fn run(client: traderspost::Client) -> Result<(), traderspost::Error> {
/// client.strategies().enable("strategy-id").idempotency_key("signal-4711").send().await?;
/// client.strategies().preview_enable("strategy-id").send().await?;
/// # Ok(()) }
/// ```
///
/// ```compile_fail,E0599
/// # async fn run(client: traderspost::Client) -> Result<(), traderspost::Error> {
/// client.strategies().preview_enable("strategy-id").idempotency_key("signal-4711").send().await?;
/// # Ok(()) }
/// ```
#[cfg(doctest)]
struct APreviewTakesNoIdempotencyKey;

#[cfg(test)]
mod wrapper_types {
    /// Every `*Written`, `*Previewed` and `*Outcome` type the generator makes, and its module, is hidden from `traderspost::models`.
    #[test]
    fn every_wrapper_type_of_the_generated_models_is_hidden() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let models = std::fs::read_to_string(root.join("models/mod.rs")).unwrap();
        let client = std::fs::read_to_string(root.join("client.rs")).unwrap();
        let hidden: Vec<&str> = client
            .split_once("macro_rules! hide_wrapper_types")
            .map(|(_, rest)| rest.lines().map(str::trim).filter_map(|line| line.strip_suffix(',')).collect())
            .unwrap_or_default();

        let mut wrappers = 0;
        for line in models.lines() {
            let Some((module, name)) = line.strip_prefix("pub use self::").and_then(|rest| rest.strip_suffix(';')).and_then(|rest| rest.split_once("::")) else { continue };

            if ["Written", "Previewed", "Outcome"].iter().any(|suffix| name.ends_with(suffix)) {
                wrappers += 1;
                assert!(hidden.contains(&name), "{name} is public");
                assert!(hidden.contains(&module), "the module {module} is public");
            }
        }

        assert!(wrappers > 100, "{wrappers} wrapper types found: the check reads nothing");
    }
}
