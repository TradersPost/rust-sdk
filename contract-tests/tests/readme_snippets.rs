//! The Rust code blocks of the README compile (see `build.rs`): none of them is run.

include!(concat!(env!("OUT_DIR"), "/readme_snippets.rs"));
