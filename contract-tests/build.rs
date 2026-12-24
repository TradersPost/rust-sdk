//! Compiles the Rust code blocks of the README: each ```rust block becomes a function (or, for a whole program, a module) of
//! `tests/readme_snippets.rs`, so a method that does not exist or a signature that changed fails `cargo test`, not a reader.

use std::fmt::Write as _;
use std::{env, fs, path::Path};

fn main() {
    println!("cargo:rerun-if-changed=../README.md");

    let readme = fs::read_to_string("../README.md").expect("../README.md");
    let mut out = String::new();
    let (mut inside, mut rust, mut code) = (false, false, String::new());
    let mut number = 0;

    for line in readme.lines() {
        if let Some(info) = line.strip_prefix("```") {
            if inside {
                if rust {
                    number += 1;
                    if code.contains("fn client_for") {
                        // Also alone, for the test that runs it (`tests/token_example.rs`).
                        fs::write(Path::new(&env::var("OUT_DIR").unwrap()).join("readme_client_for.rs"), &code).unwrap();
                    }

                    if code.contains("fn main") || code.contains("trait Trading") || code.contains("#[tokio::test") {
                        // A whole program (or a test, or a module with its own tests): compiled as it is, in a module of its own.
                        writeln!(out, "#[allow(dead_code, unused_imports, unused_variables)]\nmod readme_program_{number} {{\n{code}\n}}").unwrap();
                    } else {
                        // A fragment: the lines of a function body that has `client` and an `input` to work with, and `?`. A block that
                        // returns the error of the call as it is (`return Err(error)`) is in a function that answers that error.
                        let error = if code.contains("return Err(error)") { "traderspost::Error" } else { "Box<dyn std::error::Error>" };
                        writeln!(
                            out,
                            "#[allow(dead_code, unused_imports, unused_variables, unused_mut)]\nasync fn readme_fragment_{number}(client: &traderspost::Client, input: traderspost::models::CreateOrderInput) -> Result<(), {error}> {{\n{code}\nOk(())\n}}"
                        )
                        .unwrap();
                    }
                }
                (inside, rust, code) = (false, false, String::new());
            } else {
                (inside, rust) = (true, info.trim() == "rust");
            }
        } else if inside && rust {
            code.push_str(line);
            code.push('\n');
        }
    }

    fs::write(Path::new(&env::var("OUT_DIR").unwrap()).join("readme_snippets.rs"), out).unwrap();
}
