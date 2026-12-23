use std::process::ExitCode;

use serde::Serialize;

use crate::output::{self, CLI_VERSION};

#[derive(Serialize)]
struct Version {
    cli_version: &'static str,
}

pub fn run(json: bool) -> ExitCode {
    let version = Version {
        cli_version: CLI_VERSION,
    };
    output::emit(json, &version, |v| format!("mycorr {}", v.cli_version))
}
