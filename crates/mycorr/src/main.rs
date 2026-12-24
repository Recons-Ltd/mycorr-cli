mod cli;
mod commands;
mod output;

use std::process::ExitCode;

use clap::Parser;
use mycorr_api::error::{ApiError, ErrorClass};

use crate::cli::{Cli, Command};

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(e) => return parse_failure(&e),
    };
    match cli.command {
        Command::Auth(auth) => commands::auth::run(cli.json, auth),
        Command::Commands => commands::tree::run(cli.json),
        Command::Table(table) => commands::table::run(cli.json, &table),
        Command::Version => commands::version::run(cli.json),
    }
}

/// `--help` and `--version` arrive here too, and are not failures.
fn parse_failure(e: &clap::Error) -> ExitCode {
    // Parsing failed, so the flag has to be read from the raw arguments.
    let json = std::env::args_os()
        .skip(1)
        .take_while(|a| a != "--")
        .any(|a| a == "--json");
    if !json || !e.use_stderr() {
        e.exit();
    }
    let text = e.to_string();
    output::fail(
        json,
        &ApiError {
            status: None,
            code: "usage".into(),
            message: text.trim().trim_start_matches("error: ").to_owned(),
            hint: None,
            class: ErrorClass::Usage,
        },
        None,
    )
}
