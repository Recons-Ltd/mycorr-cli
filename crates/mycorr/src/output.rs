use std::io::{self, Write};
use std::process::ExitCode;

use mycorr_api::error::{ApiError, ErrorClass};
use serde::Serialize;

pub const CLI_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Serialize)]
struct ErrorLine<'a> {
    error: ErrorBody<'a>,
}

#[derive(Serialize)]
struct ErrorBody<'a> {
    code: &'a str,
    class: ErrorClass,
    message: &'a str,
    hint: Option<&'a str>,
    status: Option<u16>,
    cli_version: &'a str,
    server_version: Option<&'a str>,
}

/// Prints a command's result to stdout, and nothing else.
///
/// Fails when the result could not be written, so a full disk behind a
/// redirect is not reported as success.
pub fn emit<T: Serialize>(json: bool, value: &T, human: impl FnOnce(&T) -> String) -> ExitCode {
    let written = if json {
        serde_json::to_string(value).map_err(io::Error::from)
    } else {
        Ok(printable(&human(value)))
    }
    .and_then(|text| writeln!(io::stdout().lock(), "{text}"));

    match written {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => fail(
            json,
            &ApiError {
                status: None,
                code: "output_failed".into(),
                message: format!("could not write the result: {e}"),
                hint: None,
                class: ErrorClass::Other,
            },
            None,
        ),
    }
}

/// Prints a failure to stderr and returns its exit code.
pub fn fail(json: bool, err: &ApiError, server_version: Option<&str>) -> ExitCode {
    let text = if json {
        let line = ErrorLine {
            error: ErrorBody {
                code: &err.code,
                class: err.class,
                message: &err.message,
                hint: err.hint.as_deref(),
                status: err.status,
                cli_version: CLI_VERSION,
                server_version,
            },
        };
        serde_json::to_string(&line).expect("strings and numbers always serialize")
    } else {
        let hint = err.hint.as_ref().map(|h| format!("\nhint: {h}"));
        format!("error: {}{}", err.message, hint.unwrap_or_default())
    };
    print_stderr(&text);
    ExitCode::from(err.class.exit_code())
}

/// Tells the person something on stderr, apart from the result.
pub fn notice(json: bool, text: &str) {
    #[derive(Serialize)]
    struct NoticeLine<'a> {
        notice: &'a str,
    }
    if json {
        let line = serde_json::to_string(&NoticeLine { notice: text });
        print_stderr(&line.expect("a string always serializes"));
    } else {
        print_stderr(text);
    }
}

fn print_stderr(text: &str) {
    // Nowhere is left to report a stderr that cannot be written.
    let _ = writeln!(io::stderr().lock(), "{}", printable(text));
}

/// Drops control characters, so text from a server cannot drive the terminal.
fn printable(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_control() || matches!(c, '\n' | '\t'))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_text_cannot_drive_the_terminal() {
        assert_eq!(
            printable("a\u{1b}[2Jb\r\u{9b}c\u{7}\n\td é"),
            "a[2Jbc\n\td é"
        );
    }
}
