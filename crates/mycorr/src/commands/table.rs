use std::io;
use std::path::Path;
use std::process::ExitCode;

use clap::ValueEnum;
use mycorr_api::error::{ApiError, ErrorClass};
use mycorr_api::table;
use mycorr_data::Format;
use serde::Serialize;
use tempfile::NamedTempFile;

use crate::cli::{Export, ExportFormat, Table};
use crate::commands::session::{self, Session};
use crate::output;

#[derive(Serialize)]
struct Exported<'a> {
    table_id: &'a str,
    name: String,
    path: String,
    format: ExportFormat,
    rows: u64,
}

pub fn run(json: bool, table: &Table) -> ExitCode {
    session::run(json, |session| match table {
        Table::Export(args) => session.export(args),
    })
}

impl Session {
    fn export(&mut self, args: &Export) -> Result<ExitCode, ApiError> {
        if !args.table.starts_with("tab-") {
            return Err(usage(
                "invalid_table_id",
                format!("`{}` is not a table id", args.table),
                "a table id starts with `tab-`",
            ));
        }
        let format = args
            .format
            .or_else(|| named_format(&args.output))
            .ok_or_else(|| {
                usage(
                    "unknown_format",
                    format!("`{}` names no known format", args.output.display()),
                    "end the name in .csv or .parquet, or pass --format",
                )
            })?;
        // All of this before the download, which counts against the org's allowance.
        if !args.force && args.output.exists() {
            return Err(file_exists(&args.output));
        }
        let file = temporary_beside(&args.output).map_err(|e| unwritten(&args.output, &e))?;

        let client = self.signed_in(args.org.as_deref(), &args.host)?;
        let info =
            table::info(client, &args.table, &args.at).map_err(session::explain_rejection)?;
        let rows = table::stream(client, &args.table, &args.at)
            .map_err(session::explain_rejection)
            .and_then(|stream| {
                let format = match format {
                    ExportFormat::Csv => Format::Csv,
                    ExportFormat::Parquet => Format::Parquet,
                };
                mycorr_data::export(stream, file.as_file(), format, &info.columns)
            })
            .map_err(|e| match e.code.as_str() {
                // The server sends nothing at all, not even the columns.
                "incomplete_download" if info.active_rows == 0 => ApiError {
                    code: "empty_table".into(),
                    message: format!("`{}` has no rows to export", info.name),
                    hint: None,
                    class: ErrorClass::Other,
                    ..e
                },
                _ => e,
            })?;

        let saved = if args.force {
            file.persist(&args.output)
        } else {
            file.persist_noclobber(&args.output)
        };
        saved.map_err(|e| match e.error.kind() {
            io::ErrorKind::AlreadyExists => file_exists(&args.output),
            _ => unwritten(&args.output, &e.error),
        })?;
        let result = Exported {
            table_id: &args.table,
            name: info.name,
            path: args.output.display().to_string(),
            format,
            rows,
        };
        Ok(output::emit(self.json, &result, |r| {
            format!("Saved {} rows of {} to {}", r.rows, r.name, r.path)
        }))
    }
}

fn named_format(path: &Path) -> Option<ExportFormat> {
    ExportFormat::from_str(path.extension()?.to_str()?, true).ok()
}

/// A file that takes the place of `path` once it is complete.
fn temporary_beside(path: &Path) -> io::Result<NamedTempFile> {
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    let mut builder = tempfile::Builder::new();
    builder.prefix(".mycorr-");
    // Temporary files are private; this one ends up as an ordinary file.
    #[cfg(unix)]
    builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o666));
    builder.tempfile_in(dir)
}

fn file_exists(path: &Path) -> ApiError {
    usage(
        "file_exists",
        format!("`{}` already exists", path.display()),
        "pass --force to replace it",
    )
}

fn unwritten(path: &Path, e: &io::Error) -> ApiError {
    ApiError {
        status: None,
        code: "write_failed".into(),
        message: format!("`{}` could not be written: {e}", path.display()),
        hint: None,
        class: ErrorClass::Other,
    }
}

fn usage(code: &str, message: String, hint: &str) -> ApiError {
    ApiError {
        status: None,
        code: code.into(),
        message,
        hint: Some(hint.into()),
        class: ErrorClass::Usage,
    }
}
