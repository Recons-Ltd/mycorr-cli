use std::io;
use std::path::Path;
use std::process::ExitCode;

use clap::ValueEnum;
use mycorr_api::error::{ApiError, ErrorClass};
use mycorr_api::table;
use mycorr_data::{Format, Import as TableFile};
use serde::Serialize;
use tempfile::NamedTempFile;

use crate::cli::{Delete, Export, ExportFormat, Import, Table};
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

#[derive(Serialize)]
struct Imported<'a> {
    table_id: String,
    model_id: &'a str,
    name: String,
    rows: u64,
    warnings: Vec<Changed>,
}

/// A column whose values were changed to store them.
#[derive(Serialize)]
struct Changed {
    column: String,
    reason: String,
}

#[derive(Serialize)]
struct Deleted<'a> {
    table_id: &'a str,
    model_id: &'a str,
}

pub fn run(json: bool, table: &Table) -> ExitCode {
    session::run(json, |session| match table {
        Table::Export(args) => session.export(args),
        Table::Import(args) => session.import(args),
        Table::Delete(args) => session.delete(args),
    })
}

impl Session {
    fn export(&mut self, args: &Export) -> Result<ExitCode, ApiError> {
        check_table_id(&args.table)?;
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

    fn import(&mut self, args: &Import) -> Result<ExitCode, ApiError> {
        check_model_id(&args.model)?;
        let name = args
            .name
            .clone()
            .or_else(|| Some(args.file.file_stem()?.to_string_lossy().into_owned()))
            .unwrap_or_default();
        let file = TableFile::open(&args.file, &args.key)?;

        let client = self.signed_in(args.org.as_deref(), &args.host)?;
        // A refused upload only learns why once it is all sent, so ask first.
        let limits = table::check_upload(client, &args.model, &name, &args.key)
            .map_err(session::explain_rejection)?;
        let mut stream = tempfile::tempfile().map_err(|e| ApiError {
            status: None,
            code: "write_failed".into(),
            message: format!("no temporary file could be made: {e}"),
            hint: None,
            class: ErrorClass::Other,
        })?;
        let rows = file
            .write_stream(&mut stream, limits.max_bytes)
            .map_err(|e| match e.code.as_str() {
                "upload_too_large" if limits.limit_kind == "storage_quota" => ApiError {
                    code: "storage_quota_exceeded".into(),
                    message: "the table is larger than the storage your org has left".into(),
                    hint: None,
                    ..e
                },
                _ => e,
            })?;
        let created = table::upload(client, &args.model, &name, &args.key, &stream)
            .map_err(session::explain_rejection)?;

        let changed = created.warnings.into_iter().map(|w| Changed {
            column: w.column_name,
            reason: w.reason,
        });
        let result = Imported {
            table_id: created.table_id,
            model_id: &args.model,
            name: created.name.unwrap_or(name),
            rows,
            warnings: changed.collect(),
        };
        Ok(output::emit(self.json, &result, |r| {
            let mut text = format!("Imported {} rows into {} ({})", r.rows, r.name, r.table_id);
            for w in &r.warnings {
                text.push_str(&format!("\nChanged column {}: {}", w.column, w.reason));
            }
            text
        }))
    }

    fn delete(&mut self, args: &Delete) -> Result<ExitCode, ApiError> {
        check_table_id(&args.table)?;
        check_model_id(&args.model)?;
        let client = self.signed_in(args.org.as_deref(), &args.host)?;
        table::delete(client, &args.model, &args.table).map_err(session::explain_refused_write)?;
        let result = Deleted {
            table_id: &args.table,
            model_id: &args.model,
        };
        Ok(output::emit(self.json, &result, |r| {
            format!(
                "Moved {} to the trash. It can be restored for 30 days",
                r.table_id
            )
        }))
    }
}

fn check_table_id(id: &str) -> Result<(), ApiError> {
    if is_id(id, "tab-") {
        return Ok(());
    }
    Err(usage(
        "invalid_table_id",
        format!("`{id}` is not a table id"),
        "a table id starts with `tab-`",
    ))
}

fn check_model_id(id: &str) -> Result<(), ApiError> {
    if is_id(id, "mod-") {
        return Ok(());
    }
    Err(usage(
        "invalid_model_id",
        format!("`{id}` is not a model id"),
        "a model id starts with `mod-`",
    ))
}

/// A prefix and a UUID. Ids become part of a request's path.
fn is_id(id: &str, prefix: &str) -> bool {
    let Some(uuid) = id.strip_prefix(prefix) else {
        return false;
    };
    let groups = uuid.split('-').map(|group| {
        let is_hex = group.bytes().all(|b| b.is_ascii_hexdigit());
        if is_hex { group.len() } else { 0 }
    });
    groups.eq([8, 4, 4, 4, 12])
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
