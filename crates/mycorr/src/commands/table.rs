use std::collections::HashMap;
use std::fs::File;
use std::io::{self, Read};
use std::path::Path;
use std::process::ExitCode;

use clap::ValueEnum;
use mycorr_api::error::{ApiError, ErrorClass};
use mycorr_api::schema::Schema;
use mycorr_api::table;
use mycorr_data::{Append as Rows, Format, Header, Upload as TableFile};
use serde::Serialize;
use tempfile::NamedTempFile;

use crate::cli::{Append, Create, Delete, Export, ExportFormat, Table, UpdateTemplate, Upload};
use crate::commands::session::{self, Session};
use crate::output;

#[derive(Serialize)]
struct Created<'a> {
    table_id: String,
    model_id: &'a str,
    name: &'a str,
    /// In the schema's order. By name when a template gave some of them.
    columns: Vec<ColumnName>,
}

#[derive(Serialize)]
struct Exported<'a> {
    table_id: &'a str,
    name: String,
    path: String,
    format: ExportFormat,
    rows: u64,
}

#[derive(Serialize)]
struct Uploaded<'a> {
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
struct Appended<'a> {
    table_id: &'a str,
    model_id: &'a str,
    name: String,
    dry_run: bool,
    rows: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    load_id: Option<String>,
    /// The version of the table that holds the rows.
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<u64>,
    /// The table's columns that the file does not have.
    not_in_file: Vec<ColumnName>,
}

#[derive(Serialize)]
struct ColumnName {
    id: String,
    name: Option<String>,
}

#[derive(Serialize)]
struct Updated<'a> {
    table_id: &'a str,
    model_id: &'a str,
    template_id: String,
    template_name: String,
    dry_run: bool,
    /// The template's versions. The same when the table was up to date.
    from: u64,
    to: u64,
    changes: Vec<table::ChangeLine>,
    new_columns: Vec<ColumnName>,
    /// Columns that leave the table with their values.
    deleted_columns: Vec<ColumnName>,
    /// Columns whose cells with these categories are emptied.
    emptied: Vec<table::ClearedCells>,
}

#[derive(Serialize)]
struct Deleted<'a> {
    table_id: &'a str,
    model_id: &'a str,
}

pub fn run(json: bool, table: &Table) -> ExitCode {
    session::run(json, |session| match table {
        Table::Create(args) => session.create(args),
        Table::Export(args) => session.export(args),
        Table::Upload(args) => session.upload(args),
        Table::Append(args) => session.append(args),
        Table::UpdateTemplate(args) => session.update_template(args),
        Table::Delete(args) => session.delete(args),
    })
}

impl Session {
    fn create(&mut self, args: &Create) -> Result<ExitCode, ApiError> {
        check_model_id(&args.model)?;
        let template = args.template.as_deref();
        if let Some(id) = template.filter(|id| !is_id(id, "tmpl-")) {
            return Err(usage(
                "invalid_template_id",
                format!("`{id}` is not a template id"),
                "a template id starts with `tmpl-`",
            ));
        }
        let schema = match &args.schema {
            Some(path) => Schema::parse(&read_input(path)?)?,
            None => Schema::default(),
        };
        if template.is_none() && !schema.has_columns() {
            return Err(usage(
                "invalid_schema",
                "the schema has no columns".into(),
                "give the table at least one column",
            ));
        }
        if template.is_some() && schema.has_rules() {
            return Err(usage(
                "invalid_schema",
                "a table made from a template takes its keys and checks from it".into(),
                "remove `unique_keys` and `checks` from the schema",
            ));
        }

        let client = self.signed_in(args.org.as_deref(), &args.host)?;
        let made = table::create(client, &args.model, &args.name, template, &schema)
            .map_err(session::explain_refused_write)?;
        // The server does not name the columns that a template gave.
        let columns = if template.is_some() {
            let info = table::info(client, &made.table_id, "latest").map_err(|e| ApiError {
                code: "columns_unknown".into(),
                message: format!(
                    "the table `{}` was created, but its columns could not be read: {}",
                    made.table_id, e.message
                ),
                hint: Some("do not create it again; look at the table".into()),
                class: ErrorClass::Other,
                ..e
            })?;
            by_name(info.columns)
        } else {
            let columns = made.columns.into_iter();
            let named = columns.map(|(id, name)| ColumnName {
                id,
                name: Some(name),
            });
            named.collect()
        };
        let result = Created {
            table_id: made.table_id,
            model_id: &args.model,
            name: args.name.trim(),
            columns,
        };
        Ok(output::emit(self.json, &result, |r| {
            let mut text = format!("Created {} ({})", r.name, r.table_id);
            for c in &r.columns {
                text.push_str(&format!("\n{}  {}", c.id, c.name.as_deref().unwrap_or("")));
            }
            text
        }))
    }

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
                let header = if args.column_ids {
                    Header::Ids
                } else {
                    Header::Names
                };
                mycorr_data::export(stream, file.as_file(), format, header, &info.columns)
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

    fn upload(&mut self, args: &Upload) -> Result<ExitCode, ApiError> {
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
        let mut stream = temporary_stream()?;
        let rows = file
            .write_stream(&mut stream, limits.max_bytes)
            .map_err(|e| explain_limit(e, &limits))?;
        let created = table::upload(client, &args.model, &name, &args.key, &stream)
            .map_err(session::explain_rejection)?;

        let changed = created.warnings.into_iter().map(|w| Changed {
            column: w.column_name,
            reason: w.reason,
        });
        let result = Uploaded {
            table_id: created.table_id,
            model_id: &args.model,
            name: created.name.unwrap_or(name),
            rows,
            warnings: changed.collect(),
        };
        Ok(output::emit(self.json, &result, |r| {
            let mut text = format!("Uploaded {} rows into {} ({})", r.rows, r.name, r.table_id);
            for w in &r.warnings {
                text.push_str(&format!("\nChanged column {}: {}", w.column, w.reason));
            }
            text
        }))
    }

    fn append(&mut self, args: &Append) -> Result<ExitCode, ApiError> {
        check_table_id(&args.table)?;
        check_model_id(&args.model)?;
        if let Some(id) = args.load_id.as_ref().filter(|id| !is_id(id, "load-")) {
            return Err(usage(
                "invalid_load_id",
                format!("`{id}` is not a load id"),
                "a load id is `load-` and a UUID",
            ));
        }
        let file = Rows::open(&args.file)?;
        let in_file = file.columns();

        let client = self.signed_in(args.org.as_deref(), &args.host)?;
        let host = mycorr_api::whoami::fetch(client).map_err(session::explain_rejection)?;
        if !host.table_loads {
            return Err(ApiError {
                status: None,
                code: "loads_not_enabled".into(),
                message: "this Mycorr server does not take files into existing tables yet".into(),
                hint: None,
                class: ErrorClass::Other,
            });
        }
        let info =
            table::info(client, &args.table, "latest").map_err(session::explain_rejection)?;
        let limits = table::check_load(client, &args.model, &args.table)
            .map_err(session::explain_rejection)?;
        let stream = temporary_stream()?;
        let written = file
            .write_stream(&info, &stream, limits.max_bytes)
            .map_err(|e| explain_limit(e, &limits))?;
        let load = table::Load {
            id: args
                .load_id
                .clone()
                .unwrap_or_else(|| format!("load-{}", uuid::Uuid::new_v4())),
            rows: written.rows,
            sha256: written.sha256,
        };
        let version = if args.dry_run || load.rows == 0 {
            None
        } else {
            let is_repeat = args.load_id.is_some();
            let version = table::load(client, &args.model, &args.table, &load, &stream, is_repeat);
            Some(version.map_err(session::explain_rejection)?)
        };

        let mut not_in_file = by_name(info.columns);
        not_in_file.retain(|c| !in_file.contains(&c.id));
        let result = Appended {
            table_id: &args.table,
            model_id: &args.model,
            name: info.name,
            dry_run: args.dry_run,
            rows: load.rows,
            load_id: version.map(|_| load.id),
            version,
            not_in_file,
        };
        Ok(output::emit(self.json, &result, |r| {
            let verb = if r.dry_run { "Would add" } else { "Added" };
            let mut text = format!("{verb} {} rows to {}", r.rows, r.name);
            if !r.not_in_file.is_empty() {
                let names = r.not_in_file.iter();
                let names: Vec<_> = names
                    .map(|m| m.name.as_ref().unwrap_or(&m.id).as_str())
                    .collect();
                text.push_str(&format!("\nNot in the file: {}", names.join(", ")));
            }
            text
        }))
    }

    fn update_template(&mut self, args: &UpdateTemplate) -> Result<ExitCode, ApiError> {
        check_table_id(&args.table)?;
        check_model_id(&args.model)?;
        let client = self.signed_in(args.org.as_deref(), &args.host)?;
        let update = table::template_update(client, &args.model, &args.table)
            .map_err(session::explain_rejection)?;
        let losses = losses(&update);
        if update.applied != update.latest {
            if let Some(why) = update.refusal {
                return Err(ApiError {
                    status: None,
                    code: "update_refused".into(),
                    message: why,
                    hint: None,
                    class: ErrorClass::Conflict,
                });
            }
            if !losses.is_empty() && !args.dry_run && !args.allow_data_loss {
                return Err(ApiError {
                    status: None,
                    code: "data_loss".into(),
                    message: format!("this update {}", losses.join(" and ")),
                    hint: Some(
                        "see every change with --dry-run, or pass --allow-data-loss to update"
                            .into(),
                    ),
                    class: ErrorClass::Conflict,
                });
            }
            if !args.dry_run {
                table::apply_template_update(client, &args.model, &args.table, &update)
                    .map_err(session::explain_refused_write)?;
            }
        }
        let columns = |columns: Vec<table::TemplateColumn>| {
            let named = columns.into_iter().map(|c| ColumnName {
                id: c.column_id,
                name: Some(c.name),
            });
            named.collect()
        };
        let result = Updated {
            table_id: &args.table,
            model_id: &args.model,
            template_id: update.template_id,
            template_name: update.template_name,
            dry_run: args.dry_run,
            from: update.applied,
            to: update.latest,
            changes: update.lines,
            new_columns: columns(update.adds),
            deleted_columns: columns(update.drops),
            emptied: update.cleared,
        };
        Ok(output::emit(self.json, &result, |r| {
            if r.from == r.to {
                return format!("Up to date with {} v{}", r.template_name, r.to);
            }
            let verb = if r.dry_run { "Would update" } else { "Updated" };
            let mut text = format!(
                "{verb} {} from {} v{} to v{}",
                r.table_id, r.template_name, r.from, r.to
            );
            for change in &r.changes {
                let mark = match change.mark.as_str() {
                    "added" => '+',
                    "removed" => '-',
                    _ => '~',
                };
                text.push_str(&format!("\n{mark} {}", change.text));
            }
            if r.dry_run && !losses.is_empty() {
                text.push_str(&format!(
                    "\nThis {}. It needs --allow-data-loss",
                    losses.join(" and ")
                ));
            }
            for c in &r.new_columns {
                let name = c.name.as_deref().unwrap_or("");
                text.push_str(&format!("\nNew column {}  {name}", c.id));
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

/// The values an update deletes, each as the end of a sentence about it.
fn losses(update: &table::TemplateUpdate) -> Vec<String> {
    let mut losses = Vec::new();
    if !update.drops.is_empty() {
        let names: Vec<_> = update.drops.iter().map(|c| c.name.as_str()).collect();
        losses.push(format!(
            "deletes these columns with their values: {}",
            names.join(", ")
        ));
    }
    for c in &update.cleared {
        losses.push(format!(
            "empties the {} cells that say {}",
            c.column,
            c.labels.join(", ")
        ));
    }
    losses
}

fn by_name(columns: HashMap<String, table::Column>) -> Vec<ColumnName> {
    let columns = columns.into_iter();
    let mut columns: Vec<_> = columns
        .map(|(id, column)| ColumnName {
            id,
            name: column.name,
        })
        .collect();
    columns.sort_unstable_by(|a, b| (&a.name, &a.id).cmp(&(&b.name, &b.id)));
    columns
}

/// The whole file, or stdin for `-`.
fn read_input(path: &Path) -> Result<Vec<u8>, ApiError> {
    let read = if path == Path::new("-") {
        let mut bytes = Vec::new();
        io::stdin().read_to_end(&mut bytes).map(|_| bytes)
    } else {
        std::fs::read(path)
    };
    read.map_err(|e| ApiError {
        status: None,
        code: "unreadable_file".into(),
        message: format!("`{}` could not be read: {e}", path.display()),
        hint: None,
        class: ErrorClass::Usage,
    })
}

/// Private, and gone once it is closed.
fn temporary_stream() -> Result<File, ApiError> {
    tempfile::tempfile().map_err(|e| ApiError {
        status: None,
        code: "write_failed".into(),
        message: format!("no temporary file could be made: {e}"),
        hint: None,
        class: ErrorClass::Other,
    })
}

/// Names the org's storage when that is what set the limit.
fn explain_limit(e: ApiError, limits: &table::UploadLimits) -> ApiError {
    if e.code != "upload_too_large" || limits.limit_kind != "storage_quota" {
        return e;
    }
    ApiError {
        code: "storage_quota_exceeded".into(),
        message: "the table is larger than the storage your org has left".into(),
        hint: None,
        ..e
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
