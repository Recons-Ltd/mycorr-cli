use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::Read;

use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::{ApiError, ErrorClass};
use crate::http::Client;

/// What a table is called and how to read its stream, which names columns by
/// id and sends categories as codes.
#[derive(Debug, Clone, Deserialize)]
pub struct TableInfo {
    pub name: String,
    pub active_rows: u64,
    pub columns: HashMap<String, Column>,
    #[serde(default)]
    pub unique_keys: Vec<UniqueKey>,
}

/// Columns, by id, that no two rows share all the values of. A row with an
/// empty cell in one of them is not held to it.
#[derive(Debug, Clone, Deserialize)]
pub struct UniqueKey {
    pub columns: Vec<String>,
    /// The primary key, whose columns are never empty.
    #[serde(default)]
    pub primary: bool,
    /// Text is compared in lowercase.
    #[serde(default)]
    pub ignore_case: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Column {
    pub name: Option<String>,
    pub data_type: String,
    /// `None` when not categorical, or from a server older than the field.
    #[serde(default)]
    pub categories: Option<BTreeMap<u32, String>>,
    /// `None` from a server older than the field.
    #[serde(default)]
    pub is_nullable: Option<bool>,
}

/// # Errors
/// When the server refuses or cannot be reached.
pub fn info(client: &Client, table: &str, version: &str) -> Result<TableInfo, ApiError> {
    client.get_json(&path("/data/tableinfo", table, version))
}

/// The table's rows as an Arrow stream.
///
/// # Errors
/// When the server refuses or cannot be reached. A failure part-way is an
/// error from the reader.
pub fn stream(client: &Client, table: &str, version: &str) -> Result<impl Read + use<>, ApiError> {
    client.get_stream(&path("/data/table/stream", table, version))
}

/// `version` is a number, a checkpoint's name or `latest`.
fn path(door: &str, table: &str, version: &str) -> String {
    let by = if version.bytes().all(|b| b.is_ascii_digit()) {
        "version"
    } else {
        "version_alias"
    };
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("table_id", table)
        .append_pair(by, version)
        .append_pair("scope", "read")
        .finish();
    format!("{door}?{query}")
}

/// What an upload into a model is held to right now.
#[derive(Debug, Clone, Deserialize)]
pub struct UploadLimits {
    pub max_bytes: u64,
    /// `storage_quota` when the org's remaining storage sets the limit.
    #[serde(default)]
    pub limit_kind: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Created {
    pub table_id: String,
    /// The name as stored. `None` from a server older than the field.
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub warnings: Vec<Warning>,
}

/// A column whose values the server changed to store them.
#[derive(Debug, Clone, Deserialize)]
pub struct Warning {
    pub column_name: String,
    pub reason: String,
}

/// Asks whether an upload would be taken, sending and creating nothing.
///
/// # Errors
/// When the server refuses or cannot be reached.
pub fn check_upload(
    client: &Client,
    model: &str,
    name: &str,
    key: &[String],
) -> Result<UploadLimits, ApiError> {
    client.post_form(&upload_path(model, name, key, true), &[])
}

/// The server's failures that come with a promise that no table was made.
/// `create_failed` is not one: it is also said when a reply was lost inside.
const MADE_NO_TABLE: [&str; 5] = [
    "token_check_failed",
    "lookup_failed",
    "key_check_unavailable",
    "description_save_failed",
    "add_to_model_failed",
];

/// Creates a table in `model` from an uncompressed Arrow stream.
///
/// # Errors
/// When the server refuses. `outcome_unknown` means the table may exist, so
/// sending the file again could make a second one.
pub fn upload(
    client: &Client,
    model: &str,
    name: &str,
    key: &[String],
    stream: &File,
) -> Result<Created, ApiError> {
    client
        .post_file(
            &upload_path(model, name, key, false),
            "application/vnd.apache.arrow.stream",
            stream,
        )
        .map_err(|e| {
            if !is_unclear(&e) || MADE_NO_TABLE.contains(&e.code.as_str()) {
                return e;
            }
            ApiError {
                code: "outcome_unknown".into(),
                message: format!("the table may or may not have been created: {}", e.message),
                hint: Some("look for the table in the model before you import it again".into()),
                class: ErrorClass::Other,
                ..e
            }
        })
}

/// Whether a request that failed this way may have been carried out.
fn is_unclear(e: &ApiError) -> bool {
    matches!(e.code.as_str(), "network" | "unexpected_response")
        || e.status.is_some_and(|s| s >= 500)
}

/// Adds rows in one save: all of them or none. Each is `{"cells": {id: value}}`.
///
/// # Errors
/// When the server refuses. `outcome_unknown` means the rows may be in.
pub fn append(client: &Client, model: &str, table: &str, rows: &[Value]) -> Result<(), ApiError> {
    let operation = json!({ "op": "commit_rows", "add": rows });
    write(client, model, table, &operation).map_err(|e| match is_unclear(&e) {
        true => ApiError {
            code: "outcome_unknown".into(),
            class: ErrorClass::Other,
            ..e
        },
        false => e,
    })
}

/// Moves a table to the trash. One that is already there is refused.
///
/// # Errors
/// When the server refuses, cannot be reached or does not name the table back.
pub fn delete(client: &Client, model: &str, table: &str) -> Result<(), ApiError> {
    let operation = json!({ "op": "delete_table", "hard": false });
    write(client, model, table, &operation)
}

fn write(client: &Client, model: &str, table: &str, operation: &Value) -> Result<(), ApiError> {
    #[derive(Deserialize)]
    struct Written {
        table_id: String,
    }
    let written: Written = client.post_json(
        &format!("/server/api/model/{model}/write"),
        &json!({ "table": table, "operations": [operation] }),
    )?;
    if written.table_id == table {
        return Ok(());
    }
    Err(ApiError {
        status: None,
        code: "unexpected_response".into(),
        message: format!(
            "the server answered about `{}`, not `{table}`",
            written.table_id
        ),
        hint: Some("look at the table to see whether it changed".into()),
        class: ErrorClass::Other,
    })
}

fn upload_path(model: &str, name: &str, key: &[String], is_check: bool) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("name", name);
    if !key.is_empty() {
        query.append_pair("pk", &key.join(","));
    }
    if is_check {
        query.append_pair("dry_run", "true");
    }
    format!("/server/api/model/{model}/tables?{}", query.finish())
}
