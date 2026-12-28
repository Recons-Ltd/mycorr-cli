use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::Read;

use serde::Deserialize;
use serde_json::json;

use crate::error::{ApiError, ErrorClass};
use crate::http::Client;

/// What a table is called and how to read its stream, which names columns by
/// id and sends categories as codes.
#[derive(Debug, Clone, Deserialize)]
pub struct TableInfo {
    pub name: String,
    pub active_rows: u64,
    pub columns: HashMap<String, Column>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Column {
    pub name: Option<String>,
    pub data_type: String,
    /// `None` when not categorical, or from a server older than the field.
    #[serde(default)]
    pub categories: Option<BTreeMap<u32, String>>,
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
            let code = e.code.as_str();
            let is_unclear = matches!(code, "network" | "unexpected_response")
                || e.status.is_some_and(|s| s >= 500) && !MADE_NO_TABLE.contains(&code);
            if !is_unclear {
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

/// Moves a table to the trash. One that is already there is refused.
///
/// # Errors
/// When the server refuses, cannot be reached or does not name the table back.
pub fn delete(client: &Client, model: &str, table: &str) -> Result<(), ApiError> {
    #[derive(Deserialize)]
    struct Written {
        table_id: String,
    }
    let written: Written = client.post_json(
        &format!("/server/api/model/{model}/write"),
        &json!({
            "table": table,
            "operations": [{ "op": "delete_table", "hard": false }],
        }),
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
        hint: Some("look in the model to see whether the table is still there".into()),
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
