use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::Read;
use std::thread;
use std::time::Duration;

use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::{ApiError, ErrorClass};
use crate::http::Client;
use crate::schema::{self, Schema};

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
            if MADE_NO_TABLE.contains(&e.code.as_str()) {
                return e;
            }
            maybe_created(e)
        })
}

/// Says so when a request that failed may have made its table.
fn maybe_created(e: ApiError) -> ApiError {
    if !is_unclear(&e) {
        return e;
    }
    ApiError {
        code: "outcome_unknown".into(),
        message: format!("the table may or may not have been created: {}", e.message),
        hint: Some("look for the table in the model before you try again".into()),
        class: ErrorClass::Other,
        ..e
    }
}

/// A table made without rows.
#[derive(Debug, Clone)]
pub struct Made {
    pub table_id: String,
    /// The id and name of each column of the schema, in its order. A
    /// template's own columns are not among them.
    pub columns: Vec<(String, String)>,
}

/// Creates a table without rows in `model`, from a schema, a template or both.
///
/// # Errors
/// When the server refuses. `outcome_unknown` means the table may exist, so
/// trying again could make a second one.
pub fn create(
    client: &Client,
    model: &str,
    name: &str,
    template: Option<&str>,
    schema: &Schema,
) -> Result<Made, ApiError> {
    #[derive(Deserialize)]
    struct Written {
        table_id: String,
        refs: HashMap<String, String>,
    }
    // First, since it takes the place of the column a new table starts with.
    let attach = template.map(|id| json!({ "op": "apply_template", "template_id": id }));
    let operations: Vec<_> = attach.into_iter().chain(schema.operations()).collect();
    let mut written: Written = client
        .post_json(
            &format!("/server/api/model/{model}/write"),
            &json!({ "create": true, "name": name, "operations": operations }),
        )
        .map_err(maybe_created)?;
    let columns = schema.names().enumerate().map(|(i, name)| {
        let id = written.refs.remove(&schema::alias(i));
        id.map(|id| (id, name.to_owned())).ok_or_else(|| ApiError {
            status: None,
            code: "unexpected_response".into(),
            message: format!(
                "the table `{}` was created, but the server did not name its column `{name}`",
                written.table_id
            ),
            hint: Some("do not create it again; look at the table".into()),
            class: ErrorClass::Other,
        })
    });
    let columns = columns.collect::<Result<_, _>>()?;
    Ok(Made {
        table_id: written.table_id,
        columns,
    })
}

/// Whether a request that failed this way may have been carried out.
fn is_unclear(e: &ApiError) -> bool {
    matches!(e.code.as_str(), "network" | "unexpected_response")
        || e.status.is_some_and(|s| s >= 500)
}

/// Rows for a table that exists. The server adds the rows of an `id` once,
/// however often they are sent, for 24 hours.
#[derive(Debug, Clone)]
pub struct Load {
    /// `load-` and a UUID.
    pub id: String,
    pub rows: u64,
    /// Of the whole stream, in hex.
    pub sha256: String,
}

/// Asks whether a load would be taken, sending and adding nothing.
///
/// # Errors
/// When the server refuses or cannot be reached.
pub fn check_load(client: &Client, model: &str, table: &str) -> Result<UploadLimits, ApiError> {
    let door = load_path(model, table);
    client.post_form(&format!("{door}?dry_run=true"), &[])
}

/// How long to wait before a load is sent again, and so how often.
const RESEND_AFTER: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(4)];

/// Adds the rows of an uncompressed Arrow stream in one save: all or none.
/// Returns the version that holds them.
///
/// `is_repeat` says that this load was sent before.
///
/// # Errors
/// When the server refuses. `outcome_unknown` means the rows may be in.
pub fn load(
    client: &Client,
    model: &str,
    table: &str,
    load: &Load,
    stream: &File,
    is_repeat: bool,
) -> Result<u64, ApiError> {
    #[derive(Deserialize)]
    struct Loaded {
        version: u64,
    }
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("load_id", &load.id)
        .append_pair("rows", &load.rows.to_string())
        .append_pair("sha256", &load.sha256)
        .finish();
    let door = format!("{}?{query}", load_path(model, table));
    let send = |is_repeat: bool| -> Result<Loaded, ApiError> {
        if is_repeat {
            // The server answers for rows that are in before it reads the body, and that
            // answer is lost while a large one is still being sent. So ask without one.
            match client.post_form(&door, &[]) {
                Err(e) if !matches!(&*e.code, "load_id_reused" | "load_outcome_unknown") => {}
                known => return known,
            }
        }
        client.post_file(&door, "application/vnd.apache.arrow.stream", stream)
    };
    let mut waits = RESEND_AFTER.iter();
    let mut answer = send(is_repeat);
    while let Err(e) = &answer {
        // Another save came between, or a column was added.
        let is_overtaken = matches!(&*e.code, "version_conflict" | "columns_not_stored");
        let Some(wait) = waits.next().filter(|_| is_overtaken || is_unclear(e)) else {
            break;
        };
        thread::sleep(*wait);
        answer = send(true);
    }
    answer.map(|loaded| loaded.version).map_err(|e| {
        if !is_unclear(&e) {
            return e;
        }
        ApiError {
            code: "outcome_unknown".into(),
            message: format!("the rows may or may not have been added: {}", e.message),
            hint: Some(format!(
                "run the same command with `--load-id {}` within 24 hours; it adds the rows only if they are not in",
                load.id
            )),
            class: ErrorClass::Other,
            ..e
        }
    })
}

fn load_path(model: &str, table: &str) -> String {
    format!("/server/api/model/{model}/tables/{table}/rows")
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
