use std::collections::{BTreeMap, HashMap};
use std::io::Read;

use serde::Deserialize;

use crate::error::ApiError;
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
