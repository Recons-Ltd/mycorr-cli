//! Drives `mycorr table append` against a local server.
#![expect(clippy::unwrap_used, reason = "a panic is how a test helper fails")]

use std::fs::File;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_ipc::reader::StreamReader;
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use test_server::{Request, Response, TestServer};

const TABLE: &str = "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001";
const MODEL: &str = "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001";
const LOAD: &str = "load-0199a1b2-c3d4-7e5f-8a6b-000000000009";
const ID: &str = "col-0199a1b2-c3d4-7e5f-8a6b-000000000001";
const CITY: &str = "col-0199a1b2-c3d4-7e5f-8a6b-000000000002";
const NOTES: &str = "col-0199a1b2-c3d4-7e5f-8a6b-000000000003";

fn info() -> Value {
    json!({
        "name": "Cities",
        "active_rows": 5,
        "columns": {
            ID: { "name": "id", "data_type": "Int64" },
            CITY: { "name": "City", "data_type": "String" },
            // A second column of that name, which only an id tells apart.
            NOTES: { "name": "City", "data_type": "String" },
        },
    })
}

fn cities(names: [&str; 2], ids: impl IntoIterator<Item = i64>) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(ids));
    let cities: ArrayRef = Arc::new(StringArray::from(vec!["Paris"; ids.len()]));
    RecordBatch::try_from_iter(names.into_iter().zip([ids, cities])).unwrap()
}

fn parquet(path: &Path, batch: &RecordBatch) {
    let mut w = ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
    w.write(batch).unwrap();
    w.close().unwrap();
}

struct Setup {
    server: TestServer,
    dir: TempDir,
}

impl Setup {
    /// `load` answers the door, given how many requests came to it before.
    fn new(rows: &RecordBatch, load: impl Fn(usize) -> Response + Send + Sync + 'static) -> Self {
        let identity = json!({
            "scope": "write", "token": { "expires_at": 2000000000 }, "table_loads": true,
        });
        let limits = json!({ "max_bytes": 64 << 20, "limit_kind": "upload" });
        Self::with(rows, identity, limits, load)
    }

    fn with(
        rows: &RecordBatch,
        identity: Value,
        limits: Value,
        load: impl Fn(usize) -> Response + Send + Sync + 'static,
    ) -> Self {
        let loads = AtomicUsize::new(0);
        let server = TestServer::start(move |r| match r.path.as_str() {
            "/server/api/whoami" => Response::new(200, identity.to_string()),
            path if path.starts_with("/data/tableinfo") => Response::new(200, info().to_string()),
            path if path.ends_with("?dry_run=true") => Response::new(200, limits.to_string()),
            _ => load(loads.fetch_add(1, Ordering::SeqCst)),
        });
        let dir = tempfile::tempdir().unwrap();
        parquet(&dir.path().join("cities.parquet"), rows);
        Self { server, dir }
    }

    fn append(&self, args: &[&str]) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mycorr"));
        for (name, _) in std::env::vars().filter(|(n, _)| n.starts_with("MYCORR_")) {
            command.env_remove(name);
        }
        command
            .current_dir(self.dir.path())
            .args(["table", "append", "--json", TABLE, "cities.parquet"])
            .args(["--model", MODEL])
            .args(args)
            .env("MYCORR_HOST", self.server.url())
            .env("MYCORR_TOKEN", "SECRET-env")
            .output()
            .unwrap()
    }

    /// The requests that would add rows.
    fn loads(&self) -> Vec<Request> {
        let requests = self.server.requests().into_iter();
        requests.filter(|r| r.path.contains("load_id=")).collect()
    }
}

fn loaded(_: usize) -> Response {
    Response::new(200, json!({ "table_id": TABLE, "version": 7 }).to_string())
}

fn refusal(status: u16, code: &str) -> Response {
    let body = json!({ "error": code, "message": "because" });
    Response::new(status, body.to_string())
}

fn query(load: &Request, name: &str) -> String {
    let query = load.path.split_once('?').unwrap().1;
    let mut pairs = query.split('&').filter_map(|p| p.split_once('='));
    pairs.find(|(n, _)| *n == name).unwrap().1.to_owned()
}

fn output(out: &Output) -> Value {
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    serde_json::from_slice(&out.stdout).unwrap()
}

fn error(out: &Output) -> Value {
    let text = String::from_utf8(out.stderr.clone()).unwrap();
    let line: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
    line["error"].clone()
}

#[test]
fn rows_are_added_by_column_id_in_one_stream() {
    let s = Setup::new(&cities([ID, CITY], [1, 2]), loaded);
    let out = output(&s.append(&[]));
    let loads = s.loads();
    assert_eq!(loads.len(), 1);
    let sent = &loads[0];
    let id = query(sent, "load_id");
    assert_eq!(
        out,
        json!({
            "table_id": TABLE, "model_id": MODEL, "name": "Cities", "dry_run": false,
            "rows": 2, "load_id": id, "version": 7,
            "not_in_file": [{ "id": NOTES, "name": "City" }],
        })
    );

    let door = format!("/server/api/model/{MODEL}/tables/{TABLE}/rows?");
    assert!(sent.path.starts_with(&door), "{}", sent.path);
    assert_eq!(
        sent.headers["content-type"],
        "application/vnd.apache.arrow.stream"
    );
    assert_eq!(query(sent, "rows"), "2");
    let hash = Sha256::digest(&sent.bytes);
    let hash: String = hash.iter().map(|b| format!("{b:02x}")).collect();
    assert_eq!(query(sent, "sha256"), hash);

    let mut stream = StreamReader::try_new(&sent.bytes[..], None).unwrap();
    let batch = stream.next().unwrap().unwrap();
    assert!(stream.next().is_none());
    assert_eq!(batch.schema().field(0).name(), ID);
    assert_eq!(batch.schema().field(1).name(), CITY);
    assert_eq!(
        batch.column(0).as_primitive::<Int64Type>().values(),
        &[1, 2]
    );
    assert_eq!(batch.column(1).as_string::<i32>().value(0), "Paris");
}

/// `id` names one column and `City` two; neither is taken.
#[test]
fn a_column_name_is_refused_and_the_ids_are_shown() {
    let s = Setup::new(&cities(["id", CITY], [1]), loaded);
    let out = s.append(&[]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    let e = error(&out);
    assert_eq!(e["code"], "unknown_column");
    assert!(e["message"].as_str().unwrap().contains("`id`"), "{e}");
    let hint = e["hint"].as_str().unwrap();
    assert!(hint.contains("--column-ids"), "{hint}");
    let ids = format!("City = {CITY}, City = {NOTES}, id = {ID}");
    assert!(hint.ends_with(&ids), "{hint}");
    assert!(s.loads().is_empty());
}

#[test]
fn a_dry_run_checks_the_file_and_sends_no_rows() {
    let s = Setup::new(&cities([ID, CITY], [1, 2]), loaded);
    let out = output(&s.append(&["--dry-run"]));
    assert_eq!((&out["dry_run"], &out["rows"]), (&json!(true), &json!(2)));
    assert!(out.get("version").is_none());
    assert!(s.loads().is_empty());

    let s = Setup::new(&cities([ID, "Town"], [1]), loaded);
    assert_eq!(error(&s.append(&["--dry-run"]))["code"], "unknown_column");
}

#[test]
fn a_file_with_no_rows_adds_nothing() {
    let s = Setup::new(&cities([ID, CITY], []), loaded);
    assert_eq!(output(&s.append(&[]))["rows"], 0);
    assert!(s.loads().is_empty());
}

/// The server answers for rows that are in before it reads a body, so the
/// second request has none.
#[test]
fn a_lost_answer_is_asked_for_again_with_the_same_id() {
    for lost in [
        loaded(0).cut(),
        refusal(500, "load_failed"),
        refusal(409, "version_conflict"),
    ] {
        let s = Setup::new(&cities([ID, CITY], [1]), move |before| match before {
            0 => lost.clone(),
            _ => loaded(before),
        });
        assert_eq!(output(&s.append(&[]))["version"], 7);
        let loads = s.loads();
        assert_eq!(loads.len(), 2);
        assert_eq!(loads[0].path, loads[1].path);
        assert!(!loads[0].bytes.is_empty() && loads[1].bytes.is_empty());
    }
}

#[test]
fn rows_that_did_not_land_are_sent_again_whole() {
    let s = Setup::new(&cities([ID, CITY], [1]), |before| match before {
        0 => refusal(503, "lookup_failed"),
        1 => refusal(400, "bad_request"),
        _ => loaded(before),
    });
    output(&s.append(&[]));
    let loads = s.loads();
    assert_eq!(loads.len(), 3);
    assert_eq!(loads[0].bytes, loads[2].bytes);
    assert_eq!(loads[0].path, loads[2].path);
}

#[test]
fn a_load_nobody_answers_for_can_be_sent_again_later() {
    let s = Setup::new(&cities([ID, CITY], [1]), |_| refusal(500, "load_failed"));
    let e = error(&s.append(&[]));
    assert_eq!(e["code"], "outcome_unknown");
    let id = query(&s.loads()[0], "load_id");
    let again = format!("--load-id {id}");
    assert!(e["hint"].as_str().unwrap().contains(&again), "{e}");

    let s = Setup::new(&cities([ID, CITY], [1]), loaded);
    assert_eq!(output(&s.append(&["--load-id", LOAD]))["load_id"], LOAD);
    let loads = s.loads();
    assert_eq!(loads.len(), 1);
    assert!(loads[0].bytes.is_empty(), "it asks before it sends");
}

#[test]
fn a_refusal_is_passed_on_and_not_sent_again() {
    for (status, code, exit) in [
        (409, "unique_violation", 6),
        (422, "missing_value", 6),
        (423, "table_mid_commit", 1),
        (403, "app_table", 4),
    ] {
        let s = Setup::new(&cities([ID, CITY], [1]), move |_| refusal(status, code));
        let out = s.append(&[]);
        assert_eq!(out.status.code(), Some(exit), "{out:?}");
        assert_eq!(error(&out)["code"], code);
        assert_eq!(s.loads().len(), 1);
    }
    // Asked about first, and just as final.
    let s = Setup::new(&cities([ID, CITY], [1]), |_| refusal(409, "load_id_reused"));
    let out = s.append(&["--load-id", LOAD]);
    assert_eq!(error(&out)["code"], "load_id_reused");
    assert_eq!(s.loads().len(), 1);
}

#[test]
fn a_server_without_the_door_gets_no_file() {
    let old = json!({ "scope": "write", "token": { "expires_at": 2000000000 } });
    let s = Setup::with(&cities([ID, CITY], [1]), old, json!({}), loaded);
    assert_eq!(error(&s.append(&[]))["code"], "loads_not_enabled");
    assert_eq!(s.server.requests().len(), 1);
}

#[test]
fn a_file_over_the_limit_is_not_sent() {
    let identity = json!({
        "scope": "write", "token": { "expires_at": 2000000000 }, "table_loads": true,
    });
    for (kind, code) in [
        ("upload", "upload_too_large"),
        ("storage_quota", "storage_quota_exceeded"),
    ] {
        let limits = json!({ "max_bytes": 100, "limit_kind": kind });
        let s = Setup::with(&cities([ID, CITY], [1]), identity.clone(), limits, loaded);
        let out = s.append(&[]);
        assert_eq!(out.status.code(), Some(7), "{out:?}");
        assert_eq!(error(&out)["code"], code);
        assert!(s.loads().is_empty());
    }
}

#[test]
fn a_mistake_in_the_command_or_the_file_needs_no_server_request() {
    let s = Setup::new(&cities([ID, CITY], [1]), loaded);
    let out = s.append(&["--load-id", "mine"]);
    assert_eq!(error(&out)["code"], "invalid_load_id");
    std::fs::write(s.dir.path().join("cities.parquet"), b"not a table").unwrap();
    assert_eq!(error(&s.append(&[]))["code"], "unknown_format");
    assert!(s.server.requests().is_empty());
}
