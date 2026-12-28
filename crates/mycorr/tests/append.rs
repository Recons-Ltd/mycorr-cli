//! Drives `mycorr table append` against a local server.
#![expect(clippy::unwrap_used, reason = "a panic is how a test helper fails")]

use std::fs::File;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use tempfile::TempDir;
use test_server::{Request, Response, TestServer};

const TABLE: &str = "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001";
const MODEL: &str = "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001";
const SAVED: &str =
    r#"{"table_id":"tab-0199a1b2-c3d4-7e5f-8a6b-000000000001","version":7,"refs":{}}"#;

fn info(keys: &Value) -> String {
    json!({
        "name": "Cities",
        "active_rows": 5,
        "columns": {
            "col-0199a1b2-c3d4-7e5f-8a6b-000000000001": { "name": "id", "data_type": "Int64", "is_nullable": false },
            "col-0199a1b2-c3d4-7e5f-8a6b-000000000002": { "name": "City", "data_type": "String", "is_nullable": true },
            "col-0199a1b2-c3d4-7e5f-8a6b-000000000003": { "name": "Notes", "data_type": "String", "is_nullable": true },
        },
        "unique_keys": keys,
    })
    .to_string()
}

fn cities(ids: impl IntoIterator<Item = Option<i64>>, city: &str) -> RecordBatch {
    let ids: ArrayRef = Arc::new(Int64Array::from_iter(ids));
    let cities = ids
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .iter()
        .map(|id| id.filter(|id| *id != 2).map(|_| city));
    let cities: ArrayRef = Arc::new(StringArray::from_iter(cities));
    RecordBatch::try_from_iter_with_nullable([("id", ids, true), ("City", cities, true)]).unwrap()
}

fn parquet(path: &Path, batch: &RecordBatch) {
    let mut w = ArrowWriter::try_new(File::create(path).unwrap(), batch.schema(), None).unwrap();
    for at in (0..batch.num_rows()).step_by(1000) {
        w.write(&batch.slice(at, 1000.min(batch.num_rows() - at)))
            .unwrap();
        w.flush().unwrap();
    }
    w.close().unwrap();
}

struct Setup {
    server: TestServer,
    dir: TempDir,
}

impl Setup {
    /// `save` answers each write, given how many came before it.
    fn new(
        info: String,
        rows: &RecordBatch,
        save: impl Fn(usize) -> Response + Send + Sync + 'static,
    ) -> Self {
        Self::with_limit(info, rows, save, None)
    }

    fn with_limit(
        info: String,
        rows: &RecordBatch,
        save: impl Fn(usize) -> Response + Send + Sync + 'static,
        limit: Option<usize>,
    ) -> Self {
        let mut identity = json!({"scope":"write","token":{"expires_at": 2000000000}});
        if let Some(bytes) = limit {
            identity["max_write_body_bytes"] = json!(bytes);
        }
        let saves = AtomicUsize::new(0);
        let server = TestServer::start(move |r| match r.path.as_str() {
            "/server/api/whoami" => Response::new(200, identity.to_string()),
            path if path.starts_with("/data/tableinfo") => Response::new(200, info.clone()),
            _ => save(saves.fetch_add(1, Ordering::SeqCst)),
        });
        let dir = tempfile::tempdir().unwrap();
        parquet(&dir.path().join("cities.parquet"), rows);
        Self { server, dir }
    }

    fn keyed(rows: &RecordBatch, save: impl Fn(usize) -> Response + Send + Sync + 'static) -> Self {
        Self::new(
            info(
                &json!([{ "columns": ["col-0199a1b2-c3d4-7e5f-8a6b-000000000001"], "primary": true }]),
            ),
            rows,
            save,
        )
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

    fn saves(&self) -> Vec<Request> {
        let requests = self.server.requests().into_iter();
        requests.filter(|r| r.method == "POST").collect()
    }

    /// The ids sent, in order, over all saves.
    fn sent_ids(&self) -> Vec<i64> {
        self.saves().iter().flat_map(ids).collect()
    }
}

fn rows(save: &Request) -> Vec<Value> {
    let body: Value = serde_json::from_str(&save.body).unwrap();
    body["operations"][0]["add"].as_array().unwrap().clone()
}

fn ids(save: &Request) -> Vec<i64> {
    let id = |row: &Value| {
        row["cells"]["col-0199a1b2-c3d4-7e5f-8a6b-000000000001"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap()
    };
    rows(save).iter().map(id).collect()
}

fn error(out: &Output) -> Value {
    let text = String::from_utf8(out.stderr.clone()).unwrap();
    let line: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
    line["error"].clone()
}

fn saved(_: usize) -> Response {
    Response::new(200, SAVED)
}

/// About 5 MB as sent, so it takes several saves.
fn long_file() -> RecordBatch {
    cities((0..10_000).map(|i| Some(i + 10)), &"x".repeat(450))
}

#[test]
fn rows_are_added_by_column_name() {
    let s = Setup::keyed(&cities([Some(1), Some(2)], "Paris"), saved);
    let out = s.append(&[]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        value,
        json!({
            "table_id": TABLE, "model_id": MODEL, "name": "Cities", "dry_run": false,
            "rows": 2, "saves": 1, "not_in_file": ["Notes"],
        })
    );

    let saves = s.saves();
    assert_eq!(saves.len(), 1);
    assert_eq!(
        saves[0].path,
        format!("/server/api/model/{MODEL}/write"),
        "the write door"
    );
    assert_eq!(saves[0].headers["content-type"], "application/json");
    let body: Value = serde_json::from_str(&saves[0].body).unwrap();
    assert_eq!(
        body,
        json!({ "table": TABLE, "operations": [{ "op": "commit_rows", "add": [
            { "cells": { "col-0199a1b2-c3d4-7e5f-8a6b-000000000001": "1", "col-0199a1b2-c3d4-7e5f-8a6b-000000000002": "Paris" } },
            { "cells": { "col-0199a1b2-c3d4-7e5f-8a6b-000000000001": "2" } },
        ]}]})
    );
    assert_eq!(
        body.to_string().len(),
        saves[0].body.len(),
        "no space is spent on layout"
    );
}

#[test]
fn a_long_file_takes_few_saves_the_server_accepts_with_every_row_once() {
    let s = Setup::keyed(&long_file(), saved);
    let out = s.append(&[]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let sizes: Vec<_> = s.saves().iter().map(|r| r.body.len()).collect();
    assert_eq!(sizes.len(), 4, "{sizes:?}");
    assert!(sizes.iter().all(|s| *s < 1_600_000), "{sizes:?}");
    assert!(s.sent_ids().into_iter().eq(10..10_010));
}

#[test]
fn append_plans_against_the_host_limit_including_dry_runs() {
    for (mib, saves) in [(2, 4), (4, 2), (10, 1)] {
        let limit = mib * 1024 * 1024;
        let s = Setup::with_limit(info(&json!([])), &long_file(), saved, Some(limit));
        let dry = s.append(&["--dry-run"]);
        let summary: Value = serde_json::from_slice(&dry.stdout).unwrap();
        assert_eq!(summary["saves"], saves);
        assert!(s.saves().is_empty());
        let out = s.append(&[]);
        assert!(out.status.success(), "{out:?}");
        assert_eq!(s.saves().len(), saves);
        assert!(s.saves().iter().all(|r| r.body.len() <= limit));
        assert!(s.sent_ids().into_iter().eq(10..10_010));
    }
}

#[test]
fn a_roll_back_does_not_replay_a_refused_batch() {
    let s = Setup::with_limit(
        info(&json!([])),
        &long_file(),
        |i| {
            if i == 0 {
                saved(i)
            } else {
                Response::new(413, "too large")
            }
        },
        Some(4 * 1024 * 1024),
    );
    let out = s.append(&[]);
    assert_eq!(out.status.code(), Some(7), "{out:?}");
    let sent = s.saves();
    assert_eq!(sent.len(), 2);
    let resume = format!("--skip {}", ids(&sent[0]).len());
    assert!(error(&out).to_string().contains(&resume));
}

/// Older servers also cap their internal key check at 2 MiB.
#[test]
fn short_rows_leave_room_for_the_servers_key_check() {
    let column: ArrayRef = Arc::new(Int64Array::from_iter_values(100_000..160_000));
    let rows = RecordBatch::try_from_iter([("id", column)]).unwrap();
    let s = Setup::keyed(&rows, saved);
    let out = s.append(&[]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let most = s.saves().iter().map(|r| ids(r).len()).max().unwrap();
    assert!((10_000..18_000).contains(&most), "{most}");
}

#[test]
fn a_dry_run_sends_no_rows() {
    let s = Setup::keyed(&long_file(), saved);
    let out = s.append(&["--dry-run"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        (&value["dry_run"], &value["rows"], &value["saves"]),
        (&json!(true), &json!(10_000), &json!(4))
    );
    assert!(s.saves().is_empty());
}

/// Nothing may be half loaded for a reason the file showed from the start.
#[test]
fn what_the_file_shows_is_refused_before_any_row_is_sent() {
    let key = json!([{ "columns": ["col-0199a1b2-c3d4-7e5f-8a6b-000000000001"], "primary": true }]);
    let good = cities([Some(1), Some(3)], "Paris");
    let stray = RecordBatch::try_from_iter([
        ("id", good.column(0).clone()),
        ("Town", good.column(1).clone()),
    ])
    .unwrap();
    for (keys, rows, code) in [
        (key.clone(), &stray, "unknown_column"),
        (key, &cities([Some(1), None], "Paris"), "missing_value"),
        (
            json!([{ "columns": ["col-0199a1b2-c3d4-7e5f-8a6b-000000000003"], "primary":true }]),
            &good,
            "missing_value",
        ),
    ] {
        let s = Setup::new(info(&keys), rows, saved);
        let out = s.append(&[]);
        assert_eq!(error(&out)["code"], code, "{out:?}");
        assert!(s.saves().is_empty(), "{code}");
    }
}

/// A table whose rules the file has to meet, and one row that breaks one.
#[test]
fn a_rule_of_the_table_is_checked_before_any_row_is_sent() {
    let text = |name: &str, nullable: bool| json!({ "name": name, "data_type": "String", "is_nullable": nullable });
    let columns = json!({
        "col-id": { "name": "id", "data_type": "Int64", "is_nullable": true },
        "col-code": text("Code", true),
        "col-city": text("City", false),
        "col-kind": { "name": "Kind", "data_type": "Categorical", "is_nullable": true,
                      "categories": { "1": "Port", "2": "Capital" } },
    });
    let keys = json!([
        { "columns": ["col-id"], "primary": true },
        { "columns": ["col-code"], "primary": false, "ignore_case": true },
    ]);
    let info = json!({ "name": "T", "active_rows": 0, "columns": columns, "unique_keys": keys });
    let long = "x".repeat(1024 * 1024 + 1);
    let rows = |code: [Option<&str>; 2], city: Option<&str>, kind: &str| {
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        let codes: ArrayRef = Arc::new(StringArray::from(code.to_vec()));
        let cities: ArrayRef = Arc::new(StringArray::from(vec![Some("Oslo"), city]));
        let kinds: ArrayRef = Arc::new(StringArray::from(vec!["Port", kind]));
        [
            ("id", ids),
            ("Code", codes),
            ("City", cities),
            ("Kind", kinds),
        ]
    };
    let two = [Some("a"), Some("b")];
    let all = |columns: [(&str, ArrayRef); 4]| RecordBatch::try_from_iter(columns).unwrap();
    let without_city = rows(two, Some("Rome"), "Port").into_iter();
    let without_city =
        RecordBatch::try_from_iter(without_city.filter(|(name, _)| *name != "City")).unwrap();
    for (batch, code) in [
        (
            all(rows([Some("Foo"), Some("foo")], Some("Rome"), "Port")),
            "key_not_unique",
        ),
        (all(rows(two, None, "Port")), "missing_value"),
        (without_city, "missing_value"),
        (all(rows(two, Some(&long), "Port")), "cell_too_large"),
        (all(rows(two, Some("Rome"), "Village")), "unknown_category"),
    ] {
        let s = Setup::new(info.to_string(), &batch, saved);
        let out = s.append(&["--dry-run"]);
        assert_eq!(error(&out)["code"], code, "{out:?}");
    }
    // As the server has it, an empty cell keeps a row out of a key.
    let batch = all(rows([None, None], Some("Rome"), " Capital "));
    let mut schema = info;
    for _ in 0..2 {
        let s = Setup::new(schema.to_string(), &batch, saved);
        assert_eq!(s.append(&[]).status.code(), Some(0));
        schema["unique_keys"].as_array_mut().unwrap().reverse();
    }
}

#[test]
fn duplicates_are_kept_without_an_enforced_key() {
    let id = "col-0199a1b2-c3d4-7e5f-8a6b-000000000001";
    let notes = "col-0199a1b2-c3d4-7e5f-8a6b-000000000003";
    for keys in [
        json!([]),
        json!([{"columns":[id, "retired"], "primary":true}]),
        json!([{"columns":[id, notes]}]),
    ] {
        let s = Setup::new(info(&keys), &cities([Some(1); 3], "Paris"), saved);
        for args in [&["--dry-run"][..], &[]] {
            let out = s.append(args);
            assert!(out.status.success(), "{keys}: {out:?}");
            let report: Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(report["rows"], 3);
            assert!(report.get("duplicates_skipped").is_none());
        }
        assert_eq!(s.sent_ids(), [1, 1, 1]);
    }
}

#[test]
fn only_rows_with_a_complete_unique_key_are_deduplicated() {
    let keys = json!([{"columns":[
        "col-0199a1b2-c3d4-7e5f-8a6b-000000000001",
        "col-0199a1b2-c3d4-7e5f-8a6b-000000000002"
    ]}]);
    // City is null for id 2, so the composite key only applies to id 1.
    let batch = cities([1, 2, 1, 2].map(Some), "Paris");
    for (skip, expected) in [("0", vec![1, 2, 2]), ("2", vec![2])] {
        let s = Setup::new(info(&keys), &batch, saved);
        let out = s.append(&["--skip", skip]);
        assert!(out.status.success(), "{out:?}");
        let report: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["duplicates_skipped"], 1);
        assert_eq!(report["rows"], expected.len());
        assert_eq!(s.sent_ids(), expected);
    }
}

#[test]
fn any_complete_key_is_enough_to_deduplicate() {
    let schema = json!({
        "name": "T", "active_rows": 0,
        "columns": {"a": {"name":"a","data_type":"String"}, "b": {"name":"b","data_type":"String"}},
        "unique_keys": [{"columns":["a","retired"],"primary":true}, {"columns":["a"]}, {"columns":["b"]}],
    });
    let a: ArrayRef = Arc::new(StringArray::from(vec![Some("x"), None, Some("x"), None]));
    let b: ArrayRef = Arc::new(StringArray::from(vec![None, Some("y"), None, Some("y")]));
    let batch = RecordBatch::try_from_iter([("a", a), ("b", b)]).unwrap();
    let s = Setup::new(schema.to_string(), &batch, saved);
    let out = s.append(&[]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(rows(&s.saves()[0]).len(), 2);
}

#[test]
fn a_lost_reply_does_not_promise_that_retrying_is_safe() {
    let s = Setup::new(info(&json!([])), &cities([Some(1); 2], "Paris"), |_| {
        Response::new(500, "{}")
    });
    let e = error(&s.append(&[]));
    assert_eq!(e["code"], "outcome_unknown");
    let hint = e["hint"].as_str().unwrap();
    assert!(hint.contains("check the table"), "{hint}");
    assert!(!hint.contains("key refuses"), "{hint}");
    assert_eq!(s.sent_ids(), [1, 1]);
}

#[test]
fn equivalent_typed_keys_are_refused_before_the_first_save() {
    for (kind, first, second) in [
        ("Int64", "01", "1"),
        ("UInt64", "018446744073709551615", "18446744073709551615"),
        ("Decimal", "1.20", "12e-1"),
        (
            "UUID",
            "0199a1b2-c3d4-7e5f-8a6b-000000000001",
            "0199A1B2C3D47E5F8A6B000000000001",
        ),
        ("Date", "1970-01-02", "1"),
        (
            "Timestamp [s]",
            "2026-01-01T01:00:00+01:00",
            "2026-01-01T00:00:00Z",
        ),
        ("Timestamp [µs]", "1970-01-01T00:00:00.000001", "1"),
        ("Timestamp [ns]", "1970-01-01T00:00:00.000000001", "1"),
    ] {
        let schema = json!({
            "name": "T", "active_rows": 0,
            "columns": {"id": {"name":"id","data_type":kind}, "text":{"name":"text","data_type":"String"}},
            "unique_keys": [{"columns":["id"]}],
        });
        let ids: ArrayRef = Arc::new(StringArray::from(vec![first, second]));
        let text: ArrayRef = Arc::new(StringArray::from_iter_values([
            "x".repeat(800_000),
            "y".repeat(800_000),
        ]));
        let rows = RecordBatch::try_from_iter([("id", ids), ("text", text)]).unwrap();
        let s = Setup::new(schema.to_string(), &rows, saved);
        let out = s.append(&[]);
        assert_eq!(error(&out)["code"], "key_not_unique", "{kind}: {out:?}");
        assert!(s.saves().is_empty(), "{kind}");
    }
}

#[test]
fn a_bad_file_needs_no_server_request() {
    let s = Setup::keyed(&cities([Some(1)], "Paris"), saved);
    std::fs::write(s.dir.path().join("cities.parquet"), b"not a table").unwrap();
    assert_eq!(error(&s.append(&[]))["code"], "unknown_format");
    assert!(s.server.requests().is_empty());
}

#[test]
fn a_resume_with_only_duplicates_left_sends_nothing() {
    let s = Setup::keyed(&cities([Some(1); 3], "Paris"), saved);
    let out = s.append(&["--skip", "1"]);
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["rows"], 0);
    assert_eq!(report["saves"], 0);
    assert_eq!(report["duplicates_skipped"], 2);
    assert!(s.saves().is_empty());
}

#[test]
fn identical_rows_are_skipped_across_batches_and_resume_uses_file_positions() {
    let ids = (10..1010).chain([10, 11, 1010, 1010]).map(Some);
    let s = Setup::keyed(&cities(ids, "Paris"), saved);
    let preview = s.append(&["--dry-run"]);
    let report: Value = serde_json::from_slice(&preview.stdout).unwrap();
    assert_eq!(report["rows"], 1001);
    assert_eq!(report["duplicates_skipped"], 3);
    assert!(s.saves().is_empty());
    let out = s.append(&["--skip", "1000"]);
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["rows"], 1);
    assert_eq!(report["duplicates_skipped"], 3);
    assert_eq!(s.sent_ids(), [1010]);
}

#[test]
fn repeating_a_key_with_different_values_stops_the_upload() {
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 1, 1]));
    let cities: ArrayRef = Arc::new(StringArray::from(vec!["Paris", "Paris", "Oslo"]));
    let batch = RecordBatch::try_from_iter([("id", ids), ("City", cities)]).unwrap();
    let s = Setup::keyed(&batch, saved);
    assert_eq!(error(&s.append(&[]))["code"], "key_not_unique");
    assert!(s.saves().is_empty());
}

#[test]
fn a_retry_skips_source_rows_including_duplicates_in_the_first_save() {
    let batch = cities([1, 1, 3, 4].map(Some), &"x".repeat(600_000));
    let s = Setup::keyed(&batch, |before| match before {
        1 => Response::new(500, "{}"),
        _ => saved(before),
    });
    let preview: Value = serde_json::from_slice(&s.append(&["--dry-run"]).stdout).unwrap();
    assert_eq!(preview["saves"], 2);
    assert_eq!(preview["rows"], 3);
    let e = error(&s.append(&[]));
    assert!(e["hint"].as_str().unwrap().contains("--skip 3"), "{e}");
    assert_eq!(ids(&s.saves()[0]), [1, 3]);
    assert!(s.append(&["--skip", "3"]).status.success());
    assert_eq!(ids(&s.saves()[2]), [4]);
}

#[test]
fn a_bad_cell_in_a_later_save_prevents_every_write() {
    for (kind, good, bad) in [
        ("Int32", "1", "2147483648"),
        ("UInt64", "0", "-1"),
        ("Int64", "-1", "1.5"),
        ("Float32", "0.1", "12.3456789"),
        ("Float64", "1e6", "NaN"),
        ("Decimal", "1e-7", "1e38"),
        ("Boolean", " Correct ", "maybe"),
        ("UUID", "0199a1b2-c3d4-7e5f-8a6b-000000000001", "xyz"),
        ("Date", "2026-02-28", "not a date"),
        ("Timestamp [s]", "0", "not a time"),
        ("Duration", "1h30m", "10xyz"),
        ("JSON", r#"{"a":1}"#, "{"),
        ("List<String>", r#"["a"]"#, r#"["a", null]"#),
    ] {
        let schema = json!({
            "name":"T", "active_rows":0,
            "columns":{"id":{"name":"id","data_type":"Int64"},
                       "v":{"name":"Value","data_type":kind},
                       "s":{"name":"Notes","data_type":"String"}},
            "unique_keys":[{"columns":["id"]}],
        });
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2, 3]));
        let values: ArrayRef = Arc::new(StringArray::from(vec![good, good, bad]));
        let note = "x".repeat(800_000);
        let notes: ArrayRef = Arc::new(StringArray::from(vec![note.as_str(); 3]));
        let batch =
            RecordBatch::try_from_iter([("id", ids), ("Value", values), ("Notes", notes)]).unwrap();
        let s = Setup::new(schema.to_string(), &batch, saved);
        let out = s.append(&[]);
        assert!(!out.status.success(), "{kind}");
        let e = error(&out);
        assert_eq!(e["code"], "invalid_value", "{kind}: {e}");
        assert!(
            e["message"].as_str().unwrap().contains("row 3"),
            "{kind}: {e}"
        );
        assert!(s.saves().is_empty(), "{kind}");
    }
}

#[test]
fn a_required_list_cannot_be_cleared_by_text() {
    let schema = json!({
        "name":"T", "active_rows":0,
        "columns":{"id":{"name":"id","data_type":"Int64"},
                   "city":{"name":"City","data_type":"List<String>", "is_nullable":false}},
        "unique_keys":[{"columns":["id"]}],
    });
    let s = Setup::new(schema.to_string(), &cities([Some(1)], "[ ]"), saved);
    assert_eq!(error(&s.append(&[]))["code"], "missing_value");
    assert!(s.saves().is_empty());
}

#[test]
fn protected_cells_are_never_sent_as_plain_text() {
    for kind in ["Attachment", "Citation"] {
        let mut schema: Value = serde_json::from_str(&info(
            &json!([{"columns":["col-0199a1b2-c3d4-7e5f-8a6b-000000000001"]}]),
        ))
        .unwrap();
        schema["columns"]["col-0199a1b2-c3d4-7e5f-8a6b-000000000002"]["data_type"] = json!(kind);
        let s = Setup::new(schema.to_string(), &cities([Some(1)], "file"), saved);
        assert_eq!(error(&s.append(&["--dry-run"]))["code"], "unsupported_type");
        assert!(s.saves().is_empty());
    }
}

#[test]
fn a_null_in_a_category_list_is_refused_before_writing() {
    use arrow_array::builder::{ListBuilder, StringBuilder};
    let schema = json!({
        "name":"T", "active_rows":0,
        "columns":{"id":{"name":"id","data_type":"Int64"},
                   "city":{"name":"City","data_type":"Categorical","categories":{"1":"Paris"}}},
        "unique_keys":[{"columns":["id"]}],
    });
    let mut lists = ListBuilder::new(StringBuilder::new());
    lists.append_value([Some("Paris"), None]);
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let rows =
        RecordBatch::try_from_iter([("id", ids), ("City", Arc::new(lists.finish()))]).unwrap();
    let s = Setup::new(schema.to_string(), &rows, saved);
    let out = s.append(&[]);
    assert_eq!(error(&out)["code"], "unknown_category");
    assert!(s.saves().is_empty());
}

/// The server fills a category that is left out with the column's default.
#[test]
fn an_empty_category_is_sent_as_empty() {
    let columns = json!({
        "col-id": { "name": "id", "data_type": "Int64" },
        "col-kind": { "name": "City", "data_type": "Categorical", "categories": { "1": "Paris" } },
    });
    let keys = json!([{ "columns": ["col-id"], "primary": true }]);
    let info = json!({ "name": "T", "active_rows": 0, "columns": columns, "unique_keys": keys });
    let batch = cities([Some(1), Some(2)], "Paris");
    let s = Setup::new(info.to_string(), &batch, saved);
    assert_eq!(s.append(&[]).status.code(), Some(0));
    assert_eq!(
        rows(&s.saves()[0])[1]["cells"],
        json!({ "col-id": "2", "col-kind": null })
    );
}

/// What was checked is what is sent, whatever happens to the file meanwhile.
#[test]
fn a_file_replaced_during_the_load_does_not_change_it() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cities.parquet");
    let ids = (0..30_000).map(|i| Some(i + 10));
    parquet(&path, &cities(ids, &"x".repeat(150)));
    let key = info(
        &json!([{ "columns": ["col-0199a1b2-c3d4-7e5f-8a6b-000000000001"], "primary": true }]),
    );
    let saves = AtomicUsize::new(0);
    let target = path.clone();
    let server = TestServer::start(move |r| {
        if r.path == "/server/api/whoami" {
            return Response::new(
                200,
                r#"{"scope":"write","token":{"expires_at":2000000000}}"#,
            );
        }
        if r.path.starts_with("/data/tableinfo") {
            return Response::new(200, key.clone());
        }
        if saves.fetch_add(1, Ordering::SeqCst) == 0 {
            // Written over in place, which an open file would see.
            parquet(&target, &cities([Some(1)], "Oslo"));
        }
        Response::new(200, SAVED)
    });
    let s = Setup { server, dir };
    let out = s.append(&[]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    let sent: usize = s.saves().iter().map(|save| rows(save).len()).sum();
    assert_eq!((sent, &value["rows"]), (30_000, &json!(30_000)));
    assert_eq!(value["saves"], s.saves().len());
}

#[test]
fn a_load_that_stops_says_where_and_goes_on_from_there() {
    let refusal = json!({ "error": "unique_violation", "reason": "id 9 is taken" }).to_string();
    let s = Setup::keyed(&long_file(), move |before| match before {
        1 => Response::new(409, refusal.clone()),
        _ => Response::new(200, SAVED),
    });
    let out = s.append(&[]);
    assert_eq!(out.status.code(), Some(6), "{out:?}");
    assert_eq!(s.saves().len(), 2, "it stops at the refusal");
    let done = ids(&s.saves()[0]).len();
    let e = error(&out);
    let message = e["message"].as_str().unwrap();
    assert!(message.contains("id 9 is taken"), "{message}");
    let added = format!("rows 1 to {done} were added");
    assert!(message.contains(&added), "{message}");
    let skip = format!("--skip {done}");
    assert!(e["hint"].as_str().unwrap().contains(&skip), "{e}");

    let out = s.append(&["--skip", &done.to_string()]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["rows"], 10_000 - done);
    let after: Vec<_> = s.saves()[2..].iter().flat_map(ids).collect();
    assert!(after.into_iter().eq(10 + done as i64..10_010));
}

/// What a run learns that repeats a save nobody answered for. It cannot say
/// that the rows it left out are in.
#[test]
fn rows_that_are_already_in_can_be_gone_past() {
    let refusal = json!({ "error": "unique_violation", "reason": "id 9 is taken" }).to_string();
    let s = Setup::keyed(&long_file(), move |_| Response::new(409, refusal.clone()));
    let out = s.append(&["--skip", "9000"]);
    let e = error(&out);
    assert_eq!(e["message"], "id 9 is taken; no row was added");
    let hint = e["hint"].as_str().unwrap();
    assert!(hint.contains("all of rows 9001 to 10000"), "{hint}");
    assert!(hint.contains("--skip 10000"), "{hint}");
}

/// The rows may be in, and only the person can look.
#[test]
fn a_save_nobody_answered_for_is_not_sent_again() {
    for answer in [
        Response::new(200, SAVED).cut(),
        Response::new(500, r#"{"error":"write_failed","reason":"boom"}"#),
        Response::new(200, "{}"),
    ] {
        let s = Setup::keyed(&long_file(), move |before| match before {
            1 => answer.clone(),
            _ => Response::new(200, SAVED),
        });
        let out = s.append(&[]);
        let e = error(&out);
        assert_eq!(e["code"], "outcome_unknown", "{out:?}");
        assert_eq!(s.saves().len(), 2);
        let (first, second) = (ids(&s.saves()[0]).len(), ids(&s.saves()[1]).len());
        let unsure = format!("rows {} to {}", first + 1, first + second);
        assert!(e["message"].as_str().unwrap().contains(&unsure), "{e}");
        let skip = format!("--skip {first}");
        assert!(e["hint"].as_str().unwrap().contains(&skip), "{e}");
    }
}

#[test]
fn a_read_only_token_is_told_it_needs_write_access() {
    let s = Setup::keyed(&cities([Some(1)], "Paris"), |_| {
        Response::new(401, r#"{"error":"invalid_token"}"#)
    });
    let out = s.append(&[]);
    assert_eq!(out.status.code(), Some(3));
    let hint = error(&out)["hint"].clone();
    assert!(hint.as_str().unwrap().contains("write access"), "{hint}");
}

#[test]
fn a_skip_past_the_end_is_a_mistake() {
    let s = Setup::keyed(&cities([Some(1)], "Paris"), saved);
    let out = s.append(&["--skip", "2"]);
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    assert_eq!(error(&out)["code"], "skip_too_large");
    assert!(s.saves().is_empty());
}
