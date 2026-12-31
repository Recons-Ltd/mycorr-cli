//! Drives `mycorr table upload` against a local server.
#![expect(clippy::unwrap_used, reason = "a panic is how a test helper fails")]

use std::fs::File;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_ipc::MetadataVersion;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::{FileWriter, IpcWriteOptions, StreamWriter};
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use tempfile::TempDir;
use test_server::{Request, Response, TestServer};

const LIMITS: &str = r#"{"model_id":"mod-0199a1b2-c3d4-7e5f-8a6b-000000000001","max_bytes":1000000,"limit_kind":"upload_size"}"#;
const CREATED: &str = r#"{"model_id":"mod-0199a1b2-c3d4-7e5f-8a6b-000000000001","table_id":"tab-9","description":null,"warnings":[
  {"column_name":"City","original_arrow_type":"Binary","normalized_arrow_type":"Utf8","reason":"converted to String"}]}"#;

fn batch(ids: Vec<Option<i64>>) -> RecordBatch {
    let cities: ArrayRef = Arc::new(StringArray::from_iter(
        ids.iter().map(|id| id.map(|i| format!("city {i}"))),
    ));
    let ids: ArrayRef = Arc::new(Int64Array::from(ids));
    RecordBatch::try_from_iter_with_nullable([("id", ids, true), ("City", cities, true)]).unwrap()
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
    fn new(check: Response, create: Response) -> Self {
        let server = TestServer::start(move |r| match is_check(r) {
            true => check.clone(),
            false => create.clone(),
        });
        let dir = tempfile::tempdir().unwrap();
        parquet(
            &dir.path().join("cities.parquet"),
            &batch(vec![Some(1), Some(2), Some(3)]),
        );
        Self { server, dir }
    }

    fn ready() -> Self {
        Self::new(Response::new(200, LIMITS), Response::new(201, CREATED))
    }

    fn upload(&self, args: &[&str]) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mycorr"));
        for (name, _) in std::env::vars().filter(|(n, _)| n.starts_with("MYCORR_")) {
            command.env_remove(name);
        }
        command
            .current_dir(self.dir.path())
            .args(["table", "upload", "--json"])
            .args(args)
            .env("MYCORR_HOST", self.server.url())
            .env("MYCORR_CONFIG_DIR", self.dir.path().join("config"))
            .env("MYCORR_CREDENTIALS", "file")
            .env("MYCORR_TOKEN", "SECRET-env")
            .output()
            .unwrap()
    }

    fn uploads(&self) -> Vec<Request> {
        let requests = self.server.requests().into_iter();
        requests.filter(|r| !is_check(r)).collect()
    }
}

fn is_check(r: &Request) -> bool {
    r.path.contains("dry_run=true")
}

fn error(out: &Output) -> Value {
    let text = String::from_utf8(out.stderr.clone()).unwrap();
    let line: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
    line["error"].clone()
}

fn received(request: &Request) -> Vec<RecordBatch> {
    let reader = StreamReader::try_new(&request.bytes[..], None).unwrap();
    reader.map(Result::unwrap).collect()
}

#[test]
fn a_parquet_file_becomes_a_table() {
    let s = Setup::ready();
    let out = s.upload(&[
        "cities.parquet",
        "--model",
        "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
        "--key",
        "id",
    ]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        (
            &value["table_id"],
            &value["model_id"],
            &value["name"],
            &value["rows"]
        ),
        (
            &json!("tab-9"),
            &json!("mod-0199a1b2-c3d4-7e5f-8a6b-000000000001"),
            &json!("cities"),
            &json!(3)
        )
    );
    assert_eq!(value["warnings"][0]["column"], "City");

    let requests = s.server.requests();
    assert_eq!(requests.len(), 2);
    assert!(is_check(&requests[0]) && requests[0].bytes.is_empty());
    for r in &requests {
        assert_eq!(r.method, "POST");
        assert_eq!(r.headers["authorization"], "Bearer SECRET-env");
        assert!(
            r.path
                .starts_with("/server/api/model/mod-0199a1b2-c3d4-7e5f-8a6b-000000000001/tables?name=cities&pk=id"),
            "{}",
            r.path
        );
    }
    assert_eq!(
        received(&requests[1]),
        [batch(vec![Some(1), Some(2), Some(3)])]
    );
}

#[test]
fn every_arrow_layout_is_read_whatever_the_file_is_called() {
    let s = Setup::ready();
    let rows = batch(vec![Some(1), Some(2)]);
    let file = File::create(s.dir.path().join("a.arrow")).unwrap();
    let mut w = FileWriter::try_new(file, &rows.schema()).unwrap();
    w.write(&rows).unwrap();
    w.finish().unwrap();
    let file = File::create(s.dir.path().join("b.data")).unwrap();
    let mut w = StreamWriter::try_new(file, &rows.schema()).unwrap();
    w.write(&rows).unwrap();
    w.finish().unwrap();
    // Streams from before Arrow 0.15 start with a length and no marker.
    let old = IpcWriteOptions::try_new(8, true, MetadataVersion::V4).unwrap();
    let file = File::create(s.dir.path().join("old.arrow")).unwrap();
    let mut w = StreamWriter::try_new_with_options(file, &rows.schema(), old).unwrap();
    w.write(&rows).unwrap();
    w.finish().unwrap();
    for name in ["a.arrow", "b.data", "old.arrow"] {
        let out = s.upload(&[
            name,
            "--model",
            "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
            "--name",
            "Big cities",
        ]);
        assert_eq!(out.status.code(), Some(0), "{name}: {out:?}");
    }
    for r in s.uploads() {
        assert!(r.path.contains("name=Big+cities"), "{}", r.path);
        assert_eq!(received(&r), std::slice::from_ref(&rows));
    }
}

#[test]
fn a_file_that_cannot_be_uploaded_is_refused_before_any_request() {
    let s = Setup::ready();
    std::fs::write(s.dir.path().join("a.csv"), "id,City\n1,Tunis\n").unwrap();
    std::fs::write(s.dir.path().join("short.arrow"), [8, 0, 0, 0, 1, 2]).unwrap();
    for (args, code) in [
        (
            vec![
                "a.csv",
                "--model",
                "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
            ],
            "unknown_format",
        ),
        (
            vec![
                "none.parquet",
                "--model",
                "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
            ],
            "unreadable_file",
        ),
        (
            vec![
                "cities.parquet",
                "--model",
                "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001",
            ],
            "invalid_model_id",
        ),
        (
            vec![
                "cities.parquet",
                "--model",
                "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001/../x",
            ],
            "invalid_model_id",
        ),
        (
            vec![
                "cities.parquet",
                "--model",
                "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
                "--key",
                "id,Town",
            ],
            "unknown_column",
        ),
        // The server drops the space, so it could key another column.
        (
            vec![
                "cities.parquet",
                "--model",
                "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
                "--key",
                " id",
            ],
            "invalid_key",
        ),
        (
            vec![
                "short.arrow",
                "--model",
                "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
            ],
            "unknown_format",
        ),
    ] {
        let out = s.upload(&args);
        assert_eq!(error(&out)["code"], code, "{args:?}");
        assert_eq!(out.status.code(), Some(2), "{args:?}");
    }
    assert!(s.server.requests().is_empty());
}

#[test]
fn a_key_that_repeats_or_is_empty_is_refused_before_the_upload() {
    let s = Setup::ready();
    for (ids, code) in [
        (vec![Some(1), Some(2), Some(1)], "key_not_unique"),
        (vec![Some(1), None], "key_has_blanks"),
    ] {
        parquet(&s.dir.path().join("bad.parquet"), &batch(ids));
        let out = s.upload(&[
            "bad.parquet",
            "--model",
            "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
            "--key",
            "id",
        ]);
        assert_eq!(error(&out)["code"], code);
        assert_eq!(out.status.code(), Some(6), "{out:?}");
        // Without a key, both are ordinary rows.
        let out = s.upload(&[
            "bad.parquet",
            "--model",
            "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
        ]);
        assert_eq!(out.status.code(), Some(0), "{out:?}");
    }
    assert_eq!(s.uploads().len(), 2);
}

#[test]
fn a_refused_check_sends_no_rows() {
    let refusal = r#"{"error":"insufficient_scope","error_description":"this token cannot write"}"#;
    let s = Setup::new(Response::new(403, refusal), Response::new(201, CREATED));
    let out = s.upload(&[
        "cities.parquet",
        "--model",
        "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
    ]);
    assert_eq!(out.status.code(), Some(4));
    assert!(error(&out)["hint"].as_str().unwrap().contains("write"));
    assert!(s.uploads().is_empty());
}

#[test]
fn a_file_over_the_limit_sends_no_rows() {
    for (kind, code) in [
        ("upload_size", "upload_too_large"),
        ("storage_quota", "storage_quota_exceeded"),
    ] {
        let limits = LIMITS
            .replace("1000000", "100")
            .replace("upload_size", kind);
        let s = Setup::new(Response::new(200, limits), Response::new(201, CREATED));
        let out = s.upload(&[
            "cities.parquet",
            "--model",
            "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
        ]);
        assert_eq!(out.status.code(), Some(7), "{out:?}");
        assert_eq!(error(&out)["code"], code);
        assert!(s.uploads().is_empty());
    }
}

/// A script retries exit 8, and a second upload would make a second table.
#[test]
fn a_failure_that_may_have_made_a_table_is_not_safe_to_retry() {
    for lost in [
        Response::new(201, CREATED).cut(),
        Response::new(504, "<html>timeout</html>"),
        Response::new(504, r#"{"error":"gateway_timeout"}"#),
        // Also what the server says when it lost touch part-way.
        Response::new(500, r#"{"error":"create_failed"}"#),
    ] {
        let s = Setup::new(Response::new(200, LIMITS), lost);
        let out = s.upload(&[
            "cities.parquet",
            "--model",
            "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
        ]);
        assert_eq!(error(&out)["code"], "outcome_unknown");
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert_eq!(s.uploads().len(), 1);
    }
}

#[test]
fn a_failure_that_made_no_table_is_safe_to_retry() {
    for code in ["lookup_failed", "add_to_model_failed"] {
        let failed = Response::new(503, json!({ "error": code }).to_string());
        let s = Setup::new(Response::new(200, LIMITS), failed);
        let out = s.upload(&[
            "cities.parquet",
            "--model",
            "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
        ]);
        assert_eq!(error(&out)["code"], code);
        assert_eq!(out.status.code(), Some(8));
    }
}

#[test]
fn the_servers_own_words_about_a_login_are_kept() {
    let why = "this token is not bound to an organization";
    let body = json!({"error": "org_bound_token_required", "error_description": why});
    let s = Setup::new(
        Response::new(401, body.to_string()),
        Response::new(201, CREATED),
    );
    let out = s.upload(&[
        "cities.parquet",
        "--model",
        "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
    ]);
    assert_eq!(error(&out)["message"], why);
    assert!(error(&out)["hint"].is_string());
    assert_eq!(out.status.code(), Some(3));
}
