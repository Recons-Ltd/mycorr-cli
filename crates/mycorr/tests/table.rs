//! Drives `mycorr table` against a local server.
#![expect(clippy::unwrap_used, reason = "a panic is how a test helper fails")]

use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_ipc::writer::StreamWriter;
use serde_json::{Value, json};
use tempfile::TempDir;
use test_server::{Request, Response, TestServer};

const INFO: &str = r#"{"table_id":"tab-0199a1b2-c3d4-7e5f-8a6b-000000000001","name":"Cities","active_rows":2,
  "columns":{"col-1":{"name":"City","data_type":"String","is_nullable":true,"categories":null}}}"#;

fn rows() -> Vec<u8> {
    let ids: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let cities: ArrayRef = Arc::new(StringArray::from(vec!["Tunis", "Leeds"]));
    let batch = RecordBatch::try_from_iter([("_row_id", ids), ("col-1", cities)]).unwrap();
    let mut writer = StreamWriter::try_new(Vec::new(), &batch.schema()).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap()
}

struct Setup {
    server: TestServer,
    dir: TempDir,
}

impl Setup {
    /// A server whose stream door gives `stream`, and everything else its usual answer.
    fn new(stream: Response) -> Self {
        let server = TestServer::start(move |r| answer(r, &stream));
        let dir = tempfile::tempdir().unwrap();
        Self { server, dir }
    }

    fn file(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mycorr"));
        for (name, _) in std::env::vars().filter(|(n, _)| n.starts_with("MYCORR_")) {
            command.env_remove(name);
        }
        command
            .current_dir(self.dir.path())
            .args([
                "table",
                "export",
                "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001",
                "--json",
            ])
            .args(args)
            .env("MYCORR_HOST", self.server.url())
            .env("MYCORR_CONFIG_DIR", self.dir.path().join("config"))
            .env("MYCORR_CREDENTIALS", "file")
            .env("MYCORR_TOKEN", "SECRET-env");
        command
    }

    fn export(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    fn files(&self) -> Vec<String> {
        let entries = std::fs::read_dir(self.dir.path()).unwrap();
        entries
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect()
    }
}

fn answer(r: &Request, stream: &Response) -> Response {
    let origin = format!("http://{}", r.headers["host"]);
    match r.path.split('?').next().unwrap() {
        "/data/tableinfo" if r.path.contains("version_alias=empty") => Response::new(
            200,
            INFO.replace(r#""active_rows":2"#, r#""active_rows":0"#),
        ),
        "/data/tableinfo" => Response::new(200, INFO),
        "/data/table/stream" => stream.clone(),
        "/.well-known/oauth-authorization-server" => Response::new(
            200,
            json!({
                "issuer": origin,
                "authorization_endpoint": format!("{origin}/authorize"),
                "token_endpoint": format!("{origin}/token"),
                "registration_endpoint": format!("{origin}/register"),
                "revocation_endpoint": format!("{origin}/revoke"),
            })
            .to_string(),
        ),
        "/token" => Response::new(
            200,
            r#"{"access_token":"SECRET-new","refresh_token":"SECRET-r2","expires_in":3600,"scope":"mcp:access"}"#,
        ),
        _ => Response::new(404, r#"{"error":"not_found"}"#),
    }
}

fn error(out: &Output) -> Value {
    let text = String::from_utf8(out.stderr.clone()).unwrap();
    let line: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
    line["error"].clone()
}

#[test]
fn a_csv_export_writes_the_file_and_says_what_it_did() {
    let s = Setup::new(Response::new(200, rows()));
    let out = s.export(&["--output", "cities.csv"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(
        std::fs::read_to_string(s.file("cities.csv")).unwrap(),
        "City\nTunis\nLeeds\n"
    );
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        (&value["rows"], &value["name"], &value["format"]),
        (&json!(2), &json!("Cities"), &json!("csv"))
    );
    assert_eq!(s.files(), ["cities.csv"]);
    for request in s.server.requests() {
        assert_eq!(request.headers["authorization"], "Bearer SECRET-env");
        assert!(
            request.path.ends_with(
                "?table_id=tab-0199a1b2-c3d4-7e5f-8a6b-000000000001&version_alias=latest&scope=read"
            ),
            "{}",
            request.path
        );
    }
}

#[test]
fn an_export_can_name_its_columns_by_id() {
    let s = Setup::new(Response::new(200, rows()));
    let out = s.export(&["-o", "cities.csv", "--column-ids"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(
        std::fs::read_to_string(s.file("cities.csv")).unwrap(),
        "col-1\nTunis\nLeeds\n"
    );
}

#[test]
fn a_parquet_export_at_a_version_number() {
    let s = Setup::new(Response::new(200, rows()));
    let out = s.export(&["-o", "cities.PARQUET", "--at", "12"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert!(
        std::fs::read(s.file("cities.PARQUET"))
            .unwrap()
            .starts_with(b"PAR1")
    );
    assert!(s.server.requests()[1].path.contains("&version=12&"));
}

#[test]
fn a_dropped_connection_leaves_the_old_file_and_nothing_else() {
    let s = Setup::new(Response::new(200, rows()).cut());
    std::fs::write(s.file("cities.csv"), "old").unwrap();
    let out = s.export(&["-o", "cities.csv", "--force"]);
    assert_eq!(out.status.code(), Some(8), "{out:?}");
    assert_eq!(error(&out)["code"], "incomplete_download");
    assert_eq!(
        std::fs::read_to_string(s.file("cities.csv")).unwrap(),
        "old"
    );
    assert_eq!(s.files(), ["cities.csv"]);
}

#[test]
fn an_existing_file_is_kept_without_force_and_nothing_is_downloaded() {
    let s = Setup::new(Response::new(200, rows()));
    std::fs::write(s.file("cities.csv"), "old").unwrap();
    let out = s.export(&["-o", "cities.csv"]);
    assert_eq!(out.status.code(), Some(2));
    assert_eq!(error(&out)["code"], "file_exists");
    assert!(s.server.requests().is_empty());
    assert_eq!(
        s.export(&["-o", "cities.csv", "--force"]).status.code(),
        Some(0)
    );
    assert!(
        std::fs::read_to_string(s.file("cities.csv"))
            .unwrap()
            .contains("Tunis")
    );
}

#[test]
fn bad_arguments_are_refused_before_any_request() {
    let s = Setup::new(Response::new(200, rows()));
    for (args, code) in [
        (["-o", "cities.xlsx"], "unknown_format"),
        (["-o", "missing/cities.csv"], "write_failed"),
    ] {
        assert_eq!(error(&s.export(&args))["code"], code, "{args:?}");
    }
    let out = s
        .command(&["-o", "a.csv"])
        .args(["--at", ""])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2), "{out:?}");
    assert!(s.server.requests().is_empty());
}

#[test]
fn an_empty_answer_is_only_fine_for_an_empty_table() {
    let s = Setup::new(Response::new(200, ""));
    let out = s.export(&["-o", "cities.csv"]);
    // The table has rows, so an empty answer is a broken download.
    assert_eq!(error(&out)["code"], "incomplete_download");
    let out = s.export(&["-o", "cities.csv", "--at", "empty"]);
    assert_eq!(error(&out)["code"], "empty_table");
    assert!(s.files().is_empty());
}

#[test]
fn a_refusal_names_the_table_door_and_saves_nothing() {
    let refusal =
        r#"{"status":403,"error":"Forbidden: You do not have permission to access this table!"}"#;
    let s = Setup::new(Response::new(403, refusal));
    let out = s.export(&["-o", "cities.csv"]);
    assert_eq!(out.status.code(), Some(4));
    assert!(
        error(&out)["message"]
            .as_str()
            .unwrap()
            .contains("permission")
    );
    assert!(s.files().is_empty());
}

/// The first command to use a saved login, so the first to refresh one.
#[test]
fn a_saved_login_is_refreshed_and_used() {
    let s = Setup::new(Response::new(200, rows()));
    let config = s.file("config");
    std::fs::create_dir(&config).unwrap();
    let (host, key) = (s.server.url(), format!("{}/org-1", s.server.url()));
    let login = json!({"host": host, "client_id": "client-1", "org_id": "org-1", "org_name": "Acme",
        "email": null, "scope": "read", "expires_at": 1});
    let secret = json!({"access_token": "SECRET-old", "refresh_token": "SECRET-r1"});
    std::fs::write(
        config.join("profiles.json"),
        json!({"default": key, "profiles": {&key: login}}).to_string(),
    )
    .unwrap();
    std::fs::write(
        config.join("credentials.json"),
        json!({&key: secret}).to_string(),
    )
    .unwrap();
    for _ in 0..2 {
        let out = s
            .command(&["-o", "cities.csv", "--force"])
            .env_remove("MYCORR_TOKEN")
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(0), "{out:?}");
        assert!(!format!("{out:?}").contains("SECRET"));
    }
    let requests = s.server.requests();
    let refreshes: Vec<_> = requests.iter().filter(|r| r.path == "/token").collect();
    assert_eq!(refreshes.len(), 1);
    assert!(
        refreshes[0].body.contains("refresh_token=SECRET-r1"),
        "{}",
        refreshes[0].body
    );
    assert!(refreshes[0].body.contains("client_id=client-1"));
    for r in requests.iter().filter(|r| r.path.starts_with("/data/")) {
        assert_eq!(r.headers["authorization"], "Bearer SECRET-new");
    }
}

#[cfg(unix)]
#[test]
fn the_file_has_ordinary_permissions() {
    use std::os::unix::fs::PermissionsExt;
    let s = Setup::new(Response::new(200, rows()));
    s.export(&["-o", "cities.csv"]);
    std::fs::write(s.file("plain"), "").unwrap();
    let mode = |name| {
        let file = std::fs::metadata(s.file(name)).unwrap();
        file.permissions().mode()
    };
    assert_eq!(mode("cities.csv"), mode("plain"));
}
