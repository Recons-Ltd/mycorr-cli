//! Drives `mycorr table create` against a local server.
#![expect(clippy::unwrap_used, reason = "a panic is how a test helper fails")]

use std::io::Write;
use std::process::{Command, Output, Stdio};

use serde_json::{Value, json};
use test_server::{Request, Response, TestServer};

const MODEL: &str = "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001";
const TABLE: &str = "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001";
const TEMPLATE: &str = "tmpl-0199a1b2-c3d4-7e5f-8a6b-000000000001";
const SCHEMA: &str = r#"{"columns": [{"name": "id", "data_type": "i64"}, {"name": "city"}],
  "unique_keys": [{"columns": ["id"], "primary": true}]}"#;

fn created() -> Response {
    let refs = json!({"col0": "col-b", "col1": "col-a"});
    let body = json!({"table_id": TABLE, "version": 2, "refs": refs});
    Response::new(200, body.to_string())
}

/// Runs the command with `schema` on stdin.
fn create(server: &TestServer, args: &[&str], schema: &str) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mycorr"));
    for (name, _) in std::env::vars().filter(|(n, _)| n.starts_with("MYCORR_")) {
        command.env_remove(name);
    }
    let mut child = command
        .args(["table", "create", "--json"])
        .args(args)
        .env("MYCORR_HOST", server.url())
        .env("MYCORR_TOKEN", "SECRET-env")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // A command that is refused early never reads it.
    let _ = child.stdin.take().unwrap().write_all(schema.as_bytes());
    child.wait_with_output().unwrap()
}

fn error(out: &Output) -> Value {
    let line: Value = serde_json::from_slice(&out.stderr).unwrap();
    line["error"].clone()
}

fn body(request: &Request) -> Value {
    serde_json::from_str(&request.body).unwrap()
}

#[test]
fn a_schema_makes_a_table_and_names_its_columns_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("sites.json");
    std::fs::write(&file, SCHEMA).unwrap();
    for schema in [file.to_str().unwrap(), "-"] {
        let server = TestServer::start(|_| created());
        let args = ["Sites", "--model", MODEL, "--schema", schema];
        let out = create(&server, &args, SCHEMA);
        assert_eq!(out.status.code(), Some(0), "{out:?}");
        let value: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(
            value,
            json!({
                "table_id": TABLE,
                "model_id": MODEL,
                "name": "Sites",
                "columns": [{"id": "col-b", "name": "id"}, {"id": "col-a", "name": "city"}],
            })
        );

        let requests = server.requests();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].path, format!("/server/api/model/{MODEL}/write"));
        assert_eq!(
            body(&requests[0]),
            json!({"create": true, "name": "Sites", "operations": [
                {"op": "add_column", "ref": "col0", "name": "id", "type": "i64"},
                {"op": "add_column", "ref": "col1", "name": "city"},
                {"op": "set_unique_keys", "keys": [
                    {"columns": ["$col0"], "primary": true, "ignore_case": false}
                ]},
            ]})
        );
    }
}

fn with_template(r: &Request) -> Response {
    if r.method == "POST" {
        let refs = json!({"col0": "col-b"});
        return Response::new(200, json!({"table_id": TABLE, "refs": refs}).to_string());
    }
    let column = |name| json!({"name": name, "data_type": "String"});
    let columns = json!({"col-b": column("notes"), "col-a": column("amount")});
    let info = json!({"name": "Sites", "active_rows": 0, "columns": columns});
    Response::new(200, info.to_string())
}

#[test]
fn a_template_comes_first_and_its_columns_are_named_too() {
    let own = r#"{"columns": [{"name": "notes"}]}"#;
    let attach = json!({"op": "apply_template", "template_id": TEMPLATE});
    let add = json!({"op": "add_column", "ref": "col0", "name": "notes"});
    for (args, operations) in [
        (&[][..], json!([attach])),
        (&["--schema", "-"][..], json!([attach, add])),
    ] {
        let server = TestServer::start(with_template);
        let base = ["Sites", "--model", MODEL, "--template", TEMPLATE];
        let out = create(&server, &[&base, args].concat(), own);
        assert_eq!(out.status.code(), Some(0), "{out:?}");
        let value: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(
            value["columns"],
            json!([{"id": "col-a", "name": "amount"}, {"id": "col-b", "name": "notes"}])
        );
        let requests = server.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(body(&requests[0])["operations"], operations);
        assert!(requests[1].path.starts_with("/data/tableinfo?"));
    }
}

#[test]
fn a_request_that_cannot_work_is_refused_before_it_is_sent() {
    let server = TestServer::start(|_| created());
    let template = ["--template", TEMPLATE, "--schema", "-"];
    for (model, args, schema, code) in [
        (TABLE, &["--schema", "-"][..], SCHEMA, "invalid_model_id"),
        (MODEL, &[], SCHEMA, "usage"),
        (MODEL, &["--template", "Invoice"], "", "invalid_template_id"),
        (MODEL, &["--schema", "-"], "{}", "invalid_schema"),
        (MODEL, &["--schema", "-"], "{", "invalid_schema"),
        (MODEL, &template, SCHEMA, "invalid_schema"),
        (MODEL, &["--schema", "no/such.json"], "", "unreadable_file"),
    ] {
        let out = create(
            &server,
            &[&["Sites", "--model", model], args].concat(),
            schema,
        );
        assert_eq!(error(&out)["code"], code, "{args:?} {schema}");
        assert_eq!(out.status.code(), Some(2), "{args:?} {schema}");
    }
    assert!(server.requests().is_empty());
}

#[test]
fn a_lost_answer_does_not_say_that_nothing_was_made() {
    for answer in [
        Response::new(500, r#"{"error":"write_failed","reason":"lost"}"#),
        created().cut(),
        Response::new(200, "{}"),
    ] {
        let server = TestServer::start(move |_| answer.clone());
        let args = ["Sites", "--model", MODEL, "--schema", "-"];
        let out = create(&server, &args, SCHEMA);
        assert_eq!(error(&out)["code"], "outcome_unknown");
        assert_eq!(out.status.code(), Some(1));
        assert_eq!(server.requests().len(), 1);
    }
}

/// The id is all that keeps a script from making the table twice.
#[test]
fn a_table_whose_columns_cannot_be_read_is_still_named() {
    let server = TestServer::start(|r| match r.method.as_str() {
        "POST" => with_template(r),
        _ => Response::new(500, "{}"),
    });
    let args = ["Sites", "--model", MODEL, "--template", TEMPLATE];
    let out = create(&server, &args, "");
    let e = error(&out);
    assert_eq!(e["code"], "columns_unknown");
    assert!(e["message"].as_str().unwrap().contains(TABLE), "{e}");
    assert_eq!(out.status.code(), Some(1));
}

#[test]
fn a_schema_the_server_refuses_exits_2_with_its_reason() {
    let reason = "op 1: `categories` only apply to a categorical column";
    let refusal = json!({"error": "bad_request", "reason": reason}).to_string();
    let unread = "unknown column type `int65`";
    for (body, code, message) in [
        (refusal, "bad_request", reason),
        (
            format!("Json deserialize error: {unread}"),
            "http_400",
            unread,
        ),
    ] {
        let server = TestServer::start(move |_| Response::new(400, body.clone()));
        let args = ["Sites", "--model", MODEL, "--schema", "-"];
        let out = create(&server, &args, SCHEMA);
        let e = error(&out);
        assert_eq!((&e["code"], &e["message"]), (&json!(code), &json!(message)));
        assert_eq!(out.status.code(), Some(2), "{out:?}");
    }
}
