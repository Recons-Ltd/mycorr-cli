//! Drives `mycorr table update-template` against a local server.
#![expect(clippy::unwrap_used, reason = "a panic is how a test helper fails")]

use std::process::{Command, Output};

use serde_json::{Value, json};
use test_server::{Response, TestServer};

const MODEL: &str = "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001";
const TABLE: &str = "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001";
const TEMPLATE: &str = "tmpl-0199a1b2-c3d4-7e5f-8a6b-000000000001";

/// The answer about a table at v2 of a template at v5, with `more` over it.
fn preview(more: &Value) -> Value {
    let mut preview = json!({
        "table_id": TABLE, "version": 12,
        "template_id": TEMPLATE, "template_name": "Invoice", "applied": 2, "latest": 5,
        "lines": [{"mark": "added", "text": "Add Due (Date)"}],
        "refusal": null,
        "adds": [{"column_id": "col-due", "name": "Due"}],
        "drops": [], "cleared": [],
    });
    for (name, value) in more.as_object().unwrap() {
        preview[name] = value.clone();
    }
    preview
}

fn server(preview: &Value, write: Response) -> TestServer {
    let preview = preview.to_string();
    TestServer::start(move |r| match r.method.as_str() {
        "GET" => Response::new(200, preview.clone()),
        _ => write.clone(),
    })
}

fn written() -> Response {
    let body = json!({"table_id": TABLE, "version": 13, "refs": {}});
    Response::new(200, body.to_string())
}

fn update(server: &TestServer, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mycorr"));
    for (name, _) in std::env::vars().filter(|(n, _)| n.starts_with("MYCORR_")) {
        command.env_remove(name);
    }
    command
        .args(["table", "update-template", TABLE, "--model", MODEL])
        .args(args)
        .env("MYCORR_HOST", server.url())
        .env("MYCORR_TOKEN", "SECRET-env")
        .output()
        .unwrap()
}

fn error(out: &Output) -> Value {
    let line: Value = serde_json::from_slice(&out.stderr).unwrap();
    line["error"].clone()
}

fn writes(server: &TestServer) -> Vec<Value> {
    let requests = server.requests();
    let writes = requests.iter().filter(|r| r.method == "POST");
    writes
        .map(|r| serde_json::from_str(&r.body).unwrap())
        .collect()
}

#[test]
fn an_update_is_pinned_to_what_the_server_showed() {
    let server = server(&preview(&json!({})), written());
    let out = update(&server, &["--json"]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        value,
        json!({
            "table_id": TABLE, "model_id": MODEL,
            "template_id": TEMPLATE, "template_name": "Invoice",
            "dry_run": false, "from": 2, "to": 5,
            "changes": [{"mark": "added", "text": "Add Due (Date)"}],
            "new_columns": [{"id": "col-due", "name": "Due"}],
            "deleted_columns": [], "emptied": [],
        })
    );
    assert_eq!(
        server.requests()[0].path,
        format!("/server/api/model/{MODEL}/tables/{TABLE}/template")
    );
    assert_eq!(
        writes(&server),
        [json!({
            "table": TABLE,
            "expected_version": 12,
            "operations": [{"op": "apply_template", "template_id": TEMPLATE, "update_to": 5}],
        })]
    );
}

#[test]
fn values_are_deleted_only_when_that_is_allowed() {
    let lossy = [
        (
            json!({"drops": [{"column_id": "col-old", "name": "Old code"}]}),
            "Old code",
        ),
        (
            json!({"cleared": [{"column": "Status", "labels": ["Late"]}]}),
            "Status cells that say Late",
        ),
    ];
    for (more, named) in lossy {
        let server = server(&preview(&more), written());
        let out = update(&server, &["--json"]);
        let e = error(&out);
        assert_eq!(e["code"], "data_loss");
        assert!(e["message"].as_str().unwrap().contains(named), "{e}");
        assert_eq!(out.status.code(), Some(6));

        let out = update(&server, &["--dry-run"]);
        assert_eq!(out.status.code(), Some(0), "{out:?}");
        let text = String::from_utf8(out.stdout).unwrap();
        assert!(text.starts_with("Would update"), "{text}");
        assert!(text.contains(named), "{text}");
        assert!(writes(&server).is_empty());

        let out = update(&server, &["--allow-data-loss"]);
        assert_eq!(out.status.code(), Some(0), "{out:?}");
        assert_eq!(writes(&server).len(), 1);
    }
}

#[test]
fn nothing_is_written_when_there_is_nothing_to_update() {
    let same = json!({"applied": 5, "lines": [], "adds": []});
    let current = server(&preview(&same), written());
    let out = update(&current, &[]);
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    assert_eq!(out.stdout, b"Up to date with Invoice v5\n");
    assert!(writes(&current).is_empty());

    let refused = json!({"refusal": "the table has a key of its own"});
    let refused = server(&preview(&refused), written());
    let e = error(&update(&refused, &["--json"]));
    assert_eq!(e["code"], "update_refused");
    assert_eq!(e["message"], "the table has a key of its own");
    assert!(writes(&refused).is_empty());
}

#[test]
fn a_server_without_the_door_is_told_from_a_table_without_a_template() {
    for (body, code) in [
        ("", "template_updates_not_supported"),
        (
            r#"{"error":"no_template","error_description":"the table uses no template"}"#,
            "no_template",
        ),
    ] {
        let server = TestServer::start(move |_| Response::new(404, body));
        let out = update(&server, &["--json"]);
        assert_eq!(error(&out)["code"], code);
        assert_eq!(server.requests().len(), 1);
    }
}

#[test]
fn a_lost_answer_does_not_say_that_nothing_changed() {
    let server = server(&preview(&json!({})), written().cut());
    let out = update(&server, &["--json"]);
    assert_eq!(error(&out)["code"], "outcome_unknown");
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(writes(&server).len(), 1);
}
