//! Drives `mycorr table delete` against a local server.
#![expect(clippy::unwrap_used, reason = "a panic is how a test helper fails")]

use std::process::{Command, Output};

use serde_json::{Value, json};
use test_server::{Response, TestServer};

const DELETED: &str =
    r#"{"table_id":"tab-0199a1b2-c3d4-7e5f-8a6b-000000000001","version":7,"refs":{}}"#;

fn delete(server: &TestServer, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mycorr"));
    for (name, _) in std::env::vars().filter(|(n, _)| n.starts_with("MYCORR_")) {
        command.env_remove(name);
    }
    command
        .args(["table", "delete", "--json"])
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

#[test]
fn a_table_goes_to_the_trash_and_is_not_purged() {
    let server = TestServer::start(|_| Response::new(200, DELETED));
    let out = delete(
        &server,
        &[
            "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001",
            "--model",
            "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
        ],
    );
    assert_eq!(out.status.code(), Some(0), "{out:?}");
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        value,
        json!({"table_id": "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001", "model_id": "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001"})
    );

    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        (requests[0].method.as_str(), requests[0].path.as_str()),
        (
            "POST",
            "/server/api/model/mod-0199a1b2-c3d4-7e5f-8a6b-000000000001/write"
        )
    );
    assert_eq!(requests[0].headers["authorization"], "Bearer SECRET-env");
    let body: Value = serde_json::from_str(&requests[0].body).unwrap();
    assert_eq!(
        body,
        json!({"table": "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001", "operations": [{"op": "delete_table", "hard": false}]})
    );
}

#[test]
fn a_malformed_id_is_refused_before_any_request() {
    let server = TestServer::start(|_| Response::new(200, DELETED));
    let table = "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001";
    let model = "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001";
    for (table, model, code) in [
        ("Sales", model, "invalid_table_id"),
        ("tab-", model, "invalid_table_id"),
        (model, model, "invalid_table_id"),
        (table, "mod-", "invalid_model_id"),
        (table, table, "invalid_model_id"),
        (
            table,
            "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001/../x",
            "invalid_model_id",
        ),
    ] {
        let out = delete(&server, &[table, "--model", model]);
        assert_eq!(error(&out)["code"], code, "{table} {model}");
        assert_eq!(out.status.code(), Some(2), "{table} {model}");
    }
    assert!(server.requests().is_empty());
}

/// This door answers a read-only token as if it were not a token at all.
#[test]
fn a_read_only_token_is_told_it_needs_write_access() {
    let server = TestServer::start(|_| Response::new(401, r#"{"error":"invalid_token"}"#));
    let out = delete(
        &server,
        &[
            "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001",
            "--model",
            "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
        ],
    );
    assert_eq!(out.status.code(), Some(3));
    let hint = error(&out)["hint"].clone();
    assert!(hint.as_str().unwrap().contains("write access"), "{hint}");
}

#[test]
fn the_servers_reason_is_the_message() {
    let reason = "a user has uncommitted changes open on this table";
    let body = json!({"error": "table_mid_commit", "reason": reason}).to_string();
    let server = TestServer::start(move |_| Response::new(423, body.clone()));
    let out = delete(
        &server,
        &[
            "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001",
            "--model",
            "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
        ],
    );
    let e = error(&out);
    assert_eq!(
        (&e["code"], &e["message"]),
        (&json!("table_mid_commit"), &json!(reason))
    );
}

#[test]
fn a_success_that_does_not_name_the_table_is_not_believed() {
    let other = r#"{"table_id":"tab-0199a1b2-c3d4-7e5f-8a6b-000000000002","version":7}"#;
    for (status, body) in [(204, ""), (200, "{}"), (200, other)] {
        let server = TestServer::start(move |_| Response::new(status, body));
        let out = delete(
            &server,
            &[
                "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001",
                "--model",
                "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
            ],
        );
        assert_eq!(error(&out)["code"], "unexpected_response", "{body}");
        assert_eq!(out.status.code(), Some(1), "{body}");
    }
}

/// The same code as a read-only token, for another reason.
#[test]
fn the_servers_own_words_about_a_login_are_kept() {
    let why = "workspace_required: mint an organization-bound token";
    let body = json!({"error": "invalid_token", "error_description": why}).to_string();
    let server = TestServer::start(move |_| Response::new(401, body.clone()));
    let out = delete(
        &server,
        &[
            "tab-0199a1b2-c3d4-7e5f-8a6b-000000000001",
            "--model",
            "mod-0199a1b2-c3d4-7e5f-8a6b-000000000001",
        ],
    );
    let e = error(&out);
    assert_eq!(e["message"], why);
    assert!(!e["hint"].as_str().unwrap().contains("write access"), "{e}");
}
