use std::process::{Command, Output};

use serde_json::Value;

const VERSION: &str = env!("CARGO_PKG_VERSION");

fn mycorr(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_mycorr"))
        .args(args)
        .output()
        .expect("the test build produces the binary")
}

#[test]
fn version_prints_the_cli_version() {
    let out = mycorr(&["version"]);
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(
        String::from_utf8(out.stdout).unwrap(),
        format!("mycorr {VERSION}\n")
    );
    assert!(out.stderr.is_empty());
}

#[test]
fn version_json_is_one_object_with_cli_version() {
    let out = mycorr(&["version", "--json"]);
    assert_eq!(out.status.code(), Some(0));
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value, serde_json::json!({ "cli_version": VERSION }));
    assert!(out.stderr.is_empty());
}

#[test]
fn an_unknown_command_exits_2() {
    let out = mycorr(&["no-such-command"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(out.stdout.is_empty());
    assert!(
        String::from_utf8(out.stderr)
            .unwrap()
            .contains("no-such-command")
    );
}

#[test]
fn a_usage_error_with_json_is_one_error_object_on_stderr() {
    let out = mycorr(&["--json", "no-such-command"]);
    assert_eq!(out.status.code(), Some(2));
    assert!(out.stdout.is_empty());
    let value: Value = serde_json::from_slice(&out.stderr).unwrap();
    let error = &value["error"];
    assert_eq!(error["code"], "usage");
    assert_eq!(error["class"], "usage");
    assert_eq!(error["cli_version"], VERSION);
    assert!(
        error["message"]
            .as_str()
            .unwrap()
            .contains("no-such-command")
    );
    for key in ["hint", "status", "server_version"] {
        assert_eq!(error.get(key), Some(&Value::Null), "{key}");
    }
}

#[test]
fn help_exits_0_on_stdout_even_with_json() {
    let out = mycorr(&["--json", "--help"]);
    assert_eq!(out.status.code(), Some(0));
    assert!(String::from_utf8(out.stdout).unwrap().contains("Usage:"));
    assert!(out.stderr.is_empty());
}

/// `/dev/full` refuses every write, like a full disk behind a redirect.
#[cfg(target_os = "linux")]
#[test]
fn a_result_that_cannot_be_written_exits_1() {
    let full = std::fs::File::create("/dev/full").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_mycorr"))
        .args(["--json", "version"])
        .stdout(full)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let value: Value = serde_json::from_slice(&out.stderr).unwrap();
    assert_eq!(value["error"]["code"], "output_failed");
}

#[test]
fn commands_json_lists_the_commands_with_schema_version_1() {
    let out = mycorr(&["commands", "--json"]);
    assert_eq!(out.status.code(), Some(0));
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["schema_version"], 1);
    assert_eq!(value["cli_version"], VERSION);
    assert_eq!(value["command"]["name"], "mycorr");
    let names: Vec<_> = value["command"]["subcommands"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["auth", "commands", "table", "version"]);
}

#[test]
fn commands_prints_one_line_per_command() {
    let out = mycorr(&["commands"]);
    let text = String::from_utf8(out.stdout).unwrap();
    assert_eq!(text.lines().count(), 12, "{text}");
    assert!(text.contains("mycorr version"), "{text}");
    assert!(text.contains("mycorr auth login"), "{text}");
}
