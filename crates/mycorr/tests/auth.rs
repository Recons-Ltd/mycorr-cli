//! Drives the real binary against a local server. The test plays the browser.
#![expect(clippy::unwrap_used, reason = "a panic is how a test helper fails")]

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tempfile::TempDir;
use test_server::{Request, Response, TestServer};
use url::Url;

/// What the fake Mycorr server knows and how it behaves.
#[derive(Default)]
struct World {
    clients: Vec<String>,
    registered: usize,
    /// How many times `whoami` answers 503 first.
    whoami_outages: usize,
    whoami: Option<Response>,
    notice: Option<&'static str>,
}

struct Setup {
    server: TestServer,
    world: Arc<Mutex<World>>,
    dir: TempDir,
}

impl Setup {
    fn new() -> Self {
        let world = Arc::new(Mutex::new(World::default()));
        let shared = Arc::clone(&world);
        let server = TestServer::start(move |r| answer(&mut shared.lock().unwrap(), r));
        let dir = tempfile::tempdir().unwrap();
        Self { server, world, dir }
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_mycorr"));
        for (name, _) in std::env::vars().filter(|(n, _)| n.starts_with("MYCORR_")) {
            command.env_remove(name);
        }
        command
            .args(args)
            .env("MYCORR_HOST", self.server.url())
            .env("MYCORR_CONFIG_DIR", self.dir.path())
            .env("MYCORR_CREDENTIALS", "file");
        command
    }

    fn run(&self, args: &[&str]) -> Output {
        self.command(args).output().unwrap()
    }

    /// Logs in, with `reply` as the query the server sends the browser back with.
    fn login_with(&self, args: &[&str], reply: &str) -> (Output, HashMap<String, String>) {
        let mut child = self
            .command(&["auth", "login", "--no-browser", "--timeout", "10"])
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stderr = BufReader::new(child.stderr.take().unwrap());
        let mut shown = String::new();
        let url = loop {
            let mut line = String::new();
            assert_ne!(
                stderr.read_line(&mut line).unwrap(),
                0,
                "no address: {shown}"
            );
            shown.push_str(&line);
            if let Some(at) = line.find("http") {
                let end = line[at..].find(['"', '\n']).map_or(line.len(), |e| at + e);
                break Url::parse(&line[at..end]).unwrap();
            }
        };
        let asked: HashMap<_, _> = url.query_pairs().into_owned().collect();
        let back = Url::parse(&asked["redirect_uri"]).unwrap();
        let mut browser = TcpStream::connect(("127.0.0.1", back.port().unwrap())).unwrap();
        write!(
            browser,
            "GET /callback?{reply}&state={} HTTP/1.1\r\n\r\n",
            asked["state"]
        )
        .unwrap();
        browser.read_to_string(&mut String::new()).unwrap();
        stderr.read_to_string(&mut shown).unwrap();
        let mut out = child.wait_with_output().unwrap();
        out.stderr = shown.into_bytes();
        (out, asked)
    }

    /// Logs in to an org named after `org`.
    fn login(&self, org: &str) -> Value {
        self.world.lock().unwrap().whoami = Some(who(org));
        let (out, _) = self.login_with(&["--json"], "code=good");
        assert_eq!(out.status.code(), Some(0), "{}", err(&out));
        serde_json::from_slice(&out.stdout).unwrap()
    }

    fn sent(&self, path: &str) -> Vec<Request> {
        let mut all = self.server.requests();
        all.retain(|r| r.path == path);
        all
    }
}

fn who(org: &str) -> Response {
    let body = json!({
        "client_id": "cli-1", "email": "ada@example.com",
        "org": {"id": org, "name": format!("{org} Ltd"), "is_personal": false},
        "scope": "read", "token": {"source": "oauth", "expires_at": 4_000_000_000_i64},
        "server_version": "v9",
    });
    Response::new(200, body.to_string())
}

fn answer(world: &mut World, r: &Request) -> Response {
    let base = format!("http://{}", r.headers["host"]);
    let (path, query) = r.path.split_once('?').unwrap_or((&r.path, ""));
    let form = |text: &str| -> HashMap<String, String> {
        url::form_urlencoded::parse(text.as_bytes())
            .into_owned()
            .collect()
    };
    let response = match path {
        "/.well-known/oauth-authorization-server" => Response::new(
            200,
            json!({
                "issuer": base,
                "authorization_endpoint": format!("{base}/authorize"),
                "token_endpoint": format!("{base}/token"),
                "registration_endpoint": format!("{base}/register"),
                "revocation_endpoint": format!("{base}/revoke"),
            })
            .to_string(),
        ),
        "/register" => {
            world.registered += 1;
            let id = format!("client-{}", world.registered);
            world.clients.push(id.clone());
            Response::new(201, json!({ "client_id": id }).to_string())
        }
        "/authorize" if world.clients.contains(&form(query)["client_id"]) => {
            Response::new(302, "").header("location", "/login")
        }
        "/authorize" => Response::new(400, "<h1>Unknown client</h1>"),
        "/token" => Response::new(
            200,
            json!({
                "access_token": "SECRET-access", "refresh_token": "SECRET-refresh",
                "token_type": "Bearer", "expires_in": 3600, "scope": "mcp:access",
            })
            .to_string(),
        ),
        "/server/api/whoami" if world.whoami_outages > 0 => {
            world.whoami_outages -= 1;
            Response::new(503, r#"{"error":"token_check_failed"}"#)
        }
        "/server/api/whoami" => world.whoami.clone().unwrap_or_else(|| who("org-1")),
        "/revoke" => Response::new(200, ""),
        _ => Response::new(404, ""),
    };
    match world.notice {
        Some(notice) => response.header("x-mycorr-cli-notice", notice),
        None => response,
    }
}

fn err(out: &Output) -> String {
    String::from_utf8(out.stderr.clone()).unwrap()
}

/// The last line of stderr, as the error object it must be.
fn error(out: &Output) -> Value {
    let text = err(out);
    let last = text.lines().last().expect("an error on stderr");
    serde_json::from_str::<Value>(last).expect(&text)["error"].clone()
}

#[test]
fn login_stores_the_profile_and_prints_the_org() {
    let s = Setup::new();
    let (out, asked) = s.login_with(&[], "code=good");
    assert_eq!(out.status.code(), Some(0), "{}", err(&out));
    let text = String::from_utf8(out.stdout.clone()).unwrap();
    assert_eq!(text, "Logged in to org-1 Ltd as ada@example.com (read)\n");
    assert!(!text.contains("SECRET") && !err(&out).contains("SECRET"));
    assert_eq!(asked["scope"], "mcp:access");
    assert!(!asked.contains_key("resource"));
    let profiles = std::fs::read_to_string(s.dir.path().join("profiles.json")).unwrap();
    assert!(profiles.contains("org-1 Ltd") && !profiles.contains("SECRET"));
    assert_eq!(
        s.sent("/server/api/whoami")[0].headers["authorization"],
        "Bearer SECRET-access"
    );
}

#[test]
fn login_with_org_and_write_asks_for_both() {
    let s = Setup::new();
    let (_, asked) = s.login_with(&["--org", "org-7", "--write"], "code=good");
    assert_eq!(
        asked["resource"],
        format!("{}/org/org-7/mcp", s.server.url())
    );
    assert_eq!(asked["scope"], "mcp:access mcp:write");
}

#[test]
fn a_declined_login_exits_3_with_the_servers_words() {
    let s = Setup::new();
    let (out, _) = s.login_with(
        &["--json"],
        "error=access_denied&error_description=You+said+no",
    );
    assert_eq!(out.status.code(), Some(3));
    assert_eq!(error(&out)["message"], "You said no");
    assert!(out.stdout.is_empty());
    assert_eq!(s.run(&["auth", "status"]).status.code(), Some(3));
}

#[test]
fn login_times_out_with_a_hint_naming_mycorr_token() {
    let s = Setup::new();
    let out = s.run(&["auth", "login", "--no-browser", "--timeout", "1", "--json"]);
    assert_eq!(out.status.code(), Some(3));
    assert_eq!(error(&out)["code"], "login_timed_out");
    assert!(
        error(&out)["hint"]
            .as_str()
            .unwrap()
            .contains("MYCORR_TOKEN")
    );
}

#[test]
fn status_json_lists_logins_and_no_token() {
    let s = Setup::new();
    s.login("org-1");
    s.login("org-2");
    let out = s.run(&["auth", "status", "--json"]);
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(!text.contains("SECRET"), "{text}");
    let value: Value = serde_json::from_str(&text).unwrap();
    let logins = value["logins"].as_array().unwrap();
    assert_eq!(logins.len(), 2);
    assert_eq!(
        logins[0],
        json!({
            "key": format!("{}/org-1", s.server.url()), "host": s.server.url(),
            "org_id": "org-1", "org_name": "org-1 Ltd", "email": "ada@example.com",
            "scope": "read", "is_default": true, "is_active": true,
        })
    );
    assert_eq!(logins[1]["is_default"], false);
}

#[test]
fn status_with_no_login_exits_3_not_logged_in() {
    let out = Setup::new().run(&["auth", "status", "--json"]);
    assert_eq!(out.status.code(), Some(3));
    assert_eq!(error(&out)["code"], "not_logged_in");
}

#[test]
fn switch_changes_the_default() {
    let s = Setup::new();
    s.login("org-1");
    s.login("org-2");
    let out = s.run(&["auth", "switch", "org-2 Ltd"]);
    assert_eq!(out.status.code(), Some(0), "{}", err(&out));
    let text = String::from_utf8(s.run(&["auth", "status"]).stdout).unwrap();
    assert!(
        text.contains("* org-2 Ltd") && text.contains("  org-1 Ltd"),
        "{text}"
    );
    assert_eq!(s.run(&["auth", "switch", "nope"]).status.code(), Some(2));
}

#[test]
fn logout_revokes_both_tokens_and_removes_the_login() {
    let s = Setup::new();
    s.login("org-1");
    let out = s.run(&["auth", "logout", "--json"]);
    assert_eq!(out.status.code(), Some(0), "{}", err(&out));
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["revoked"], true);
    let bodies: Vec<_> = s.sent("/revoke").into_iter().map(|r| r.body).collect();
    assert!(
        bodies.iter().any(|b| b.contains("SECRET-refresh")),
        "{bodies:?}"
    );
    assert!(
        bodies.iter().any(|b| b.contains("SECRET-access")),
        "{bodies:?}"
    );
    let saved = std::fs::read_to_string(s.dir.path().join("credentials.json")).unwrap();
    assert!(!saved.contains("SECRET"), "{saved}");
    assert_eq!(s.run(&["auth", "status"]).status.code(), Some(3));
}

#[test]
fn logout_offline_still_removes_the_local_secret() {
    let s = Setup::new();
    s.login("org-1");
    // Point the saved login at a port where nothing listens.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    for file in ["profiles.json", "credentials.json"] {
        let path = s.dir.path().join(file);
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(
            &path,
            text.replace(s.server.url(), &format!("http://127.0.0.1:{port}")),
        )
        .unwrap();
    }
    let out = s.run(&["auth", "logout", "--json"]);
    assert_eq!(out.status.code(), Some(0), "{}", err(&out));
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["revoked"], false);
    assert!(err(&out).contains("the server was not told"));
    let saved = std::fs::read_to_string(s.dir.path().join("credentials.json")).unwrap();
    assert!(!saved.contains("SECRET"), "{saved}");
}

#[test]
fn an_env_token_skips_profiles() {
    let s = Setup::new();
    let out = s
        .command(&["auth", "status", "--json"])
        .env("MYCORR_TOKEN", "from-env")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", err(&out));
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["logins"][0]["key"], Value::Null);
    assert_eq!(value["logins"][0]["org_id"], "org-1");
    assert_eq!(
        s.sent("/server/api/whoami")[0].headers["authorization"],
        "Bearer from-env"
    );
    assert_eq!(std::fs::read_dir(s.dir.path()).unwrap().count(), 0);
}

#[test]
fn a_rejected_env_token_says_what_to_do() {
    let s = Setup::new();
    s.world.lock().unwrap().whoami = Some(Response::new(401, r#"{"error":"invalid_token"}"#));
    let out = s
        .command(&["auth", "status", "--json"])
        .env("MYCORR_TOKEN", "old")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(3));
    let hint = error(&out)["hint"].as_str().unwrap_or_default().to_owned();
    assert!(hint.contains("MYCORR_TOKEN"), "{hint}");
}

#[test]
fn a_426_prints_the_server_message_and_exits_9() {
    let s = Setup::new();
    s.world.lock().unwrap().whoami = Some(
        Response::new(
            426,
            r#"{"error":"cli_too_old","message":"Install 0.4 or later."}"#,
        )
        .header("x-mycorr-server-version", "v9"),
    );
    let out = s
        .command(&["auth", "status", "--json"])
        .env("MYCORR_TOKEN", "t")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(9));
    let e = error(&out);
    assert_eq!(
        (&e["message"], &e["server_version"]),
        (&json!("Install 0.4 or later."), &json!("v9"))
    );
}

#[test]
fn a_notice_header_reaches_stderr() {
    let s = Setup::new();
    s.world.lock().unwrap().notice = Some("0.9 is out");
    for (args, expected) in [
        (&["auth", "status"][..], "0.9 is out\n"),
        (
            &["auth", "status", "--json"][..],
            "{\"notice\":\"0.9 is out\"}\n",
        ),
    ] {
        let out = s.command(args).env("MYCORR_TOKEN", "t").output().unwrap();
        assert_eq!(err(&out), expected);
    }
}

/// The client ids and tokens the server was asked to revoke.
fn revoked(s: &Setup) -> Vec<(String, String)> {
    let mut all: Vec<_> = s
        .sent("/revoke")
        .iter()
        .map(|r| {
            let form: HashMap<_, _> = url::form_urlencoded::parse(r.body.as_bytes())
                .into_owned()
                .collect();
            (form["client_id"].clone(), form["token"].clone())
        })
        .collect();
    all.sort();
    all
}

fn both_tokens_of(client: &str) -> Vec<(String, String)> {
    ["SECRET-access", "SECRET-refresh"]
        .map(|t| (client.to_owned(), t.to_owned()))
        .to_vec()
}

/// The server ends a client's earlier logins at each new one, whatever the org.
#[test]
fn each_login_is_its_own_client_and_logs_out_as_itself() {
    let s = Setup::new();
    s.login("org-1");
    s.login("org-2");
    assert_eq!(s.sent("/register").len(), 2);
    assert!(revoked(&s).is_empty());
    let out = s.run(&["auth", "logout", "--org", "org-1"]);
    assert_eq!(out.status.code(), Some(0), "{}", err(&out));
    assert_eq!(revoked(&s), both_tokens_of("client-1"));
}

#[test]
fn logging_in_again_to_an_org_ends_the_login_it_replaces() {
    let s = Setup::new();
    s.login("org-1");
    s.login("org-1");
    assert_eq!(revoked(&s), both_tokens_of("client-1"));
    let out = s.run(&["auth", "status", "--json"]);
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["logins"].as_array().unwrap().len(), 1);
}

#[test]
fn a_short_outage_after_consent_does_not_lose_the_login() {
    let s = Setup::new();
    s.world.lock().unwrap().whoami_outages = 1;
    let (out, _) = s.login_with(&[], "code=good");
    assert_eq!(out.status.code(), Some(0), "{}", err(&out));
}

#[test]
fn a_login_that_cannot_finish_is_ended_and_leaves_the_old_one_alone() {
    let s = Setup::new();
    s.login("org-1");
    s.world.lock().unwrap().whoami_outages = 100;
    let (out, _) = s.login_with(&["--json"], "code=good");
    assert_eq!(out.status.code(), Some(8), "{}", err(&out));
    assert_eq!(revoked(&s), both_tokens_of("client-2"));
    assert_eq!(s.run(&["auth", "status"]).status.code(), Some(0));
}

#[test]
fn logout_says_so_when_there_was_no_token_to_end() {
    let s = Setup::new();
    s.login("org-1");
    std::fs::remove_file(s.dir.path().join("credentials.json")).unwrap();
    let out = s.run(&["auth", "logout", "--json"]);
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(value["revoked"], false);
    assert!(err(&out).contains("notice"), "{}", err(&out));
}
