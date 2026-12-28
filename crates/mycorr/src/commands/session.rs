//! The server a command talks to, and who it talks as.

use std::path::PathBuf;
use std::process::ExitCode;

use mycorr_api::error::{ApiError, ErrorClass};
use mycorr_api::http::Client;
use mycorr_api::oauth;
use mycorr_api::store::{self, ProfileStore};

use crate::output::{self, CLI_VERSION};

pub struct Session {
    pub json: bool,
    /// The last server spoken to, for its notices and its version.
    client: Option<Client>,
}

/// Runs a command, then prints what the server had to say and any failure.
pub fn run(
    json: bool,
    command: impl FnOnce(&mut Session) -> Result<ExitCode, ApiError>,
) -> ExitCode {
    let mut session = Session { json, client: None };
    let result = command(&mut session);
    let client = session.client.as_ref();
    for notice in client.map(Client::notices).unwrap_or_default() {
        output::notice(json, &notice);
    }
    result.unwrap_or_else(|e| {
        let version = client.and_then(Client::server_version);
        output::fail(json, &e, version.as_deref())
    })
}

impl Session {
    pub fn connect(&mut self, host: &str, token: Option<String>) -> Result<&Client, ApiError> {
        let client = Client::new(host, CLI_VERSION)?;
        Ok(self.client.insert(match token {
            Some(token) => client.with_token(token),
            None => client,
        }))
    }

    /// Connects as `MYCORR_TOKEN` on `host`, or else as a saved login on its
    /// own host.
    pub fn signed_in(&mut self, org: Option<&str>, host: &str) -> Result<&Client, ApiError> {
        if let Some(token) = env_token() {
            return self.connect(host, Some(token));
        }
        let store = open_store()?;
        let key = store::resolve(&store, org, None)?;
        let token = store::fresh_token(&store, &key, |login, refresh_token| {
            let client = Client::new(&login.host, CLI_VERSION)?;
            let endpoints = oauth::discover(&client)?;
            oauth::refresh(&client, &endpoints, &login.client_id, refresh_token)
        })?;
        let login = store.get(&key)?.ok_or_else(gone)?;
        self.connect(&login.host, Some(token))
    }
}

/// Says what to do about a token the server does not accept.
pub fn explain_rejection(e: ApiError) -> ApiError {
    let (message, hint) = match e.class {
        ErrorClass::Auth if env_token().is_some() => (
            "the server did not accept the token in MYCORR_TOKEN",
            "replace MYCORR_TOKEN, or unset it to use a saved login",
        ),
        ErrorClass::Auth => (
            "the server did not accept your login",
            "log in again with `mycorr auth login`",
        ),
        _ if e.code == "insufficient_scope" => {
            let hint = match env_token() {
                Some(_) => "use a token with write access in MYCORR_TOKEN",
                None => "log in again with `mycorr auth login --write`",
            };
            return ApiError {
                hint: Some(hint.into()),
                ..e
            };
        }
        _ => return e,
    };
    ApiError {
        message: if e.is_explained() {
            e.message
        } else {
            message.into()
        },
        hint: Some(hint.into()),
        ..e
    }
}

/// As [`explain_rejection`], for the door that answers a read-only token as if
/// it were not a token at all.
pub fn explain_refused_write(e: ApiError) -> ApiError {
    if e.code != "invalid_token" || e.is_explained() {
        return explain_rejection(e);
    }
    let hint = match env_token() {
        Some(_) => "use a valid token with write access in MYCORR_TOKEN",
        None => "log in again with write access: `mycorr auth login --write`",
    };
    ApiError {
        message: "the server did not accept your login for making changes".into(),
        hint: Some(hint.into()),
        ..e
    }
}

pub fn open_store() -> Result<ProfileStore, ApiError> {
    let dir = config_dir().ok_or_else(|| ApiError {
        status: None,
        code: "no_config_dir".into(),
        message: "there is no home directory to keep logins in".into(),
        hint: Some("set MYCORR_CONFIG_DIR to a private directory".into()),
        class: ErrorClass::Other,
    })?;
    let is_custom_dir = env("MYCORR_CONFIG_DIR").is_some();
    let use_file = env("MYCORR_CREDENTIALS").is_some_and(|v| v == "file");
    let secrets = store::default_backend(&dir, is_custom_dir, use_file);
    ProfileStore::open(&dir, secrets)
}

fn config_dir() -> Option<PathBuf> {
    if let Some(dir) = env("MYCORR_CONFIG_DIR") {
        return Some(dir.into());
    }
    if cfg!(windows) {
        return env("APPDATA").map(|dir| PathBuf::from(dir).join("mycorr"));
    }
    std::env::home_dir().map(|home| home.join(".config").join("mycorr"))
}

pub fn env_token() -> Option<String> {
    env("MYCORR_TOKEN")
}

/// A variable set to nothing counts as not set.
fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

pub fn gone() -> ApiError {
    ApiError {
        status: None,
        code: "not_logged_in".into(),
        message: "that login was just removed".into(),
        hint: Some("log in with `mycorr auth login`".into()),
        class: ErrorClass::Auth,
    }
}
