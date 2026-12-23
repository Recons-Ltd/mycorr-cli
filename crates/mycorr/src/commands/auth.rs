use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use mycorr_api::error::{ApiError, ErrorClass};
use mycorr_api::http::Client;
use mycorr_api::loopback::Listener;
use mycorr_api::oauth::{self, Authorize, Endpoints};
use mycorr_api::store::{self, Profile, ProfileStore, Secret};
use mycorr_api::whoami::{self, WhoAmI};
use serde::Serialize;
use url::Url;

use crate::cli::{Auth, Login};
use crate::output::{self, CLI_VERSION};

/// A login as people and scripts see it. It never holds a token.
#[derive(Serialize)]
struct LoginView {
    /// `None` for the token in `MYCORR_TOKEN`, which is not stored.
    key: Option<String>,
    host: String,
    org_id: Option<String>,
    org_name: Option<String>,
    email: Option<String>,
    scope: String,
    is_default: bool,
    /// `false` once the server ended the login.
    is_active: bool,
}

#[derive(Serialize)]
struct Status {
    logins: Vec<LoginView>,
}

#[derive(Serialize)]
struct LoggedOut {
    key: String,
    /// `false` when only this machine forgot the login.
    revoked: bool,
}

pub fn run(json: bool, auth: Auth) -> ExitCode {
    let mut session = Session { json, client: None };
    let result = match auth {
        Auth::Login(args) => session.login(&args),
        Auth::Status(args) => session.status(&args.host),
        Auth::Switch { org } => session.switch(&org),
        Auth::Logout { org } => session.logout(org.as_deref()),
    };
    let client = session.client.as_ref();
    for notice in client.map(Client::notices).unwrap_or_default() {
        output::notice(json, &notice);
    }
    result.unwrap_or_else(|e| {
        let version = client.and_then(Client::server_version);
        output::fail(json, &e, version.as_deref())
    })
}

struct Session {
    json: bool,
    /// The last server spoken to, for its notices and its version.
    client: Option<Client>,
}

impl Session {
    fn connect(&mut self, host: &str, token: Option<String>) -> Result<&Client, ApiError> {
        let client = Client::new(host, CLI_VERSION)?;
        Ok(self.client.insert(match token {
            Some(token) => client.with_token(token),
            None => client,
        }))
    }

    fn login(&mut self, args: &Login) -> Result<ExitCode, ApiError> {
        let json = self.json;
        let store = open_store()?;
        let client = self.connect(&args.host.host, None)?;
        let host = client.origin();
        let endpoints = oauth::discover(client)?;
        let listener = Listener::bind()?;
        let (pkce, state) = (oauth::pkce()?, oauth::random_token()?);
        let redirect_uri = listener.redirect_uri().to_owned();
        let (client_id, url) = registered(&store, client, &endpoints, |client_id| {
            oauth::authorize_url(
                &endpoints,
                &Authorize {
                    client_id,
                    redirect_uri: &redirect_uri,
                    state: &state,
                    challenge: &pkce.challenge,
                    write: args.write,
                    org: args.org.as_deref(),
                },
            )
        })?;

        output::notice(json, &format!("To log in, open this address:\n{url}"));
        if !args.no_browser {
            // The address is already on screen for a machine with no browser.
            let _ = open::that_detached(url.as_str());
        }
        let code = listener.wait(&state, Duration::from_secs(args.timeout))?;
        let tokens = oauth::exchange_code(
            client,
            &endpoints,
            &client_id,
            &code,
            &pkce.verifier,
            &redirect_uri,
        )?;
        let secret = Secret::from(&tokens);
        let who = whoami::fetch(self.connect(&args.host.host, Some(tokens.access_token))?)?;
        let profile = profile(host, who);
        let key = store.save(&profile, &secret)?;
        if env_token().is_some() {
            output::notice(
                json,
                "MYCORR_TOKEN is set, so commands use it and not this login.",
            );
        }
        let is_default = store.default_key()?.as_ref() == Some(&key);
        let view = view(Some(key), profile, is_default);
        Ok(output::emit(json, &view, |v| {
            format!("Logged in to {}", describe(v))
        }))
    }

    fn status(&mut self, host: &str) -> Result<ExitCode, ApiError> {
        let logins = if let Some(token) = env_token() {
            let client = self.connect(host, Some(token))?;
            let who = whoami::fetch(client).map_err(|e| match e.class {
                ErrorClass::Auth => ApiError {
                    message: "the server did not accept the token in MYCORR_TOKEN".into(),
                    hint: Some("replace MYCORR_TOKEN, or unset it to use a saved login".into()),
                    ..e
                },
                _ => e,
            })?;
            vec![view(None, profile(client.origin(), who), true)]
        } else {
            let store = open_store()?;
            let default = store.default_key()?;
            let logins: Vec<_> = store
                .list()?
                .into_iter()
                .map(|(key, profile)| {
                    let is_default = default.as_ref() == Some(&key);
                    view(Some(key), profile, is_default)
                })
                .collect();
            if logins.is_empty() {
                store::resolve(&store, None, None)?;
            }
            logins
        };
        Ok(output::emit(self.json, &Status { logins }, |s| {
            let lines: Vec<_> = s.logins.iter().map(status_line).collect();
            lines.join("\n")
        }))
    }

    fn switch(&self, org: &str) -> Result<ExitCode, ApiError> {
        let store = open_store()?;
        let key = store::resolve(&store, Some(org), None)?;
        store.set_default(&key)?;
        let profile = store.get(&key)?.ok_or_else(gone)?;
        let view = view(Some(key), profile, true);
        Ok(output::emit(self.json, &view, |v| {
            format!("Now using {}", describe(v))
        }))
    }

    fn logout(&mut self, org: Option<&str>) -> Result<ExitCode, ApiError> {
        let json = self.json;
        let store = open_store()?;
        let key = store::resolve(&store, org, None)?;
        let profile = store.get(&key)?.ok_or_else(gone)?;
        let secret = store.secret(&key)?;
        let client_id = store.client_id(&profile.host)?;
        // Forget it here first, so that a dead network cannot keep it alive.
        store.remove(&key)?;
        let revoked = match (secret, client_id) {
            (Some(secret), Some(client_id)) => {
                let result = self
                    .connect(&profile.host, None)
                    .and_then(|client| revoke(client, &client_id, &secret));
                if let Err(e) = &result {
                    output::notice(
                        json,
                        &format!(
                            "This machine forgot the login, but the server was not told: {}. \
                             You can end it in the app.",
                            e.message
                        ),
                    );
                }
                result.is_ok()
            }
            // The server ended it already.
            _ => true,
        };
        Ok(output::emit(json, &LoggedOut { key, revoked }, |_| {
            let name = profile.org_name.as_deref().unwrap_or(&profile.host);
            format!("Logged out of {name}")
        }))
    }
}

/// This install's client id and the address it asks at.
///
/// The server forgets an install after 90 days without use and then answers
/// the browser with an error page, so a stored id is tried first.
fn registered(
    store: &ProfileStore,
    client: &Client,
    endpoints: &Endpoints,
    ask: impl Fn(&str) -> Result<Url, ApiError>,
) -> Result<(String, Url), ApiError> {
    let host = client.origin();
    if let Some(id) = store.client_id(&host)? {
        let url = ask(&id)?;
        // A known install is sent on to the login page.
        if (300..400).contains(&client.status(url.as_str())?) {
            return Ok((id, url));
        }
    }
    let id = oauth::register(client, endpoints)?;
    store.set_client_id(&host, Some(&id))?;
    let url = ask(&id)?;
    Ok((id, url))
}

fn revoke(client: &Client, client_id: &str, secret: &Secret) -> Result<(), ApiError> {
    let endpoints = oauth::discover(client)?;
    // Each is its own grant on the server; ending one leaves the other.
    let refresh = oauth::revoke(client, &endpoints, client_id, &secret.refresh_token);
    oauth::revoke(client, &endpoints, client_id, &secret.access_token)?;
    refresh
}

fn open_store() -> Result<ProfileStore, ApiError> {
    let dir = config_dir().ok_or_else(|| ApiError {
        status: None,
        code: "no_config_dir".into(),
        message: "there is no home directory to keep logins in".into(),
        hint: Some("set MYCORR_CONFIG_DIR to a private directory".into()),
        class: ErrorClass::Other,
    })?;
    let use_file = env("MYCORR_CREDENTIALS").is_some_and(|v| v == "file");
    ProfileStore::open(&dir, store::default_backend(&dir, use_file))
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

fn env_token() -> Option<String> {
    env("MYCORR_TOKEN")
}

/// A variable set to nothing counts as not set.
fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

fn profile(host: String, who: WhoAmI) -> Profile {
    let (org_id, org_name) = who.org.map(|o| (o.id, o.name)).unzip();
    Profile {
        host,
        org_id,
        org_name,
        email: who.email,
        scope: who.scope,
        expires_at: Some(who.token.expires_at),
    }
}

fn view(key: Option<String>, p: Profile, is_default: bool) -> LoginView {
    LoginView {
        key,
        host: p.host,
        org_id: p.org_id,
        org_name: p.org_name,
        email: p.email,
        scope: p.scope,
        is_default,
        is_active: p.expires_at.is_some(),
    }
}

fn describe(v: &LoginView) -> String {
    format!(
        "{} as {} ({})",
        v.org_name.as_deref().unwrap_or(&v.host),
        v.email.as_deref().unwrap_or("a service account"),
        v.scope
    )
}

fn status_line(v: &LoginView) -> String {
    let mark = if v.is_default { "*" } else { " " };
    let source = match (&v.key, v.is_active) {
        (None, _) => ", from MYCORR_TOKEN",
        (Some(_), false) => ", expired: log in again",
        (Some(_), true) => "",
    };
    format!("{mark} {} on {}{source}", describe(v), v.host)
}

fn gone() -> ApiError {
    ApiError {
        status: None,
        code: "not_logged_in".into(),
        message: "that login was just removed".into(),
        hint: Some("log in with `mycorr auth login`".into()),
        class: ErrorClass::Auth,
    }
}
