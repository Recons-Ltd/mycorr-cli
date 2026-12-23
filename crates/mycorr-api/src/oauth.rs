//! Signing in: OAuth with PKCE, as a public client.

use std::fmt;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use url::Url;

use crate::error::{ApiError, ErrorClass};
use crate::http::{Client, is_private};

/// The server accepts any port on a registered loopback address.
const REGISTERED_REDIRECT: &str = "http://127.0.0.1/callback";

/// Where a host's sign-in lives, as the host says.
#[derive(Debug, Clone, Deserialize)]
pub struct Endpoints {
    pub issuer: String,
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    pub registration_endpoint: String,
    pub revocation_endpoint: String,
}

#[derive(Clone, PartialEq, Eq, Deserialize)]
pub struct Tokens {
    pub access_token: String,
    pub refresh_token: String,
    /// Seconds from now.
    pub expires_in: i64,
    pub scope: String,
}

impl fmt::Debug for Tokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tokens")
            .field("expires_in", &self.expires_in)
            .field("scope", &self.scope)
            .finish_non_exhaustive()
    }
}

/// A secret for one login and the hash of it that travels through the browser.
pub struct Pkce {
    pub verifier: String,
    pub challenge: String,
}

/// What the browser is sent to approve.
pub struct Authorize<'a> {
    pub client_id: &'a str,
    pub redirect_uri: &'a str,
    pub state: &'a str,
    pub challenge: &'a str,
    pub write: bool,
    /// An org id. Without one, the consent page asks.
    pub org: Option<&'a str>,
}

impl Pkce {
    fn from_verifier(verifier: String) -> Self {
        Self {
            challenge: URL_SAFE_NO_PAD.encode(Sha256::digest(&verifier)),
            verifier,
        }
    }
}

/// 256 random bits, safe in a URL.
///
/// # Errors
/// When the operating system has no randomness to give.
pub fn random_token() -> Result<String, ApiError> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|e| ApiError {
        status: None,
        code: "no_randomness".into(),
        message: format!("the system could not produce random numbers: {e}"),
        hint: None,
        class: ErrorClass::Other,
    })?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

/// # Errors
/// As [`random_token`].
pub fn pkce() -> Result<Pkce, ApiError> {
    random_token().map(Pkce::from_verifier)
}

/// # Errors
/// When the host cannot be reached or is not a Mycorr server.
pub fn discover(client: &Client) -> Result<Endpoints, ApiError> {
    client.get_json("/.well-known/oauth-authorization-server")
}

/// Registers this install and returns its client id.
///
/// # Errors
/// When the server refuses or cannot be reached.
pub fn register(client: &Client, endpoints: &Endpoints) -> Result<String, ApiError> {
    #[derive(Deserialize)]
    struct Registered {
        client_id: String,
    }
    client
        .post_json(
            &endpoints.registration_endpoint,
            &serde_json::json!({
                "client_name": "Mycorr CLI",
                "redirect_uris": [REGISTERED_REDIRECT],
                "token_endpoint_auth_method": "none",
                "grant_types": ["authorization_code", "refresh_token"],
                "response_types": ["code"],
            }),
        )
        .map(|r: Registered| r.client_id)
        .map_err(by_code)
}

/// # Errors
/// When the server named an address a browser should not be sent to.
pub fn authorize_url(endpoints: &Endpoints, ask: &Authorize<'_>) -> Result<Url, ApiError> {
    let mut url = Url::parse(&endpoints.authorization_endpoint)
        .ok()
        .filter(is_private)
        .ok_or_else(|| ApiError {
            status: None,
            code: "invalid_url".into(),
            message: "the server's sign-in address is not https".into(),
            hint: None,
            class: ErrorClass::Other,
        })?;
    let scope = if ask.write {
        "mcp:access mcp:write"
    } else {
        "mcp:access"
    };
    let mut query = url.query_pairs_mut();
    query
        .append_pair("response_type", "code")
        .append_pair("client_id", ask.client_id)
        .append_pair("redirect_uri", ask.redirect_uri)
        .append_pair("state", ask.state)
        .append_pair("scope", scope)
        .append_pair("code_challenge", ask.challenge)
        .append_pair("code_challenge_method", "S256");
    if let Some(org) = ask.org {
        let issuer = endpoints.issuer.trim_end_matches('/');
        query.append_pair("resource", &format!("{issuer}/org/{org}/mcp"));
    }
    drop(query);
    Ok(url)
}

/// # Errors
/// When the server refuses the code or cannot be reached.
pub fn exchange_code(
    client: &Client,
    endpoints: &Endpoints,
    client_id: &str,
    code: &str,
    verifier: &str,
    redirect_uri: &str,
) -> Result<Tokens, ApiError> {
    client
        .post_form(
            &endpoints.token_endpoint,
            &[
                ("grant_type", "authorization_code"),
                ("client_id", client_id),
                ("code", code),
                ("code_verifier", verifier),
                ("redirect_uri", redirect_uri),
            ],
        )
        .map_err(by_code)
}

/// Trades a refresh token for new tokens. The old one stops working.
///
/// # Errors
/// `invalid_grant` when the login is over, `invalid_client` when the server
/// forgot this install. Any other failure leaves the login as it was.
pub fn refresh(
    client: &Client,
    endpoints: &Endpoints,
    client_id: &str,
    refresh_token: &str,
) -> Result<Tokens, ApiError> {
    client
        .post_form(
            &endpoints.token_endpoint,
            &[
                ("grant_type", "refresh_token"),
                ("client_id", client_id),
                ("refresh_token", refresh_token),
            ],
        )
        .map_err(by_code)
}

/// # Errors
/// When the server cannot be reached. An unknown token is not an error.
pub fn revoke(
    client: &Client,
    endpoints: &Endpoints,
    client_id: &str,
    token: &str,
) -> Result<(), ApiError> {
    client
        .post_form(
            &endpoints.revocation_endpoint,
            &[("client_id", client_id), ("token", token)],
        )
        .map_err(by_code)
}

fn by_code(e: ApiError) -> ApiError {
    ApiError {
        class: class_of(&e.code, e.class),
        ..e
    }
}

/// The server sends its own failures as `400 server_error`, so on these
/// endpoints the code decides and the status is only the fallback.
pub(crate) fn class_of(code: &str, fallback: ErrorClass) -> ErrorClass {
    match code {
        "invalid_grant" | "invalid_client" | "access_denied" => ErrorClass::Auth,
        "server_error" | "temporarily_unavailable" => ErrorClass::Retry,
        _ => fallback,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use test_server::{Response, TestServer};

    const TOKENS: &str = r#"{"access_token":"at","token_type":"Bearer","expires_in":3600,"refresh_token":"rt","scope":"mcp:access"}"#;

    fn endpoints(base: &str) -> Endpoints {
        Endpoints {
            issuer: base.into(),
            authorization_endpoint: format!("{base}/authorize"),
            token_endpoint: format!("{base}/token"),
            registration_endpoint: format!("{base}/register"),
            revocation_endpoint: format!("{base}/revoke"),
        }
    }

    fn against(status: u16, body: &'static str) -> (TestServer, Client, Endpoints) {
        let server = TestServer::start(move |_| Response::new(status, body));
        let client = Client::new(server.url(), "1").unwrap();
        let endpoints = endpoints(server.url());
        (server, client, endpoints)
    }

    fn form(body: &str) -> HashMap<String, String> {
        url::form_urlencoded::parse(body.as_bytes())
            .into_owned()
            .collect()
    }

    fn query(write: bool, org: Option<&str>) -> HashMap<String, String> {
        let ask = Authorize {
            client_id: "cid",
            redirect_uri: "http://127.0.0.1:4567/callback",
            state: "st&te",
            challenge: "ch",
            write,
            org,
        };
        let url = authorize_url(&endpoints("https://m.test"), &ask).unwrap();
        assert!(
            url.as_str().starts_with("https://m.test/authorize?"),
            "{url}"
        );
        url.query_pairs().into_owned().collect()
    }

    #[test]
    fn pkce_matches_the_rfc_7636_vector() {
        let pkce = Pkce::from_verifier("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk".into());
        assert_eq!(
            pkce.challenge,
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }

    #[test]
    fn each_login_gets_its_own_long_verifier() {
        let (a, b) = (pkce().unwrap(), pkce().unwrap());
        assert_ne!(a.verifier, b.verifier);
        assert!((43..=128).contains(&a.verifier.len()));
    }

    #[test]
    fn the_authorize_url_carries_s256_state_and_scope() {
        let q = query(false, None);
        let expected = [
            ("response_type", "code"),
            ("client_id", "cid"),
            ("state", "st&te"),
            ("redirect_uri", "http://127.0.0.1:4567/callback"),
            ("scope", "mcp:access"),
            ("code_challenge", "ch"),
            ("code_challenge_method", "S256"),
        ];
        for (key, value) in expected {
            assert_eq!(q.get(key).map(String::as_str), Some(value), "{key}");
        }
        assert!(!q.contains_key("resource"));
    }

    #[test]
    fn write_adds_mcp_write() {
        assert_eq!(query(true, None)["scope"], "mcp:access mcp:write");
    }

    #[test]
    fn an_org_becomes_the_resource() {
        assert_eq!(
            query(false, Some("org-1"))["resource"],
            "https://m.test/org/org-1/mcp"
        );
    }

    #[test]
    fn a_browser_is_never_sent_to_an_unsafe_address() {
        let ask = Authorize {
            client_id: "",
            redirect_uri: "",
            state: "",
            challenge: "",
            write: false,
            org: None,
        };
        for base in ["http://m.test", "file:///etc", "javascript:alert(1)"] {
            assert_eq!(
                authorize_url(&endpoints(base), &ask).unwrap_err().code,
                "invalid_url",
                "{base}"
            );
        }
    }

    #[test]
    fn discovery_reads_the_well_known_address() {
        let (server, client, _) = against(
            200,
            r#"{"issuer":"i","authorization_endpoint":"a","token_endpoint":"t","registration_endpoint":"r","revocation_endpoint":"v","scopes_supported":[]}"#,
        );
        assert_eq!(discover(&client).unwrap().token_endpoint, "t");
        assert_eq!(
            server.requests()[0].path,
            "/.well-known/oauth-authorization-server"
        );
    }

    #[test]
    fn registering_asks_for_a_public_loopback_client() {
        let (server, client, e) = against(201, r#"{"client_id":"cid"}"#);
        assert_eq!(register(&client, &e).unwrap(), "cid");
        let body: serde_json::Value = serde_json::from_str(&server.requests()[0].body).unwrap();
        assert_eq!(body["client_name"], "Mycorr CLI");
        assert_eq!(body["token_endpoint_auth_method"], "none");
        assert_eq!(
            body["redirect_uris"],
            serde_json::json!(["http://127.0.0.1/callback"])
        );
    }

    #[test]
    fn the_exchange_posts_code_verifier_and_redirect_as_a_form() {
        let (server, client, e) = against(200, TOKENS);
        let tokens = exchange_code(
            &client,
            &e,
            "cid",
            "c+d",
            "ver",
            "http://127.0.0.1:1/callback",
        )
        .unwrap();
        assert_eq!(
            (tokens.access_token.as_str(), tokens.expires_in),
            ("at", 3600)
        );
        let request = &server.requests()[0];
        assert_eq!(
            request.headers["content-type"],
            "application/x-www-form-urlencoded"
        );
        let expected = [
            ("grant_type", "authorization_code"),
            ("client_id", "cid"),
            ("code", "c+d"),
            ("code_verifier", "ver"),
            ("redirect_uri", "http://127.0.0.1:1/callback"),
        ];
        assert_eq!(
            form(&request.body),
            expected.map(|(k, v)| (k.into(), v.into())).into()
        );
    }

    #[test]
    fn a_refresh_posts_the_refresh_grant() {
        let (server, client, e) = against(200, TOKENS);
        assert_eq!(
            refresh(&client, &e, "cid", "old").unwrap().refresh_token,
            "rt"
        );
        let expected = [
            ("grant_type", "refresh_token"),
            ("client_id", "cid"),
            ("refresh_token", "old"),
        ];
        assert_eq!(
            form(&server.requests()[0].body),
            expected.map(|(k, v)| (k.into(), v.into())).into()
        );
    }

    #[test]
    fn a_revoke_accepts_the_servers_empty_answer() {
        let (server, client, e) = against(200, "");
        revoke(&client, &e, "cid", "rt").unwrap();
        assert_eq!(form(&server.requests()[0].body)["token"], "rt");
    }

    fn refresh_class(status: u16, body: &'static str) -> ErrorClass {
        let (_server, client, e) = against(status, body);
        refresh(&client, &e, "cid", "old").unwrap_err().class
    }

    #[test]
    fn invalid_grant_is_auth_class() {
        assert_eq!(
            refresh_class(400, r#"{"error":"invalid_grant"}"#),
            ErrorClass::Auth
        );
    }

    #[test]
    fn a_400_server_error_is_retry_class() {
        assert_eq!(
            refresh_class(400, r#"{"error":"server_error"}"#),
            ErrorClass::Retry
        );
    }

    #[test]
    fn a_plain_text_429_is_retry_class() {
        assert_eq!(refresh_class(429, "Too many requests"), ErrorClass::Retry);
    }

    #[test]
    fn debug_output_never_shows_a_token() {
        let tokens: Tokens = serde_json::from_str(TOKENS).unwrap();
        let text = format!("{tokens:?}");
        assert!(
            text.contains("3600") && !text.contains("\"at\"") && !text.contains("\"rt\""),
            "{text}"
        );
    }
}
