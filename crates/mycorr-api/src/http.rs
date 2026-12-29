//! HTTP to one Mycorr host, with every failure turned into an [`ApiError`].

use std::fs::File;
use std::io::{Read, Seek, Write};
use std::sync::{Mutex, PoisonError};
use std::thread;
use std::time::Duration;

use flate2::Compression;
use flate2::write::GzEncoder;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use ureq::Agent;
use ureq::http;
use url::{Host, Url};

use crate::error::{ApiError, ErrorClass, bare_message};

/// The server can hang without answering when its token store goes silent.
const TIMEOUT: Duration = Duration::from_secs(30);
/// A longer wait than this is the caller's to decide on.
const LONGEST_WAIT: Duration = Duration::from_secs(30);
/// The server's load balancer ends any request after this.
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(3600);

const NOTICE_HEADER: &str = "x-mycorr-cli-notice";
const VERSION_HEADER: &str = "x-mycorr-server-version";

/// Talks to one host. The token goes to that host and nowhere else.
pub struct Client {
    agent: Agent,
    host: Url,
    token: Option<String>,
    notices: Mutex<Vec<String>>,
    server_version: Mutex<Option<String>>,
}

impl Client {
    /// # Errors
    /// When `host` is not an `https` URL. Plain `http` is for this machine only.
    pub fn new(host: &str, cli_version: &str) -> Result<Self, ApiError> {
        Self::with_timeout(host, cli_version, TIMEOUT)
    }

    fn with_timeout(host: &str, cli_version: &str, timeout: Duration) -> Result<Self, ApiError> {
        let host = Url::parse(host)
            .ok()
            .filter(is_private)
            .ok_or_else(|| ApiError {
                status: None,
                code: "invalid_host".into(),
                message: format!("`{host}` is not an https address"),
                hint: Some("use a full address, such as https://space.mycorr.app".into()),
                class: ErrorClass::Usage,
            })?;
        let agent = Agent::config_builder()
            .user_agent(format!(
                "mycorr-cli/{cli_version} ({}; {})",
                std::env::consts::OS,
                std::env::consts::ARCH
            ))
            .timeout_global(Some(timeout))
            .http_status_as_error(false)
            // A redirect would carry a token or a code to an address nobody chose.
            .max_redirects(0)
            .build()
            .new_agent();
        Ok(Self {
            agent,
            host,
            token: None,
            notices: Mutex::default(),
            server_version: Mutex::default(),
        })
    }

    #[must_use]
    pub fn with_token(mut self, token: String) -> Self {
        self.token = Some(token);
        self
    }

    /// # Errors
    /// When the server refuses, cannot be reached or answers with another shape.
    pub fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T, ApiError> {
        let url = self.url(path)?;
        self.send(|| {
            let request = self.agent.get(url.as_str());
            match self.bearer(&url) {
                Some(bearer) => request.header("authorization", bearer),
                None => request,
            }
            .call()
        })
    }

    /// The body of a download, which may take longer than any other answer.
    ///
    /// # Errors
    /// When the server refuses or cannot be reached.
    pub fn get_stream(&self, path: &str) -> Result<impl Read + use<>, ApiError> {
        let url = self.url(path)?;
        let request = || {
            let request = self.agent.get(url.as_str());
            match self.bearer(&url) {
                Some(bearer) => request.header("authorization", bearer),
                None => request,
            }
            // ponytail: a server that stalls mid-body is waited on for ever.
            // Add an idle timeout if that is seen.
            .config()
            .timeout_global(None)
            .timeout_connect(Some(TIMEOUT))
            .timeout_recv_response(Some(TIMEOUT))
            .build()
            .call()
        };
        let mut may_retry = true;
        loop {
            let mut response = self.receive(request)?;
            if response.status().is_success() {
                return Ok(response.into_body().into_reader());
            }
            let status = response.status().as_u16();
            let body = text(&mut response)?;
            match wait_before_retry(status, &body).filter(|_| may_retry) {
                Some(wait) => thread::sleep(wait),
                None => return Err(refusal(status, &body)),
            }
            may_retry = false;
        }
    }

    /// # Errors
    /// As [`Self::get_json`].
    pub fn post_json<T: DeserializeOwned>(
        &self,
        url: &str,
        body: &impl Serialize,
    ) -> Result<T, ApiError> {
        let url = self.url(url)?;
        // `send_json` would indent it, and the server counts every byte.
        let mut body = serde_json::to_vec(body).expect("a request body always serializes");
        // Small ones stay plain: the server treats every compressed write as a large one.
        let is_large = body.len() > 2 * 1024 * 1024 && url.path().ends_with("/write");
        if is_large {
            body = gzip(&body);
        }
        self.send(|| {
            let mut request = self.post(&url).content_type("application/json");
            if is_large {
                request = request
                    .header("content-encoding", "gzip")
                    .config()
                    .timeout_connect(Some(TIMEOUT))
                    .timeout_global(Some(Duration::from_secs(300)))
                    .build();
            }
            request.send(&body[..])
        })
    }

    /// # Errors
    /// As [`Self::get_json`].
    pub fn post_form<T: DeserializeOwned>(
        &self,
        url: &str,
        form: &[(&str, &str)],
    ) -> Result<T, ApiError> {
        let url = self.url(url)?;
        self.send(|| self.post(&url).send_form(form.iter().copied()))
    }

    /// Sends a whole file, which may take longer than any other request.
    ///
    /// # Errors
    /// As [`Self::get_json`]. A `network` error may come after the server has
    /// acted on the file.
    pub fn post_file<T: DeserializeOwned>(
        &self,
        path: &str,
        content_type: &str,
        file: &File,
    ) -> Result<T, ApiError> {
        let url = self.url(path)?;
        self.send(|| {
            (&mut { file }).rewind()?;
            self.post(&url)
                .content_type(content_type)
                .config()
                .timeout_global(Some(UPLOAD_TIMEOUT))
                .timeout_connect(Some(TIMEOUT))
                .build()
                .send(file)
        })
    }

    /// The host as `https://name`, with no path.
    #[must_use]
    pub fn origin(&self) -> String {
        self.host.origin().ascii_serialization()
    }

    /// What the server asked to tell the person, each message once.
    pub fn notices(&self) -> Vec<String> {
        lock(&self.notices).clone()
    }

    /// The version that answered last, when it said.
    pub fn server_version(&self) -> Option<String> {
        lock(&self.server_version).clone()
    }

    fn post(&self, url: &Url) -> ureq::RequestBuilder<ureq::typestate::WithBody> {
        let request = self.agent.post(url.as_str());
        match self.bearer(url) {
            Some(bearer) => request.header("authorization", bearer),
            None => request,
        }
    }

    /// A path on the host, or a full address such as the OAuth endpoints'.
    fn url(&self, path: &str) -> Result<Url, ApiError> {
        self.host
            .join(path)
            .ok()
            .filter(is_private)
            .ok_or_else(|| ApiError {
                status: None,
                code: "invalid_url".into(),
                message: format!("the server named an address that is not https: `{path}`"),
                hint: None,
                class: ErrorClass::Other,
            })
    }

    fn bearer(&self, url: &Url) -> Option<String> {
        let token = self.token.as_ref()?;
        (url.origin() == self.host.origin()).then(|| format!("Bearer {token}"))
    }

    fn send<T: DeserializeOwned>(
        &self,
        request: impl Fn() -> Result<http::Response<ureq::Body>, ureq::Error>,
    ) -> Result<T, ApiError> {
        let (status, body) = self.answer(&request)?;
        let (status, body) = match wait_before_retry(status, &body) {
            Some(wait) => {
                thread::sleep(wait);
                self.answer(&request)?
            }
            None => (status, body),
        };
        if !(200..300).contains(&status) {
            return Err(refusal(status, &body));
        }
        // An empty success, such as a revoke's, reads as `null`.
        let json = if body.is_empty() { "null" } else { &body };
        serde_json::from_str(json).map_err(|e| ApiError {
            status: Some(status),
            code: "unexpected_response".into(),
            message: format!("the server's answer could not be read: {e}"),
            hint: Some("check that the host is a Mycorr server".into()),
            class: ErrorClass::Other,
        })
    }

    fn answer(
        &self,
        request: impl Fn() -> Result<http::Response<ureq::Body>, ureq::Error>,
    ) -> Result<(u16, String), ApiError> {
        let mut response = self.receive(request)?;
        let status = response.status().as_u16();
        Ok((status, text(&mut response)?))
    }

    /// Sends a request and keeps what the answer's headers say.
    fn receive(
        &self,
        request: impl Fn() -> Result<http::Response<ureq::Body>, ureq::Error>,
    ) -> Result<http::Response<ureq::Body>, ApiError> {
        let response = request().map_err(|e| unreachable_host(&e))?;
        let header = |name| {
            let value = response.headers().get(name)?.to_str().ok()?;
            Some(value.to_owned())
        };
        if let Some(version) = header(VERSION_HEADER) {
            *lock(&self.server_version) = Some(version);
        }
        if let Some(notice) = header(NOTICE_HEADER) {
            let mut notices = lock(&self.notices);
            if !notices.contains(&notice) {
                notices.push(notice);
            }
        }
        Ok(response)
    }
}

fn gzip(body: &[u8]) -> Vec<u8> {
    let mut packed = GzEncoder::new(Vec::new(), Compression::fast());
    packed
        .write_all(body)
        .and_then(|()| packed.finish())
        .expect("memory takes every byte")
}

fn text(response: &mut http::Response<ureq::Body>) -> Result<String, ApiError> {
    response
        .body_mut()
        .read_to_string()
        .map_err(|e| unreachable_host(&e))
}

/// The class of a refusal that is not from an OAuth endpoint.
#[must_use]
pub fn classify(status: u16) -> ErrorClass {
    match status {
        401 => ErrorClass::Auth,
        403 => ErrorClass::Permission,
        404 => ErrorClass::NotFound,
        409 | 422 => ErrorClass::Conflict,
        413 => ErrorClass::Limit,
        426 => ErrorClass::Upgrade,
        429 | 500..=599 => ErrorClass::Retry,
        _ => ErrorClass::Other,
    }
}

/// `https`, or this machine.
pub(crate) fn is_private(url: &Url) -> bool {
    let is_local = match url.host() {
        Some(Host::Domain(d)) => d == "localhost",
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        None => return false,
    };
    url.scheme() == "https" || (url.scheme() == "http" && is_local)
}

fn wait_before_retry(status: u16, body: &str) -> Option<Duration> {
    if status != 429 {
        return None;
    }
    let body: Value = serde_json::from_str(body).ok()?;
    // The server rounds down, so 0 still means "not yet".
    let wait = Duration::from_secs(body["retry_after_secs"].as_u64()?.max(1));
    (wait <= LONGEST_WAIT).then_some(wait)
}

fn refusal(status: u16, body: &str) -> ApiError {
    let body: Value = serde_json::from_str(body).unwrap_or_default();
    let field = |name: &str| body[name].as_str().map(str::to_owned);
    // `/data` puts a sentence where the other doors put a code.
    let (code, sentence) = match field("error") {
        Some(e) if e.contains(' ') => (None, Some(e)),
        e => (e, None),
    };
    // Waiting does not bring back an allowance that is spent for the month.
    let is_quota = code
        .as_ref()
        .is_some_and(|c| c.ends_with("_quota_exceeded"));
    let code = code.unwrap_or_else(|| format!("http_{status}"));
    ApiError {
        status: Some(status),
        message: field("error_description")
            .or_else(|| field("message"))
            .or_else(|| field("reason"))
            .or_else(|| body.as_str().map(str::to_owned))
            .or(sentence)
            .unwrap_or_else(|| bare_message(status, &code)),
        code,
        hint: body["retry_after_secs"].as_u64().map(|s| match s / 86_400 {
            0 => format!("try again in {} seconds", s.max(1)),
            days => format!("try again in {} days", days + 1),
        }),
        class: if is_quota {
            ErrorClass::Limit
        } else {
            classify(status)
        },
    }
}

fn unreachable_host(e: &ureq::Error) -> ApiError {
    ApiError {
        status: None,
        code: "network".into(),
        message: format!("the server could not be reached: {e}"),
        hint: None,
        class: ErrorClass::Retry,
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use serde::Deserialize;
    use test_server::{Response, TestServer};

    #[derive(Debug, Deserialize, PartialEq)]
    struct Thing {
        id: u32,
    }

    fn client(server: &TestServer) -> Client {
        Client::new(server.url(), "1.2.3").unwrap()
    }

    fn refused(status: u16, body: &'static str) -> ApiError {
        let server = TestServer::start(move |_| Response::new(status, body));
        client(&server).get_json::<Thing>("/x").unwrap_err()
    }

    #[test]
    fn sends_the_cli_user_agent() {
        let server = TestServer::start(|_| Response::new(200, r#"{"id":1}"#));
        let _: Thing = client(&server).get_json("/x").unwrap();
        let expected = format!(
            "mycorr-cli/1.2.3 ({}; {})",
            std::env::consts::OS,
            std::env::consts::ARCH
        );
        assert_eq!(server.requests()[0].headers["user-agent"], expected);
    }

    #[test]
    fn the_token_goes_to_its_own_host_only() {
        let home = TestServer::start(|_| Response::new(200, r#"{"id":1}"#));
        let other = TestServer::start(|_| Response::new(200, r#"{"id":1}"#));
        let client = client(&home).with_token("secret".into());
        let _: Thing = client.get_json("/x").unwrap();
        let _: Thing = client.post_json("/x", &1).unwrap();
        let _: Thing = client
            .post_form(&format!("{}/x", other.url()), &[])
            .unwrap();
        for request in home.requests() {
            assert_eq!(request.headers["authorization"], "Bearer secret");
        }
        assert!(!other.requests()[0].headers.contains_key("authorization"));
    }

    /// `/data` answers with a sentence where the other doors send a code.
    #[test]
    fn a_sentence_in_error_is_the_message_and_not_a_code() {
        let e = refused(403, r#"{"status":403,"error":"Forbidden: not yours"}"#);
        assert_eq!(
            (e.code.as_str(), e.message.as_str()),
            ("http_403", "Forbidden: not yours")
        );
    }

    #[test]
    fn a_spent_allowance_is_a_limit_and_not_worth_a_retry() {
        let e = refused(
            429,
            r#"{"error":"egress_quota_exceeded","retry_after_secs":900000}"#,
        );
        assert_eq!(e.class, ErrorClass::Limit);
    }

    #[test]
    fn only_a_large_write_is_compressed() {
        let server = TestServer::start(|_| Response::new(200, r#"{"id":1}"#));
        let client = client(&server);
        let (large, small) = ("a".repeat(3 << 20), "a".repeat(1 << 20));
        for (path, body) in [("/write", &large), ("/write", &small), ("/x", &large)] {
            let _: Thing = client.post_json(path, body).unwrap();
        }
        let seen = server.requests();
        let encoding = |i: usize| seen[i].headers.get("content-encoding").map(String::as_str);
        assert_eq!([0, 1, 2].map(encoding), [Some("gzip"), None, None]);
        assert!(seen[0].bytes.len() < 100_000, "{}", seen[0].bytes.len());
        assert_eq!(seen[0].body, format!("\"{large}\""));
    }

    #[test]
    fn a_redirect_is_not_followed() {
        let other = TestServer::start(|_| Response::new(200, r#"{"id":1}"#));
        let target = other.url().to_owned();
        let home = TestServer::start(move |_| Response::new(302, "").header("location", &target));
        let e = client(&home).get_json::<Thing>("/x").unwrap_err();
        assert_eq!((e.status, e.code.as_str()), (Some(302), "http_302"));
        assert!(other.requests().is_empty());
    }

    #[test]
    fn plain_http_is_for_this_machine_only() {
        for host in [
            "http://space.mycorr.app",
            "space.mycorr.app",
            "ftp://localhost",
            "",
        ] {
            let e = Client::new(host, "1").err().expect(host);
            assert_eq!(
                (e.class, e.code.as_str()),
                (ErrorClass::Usage, "invalid_host")
            );
        }
        for host in [
            "https://space.mycorr.app",
            "http://localhost:3000",
            "http://[::1]:3000",
        ] {
            assert!(Client::new(host, "1").is_ok(), "{host}");
        }
        let client = Client::new("https://space.mycorr.app", "1").unwrap();
        let e = client
            .post_form::<Thing>("http://example.com/token", &[])
            .unwrap_err();
        assert_eq!(e.code, "invalid_url");
    }

    #[test]
    fn a_401_invalid_token_is_auth_class_with_the_server_code() {
        let e = refused(401, r#"{"error":"invalid_token"}"#);
        assert_eq!(
            (e.class, e.code.as_str(), e.status),
            (ErrorClass::Auth, "invalid_token", Some(401))
        );
    }

    #[test]
    fn a_426_is_upgrade_class_and_keeps_the_server_message() {
        let e = refused(
            426,
            r#"{"error":"cli_too_old","message":"Install 0.4 or later."}"#,
        );
        assert_eq!(
            (e.class, e.message.as_str()),
            (ErrorClass::Upgrade, "Install 0.4 or later.")
        );
    }

    #[test]
    fn an_unknown_code_falls_back_to_its_status_class() {
        let e = refused(403, r#"{"error":"brand_new_reason"}"#);
        assert_eq!(
            (e.class, e.code.as_str()),
            (ErrorClass::Permission, "brand_new_reason")
        );
    }

    #[test]
    fn a_non_json_error_body_becomes_http_status() {
        let e = refused(502, "<html>bad gateway</html>");
        assert_eq!((e.class, e.code.as_str()), (ErrorClass::Retry, "http_502"));
        assert!(!e.message.contains("html"), "{}", e.message);
    }

    #[test]
    fn statuses_map_to_their_documented_classes() {
        use ErrorClass::*;
        let expected = [
            (400, Other),
            (401, Auth),
            (403, Permission),
            (404, NotFound),
            (409, Conflict),
            (422, Conflict),
            (413, Limit),
            (426, Upgrade),
            (429, Retry),
            (500, Retry),
            (503, Retry),
        ];
        for (status, class) in expected {
            assert_eq!(classify(status), class, "{status}");
        }
    }

    #[test]
    fn a_notice_header_is_collected_once() {
        let server = TestServer::start(|_| {
            Response::new(200, r#"{"id":1}"#).header("x-mycorr-cli-notice", "0.9 is out")
        });
        let client = client(&server);
        for _ in 0..2 {
            let _: Thing = client.get_json("/x").unwrap();
        }
        assert_eq!(client.notices(), ["0.9 is out"]);
    }

    #[test]
    fn the_server_version_is_recorded_from_a_refusal_and_kept_when_absent() {
        let server = TestServer::start(|r| match r.path.as_str() {
            "/old" => Response::new(401, "{}").header("x-mycorr-server-version", "v0.235.0"),
            _ => Response::new(401, "{}"),
        });
        let client = client(&server);
        assert_eq!(client.server_version(), None);
        for path in ["/old", "/bare"] {
            let _ = client.get_json::<Thing>(path);
            assert_eq!(client.server_version().as_deref(), Some("v0.235.0"));
        }
    }

    #[test]
    fn unknown_response_fields_are_ignored() {
        let server = TestServer::start(|_| Response::new(200, r#"{"id":7,"new":{"a":1}}"#));
        assert_eq!(client(&server).get_json::<Thing>("/x"), Ok(Thing { id: 7 }));
    }

    #[test]
    fn an_empty_success_reads_as_unit() {
        let server = TestServer::start(|_| Response::new(200, ""));
        assert_eq!(client(&server).post_form::<()>("/revoke", &[]), Ok(()));
    }

    #[test]
    fn a_success_with_another_shape_is_not_a_crash() {
        let e = refused(200, "<html>a login page</html>");
        assert_eq!(
            (e.class, e.code.as_str()),
            (ErrorClass::Other, "unexpected_response")
        );
    }

    #[test]
    fn a_429_waits_at_least_a_second_and_tries_once_more() {
        let calls = AtomicUsize::new(0);
        let server = TestServer::start(move |_| match calls.fetch_add(1, Ordering::SeqCst) {
            0 => Response::new(
                429,
                r#"{"error":"rate_limit_exceeded","retry_after_secs":0}"#,
            ),
            _ => Response::new(200, r#"{"id":1}"#),
        });
        let start = std::time::Instant::now();
        assert_eq!(client(&server).get_json::<Thing>("/x"), Ok(Thing { id: 1 }));
        assert!(start.elapsed() >= Duration::from_secs(1));
        assert_eq!(server.requests().len(), 2);
    }

    #[test]
    fn a_long_429_is_reported_instead_of_waited_out() {
        let e = refused(
            429,
            r#"{"error":"rate_limit_exceeded","retry_after_secs":3600}"#,
        );
        assert_eq!(e.class, ErrorClass::Retry);
        assert_eq!(e.hint.as_deref(), Some("try again in 3600 seconds"));
    }

    #[test]
    fn a_refused_connection_is_retry_class_code_network() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let client = Client::new(&format!("http://127.0.0.1:{port}"), "1").unwrap();
        let e = client.get_json::<Thing>("/x").unwrap_err();
        assert_eq!(
            (e.class, e.code.as_str(), e.status),
            (ErrorClass::Retry, "network", None)
        );
    }

    #[test]
    fn a_server_that_never_answers_is_retry_class() {
        let server = TestServer::start(|_| {
            thread::sleep(Duration::from_secs(3));
            Response::new(200, "{}")
        });
        let client = Client::with_timeout(server.url(), "1", Duration::from_millis(200)).unwrap();
        let e = client.get_json::<Thing>("/x").unwrap_err();
        assert_eq!((e.class, e.code.as_str()), (ErrorClass::Retry, "network"));
    }
}
