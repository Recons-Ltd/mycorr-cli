//! The address on this machine that the browser returns to after consent.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Ipv4Addr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

use url::Url;

use crate::error::{ApiError, ErrorClass};
use crate::oauth::class_of;

const POLL: Duration = Duration::from_millis(20);
const LONGEST_REQUEST: u64 = 16 * 1024;

pub struct Listener {
    listener: TcpListener,
    redirect_uri: String,
}

impl Listener {
    /// # Errors
    /// When no local port is free.
    pub fn bind() -> Result<Self, ApiError> {
        let open = || -> io::Result<Self> {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
            listener.set_nonblocking(true)?;
            Ok(Self {
                redirect_uri: format!("http://{}/callback", listener.local_addr()?),
                listener,
            })
        };
        open().map_err(|e| failed(&e))
    }

    #[must_use]
    pub fn redirect_uri(&self) -> &str {
        &self.redirect_uri
    }

    /// Waits for the browser to come back with a code for `state`.
    ///
    /// Anything else that calls, such as another web page guessing the port,
    /// is turned away without ending the login.
    ///
    /// # Errors
    /// When the person declines, the server refuses, or `timeout` passes.
    pub fn wait(self, state: &str, timeout: Duration) -> Result<String, ApiError> {
        let deadline = Instant::now() + timeout;
        let state: Arc<str> = state.into();
        let (sender, answers) = mpsc::channel();
        while Instant::now() < deadline {
            match self.listener.accept() {
                // Browsers open spare connections and send nothing on them, so
                // each gets its own thread and none can hold up the real one.
                Ok((stream, _)) => {
                    let (sender, state) = (sender.clone(), Arc::clone(&state));
                    let left = deadline.saturating_duration_since(Instant::now());
                    thread::spawn(move || {
                        if let Some(answer) = serve(&stream, &state, left) {
                            // Fails only when another connection already answered.
                            let _ = sender.send(answer);
                        }
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) if e.kind() == io::ErrorKind::ConnectionAborted => {}
                Err(e) => return Err(failed(&e)),
            }
            match answers.recv_timeout(POLL) {
                Ok(answer) => return answer,
                Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => {}
            }
        }
        Err(ApiError {
            status: None,
            code: "login_timed_out".into(),
            message: "nobody finished signing in from the browser".into(),
            hint: Some(
                "on a machine with no browser, set MYCORR_TOKEN to a token from the app".into(),
            ),
            class: ErrorClass::Auth,
        })
    }
}

/// Answers one connection. `None` when it was not the login coming back.
fn serve(
    mut stream: &TcpStream,
    state: &str,
    timeout: Duration,
) -> Option<Result<String, ApiError>> {
    // An accepted socket inherits the listener's mode on some systems.
    stream.set_nonblocking(false).ok()?;
    stream
        .set_read_timeout(Some(timeout.max(Duration::from_millis(1))))
        .ok()?;
    let mut reader = BufReader::new(stream.take(LONGEST_REQUEST));
    let mut first = Vec::new();
    reader.read_until(b'\n', &mut first).ok()?;
    // Closing a socket with unread headers resets it before the page is shown.
    // They can hold any bytes and are not worth losing the login over.
    let mut header = Vec::new();
    while reader.read_until(b'\n', &mut header).is_ok_and(|n| n > 2) {
        header.clear();
    }

    let answer = parse(&String::from_utf8_lossy(&first), state);
    let (status, text) = match &answer {
        Some(Ok(_)) => ("200 OK", "You are signed in. You can close this tab."),
        Some(Err(_)) => (
            "200 OK",
            "You are not signed in. You can close this tab and look at the terminal.",
        ),
        None => ("404 Not Found", "Nothing here."),
    };
    let page =
        format!("<!doctype html><meta charset=utf-8><title>Mycorr CLI</title><p>{text}</p>\n");
    // The login has its answer even when the browser is already gone.
    let _ = write!(
        stream,
        "HTTP/1.1 {status}\r\ncontent-type: text/html; charset=utf-8\r\ncontent-length: {}\r\n\
         cache-control: no-store\r\nreferrer-policy: no-referrer\r\nconnection: close\r\n\r\n{page}",
        page.len()
    );
    answer
}

fn parse(request_line: &str, state: &str) -> Option<Result<String, ApiError>> {
    let target = request_line.strip_prefix("GET ")?.split(' ').next()?;
    let url = Url::parse("http://127.0.0.1").ok()?.join(target).ok()?;
    if url.path() != "/callback" {
        return None;
    }
    let param = |name: &str| {
        let (_, value) = url.query_pairs().find(|(key, _)| key == name)?;
        Some(value.into_owned())
    };
    if param("state")? != state {
        return None;
    }
    if let Some(code) = param("code") {
        return Some(Ok(code));
    }
    let error = param("error")?;
    Some(Err(ApiError {
        status: None,
        message: param("error_description")
            .unwrap_or_else(|| format!("signing in was refused: {error}")),
        hint: None,
        class: class_of(&error, ErrorClass::Auth),
        code: error,
    }))
}

fn failed(e: &io::Error) -> ApiError {
    ApiError {
        status: None,
        code: "loopback_failed".into(),
        message: format!("could not listen for the browser on this machine: {e}"),
        hint: None,
        class: ErrorClass::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a browser does with the address it is redirected to.
    fn visit(url: &str) -> String {
        let url = Url::parse(url).unwrap();
        let mut stream =
            TcpStream::connect((url.host_str().unwrap(), url.port().unwrap())).unwrap();
        let target = format!("{}?{}", url.path(), url.query().unwrap_or_default());
        write!(
            stream,
            "GET {target} HTTP/1.1\r\nhost: x\r\naccept: */*\r\n\r\n"
        )
        .unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        answer
    }

    fn login(visits: &'static [&'static str]) -> (Result<String, ApiError>, Vec<String>) {
        let listener = Listener::bind().unwrap();
        let base = listener.redirect_uri().to_owned();
        let browser = thread::spawn(move || {
            visits
                .iter()
                .map(|q| visit(&format!("{base}{q}")))
                .collect()
        });
        let result = listener.wait("good", Duration::from_secs(5));
        (result, browser.join().unwrap())
    }

    #[test]
    fn the_listener_is_on_this_machine_only() {
        let listener = Listener::bind().unwrap();
        assert!(listener.redirect_uri().starts_with("http://127.0.0.1:"));
        assert!(listener.redirect_uri().ends_with("/callback"));
    }

    #[test]
    fn the_listener_returns_the_code_for_its_state() {
        let (result, pages) = login(&["?code=a%2Bb&state=good"]);
        assert_eq!(result.unwrap(), "a+b");
        assert!(pages[0].contains("You are signed in"), "{}", pages[0]);
    }

    #[test]
    fn the_listener_refuses_another_state_and_keeps_waiting() {
        let (result, pages) = login(&[
            "?code=evil&state=bad",
            "?code=evil",
            "?error=access_denied&state=bad",
            "/other?code=evil&state=good",
            "?code=real&state=good",
        ]);
        assert_eq!(result.unwrap(), "real");
        for page in &pages[..4] {
            assert!(page.starts_with("HTTP/1.1 404"), "{page}");
        }
    }

    #[test]
    fn the_listener_surfaces_access_denied_with_its_description() {
        let (result, pages) =
            login(&["?error=access_denied&error_description=%3Cb%3EYou+said+no&state=good"]);
        let e = result.unwrap_err();
        assert_eq!(
            (e.class, e.code.as_str(), e.message.as_str()),
            (ErrorClass::Auth, "access_denied", "<b>You said no")
        );
        assert!(!pages[0].contains("<b>"), "{}", pages[0]);
    }

    #[test]
    fn a_silent_connection_does_not_hold_up_the_login() {
        let listener = Listener::bind().unwrap();
        let uri = listener.redirect_uri().to_owned();
        let url = Url::parse(&uri).unwrap();
        let _silent = TcpStream::connect(("127.0.0.1", url.port().unwrap())).unwrap();
        let browser = thread::spawn(move || visit(&format!("{uri}?code=c&state=good")));
        let start = Instant::now();
        assert_eq!(listener.wait("good", Duration::from_secs(5)).unwrap(), "c");
        assert!(start.elapsed() < Duration::from_secs(2));
        browser.join().unwrap();
    }

    #[test]
    fn a_header_that_is_not_text_does_not_lose_the_code() {
        let listener = Listener::bind().unwrap();
        let port = Url::parse(listener.redirect_uri()).unwrap().port().unwrap();
        let browser = thread::spawn(move || {
            let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
            stream
                .write_all(b"GET /callback?code=c&state=good HTTP/1.1\r\ncookie: a=\xe9\r\n\r\n")
                .unwrap();
            let mut page = String::new();
            stream.read_to_string(&mut page).unwrap();
            page
        });
        assert_eq!(listener.wait("good", Duration::from_secs(2)).unwrap(), "c");
        assert!(browser.join().unwrap().contains("You are signed in"));
    }

    #[test]
    fn the_listener_times_out() {
        let e = Listener::bind()
            .unwrap()
            .wait("good", Duration::from_millis(100))
            .unwrap_err();
        assert_eq!(
            (e.class, e.code.as_str()),
            (ErrorClass::Auth, "login_timed_out")
        );
        assert!(e.hint.unwrap().contains("MYCORR_TOKEN"));
    }
}
