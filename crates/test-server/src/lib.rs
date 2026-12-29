//! A local HTTP server for tests: a closure answers, and every request is kept.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use flate2::read::GzDecoder;

#[derive(Debug, Clone)]
pub struct Request {
    pub method: String,
    pub path: String,
    /// Names are lowercase.
    pub headers: HashMap<String, String>,
    /// The body as text, unpacked when it came as gzip, with anything else replaced.
    pub body: String,
    /// The body as it was sent.
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct Response {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    is_cut: bool,
}

impl Response {
    pub fn new(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: body.into(),
            is_cut: false,
        }
    }

    /// Promises more bytes than it sends, like a connection that drops.
    #[must_use]
    pub fn cut(mut self) -> Self {
        self.is_cut = true;
        self
    }

    #[must_use]
    pub fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
}

pub struct TestServer {
    url: String,
    seen: Arc<Mutex<Vec<Request>>>,
}

impl TestServer {
    /// Serves until the test process ends.
    ///
    /// # Panics
    /// When no local port can be bound.
    pub fn start(answer: impl Fn(&Request) -> Response + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a free local port");
        let url = format!("http://{}", listener.local_addr().expect("a bound address"));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (log, answer) = (Arc::clone(&seen), Arc::new(answer));
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let (log, answer) = (Arc::clone(&log), Arc::clone(&answer));
                thread::spawn(move || serve(&stream, &log, answer.as_ref()));
            }
        });
        Self { url, seen }
    }

    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    #[must_use]
    pub fn requests(&self) -> Vec<Request> {
        self.seen
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

fn serve(mut stream: &TcpStream, log: &Mutex<Vec<Request>>, answer: &dyn Fn(&Request) -> Response) {
    let Some(request) = read(stream) else { return };
    log.lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push(request.clone());
    let r = answer(&request);
    let mut head = format!(
        "HTTP/1.1 {} Test\r\nconnection: close\r\ncontent-length: {}\r\n",
        r.status,
        r.body.len() + usize::from(r.is_cut)
    );
    for (name, value) in &r.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    // A client that hung up early is the client's test to judge.
    let _ = write!(stream, "{head}\r\n").and_then(|()| stream.write_all(&r.body));
}

fn read(stream: &TcpStream) -> Option<Request> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let mut first = line.split_whitespace();
    let (method, path) = (first.next()?.to_owned(), first.next()?.to_owned());
    let mut headers = HashMap::new();
    loop {
        line.clear();
        reader.read_line(&mut line).ok()?;
        let Some((name, value)) = line.trim_end().split_once(':') else {
            break;
        };
        headers.insert(name.to_lowercase(), value.trim().to_owned());
    }
    let length = headers
        .get("content-length")
        .and_then(|l| l.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0; length];
    reader.read_exact(&mut body).ok()?;
    let mut unpacked = Vec::new();
    let text = if headers.get("content-encoding").is_some_and(|e| e == "gzip") {
        GzDecoder::new(&body[..]).read_to_end(&mut unpacked).ok()?;
        &unpacked
    } else {
        &body
    };
    Some(Request {
        method,
        path,
        headers,
        body: String::from_utf8_lossy(text).into_owned(),
        bytes: body,
    })
}
