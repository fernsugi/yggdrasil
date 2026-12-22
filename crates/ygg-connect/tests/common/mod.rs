//! Helpers for the connector tests.

#![allow(dead_code)]

pub mod flaky;
pub mod guest;
pub mod world;

use std::collections::BTreeMap;
use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use ygg_connect::SecretSource;

/// Say that a test does not run here, or fail when it must run.
pub fn skipped(reason: &str) {
    let required = std::env::var("YGG_REQUIRE_INTEGRATION").is_ok_and(|v| v == "1");
    assert!(!required, "YGG_REQUIRE_INTEGRATION=1, but {reason}");
    println!("skipped: {reason}");
}

/// Secrets from a map.
#[derive(Default)]
pub struct MapSecrets(pub BTreeMap<String, String>);

#[async_trait]
impl SecretSource for MapSecrets {
    async fn get(&self, name: &str) -> ygg_core::Result<Option<String>> {
        Ok(self.0.get(name).cloned())
    }
}

#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Write for Buffer {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn log_buffer() -> &'static Buffer {
    static LOG: OnceLock<Buffer> = OnceLock::new();
    LOG.get_or_init(|| {
        let buffer = Buffer::default();
        let writer = buffer.clone();
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .init();
        buffer
    })
}

/// Start to record the log of this test program.
pub fn record_logs() {
    log_buffer();
}

/// Everything in the log, also the lines of the libraries.
pub fn all_logs() -> String {
    let bytes = log_buffer().0.lock().unwrap().clone();
    String::from_utf8_lossy(&bytes).into_owned()
}

/// The log lines about one connector. Each test uses its own name.
pub fn logs_of(connector: &str) -> Vec<String> {
    let mark = format!("connector={connector}");
    all_logs()
        .lines()
        .filter(|l| l.split_whitespace().any(|w| w == mark))
        .map(str::to_string)
        .collect()
}

/// The requests that a test server got.
pub type Seen = Arc<Mutex<Vec<String>>>;

/// A tiny HTTP server on a loopback port. It answers a request with what
/// `answer` gives for its head (request line and headers). Gives the address
/// (`127.0.0.1:port`) and the requests it saw, with their bodies.
pub async fn server(answer: impl Fn(&str) -> Vec<u8> + Send + Sync + 'static) -> (String, Seen) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let seen: Seen = Arc::default();
    let log = seen.clone();
    let answer = Arc::new(answer);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let (log, answer) = (log.clone(), answer.clone());
            tokio::spawn(async move {
                let mut got = Vec::new();
                let mut buf = [0u8; 4096];
                loop {
                    let text = String::from_utf8_lossy(&got).into_owned();
                    if let Some((head, body)) = text.split_once("\r\n\r\n") {
                        let want = head
                            .lines()
                            .find_map(|l| {
                                l.to_ascii_lowercase()
                                    .strip_prefix("content-length:")
                                    .and_then(|v| v.trim().parse::<usize>().ok())
                            })
                            .unwrap_or(0);
                        if body.len() >= want {
                            log.lock().unwrap().push(text.clone());
                            let reply = answer(head);
                            if reply.is_empty() {
                                // No answer at all: the client must give up.
                                std::future::pending::<()>().await;
                            }
                            let _ = socket.write_all(&reply).await;
                            let _ = socket.shutdown().await;
                            return;
                        }
                    }
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => got.extend_from_slice(&buf[..n]),
                    }
                }
            });
        }
    });
    (addr, seen)
}

/// An HTTP answer with a body.
pub fn http(status: &str, headers: &str, body: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n{headers}\r\n{body}",
        body.len()
    )
    .into_bytes()
}
