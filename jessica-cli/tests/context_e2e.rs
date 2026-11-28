//! End-to-end acceptance for context compression on the one-shot CLI path.
//!
//! Compression is opt-in through `[context].enabled`. These tests run the real
//! binary against a scripted provider with trace persistence configured but no
//! `[context]` section, and prove the default path still issues exactly one
//! model request per turn: no summary request, no compressed marker, and a
//! trace that verifies and replays without a provider.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use jessica_memory::EventStore;
use serde_json::Value;

/// Overall budget for one child process.
const CHILD_TIMEOUT: Duration = Duration::from_secs(30);
/// Overall budget for the mock server to observe one request.
const SERVER_TIMEOUT: Duration = Duration::from_secs(20);
/// Fragment that identifies the engine's background summary request.
const SUMMARY_REQUEST_MARKER: &str = "You compress conversation history";
/// Marker that identifies a compressed-context summary message.
const COMPRESSED_CONTEXT_MARKER: &str = "[jessica:compressed-context]";

/// Temporary directory removed when the test finishes.
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "jessica-context-e2e-{label}-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("temporary workspace must be created");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[test]
fn default_context_sends_one_request_and_trace_replays() {
    let workspace = TempDir::new("default-context");
    let config = workspace.path.join("harness.toml");
    std::fs::write(
        &config,
        "[budget]\nmax_rounds = 4\nmax_tokens = 100000\n\n\
         [events]\npath = \"events.db\"\n",
    )
    .expect("configuration must be written");

    let (output, requests) = run_turn(
        &workspace.path,
        &config,
        "hello default context",
        "default context answer",
    );
    assert_success(&output);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("default context answer"),
        "the scripted answer is missing:\n{stdout}"
    );
    assert_eq!(
        requests.len(),
        1,
        "compression disabled by default must issue exactly one request"
    );
    assert!(
        !requests[0].contains(SUMMARY_REQUEST_MARKER),
        "the default path must not request a summary"
    );
    assert!(
        !requests[0].contains(COMPRESSED_CONTEXT_MARKER),
        "the default path must not carry a compressed marker"
    );

    let messages = request_messages(&requests[0]);
    assert_eq!(
        messages.len(),
        2,
        "the default request is the system prompt plus the user turn"
    );
    assert_eq!(messages[0]["role"], "system");
    assert_eq!(messages[1]["role"], "user");
    assert_eq!(messages[1]["content"], "hello default context");

    // The one-shot CLI exits through `std::process::exit` without dropping its
    // event store, so a non-empty WAL sidecar remains. The read-only audit open
    // deliberately rejects that state; reopen once read-write to checkpoint, as
    // its error message instructs, before auditing the trace.
    drop(
        EventStore::open(workspace.path.join("events.db"))
            .expect("event store must reopen to checkpoint the WAL"),
    );

    let verified = run_trace_verify(&workspace.path, &config);
    let stdout = String::from_utf8_lossy(&verified.stdout);
    let stderr = String::from_utf8_lossy(&verified.stderr);
    assert!(
        verified.status.success(),
        "an uncompressed turn must verify and replay\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    let report: Value = serde_json::from_str(&stdout).expect("trace report must be JSON");
    let turns = report["turns"]
        .as_array()
        .expect("the trace report must carry turns");
    assert_eq!(turns.len(), 1, "one prompt must record one turn");
    assert_eq!(turns[0]["status"], "ok");
    assert_eq!(turns[0]["replay"]["status"], "ok");
}

/// Runs one prompt turn against a scripted text response.
fn run_turn(
    workspace: &Path,
    config: &Path,
    prompt: &str,
    response: &str,
) -> (Output, Vec<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("mock server must bind");
    let address = listener.local_addr().expect("mock server address");
    let body = text_response(response);
    let server = thread::spawn(move || serve_once(listener, body));

    let mut child = Command::new(env!("CARGO_BIN_EXE_jessica"))
        .current_dir(workspace)
        .env_remove("JESSICA_PROVIDER")
        .env("OPENAI_API_KEY", "test-key")
        .env("OPENAI_BASE_URL", format!("http://{address}/v1"))
        .env("OPENAI_MODEL", "test-model")
        .arg("--config")
        .arg(config)
        .arg(prompt)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("CLI must start");

    let status = wait_with_timeout(&mut child);
    let mut output = child
        .wait_with_output()
        .expect("CLI output must be collected");
    output.status = status;
    let requests = server.join().expect("mock server must finish");
    (output, requests)
}

/// Runs `trace verify --all --replay --json` without provider configuration.
fn run_trace_verify(workspace: &Path, config: &Path) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_jessica"))
        .current_dir(workspace)
        .env_remove("JESSICA_PROVIDER")
        .env_remove("OPENAI_API_KEY")
        .env_remove("OPENAI_BASE_URL")
        .env_remove("OPENAI_MODEL")
        .arg("--config")
        .arg(config)
        .arg("trace")
        .arg("verify")
        .arg("--all")
        .arg("--replay")
        .arg("--json")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("CLI must start");

    let status = wait_with_timeout(&mut child);
    let mut output = child
        .wait_with_output()
        .expect("CLI output must be collected");
    output.status = status;
    output
}

/// Asserts that a child exited successfully, printing its output on failure.
fn assert_success(output: &Output) {
    assert!(
        output.status.success(),
        "CLI failed with {}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Parses the `messages` array from an OpenAI request body.
fn request_messages(body: &str) -> Vec<Value> {
    let parsed: Value = serde_json::from_str(body).expect("request body must be JSON");
    parsed["messages"]
        .as_array()
        .expect("request body must contain messages")
        .clone()
}

/// Waits for the child, killing it when the overall budget expires.
fn wait_with_timeout(child: &mut Child) -> std::process::ExitStatus {
    let deadline = Instant::now() + CHILD_TIMEOUT;
    loop {
        if let Some(status) = child.try_wait().expect("CLI status must be readable") {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("CLI exceeded {CHILD_TIMEOUT:?}");
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// Serves one scripted response and returns the request bodies observed.
fn serve_once(listener: TcpListener, response: String) -> Vec<String> {
    listener
        .set_nonblocking(true)
        .expect("listener must become non-blocking");
    let deadline = Instant::now() + SERVER_TIMEOUT;
    let mut bodies = Vec::new();

    while bodies.is_empty() && Instant::now() < deadline {
        match listener.accept() {
            Ok((mut stream, _)) => {
                stream
                    .set_nonblocking(false)
                    .expect("connection must become blocking");
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .expect("read timeout must be set");
                if let Some(body) = read_request(&mut stream) {
                    stream
                        .write_all(response.as_bytes())
                        .expect("response must be written");
                    stream.flush().expect("response must be flushed");
                    bodies.push(body);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("mock server accept failed: {error}"),
        }
    }

    bodies
}

/// Reads one HTTP request and returns its body.
fn read_request(stream: &mut TcpStream) -> Option<String> {
    let mut data = Vec::new();
    let mut buffer = [0_u8; 4096];

    let header_end = loop {
        if let Some(position) = data.windows(4).position(|window| window == b"\r\n\r\n") {
            break position + 4;
        }
        let read = stream.read(&mut buffer).ok()?;
        if read == 0 {
            return None;
        }
        data.extend_from_slice(&buffer[..read]);
    };

    let headers = String::from_utf8_lossy(&data[..header_end]).to_ascii_lowercase();
    let content_length = headers
        .lines()
        .find_map(|line| line.strip_prefix("content-length:"))
        .map(|value| value.trim().parse::<usize>().unwrap_or(0))
        .unwrap_or(0);

    while data.len() < header_end + content_length {
        let read = stream.read(&mut buffer).ok()?;
        if read == 0 {
            break;
        }
        data.extend_from_slice(&buffer[..read]);
    }

    let body_end = (header_end + content_length).min(data.len());
    Some(String::from_utf8_lossy(&data[header_end..body_end]).into_owned())
}

/// Returns one SSE response carrying `content` and a stop finish reason.
fn text_response(content: &str) -> String {
    let payloads = [content_chunk(content), finish_chunk("stop")];
    let mut body = String::new();
    for payload in payloads {
        body.push_str("data: ");
        body.push_str(&payload);
        body.push_str("\n\n");
    }
    body.push_str("data: [DONE]\n\n");

    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

/// Returns one finish chunk with the given reason.
fn finish_chunk(reason: &str) -> String {
    serde_json::json!({
        "choices": [{"index": 0, "delta": {}, "finish_reason": reason}]
    })
    .to_string()
}

/// Returns one content delta chunk.
fn content_chunk(content: &str) -> String {
    serde_json::json!({
        "choices": [{
            "index": 0,
            "delta": {"content": content},
            "finish_reason": null
        }]
    })
    .to_string()
}
