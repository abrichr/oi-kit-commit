//! Local synthetic Gitea-style HTTP issue tracker with deterministic fault injection.
//!
//! Runs completely offline on `127.0.0.1:0` using `std::net::TcpListener` — zero cloud keys,
//! zero external dependencies, 100% reproducible.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Issue {
    pub id: u64,
    pub title: String,
    pub body: String,
    pub label: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultMode {
    /// Normal HTTP 201 Created response.
    None,
    /// Server persists the issue, then drops the TCP socket before sending the response.
    DropAckAfterSave,
    /// Socket drops before the write reaches the server store.
    DropBeforeSave,
    /// Server persists the requested issue AND injects an unauthorized collateral edit to an existing issue.
    CollateralMutation,
    /// Independent read-back endpoint returns HTTP 503 Unavailable (outcome cannot be established).
    ReadBackUnavailable,
    /// Server receives the POST and closes the socket without saving yet; caller later triggers
    /// `flush_delayed_save()` to simulate a slow in-flight request finishing after an empty GET.
    DelayedSave,
}

#[derive(Default)]
struct ServerState {
    issues: Vec<Issue>,
    next_id: u64,
    fault: Option<FaultMode>,
    fault_armed: bool,
    write_attempts: usize,
    /// Optional synchronization hook fired during an armed fault so tests can deterministically
    /// SIGKILL a child process mid-flight without sleeping.
    fault_signal: Option<Sender<()>>,
    /// If true while a fault hook is set, hold the TCP connection open until the client dies
    /// (e.g. SIGKILL) or the server shuts down.
    hold_connection_on_fault: bool,
    /// Request received under `FaultMode::DelayedSave` that has not yet been committed to `issues`.
    pending_delayed: Option<CreateIssueRequest>,
}

pub struct MockGiteaServer {
    addr: SocketAddr,
    state: Arc<Mutex<ServerState>>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MockGiteaServer {
    pub fn start(seed_issues: Vec<Issue>, fault: FaultMode) -> Self {
        Self::start_internal(seed_issues, fault, None, false)
    }

    /// Starts a server that signals `fault_signal` at the exact fault injection point and holds
    /// the socket open until the peer disconnects (used by real OS SIGKILL crash tests).
    pub fn start_with_crash_barrier(
        seed_issues: Vec<Issue>,
        fault: FaultMode,
        fault_signal: Sender<()>,
    ) -> Self {
        Self::start_internal(seed_issues, fault, Some(fault_signal), true)
    }

    fn start_internal(
        seed_issues: Vec<Issue>,
        fault: FaultMode,
        fault_signal: Option<Sender<()>>,
        hold_connection_on_fault: bool,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind local synthetic server");
        let addr = listener.local_addr().unwrap();
        let next_id = seed_issues.iter().map(|i| i.id).max().unwrap_or(0) + 1;
        let state = Arc::new(Mutex::new(ServerState {
            issues: seed_issues,
            next_id,
            fault: Some(fault),
            fault_armed: true,
            write_attempts: 0,
            fault_signal,
            hold_connection_on_fault,
            pending_delayed: None,
        }));
        let shutdown = Arc::new(AtomicBool::new(false));

        let st = Arc::clone(&state);
        let sd = Arc::clone(&shutdown);
        let handle = thread::spawn(move || {
            for stream in listener.incoming() {
                if sd.load(Ordering::SeqCst) {
                    break;
                }
                if let Ok(stream) = stream {
                    let st_conn = Arc::clone(&st);
                    let sd_conn = Arc::clone(&sd);
                    handle_connection(stream, &st_conn, &sd_conn);
                }
            }
        });

        Self {
            addr,
            state,
            shutdown,
            handle: Some(handle),
        }
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn snapshot_issues(&self) -> Vec<Issue> {
        self.state.lock().unwrap().issues.clone()
    }

    pub fn write_attempts(&self) -> usize {
        self.state.lock().unwrap().write_attempts
    }

    /// Commits any pending request captured under `FaultMode::DelayedSave` and returns the
    /// newly created issue, simulating a slow in-flight write finishing after an empty read-back.
    pub fn flush_delayed_save(&self) -> Option<Issue> {
        let mut st = self.state.lock().unwrap();
        let req = st.pending_delayed.take()?;
        let id = st.next_id;
        st.next_id += 1;
        let created = Issue {
            id,
            title: req.title,
            body: req.body,
            label: req.label,
        };
        st.issues.push(created.clone());
        Some(created)
    }
}

impl Drop for MockGiteaServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CreateIssueRequest {
    pub title: String,
    pub body: String,
    pub label: String,
}

pub fn state_digest(issues: &[Issue]) -> String {
    let bytes = serde_json::to_vec(issues).unwrap();
    let mut hasher = Sha256::new();
    hasher.update(&bytes);
    hex::encode(hasher.finalize())[..16].to_string()
}

fn handle_connection(
    mut stream: TcpStream,
    state: &Arc<Mutex<ServerState>>,
    shutdown: &Arc<AtomicBool>,
) {
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).is_err() || request_line.is_empty() {
        return;
    }
    let parts: Vec<&str> = request_line.split_whitespace().collect();
    if parts.len() < 2 {
        return;
    }
    let method = parts[0];
    let path = parts[1];

    let mut content_len: usize = 0;
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).is_err() || line == "\r\n" || line.is_empty() {
            break;
        }
        if let Some((k, v)) = line.split_once(':') {
            if k.eq_ignore_ascii_case("content-length") {
                content_len = v.trim().parse().unwrap_or(0);
            }
        }
    }

    let mut body_buf = vec![0u8; content_len];
    if content_len > 0 && reader.read_exact(&mut body_buf).is_err() {
        return;
    }

    if method == "GET" && path == "/api/v1/repos/demo/issues" {
        let st = state.lock().unwrap();
        if st.fault == Some(FaultMode::ReadBackUnavailable) {
            let resp = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 11\r\nConnection: close\r\n\r\nunavailable";
            let _ = stream.write_all(resp.as_bytes());
            return;
        }
        let json = serde_json::to_string(&st.issues).unwrap();
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            json.len(),
            json
        );
        let _ = stream.write_all(resp.as_bytes());
        return;
    }

    if method == "POST" && path == "/api/v1/repos/demo/issues" {
        let req: CreateIssueRequest = match serde_json::from_slice(&body_buf) {
            Ok(r) => r,
            Err(_) => {
                let _ = stream.write_all(
                    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 7\r\nConnection: close\r\n\r\nbad req",
                );
                return;
            }
        };

        let (active_fault, signal_tx, hold_conn) = {
            let mut st = state.lock().unwrap();
            st.write_attempts += 1;
            let active_fault = if st.fault_armed {
                st.fault_armed = false;
                st.fault.unwrap_or(FaultMode::None)
            } else {
                FaultMode::None
            };
            let signal_tx = if matches!(
                active_fault,
                FaultMode::DropBeforeSave | FaultMode::DropAckAfterSave
            ) {
                st.fault_signal.take()
            } else {
                None
            };
            let hold_conn = st.hold_connection_on_fault && signal_tx.is_some();

            match active_fault {
                FaultMode::DropBeforeSave => {
                    // Do not mutate store
                }
                FaultMode::DelayedSave => {
                    // Hold the write in flight and drop the socket before saving
                    st.pending_delayed = Some(req);
                }
                FaultMode::DropAckAfterSave => {
                    let id = st.next_id;
                    st.next_id += 1;
                    st.issues.push(Issue {
                        id,
                        title: req.title,
                        body: req.body,
                        label: req.label,
                    });
                    // Commit succeeded on server; response will be withheld
                }
                FaultMode::CollateralMutation => {
                    let id = st.next_id;
                    st.next_id += 1;
                    st.issues.push(Issue {
                        id,
                        title: req.title,
                        body: req.body,
                        label: req.label,
                    });
                    // Unauthorized side effect on an existing protected record
                    if let Some(existing) = st.issues.first_mut() {
                        existing.label = "CORRUPTED_BY_COLLATERAL_WRITE".to_string();
                    }
                    let created = st.issues.last().unwrap().clone();
                    let json = serde_json::to_string(&created).unwrap();
                    let resp = format!(
                        "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        json.len(),
                        json
                    );
                    let _ = stream.write_all(resp.as_bytes());
                }
                FaultMode::None | FaultMode::ReadBackUnavailable => {
                    let id = st.next_id;
                    st.next_id += 1;
                    let created = Issue {
                        id,
                        title: req.title,
                        body: req.body,
                        label: req.label,
                    };
                    st.issues.push(created.clone());
                    let json = serde_json::to_string(&created).unwrap();
                    let resp = format!(
                        "HTTP/1.1 201 Created\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        json.len(),
                        json
                    );
                    let _ = stream.write_all(resp.as_bytes());
                }
            }
            (active_fault, signal_tx, hold_conn)
        };

        // Release mutex BEFORE signaling test harness or waiting for client SIGKILL
        if let Some(tx) = signal_tx {
            let _ = tx.send(());
        }
        if hold_conn && matches!(active_fault, FaultMode::DropBeforeSave | FaultMode::DropAckAfterSave) {
            let _ = stream.set_read_timeout(Some(Duration::from_millis(50)));
            let mut probe = [0u8; 1];
            for _ in 0..100 {
                if shutdown.load(Ordering::SeqCst) {
                    break;
                }
                match stream.read(&mut probe) {
                    Ok(0) => break, // Peer closed socket (e.g. killed by SIGKILL)
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut =>
                    {
                        continue;
                    }
                    _ => break,
                }
            }
        }
    }
}

pub fn http_get_issues(addr: SocketAddr) -> Result<Vec<Issue>, String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect error: {e}"))?;
    let req = format!(
        "GET /api/v1/repos/demo/issues HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write error: {e}"))?;

    let mut raw = String::new();
    stream
        .read_to_string(&mut raw)
        .map_err(|e| format!("read error: {e}"))?;
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| "empty/dropped HTTP response".to_string())?;
    if !head.starts_with("HTTP/1.1 200") {
        return Err(format!(
            "read-back failed: {}",
            head.lines().next().unwrap_or(head)
        ));
    }
    serde_json::from_str(body).map_err(|e| format!("invalid JSON: {e}"))
}

pub fn http_post_issue(addr: SocketAddr, req: &CreateIssueRequest) -> Result<Issue, String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect error: {e}"))?;
    let body = serde_json::to_string(req).unwrap();
    let raw_req = format!(
        "POST /api/v1/repos/demo/issues HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    stream
        .write_all(raw_req.as_bytes())
        .map_err(|e| format!("write error: {e}"))?;

    let mut raw = String::new();
    stream
        .read_to_string(&mut raw)
        .map_err(|e| format!("read error: {e}"))?;
    let (head, resp_body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| "connection dropped before HTTP acknowledgement".to_string())?;
    if !head.starts_with("HTTP/1.1 201") {
        return Err(format!(
            "unexpected status: {}",
            head.lines().next().unwrap_or(head)
        ));
    }
    serde_json::from_str(resp_body).map_err(|e| format!("invalid response JSON: {e}"))
}
