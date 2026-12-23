use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::Duration;

use serde_json::{Value, json};

const BIN: &str = env!("CARGO_BIN_EXE_mcp-lazy");
const SECRET: &str = "sk-test-secret-do-not-log";

/// A throwaway configuration with one server, `fake`.
struct Home(PathBuf);

impl Home {
    fn new(test: &str, idle_minutes: f64) -> Self {
        let root = std::env::temp_dir().join(format!("mcp-lazy-{test}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        let server = PathBuf::from(BIN)
            .parent()
            .unwrap()
            .join("examples/fake-server");
        let backends = json!({ "fake": {
            "command": server,
            "env": {
                "FAKE_SECRET": SECRET,
                "FAKE_SPAWN_LOG": root.join("spawns"),
                "FAKE_NOTIFICATION_LOG": root.join("notifications"),
            },
            "idleMinutes": idle_minutes,
        }});
        fs::write(root.join("backends.json"), backends.to_string()).unwrap();
        Self(root)
    }

    fn command(&self) -> Command {
        let mut command = Command::new(BIN);
        command
            .env("MCP_LAZY_CONFIG_DIR", &self.0)
            .env("MCP_LAZY_CACHE_DIR", self.0.join("cache"))
            .env("MCP_LAZY_PORT", "0");
        command
    }

    fn read(&self, file: &str) -> String {
        fs::read_to_string(self.0.join(file)).unwrap_or_default()
    }

    fn spawns(&self) -> Vec<u32> {
        let log = self.read("spawns");
        log.lines().map(|pid| pid.parse().unwrap()).collect()
    }
}

impl Drop for Home {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Daemon {
    child: Child,
    port: u16,
    token: String,
}

impl Daemon {
    fn start(home: &Home) -> Self {
        let mut child = home
            .command()
            .arg("serve")
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stderr = BufReader::new(child.stderr.take().unwrap());
        let mut line = String::new();
        stderr.read_line(&mut line).unwrap();
        let port = line.trim().rsplit(':').next().unwrap().parse().unwrap();
        std::thread::spawn(move || std::io::copy(&mut stderr, &mut std::io::sink()));
        let token = home.read("token").trim().to_owned();
        Self { child, port, token }
    }

    fn send(&self, path: &str, headers: &str, body: &str) -> TcpStream {
        let mut stream = TcpStream::connect(("127.0.0.1", self.port)).unwrap();
        write!(
            stream,
            "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\n\
             Content-Length: {}\r\n{headers}\r\n{body}",
            self.port,
            body.len()
        )
        .unwrap();
        stream
    }

    fn post(&self, path: &str, headers: &str, body: &str) -> (u16, String) {
        let mut response = String::new();
        self.send(path, headers, body)
            .read_to_string(&mut response)
            .unwrap();
        let status = response[9..12].parse().unwrap();
        let body = response.split_once("\r\n\r\n").unwrap().1.to_owned();
        (status, body)
    }

    fn auth(&self) -> String {
        format!("Authorization: Bearer {}\r\n", self.token)
    }

    fn call(&self, method: &str, params: Value) -> Value {
        let request = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
        let (status, body) = self.post("/fake", &self.auth(), &request.to_string());
        assert_eq!(status, 200, "{body}");
        serde_json::from_str(&body).unwrap()
    }

    fn echo(&self, text: &str) -> Value {
        let params = json!({ "name": "echo", "arguments": { "text": text } });
        self.call("tools/call", params)["result"]["content"][0]["text"].clone()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        // SIGTERM, so the daemon stops its servers too.
        unsafe { libc::kill(self.child.id() as i32, libc::SIGTERM) };
        let _ = self.child.wait();
    }
}

fn alive(pid: u32) -> bool {
    unsafe { libc::kill(pid as i32, 0) == 0 }
}

#[test]
fn discovery_is_served_from_the_cache() {
    let home = Home::new("discovery", 15.0);
    let output = home.command().arg("refresh").output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(home.spawns().len(), 1);

    let daemon = Daemon::start(&home);
    let hello = daemon.call("initialize", json!({ "protocolVersion": "2025-06-18" }));
    assert_eq!(hello["result"]["instructions"], "fake instructions");
    assert_eq!(hello["result"]["serverInfo"]["name"], "fake");
    let tools = daemon.call("tools/list", json!({}));
    assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 4);
    assert_eq!(home.spawns().len(), 1);
}

#[test]
fn calls_share_one_server_until_it_idles_out() {
    let home = Home::new("idle", 0.01);
    let daemon = Daemon::start(&home);
    assert_eq!(daemon.echo("one"), "echo:one");
    assert_eq!(daemon.echo("two"), "echo:two");
    assert_eq!(home.spawns().len(), 1);

    let pid = home.spawns()[0];
    sleep(Duration::from_secs(2));
    assert!(!alive(pid), "server should stop when idle");
    assert_eq!(daemon.echo("three"), "echo:three");
    assert_eq!(home.spawns().len(), 2);
}

#[test]
fn a_crash_is_reported_and_the_server_restarts() {
    let home = Home::new("crash", 15.0);
    let daemon = Daemon::start(&home);
    let crash = daemon.call("tools/call", json!({ "name": "crash" }));
    assert_eq!(crash["error"]["message"], "server exited");
    assert_eq!(daemon.echo("back"), "echo:back");
    let unknown = daemon.call("tools/call", json!({ "name": "nope" }));
    assert_eq!(unknown["error"]["code"], -32602);
}

#[test]
fn progress_is_streamed_with_the_clients_token() {
    let home = Home::new("progress", 15.0);
    let daemon = Daemon::start(&home);
    let request = json!({ "jsonrpc": "2.0", "id": "a", "method": "tools/call", "params": {
        "name": "echo", "arguments": { "text": "hi" }, "_meta": { "progressToken": "mine" },
    }});
    let headers = format!("{}Accept: text/event-stream\r\n", daemon.auth());
    let (status, body) = daemon.post("/fake", &headers, &request.to_string());
    assert_eq!(status, 200);
    let progress = body.find("\"progressToken\":\"mine\"").expect("progress");
    assert!(progress < body.find("echo:hi").expect("reply"));
}

#[test]
fn cancelling_reaches_the_server() {
    let home = Home::new("cancel", 15.0);
    let daemon = Daemon::start(&home);
    let headers = format!("{}Mcp-Session-Id: one\r\n", daemon.auth());
    let slow = json!({ "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": { "name": "slow" } });
    let mut pending = daemon.send("/fake", &headers, &slow.to_string());
    sleep(Duration::from_millis(500));
    let cancel = json!({ "jsonrpc": "2.0", "method": "notifications/cancelled",
        "params": { "requestId": 7 } });
    assert_eq!(daemon.post("/fake", &headers, &cancel.to_string()).0, 202);

    let mut response = String::new();
    pending.read_to_string(&mut response).unwrap();
    assert!(response.contains("request cancelled"), "{response}");
    sleep(Duration::from_millis(200));
    assert!(
        home.read("notifications")
            .contains("notifications/cancelled")
    );
}

#[test]
fn each_clients_roots_reach_the_shared_server() {
    let home = Home::new("roots", 15.0);
    let daemon = Daemon::start(&home);
    let call = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "roots" } })
    .to_string();
    let mut seen = String::new();

    for directory in ["file:///one", "file:///two"] {
        let hello = json!({ "jsonrpc": "2.0", "id": 0, "method": "initialize",
            "params": { "protocolVersion": "2025-06-18", "capabilities": { "roots": {} } } });
        let mut response = String::new();
        daemon
            .send("/fake", &daemon.auth(), &hello.to_string())
            .read_to_string(&mut response)
            .unwrap();
        let session = response
            .lines()
            .find_map(|line| line.strip_prefix("mcp-session-id: "))
            .unwrap()
            .to_owned();
        let headers = format!(
            "{}Mcp-Session-Id: {session}\r\nAccept: text/event-stream\r\n",
            daemon.auth()
        );

        // The first call is held open while the daemon asks for the roots.
        let mut pending = BufReader::new(daemon.send("/fake", &headers, &call));
        let mut line = String::new();
        let question: Value = loop {
            line.clear();
            assert!(pending.read_line(&mut line).unwrap() > 0, "no question");
            if let Some(data) = line.strip_prefix("data: ") {
                break serde_json::from_str(data).unwrap();
            }
        };
        assert_eq!(question["method"], "roots/list");
        let answer = json!({ "jsonrpc": "2.0", "id": question["id"],
            "result": { "roots": [{ "uri": directory }] } });
        assert_eq!(daemon.post("/fake", &headers, &answer.to_string()).0, 202);
        seen.clear();
        pending.read_to_string(&mut seen).unwrap();
        assert!(seen.contains(directory), "{seen}");
    }

    assert!(seen.contains("file:///one file:///two"), "{seen}");
    assert_eq!(home.spawns().len(), 1);
}

#[test]
fn only_local_holders_of_the_token_get_in() {
    let home = Home::new("auth", 15.0);
    let daemon = Daemon::start(&home);
    let ping = json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" }).to_string();
    let browser = format!("{}Origin: http://evil.test\r\n", daemon.auth());
    let guess = "Authorization: Bearer 0000\r\n";
    for headers in ["", guess, browser.as_str()] {
        assert_eq!(daemon.post("/fake", headers, &ping).0, 403);
    }
    assert_eq!(daemon.post("/fake", &daemon.auth(), &ping).0, 200);
    assert_eq!(daemon.post("/other", &daemon.auth(), &ping).0, 404);
}

#[test]
fn stdio_serves_one_server_and_never_logs_its_secrets() {
    let home = Home::new("stdio", 15.0);
    let mut child = home
        .command()
        .args(["stdio", "fake"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let request = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call",
        "params": { "name": "echo", "arguments": { "text": "hi" } } });
    writeln!(stdin, "{request}").unwrap();
    let mut reply = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut reply)
        .unwrap();
    assert!(reply.contains("echo:hi"), "{reply}");

    drop(stdin);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let log = String::from_utf8_lossy(&output.stderr);
    assert!(log.contains("starting"));
    assert!(!log.contains(SECRET));
    assert!(!alive(home.spawns()[0]));
}
