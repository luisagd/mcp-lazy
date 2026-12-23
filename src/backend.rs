//! A running backend: a child process speaking newline-delimited JSON-RPC.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{Notify, mpsc};
use tokio::time::{Instant, timeout, timeout_at};

use crate::config;
use crate::rpc::{self, Error};

pub const PROTOCOL: &str = "2025-06-18";
const EXIT_GRACE: Duration = Duration::from_secs(3);
const ROOTS_WAIT: Duration = Duration::from_secs(1);

/// What a caller hears back about one request.
enum Event {
    Progress(Value),
    Reply(Result<Value, Error>),
}

#[derive(Default)]
struct Shared {
    pending: Mutex<HashMap<u64, mpsc::UnboundedSender<Event>>>,
    dead: AtomicBool,
    tools_changed: AtomicBool,
    /// What `roots/list` answers.
    roots: Mutex<Vec<Value>>,
    roots_read: AtomicBool,
    roots_served: Notify,
}

pub struct Backend {
    shared: Arc<Shared>,
    input: mpsc::UnboundedSender<String>,
    next_id: AtomicU64,
    child: tokio::sync::Mutex<Child>,
    /// Makes concurrent root updates wait for the server to have read them.
    updating_roots: tokio::sync::Mutex<()>,
    pid: Option<i32>,
    /// The server's `initialize` result.
    pub info: Value,
}

impl Backend {
    pub async fn start(
        spec: &config::Backend,
        roots: Vec<Value>,
        limit: Duration,
    ) -> Result<Self, Error> {
        let mut command = Command::new(&spec.command);
        command
            .args(&spec.args)
            .envs(&spec.env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            // Its own group, so stopping it also stops what it spawned (npx, uv).
            .process_group(0)
            .kill_on_drop(true);
        if let Some(cwd) = &spec.cwd {
            command.current_dir(cwd);
        }
        let mut child = command
            .spawn()
            .map_err(|error| Error::internal(format!("cannot run {}: {error}", spec.command)))?;

        let mut stdin = child.stdin.take().expect("stdin is piped");
        let stdout = child.stdout.take().expect("stdout is piped");
        let (input, mut queue) = mpsc::unbounded_channel::<String>();
        // One writer task, so a cancelled request can never leave half a line behind.
        tokio::spawn(async move {
            while let Some(line) = queue.recv().await {
                if stdin.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
            }
        });

        let has_roots = !roots.is_empty();
        let shared = Arc::new(Shared {
            roots: Mutex::new(roots),
            ..Shared::default()
        });
        tokio::spawn(read(stdout, shared.clone(), input.clone()));

        let mut backend = Self {
            shared,
            input,
            next_id: AtomicU64::new(1),
            pid: child.id().and_then(|pid| i32::try_from(pid).ok()),
            child: tokio::sync::Mutex::new(child),
            updating_roots: Default::default(),
            info: Value::Null,
        };
        let hello = json!({
            "protocolVersion": PROTOCOL,
            "capabilities": { "roots": { "listChanged": true } },
            "clientInfo": { "name": "mcp-lazy", "version": env!("CARGO_PKG_VERSION") },
        });
        match timeout(limit, backend.request("initialize", hello, limit, None)).await {
            Ok(Ok(info)) => backend.info = info,
            Ok(Err(error)) => return Err(error),
            Err(_) => return Err(Error::internal("timed out during initialize")),
        }
        backend.send(&rpc::notification("notifications/initialized", json!({})));
        // Let a server that wants roots read them before its first call.
        if has_roots {
            let _ = timeout(ROOTS_WAIT, backend.shared.roots_served.notified()).await;
        }
        Ok(backend)
    }

    /// Sends one request. `idle_limit` restarts whenever the server reports progress.
    /// Dropping the future cancels the request on the server.
    pub async fn request(
        &self,
        method: &str,
        mut params: Value,
        idle_limit: Duration,
        progress: Option<&mpsc::UnboundedSender<Value>>,
    ) -> Result<Value, Error> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        // Clients choose progress tokens independently, so give each call a unique one.
        let token = params
            .get_mut("_meta")
            .and_then(|meta| meta.get_mut("progressToken"))
            .map(|token| std::mem::replace(token, json!(id)));

        let (sender, mut events) = mpsc::unbounded_channel();
        self.shared.pending.lock().unwrap().insert(id, sender);
        let mut guard = Cancel { backend: self, id };
        if self.shared.dead.load(Ordering::SeqCst) {
            return Err(Error::internal("server exited"));
        }
        self.send(&json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }));

        let mut deadline = Instant::now() + idle_limit;
        loop {
            match timeout_at(deadline, events.recv()).await {
                Err(_) => return Err(Error::internal(format!("{method} timed out"))),
                Ok(None) => return Err(Error::internal("server exited")),
                Ok(Some(Event::Progress(mut update))) => {
                    deadline = Instant::now() + idle_limit;
                    if let (Some(progress), Some(token)) = (progress, &token) {
                        update["progressToken"] = token.clone();
                        let _ = progress.send(update);
                    }
                }
                Ok(Some(Event::Reply(reply))) => {
                    guard.id = 0;
                    return reply;
                }
            }
        }
    }

    /// Replaces the roots, telling a server that has read them before.
    pub async fn set_roots(&self, roots: Vec<Value>) {
        let _updating = self.updating_roots.lock().await;
        {
            let mut current = self.shared.roots.lock().unwrap();
            if *current == roots {
                return;
            }
            *current = roots;
        }
        if !self.shared.roots_read.load(Ordering::SeqCst) {
            return;
        }
        let served = self.shared.roots_served.notified();
        tokio::pin!(served);
        served.as_mut().enable();
        self.send(&rpc::notification(
            "notifications/roots/list_changed",
            json!({}),
        ));
        let _ = timeout(ROOTS_WAIT, served).await;
    }

    pub fn is_dead(&self) -> bool {
        self.shared.dead.load(Ordering::SeqCst)
    }

    /// True once after the server announced a new tool list.
    pub fn take_tools_changed(&self) -> bool {
        self.shared.tools_changed.swap(false, Ordering::SeqCst)
    }

    /// Ends the process: SIGTERM to its group, then SIGKILL if it lingers.
    pub async fn stop(&self) {
        let mut child = self.child.lock().await;
        self.signal(libc::SIGTERM);
        if timeout(EXIT_GRACE, child.wait()).await.is_err() {
            self.signal(libc::SIGKILL);
            let _ = child.wait().await;
        }
    }

    fn signal(&self, signal: i32) {
        if let Some(pid) = self.pid.filter(|pid| *pid > 1) {
            // SAFETY: kill(2) takes no pointers; a negative pid addresses the group.
            unsafe { libc::kill(-pid, signal) };
        }
    }

    fn send(&self, message: &Value) {
        let _ = self.input.send(format!("{message}\n"));
    }
}

/// Tells the server to abandon a request nobody is waiting for any more.
struct Cancel<'a> {
    backend: &'a Backend,
    id: u64,
}

impl Drop for Cancel<'_> {
    fn drop(&mut self) {
        if self.id == 0 {
            return;
        }
        self.backend.shared.pending.lock().unwrap().remove(&self.id);
        self.backend.send(&rpc::notification(
            "notifications/cancelled",
            json!({ "requestId": self.id }),
        ));
    }
}

async fn read(
    stdout: tokio::process::ChildStdout,
    shared: Arc<Shared>,
    input: mpsc::UnboundedSender<String>,
) {
    let mut lines = BufReader::new(stdout).split(b'\n');
    while let Ok(Some(line)) = lines.next_segment().await {
        // Some servers print banners on stdout; skip anything that is not JSON.
        let Ok(mut message) = serde_json::from_slice::<Value>(&line) else {
            continue;
        };
        let method = message.get("method").and_then(Value::as_str);
        match (method, message.get("id")) {
            (Some(method), Some(id)) => {
                let reply = match method {
                    "ping" => rpc::reply(id.clone(), Ok(json!({}))),
                    "roots/list" => {
                        let roots = shared.roots.lock().unwrap().clone();
                        rpc::reply(id.clone(), Ok(json!({ "roots": roots })))
                    }
                    _ => rpc::reply(id.clone(), Err(Error::method_not_found(method))),
                };
                let _ = input.send(format!("{reply}\n"));
                if method == "roots/list" {
                    shared.roots_read.store(true, Ordering::SeqCst);
                    shared.roots_served.notify_waiters();
                    shared.roots_served.notify_one();
                }
            }
            (Some("notifications/tools/list_changed"), None) => {
                shared.tools_changed.store(true, Ordering::SeqCst);
            }
            (Some("notifications/progress"), None) => {
                let params = message["params"].take();
                let pending = shared.pending.lock().unwrap();
                if let Some(caller) = params["progressToken"]
                    .as_u64()
                    .and_then(|t| pending.get(&t))
                {
                    let _ = caller.send(Event::Progress(params));
                }
            }
            (None, Some(id)) => {
                let caller = id
                    .as_u64()
                    .and_then(|id| shared.pending.lock().unwrap().remove(&id));
                if let Some(caller) = caller {
                    let reply = match message.get("error") {
                        Some(error) => Err(Error::from_value(error)),
                        None => Ok(message["result"].take()),
                    };
                    let _ = caller.send(Event::Reply(reply));
                }
            }
            _ => {}
        }
    }
    shared.dead.store(true, Ordering::SeqCst);
    shared.pending.lock().unwrap().clear();
}
