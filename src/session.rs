//! Answers one client message, whichever transport carried it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

use crate::backend::PROTOCOL;
use crate::hub::Hub;
use crate::rpc::{self, Error};

const PROTOCOLS: [&str; 4] = ["2025-11-25", PROTOCOL, "2025-03-26", "2024-11-05"];

/// Marks the session id of a client that can list its roots. Keeping this in the
/// id means it survives a restart of the daemon.
pub const HAS_ROOTS: &str = "r-";
const ROOTS_LIMIT: Duration = Duration::from_secs(5);

/// Keyed by session and request id, because clients number requests independently.
type Waiting<T> = Mutex<HashMap<(String, String), oneshot::Sender<T>>>;

/// What has to be remembered about clients between their messages.
#[derive(Default)]
pub struct Sessions {
    /// Calls in flight, so that `notifications/cancelled` can reach them.
    calls: Waiting<()>,
    /// Questions put to clients and not yet answered.
    asked: Waiting<Value>,
    roots: Mutex<HashMap<String, Vec<Value>>>,
    next_question: AtomicU64,
}

impl Sessions {
    /// Whether the client has to be asked for its roots before this call.
    pub fn needs_roots(&self, session: &str, request: &Value) -> bool {
        request["method"] == "tools/call"
            && session.starts_with(HAS_ROOTS)
            && !self.roots.lock().unwrap().contains_key(session)
    }

    pub fn forget(&self, session: &str) {
        self.roots.lock().unwrap().remove(session);
    }

    async fn ask_roots(&self, session: &str, emit: &mut impl FnMut(Value)) {
        let number = self.next_question.fetch_add(1, Ordering::Relaxed);
        let id = json!(format!("mcp-lazy-{number}"));
        let key = (session.to_owned(), id.to_string());
        let (answer, answered) = oneshot::channel();
        self.asked.lock().unwrap().insert(key.clone(), answer);
        emit(json!({ "jsonrpc": "2.0", "id": id, "method": "roots/list" }));

        let reply = timeout(ROOTS_LIMIT, answered).await;
        self.asked.lock().unwrap().remove(&key);
        // No answer counts as no roots, so a silent client is only waited for once.
        let mut roots = match reply {
            Ok(Ok(mut reply)) => match reply["result"]["roots"].take() {
                Value::Array(roots) => roots,
                _ => Vec::new(),
            },
            _ => Vec::new(),
        };
        roots.retain(|root| {
            root["uri"]
                .as_str()
                .is_some_and(|uri| uri.starts_with("file://"))
        });
        self.roots.lock().unwrap().insert(session.to_owned(), roots);
    }

    /// Handles a message that expects no answer.
    pub fn receive(&self, session: &str, message: Value) {
        match message["method"].as_str() {
            Some("notifications/cancelled") => {
                let id = message["params"]["requestId"].to_string();
                let key = (session.to_owned(), id);
                if let Some(cancel) = self.calls.lock().unwrap().remove(&key) {
                    let _ = cancel.send(());
                }
            }
            Some("notifications/roots/list_changed") => self.forget(session),
            None => {
                let key = (session.to_owned(), message["id"].to_string());
                if let Some(answer) = self.asked.lock().unwrap().remove(&key) {
                    let _ = answer.send(message);
                }
            }
            _ => {}
        }
    }

    /// Like `answer`, but hands `emit` whatever must reach the client
    /// first: a question about its roots, and progress notifications in order.
    pub async fn answer_with_progress(
        &self,
        hub: &Arc<Hub>,
        session: &str,
        request: Value,
        list_changed: bool,
        mut emit: impl FnMut(Value),
    ) {
        if self.needs_roots(session, &request) {
            self.ask_roots(session, &mut emit).await;
        }
        let notification = |update| rpc::notification("notifications/progress", update);
        let (progress, mut updates) = mpsc::unbounded_channel();
        let call = self.answer(hub, session, request, list_changed, Some(&progress));
        tokio::pin!(call);
        loop {
            tokio::select! {
                Some(update) = updates.recv() => emit(notification(update)),
                reply = &mut call => {
                    // The last updates may have arrived together with the reply.
                    while let Ok(update) = updates.try_recv() {
                        emit(notification(update));
                    }
                    return emit(reply);
                }
            }
        }
    }

    pub async fn answer(
        &self,
        hub: &Arc<Hub>,
        session: &str,
        mut request: Value,
        list_changed: bool,
        progress: Option<&mpsc::UnboundedSender<Value>>,
    ) -> Value {
        let id = request["id"].take();
        let key = (session.to_owned(), id.to_string());
        let (cancel, cancelled) = oneshot::channel();
        self.calls.lock().unwrap().insert(key.clone(), cancel);

        let method = request["method"].as_str().unwrap_or_default().to_owned();
        let params = request["params"].take();
        let roots = self.roots.lock().unwrap().get(session).cloned();
        let client = roots.map(|roots| (session, roots));
        let outcome = tokio::select! {
            outcome = dispatch(hub, &method, params, client, list_changed, progress) => outcome,
            Ok(()) = cancelled => Err(Error::cancelled()),
        };
        self.calls.lock().unwrap().remove(&key);
        rpc::reply(id, outcome)
    }
}

async fn dispatch(
    hub: &Arc<Hub>,
    method: &str,
    params: Value,
    client: Option<(&str, Vec<Value>)>,
    list_changed: bool,
    progress: Option<&mpsc::UnboundedSender<Value>>,
) -> Result<Value, Error> {
    match method {
        "ping" => Ok(json!({})),
        "initialize" => {
            let manifest = hub.manifest().await?;
            let requested = params["protocolVersion"].as_str().unwrap_or_default();
            let protocol = PROTOCOLS
                .into_iter()
                .find(|known| *known == requested)
                .unwrap_or(PROTOCOL);
            let mut capabilities = json!({ "tools": { "listChanged": list_changed } });
            for name in ["prompts", "resources", "completions"] {
                if manifest.capabilities.get(name).is_some() {
                    capabilities[name] = json!({});
                }
            }
            let mut result = json!({
                "protocolVersion": protocol,
                "capabilities": capabilities,
                "serverInfo": manifest.server_info,
            });
            if let Some(instructions) = &manifest.instructions {
                result["instructions"] = json!(instructions);
            }
            Ok(result)
        }
        "tools/list" => Ok(json!({ "tools": hub.manifest().await?.tools })),
        "prompts/list" => Ok(json!({ "prompts": hub.manifest().await?.prompts })),
        "resources/list" => Ok(json!({ "resources": hub.manifest().await?.resources })),
        "resources/templates/list" => {
            Ok(json!({ "resourceTemplates": hub.manifest().await?.resource_templates }))
        }
        "tools/call" | "prompts/get" | "resources/read" | "completion/complete" => {
            hub.forward(method, params, client, progress).await
        }
        _ => Err(Error::method_not_found(method)),
    }
}
