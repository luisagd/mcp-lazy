//! Answers one client message, whichever transport carried it.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};

use crate::backend::PROTOCOL;
use crate::hub::Hub;
use crate::rpc::{self, Error};

const PROTOCOLS: [&str; 4] = ["2025-11-25", PROTOCOL, "2025-03-26", "2024-11-05"];

/// Requests in flight, so that `notifications/cancelled` can reach them.
/// Keyed by session because clients number their requests independently.
#[derive(Default)]
pub struct Cancellations(Mutex<HashMap<(String, String), oneshot::Sender<()>>>);

impl Cancellations {
    /// Handles a message that expects no answer.
    pub fn notify(&self, session: &str, message: &Value) {
        if message["method"] == "notifications/cancelled" {
            let key = (
                session.to_owned(),
                message["params"]["requestId"].to_string(),
            );
            if let Some(cancel) = self.0.lock().unwrap().remove(&key) {
                let _ = cancel.send(());
            }
        }
    }

    /// Like `answer`, but hands `emit` the progress notifications first, in order.
    pub async fn answer_with_progress(
        &self,
        hub: &Arc<Hub>,
        session: &str,
        request: Value,
        list_changed: bool,
        mut emit: impl FnMut(Value),
    ) {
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
        self.0.lock().unwrap().insert(key.clone(), cancel);

        let method = request["method"].as_str().unwrap_or_default().to_owned();
        let params = request["params"].take();
        let outcome = tokio::select! {
            outcome = dispatch(hub, &method, params, list_changed, progress) => outcome,
            Ok(()) = cancelled => Err(Error::cancelled()),
        };
        self.0.lock().unwrap().remove(&key);
        rpc::reply(id, outcome)
    }
}

async fn dispatch(
    hub: &Arc<Hub>,
    method: &str,
    params: Value,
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
            hub.forward(method, params, progress).await
        }
        _ => Err(Error::method_not_found(method)),
    }
}
