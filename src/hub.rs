//! One lazily started backend and the cached answers to its discovery requests.

use std::collections::HashMap;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use crate::backend::Backend;
use crate::config::{self, Paths};
use crate::log;
use crate::rpc::Error;

// npx and docker may download on first start.
const START_LIMIT: Duration = Duration::from_secs(120);
const CALL_LIMIT: Duration = Duration::from_secs(600);

/// Everything discovery needs, so that no process has to run to answer it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub server_info: Value,
    pub instructions: Option<String>,
    pub capabilities: Value,
    pub tools: Vec<Value>,
    pub prompts: Vec<Value>,
    pub resources: Vec<Value>,
    pub resource_templates: Vec<Value>,
}

pub struct Hub {
    pub name: String,
    pub spec: config::Backend,
    paths: Paths,
    running: tokio::sync::Mutex<Option<Arc<Backend>>>,
    manifest: RwLock<Option<Arc<Manifest>>>,
    in_flight: AtomicUsize,
    last_used: Mutex<Instant>,
    /// The roots of each client session that recently called.
    clients: Mutex<HashMap<String, (Vec<Value>, Instant)>>,
    /// Bumped whenever the tool list changes.
    pub changed: watch::Sender<u64>,
}

/// Marks the backend as in use for as long as it lives.
struct Lease<'a> {
    hub: &'a Hub,
    backend: Arc<Backend>,
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        *self.hub.last_used.lock().unwrap() = Instant::now();
        self.hub.in_flight.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Hub {
    pub fn new(name: &str, spec: config::Backend, paths: &Paths) -> Arc<Self> {
        let cached = fs::read(paths.manifest(name))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .map(Arc::new);
        Arc::new(Self {
            name: name.to_owned(),
            spec,
            paths: paths.clone(),
            running: Default::default(),
            manifest: RwLock::new(cached),
            in_flight: AtomicUsize::new(0),
            last_used: Mutex::new(Instant::now()),
            clients: Default::default(),
            changed: watch::Sender::new(0),
        })
    }

    /// The cached manifest, starting the backend once if there is none yet.
    pub async fn manifest(self: &Arc<Self>) -> Result<Arc<Manifest>, Error> {
        if let Some(manifest) = self.cached() {
            return Ok(manifest);
        }
        self.refresh().await
    }

    pub async fn refresh(self: &Arc<Self>) -> Result<Arc<Manifest>, Error> {
        let lease = self.lease().await?;
        self.learn(&lease.backend).await
    }

    pub async fn forward(
        self: &Arc<Self>,
        method: &str,
        params: Value,
        client: Option<(&str, Vec<Value>)>,
        progress: Option<&mpsc::UnboundedSender<Value>>,
    ) -> Result<Value, Error> {
        if let Some((session, roots)) = client {
            let entry = (roots, Instant::now());
            self.clients
                .lock()
                .unwrap()
                .insert(session.to_owned(), entry);
        }
        let lease = self.lease().await?;
        lease.backend.set_roots(self.roots()).await;
        if lease.backend.take_tools_changed() {
            self.learn(&lease.backend).await?;
        }
        if method == "tools/call" {
            let name = &params["name"];
            let lists = |m: Arc<Manifest>| m.tools.iter().any(|tool| &tool["name"] == name);
            if !self.cached().is_some_and(lists) && !lists(self.learn(&lease.backend).await?) {
                return Err(Error::invalid_params(format!("unknown tool: {name}")));
            }
        }
        lease
            .backend
            .request(method, params, CALL_LIMIT, progress)
            .await
    }

    pub fn forget(&self, session: &str) {
        self.clients.lock().unwrap().remove(session);
    }

    /// The configured roots and those of every recent client.
    fn roots(&self) -> Vec<Value> {
        let mut clients = self.clients.lock().unwrap();
        let idle = self.spec.idle();
        clients.retain(|_, (_, seen)| seen.elapsed() < idle);
        let configured = self
            .spec
            .roots
            .iter()
            .map(|root| json!({ "uri": format!("file://{}", root.display()) }));
        let mut roots: Vec<Value> = configured
            .chain(clients.values().flat_map(|(roots, _)| roots.clone()))
            .collect();
        roots.sort_by_cached_key(Value::to_string);
        roots.dedup();
        roots
    }

    pub fn is_busy(&self) -> bool {
        self.in_flight.load(Ordering::SeqCst) > 0
            || self.running.try_lock().map_or(true, |slot| slot.is_some())
    }

    pub async fn stop(&self) {
        let backend = self.running.lock().await.take();
        if let Some(backend) = backend {
            backend.stop().await;
        }
    }

    fn cached(&self) -> Option<Arc<Manifest>> {
        self.manifest.read().unwrap().clone()
    }

    async fn lease(self: &Arc<Self>) -> Result<Lease<'_>, Error> {
        // Held while starting, so concurrent first calls share one process.
        let mut slot = self.running.lock().await;
        let alive = slot.as_ref().filter(|backend| !backend.is_dead()).cloned();
        let (backend, started) = match alive {
            Some(backend) => (backend, false),
            None => {
                if let Some(dead) = slot.take() {
                    dead.stop().await;
                }
                log(&self.name, "starting");
                let backend = Backend::start(&self.spec, self.roots(), START_LIMIT)
                    .await
                    .map_err(|error| {
                        Error::internal(format!("{} failed to start: {error}", self.name))
                    })?;
                let backend = Arc::new(backend);
                *slot = Some(backend.clone());
                tokio::spawn(reap(self.clone(), Arc::downgrade(&backend)));
                (backend, true)
            }
        };
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        drop(slot);
        let lease = Lease { hub: self, backend };
        // Keep the cache current while the server is up anyway.
        if started
            && self.cached().is_some()
            && let Err(error) = self.learn(&lease.backend).await
        {
            log(&self.name, &format!("could not refresh the cache: {error}"));
        }
        Ok(lease)
    }

    /// Asks a live backend what it offers and caches the answer.
    async fn learn(&self, backend: &Backend) -> Result<Arc<Manifest>, Error> {
        let info = &backend.info;
        let has = |capability: &str| info["capabilities"].get(capability).is_some();
        let mut manifest = Manifest {
            server_info: info["serverInfo"].clone(),
            instructions: info["instructions"].as_str().map(str::to_owned),
            capabilities: info["capabilities"].clone(),
            ..Manifest::default()
        };
        if has("tools") {
            manifest.tools = list(backend, "tools/list", "tools").await?;
        }
        if has("prompts") {
            manifest.prompts = list(backend, "prompts/list", "prompts").await?;
        }
        if has("resources") {
            manifest.resources = list(backend, "resources/list", "resources").await?;
            // Optional: many servers with resources have no templates.
            manifest.resource_templates =
                list(backend, "resources/templates/list", "resourceTemplates")
                    .await
                    .unwrap_or_default();
        }

        let manifest = Arc::new(manifest);
        let previous = self.manifest.write().unwrap().replace(manifest.clone());
        if previous.as_ref() != Some(&manifest) {
            let json = json!(*manifest).to_string();
            if let Err(error) =
                config::write_private(&self.paths.manifest(&self.name), json.as_bytes())
            {
                log(&self.name, &format!("could not write the cache: {error}"));
            }
            if previous.is_some_and(|previous| previous.tools != manifest.tools) {
                self.changed.send_modify(|version| *version += 1);
            }
        }
        Ok(manifest)
    }
}

async fn list(backend: &Backend, method: &str, key: &str) -> Result<Vec<Value>, Error> {
    let mut items = Vec::new();
    let mut params = json!({});
    loop {
        let mut page = backend.request(method, params, START_LIMIT, None).await?;
        if let Value::Array(more) = page[key].take() {
            items.extend(more);
        }
        match page["nextCursor"].take() {
            Value::Null => return Ok(items),
            cursor => params = json!({ "cursor": cursor }),
        }
    }
}

/// Stops one backend once it has been unused for its idle time.
async fn reap(hub: Arc<Hub>, backend: std::sync::Weak<Backend>) {
    let idle = hub.spec.idle();
    loop {
        let unused = hub.last_used.lock().unwrap().elapsed();
        let wait = idle.saturating_sub(unused).max(Duration::from_millis(100));
        tokio::time::sleep(wait.min(Duration::from_secs(60))).await;

        let mut slot = hub.running.lock().await;
        let current = slot
            .as_ref()
            .is_some_and(|running| Arc::as_ptr(running) == backend.as_ptr());
        if !current {
            return;
        }
        if hub.in_flight.load(Ordering::SeqCst) == 0
            && hub.last_used.lock().unwrap().elapsed() >= idle
        {
            log(&hub.name, "idle, stopping");
            if let Some(backend) = slot.take() {
                backend.stop().await;
            }
            return;
        }
    }
}
