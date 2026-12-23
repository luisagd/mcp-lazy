//! The shared daemon: Streamable HTTP, every backend at `/<name>`.
//!
//! It can drive whatever the backends can, so each request needs the bearer
//! token, and requests that look like they come from a browser are refused.

use std::collections::HashMap;
use std::convert::Infallible;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::os::fd::FromRawFd;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use hyper::header::{ACCEPT, ALLOW, AUTHORIZATION, CONTENT_TYPE, HOST, ORIGIN};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::config::{self, Paths};
use crate::hub::Hub;
use crate::rpc::{self, Error};
use crate::session::{HAS_ROOTS, Sessions};
use crate::{log, terminated};

const SESSION: &str = "mcp-session-id";
const BODY_LIMIT: usize = 32 * 1024 * 1024;
/// A socket-activated daemon exits after this long with nothing to do.
const LINGER: Duration = Duration::from_secs(5 * 60);

struct Daemon {
    paths: Paths,
    token: String,
    port: u16,
    hubs: Mutex<HashMap<String, Arc<Hub>>>,
    sessions: Sessions,
    requests: AtomicUsize,
}

pub async fn serve(paths: Paths) -> io::Result<()> {
    let token = paths.token()?;
    let (listener, activated) = listener().await?;
    let address = listener.local_addr()?;
    let daemon = Arc::new(Daemon {
        paths,
        token,
        port: address.port(),
        hubs: Default::default(),
        sessions: Default::default(),
        requests: AtomicUsize::new(0),
    });
    log("daemon", &format!("listening on {address}"));

    let mut terminate = terminated()?;
    let mut tick = tokio::time::interval(Duration::from_secs(10));
    let mut quiet_since = Instant::now();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                quiet_since = Instant::now();
                let daemon = daemon.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |request| {
                        let daemon = daemon.clone();
                        async move { Ok::<_, Infallible>(daemon.handle(request).await) }
                    });
                    // A client hanging up is not worth reporting.
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
            _ = tick.tick() => {
                if daemon.is_busy() {
                    quiet_since = Instant::now();
                } else if activated && quiet_since.elapsed() >= LINGER {
                    break;
                }
            }
            _ = terminate.recv() => break,
        }
    }

    let hubs: Vec<_> = daemon.hubs.lock().unwrap().values().cloned().collect();
    for hub in hubs {
        hub.stop().await;
    }
    Ok(())
}

/// The socket systemd passed in, or a new one on the loopback interface.
async fn listener() -> io::Result<(TcpListener, bool)> {
    let ours = std::env::var("LISTEN_PID").is_ok_and(|pid| pid == std::process::id().to_string());
    if ours {
        // SAFETY: systemd's protocol guarantees descriptor 3 is our open socket,
        // and nothing else in this process has taken ownership of it.
        let socket = unsafe { std::net::TcpListener::from_raw_fd(3) };
        socket.set_nonblocking(true)?;
        // Keep it out of the backends we spawn.
        // SAFETY: fcntl on a descriptor we own, with no pointer arguments.
        unsafe { libc::fcntl(3, libc::F_SETFD, libc::FD_CLOEXEC) };
        return Ok((TcpListener::from_std(socket)?, true));
    }
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, config::port()));
    Ok((TcpListener::bind(address).await?, false))
}

/// Counts a request as running until its response has been produced.
struct Running(Arc<Daemon>);

impl Running {
    fn new(daemon: &Arc<Daemon>) -> Self {
        daemon.requests.fetch_add(1, Ordering::SeqCst);
        Self(daemon.clone())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.requests.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Daemon {
    fn is_busy(&self) -> bool {
        self.requests.load(Ordering::SeqCst) > 0
            || self.hubs.lock().unwrap().values().any(|hub| hub.is_busy())
    }

    async fn handle(self: Arc<Self>, request: Request<Incoming>) -> Response<Reply> {
        let _running = Running::new(&self);
        if !self.authorized(&request) {
            return status(StatusCode::FORBIDDEN);
        }
        let name = request.uri().path().trim_start_matches('/').to_owned();
        if name == "status" && request.method() == Method::GET {
            return body(StatusCode::OK, &self.status());
        }
        let hub = match self.hub(&name) {
            Ok(Some(hub)) => hub,
            Ok(None) => return status(StatusCode::NOT_FOUND),
            Err(error) => {
                log("daemon", &format!("cannot read backends.json: {error}"));
                return status(StatusCode::INTERNAL_SERVER_ERROR);
            }
        };
        if request.method() == Method::DELETE {
            let id = request.headers().get(SESSION);
            if let Some(session) = id.and_then(|id| id.to_str().ok()) {
                self.sessions.forget(session);
                hub.forget(session);
            }
            return status(StatusCode::OK);
        }
        if request.method() != Method::POST {
            let mut response = status(StatusCode::METHOD_NOT_ALLOWED);
            response
                .headers_mut()
                .insert(ALLOW, "POST, DELETE".parse().expect("valid header"));
            return response;
        }

        let header = |name: &str| {
            let value = request.headers().get(name)?;
            value.to_str().ok().map(str::to_owned)
        };
        let session = header(SESSION).unwrap_or_default();
        let streams = header(ACCEPT.as_str()).is_some_and(|a| a.contains("text/event-stream"));
        let bytes = match Limited::new(request.into_body(), BODY_LIMIT)
            .collect()
            .await
        {
            Ok(collected) => collected.to_bytes(),
            Err(_) => return status(StatusCode::PAYLOAD_TOO_LARGE),
        };
        let message = match serde_json::from_slice::<Value>(&bytes) {
            Ok(message) if message.is_object() => message,
            Ok(_) => return failure(Error::invalid_request()),
            Err(_) => return failure(Error::parse()),
        };
        if message.get("id").is_none() || message.get("method").is_none() {
            self.sessions.receive(&session, message);
            return status(StatusCode::ACCEPTED);
        }

        let progress = message["params"]["_meta"].get("progressToken").is_some();
        if streams && (progress || self.sessions.needs_roots(&session, &message)) {
            return self.stream(hub, session, message);
        }
        let initializing = message["method"] == "initialize";
        let prefix = match message["params"]["capabilities"].get("roots") {
            Some(_) => HAS_ROOTS,
            None => "",
        };
        let reply = self
            .sessions
            .answer(&hub, &session, message, false, None)
            .await;
        let mut response = body(StatusCode::OK, &reply);
        if initializing
            && let Ok(id) = config::random_hex(16)
            && let Ok(id) = format!("{prefix}{id}").parse()
        {
            response.headers_mut().insert(SESSION, id);
        }
        response
    }

    /// Server-sent events: progress as it arrives, then the reply.
    fn stream(self: Arc<Self>, hub: Arc<Hub>, session: String, message: Value) -> Response<Reply> {
        let (events, queue) = mpsc::unbounded_channel::<Bytes>();
        let running = Running::new(&self);
        tokio::spawn(async move {
            let _running = running;
            let send = |message| {
                let _ = events.send(event(&message));
            };
            tokio::select! {
                () = self
                    .sessions
                    .answer_with_progress(&hub, &session, message, false, send) => {}
                // The client hung up: dropping the call cancels it.
                () = events.closed() => {}
            }
        });
        let mut response = Response::new(Reply::Events(queue));
        response.headers_mut().insert(
            CONTENT_TYPE,
            "text/event-stream".parse().expect("valid header"),
        );
        response
    }

    /// Looks the backend up on every request, so edits apply without a restart.
    fn hub(&self, name: &str) -> io::Result<Option<Arc<Hub>>> {
        let spec = self.paths.backends()?.remove(name);
        let mut hubs = self.hubs.lock().unwrap();
        let Some(spec) = spec else {
            if let Some(removed) = hubs.remove(name) {
                tokio::spawn(async move { removed.stop().await });
            }
            return Ok(None);
        };
        if let Some(hub) = hubs.get(name).filter(|hub| hub.spec == spec) {
            return Ok(Some(hub.clone()));
        }
        let hub = Hub::new(name, spec, &self.paths);
        if let Some(outdated) = hubs.insert(name.to_owned(), hub.clone()) {
            tokio::spawn(async move { outdated.stop().await });
        }
        Ok(Some(hub))
    }

    fn status(&self) -> Value {
        let hubs = self.hubs.lock().unwrap();
        let mut running: Vec<_> = hubs.values().filter(|hub| hub.is_busy()).collect();
        running.sort_by(|a, b| a.name.cmp(&b.name));
        json!({ "running": running.iter().map(|hub| &hub.name).collect::<Vec<_>>() })
    }

    fn authorized(&self, request: &Request<Incoming>) -> bool {
        let headers = request.headers();
        let text = |name| headers.get(name).and_then(|value| value.to_str().ok());
        let local_host = text(HOST).is_some_and(|host| {
            ["127.0.0.1", "localhost"]
                .iter()
                .any(|name| host == format!("{name}:{}", self.port))
        });
        let token = text(AUTHORIZATION).and_then(|value| value.strip_prefix("Bearer "));
        !headers.contains_key(ORIGIN)
            && local_host
            && token.is_some_and(|token| same(token.as_bytes(), self.token.as_bytes()))
    }
}

/// Comparison whose duration does not depend on where the inputs differ.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |diff, (x, y)| diff | (x ^ y)) == 0
}

enum Reply {
    Whole(Full<Bytes>),
    Events(mpsc::UnboundedReceiver<Bytes>),
}

impl Body for Reply {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        match self.get_mut() {
            Self::Whole(full) => Pin::new(full).poll_frame(context),
            Self::Events(queue) => queue
                .poll_recv(context)
                .map(|bytes| bytes.map(|bytes| Ok(Frame::data(bytes)))),
        }
    }

    // Lets hyper send a Content-Length instead of chunking whole replies.
    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Whole(full) => full.size_hint(),
            Self::Events(_) => SizeHint::default(),
        }
    }

    fn is_end_stream(&self) -> bool {
        matches!(self, Self::Whole(full) if full.is_end_stream())
    }
}

fn event(message: &Value) -> Bytes {
    Bytes::from(format!("event: message\ndata: {message}\n\n"))
}

fn status(code: StatusCode) -> Response<Reply> {
    let mut response = Response::new(Reply::Whole(Full::default()));
    *response.status_mut() = code;
    response
}

fn body(code: StatusCode, value: &Value) -> Response<Reply> {
    let mut response = Response::new(Reply::Whole(Full::new(value.to_string().into())));
    *response.status_mut() = code;
    response.headers_mut().insert(
        CONTENT_TYPE,
        "application/json".parse().expect("valid header"),
    );
    response
}

fn failure(error: Error) -> Response<Reply> {
    body(
        StatusCode::BAD_REQUEST,
        &rpc::reply(Value::Null, Err(error)),
    )
}
