//! One backend over stdin and stdout, for clients without HTTP support.

use std::io;
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use crate::config::Paths;
use crate::hub::Hub;
use crate::rpc::{self, Error};
use crate::session::Cancellations;

pub async fn run(name: &str, paths: &Paths) -> io::Result<()> {
    let spec = paths
        .backends()?
        .remove(name)
        .ok_or_else(|| io::Error::other(format!("no server named {name}")))?;
    let hub = Hub::new(name, spec, paths);
    let cancellations = Arc::new(Cancellations::default());

    let (output, mut queue) = mpsc::unbounded_channel::<Value>();
    tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(message) = queue.recv().await {
            let line = format!("{message}\n");
            if stdout.write_all(line.as_bytes()).await.is_err() || stdout.flush().await.is_err() {
                break;
            }
        }
    });

    let mut changed = hub.changed.subscribe();
    let announce = output.clone();
    tokio::spawn(async move {
        while changed.changed().await.is_ok() {
            let method = "notifications/tools/list_changed";
            let _ = announce.send(rpc::notification(method, json!({})));
        }
    });

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut terminate = crate::terminated()?;
    loop {
        let line = tokio::select! {
            line = lines.next_line() => line?,
            _ = terminate.recv() => None,
        };
        let Some(line) = line else { break };
        let Ok(message) = serde_json::from_str::<Value>(&line) else {
            let _ = output.send(rpc::reply(Value::Null, Err(Error::parse())));
            continue;
        };
        if message.get("id").is_none() {
            cancellations.notify("", &message);
        } else if message.get("method").is_some() {
            let (hub, cancellations, output) = (hub.clone(), cancellations.clone(), output.clone());
            tokio::spawn(async move {
                let send = |message| {
                    let _ = output.send(message);
                };
                cancellations
                    .answer_with_progress(&hub, "", message, true, send)
                    .await;
            });
        }
    }
    hub.stop().await;
    Ok(())
}
