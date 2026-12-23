//! A tiny stdio MCP server for the tests. It appends its pid to
//! `$FAKE_SPAWN_LOG` on start and every notification it receives to
//! `$FAKE_NOTIFICATION_LOG`.

use std::fs::OpenOptions;
use std::io::{BufRead, Write};

use serde_json::{Value, json};

fn main() {
    append("FAKE_SPAWN_LOG", &std::process::id().to_string());
    let mut stdout = std::io::stdout();
    let mut send = move |message: Value| {
        writeln!(stdout, "{message}").unwrap();
        stdout.flush().unwrap();
    };

    let mut lines = std::io::stdin().lock().lines();
    while let Some(line) = lines.next() {
        let message: Value = serde_json::from_str(&line.unwrap()).unwrap();
        let Some(id) = message.get("id").cloned() else {
            append("FAKE_NOTIFICATION_LOG", &message.to_string());
            continue;
        };
        let params = &message["params"];
        let result = match message["method"].as_str() {
            Some("initialize") => json!({
                "protocolVersion": params["protocolVersion"],
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "fake", "version": "1.0.0" },
                "instructions": "fake instructions",
            }),
            Some("tools/list") => json!({ "tools": [
                { "name": "echo", "inputSchema": { "type": "object" } },
                { "name": "slow", "inputSchema": { "type": "object" } },
                { "name": "crash", "inputSchema": { "type": "object" } },
                { "name": "roots", "inputSchema": { "type": "object" } },
            ]}),
            Some("tools/call") => match params["name"].as_str() {
                Some("crash") => std::process::exit(1),
                // Asks for the roots it was given and returns them.
                Some("roots") => {
                    send(json!({ "jsonrpc": "2.0", "id": "r", "method": "roots/list" }));
                    let answer = loop {
                        let line = lines.next().unwrap().unwrap();
                        let message: Value = serde_json::from_str(&line).unwrap();
                        if message["id"] == "r" {
                            break message;
                        }
                    };
                    let uris: Vec<&str> = answer["result"]["roots"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|root| root["uri"].as_str().unwrap())
                        .collect();
                    json!({ "content": [{ "type": "text", "text": uris.join(" ") }] })
                }
                // Never answers, so the caller has to give up.
                Some("slow") => continue,
                _ => {
                    if let Some(token) = params["_meta"].get("progressToken") {
                        send(json!({
                            "jsonrpc": "2.0",
                            "method": "notifications/progress",
                            "params": { "progressToken": token, "progress": 1 },
                        }));
                    }
                    let text = format!("echo:{}", params["arguments"]["text"].as_str().unwrap());
                    json!({ "content": [{ "type": "text", "text": text }] })
                }
            },
            _ => json!({}),
        };
        send(json!({ "jsonrpc": "2.0", "id": id, "result": result }));
    }
}

fn append(variable: &str, line: &str) {
    if let Some(path) = std::env::var_os(variable) {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        writeln!(file, "{line}").unwrap();
    }
}
