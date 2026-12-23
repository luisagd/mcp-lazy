mod backend;
mod config;
mod http;
mod hub;
mod rpc;
mod session;
mod stdio;

use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, TcpStream};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use tokio::signal::unix::{Signal, SignalKind, signal};

use config::{Backend, Paths};
use hub::Hub;

/// Share stdio MCP servers through one small daemon, starting each only when called.
#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the HTTP daemon (normally started by systemd)
    Serve,
    /// Serve one server over stdin and stdout, without the daemon
    Stdio { name: String },
    /// Add or replace a server: mcp-lazy add NAME -- COMMAND [ARGS]...
    Add {
        name: String,
        /// Environment variable for the server
        #[arg(long = "env", value_name = "KEY=VALUE", value_parser = pair)]
        env: Vec<(String, String)>,
        /// Directory the server may read and write (MCP roots)
        #[arg(long = "root", value_name = "DIR")]
        roots: Vec<PathBuf>,
        /// Minutes without calls before the server is stopped [default: 15]
        #[arg(long)]
        idle_minutes: Option<f64>,
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
    /// Remove a server
    Remove { name: String },
    /// List configured servers
    List,
    /// Re-read the tool lists by starting servers once
    Refresh { name: Option<String> },
    /// Show which servers are running now
    Status,
    /// Print the Claude Code and Codex settings for a server
    Client { name: String },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    match runtime.and_then(|runtime| {
        let outcome = runtime.block_on(run(cli.command));
        // A blocked read of stdin must not keep the process alive.
        runtime.shutdown_background();
        outcome
    }) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("mcp-lazy: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(command: Command) -> io::Result<()> {
    let paths = Paths::from_env();
    match command {
        Command::Serve => http::serve(paths).await,
        Command::Stdio { name } => stdio::run(&name, &paths).await,
        Command::Add {
            name,
            env,
            roots,
            idle_minutes,
            command,
        } => {
            check_name(&name)?;
            let mut command = command.into_iter();
            let spec = Backend {
                command: command.next().unwrap_or_default(),
                args: command.collect(),
                env: env.into_iter().collect(),
                cwd: None,
                roots: roots
                    .iter()
                    .map(std::path::absolute)
                    .collect::<io::Result<_>>()?,
                idle_minutes,
            };
            let mut backends = paths.backends()?;
            backends.insert(name.clone(), spec.clone());
            paths.save_backends(&backends)?;
            let _ = std::fs::remove_file(paths.manifest(&name));
            refresh(&name, spec, &paths).await
        }
        Command::Remove { name } => {
            let mut backends = paths.backends()?;
            if backends.remove(&name).is_none() {
                return Err(unknown(&name));
            }
            paths.save_backends(&backends)?;
            let _ = std::fs::remove_file(paths.manifest(&name));
            Ok(())
        }
        Command::List => {
            for (name, spec) in paths.backends()? {
                println!("{name}\t{} {}", spec.command, spec.args.join(" "));
            }
            Ok(())
        }
        Command::Refresh { name } => {
            let mut backends = paths.backends()?;
            if let Some(name) = name {
                let spec = backends.remove(&name).ok_or_else(|| unknown(&name))?;
                return refresh(&name, spec, &paths).await;
            }
            let mut failed = false;
            for (name, spec) in backends {
                if let Err(error) = refresh(&name, spec, &paths).await {
                    eprintln!("{name}: {error}");
                    failed = true;
                }
            }
            if failed {
                return Err(io::Error::other("some servers did not start"));
            }
            Ok(())
        }
        Command::Status => status(&paths),
        Command::Client { name } => {
            if !paths.backends()?.contains_key(&name) {
                return Err(unknown(&name));
            }
            let url = format!("http://127.0.0.1:{}/{name}", config::port());
            let token = paths.token()?;
            println!(
                "# Claude Code\nclaude mcp add -s user --transport http {name} {url} \
                 --header \"Authorization: Bearer {token}\"\n\n\
                 # Codex, in ~/.codex/config.toml\n[mcp_servers.{name}]\nurl = \"{url}\"\n\
                 http_headers = {{ Authorization = \"Bearer {token}\" }}"
            );
            Ok(())
        }
    }
}

async fn refresh(name: &str, spec: Backend, paths: &Paths) -> io::Result<()> {
    let hub = Hub::new(name, spec, paths);
    let outcome = hub.refresh().await;
    hub.stop().await;
    let manifest = outcome.map_err(|error| io::Error::other(error.message))?;
    println!("{name}: {} tools", manifest.tools.len());
    Ok(())
}

fn status(paths: &Paths) -> io::Result<()> {
    let port = config::port();
    let mut stream = TcpStream::connect((Ipv4Addr::LOCALHOST, port))
        .map_err(|error| io::Error::other(format!("daemon not reachable: {error}")))?;
    write!(
        stream,
        "GET /status HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {}\r\n\
         Connection: close\r\n\r\n",
        paths.token()?
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    let running = response
        .split_once("\r\n\r\n")
        .filter(|_| response.starts_with("HTTP/1.1 200"))
        .and_then(|(_, body)| serde_json::from_str::<serde_json::Value>(body).ok())
        .ok_or_else(|| io::Error::other("unexpected answer from the daemon"))?;
    let names: Vec<_> = running["running"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|name| name.as_str())
        .collect();
    if names.is_empty() {
        println!("no servers running");
    }
    for name in names {
        println!("{name}");
    }
    Ok(())
}

fn pair(text: &str) -> Result<(String, String), String> {
    let (key, value) = text.split_once('=').ok_or("expected KEY=VALUE")?;
    Ok((key.to_owned(), value.to_owned()))
}

/// Names end up in URLs and file names.
fn check_name(name: &str) -> io::Result<()> {
    let valid = !name.is_empty()
        && name != "status"
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte));
    if valid {
        return Ok(());
    }
    Err(io::Error::other(
        "names use letters, digits, - and _ (\"status\" is reserved)",
    ))
}

fn unknown(name: &str) -> io::Error {
    io::Error::other(format!("no server named {name}"))
}

/// Resolves when the process is asked to stop.
fn terminated() -> io::Result<Signal> {
    signal(SignalKind::terminate())
}

/// Never pass backend arguments or environment here: they can hold secrets.
fn log(name: &str, message: &str) {
    eprintln!("[{name}] {message}");
}
