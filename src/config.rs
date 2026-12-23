//! Where things live, and the backend definitions.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

pub const DEFAULT_PORT: u16 = 8791;
const DEFAULT_IDLE_MINUTES: f64 = 15.0;

/// One stdio server, in the same shape MCP clients use for `mcpServers`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Backend {
    pub command: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<PathBuf>,
    /// Directories the server is told it may use (MCP roots).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roots: Vec<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_minutes: Option<f64>,
}

impl Backend {
    pub fn idle(&self) -> Duration {
        let minutes = self.idle_minutes.unwrap_or(DEFAULT_IDLE_MINUTES);
        Duration::try_from_secs_f64(minutes * 60.0).unwrap_or(Duration::MAX)
    }
}

pub type Backends = BTreeMap<String, Backend>;

#[derive(Clone, Debug)]
pub struct Paths {
    pub config: PathBuf,
    pub cache: PathBuf,
}

impl Paths {
    pub fn from_env() -> Self {
        Self {
            config: dir("MCP_LAZY_CONFIG_DIR", "XDG_CONFIG_HOME", ".config"),
            cache: dir("MCP_LAZY_CACHE_DIR", "XDG_CACHE_HOME", ".cache"),
        }
    }

    pub fn backends(&self) -> io::Result<Backends> {
        match fs::read(self.config.join("backends.json")) {
            Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Backends::new()),
            Err(error) => Err(error),
        }
    }

    pub fn save_backends(&self, backends: &Backends) -> io::Result<()> {
        let json = serde_json::to_vec_pretty(backends)?;
        write_private(&self.config.join("backends.json"), &json)
    }

    pub fn manifest(&self, name: &str) -> PathBuf {
        self.cache.join(format!("{name}.json"))
    }

    /// The bearer token for the HTTP daemon, created on first use.
    pub fn token(&self) -> io::Result<String> {
        let path = self.config.join("token");
        match fs::read_to_string(&path) {
            Ok(token) if token.trim().len() >= 32 => Ok(token.trim().to_owned()),
            Ok(_) => Err(io::Error::other("token must be at least 32 characters")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let token = random_hex(32)?;
                write_private(&path, format!("{token}\n").as_bytes())?;
                Ok(token)
            }
            Err(error) => Err(error),
        }
    }
}

pub fn port() -> u16 {
    std::env::var("MCP_LAZY_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .unwrap_or(DEFAULT_PORT)
}

pub fn random_hex(bytes: usize) -> io::Result<String> {
    let mut buffer = vec![0; bytes];
    getrandom::fill(&mut buffer).map_err(|error| io::Error::other(error.to_string()))?;
    Ok(buffer.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// Atomically replaces a file that only its owner may read.
pub fn write_private(path: &Path, contents: &[u8]) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(parent)?;
    }
    let temporary = path.with_extension(format!("{}.tmp", std::process::id()));
    fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&temporary)?
        .write_all(contents)?;
    fs::rename(temporary, path)
}

fn dir(explicit: &str, xdg: &str, fallback: &str) -> PathBuf {
    let var = |name| std::env::var_os(name).filter(|value| !value.is_empty());
    if let Some(path) = var(explicit) {
        return path.into();
    }
    var(xdg)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(var("HOME").unwrap_or_default()).join(fallback))
        .join("mcp-lazy")
}
