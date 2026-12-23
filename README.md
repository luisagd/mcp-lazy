# mcp-lazy

Share your stdio MCP servers through one small daemon that starts each one only when it is called.

MCP clients start every stdio server for every session. With `mcp-lazy`, sessions connect over HTTP to a single daemon, which lists tools from a cache, starts a server on its first call and stops it when idle. systemd starts the daemon on demand, so nothing runs while you are not using it.

## Install

Linux with systemd.

```sh
# Arch Linux
cd packaging/arch && makepkg -si

# From source
cargo install --path .
cp packaging/systemd/mcp-lazy.{service,socket} ~/.config/systemd/user/
sed -i 's|/usr/bin|%h/.cargo/bin|' ~/.config/systemd/user/mcp-lazy.service
```

Then enable the socket:

```sh
systemctl --user enable --now mcp-lazy.socket
```

## Use

```sh
mcp-lazy add time -- uvx mcp-server-time   # add a server
mcp-lazy client time                       # settings for Claude Code and Codex
```

| Command | What it does |
| --- | --- |
| `add NAME [--env K=V] [--root DIR] [--idle-minutes N] -- CMD...` | Add or replace a server |
| `remove NAME` | Remove a server |
| `list` | List configured servers |
| `status` | Show which servers are running |
| `refresh [NAME]` | Re-read tool lists after a server update |
| `client NAME` | Print client settings |
| `stdio NAME` | Serve one server over stdio, without the daemon |

Servers live in `~/.config/mcp-lazy/backends.json`, and changes apply without a restart.

## Good to know

- All sessions share one process per server, so a browser server has one set of tabs.
- A shared server is given the roots of every client that recently called it.
- Servers cannot ask the client for sampling or elicitation.
- `--root` adds directories a server may use, whatever its clients report.
- The daemon listens on `127.0.0.1:8791`, requires a bearer token and refuses browser requests.

## Uninstall

```sh
systemctl --user disable --now mcp-lazy.socket
sudo pacman -R mcp-lazy   # or: cargo uninstall mcp-lazy
```

## License

[MIT](LICENSE)
