# midwest_mainline

A BitTorrent client in async Rust, built around its own DHT: the library that started the
repo, the client that grew on top of it, and a desktop app for the client.

| Directory | Crate | What it is |
|---|---|---|
| [`dht/`](dht/README.md) | `midwest_mainline` | The Mainline DHT library (BEP 5 and its extensions), with its SQLite migrations in `dht/migrations/` |
| `dht_node/` | `dht_node` | A standalone DHT node around the library, driven over JSON-RPC; can run as a long-term index |
| `downloader/` | `downloader` | The BitTorrent client: a library (`Session`) and a command-line binary. Design notes in [`downloader/notes.md`](downloader/notes.md) |
| [`gui/`](gui/README.md) | `downloader-gui` | The desktop app: Tauri 2 (`gui/src-tauri/`) with a Svelte 5 front end (`gui/src/`) |
| `docs/` | | [`beps.md`](docs/beps.md), which BEPs are implemented and which are next; [`api.md`](docs/api.md), the daemon's control API; `adr/`, design decisions; `agents/`, conventions for coding agents |

## Running

```sh
cargo run --release -p downloader -- <magnet link or .torrent> # the command-line client
cargo run --release -p downloader -- daemon                    # headless, HTTP API on 127.0.0.1:9180 (docs/api.md)
cd gui && pnpm install && pnpm tauri dev                       # the desktop app
DATABASE_URL=dht.db cargo run -p dht_node                      # a DHT node, JSON-RPC on 127.0.0.1:3000
cargo test --workspace
```

`.cargo/config.toml` builds everything with `--cfg tokio_unstable`, which the DHT's task
tracing needs.
