# midwest_mainline

A BitTorrent client in async Rust, built around its own DHT: the library that started the
repo, the client that grew on top of it, and Baikor, a desktop app for the client.

| Directory | Crate | What it is |
|---|---|---|
| [`dht/`](dht/README.md) | `midwest_mainline` | The Mainline DHT library (BEP 5 and its extensions), with its SQLite migrations in `dht/migrations/` |
| `dht_node/` | `dht_node` | A standalone DHT node around the library, driven over JSON-RPC; can run as a long-term index |
| `downloader/` | `downloader` | The BitTorrent client: a library (`Session`) and a command-line binary. Design notes in [`downloader/notes.md`](downloader/notes.md) |
| [`gui/`](gui/README.md) | `baikor` | The desktop app: Tauri 2 (`gui/src-tauri/`) with a Svelte 5 front end (`gui/src/`) |
| `docs/` | | [`beps.md`](docs/beps.md), which BEPs are implemented and which are next; [`api.md`](docs/api.md), the daemon's control API; `adr/`, design decisions; `agents/`, conventions for coding agents |

## Installing

The app has no numbered releases yet. `.github/workflows/nightly.yml` builds it from `main`
each night (or on demand, from the Actions tab) and replaces the
[`nightly` pre-release](https://github.com/Internal-Compiler-Error/midwest_mainline/releases/tag/nightly):

- **macOS**: a `.dmg` per architecture. It is signed ad hoc, not notarized, so macOS refuses
  the first launch: allow it under System Settings → Privacy & Security → Open Anyway, or run
  `xattr -dr com.apple.quarantine /Applications/Baikor.app`.
- **Linux**: a `.deb` and an `.rpm`, which register the app for magnet links and `.torrent`
  files; an `.AppImage`, one file that carries its libraries; and the bare executable, for a
  system that already has WebKitGTK 4.1 and GTK 3.
- **Nix**, on either: `nix run github:Internal-Compiler-Error/midwest_mainline`. The flake's
  packages are `baikor` (the app, and the default), `downloader` and `dht_node`. It pins a
  hash of the front end's packages; when `gui/pnpm-lock.yaml` changes, the build fails and
  prints the hash to put in `flake.nix`.

`baikor` on crates.io is version 0.0.0, which only holds the name and contains no client, so
`cargo install baikor` does not install the app yet.

The app's version is `workspace.package.version` in the root `Cargo.toml`; a nightly appends
`-nightly.<date>`.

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
