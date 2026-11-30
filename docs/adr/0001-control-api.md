# 1. A control API for running the client headless

Date: 2026-11-28. Status: accepted.

## Context

The client could only be driven from its own window; the command line takes one torrent and
exits when it's done. On a server or a seedbox a client runs as a daemon and is driven by
scripts, remote tools and (later) a web page, as qBittorrent and Transmission are. Whatever
drives it is a remote caller, so the API is a security surface: it can make the machine
download anything anywhere the daemon's user can write, and must not hand out anything else.

## Decision

**A daemon mode of the existing binary.** `downloader daemon [--listen <address:port>]` brings
up the same `Session` the desktop app does, from the same data directory and settings, resumes
everything there, and serves the API until Ctrl-C or SIGTERM, saving progress on the way out.
The data directory's lock keeps the app and the daemon from running on one directory at once.

**One definition of each operation.** `downloader::control::Control` holds the session and is
the list of what a front end can do: list, details, add (magnet, path or `.torrent` contents;
right away or to choose files first), start, resume a resume file, pause, unpause, recheck,
remove, select files, sequential, super-seed, settings, logs. The app's Tauri commands and the
API's handlers are each a line or two over it, and the shapes they return (`TorrentRow`,
`TorrentState`, `SessionStatus`, `Settings`, `LogChunk`) are the same types, serialised the same
way, all of them defined in the library rather than in either front end.

**HTTP and JSON with axum, under `/api/v1`.** axum is already in the workspace (`dht_node`
serves its JSON-RPC with it) and hyper is already there under reqwest, so nothing new of size
comes in. Plain resources rather than JSON-RPC, since `curl` is the first client: `GET
/torrents`, `POST /torrents`, `GET|PATCH|DELETE /torrents/{id}`, `POST /torrents/{id}/pause`
and so on. Everything is under `/api/v1`; an incompatible change goes to `/api/v2` beside it,
and additions (new fields, new endpoints) stay in v1, so clients ignore fields they don't know.
Errors are a status code and `{"error": "..."}`. The JSON of a torrent is `TorrentState`'s own
serialisation, so the API shows what the app shows and grows with it.

**A bearer token on every request.** `Authorization: Bearer <token>`. The token is
`$DOWNLOADER_API_TOKEN` if set, else `api-token` in the state directory, which the first run fills with 32
random bytes in hex and makes readable by its owner only. A given token has to be at least 16
printable characters. The check runs before routing and before the body is read, on every
path, unknown ones included; the given and expected tokens are compared as SHA-256 digests
with `subtle`'s constant-time equality, so neither the content nor the length of the token
leaks through timing. No sessions, cookies or login: a header can't be sent by another site's
page the way a cookie is, so there's nothing for cross-site request forgery to ride on.

**Loopback unless told otherwise.** The default is `127.0.0.1:9180`; anything else has to be
asked for with `--listen` and is logged as reachable from other machines. There is no TLS:
across a network, put it behind a reverse proxy that terminates TLS, or an SSH tunnel.

**No CORS.** The API sends no `Access-Control-Allow-*` headers at all, so a browser page from
another origin can't read its answers, and its preflights fail (they come without the token).
A web UI will be served by the daemon itself, from the same origin.

**Nothing from a caller is read as a path.** A torrent is added as a magnet link (anything that
isn't `magnet:` is refused, since the library takes any other string for a file to read) or as
the `.torrent`'s bytes: the request body with `Content-Type: application/x-bittorrent`, or
base64 in JSON. `Session::add_metainfo` takes the bytes. A resume file is resumed by its info
hash among those `GET /resumable` lists from the session's own resume directory, never by
path. A torrent's `root`, where its files are written, is the one path a caller gives; it has
to be absolute, and it's as much as the app's user can choose, which is the point of the API.

## Consequences

- Scripts drive the client with `curl` and a token; the app and the daemon can't drift apart
  in what an operation means.
- The holder of the token can write wherever the daemon's user can, through `root` and the
  `download_dir` setting, and read the settings, proxy password included. The token is as
  sensitive as that user's shell; whoever runs it on a network has to treat it so.
- Polling is the way to watch: there's no event stream yet. The library's event bus (what the
  app's charts draw from) could be served as server-sent events later, under v1.
- `downloader daemon` runs its own small tokio runtime for the server beside the session's, so
  the session's own runtime is still started and stopped only by the session.
