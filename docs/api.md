# The control API

`downloader daemon` runs the client with no window and is driven over HTTP. It runs every
torrent in the data directory, as the app would, with the settings the app saved; the app and
the daemon can't run on the same data directory at once. Why it's built this way is in
[ADR 1](adr/0001-control-api.md).

## Where the client keeps its files

Each kind of file is in the directory the platform has for it. On Linux that is the XDG Base
Directory Specification, so `$XDG_CONFIG_HOME` and the rest move them. macOS has one
directory for the first three.

| | Linux | macOS |
| --- | --- | --- |
| Settings: `settings.json`, the app's `gui.json` | `~/.config/baikor` | `~/Library/Application Support/baikor` |
| Data: `resume/` (the torrents), `lock` | `~/.local/share/baikor` | the same |
| State: `api-token`, `dht.db` | `~/.local/state/baikor` | the same |
| Cache: the app's country database | `~/.cache/baikor` | `~/Library/Caches/baikor` |

`DOWNLOADER_DATA_DIR` puts all of it in the one directory it names, for a client apart from
the user's own. A version from before the directories were told apart kept everything in the
data directory; the first start of this one moves those files to their places.

## Starting it

```sh
downloader daemon                          # http://127.0.0.1:9180, this machine only
downloader daemon --listen 127.0.0.1:0     # any free port; the line below says which
downloader daemon --listen 0.0.0.0:9180    # every interface: other machines can reach it
DOWNLOADER_DATA_DIR=/srv/torrents downloader daemon
```

Once it listens it prints one line to stdout:

```
control API on http://127.0.0.1:9180/api/v1, token in /home/me/.local/state/baikor/api-token
```

Ctrl-C or SIGTERM stops it, saving every torrent's progress first. `RUST_LOG` sets how much it
logs (default `info`).

There's no TLS. To reach it from another machine, prefer an SSH tunnel (`ssh -L
9180:127.0.0.1:9180 server`) or a reverse proxy that terminates TLS over `--listen 0.0.0.0`.

## Authentication

Every request needs the token:

```
Authorization: Bearer <token>
```

The token is `$DOWNLOADER_API_TOKEN` if that's set (16 printable characters at least, no
spaces), else the contents of `api-token` in the state directory, which the first run creates
with a random token, readable by its owner only. Delete the file and restart to get a new one.

Without the token, or with a wrong one, every request (whatever its path) is answered `401`
and nothing is done. The API sends no CORS headers, so web pages from other sites can't use it.

The examples below assume

```sh
API=http://127.0.0.1:9180/api/v1
AUTH="Authorization: Bearer $(cat ~/.local/state/baikor/api-token)"
```

(the file is in `~/Library/Application Support/baikor` on macOS).

## Conventions

- Bodies are JSON (`Content-Type: application/json`), except a `.torrent` upload.
- Success is `200` with a JSON body, `201` with `{"id": N}` for something added, or `204` with
  none. Failure is a 4xx or 5xx status with `{"error": "what went wrong"}`: `400` for a request
  that doesn't make sense, `401` without the token, `404` for an unknown torrent or path, `409`
  for an operation the torrent's state doesn't allow.
- JSON objects sent are checked: an unknown field is a `400`, not ignored.
- Objects received may gain fields within `/api/v1`; ignore the ones you don't know.
- A torrent's `id` is a number, valid from when it's added until it's removed or the daemon
  restarts (ids are given afresh at each start; the `info_hash` is the lasting name).
- Most operations are taken in and carried out a moment later: after a `pause`, the torrent
  shows as paused at the next look or the one after.

## Torrents

### `GET /torrents`

Every torrent, as an array of objects. Each has an `id` and a `kind`, which says what else is
there:

| `kind` | what it means | other fields |
|---|---|---|
| `resolving` | a magnet's metadata is being fetched, or a file read | `source`, `elapsed_ms` |
| `choosing` | added with `choose`, waiting for `start` | `info_hash`, `name`, `root` (the suggested one), `files`, `total_size` |
| `queued` | waiting for one of `max_active_downloads` slots | progress (below) |
| `downloading` | running: downloading, or seeding once `completed` is true | progress |
| `paused` | stopped; `reason` is `user` or `ratio_reached` | progress, `reason` |
| `checking` | its files are being hashed again | `name`, `checked_pieces`, `total_pieces` |
| `failed` | it went wrong; `error` says how | `source`, `error` |

Progress is `info_hash`, `name`, `root`, `files` (each `path`, `size`, `selected`, `priority`, `have`, `pad`),
`total_size`, `downloaded`, `wasted`, `uploaded`, `left`, `verified_pieces`, `total_pieces`,
`completed`, `download_bps`, `upload_bps`, `time_left`, `peers`, `reach`, `sequential`, `edges_first`, `super_seed`,
`trackers` and
`feed`. `peers` and `trackers` are empty while paused. Files with `pad` true are BEP 47 padding:
they are never on disk; leave them out of what you show, but keep them in `selected` lists.
A file's `have` is how many of its bytes are here and verified, whether it is selected or not: a
skipped file has what the pieces it shares with a wanted one brought.

Each of `peers` is `addr`, `client`, `progress` (the share of the torrent it has, 0 to 1),
`downloaded`, `uploaded`, `download_bps`, `upload_bps`, `choked_us`, `choked_them`,
`interested_us`, `interested_them`, `encrypted` and `transport`: `tcp`, `utp`, or `http` for a
web seed, whose `addr` is its URL. `utp` is true when `transport` is `utp`, for clients written
before there was a `transport`.

Every torrent, whatever its `kind`, also has `category` (a name, or null) and `tags` (names,
in order, each once): see [Categories and tags](#categories-and-tags). And `added`, when it
was added, in seconds since the Unix epoch: kept in its resume file, so the same after a
restart, and null for a torrent added before this was kept.

`reach` is what became of the peers a running torrent has tried, each address counted once by
how its last dial went (null unless it's `downloading`): `connected` now, `incoming` of those
that dialled us, `trying` (being dialled or waiting to be), then the ones that failed, as
`no_answer` (nothing came back), `turned_away` (it answered, then hung up or stalled before the
handshake was done), `refused` (nothing listens on the port), `no_route` (this network can't get
to the address) and `other`; and `limit`, the `max_peers_per_torrent` setting (null for none),
at which nothing more is tried. Refreshed once a second.

`time_left` is when a download would be done, in seconds from now: `{"likely": 310, "soonest":
240, "latest": 450}`. The finish falls between `soonest` and `latest` about four times in five,
going by how well the download's speed over one stretch has foretold the next, for stretches
about as long as what remains. In the first seconds, before there's history to judge by, all
three are what's left at the speed now. `latest` is null for a download that stalls too much to
name one, and the whole of it is null when the torrent is complete, isn't running, or nothing
is arriving.

```sh
curl -s -H "$AUTH" $API/torrents | jq '.[] | {id, kind, name, completed}'
```

`GET /torrents?lists=0` is the same with every torrent's `files`, `peers` and `trackers` left
empty (a `choosing` one keeps its `files`): far less to build and to send when the torrents
have hundreds of peers or thousands of files. A client that shows a list and asks for it often
should ask this way, and `GET /torrents/{id}` for the one torrent it shows more of.

### `GET /torrents/{id}`

One torrent, the same object as in the list; `404` if there's no such torrent.

### `POST /torrents`

Adds a torrent and answers `201` with `{"id": N}`. Either a magnet link:

```sh
curl -s -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"magnet": "magnet:?xt=urn:btih:...", "root": "/srv/torrents/linux"}' $API/torrents
```

or a `.torrent` file's contents, as the body:

```sh
curl -s -H "$AUTH" -H 'Content-Type: application/x-bittorrent' \
  --data-binary @debian.torrent "$API/torrents?root=/srv/torrents/linux&paused=true"
```

or base64 in JSON, `{"torrent": "<base64>"}`. A path to a `.torrent` is never taken: the
daemon may be on another machine, and it won't read its own files for a caller. In JSON:

| field | |
|---|---|
| `magnet` | a `magnet:` link (BEP 9, BEP 46 `xs=urn:btpk:` and BEP 53 `so=` included) |
| `torrent` | a `.torrent`'s contents, base64; give this or `magnet`, not both |
| `root` | the directory its files go under, absolute; if not given, its category's folder, and without one the `download_dir` setting |
| `choose` | `true` to stop once the torrent is known, as `choosing`, for `start` to say where and which files |
| `paused` | `true` to add it paused |
| `category` | the category it's in |
| `tags` | its tags, a list of names |

With a `.torrent` body, these go in the query string: `root`, `choose`, `paused`, `category`,
and `tag` once per tag (`?category=Films&tag=new&tag=to+watch`).

A torrent that's in the daemon already shows up as a new entry that's `failed` (it says why),
not as a second copy. A magnet or `.torrent` for a torrent whose entry has failed retries it.
Bytes that aren't a torrent, or a magnet that names none, are a `400` and nothing is added.

### `POST /torrents/{id}/start`

For a torrent in `choosing`: starts it. The body is optional:

```json
{"root": "/srv/torrents/elsewhere", "selected": [true, false, true], "priorities": ["high", "normal", "normal"]}
```

`root` defaults to the suggested one, `selected` (one flag per file, as `files` lists them) to
what the magnet's `so=` chose, else every file, and `priorities` (one of `low`, `normal`,
`high` per file) to `normal`. `409` for a torrent that isn't choosing.

### `PATCH /torrents/{id}`

Changes how a torrent downloads; any of

```json
{"selected": [true, false], "priorities": ["high", "normal"], "sequential": true, "edges_first": true,
 "super_seed": false,
 "category": "Films", "tags": ["seen"]}
```

`category` puts it in a category, and `null` in none; `tags` replaces its tags (`[]` for
none). Neither moves its files.

`selected` has one flag per file and only the selected files are downloaded from then on
(pieces they share with others are still fetched). `priorities` has one of `low`, `normal`
and `high` per file: the pieces of higher ones are fetched first, the rarest first among
them. `sequential` fetches pieces in order, for
playing a file while it downloads. `edges_first` fetches the first and last hundredth of each
file (a piece at least) before the rest of it, within the files' priorities: a video's index
is at one end or the other, and it can't be played without it. `super_seed` is BEP 16, for the first seeder of a torrent.
`204`.

### `POST /torrents/{id}/pause`, `/unpause`, `/recheck`

Pause stops its connections, keeping its files and progress; unpause starts it again. Recheck
hashes its files again and carries on from what's really on disk. `204`.

### `POST /torrents/{id}/move`

Moves a torrent's files to another folder, `{"to": "/srv/torrents/elsewhere"}`, and carries
on from there without a recheck. The folder has to exist. On the same volume it's at once;
across volumes the files are copied, the torrent's `kind` is `moving` meanwhile (with
`moved_bytes` and `total_bytes`), and the reply comes when it's done. `204`. `409` with the
reason when it can't be moved (it's still resolving or being checked, the folder already has
something of that name) or the move fails part-way, in which case the torrent is where it was.

### `POST /torrents/{id}/rename`

Renames one of a torrent's files, a folder of them, or its top level:
`{"path": "Album/disc 1/01.flac", "name": "01 Intro.flac"}`. `path` is where it is now,
relative to the torrent's folder, as the `files` of the torrent give it; `name` is a single
name, and the file or folder stays in the folder it's in. It is renamed on disk and the
torrent carries on with what it had, without a recheck; what the torrent itself calls its
files doesn't change, so peers and web seeds notice nothing. `204`. `409` with the reason when
it can't be: nothing of the torrent is at `path`, `name` has a slash in it, another file has
that name already, or the torrent is still resolving, being checked or being moved.

### `POST /torrents/{id}/trackers`, `DELETE /torrents/{id}/trackers`

Adds a tracker to a torrent, or takes one off; the body is `{"url": "https://tracker.example/announce"}`.
An added tracker is announced to at once, a removed one is told we've stopped, and the list as
edited is kept across restarts. `204`. `400` for a URL that's no tracker's, `409` when it's
already listed or the torrent is private (BEP 27: its peers come from the trackers it came
with).

### `POST /torrents/{id}/reannounce`

Asks for peers now: one tracker with `{"tracker": "<its url>"}`, every tracker with no body.
`204`. `429` when the tracker was announced to too recently (the error says when it can be
asked again), `409` when the torrent isn't running.

### `DELETE /torrents/{id}`

Removes it. Its files stay unless `?delete_files=true`. `204`; the torrent is gone from the
list at once, and deleting files finishes in the background.

```sh
curl -s -X DELETE -H "$AUTH" "$API/torrents/3?delete_files=true"
```

## Resume files

### `GET /resumable`

Torrents with a resume file in the data directory that aren't running: each `path`, `name`,
`root`, `info_hash`, `verified_pieces`, `total_pieces`, `total_size`, `paused`. The daemon
starts with every one of them running, so this is empty unless one was removed from the
session without its file (by an app on the same directory earlier, say).

### `POST /resumable/{info_hash}`

Picks one of those back up, by its info hash (40 hex digits). `201` with `{"id": N}`; `404` if
there's no such file among them.

## Categories and tags

A torrent is in one category at most and has any number of tags. Both are names: up to 100
characters, kept without the space around them, no line breaks; a name that isn't one is a
`400`. They're kept in the torrent's resume file and come back with it.

A tag is there for as long as a torrent has it. A category can also be made ahead of its
torrents and given a folder, which is where a torrent *added* with that category goes when no
`root` is given. That's all the folder does: putting a torrent in a category later, changing
the category's folder, or deleting the category moves nothing. Any name will do as a
torrent's category, made ahead or not.

### `GET /categories`

Every category: the ones made here, and any other a torrent has.

```json
[{"name": "Films", "dir": "/srv/films", "torrents": 12}, {"name": "Music", "dir": null, "torrents": 0}]
```

### `PUT /categories/{name}`

Makes the category, or changes its folder. The body is optional: `{"dir": "/srv/films"}`, an
absolute path; without one (or with `null`) its torrents go to `download_dir`. `204`.

```sh
curl -s -X PUT -H "$AUTH" -H 'Content-Type: application/json' -d '{"dir": "/srv/films"}' $API/categories/Films
curl -s -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"magnet": "magnet:?xt=urn:btih:...", "category": "Films"}' $API/torrents   # into /srv/films
```

### `DELETE /categories/{name}`

Deletes it: the torrents in it are in none from then on, and stay where they are. `204`, or
`404` if there's no such category.

The made categories are also the `categories` setting (`{"Films": {"dir": "/srv/films"}}`).
Taking one out of the settings forgets its folder and leaves its torrents in it.

## The session

### `GET /status`

Totals and the network: `download_bps`, `upload_bps`, `dht_nodes` (null without a DHT node),
`listen_port`, `port_mapping` (`off`, `searching`, `mapped` or `unavailable`), `external_ip`,
`interface` and `proxy`.

### `GET /settings`

The settings, as the app's Settings dialog has them: `listen_port` (0, the default, for a free
one found at each start; `/status` has the one in use), `download_dir`, `dht`,
`dht_read_only`, `max_peers_per_torrent`, `download_limit`, `upload_limit` (bytes per second),
`seed_ratio_limit`, `encryption` (see below), `utp`, `port_mapping`,
`max_active_downloads`, `interface`, `proxy` (null, or its `kind`, `host`, `port`, `username`,
`password`, `trackers`, `peers`), `client` (see below), `categories` (see
[Categories and tags](#categories-and-tags)), `tuning` (see [`GET /tunables`](#get-tunables)).
For the limits and caps, 0 means none.

`encryption` is how peer connections are disguised with MSE, as three parts:

- `outgoing`, how connections we dial open: `plaintext`, `plaintext_first` (the default: MSE
  only if the peer hangs up on a plaintext handshake), `mse_first`, `mse`.
- `incoming`, what is taken from peers dialling us: `plaintext`, `either` (default), `mse`.
- `stream`, what follows an MSE exchange: `plaintext`, `prefer_plaintext` (default),
  `prefer_rc4`, `rc4`.

A `PATCH` gives the parts it wants and the others go back to their defaults:
`{"encryption": {"outgoing": "mse_first", "stream": "rc4"}}`. The words it used to be are
still taken: `"disabled"` (plaintext both ways), `"prefer"` (the default) and `"require"`
(`mse` both ways with `rc4`).

`client` is what the client calls itself, the way a browser's user agent string can be
changed. `null`, the default, is its own name at the running version. Otherwise all four of:

- `peer_id_prefix`: what the 20-byte peer id starts with (`-qB5310-`), at most 20 printable
  ASCII characters.
- `peer_id_fill`: how the rest of it is made up at each start: `bytes` (anything),
  `url_safe` (letters, digits and `-_.!~*()`, as libtorrent does) or `base36_sum` (digits and
  lower-case letters summing to a multiple of 36, as Transmission does).
- `name`: the extended handshake's `v`.
- `user_agent`: the `User-Agent` sent to HTTP trackers and web seeds.

Only these names change: the order of announce parameters, the handshake's reserved bits and
the extensions offered stay this client's. One that doesn't fit where it's sent is a `400`.

### `PATCH /settings`

Changes the settings given, keeps the rest, and saves them:

```sh
curl -s -X PATCH -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"upload_limit": 1048576, "seed_ratio_limit": 2}' $API/settings
```

Answers `{"restart_needed": true}` if something changed that only takes effect at the next
start (the listen port, DHT, encryption, uTP, port mapping, interface, proxy, and the tunables
that say so); the limits and caps apply at once. An unknown setting or a value of the wrong
type is a `400`, and nothing changes.

Under `tuning` a patch names the tunables it changes and the others stay, those of the same
group too:

```sh
curl -s -X PATCH -H "$AUTH" -H 'Content-Type: application/json' \
  -d '{"tuning": {"connections": {"half_open": 64}, "peers": {"bad_peer_ban": 3600}}}' $API/settings
```

A tunable outside its range is a `400` that says what the range is.

### `PUT /settings`

Replaces them all; a setting left out takes its default. Same answer as `PATCH`.

### `GET /tunables`

What there is under the `tuning` setting: how much memory, how many connections, how long to
wait. A list, in the order of the settings, of

```json
{
  "group": "connections",
  "name": "half_open",
  "about": "Outbound connection attempts in flight across the whole client. ...",
  "unit": "count",
  "default": 256.0,
  "min": 1.0,
  "max": 65536.0,
  "applies": "live"
}
```

which is the setting `tuning.connections.half_open`. `unit` is `count`, `bytes`,
`bytes_per_sec` or `secs`: a count, a size or a rate is a whole number, and a time is a number
of seconds that may have a fraction.
`applies` says when a change is felt: `live` (within about a second, or from the next time
something waits that long), `new_connections`, `new_torrents` (when a torrent next starts) or
`next_start`.

In `settings.json` a key that names no setting is ignored, with a warning in the log, and a
tunable outside its range is moved to the nearest end of it.

### `GET /interfaces`

The network interfaces the `interface` setting can name.

### `GET /clients`

What the client can call itself: `ours`, its own identity at the running version, and
`presets`, each a `label` (`qBittorrent 5.3.1`) and the `client` that copies it. A preset's
`client` is what the `client` setting takes.

### `GET /logs?since=N`

The daemon's recent log lines (the last 5,000) after the first `N` it has produced: `{"seen":
M, "lines": [...]}`. Pass `M` back as `since` next time to get only what's new. `DELETE /logs`
empties the buffer.

## A whole download with curl

```sh
id=$(curl -s -H "$AUTH" -H 'Content-Type: application/x-bittorrent' \
  --data-binary @debian.torrent $API/torrents | jq .id)
until curl -s -H "$AUTH" $API/torrents/$id | jq -e '.completed == true' >/dev/null; do
  curl -s -H "$AUTH" $API/torrents/$id | jq -r '"\(.kind) \(.verified_pieces)/\(.total_pieces)"'
  sleep 5
done
curl -s -X DELETE -H "$AUTH" $API/torrents/$id
```
