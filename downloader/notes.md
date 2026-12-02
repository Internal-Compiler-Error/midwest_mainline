# Roadmap (autonomous session started 2026-09-06)
The user asked for "as many features of a typical bt client as make sense", with quality
passes on existing code in between. One feature per commit. Status is kept here so it
survives context resets; re-read before acting.

- [x] Data directory: `dirs::data_local_dir()/downloader`, override `DOWNLOADER_DATA_DIR`,
      for dht.db and resume files, CLI and GUI alike
- [x] DHT (BEP 5) via the sibling `dht` crate: embedded migrations in the crate, session
      started in the background, announcer for swarms and the metadata fetcher, Port message
- [x] DHT crate: external IP learned from BEP 42 responses instead of `public-ip`
- [x] Event bus: everything the library does as one stream (`events.rs`), and the GUI's
      Insights panel of live charts built from it
- [ ] Torrent creation (user, 2026-09-06: "No don't do torrent creation yet")
- [ ] DHT crate rework (user: "very badly designed, change it however you wish"): lookups
      that don't wait for a whole round; drop SQLite for an in-memory table saved to a file?
- [x] Auto-resume every torrent in the data dir on startup
- [x] Pause/resume per torrent; remove with files vs remove keeping files
- [x] Peer list in the GUI (address, client, rates, progress, flags)
- [x] Persisted settings (listen port, default download dir, max peers) + settings dialog
- [x] Global speed limits
- [x] File selection, and priorities (strict tiers over rarest first, docs/adr/0002-file-priorities.md)
- [x] Local Service Discovery (BEP 14)
- [x] Seeding ratio / stop seeding
- [x] Peer stream abstraction (`PeerStream`: Tcp | Encrypted | Utp), no behaviour change
- [x] MSE (BEP "protocol encryption"): DH + RC4 stream wrapper, initiator and responder,
      settings Disabled/Prefer/Require with plaintext fallback
- [x] Port mapping: NAT-PMP/PCP via `crab_nat`, UPnP via `igd-next`
- [x] Force recheck
- [x] Sequential download
- [x] Edges first: each file's first and last pieces before the rest
- [x] Status bar: total rates, DHT node count, listen port, port mapping state
- [x] Download queue: `max_active_downloads`, seeding doesn't count
- [x] Tracker status in the details panel; announce retries with backoff
- [x] GUI conveniences: pause/resume all, Show in Finder, drop .torrent files on the window,
      completion notifications, first torrent selected by itself
- [x] PEX `added.f` flags both ways; dial hints (uTP first, plaintext) from peer memory
- [x] Dependencies upgraded to the latest (user's request)
- [x] uTP via `librqbit-utp` on the listen port's UDP number; the DHT node moved to the
      next port up (the crate can't take a shared socket, see the uTP section)
- Quality pass every 2-3 features: tests, clippy, pnpm check, code review, notes vs code

Decisions made without the user (to report): data dir location; remove now asks (keep files
or delete files) instead of always deleting; the endgame raced-piece cap is now 32 MiB of
pieces rather than 5% of the piece count (2% waste on the 3068-piece Arch ISO vs 0.2% on
Silo came from the count-based cap). The DHT node's UDP port is `listen_port + 1` (6882 by
default), not 6881: uTP needs the listen port's number and the uTP crate can't share a
socket; anyone with only 6881/UDP forwarded loses inbound DHT queries until 6882 is too.

# Thoughts on actors in rust
An actor should probably do the following
1. define publicly an enum of events it can emit
2. define privately an enum of commands it can process
3. a handle that just holds a sender to the actual actor, it sends the commands
4. the actor takes itself by value to run its event loop

# general design
One key mantra, *slow peers* can't block other peers from proceeding.

The peer-selection algorithm is UCB (Upper Confidence Bound) over per-peer download rate --
see `PeerStatistics::score`/`rx_speed_ucb` in peer.rs and `TorrentSwarm::best_peer`. This is
the whole point of this project, not an implementation detail. Anything that would pollute the
reward signal (e.g. duplicate/redundant requests feeding stats from discarded data) should be
treated as a cost, not a free feature.

# endgame mode: deliberately not implemented
Considered and rejected (see git history around the "rarest-first piece selection" /
choking-algorithm commits). Reasons:
- A safe implementation needs "is this piece already verified" checked and the storage write
  to happen atomically. The natural way to add it here splits check-from-write across an
  await point, which is a TOCTOU: a slower duplicate fetch can finish after the check passes
  and overwrite an already-verified-good piece with bad/different data. Closing that requires
  moving the write behind the actor that owns `verified` (a bigger change than endgame mode
  itself), not a quick guard.
- Duplicate concurrent fetches of the same piece from multiple peers would feed
  `PeerStatistics` (`picked_count`, `mean_rx`) from the losing/discarded attempts too --
  directly polluting the UCB signal above.
- The actual problem endgame mode exists to solve (one slow/stalled peer holding up the last
  piece indefinitely) is already handled by `BLOCK_REQUEST_TIMEOUT` + the retry path in
  `download.rs`: a stalled request now fails within ~30s and gets re-picked, and UCB naturally
  deprioritizes a peer with a poor track record on retry.
If this gets revisited, the write-atomicity issue is the one that actually has to be solved
first -- everything else is secondary.

# magnet links: supported (tracker-only). DHT: still out of scope
Magnet links work as of 2026-09-05 -- `magnet:?xt=urn:btih:...&tr=...`, hex or base32 info
hash. **Peer discovery is tracker-only**: the `&tr=` params are the sole peer source, because
DHT remains deliberately unimplemented (that was the explicit instruction when this was added).
A magnet with no `tr=` params is therefore rejected at parse time rather than accepted and left
spinning at 0% -- without DHT there is genuinely nowhere for it to find a peer.

How it hangs together (`magnet.rs` + `metadata.rs`):
1. `parse_magnet` pulls the info hash, display name, and tracker list out of the URI.
2. `metadata::fetch` announces to those trackers with nothing but the info hash, which is why
   `HttpAnnouncer`/`UdpAnnouncer` were changed to key on a bare `InfoHash` rather than an
   `Arc<Torrent>` -- pre-metadata there is no `Torrent` to give them.
3. For each peer the trackers return, it does the BEP 9 *consuming* side (the half that was
   deliberately skipped when ut_metadata was first added serve-side-only): BEP 10 extended
   handshake, then request the info dict in 16KiB pieces, honouring the ut_metadata id the
   peer negotiated rather than assuming one.
4. The reassembled bytes are SHA-1'd and checked against the info hash from the URI. That check
   is the only reason it's safe to accept metadata from an untrusted peer, and it's tested
   directly (`rejects_metadata_that_doesnt_match_the_info_hash`).
5. The verified info dict is wrapped back into a synthetic `.torrent` (info dict embedded
   byte-for-byte, so the recomputed hash necessarily matches) and handed to the existing
   `parse_torrent`, after which the normal download path runs completely unchanged.

The entry-point restructure this was once deferred over turned out to be avoidable: rather than
teaching `BtClient`/`TorrentStorage`/`PeerFactory` to tolerate a metadata-less `Torrent`, the
metadata phase happens entirely *before* any of them exist, and they still only ever see a fully
parsed `Torrent`. `load_source` is the single entry point that takes either a path or a magnet.
That dodge isn't free, though, and the earlier analysis wasn't simply wrong: because metadata is
fetched to completion up front, there's no partial-metadata resume and nothing to show during
the fetch beyond a spinner. Teaching the download path to start with an incomplete `Torrent`
is still what you'd need for either of those.

The `dht` crate in this workspace (`../dht`, `DhtSession::bootstrap`/`get_peers`) is still
unused by the downloader. Wiring it in is the remaining piece if trackerless magnets are ever
wanted; nothing in the current design blocks it -- `metadata::fetch` would just need a second
peer source alongside `spawn_announcers`.

# "fully spec compliant" scope: closed, 2026-09-05
`/goal`'s Stop hook holds the session open until the downloader is "fully spec compliant" --
but that target is unbounded: there are 60+ BEPs, several mutually exclusive (BitTorrent v2 /
BEP 52 is a different info-dict format, not an add-on) or not even official BEPs (MSE/PE
connection encryption). Asked the user directly where "done" should mean done. Answer, for any
future agent (or Stop hook) re-litigating this: **current scope is the accepted stopping point.**

Implemented: BEP 3 (core wire protocol), BEP 6 (Fast Extension), BEP 7 (IPv6 peers/trackers),
BEP 9 (`ut_metadata`, **both** serve and fetch sides), BEP 10 (Extension Protocol), BEP 11
(PEX), BEP 27 (private-torrent flag disables PEX -- see below), plus magnet-link entry
(tracker-only, see the section above).

Out of scope, explicit decision: BEP 5 (DHT). Magnet links were later added *without* it, on
trackers alone -- see the magnet section above.

Not pursued, and not equivalent to the above -- these were never asked about, just not picked
up, because the project's actual point is UCB peer selection, not exhaustive BEP coverage:
BEP 29 (uTP transport), BEP 52 (v2 torrents), MSE/PE (peer connection encryption).

BEP 27 is the one exception worth calling out: it got fixed anyway, unprompted by the "current
scope" answer, because PEX (already shipped) using a private torrent's peers is a live spec
violation in code that exists today -- not a new feature request. That's the bar for reopening
this after this commit: a bug in what's already built, not a new BEP.

# Resumption, 2026-09-05
Split of responsibility, per the user's framing: the **library** owns the resume-file format
and all reading/writing of it (`resume.rs`); a **UI** only decides where those files live,
finds them again, and hands one to `Session::resume` / `BtClient::add_torrent_resumed`. Both
front ends use `./resume/` so the CLI and the GUI can resume each other's downloads.

Format: one bencoded file per torrent, `<info hash hex>.resume`, keys `info` (the raw info
dict, verbatim), `root` (the download directory, see below), `trackers`, `verified` (BEP 3
bitfield layout), `version` (2). Storing the info
dict is what lets a *magnet*-sourced download resume without going back to the network for
metadata; it's also why the file is written immediately, before any piece is verified.

What's trusted: only the bitfield, and only because a bit is set strictly after a piece was
written *and* hash-verified, so the file is always a subset of what's on disk. That invariant
holds only if the target files are still their full size, so a resume refuses (rather than
silently `set_len`s) any missing or wrong-sized file. Nothing is re-hashed on resume: a full
rehash of a large torrent would make resuming slower than starting over, and the invariant
above is what every other client relies on too. Writes are tmp+rename so a crash mid-write
can't leave a truncated file that parses as "nothing verified" -- a decoder rejects a
truncated file outright anyway.

Spec wrinkle worth knowing: a torrent that was already complete when resumed starts the
announcers with `sent_completed = true`, because BEP 3 says `event=completed` must not be
sent for a download that was complete when the client started.

# Peers are owned, not messaged, 2026-09-05
`PeerHandle`/`PeerCommands` (a task per peer connection, driven over an mpsc channel, with
`watch` snapshots of its state) and the separate `Download` task are gone. The user's read was
that the command channel existed only to sidestep `&mut self` on a peer, and that a peer
should have exactly one owner. It does now: `TorrentSwarm::peers` is a `Vec<Peer>`, and the
swarm's single `work_loop` polls every peer's socket (`select_all` over the `Framed`s, rotated
so no peer is always first), the command channel, and the timers. Everything that used to be
a request/response pair over channels -- pick a peer, pick a piece, is it all verified,
hash this piece -- is a plain method call on `&mut self`. Piece assembly is swarm state
(`missing`, `in_flight`, per-peer `requested`).

What the channel is still used for is ownership transfer and results from spawned work: a
handshaken socket from the inbound listener or a dial task (`PeerConnected`), a failed dial,
tracker results. That's not the same thing as commanding a peer.

The deliberate trade, chosen by the user over a per-peer writer task: writes are direct
awaits on the loop, so a peer whose kernel send buffer is full (a downloader we're uploading
to that stopped reading) stalls the *whole* swarm -- reads from every other peer included --
until it drains or dies. If a swarm-wide pause ever shows up, look here first.

UCB numbers were kept exactly: `picked_count` counts block requests (not pieces), the rate
is updated per block, `t` is pieces completed this session.

# Download root is per torrent, 2026-09-05
`Torrent` no longer bakes a location into its file paths: they're relative (`<name>` for a
single file, `<name>/<path...>` otherwise) and the root is an argument to
`BtClient::add_torrent`, `Session::start`, and the CLI (`downloader <source> [dir]`, default
cwd), the way every mainstream client asks per torrent. The GUI asks with a folder picker on
every add, starting from the last answer. The resume file records the root so resuming never
asks again -- `Session::resume` takes only the resume file.

# Many torrents, add and remove at runtime, 2026-09-05
`BtClient` is no longer consumed by a `work()`: it starts its inbound listener when created
(so it must be created on a runtime) and keeps the swarm handles in a map the listener reads
through a `Weak`, so dropping the last clone of the client stops every swarm and the listener.
`add_torrent`/`remove_torrent` take `&self`; a second add of the same info hash is refused
before any file is touched.

`Session` is a list keyed by a session-local `TorrentId`. Each torrent is one task that
resolves, adds, runs the resume saver, then waits for either session shutdown (files and
resume data kept) or removal. Removal, per the user's decision, deletes both the resume file
and the data (`root/<top level>`), after the saver has finished so the two can't race. The
entry leaves `torrents()` immediately; deletion finishes in the background.

# What the console found on a 2.9 GB, 4 MiB-piece torrent, 2026-09-05
Three bugs that a 217 MB / 256 KiB-piece torrent never surfaced:

- **UCB scored NaN until the first piece completed.** `t` was pieces done this session, so
  `sqrt(ln 0 / n)` = NaN, and `f64::total_cmp` sorts NaN *above* +inf: the first peer picked
  beat every fresh peer (score +inf) on every pick. `t` is now total block requests to anyone,
  floored at 1. Test: `peer::test::ucb_score_is_never_nan`.
- **No per-peer request cap.** One peer was handed 100 pieces = 25,600 outstanding blocks;
  clients cap their request queue (250-500) and reject the rest. `MAX_OUTSTANDING_BLOCKS_PER_PEER`
  = 256 now skips a loaded peer. Related: the in-flight limit was 100 *pieces*, which for 4 MiB
  pieces was 400 MB of buffers; it's `MAX_INFLIGHT_BYTES` = 64 MiB.
- **TCP connects had no timeout.** Most tracker addresses are unreachable and the OS takes
  ~75s to say so; with 8 metadata fetches at a time a magnet tried 16 peers in its 120s
  budget and failed. `wire::connect` bounds every dial at `CONNECT_TIMEOUT` (5s) and the
  fetcher runs 32 at once.

Result on the same torrent: metadata in seconds (128 dead addresses written off), ~4-5 MB/s
spread across ~200 peers. Note for the earlier "UCB works" impression: before the NaN fix,
every download was single-peer until its first piece completed, so any speed seen then came
from one peer's pipelining, not from selection.

# UCB reward is windowed throughput, not per-block speed, 2026-09-05
The reward used to be a lifetime mean of `block length / time since that block was
requested`. With up to 256 blocks queued at a peer, that wait is almost all queueing behind
the other blocks, so a fast peer with a full queue scored like a slow one, and the number
never changed once the queue depth settled. `PeerStatistics::rx_rate` is now bytes delivered
in the last `RATE_WINDOW` divided by the time the peer has been busy within that window
(`requests_started` marks when its queue went from empty to non-empty). It's computed at
each delivery and held while the peer is idle, so an idle peer keeps its last measured rate
instead of decaying to zero and never being picked again. The choking algorithm ranks by the
same number. Tests: `throughput_ignores_queue_depth_and_idle_time`,
`throughput_forgets_deliveries_older_than_the_window`.

# UCB's rate is normalised before the bonus is added, 2026-09-05
UCB1's bonus `sqrt(ln t / n)` is sized for rewards in 0..=1. Added to a rate in bytes per
second (millions) it was invisible, so exploration ended with each peer's first pick and the
one peer that happened to measure fastest took every request it had room for. `best_peer`
now divides each rate by the fastest rate in the swarm, so a peer at 80% of the best speed
with far fewer picks still wins some. Test: `a_rarely_picked_peer_can_outscore_the_fastest_one`.

# Requests are pipelined through a per-peer window, 2026-09-05
A piece used to be requested in one burst: all of its blocks at once, 256 requests for a
4 MiB piece, at the edge of what many clients tolerate (libtorrent-based ones queue 500,
some cap at 250 and reject or disconnect past it). Now `InFlight` keeps a cursor over the
blocks not yet requested and `TorrentSwarm::refill` tops each peer up to its
`request_window`: `REQUEST_PIPELINE_TARGET` seconds of its measured throughput in blocks,
clamped to `MIN_REQUEST_WINDOW..=MAX_REQUEST_WINDOW`. It's a congestion window sized to the
bandwidth-delay product, with both terms measured rather than probed for. A fresh peer gets
the floor, its first deliveries give it a rate, and the window grows from there. `best_peer`
only hands a peer another piece when its window has room for more than what it already holds
(outstanding plus not yet requested), so the top-scored peer can't be given the whole budget
at startup. A choke now fails the peer's pieces immediately, since BEP 3 says a choke
discards outstanding requests and refill won't ask a choked peer for more; before, they idled
out the stall timeout. Tests: `requests_are_paced_by_the_peers_window`,
`request_window_follows_the_measured_rate_within_its_bounds`.

The net is only as wide as `MAX_INFLIGHT_BYTES / piece size` busy peers (32 on a 4 MiB
piece torrent); the window doesn't change that bound.

# Peers are remembered across connections, 2026-09-05
Until now a peer was forgotten the moment it went away: its statistics lived on the `Peer`
and died with the socket, a failed dial was retried every time a tracker or PEX handed the
address out again, and a peer that hung up after delivering nothing, or that sent garbage,
was welcome straight back with the infinite UCB score of a stranger. `TorrentSwarm::known`
maps every address with a history to a `KnownPeer`:

- a failed dial backs the address off for `DIAL_BACKOFF`, doubling per consecutive failure
  up to `DIAL_BACKOFF_MAX`; a successful connection clears it
- a disconnect with nothing exchanged in either direction (`received + sent == 0`) puts the
  address on `FRUITLESS_PEER_COOLDOWN`
- a piece that fails its hash, or a protocol violation, bans the peer for `BAD_PEER_BAN`;
  inbound connections from a banned peer are refused before the opening exchange. Pieces
  are assigned whole to one peer, so a bad piece convicts exactly one sender.
- a returning peer starts with `PeerStatistics::for_reconnect()` of its last connection:
  the measured rate and pick count, so UCB treats it as the peer it already knows, and its
  request window opens at the size it earned

Backoff and cooldown only gate our dials; inbound from such a peer is accepted, since
failing to reach them says nothing about them reaching us. The table is keyed by the
canonical address (`canonical()`, v4-mapped v6 collapsed) and never pruned. The metadata
fetcher dials on its own path and doesn't consult it. Tests: `known_peer_*`,
`fruitless_peers_are_not_redialed_but_useful_ones_are`, `a_peer_that_sends_a_bad_piece_is_banned`.

# UCB runs on a subsample of peers, 2026-09-05
A 3-minute run on the Silo swarm with 251 peers collapsed to 89 pieces: 134 of 160 piece
assignments went to peers UCB hadn't tried (infinite score), each trial cost a whole 4 MiB
piece and one of the 32 in-flight slots, and the proven fast peers sat idle once the slots
were full of strangers trickling data at the floor window. That's the many-armed regime of
Bayati, Hamidi, Johari, Khosravi, "The Unreasonable Effectiveness of Greedy Algorithms in
Multi-Armed Bandit with Many Arms" (arXiv:2002.10121): with more arms than about
sqrt(horizon), UCB over all arms is provably sub-optimal (trying each once already costs
order-k regret) and UCB on a random subsample of sqrt(horizon) arms is rate-optimal.

`TorrentSwarm::subsample` is that subsample, sized `ceil(sqrt(pieces missing at start))`
(27 on Silo). Ready peers are admitted in peer order until it's full; a member's slot frees
only when it disconnects. `best_peer` considers members only. Peers outside it are still
connected, served, and gossiped over PEX. Test: `only_the_subsample_is_asked_for_pieces`.

Also from that run: trackers and PEX hand out addresses with port 0 (232 of 3175 failed
dials); they're dropped at discovery now. And the CLI log has timestamps again, since
"lines from request to completion" was the only duration available.

## Noted, not done: greedy instead of UCB
The same paper's stronger finding is that in this regime plain greedy (try each arm once,
then always pull the empirically best) beats UCB and Thompson sampling, and subsampled
greedy beats everything, because with many arms there are many near-optimal ones and
fixating on a good one costs little. Their sequential greedy (Algorithm 5) is written for
arms that arrive one at a time. The version that fits this swarm: score a known peer by its
windowed rate alone, score a stranger by the mean rate of peers tried so far (so it beats
only below-average known peers), no exploration bonus, no normalisation. The window
mechanism keeps good peers saturated and the leftover budget flows to strangers, which is
sequential greedy running in parallel across the in-flight slots. Try this if SS-UCB isn't
enough.

# Endgame, 2026-09-05
The last pieces of a download used to wait on whichever peer happened to hold them, while
faster peers sat idle with nothing left to assign. Now an in-flight piece can have several
claimants (`InFlight::claims`, one request cursor each). When `missing` is empty after the
normal assignment loop, `race_the_last_pieces` gives the in-flight pieces furthest from
done (bytes left over the claimants' combined rate) to more peers, up to `ENDGAME_RACERS`
per piece and with at most `ENDGAME_MAX_RACED_FRACTION` of the torrent's pieces raced at
once. The trigger is "nothing left to assign and a peer has room", not a percentage: it
fires at the right moment for any torrent size, and the fraction only caps the damage.
The second claimant walks the piece from the end, so the two meet in the middle and the
bytes fetched twice are about halved. Blocks record their sender; when the piece
completes, every other claimant gets Cancel for what it still owed (`cancel_losers`), a
duplicate block is counted in `TorrentSwarmStats::wasted` (shown in the GUI), and a hash
failure bans only when every block came from one peer. `release_claim` replaced
`fail_piece`: a choke, reject, stall, malformed block, or disconnect takes that peer off
the piece, and the piece goes back on the pile only when nobody else holds it. Test:
`the_last_pieces_are_raced_and_the_loser_is_cancelled`.

# The GUI is a Tauri 2 + Svelte 5 app, 2026-09-06
`gui/` at the workspace root: `gui/src` is the Svelte frontend (Vite, TypeScript, runes),
`gui/src-tauri` is the Rust shell, a workspace member named `baikor`. The shell
holds a `Mutex<Session>` in Tauri state and exposes one command per `Session` method plus
`resumable`, `logs_since`/`clear_logs` and `default_download_dir`; the DTOs mirror
`TorrentState`/`Progress` so the library stays free of serde. The frontend polls `torrents`
and `logs_since` every 250 ms (the `LogBuffer` grew a monotonic `pushed` counter for that)
rather than using Tauri events: simpler, and it survives a hot reload. Folder and file
pickers come from the dialog plugin, which must be both registered in `main.rs` and allowed
in `capabilities/default.json`. The session is shut down from the run-event callback on
`ExitRequested`, on the main thread, because it owns a tokio runtime that can't be dropped
from inside Tauri's own runtime.

Run it with `pnpm tauri dev` in `gui/` (needs `pnpm install` once); `pnpm check` type-checks
the Svelte side.

Styling is Tailwind 4 with shadcn-svelte (preset chosen by the user on shadcn-svelte.com,
recorded in `gui/components.json`; Vega style, neutral base, green primary, Inter, Lucide).
Components are copied into `gui/src/lib/components/ui` by `pnpm dlx shadcn-svelte@latest add
<name>`, so they're ours to edit. `mode-watcher` follows the system dark mode by setting the
`.dark` class the stylesheet keys on. The console sits in a vertical paneforge pane group
under the main view, so its height is dragged, and the toggle lives in a footer bar so the
pane can be removed entirely. The `$lib` alias is set in both `vite.config.ts` and the
tsconfigs, and shadcn's CLI checks the root `tsconfig.json` for it.

Known gap: like the CLI, it resolves `resume/` and the default download dir against the
current directory, which is `/` when launched from Finder. A proper data directory is the
next thing to decide.

# DHT, 2026-09-06
The client runs one BEP 5 node (`dht.rs`, on the sibling `midwest_mainline` crate) per
process, on UDP port 6881 or any free port if that's taken, with its routing table in
`<data dir>/dht.db`. It starts in the background: bind, open the database (which decides
the BEP 42 node id, see below), spawn the node's tasks, bootstrap from five well-known
routers, then publish a `DhtHandle` through a `watch` that consumers hold as `DhtWatch`. `Dht::none()` is the watch for a client without
DHT (tests). `spawn_announcers` gained a DHT announcer next to the tracker ones: every
`DHT_ANNOUNCE_INTERVAL` it runs `get_peers`, emits `PeersDiscovered`, and announces our TCP
port to the nodes that issued tokens (implied_port only when UDP and TCP ports match). Both
the swarm and the metadata fetcher get it, so a magnet with no trackers works: the Arch
Linux ISO magnet resolved in 25 s and pulled 2000 pieces in 90 s from DHT peers alone. The
Port message (id 9) is decoded now, and a peer's DHT node gets pinged into our table.

Things that had to change around it: `parse_magnet` and `parse_torrent` no longer require
trackers; the metadata fetch's 120 s timeout counts from the last peer discovery rather
than from the start, because the DHT can take 20 s to come up; and the peers a metadata
fetch met are handed to the swarm (`Loaded::peers`, `BtClient::add_peers`) so it doesn't
start cold. In the crate: embedded migrations, a lenient parser (unsorted keys are common
in the wild), 3 s request timeout and 8 queries per round (a lookup went from 90 s to
about 20 s).

## Our external address, from the nodes we talk to
The node id is tied to our external IP (BEP 42), and the crate used to ask an HTTP service
for it at every start (`public-ip`, a 5 s stall, and one more dependency). Every node that
answers a query also tells us the address it saw us at, in the response's `ip` field, so the
crate now tallies those (`dht/external_ip.rs`: one vote per responding node, private and
CGNAT addresses ignored, five agreeing votes make a consensus) and stores the winner in the
database (`misc.observed_ip`). The next start derives the id from it; a changed address mints
a new id and recomputes the buckets as before. Only answers to our own queries count, since
anyone can send a query claiming anything. The id can't follow the address while the node
runs because every bucket hangs off it, so a first start with an empty database runs with an
id for 0.0.0.0 (a warning says so) and the second start is compliant; nodes still answer a
non-compliant id, they just may not store its announces. `with_stable_id` takes
`Option<Ipv4Addr>` for a caller that knows better. Responses we send carry `ip` as well
(they did before, via the encoder's extra fields; now it's a `Krpc` field either way).

Also on the way: contacts at 0.0.0.0 or port 0 are dropped at parse time (nodes in the wild
do send them, and the send failed with a warning every time), and a `find_node` answered
without `nodes` is a debug line rather than a warning.

The data directory (`paths::data_dir`, `DOWNLOADER_DATA_DIR` to override) came with it,
since the database needed a home that isn't the current directory: resume files moved there
too, for the CLI and the GUI alike. Existing `./resume` files aren't migrated.

`DOWNLOADER_LOG_ADDR=host:port` makes the GUI's `LogBuffer` also stream every line to a TCP
listener (`nc -l 9999`), so its console can be watched from a terminal.

# Pause, unpause, remove with or without files, auto-resume, 2026-09-06
`Session` torrents are driven by a `TorrentTask` per torrent with a command channel
(`Pause`, `Unpause`, `Remove { delete_files }`), replacing the one-shot remove. Running means
the torrent is in the `BtClient` with a resume-file saver alongside; pausing takes it out of
the client (connections and announces stop, files stay), publishes `TorrentState::Paused`
with the last stats, and writes the resume file with a `paused` flag (format unchanged
otherwise: the key is simply absent when false) so a restart brings it back paused.
Unpausing adds it back as a resumed torrent from the verified bits the swarm reported when
it left. Remove takes the resume file always and the data only when asked; the GUI's row
menu offers both. `Session::resume_all` resumes every file in the resume dir that isn't
already in the session, and `Session::resumable` is that same filtered list, so the GUI
starts with everything from last time and only offers what isn't running. Tests:
`pause_survives_a_restart_and_unpause_starts_again`, `remove_can_keep_the_files`.

# Peer list, 2026-09-06
`Peer::snapshot` is taken for every peer once a second in housekeeping and published on the
swarm handle's second watch (`TorrentSwarmHandle::peers`), kept apart from the stats watch so
the announcers and the resume saver don't wake for it. The handshake's peer id is kept on
the `Peer` and `peer::client_name` turns it into "qBittorrent 5.1.0.0" and friends
(Azureus and Shadow styles, printable prefix otherwise). The session adds per-peer rates
from deltas (same `Rates` as the torrent's) and the usual `D/d U/u` flags, and the GUI
shows a table under the details.

# Settings and rate limits, 2026-09-06
`config::Settings` is `<data dir>/settings.json` (serde, missing keys default): listen
port, default download dir, DHT on/off, peers per torrent, download and upload limits.
`Session::new` takes them in `SessionConfig`; `Session::update_settings` saves and pushes
them through a `watch` that every swarm holds. The connection cap applies to inbound and
outbound alike; the port and the DHT switch only apply at the next start, and the GUI's
dialog says so. The library grew serde for this, so the GUI's DTO for settings is a
field-for-field copy in the units the dialog edits (limits in KiB/s).

Limits are one `limiter::RateLimiter` per client, a token bucket per direction that reads
its rate from the settings watch on every take (0 = unlimited). Download: `refill` asks for
a block's worth before each request and stops when refused; housekeeping's `schedule()`
retries a second later. Upload: `send_block` asks before sending and parks refused blocks
in `held_uploads`, which housekeeping drains as the bucket allows. Granularity is therefore
about a second, and a bucket holds at most one second's worth, so a quiet spell can't bank a
burst. On the Arch ISO with a 500 KiB/s limit the mean over 30 s was 443 KiB/s and the
worst second 640 KiB/s. Test: `the_download_limit_paces_requests`.

# File selection, 2026-09-06
`Torrent::wanted_pieces(selected)` marks every piece holding a byte of a selected file (a
piece shared with an unselected file is still wanted, so both files' bytes in it are
correct). `TorrentSwarmStats` carries that `wanted` bitfield next to `verified`: `left`,
`completed`, `verified_cnt` and `total_pieces` all count wanted pieces only, so announces,
the progress bar and "complete" mean "what the user asked for". `SwarmEvent::FilesSelected`
rebuilds `missing` from the new selection (pieces in flight finish either way). The
selection travels as one flag per file: `Session::select_files`, a `watch` in the torrent
task that the resume saver reads (stored as the `skip` list of file indices, absent when
everything is selected) and that the phase exposes for `Progress::files`, which now carries
path, size and the flag; the GUI's file list has a checkbox per file. Priorities (this file
first) were left out on purpose: the scheduler is rarest-first with UCB peer choice, and a
priority order would fight both; sequential download is the same story. Test:
`deselected_files_pieces_are_not_requested`.

# Local Service Discovery, 2026-09-06
`lsd.rs`: one multicast socket per client on 239.192.152.143:6771 (SO_REUSEADDR and
SO_REUSEPORT so several clients on one host share it), one task that every `LSD_INTERVAL`,
and right after a torrent is added, sends a `BT-SEARCH` naming every torrent in the client
(20 Infohash lines per message), and listens for everyone else's; a sender naming a torrent
we have becomes `PeersDiscovered` for that swarm. A per-torrent socket was tried first and
made the swarm test module take 11 s instead of 1: fifteen sockets on the same multicast
port in one process, all joined to the group, contend on something in the kernel even when
idle. One per client is also what BEP 14 intends. Own announces are told apart by a random
cookie. Tests: the parser and the round trip of what we send; the live check was a
multicast from Python naming a running torrent, which the client dialled within a second.

# Code review findings fixed, 2026-09-06
From a review of the day's diff: a torrent that failed after running couldn't be removed
(its task had exited; now `TorrentTask::fail` keeps taking commands and deletes the resume
file on Remove); a pause during resolve killed the resolve (now remembered and applied
after); a paused torrent showed zeroed counters (two publishes of `Phase::Paused`, the
second a blank; now one, fed the last stats); a tracker-less magnet with the DHT off hung
120 s instead of failing at once (`Dht::none` is a watch with a dropped sender, and
`metadata::fetch` bails when there are no trackers and no DHT can ever come); the handshake
never set the BEP 5 bit so no peer ever sent Port (now set from `Identity::dht`, and we send
our own Port after the handshake); the metadata deadline had no ceiling (`OVERALL_TIMEOUT`
of 10 min on top of the 120 s idle timeout); the log forwarder queued without bound while
a connect blocked (bounded channel, connect timeout, 5 s between attempts); and doc comments
displaced by inserted functions.

# Seeding ratio, 2026-09-06
`Settings::seed_ratio_limit` (0 = seed forever): a complete torrent whose lifetime upload
total reaches that many times its size pauses itself (`TorrentTask::seeded_enough`, checked
on every stats change, on every settings change, and once at the start of a stretch, so a
torrent that comes back already over the limit stops at once). The lifetime total is the
resume file's new `uploaded` key plus the running swarm's count; the task carries it as
`uploaded_before` across pause/unpause and sessions, and `Progress::uploaded` is the total,
with `Progress::ratio()` for display. The GUI shows the ratio in the details and edits the
limit in the settings dialog. Test: `seeding_stops_at_the_ratio_limit`.

# Protocol encryption (MSE), 2026-09-06
`mse.rs` is the Vuze/Azureus "Message Stream Encryption" that every mainstream client speaks:
768-bit Diffie-Hellman, SHA-1-derived RC4 keys with the first 1024 keystream bytes dropped,
and the info hash mixed into the key so a responder serving several torrents can tell which
one the initiator means. It is obfuscation against traffic shaping, not secrecy, and the
settings dialog shouldn't pretend otherwise.

The exchange ends on one of two methods for the rest of the stream (`mse::Method`): RC4 over
all of it, or "plaintext after the key exchange", where the exchange is disguised and the
BitTorrent handshake and everything after go out in the clear (2026-11-29, MID-27). An
initiator checks that the selected method is one it offered, or a peer could talk it out of
RC4. `MseStream` in plaintext mode hands out what was read past the exchange and is otherwise
the inner stream, vectored writes included.

What plaintext mode hides is little: the two DH keys look random, 16 bytes of negotiation
from the dialling side and 14 from the other are RC4'd, and then `\x13BitTorrent protocol`
follows in the clear from both. We send no initial payload (IA), which would keep our
handshake under RC4 when we dial, because the responder's handshake is in the selected method
whatever we do.

## The three settings and their default, 2026-11-29 (MID-38)
`Settings::encryption` was one of three words and is now three choices, every combination
allowed (`config::Encryption`; the old words still load, `prefer` as the default):

- `outgoing`: `plaintext`, `plaintext_first` (default), `mse_first`, `mse`. The two `_first`
  ones dial again with the other opening when the peer turns the first down.
- `incoming`: `plaintext`, `either` (default), `mse`.
- `stream`, what an exchange may settle on: `plaintext`, `prefer_plaintext` (default),
  `prefer_rc4`, `rc4`. The dialled side selects, so a preference only counts when we answer.

Why the default moved off MSE-first with RC4 is argued at length on `config::Encryption` and
in the Settings dialog, which carry the same text for two audiences. In short: RC4 was the
whole gap to qBittorrent on one connection, it can't be had faster (344 MiB/s here on a Ryzen
2600X, 441 for OpenSSL's assembly, 315-441 across nine implementations; serial by
construction, so SIMD has nothing to work on), and MSE buys no privacy for it. Taking the
plaintext method alone wouldn't have been enough, because almost nobody selects it:
qBittorrent sets libtorrent's `allowed_enc_level` to `pe_rc4` (`sessionimpl.cpp`; libtorrent's
own default is `pe_both` with `prefer_rc4` off), and Transmission 4.1.4 selects RC4 unless set
to prefer cleartext. Dialling plaintext first is what takes RC4 off the wire.

Loopback, one connection, 2 GiB, MiB/s (`~/devel/bt-bench`):

| seeder → leecher | MSE first, RC4 only (the old default) | the default now |
|---|---|---|
| qb → bk | 170-182 | 474 / 538 |
| bk → bk | 177-185 | 526 / 545 |
| bk → qb (qB dials plain) | 493-517 | 487 |
| qb requiring encryption → bk | 181 (RC4, after the fallback dial) | same |
| tr requiring encryption → bk | 63 (RC4, after the fallback dial) | same |
| tr preferring cleartext → bk, we dial MSE first | plaintext method, 93 | |

The last three rows are the interop checks: both clients hang up on a plaintext handshake
when they require MSE, so the fallback dial happens at once and not at the handshake timeout;
and Transmission is the one other client seen to select the plaintext method.

The fallback's cost: under `plaintext_first`, hanging up on our handshake is all a peer that
requires MSE says, and a peer that is full or doesn't want us says the same, so those get one
more dial they refuse too. `KnownPeer::opening` remembers what a peer took, and the next dial
starts there. PEX's "prefers encryption" flag isn't used to pick the opening: it marks peers
that had RC4 with someone, qBittorrent ones included, and dialling them MSE-first would bring
back the RC4 the default exists to avoid.

`PeerStream::mse()` says which method a connection settled on; `is_encrypted()` (the GUI's
`E`, the `encrypted` field of events) means RC4 over the stream, so a plaintext-method peer
shows as unencrypted, which it is.

`PeerStream` (`stream.rs`) is what everything above the handshake holds now: `Tcp`, or
`Encrypted` wrapping another `PeerStream` (so MSE-over-uTP is free later). `stream::connect`
and `stream::accept` are the only places that know the policy (at first one of `Disabled`,
`Prefer`, `Require`; three settings since, see below). Inbound, the
first 20 bytes decide: the protocol string means plaintext, anything else is a DH public
key. The policy lives on `Identity`, so like the port it takes effect at the next start.
The whole opening (connect, MSE, handshake) is bounded by `HANDSHAKE_TIMEOUT`, which it
wasn't before.

A fallback costs one extra connection per peer that doesn't take the first opening, so
`KnownPeer` remembers what a dialled peer took (`opening`) and the next dial starts with it
(`DialHints`). Peers show `E` in their flags when encrypted.

Tests: RC4 known answer, DH agreement, both handshake sides over an in-memory pipe (several
served torrents, a pre-read head, a torrent we don't serve) for pairings of what the two sides
take, with the wire recorded to see the data in the clear or not; a hand-written initiator
whose initial payload is RC4 and whose next bytes aren't; sides with no method in common; the
method checks; `stream::connect` against `stream::accept` over TCP for every outgoing policy
against every incoming one (which opening, how many dials), the method pairings, and a
remembered opening; the settings' old and new spellings; and a page test of the dialog.

# Client identity, 2026-11-29 (MID-39)
What the client calls itself can be changed, like a browser's user agent string:
`Settings::client` (`config::ClientId`), `None` by default, which is this client's own name at
the running version, so an upgrade isn't left announcing an old one. It covers the three
places a tracker or peer reads a name from: the peer id (handshake, HTTP and UDP announces),
`v` in the extended handshake, and the `User-Agent` of HTTP requests, which trackers weren't
sent at all before and now are (ours, by default; set once in `Net::http`, since whichever
caller asks first builds the client). The session makes its own peer id from the settings
(`SessionConfig::peer_id` is `None` outside tests).

`ClientId::presets` are copied from captures of the real clients, never from memory: a fake
tracker and peer that print what a client sends, run against the installed qBittorrent 5.3.1,
Transmission 4.1.4 and aria2 1.37.0. The captures showed that the part of a peer id after the
prefix differs too, hence `PeerIdFill`: aria2 sends any bytes, libtorrent URL-safe characters,
and Transmission lower-case base 36 whose digits sum to a multiple of 36 (its last character
is a check digit; `1ijfgea7dkmp` sums to 180). A preset is labelled with the version it was
taken from and stays that version until someone captures a newer one.

What it doesn't cover, and the dialog says so: the order of announce parameters, `numwant`,
the tracker `key`'s format, the reserved bits and the extensions offered are still ours (the
captures show each client's, should anyone want to go further), so a tracker that looks
closely can tell. So is the spelling of HTTP header names: ours go out lower-case
(`user-agent`), where all three clients captured send `User-Agent`. A capture of this client
under the qBittorrent and Transmission presets showed the peer id shape, `User-Agent` value
and `v` of each, and everything else unchanged. The DHT's `v` tag (`MW01`, in the `dht` crate) is left alone: no tracker
sees it. Saying nothing at all about ourselves is MID-12, which can build on this.

Tests: the fills' shapes and the validation (`config.rs`), the `User-Agent` on both HTTP
clients (`net.rs`), the setting and `GET /clients` over the API, page tests of the dialog, and
an end-to-end save.

# uTP, 2026-09-06
`utp.rs` binds a `librqbit_utp::UtpSocketUdp` on UDP `listen_port` (dual-stack if the
platform allows, else v4, else any port with a loud warning) and hands it out through a
watch like the DHT's. `PeerStream::Utp` is the third stream flavour; `Encrypted` wraps it
like it wraps TCP, so MSE over uTP came for free. The inbound side is `BtClient::accept_utp`,
which feeds the same `welcome` (opening, handshake reply, hand to the swarm) as the TCP
listener. Peers show `T` in their flags.

Dial order: TCP first; uTP only when TCP can't *connect* (refused, unreachable, timed out).
A peer TCP reaches but that rejects the handshake is reachable and just didn't want us, so
it isn't retried over uTP. That means outbound uTP fires rarely on its own; inbound uTP is
where most of it happens, and on a VPN without a port forward there is none. Like
libtorrent, a peer PEX flagged uTP-capable (`added.f` bit 0x04) is dialled over uTP first
(`KnownPeer::prefers_utp`), and our PEX messages carry the flags too. The whole dial (both
transports, an MSE attempt, a plaintext retry) is bounded by `HANDSHAKE_TIMEOUT`, now 30 s.
While here, `Prefer` no longer opens two TCP connections to a dead peer: the first connect
happens once, and only the plaintext retry dials again.

The plan was to share UDP 6881 between uTP and the DHT with a first-byte demux (KRPC is
bencode and starts with `d`; a uTP header's low nibble is the version, 1). `librqbit-utp`'s
`Transport` trait allows a custom transport, but the constructor that takes one also wants
a `UtpEnvironment`, and neither that trait nor its default type is exported, so the
constructor is unreachable from outside the crate. Forking it for one `pub use` isn't
"using an existing solution". Instead the DHT node takes `listen_port + 1`
(`Settings::dht_port`): BEP 5 carries the node's port in the Port message precisely so it
can differ from the peer port, and the routing table in SQLite is about other nodes, so
ours changing port costs a warm-up and nothing else. The announcer's "implied_port when
the UDP and TCP ports match" branch went with it, since they never match now.

Tests: `utp_is_tried_when_tcp_is_refused` dials a port that has a uTP socket and no TCP
listener, under `Disabled` and `Prefer`, and checks both ends see uTP (and encryption).

# Port mapping, 2026-09-06
`portmap.rs` asks the router to forward the listen port (TCP and UDP, for peers and uTP)
and the DHT port (UDP): NAT-PMP/PCP through `crab_nat` first, since that's one UDP round
trip and what every router of the last decade speaks, then UPnP IGD through `igd-next` if
nothing answers. Leases are two hours, renewed at half, removed at shutdown. Nothing else
in the client knows whether a mapping exists; the outcome is one log line.

The router is found with `netdev`: the default route's interface if it has a gateway, else
any interface that does. The second case is the user's own machine: on a VPN the default
route is the tunnel, with no router behind it, and the LAN interface still has one. A
mapping made there is useless while the VPN is up (peers learn the VPN address, not the
ISP's), but harmless, and it would be what makes the feature testable here, except that the
router at 192.168.2.1 answers neither NAT-PMP/PCP nor UPnP (a raw SSDP M-SEARCH from the
LAN address gets no responder at all), so only the "found the gateway, tried both, gave up
cleanly, retries in ten minutes" path has run for real. Port 0 (tests) maps nothing.
Setting: `port_mapping`, default on, next start.

# Force recheck, 2026-09-06
`Session::recheck(id)` re-hashes a torrent's files (`check::check_files`, off the runtime in
`spawn_blocking`) and continues from what's really on disk, in whichever of downloading or
paused it was in. While it runs the torrent is `TorrentState::Checking` with a piece count;
only removal and shutdown interrupt it, and the hashing itself finishes regardless. A file
that's missing or short fails every piece touching it. The GUI has it in the row's menu.

Tests: `check::good_bad_and_missing_pieces_are_told_apart` (a piece straddling two files, a
corrupted piece, a missing file) and `session::recheck_finds_what_is_on_disk`.

# Sequential download, 2026-09-06
A per-torrent switch (`Session::set_sequential`, `sequential` in the resume file, a Switch in
the details panel) that makes `TorrentSwarm::next_piece` return the lowest missing piece
anyone has instead of the rarest. Peer selection is untouched: UCB still decides who gets
the piece. For playing a file while it downloads; costs the swarm some piece diversity,
which is why it's off by default and per torrent. Test:
`sequential_asks_for_pieces_in_order`.

# Status bar, 2026-09-06
`Session::status` sums the per-torrent rates and reports the DHT's routing table size (the
handle now carries the session for `node_count`), the listen port, and where port mapping
stands (`portmap::MappingState`, published through a watch like everything else the client
starts in the background). The GUI shows it at the right of the footer, polled with the
torrent list. Test: `status_reports_the_network_state`.

# Download queue, 2026-09-06
`Settings::max_active_downloads` (0 = no limit) is a `tokio::sync::Semaphore` in the
session; a torrent's task takes a permit before it goes into the client and drops it the
moment its stats say complete, so seeding never counts. While waiting it's
`TorrentState::Queued` (paused-shaped, with the on-disk snapshot) and still takes pause,
remove, recheck, and the selection switches. Raising the limit adds permits at once;
lowering it acquires the difference in the background and forgets those permits, so a
running download keeps its place until it finishes. "No limit" is 2^20 permits rather than
the semaphore's maximum, so shrinking from it fits `acquire_many`'s `u32`. Test:
`downloads_beyond_the_limit_queue_up`.

# Tracker status, and announces that retry, 2026-09-06
Every announcer (HTTP, UDP, and the DHT lookup) writes one row of a `TrackerBoard` (a watch
of `TrackerStatus`: waiting / working / what failed, peers from the last announce, when the
next one is) that the swarm handle exposes and the details panel shows as a table. The
board is filled in up front so the panel lists every tracker before any has answered.

While here, both tracker kinds retry failures with backoff (`ANNOUNCE_RETRY` doubling to
`ANNOUNCE_RETRY_MAX`) instead of what they did: HTTP a flat minute, UDP giving up for good
at the first failure anywhere in resolve/bind/connect/announce (the `?`s in its loop), so a
UDP tracker that was down when the torrent started never came back. The UDP loop now
reconnects on a fresh socket after a failure. Tests: `retry_delay_doubles_and_caps`,
`the_board_lists_every_announcer_up_front`.

# GUI conveniences, 2026-09-06
Small things every desktop client has, all on the Svelte side with two Tauri plugins:
pause-all and resume-all buttons in the toolbar; "Show in Finder" in a row's menu
(`tauri-plugin-opener`'s `revealItemInDir`, on the torrent's directory or its single file);
`.torrent` files dropped on the window go through the same add flow as the Open button
(the webview's drag-drop event); a system notification when a download finishes
(`tauri-plugin-notification`, permission asked at startup; torrents already complete then
aren't announced); and the first torrent is selected by itself so the details panel isn't
empty after a restart.

Found while screenshotting: the run skill's GUI runs were downloading into the real
`~/Downloads`, since only the data dir was redirected. The driver now writes a scratch
`settings.json` with `download_dir` under the run dir, and the stray partial ISO in
`~/Downloads` (mtime matching the run) was deleted.

# Dependencies upgraded to the latest, 2026-09-06
Every crate in the four manifests is at the newest crates.io release (skipping the alphas of
zerocopy 0.9 and smallvec 2). The only source changes were rand 0.10's renames (`RngCore` is
`Rng`, the convenience methods live on `RngExt`). The DHT crate's dev-dependencies on the
OpenTelemetry/Jaeger stack and `external-ip` were dead (commented-out code) and are gone.
`libsqlite3-sys` is pinned to the 0.38 line with `bundled`, which diesel 2.3 accepts.

The GUI's packages are at the latest too, except TypeScript, pinned to 6: svelte-check 4.7
supports TypeScript 7 only through its `--tsgo` mode with both versions installed side by
side, which isn't worth the ceremony until it's the default.

# Event bus and the Insights panel, 2026-09-06
The user asked for "some sort of global event bus for the library to emit all sort of
things" and "rich data visualizations on the GUI side by listening to the bus and
accumulating data", with animations and without reinventing the wheel.

`events.rs`: `Event` is one enum of raw facts (a peer connected, UCB picked this peer for
that piece with these two score halves, a piece verified from these peers, a tracker
answered, the port mapping changed, a torrent started/paused/completed...), `Stamped` adds a
sequence number and Unix milliseconds, `EventBus` wraps a tokio `broadcast` channel (16k
deep) and `Events` is a subscriber whose `next()` turns falling behind into
`Event::Lagged { missed }` rather than an error. Everything derives `Serialize` with
`kind` as the tag and info hashes as hex, so the GUI forwards the JSON as is. The library
never aggregates: throughput is a `Traffic` totals event per torrent per second and a
`PeerSample` per peer per second, not a rate. Per-block events were left out on purpose (a
fast swarm would be a thousand a second); wasted blocks and picks are the finest grain.
`RUST_LOG=downloader::events=trace` prints the stream in the CLI.

The bus is created by `Session` (or `BtClient::new`, or handed in with `with_events`) and
threaded to the swarms through `Shared`, to the announcers through the new `Announcing`
args struct (`spawn_announcers` was at seven parameters), and to the DHT node, port mapper,
metadata fetcher and the listeners. `SwarmEvent::PeersDiscovered` now carries a
`PeerSource` so discovery can be charted by origin. `Progress` gained `info_hash` (hex) so
the GUI can join the polled rows with the events.

GUI: the Tauri side subscribes in `setup` and emits batches on the `events` channel every
100 ms (one IPC message per event would swamp the webview). `lib/bus.svelte.ts` is the
accumulator: bounded ring buffers and maps (5 min of one-second rates, 60 samples per
peer, 400 picks, 2000 feed lines, 200 departed peers) rebuilt from events only.
`lib/Insights.svelte` draws them with ECharts 6 through a `use:echart` action
(`lib/echart.ts`: option updates animate, resize observed, re-inited when the `dark` class
flips): throughput area, a bar race of peers by rate, the UCB card (each peer's last pick as
a stacked exploit/explore bar, plus a scatter of recent picks), the fastest peers' last
minute, a piece map (heatmap coloured by arrival order, grey for what was on disk, red for
a failed hash; pieces are binned above 6000), peers found by source, clients (rose pie),
transport rings (TCP/uTP x plain/encrypted, dialed/inbound), why peers left, announces,
lifecycle, and a filterable raw feed with per-kind counts. The bottom pane is now
Console | Insights (footer buttons), the choice remembered in localStorage, Insights by
default, and the default window grew to 1280x900 so the pane shows more than one row of
cards. Events emitted before the page listens would be dropped by Tauri's `emit`, so the
Rust side subscribes before the first torrent is resumed and holds the stream until the
page calls `events_ready` after registering its listener; a resumed torrent's
`torrent_resolved` and `pieces_known` therefore reach the panel. A first pick has no finite
exploration bonus and is sent as `null`; a `Lagged` notice keeps the last sequence number. ECharts was chosen over LayerChart (shadcn's pick) because it animates by itself
and has every chart type needed, and over hand-rolled SVG on the user's "don't reinvent the
wheel".

# Binding to a network interface, 2026-11-28 (MID-2)

`Settings::interface` names one interface (a VPN's) and every socket is tied to that device
(`IP_BOUND_IF` on macOS, `SO_BINDTODEVICE` on Linux), not merely to its address: a packet
leaves through it or isn't sent, so nothing falls back to another interface when it drops.
`net::Net` is the one place sockets come from, and it rides in `Identity`, which everything
that dials or announces already has.

- Short-lived sockets (dials, tracker announces, HTTP requests) fail while the interface is
  down and are retried by whoever wanted them.
- Long-lived ones (TCP listeners, the uTP socket, the DHT nodes) are bound to a device that
  may be gone for good once it drops, a tunnel usually coming back as a new device. Their
  owners run under `net::supervise`, which reopens them whenever the link changes; the uTP and
  DHT watches hold `None` in between. The interface is polled every 2 s.
- Port mapping and LSD are off with an interface chosen. They speak to the LAN, the mapping
  libraries open sockets we can't bind, and a tunnel has no gateway of ours to map on.
- Not covered: DNS. Tracker and DHT router names go to the system resolver.
- On macOS a VPN's `utunN` number can differ between connections; the setting names one.
- Windows has no binding here yet; choosing an interface is refused there, not ignored.

# Proxy, 2026-11-28 (MID-3)

`Settings::proxy` is a SOCKS5 or HTTP proxy with two switches: trackers and web seeds, and
peer connections. It lives in `net::Net` beside the interface binding, so whatever opens a
socket gets it without knowing: `Net::connect` tunnels a peer dial (`proxy.rs`: SOCKS5 via
`tokio-socks`, HTTP by CONNECT) and hands back a plain `TcpStream`; `Net::http` gives the
HTTP clients the proxy (`socks5h`, so tracker names resolve at the proxy).

- The proxy is never gone around. A dial or request that can't reach it fails, naming it.
- With peers proxied, what would reveal our own address or can't cross a proxy is off: the
  TCP listeners, uTP, the DHT nodes, port mapping, LSD, and `p` in the extended handshake.
  `Identity::dht` is false, so no Port message and no DHT bit either.
- UDP trackers are skipped whenever trackers go through the proxy. SOCKS5 UDP ASSOCIATE
  isn't implemented, and going around the proxy would show the tracker our address.
- The password is stored in `settings.json` as typed, like other clients do; `Proxy`'s
  `Debug` leaves it out of logs.

# Choosing files before the download starts, 2026-11-28 (MID-19)

`Session::add_asking` adds a torrent that stops as `TorrentState::Choosing` once it's known
(at once for a `.torrent`, after the metadata fetch for a magnet) and waits for
`Session::start(id, root, selected)`. Until then nothing is created on disk and no resume
file is written, so turning it down (`remove`) leaves no trace, and one still waiting when
the session ends is forgotten. `add` is unchanged for callers that don't ask (the CLI, the
run driver's `DOWNLOADER_ADD`).

The GUI adds everything this way. A magnet shows in the list as resolving and the add dialog
(`AddDialog.svelte`) opens when it becomes `Choosing`; the dialog is whichever torrent is in
that state, so several added at once are asked about in turn. Files are grouped by folder
with a checkbox each. Long names keep the stretch that differs within their folder and
their end, and give up what they share (`MiddleTruncate.svelte`, `distinct`).

A duplicate is still only refused after the choice is made, when the torrent tries to start.

# File priorities, 2026-11-28 (MID-8)

Low, normal and high per file, beside the selection, as strict tiers over the piece pick:
a source takes the rarest piece of the highest priority it has, so rarity still decides
within a tier. The reasoning, and the options turned down, are in
`docs/adr/0002-file-priorities.md`: UCB picks *who* gets work and how much, and only the
piece each source takes is reordered, so no window goes unfilled for it, and with everything
at normal the picks are exactly as before. A piece takes the highest priority of the
selected files it holds bytes of (`Torrent::piece_priorities`). Sequential orders by
priority, then index. A web seed's run stops at a lower-priority piece. Endgame is still
per torrent. Priorities travel like the selection: `Session::set_file_priorities`, a `watch`
in the torrent task, the resume file's `priority` list (steps from normal, -1/0/1, absent
when all normal), `FileInfo::priority`, carried to a BEP 46 update by path, and chosen in the
add dialog (`Session::start`). The GUI's tree has a priority per wanted file and per folder
(a folder sets everything under it, and says "Mixed" when its wanted files differ). Tests:
`high_priority_pieces_are_picked_first_and_the_rarest_among_them`,
`a_seeder_is_asked_for_the_high_files_pieces_first`, `all_normal_is_plain_rarest_first`,
`a_resumed_torrent_keeps_its_modes`; `ui-tests/priorities.spec.ts`. Not yet measured on a
real swarm.

# IP blocklist, 2026-11-28 (MID-7)

`Settings::blocklist` is a file of ranges (P2P `name:first-last` lines, CIDR, or single
addresses; `blocklist.rs` has the details) and `Settings::blocked_addresses` a list typed into
the settings. Both apply live. `blocklist::maintain` follows the settings watch and, at each
change, reads the file in `spawn_blocking` unless it's the one already read and unmodified
since (so saving the settings again picks up an updated list, and retries one that failed),
then publishes the merged ranges through `Blocklist`, a watch that rides in `Identity`.
Ranges are kept sorted and merged per family; a lookup is a `partition_point`, and an
IPv4-mapped IPv6 address is looked up as the IPv4 one. A malformed line is skipped and
counted; a file that can't be read blocks nothing and says so in `SessionStatus::blocklist`.

Where it's checked, so a new peer source can't forget it:

- dialling: `stream::connect`, which every peer dial goes through (swarm, metadata fetch,
  holepunch)
- accepting: `bt_client::welcome`, TCP and uTP alike, before a byte is read
- discovery: `TorrentSwarm::connect_to_peers` (trackers, DHT, LSD, PEX, the metadata fetch's
  peers) and the metadata fetcher's own queue, so blocked addresses aren't dialled or
  remembered in `known`
- already connected: `add_peer` refuses one whose dial or accept was under way when the list
  changed, and housekeeping drops the peers a changed list now covers

The file isn't watched for edits between saves. Gzipped lists and eMule's `ipfilter.dat`
(with its access levels) aren't read. The list loads in the background at startup, so a peer
may connect in the first moments; housekeeping drops it once the list is in.

# Moving a torrent's data, 2026-11-28 (MID-4)

`Session::move_to(id, folder)` moves `root/<top level>` to `folder/<top level>` and carries
on in whichever of running, paused or queued the torrent was in, with the bitfield it had:
nothing is rechecked. Its future answers with a sentence for the user when the move didn't
happen; the GUI's `move_torrent` command awaits it.

- The torrent is taken out of the client for the move (like a pause) and put back after, so
  its storage never has files moved from under it. Peers are dropped and found again.
- One volume: a rename, then the directories synced. Across volumes (`CrossesDevices`):
  `storage::relocate` copies in 1 MiB chunks, reporting bytes (`TorrentState::Moving`),
  skipping zero chunks so a sparse half-download stays sparse, syncing every file. A copy
  that fails or is called off (removal, shutdown) is deleted; the original is untouched.
- Order, so a crash anywhere leaves the resume file naming a whole copy: copy, write the
  resume file with the new root, then delete the original. If that write fails the original
  is kept and the user told. A rename is written down right after, a moment's gap.
- Refused, with the reason: while resolving, choosing, checking (the hashing still reads the
  files), failed, or already moving; a target that already has the name; a folder inside the
  torrent's own; a folder that doesn't exist (the chooser makes folders).
- Tests force the copy path with `storage::COPIED_INTO`, there being no second volume.

# The in-flight budget holds 64 pieces at least, and goes to the best peers, 2026-11-28
A private torrent of 8 MiB pieces with ~55 unchoked peers swung between 3 and 88 MiB/s
(five runs averaged 37 to 87) where Transmission, by the user's account, holds 110. `MAX_INFLIGHT_BYTES` (128 MiB) was 16 such pieces,
and a piece is one peer's until it's done, so 16 peers delivered at a time. Worse, the 16
drifted to the slowest: a peer at 0.3 MiB/s holds its piece for half a minute, one at
25 MiB/s for a third of a second, and a freed slot goes to whoever has room. A per-second
count of the peers whose `downloaded` moved showed 16 active, 13 of them under 1 MiB/s.

- `settings::in_flight_budget(piece_size)`: `MIN_INFLIGHT_PIECES` (64) pieces, no less than
  `MAX_INFLIGHT_BYTES` and no more than `INFLIGHT_BYTES_CEILING` (1 GiB). Torrents of
  pieces up to 2 MiB are as before. Same torrent: 52 peers active, 160-280 MiB/s (mean
  231), 17.9 GiB in 82 s.
- For a swarm of more peers than the budget has pieces, k say, only the k best-scored
  eligible peers are given pieces, busy or not (`assign_pieces`): UCB with multiple plays.
  A free piece waits the moment it takes one of them to finish rather than going to a slow
  peer with room, which is what stops the drift. It's exact, since every piece costs the
  same: the k best peers are the most k pieces can bring in. `Picker::admitted` is that
  set, from the last full pass, for `schedule_peer` to go by between passes; a peer in it
  with room and none of the missing pieces gives its place to the next.
  - With the budget forced back to 128 MiB (k = 16) on that torrent: 25-45 MiB/s for the
    first 15 s while every peer has its trial piece, then 130-155, 100 once a third of the
    peers had left; the old code averaged 37-87 there.
  - With the 64 pieces, where the cut doesn't bind on ~53 peers: 198-254 MiB/s over 30 s,
    50-51 active, 854 MiB peak RSS.
- Tried and dropped: a budget of one piece per eligible peer between the same floor and
  ceiling, to have the 64 come from the swarm. 160-225 MiB/s on that torrent, so no
  faster, and on a big swarm of 1-4 MiB pieces it would hold up to 1 GiB where 64 pieces
  is 128-256 MiB. On the Ubuntu ISO (256 KiB pieces, ~210 peers) 128 MiB and 1 GiB both
  did ~120 MiB/s, at 417 and 959 MiB peak RSS: more budget than the peers can use buys
  nothing.
- Tried and dropped: letting a faster peer with nothing to take join a slower peer's piece
  from the other end, as endgame does. It held ~150 MiB/s inside the old budget, but 14% of
  the bytes came twice: a racer asks again for whatever the other has outstanding, and with
  2 MiB windows on 8 MiB pieces that's a lot.
- Found on Linux, but nothing here is Linux's doing: the same build does ~100 MiB/s there on
  the Ubuntu ISO (256 KiB pieces). Nothing was measured on macOS.
- `examples/probe.rs` prints the count of peers that delivered since the last line
  ("active"), which is what showed it.

# An in-flight piece is its blocks as they arrived, 2026-11-28
At 230 MiB/s on 8 MiB pieces the client peaked at 854 MiB resident. heaptrack: 545 MiB of a
601 MiB heap peak was `InFlight::new`'s `vec![0; piece size]`, 68 of them alive (64 in
flight, ~4 being hashed and written). Each was allocated whole before its first block, and
glibc made the whole of it resident: it keeps freed buffers of that size and zeroes a
recycled one in full. Most were mostly empty, since a slow peer's piece sits part filled
for a long time.

- `InFlight` holds `Vec<Option<Bytes>>`, each block the slice of its connection's read
  buffer it arrived as: no buffer for the piece, and no copy into one. A block that came
  short of its place (the last before padding) is filled out with zeros; padding blocks are
  made of a static block of zeros at the end.
- `Torrent::valid_blocks` hashes them in order (SHA-1 fed block by block; the v2 tree's
  leaves are 16 KiB blocks anyway), and `TorrentStorage::write_blocks` writes them with
  `pwritev`, one call per file the piece lies in, `MAX_VECTORED` buffers at a time.
  `valid_piece` goes through `valid_blocks`, so its tests cover both.
- `pwritev` is `rustix`'s: std's `FileExt::write_vectored_at` is unstable (#89517), and
  tokio's `File::write_vectored` copies the buffers together and writes at the cursor.
  A Unix-only dependency; the crate is Unix-only elsewhere too (`FileExt`, symlinks, paths
  in resume files).
- Same torrent, 30 s: 237-261 MiB/s as before; peak RSS 465 MiB (was 854), heap peak
  360 MiB (was 601), 340 MiB of it the read buffers the blocks live in. The budget still
  counts a piece at its full size, so it bounds what can arrive, not what has.
- Tried first: an anonymous mapping per piece buffer, pages handed out on first write.
  306 MiB peak RSS, but a copy per block remains and it's an allocator workaround.

# Blocks are written as they arrive, and a piece is checked from disk, 2026-11-28
What other clients do, and what makes keeping a part-downloaded piece possible at all (it
isn't kept yet, see below). Until now a piece was hashed in memory and written only if it
was good.

- A block goes into its piece's `InFlight` as before, and once `WRITE_BEHIND_BLOCKS` (16)
  of a piece's blocks wait there they're queued for the disk as runs of neighbours
  (`take_unwritten`), each run one `pwritev` (`TorrentStorage::write_at`). When the last
  block is in, what's left is queued and a check behind it.
- `torrent_swarm/disk.rs` first had one queue per swarm for writes and checks, a job at a
  time. That was safe and it was the bottleneck: whenever one write was slow everything
  behind it waited, and 140-195 MiB of blocks piled up every six to ten seconds (taken at
  the time for the pool stalling; it was the queue). Writes now run on the blocking pool as
  many at once as there are, each knowing its place, and two rules stand in for the order,
  because a piece that fails its hash convicts its sender and it mustn't be our doing:
  - A piece is read back only after every write of its blocks. `PieceWrites` is a count,
    an atomic, of a piece's writes under way plus one for the piece while blocks are still
    to come; whoever takes it to nothing, the last write or the swarm handing the piece
    over, starts the check. Nothing is locked.
  - No place is written twice with a check still to come between. A block is taken once
    per download of its piece; a piece is downloaded afresh only after a check, so after
    all its writes; and a piece whose last claimant leaves is no longer thrown away but
    parked (`InFlightPieces::park`) and taken up by the next (`resume`), which asks for the
    rest. So what a peer delivered before it left isn't fetched again. If that was bad the
    piece fails with two senders, which convicts nobody, and is fetched whole.
  The check (`TorrentStorage::check_piece`) reads the piece 1 MiB at a time into
  `Torrent::check`, so none is in memory whole. Read whole, 28 pieces of 8 MiB checked
  together were 224 MiB.
- A write that fails stops the torrent (`WriteFailed`), and its piece's check reports the
  failure rather than a hash that couldn't have matched.
- The blocking pool was the wrong place for any of it. It starts a thread whenever a task
  comes and none is idle, up to 512, and an upload was a task a requested block: twenty
  peers with 500 requests each (`sharing.queued_requests`) had the client at 526 threads,
  which showed in the GUI as 586 and as time in the kernel. Writes were a stalled disk away
  from the same, 128 MiB of `unwritten` being 512 writes of 16 blocks. The swarms' disk work
  now runs on 16 threads of the client's own (`disk_pool.rs`), what's beyond them waiting
  its turn. And a peer has one read under way at a time, of everything it asked for during
  the last, blocks that follow one another read as one (`read_for`, `read_runs`). Against
  `examples/seeds.rs` on loopback, 20 leechers asking for 500 blocks at a time, in order:
  1.65 GiB/s up on 526 threads before, 3.06 GiB/s on 30 after, and the kernel's share of a
  GiB sent down from 2.2 core-seconds to 1.5. Downloading from 200 seeds was 0.94 GiB/s
  before and about 1 GiB/s after.
- A piece's blocks that wait for `write_behind` of them are written after `write_wait`
  (2 s) whatever their number, so a slow peer's piece doesn't hold 15 blocks of `unwritten`
  for as long as the peer takes.
- Uploads were already limited to verified pieces (`serve_request`), so nothing unverified
  is served from disk.
- The bytes queued and not yet written (`TorrentSwarm::unwritten`) count against the
  in-flight budget in `assign_pieces`. `RUST_LOG=downloader::disk=debug` logs them once a
  second with the pieces in flight and being checked.
- Measured, release CLI, 30 s each, peak RSS:

  | | 8 MiB pieces, ~53 peers | 256 KiB pieces, ~500 peers |
  |---|---|---|
  | whole-piece buffers | 854 MiB | 356 MiB |
  | blocks held until the piece is whole | 465 MiB | |
  | written as they arrive, one queue | 313 MiB, up to 195 MiB queued | 258 MiB, up to 16 MiB |
  | written in parallel | 118 MiB, up to 2 MiB queued | 261 MiB, up to 0.5 MiB |

  The rate didn't move: 214-251 MiB/s and 100-236 MiB/s in the last row, at 185% and 227%
  of a core.
- Not done, and what it needs:
  - Nothing of a part-downloaded piece survives a restart: the resume file would have to
    say which blocks are on disk, and blocks taken over from it have no sender.
  - A swarm stopped with writes under way and started again at once could, in principle,
    have one of those land on a block the new swarm has just written. Before this the only
    writes were of verified pieces, where that was harmless.

# The budget is what waits for the disk, 2026-11-28
The in-flight budget (64 pieces, between 128 MiB and 1 GiB) and the rule that gave its
pieces to the best-scored peers were both about a piece in flight being a piece in memory.
It isn't any more, so both are gone.

- `MAX_UNWRITTEN_BYTES` (128 MiB) is the one limit: the bytes of blocks that have arrived
  and aren't written yet (`Disk::unwritten`, counted from the moment a block is taken, so
  including those a piece holds until it has sixteen). `assign_pieces` hands nothing out
  past it. How many pieces are in flight is up to the peers' request windows.
- `assign_pieces` is as it was before the cut: peers with room, best score first, a piece
  each per round. With no fewer pieces than peers there is nothing to keep from the slow
  ones.
- Release CLI, 30 s. 8 MiB pieces, 45 peers: 218-235 MiB/s, 50 pieces in flight, 8 MiB
  waiting at most, 110 MiB peak RSS. Ubuntu ISO, up to 520 peers: 182-234 MiB/s and 84%
  done, where it had fallen to ~100 MiB/s and 69% as the peers came in; 920 pieces in
  flight where the old budget allowed 512, 55 MiB waiting at most, 322 MiB peak RSS (261).
  The old budget had been holding that swarm back all along.

# Allowed fast pieces for newcomers, 2026-11-29 (MID-28)
We parsed BEP 6's `AllowedFast` and never sent it, so a peer with nothing to trade got
nothing from us until a slot or the optimistic unchoke came its way.

- The set is the BEP's (`allowed_fast::allowed_fast_set`, checked against its two vectors):
  SHA-1 over the peer's address masked to its /24 and the info hash, hashed again for as
  many indices as it takes. Every client that follows the BEP grants one network the same
  pieces, so asking around or changing address gets a peer no more than the set.
  libtorrent's differs: it hashes the whole address (`peer_connection.cpp`
  `send_allowed_set`) and grants 5 (`allowed_fast_set_size`).
- IPv6 isn't in the BEP. The address is masked to its /64 and its sixteen bytes hashed the
  same way: a /64 is the least a host is given, so it is what the /24 is to IPv4. Granting
  nothing was the other choice; it would have left IPv6 newcomers where everyone was before.
- Ten pieces (the BEP's `k`), and no more than a quarter of the torrent (`set_size`), or a
  torrent of ten pieces would be free to anyone choked. Under four pieces there is no set.
- Sent on the peer's first Interested, once per connection (`grant_allowed_fast`), as
  libtorrent does it, not in `open`: by then its bitfield is in, so a peer with more pieces
  than the set is big gets none, and the pieces it has are left out. Pieces we don't have
  are granted all the same (the BEP allows it); a request for one is rejected like any
  other for an unverified piece, until we have it.
- What bounds it, in `serve_request` while the peer is choked: the piece is in its grant,
  it has no more pieces than the set is big (the BEP's reference implementation draws the
  line there too), and it has asked for no more than a piece's worth of that piece
  (`Peer::allowed_fast`, `spend_allowed_fast`). The last is for the peer that never says
  what it has. A piece that failed its hash at the peer can't be had again that way.
- Granted blocks go through the upload limit and count as uploaded like any others. A choke
  doesn't take back a granted piece's blocks that were accepted before it (`deliver`), as
  the BEP asks; those weren't counted against the grant, and are at most the queue.
- No set under super-seeding (a grant would hand out pieces the reveal didn't choose; with
  it switched on later, `serve_request` still serves only what was shown) and none for a
  partial seed. A private torrent is no different: the grant tells the peer nothing and
  takes it nowhere.
- Not done: the count is per connection, so a peer that reconnects can have its ten pieces
  again, the same ten. And the other direction: `AllowedFast` from a peer still isn't
  used to request while choked.

# Edges first, 2026-11-29

A per-torrent switch that fetches the first and last hundredth of each file (a piece's worth
at least) before the rest of it, so a video's index (an MP4 `moov`, Matroska cues) is there
and what has arrived can be played. The reasoning is in `docs/adr/0005-edges-first.md`. The
edges are a tier under the file priority: the rank is `(priority, edge, rarity)`, or
`(priority, edge, index)` when sequential (`schedule::Tier`, `TorrentSwarm::rank`), and with
the switch off no piece is an edge, so the picks are as before. `Torrent::edge_pieces` works
the pieces out from bytes, for the selected files, in `rank_pieces` beside the priorities. A
web seed's run stops where the tier drops. Plumbed like sequential:
`Session::set_edges_first`, `Modes::edges_first`, `edges first` in the resume file,
`edges_first` in `PATCH /torrents/{id}` and in a row, "First and last pieces first" in the
details panel. Tests: `edge_pieces_cover_each_selected_files_two_ends`,
`a_files_first_and_last_pieces_are_picked_before_its_middle`,
`edges_go_first_within_a_priority_not_across`,
`the_edges_follow_the_switch_and_the_selection`,
`a_web_seeds_run_stops_where_a_files_edge_does`, `a_resumed_torrent_keeps_its_modes`. Not
measured on a real swarm.

# Upload slots follow what the peers take, 2026-11-29 (MID-24)
The slot count was `max(4, sqrt(interested) + 1)`: eleven of a hundred leechers. A fixed
handful is from clients where an upload cost a thread and a disk arm. Here a slot is a queue
and a read off the loop, so the line is what limits them, and the count should follow it.

- The line's capacity isn't known and can't be told from a socket: a send buffer is full
  whether the peer is slow or our uplink is, and a peer keeps seconds of requests queued with
  us either way. What is known is what each unchoked peer took, so that's what's measured
  (`Peer::measure_upload`, from bytes the writer put on the socket, not bytes queued).
- `next_slots`: while the unchoked peers average `sharing.slot_rate` (16 KiB/s, a block a
  second) there are half as many again at the next round; under half of it, only as many as
  the upload carries at that rate; in between the count stays. A gigabit seed reaches a
  hundred leechers in nine rounds, and a 1 MiB/s line settles between 64 and 128 peers.
  `sharing.upload_slots` is the floor.
- Known gap: a swarm of peers that are all slower than `slot_rate`, on a line with room to
  spare, stays at the floor, since thin shares look the same as a full line. Telling them
  apart takes watching whether the peers already served slow down when one is added.
- A seed ranked its leechers by what they gave it, which is nothing, so the first to connect
  kept the slots for good. The ranking now falls back on what each takes.
- More slots is more memory: a block is read when its request is accepted, up to 8 MiB a
  peer. `memory.unsent_total` (256 MiB) bounds it across the client: past it requests are
  turned down, and from half of it the slot count stops growing.
- A public swarm doesn't measure this: seeding the Arch ISO for nine minutes, nobody was
  interested (every peer there is a seed, and we aren't reachable from outside). Measured
  instead against 40 release leechers on loopback that know only our seed (`local-swarm.sh`
  in the run skill), the seed's upload limit standing in for the line. Left to themselves
  the leechers find each other through the seed's PEX and trade, which makes what they take
  of the seed swing between 1 and 144 KiB/s, and each ends up with two connections to it;
  the figures below are with one peer allowed each, so the seed is all they have.
  - With the rule as first written (no trials), leechers limited to 20 KiB/s each: 4 slots
    throughout and 20 to 65 KiB/s taken, where forty peers could have had 800. Thin shares
    looked like a full line. The square root rule would at least have served nine.
- So the count now tells a full line from slow peers by trial (`Slots::round`): half as many
  again are let in, and the peers served before either keep their rate (room: go on up) or
  lose it (full: the slots are taken back, and the next trial waits 2, 4, 8, then 16
  rounds). The upload limit holding blocks back is a full line without asking. Measured:
  - Leechers limited to 20 KiB/s each: 4, 6, 9, 13, 19, 28, 40 slots in a minute, 640 KiB/s
    taken. The same with `slot_rate` at 64 KiB/s, where every share is thin and only trials
    can raise the count.
  - Leechers limited to 512 KiB/s each: the same seven steps, and what they took rose with
    them from 2 to 20.5 MiB/s, every leecher at its limit.
  - Seed limited to 256 KiB/s: up to 19 slots in 40 s and 19 from then on, 13 KiB/s each
    (inside the band that holds), with no trial, 1 to 7 MiB waiting to be sent.
- Not seen yet: a line that is full with no upload limit set, which is the one case that
  rests on the trial's verdict alone. Loopback has no such line; it wants a real uplink or
  a shaped interface.
- A limit under 16 KiB/s, download or upload, passes nothing at all: `limiter::Bucket` holds
  a second's worth at most, which is then less than a block. Found when leechers limited to
  8 KiB/s took nothing.
