// The Tauri commands in src-tauri/src/main.rs, typed. What the UI knows about the torrents
// comes through `torrents()`, which leaves out each one's lists (files, peers, trackers), and
// through `torrent(id)` for the one whose details show, which has them; everything it does to
// one is one of the other commands.
import { invoke } from '@tauri-apps/api/core'

export type TorrentId = number

export interface Progress {
  /** 40 hex digits, how the event bus names the torrent */
  info_hash: string
  name: string
  root: string
  files: TorrentFile[]
  total_size: number
  downloaded: number
  wasted: number
  uploaded: number
  left: number
  verified_pieces: number
  total_pieces: number
  completed: boolean
  download_bps: number
  upload_bps: number
  /** when it would be done; null when it's complete, not running, or nothing is arriving */
  time_left: TimeLeft | null
  /** the connected peers; of a paused torrent, the ones it had when it stopped (after a
   * restart, with nothing known of them but the address) */
  peers: Peer[]
  /** what became of the peers it tried; null unless it's running */
  reach: Reach | null
  /** pieces are fetched in order, for playing a file while it downloads */
  sequential: boolean
  edges_first: boolean
  super_seed: boolean
  /** BEP 27: its peers come from its own trackers alone, and no tracker can be added to it */
  private: boolean
  /** the trackers and the DHT; empty while paused */
  trackers: Tracker[]
  /** BEP 46: the DHT key it updates through */
  feed: Feed | null
}

/** Each address a torrent has tried, counted once by how its last dial went. */
export interface Reach {
  /** connected now, web seeds aside */
  connected: number
  /** of those, the ones that dialled us */
  incoming: number
  /** being dialled, or waiting their turn */
  trying: number
  /** the rest are addresses whose last dial failed: the host said nothing listens there, */
  refused: number
  /** nothing came back, */
  no_answer: number
  /** this network can't get to the address, */
  no_route: number
  /** or it answered and then didn't let us in */
  turned_away: number
  other: number
  /** the peers-per-torrent setting, null for none: nothing more is tried at it */
  limit: number | null
}

export interface Feed {
  /** the public key, 64 hex digits */
  key: string
  /** hex, empty for none */
  salt: string
  /** the item seq that named this torrent; null when it came from the magnet before the DHT had one */
  seq: number | null
  /** a newer version, at this seq, was added as a torrent of its own */
  superseded: number | null
}

export interface Tracker {
  /** the announce URL, or "DHT"; a hybrid's second row for a source says "(v2 hash)" */
  url: string
  /** the tracker as `removeTracker` and `reannounce` take it; null for the DHT, which is no tracker */
  tracker: string | null
  /** a peer told us of it (BEP 28): announced to like the rest, but not in the torrent's own list, so not removable */
  from_peers: boolean
  /** whether it can be asked for an announce now; `after` it was announced to too recently */
  reannounce: { kind: 'allowed' } | { kind: 'after'; secs: number } | { kind: 'never' }
  /** "refused": the tracker said never to announce to it again (BEP 31), and it isn't */
  state: 'pending' | 'working' | 'failed' | 'refused'
  /** what went wrong, for "failed"; the tracker's reason, for "refused" */
  error: string | null
  peers: number
  next_announce_secs: number | null
  /** the swarm as this tracker counts it, null where it hasn't said */
  seeders: number | null
  leechers: number | null
  /** times the torrent has been downloaded to completion */
  downloaded: number | null
}

/** how soon a selected file is wanted: a higher one's pieces are fetched first */
export type FilePriority = 'low' | 'normal' | 'high'

export interface TorrentFile {
  path: string
  size: number
  selected: boolean
  /** shown only while the file is selected */
  priority: FilePriority
  /** how many of its bytes are here and verified, whether it's selected or not */
  have: number
  /** BEP 47 padding: never on disk, not listed */
  pad: boolean
}

/** When a download would be done, in seconds from now. The finish falls between `soonest`
 * and `latest` about four times in five, going by how well the download's speed over one
 * stretch has foretold the next. Both are `likely` while there's too little history to say;
 * `latest` is null for a download that stalls too much to name one. */
export interface TimeLeft {
  likely: number
  soonest: number
  latest: number | null
}

export interface Peer {
  addr: string
  client: string
  progress: number
  downloaded: number
  uploaded: number
  download_bps: number
  upload_bps: number
  choked_us: boolean
  choked_them: boolean
  interested_us: boolean
  interested_them: boolean
  encrypted: boolean
  /** what carries the connection; `http` is a web seed */
  transport: 'tcp' | 'utp' | 'http'
}

/** What a peer's `transport` is called. */
export const TRANSPORTS = {
  tcp: { name: 'TCP', meaning: 'Connected over TCP' },
  utp: { name: 'uTP', meaning: 'Connected over uTP, which runs on UDP and gives way to other traffic' },
  http: { name: 'HTTP', meaning: 'A web seed: a server that is asked for the files over HTTP' },
} as const

/** The usual client shorthand: `D`/`d` we download from it (`d`: want to, but choked),
 * `U`/`u` it downloads from us (`u`: wants to, but we choke it), `E` encrypted. */
export function peerFlags(p: Peer): string {
  let flags = ''
  if (p.interested_them) flags += p.choked_us ? 'd' : 'D'
  if (p.interested_us) flags += p.choked_them ? 'u' : 'U'
  if (p.encrypted) flags += 'E'
  return flags
}

/** A peer's flags one to a place, the same place for the same flag whichever peer it is, so
 * that down a list each flag makes a column of its own: what the place shows (nothing, where
 * the flag isn't set) and, where it's set, what it says in words. */
export function peerFlagPlaces(p: Peer): { letter: string; meaning: string }[] {
  const place = (letter: string, meaning: string) => ({ letter, meaning })
  const none = place('', '')
  return [
    !p.interested_them
      ? none
      : p.choked_us
        ? place('d', "d: we'd download from it, but it isn't letting us (it's choking us)")
        : place('D', "D: we're downloading from it"),
    !p.interested_us
      ? none
      : p.choked_them
        ? place('u', "u: it would download from us, but we aren't letting it (we're choking it)")
        : place('U', "U: it's downloading from us"),
    p.encrypted ? place('E', 'E: the connection is encrypted') : none,
  ]
}

/** What stopped a paused torrent: the user, or the seed ratio limit (it's complete and has
 * uploaded `seed_ratio_limit` times its size; unpausing stops it again unless the limit is
 * raised past its ratio). */
export type PauseReason = 'user' | 'ratio_reached'

/** How the user sorts a torrent, whatever it's doing: one category at most, any number of tags. */
export interface Labels {
  category: string | null
  /** in order, each once */
  tags: string[]
}

/** A category: one that was made by hand or given a folder, or that a torrent just has. */
export interface Category {
  name: string
  /** where a torrent added with it goes unless told otherwise; null is the download folder */
  dir: string | null
  torrents: number
}

/** `added`: when the torrent was added, in seconds since the Unix epoch; null for one from
 * before that was kept. */
export type TorrentRow = { id: TorrentId; added: number | null } & Labels & (
  | { kind: 'resolving'; source: string; elapsed_ms: number }
  /** known, and waiting for the add dialog's answer; nothing is on disk yet */
  | { kind: 'choosing'; info_hash: string; name: string; root: string; files: TorrentFile[]; total_size: number }
  | ({ kind: 'downloading' } & Progress)
  | ({ kind: 'paused'; reason: PauseReason } & Progress)
  | ({ kind: 'queued' } & Progress)
  | { kind: 'checking'; name: string; checked_pieces: number; total_pieces: number }
  /** its files on their way to `to`, the torrent stopped meanwhile; `total_bytes` is 0 for a
   * rename, which is over at once, and counts a copy across volumes */
  | { kind: 'moving'; info_hash: string; name: string; root: string; to: string; moved_bytes: number; total_bytes: number }
  | { kind: 'failed'; source: string; error: string }
)

/** A row whose torrent is known: running, paused, or waiting its turn. */
export type Known = Extract<TorrentRow, { kind: 'downloading' | 'paused' | 'queued' }>

/** A torrent as the list of them has it: without the lists a known one has (its files, peers
 * and trackers), which are most of what there is to a torrent and which only its details
 * show. A `TorrentRow` is one too. */
export type TorrentSummary = TorrentRow extends infer Row ? (Row extends Known ? Omit<Row, 'files' | 'peers' | 'trackers'> : Row) : never

export function isKnown<Row extends TorrentSummary>(row: Row): row is Extract<Row, { kind: 'downloading' | 'paused' | 'queued' }> {
  return row.kind === 'downloading' || row.kind === 'paused' || row.kind === 'queued'
}

export interface Resumable {
  path: string
  name: string
  root: string
  verified_pieces: number
  total_pieces: number
  total_size: number
  paused: boolean
}

export interface Status {
  download_bps: number
  upload_bps: number
  dht_nodes: number | null
  listen_port: number
  port_mapping: 'off' | 'searching' | 'mapped' | 'unavailable'
  external_ip: string | null
  /** the interface all traffic is bound to, when one is chosen; nothing is sent while it's down */
  interface: { name: string; up: boolean } | null
  /** the proxy in use (`host:port`) and what goes through it */
  proxy: { address: string; trackers: boolean; peers: boolean } | null
  blocklist: BlocklistStatus
}

/** Where the blocklist stands: its file, and the addresses listed in the settings. */
export interface BlocklistStatus {
  file: BlocklistFile | null
  addresses: number
}

export type BlocklistFile = { path: string } & (
  | { state: 'loading' }
  /** `ranges` lines gave a range; `skipped` were neither a range nor a comment */
  | { state: 'loaded'; ranges: number; skipped: number }
  /** it couldn't be read, and blocks nothing until it can */
  | { state: 'failed'; error: string }
)

export interface LogChunk {
  seen: number
  lines: string[]
}

export const torrents = () => invoke<TorrentSummary[]>('torrents')
/** one torrent with its lists; null once it's gone */
export const torrent = (id: TorrentId) => invoke<TorrentRow | null>('torrent', { id })
export const status = () => invoke<Status>('status')
export const addTorrent = (source: string, root: string) => invoke<TorrentId>('add_torrent', { source, root })
/** adds a torrent that stops as `choosing` once it's known, until `startTorrent`; `root` is only suggested */
export const addTorrentAsking = (source: string, root: string) =>
  invoke<TorrentId>('add_torrent_asking', { source, root })
export const startTorrent = (id: TorrentId, root: string, selected: boolean[], priorities: FilePriority[]) =>
  invoke<void>('start_torrent', { id, root, selected, priorities })
/** magnet links and .torrent paths the system handed the app (a clicked link, an opened file) since the last call */
export const takeOpened = () => invoke<string[]>('take_opened')
export const resumeTorrent = (path: string) => invoke<TorrentId>('resume_torrent', { path })
export const removeTorrent = (id: TorrentId, deleteFiles: boolean) =>
  invoke<void>('remove_torrent', { id, deleteFiles })
export const pauseTorrent = (id: TorrentId) => invoke<void>('pause_torrent', { id })
export const selectFiles = (id: TorrentId, selected: boolean[]) => invoke<void>('select_files', { id, selected })
export const setFilePriorities = (id: TorrentId, priorities: FilePriority[]) =>
  invoke<void>('set_file_priorities', { id, priorities })
export const unpauseTorrent = (id: TorrentId) => invoke<void>('unpause_torrent', { id })
export const recheckTorrent = (id: TorrentId) => invoke<void>('recheck_torrent', { id })
/** its magnet link, with the trackers it has now; null until the torrent is known */
export const magnetLink = (id: TorrentId) => invoke<string | null>('magnet_link', { id })
/** moves its files to the folder `to` and carries on from there; resolves once they're there,
 * and rejects with a sentence for the user when they couldn't be (the torrent is then where it was) */
export const moveTorrent = (id: TorrentId, to: string) => invoke<void>('move_torrent', { id, to })
/** Renames the file or folder at `path` (a file's `path`, or the start of one up to a folder)
 * to `name`, in the folder it's in; rejects with a sentence for the user when it can't. */
export const renameFile = (id: TorrentId, path: string, name: string) => invoke<void>('rename_file', { id, path, name })
/** rejects with the sentence to show, for a name that isn't one; null is no category. Moves nothing. */
export const setCategory = (id: TorrentId, category: string | null) => invoke<void>('set_category', { id, category })
/** replaces its tags; rejects like `setCategory` */
export const setTags = (id: TorrentId, tags: string[]) => invoke<void>('set_tags', { id, tags })
export const categories = () => invoke<Category[]>('categories')
/** makes a category, or changes its folder (null: the download folder); rejects with the sentence to show */
export const defineCategory = (name: string, dir: string | null) => invoke<void>('define_category', { name, dir })
/** deletes it; the torrents in it are in none afterwards, and their files stay where they are */
export const removeCategory = (name: string) => invoke<void>('remove_category', { name })
export const setSequential = (id: TorrentId, on: boolean) => invoke<void>('set_sequential', { id, on })
export const setEdgesFirst = (id: TorrentId, on: boolean) => invoke<void>('set_edges_first', { id, on })
export const setSuperSeed = (id: TorrentId, on: boolean) => invoke<void>('set_super_seed', { id, on })
/** rejects with the sentence to show: a private torrent, a URL that isn't a tracker, one already listed */
export const addTracker = (id: TorrentId, url: string) => invoke<void>('add_tracker', { id, url })
export const removeTracker = (id: TorrentId, url: string) => invoke<void>('remove_tracker', { id, url })
/** one tracker, or with null every one; rejects with the sentence to show, saying when for one asked too soon */
export const reannounce = (id: TorrentId, tracker: string | null) => invoke<void>('reannounce', { id, tracker })
export const resumable = () => invoke<Resumable[]>('resumable')
export const logsSince = (seen: number) => invoke<LogChunk>('logs_since', { seen })
export const clearLogs = () => invoke<void>('clear_logs')

export interface Settings {
  listen_port: number
  download_dir: string
  dht: boolean
  /** BEP 43: the DHT node asks but never answers; for hosts that can't take inbound UDP */
  dht_read_only: boolean
  max_peers_per_torrent: number
  /** bytes per second, 0 for no limit */
  download_limit: number
  upload_limit: number
  /** stop seeding at uploaded / size, 0 to seed forever */
  seed_ratio_limit: number
  /** MSE: obfuscation against traffic shaping, not secrecy. How connections we dial open, which
   * openings are taken from peers, and what an MSE exchange may leave the stream in. */
  encryption: {
    outgoing: 'plaintext' | 'plaintext_first' | 'mse_first' | 'mse'
    incoming: 'plaintext' | 'either' | 'mse'
    stream: 'plaintext' | 'prefer_plaintext' | 'prefer_rc4' | 'rc4'
  }
  /** another client to pass for; null is this one, at whatever version is running */
  client: ClientId | null
  /** dial and accept peers over uTP as well as TCP */
  utp: boolean
  /** ask the router to forward our ports (NAT-PMP, PCP, or UPnP) */
  port_mapping: boolean
  /** torrents downloading at once, 0 for no limit; seeding doesn't count */
  max_active_downloads: number
  /** the network interface all traffic is bound to (a VPN's, say); null leaves routing to the system */
  interface: string | null
  proxy: Proxy | null
  /** a file of address ranges never connected to or accepted (P2P or CIDR lines); null for none */
  blocklist: string | null
  /** single addresses blocked besides the file's */
  blocked_addresses: string[]
  /** the categories with something said about them, by name; changed with `defineCategory` and `removeCategory` */
  categories: Record<string, { dir: string | null }>
  /** how much memory, how many connections, how long to wait: by group, then by name, each
   * described by one of `tunables()` */
  tuning: Record<string, Record<string, number>>
}

/** One value under the settings' `tuning`, at `tuning[group][name]`. The figures are in
 * `unit`: a count, bytes or bytes a second as a whole number, seconds with a fraction if need
 * be. */
export interface Tunable {
  group: string
  name: string
  about: string
  unit: 'count' | 'bytes' | 'secs' | 'bytes_per_sec'
  default: number
  min: number
  max: number
  /** when a change is felt: by what's running, by connections or torrents begun after it, or
   * after a restart */
  applies: 'live' | 'new_connections' | 'new_torrents' | 'next_start'
}
export const tunables = () => invoke<Tunable[]>('tunables')

/** A proxy to send traffic through. With `peers` on, whatever would reveal our own address is off:
 * the DHT, uTP, inbound connections, port mapping and local discovery. */
export interface Proxy {
  kind: 'socks5' | 'http'
  host: string
  port: number
  /** empty when the proxy asks for none */
  username: string
  password: string
  /** tracker announces and web seeds; UDP trackers are skipped, a proxy can't carry them */
  trackers: boolean
  peers: boolean
}

/** An interface that's up with an address, for the settings dialog to offer. */
export interface NetworkInterface {
  name: string
  addresses: string[]
}

/** views the run driver wants open from the start, for its screenshot: 'settings', 'trackers' */
export const shownAtStart = () => invoke<string[]>('shown_at_start')

export const interfaces = () => invoke<NetworkInterface[]>('interfaces')

/** What the client calls itself: the peer id's start and how the rest of it is made up, the
 * extended handshake's name, and the User-Agent trackers and web seeds are sent. */
export interface ClientId {
  peer_id_prefix: string
  peer_id_fill: 'bytes' | 'url_safe' | 'base36_sum'
  name: string
  user_agent: string
}
/** this client's own identity, and the ones copied from other clients, each named for the
 * version it was taken from */
export interface ClientIds {
  ours: ClientId
  presets: { label: string; client: ClientId }[]
}
export const clientIds = () => invoke<ClientIds>('client_ids')

export const settings = () => invoke<Settings>('settings')
/** resolves to whether a restart is needed for everything to take effect */
export const updateSettings = (settings: Settings) => invoke<boolean>('update_settings', { settings })

/** Makes the country database ready, fetching it when there's none or a newer one is out
 * (see countries.rs); `built` is when the one in use was made, in seconds since the epoch.
 * Rejects when there's none and none can be had. */
export const countriesLoad = () => invoke<{ built: number }>('countries_load')
/** the country of each of `addrs` (a peer's `addr`), as a lower-case ISO code, null for none known */
export const countriesOf = (addrs: string[]) => invoke<(string | null)[]>('countries_of', { addrs })

/** The app's own settings, apart from the session's: the CLI has no window to close. */
export interface ShellSettings {
  /** closing the window quits the app, where otherwise it hides and transfers go on */
  quit_on_close: boolean
}

export const shellSettings = () => invoke<ShellSettings>('shell_settings')
export const updateShellSettings = (settings: ShellSettings) => invoke<void>('update_shell_settings', { settings })

export const isMagnetUri = (s: string) => s.trim().toLowerCase().startsWith('magnet:?')

/** What to call a torrent that isn't added yet: a magnet's `dn`, a .torrent file's name, else nothing. */
export function sourceName(source: string): string | null {
  if (!isMagnetUri(source)) return source.split(/[\\/]/).pop() || null
  const dn = /[?&]dn=([^&]*)/i.exec(source)?.[1]
  if (!dn) return null
  try {
    return decodeURIComponent(dn.replace(/\+/g, ' '))
  } catch {
    return dn
  }
}

/** a BEP 46 magnet, which names a DHT key the torrent updates through */
export const isFeedUri = (s: string) => isMagnetUri(s) && /[?&]xs=urn(:|%3A)btpk(:|%3A)/i.test(s)

/** Asks for a .torrent file, a folder (which can be made there), or a blocklist file in the system's
 * chooser, starting in `start` when given; null when it's cancelled. The app's own command
 * and not the dialog plugin's, which is slow to put a chooser up on macOS (see chooser.rs). */
export const choose = (kind: 'torrent' | 'folder' | 'blocklist', start?: string) => invoke<string | null>('choose', { kind, start: start ?? null })
