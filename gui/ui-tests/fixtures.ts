// States to show the page: every field the page reads, with plain values a spec overrides.
import { readFileSync } from 'node:fs'
import type { ClientIds, Peer, Settings, Status, Tracker, TorrentRow, Tunable } from '../src/lib/api'
import type { State } from './backend'

/** as the app answers `tunables`; a Rust test (in src-tauri) keeps the file current */
export const tunables: Tunable[] = JSON.parse(readFileSync(new URL('./tunables.json', import.meta.url), 'utf8'))
/** every tunable at its default, as the settings have them */
export const tuning = () => {
  const groups: Settings['tuning'] = {}
  for (const t of tunables) (groups[t.group] ??= {})[t.name] = t.default
  return groups
}

type Running = Extract<TorrentRow, { kind: 'downloading' }>

export const settings: Settings = {
  listen_port: 6881,
  download_dir: '/Users/someone/Downloads',
  dht: true,
  dht_read_only: false,
  max_peers_per_torrent: 0,
  download_limit: 0,
  upload_limit: 0,
  seed_ratio_limit: 0,
  encryption: { outgoing: 'plaintext_first', incoming: 'either', stream: 'prefer_plaintext' },
  client: null,
  utp: true,
  port_mapping: true,
  max_active_downloads: 0,
  interface: null,
  proxy: null,
  blocklist: null,
  blocked_addresses: [],
  categories: {},
  tuning: tuning(),
}

export const status: Status = {
  download_bps: 0,
  upload_bps: 0,
  dht_nodes: 412,
  listen_port: 6881,
  port_mapping: 'mapped',
  external_ip: '203.0.113.7',
  interface: null,
  proxy: null,
  blocklist: { file: null, addresses: 0 },
}

/** as the app answers `client_ids`: its own name and the clients it can pass for */
export const clients: ClientIds = {
  ours: { peer_id_prefix: '-DL0100-', peer_id_fill: 'bytes', name: 'downloader 0.1.0', user_agent: 'midwest_mainline/0.1.0' },
  presets: [
    {
      label: 'qBittorrent 5.3.1',
      client: { peer_id_prefix: '-qB5310-', peer_id_fill: 'url_safe', name: 'qBittorrent/5.3.1', user_agent: 'qBittorrent/5.3.1' },
    },
    {
      label: 'Transmission 4.1.4',
      client: { peer_id_prefix: '-TR4140-', peer_id_fill: 'base36_sum', name: 'Transmission 4.1.4', user_agent: 'Transmission/4.1.4' },
    },
    {
      label: 'aria2 1.37.0',
      client: { peer_id_prefix: 'A2-1-37-0-', peer_id_fill: 'bytes', name: 'aria2/1.37.0', user_agent: 'aria2/1.37.0' },
    },
  ],
}

export function state(over: Partial<State> = {}): State {
  return {
    torrents: [],
    status,
    settings,
    shell: { quit_on_close: false },
    interfaces: [
      { name: 'en0', addresses: ['192.168.1.20'] },
      { name: 'utun4', addresses: ['10.2.0.2'] },
    ],
    clients,
    tunables,
    shown: [],
    picked: null,
    ...over,
  }
}

/** a row of a torrent the user hasn't sorted */
export const UNSORTED = { category: null, tags: [], added: null }

export function peer(addr: string, over: Partial<Peer> = {}): Peer {
  return {
    addr,
    client: 'qBittorrent 5.1.2',
    progress: 0.42,
    downloaded: 12_345_678,
    uploaded: 2_345_678,
    download_bps: 1_234_567,
    upload_bps: 23_456,
    choked_us: false,
    choked_them: true,
    interested_us: false,
    interested_them: true,
    encrypted: true,
    transport: 'tcp',
    ...over,
  }
}

export function tracker(url: string, over: Partial<Tracker> = {}): Tracker {
  return {
    url,
    tracker: url.startsWith('DHT') ? null : url,
    from_peers: false,
    reannounce: url.startsWith('DHT') ? { kind: 'never' } : { kind: 'allowed' },
    state: 'working',
    error: null,
    peers: 50,
    next_announce_secs: 1700,
    seeders: 120,
    leechers: 30,
    downloaded: 4000,
    ...over,
  }
}

export function downloading(id: number, name: string, over: Partial<Running> = {}): Running {
  const row: Running = {
    id,
    kind: 'downloading',
    ...UNSORTED,
    info_hash: id.toString(16).padStart(40, '0'),
    name,
    root: '/Users/someone/Downloads',
    files: [{ path: name, size: 1_500_000_000, selected: true, priority: 'normal', have: 0, pad: false }],
    total_size: 1_500_000_000,
    downloaded: 600_000_000,
    wasted: 1_000_000,
    uploaded: 50_000_000,
    left: 900_000_000,
    verified_pieces: 1200,
    total_pieces: 3000,
    completed: false,
    download_bps: 12_345_678,
    upload_bps: 345_678,
    peers: [],
    reach: null,
    sequential: false,
    edges_first: false,
    super_seed: false,
    private: false,
    trackers: [],
    feed: null,
    time_left: null,
    ...over,
  }
  // as the session has it before there's history for a range: what's left at the speed now
  if (!('time_left' in over) && !row.completed && row.download_bps > 0) {
    const likely = row.left / row.download_bps
    row.time_left = { likely, soonest: likely, latest: likely }
  }
  return row
}
