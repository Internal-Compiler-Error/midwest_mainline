// States to show the page: every field the page reads, with plain values a spec overrides.
import type { Peer, Settings, Status, Tracker, TorrentRow } from '../src/lib/api'
import type { State } from './backend'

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
  utp: true,
  port_mapping: true,
  max_active_downloads: 0,
  interface: null,
  proxy: null,
  blocklist: null,
  blocked_addresses: [],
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
    shown: [],
    picked: null,
    ...over,
  }
}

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
    utp: false,
    ...over,
  }
}

export function tracker(url: string, over: Partial<Tracker> = {}): Tracker {
  return {
    url,
    tracker: url.startsWith('DHT') ? null : url,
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
    info_hash: id.toString(16).padStart(40, '0'),
    name,
    root: '/Users/someone/Downloads',
    files: [{ path: name, size: 1_500_000_000, selected: true, priority: 'normal', pad: false }],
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
    sequential: false,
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
