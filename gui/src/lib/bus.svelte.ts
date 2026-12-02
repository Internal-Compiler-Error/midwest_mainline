// What the Insights panel shows, accumulated from the event bus. The library sends raw
// facts (a sample per peer per second, every UCB pick, every verified piece); everything
// derived from them (rates, distributions, the piece map's arrival order) is built here, and
// bounded so a session that runs for days doesn't grow without end.
import { SvelteMap } from 'svelte/reactivity'
import type { Stamped, Kind } from './events'
import { sourceLabel } from './events'

/** one-second throughput points kept, i.e. five minutes */
const SERIES_POINTS = 300
/** per-peer rate history, in samples */
const PEER_HISTORY = 60
const FEED_LINES = 2000
const PICKS_KEPT = 400
/** peers gone for good are kept this long in the table */
const DEPARTED_KEPT = 200
const LOG_KEPT = 100
/** the backend sends a batch every 100 ms; the charts take them in on the UI's 250 ms beat, so
 * each animation gets to run rather than restarting at every batch */
const PUBLISH_MS = 250

function bump<K>(counts: Map<K, number>, key: K, by = 1) {
  counts.set(key, (counts.get(key) ?? 0) + by)
}

function keepLast<T>(list: T[], item: T, max: number): T[] {
  return [...list, item].slice(-max)
}

/** A peer is one connection in one torrent: the same address can be in several swarms. An
 * event without the torrent's hash falls back to the address alone. */
function peerKey(info_hash: string | undefined, addr: string): string {
  return info_hash ? `${info_hash} ${addr}` : addr
}

export interface PeerRecord {
  /** what `Insights.peers` holds it under */
  key: string
  addr: string
  info_hash: string
  client: string
  dialed: boolean
  encrypted: boolean
  utp: boolean
  connected_at: number
  /** set once it's gone */
  left_at: number | null
  reason: string | null
  downloaded: number
  uploaded: number
  rx_bps: number
  /** the last PEER_HISTORY rate samples */
  history: number[]
  picks: number
  /** the latest pick's two halves of the UCB score */
  exploit: number
  explore: number
  choked_us: boolean
  choked_them: boolean
  pieces: number
}

export interface Pick {
  at: number
  addr: string
  exploit: number
  explore: number
}

export interface PieceMap {
  info_hash: string
  name: string
  total: number
  /** 0 missing, 1 had at start, 2 arrived this session, 3 failed a hash check once */
  state: Uint8Array
  /** for pieces that arrived this session: the order they came in, from 1 */
  order: Uint32Array
  arrived: number
  failed: number
}

export interface Announce {
  /** the event's, to tell two apart that landed in the same millisecond */
  seq: number
  at: number
  url: string
  ok: boolean
  peers: number
  detail: string
}

export interface RatePoint {
  /** seconds since the epoch */
  t: number
  down: number
  up: number
}

export class Insights {
  /** the raw stream, newest last */
  feed = $state.raw<Stamped[]>([])
  counts = new SvelteMap<Kind, number>()
  received = $state(0)
  lagged = $state(0)

  rates = $state.raw<RatePoint[]>([])
  peers = new SvelteMap<string, PeerRecord>()
  picks = $state.raw<Pick[]>([])
  pieces = new SvelteMap<string, PieceMap>()
  /** torrent names by info hash, from `torrent_resolved` */
  names = new SvelteMap<string, string>()
  discovery = new SvelteMap<string, number>()
  clients = new SvelteMap<string, number>()
  disconnects = new SvelteMap<string, number>()
  announces = $state.raw<Announce[]>([])
  lifecycle = $state.raw<Stamped[]>([])
  dialsFailed = $state(0)
  dialFailures = new SvelteMap<string, number>()
  wasted = $state(0)
  wastedBlocks = $state(0)

  /** last traffic totals per torrent, to turn them into rates */
  // eslint-disable-next-line svelte/prefer-svelte-reactivity -- bookkeeping between batches, which nothing is drawn from
  private lastTraffic = new Map<string, { at: number; down: number; up: number }>()
  /** rates land in one-second buckets across torrents */
  // eslint-disable-next-line svelte/prefer-svelte-reactivity -- published by hand, once a batch (see `ratesChanged`)
  private buckets = new Map<number, RatePoint>()
  private departed: string[] = []
  /** what this batch adds to `picks`, and whether `buckets` changed; both are published once
   * per batch, since a busy swarm sends hundreds of either a second */
  private newPicks: Pick[] = []
  private ratesChanged = false
  /** peers whose `pieces` went up in place this batch: set again once, at its end */
  // eslint-disable-next-line svelte/prefer-svelte-reactivity -- bookkeeping within a batch, which nothing is drawn from
  private recounted = new Set<string>()

  private queued: Stamped[] = []
  private flush: ReturnType<typeof setTimeout> | null = null

  ingest(batch: Stamped[]) {
    this.queued = this.queued.concat(batch)
    this.flush ??= setTimeout(() => {
      this.flush = null
      const queued = this.queued
      this.queued = []
      this.take(queued)
    }, PUBLISH_MS)
  }

  private take(batch: Stamped[]) {
    for (const e of batch) this.one(e)
    for (const key of this.recounted) {
      const p = this.peers.get(key)
      if (p) this.peers.set(key, { ...p })
    }
    this.recounted.clear()
    this.feed = this.feed.concat(batch).slice(-FEED_LINES)
    this.received += batch.length
    if (this.newPicks.length) {
      this.picks = this.picks.concat(this.newPicks).slice(-PICKS_KEPT)
      this.newPicks = []
    }
    if (this.ratesChanged) {
      // a bucket is final once a later second has data; publish everything but the newest
      const keys = [...this.buckets.keys()].sort((a, b) => a - b)
      while (keys.length > SERIES_POINTS + 1) this.buckets.delete(keys.shift()!)
      this.rates = keys.slice(0, -1).map((k) => this.buckets.get(k)!)
      this.ratesChanged = false
    }
  }

  private one(e: Stamped) {
    bump(this.counts, e.kind)
    switch (e.kind) {
      case 'lagged':
        this.lagged += e.missed
        break
      case 'torrent_resolved':
        this.names.set(e.info_hash, e.name)
        this.pieces.set(e.info_hash, {
          info_hash: e.info_hash,
          name: e.name,
          total: e.pieces,
          state: new Uint8Array(e.pieces),
          order: new Uint32Array(e.pieces),
          arrived: 0,
          failed: 0,
        })
        this.lifecycle = keepLast(this.lifecycle, e, LOG_KEPT)
        break
      case 'torrent_queued':
      case 'torrent_paused':
      case 'torrent_moved':
      case 'torrent_removed':
        // its swarm stops without a goodbye per peer
        this.leaveAll(e.info_hash, e.at_ms, e.kind.slice('torrent_'.length))
        if (e.kind === 'torrent_removed') {
          this.pieces.delete(e.info_hash)
          this.lastTraffic.delete(e.info_hash)
        }
        this.lifecycle = keepLast(this.lifecycle, e, LOG_KEPT)
        break
      case 'torrent_started':
      case 'torrent_checked':
      case 'torrent_completed':
      case 'torrent_failed':
      case 'metadata_fetched':
      case 'listening':
      case 'port_mapping':
      case 'dht_up':
        this.lifecycle = keepLast(this.lifecycle, e, LOG_KEPT)
        break
      case 'pieces_known': {
        const map = this.pieceMap(e.info_hash, e.bitfield.length * 4)
        for (let i = 0; i < map.total; i++) {
          const nibble = parseInt(e.bitfield[i >> 2], 16)
          if (nibble & (8 >> (i & 3))) map.state[i] = 1
        }
        this.pieces.set(e.info_hash, { ...map })
        break
      }
      case 'piece_verified': {
        const map = this.pieceMap(e.info_hash, e.piece + 1)
        if (map.state[e.piece] !== 2) map.arrived += 1
        map.state[e.piece] = 2
        map.order[e.piece] = map.arrived
        this.pieces.set(e.info_hash, { ...map })
        for (const addr of e.peers) {
          const p = this.peers.get(peerKey(e.info_hash, addr))
          if (!p) continue
          p.pieces += 1
          this.recounted.add(p.key)
        }
        break
      }
      case 'piece_failed': {
        const map = this.pieceMap(e.info_hash, e.piece + 1)
        if (map.state[e.piece] !== 3) map.failed += 1
        map.state[e.piece] = 3
        this.pieces.set(e.info_hash, { ...map })
        break
      }
      case 'block_wasted':
        this.wasted += e.len
        this.wastedBlocks += 1
        break
      case 'traffic': {
        const prev = this.lastTraffic.get(e.info_hash)
        this.lastTraffic.set(e.info_hash, { at: e.at_ms, down: e.downloaded, up: e.uploaded })
        if (!prev) break
        // bytes since the last totals go into this second's bucket as they are: a bucket
        // is a second, so its sum is a rate, and two samples landing in the same second
        // (the swarm's tick catching up after a stall) just add up instead of each being
        // divided by a tiny interval
        const t = Math.floor(e.at_ms / 1000)
        const point = this.buckets.get(t) ?? { t, down: 0, up: 0 }
        point.down += Math.max(0, e.downloaded - prev.down)
        point.up += Math.max(0, e.uploaded - prev.up)
        this.buckets.set(t, point)
        this.ratesChanged = true
        break
      }
      case 'peers_discovered': {
        const label = sourceLabel(e.source)
        bump(this.discovery, label, e.count)
        break
      }
      case 'dial_failed':
        this.dialsFailed += 1
        bump(this.dialFailures, e.reason.replaceAll('_', ' '))
        break
      case 'peer_connected': {
        const client = e.client || 'unknown'
        const key = peerKey(e.info_hash, e.addr)
        this.peers.set(key, {
          key,
          addr: e.addr,
          info_hash: e.info_hash,
          client,
          dialed: e.dialed,
          encrypted: e.encrypted,
          utp: e.utp,
          connected_at: e.at_ms,
          left_at: null,
          reason: null,
          downloaded: 0,
          uploaded: 0,
          rx_bps: 0,
          history: [],
          picks: 0,
          exploit: 0,
          explore: 0,
          choked_us: true,
          choked_them: true,
          pieces: 0,
        })
        bump(this.clients, client)
        break
      }
      case 'peer_disconnected': {
        const p = this.peers.get(peerKey(e.info_hash, e.addr))
        if (p) this.leave({ ...p, left_at: e.at_ms, reason: e.reason, downloaded: e.downloaded, uploaded: e.uploaded })
        bump(this.disconnects, e.reason)
        break
      }
      case 'choke_changed': {
        const p = this.peers.get(peerKey(e.info_hash, e.addr))
        if (p) this.peers.set(p.key, { ...p, ...(e.by_us ? { choked_them: e.choked } : { choked_us: e.choked }) })
        break
      }
      case 'peer_picked': {
        // a first pick has no finite bonus (the peer is picked first regardless); shown as
        // a bar taller than any real one
        const explore = e.explore ?? 1.5
        const p = this.peers.get(peerKey(e.info_hash, e.addr))
        if (p) this.peers.set(p.key, { ...p, picks: e.picked_count, exploit: e.exploit, explore })
        this.newPicks.push({ at: e.at_ms, addr: e.addr, exploit: e.exploit, explore })
        break
      }
      case 'peer_sample': {
        const p = this.peers.get(peerKey(e.info_hash, e.addr))
        if (!p) break
        const history = [...p.history, e.rx_bps].slice(-PEER_HISTORY)
        this.peers.set(p.key, {
          ...p,
          rx_bps: e.rx_bps,
          downloaded: e.downloaded,
          uploaded: e.uploaded,
          choked_us: e.choked_us,
          choked_them: e.choked_them,
          history,
        })
        break
      }
      case 'announced':
        this.announce({ seq: e.seq, at: e.at_ms, url: e.url, ok: true, peers: e.peers, detail: `next in ${e.interval_secs}s` })
        break
      case 'announce_failed':
        this.announce({ seq: e.seq, at: e.at_ms, url: e.url, ok: false, peers: 0, detail: e.error })
        break
      case 'dht_lookup':
        this.announce({ seq: e.seq, at: e.at_ms, url: 'DHT', ok: true, peers: e.peers, detail: `${e.took_ms} ms` })
        break
    }
  }

  private leave(gone: PeerRecord) {
    this.peers.set(gone.key, { ...gone, rx_bps: 0 })
    this.departed.push(gone.key)
    while (this.departed.length > DEPARTED_KEPT) {
      const key = this.departed.shift()!
      if (this.peers.get(key)?.left_at !== null) this.peers.delete(key)
    }
  }

  private leaveAll(info_hash: string, at: number, reason: string) {
    for (const p of [...this.peers.values()]) {
      if (p.info_hash === info_hash && p.left_at === null) this.leave({ ...p, left_at: at, reason })
    }
  }

  private announce(a: Announce) {
    this.announces = keepLast(this.announces, a, LOG_KEPT)
  }

  private pieceMap(info_hash: string, atLeast: number): PieceMap {
    let map = this.pieces.get(info_hash)
    if (!map || map.total < atLeast) {
      const total = Math.max(atLeast, map?.total ?? 0)
      const grown: PieceMap = {
        info_hash,
        name: map?.name ?? this.names.get(info_hash) ?? info_hash.slice(0, 8),
        total,
        state: new Uint8Array(total),
        order: new Uint32Array(total),
        arrived: map?.arrived ?? 0,
        failed: map?.failed ?? 0,
      }
      if (map) {
        grown.state.set(map.state)
        grown.order.set(map.order)
      }
      map = grown
      this.pieces.set(info_hash, map)
    }
    return map
  }

  clear() {
    this.queued = []
    this.feed = []
    this.counts.clear()
    this.received = 0
    this.lagged = 0
    this.rates = []
    this.buckets.clear()
    this.lastTraffic.clear()
    this.peers.clear()
    this.departed = []
    this.picks = []
    this.discovery.clear()
    this.clients.clear()
    this.disconnects.clear()
    this.announces = []
    this.lifecycle = []
    this.dialsFailed = 0
    this.dialFailures.clear()
    this.wasted = 0
    this.wastedBlocks = 0
  }
}
