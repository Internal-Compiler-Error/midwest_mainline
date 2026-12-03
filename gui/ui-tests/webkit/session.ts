// A busy download, played inside the page for as long as it's open: what the WebKit budget
// (budget.ts) watches the page through. It runs after `install` (../backend.ts) and before
// the page's own scripts, and is sent over as source, so it's self-contained as `install` is.
import type { Peer, TorrentRow } from '../../src/lib/api'
import type { Event } from '../../src/lib/events'
import type {} from '../backend'

/** What the page says of itself every `BEAT_MS`, on its console, after `MARK`. */
export type Beat = {
  /** frames drawn since the page opened: none new, and the window isn't on any screen */
  frames: number
  /** rows of any table built since the page opened */
  rows: number
  /** whether a box that scrolls the peers was found, and is being scrolled */
  scrolling: boolean
  /** errors the page reported, and commands the fake backend doesn't know */
  errors: string[]
  unknown: string[]
}
export const MARK = 'webkit-budget '
export const BEAT_MS = 5000

export function session(mark: string, beatMs: number) {
  type Running = Extract<TorrentRow, { kind: 'downloading' }>
  const { state, calls, unknown, emit } = window.__backend
  const torrent = state.torrents[0] as Running
  const pieceLen = torrent.total_size / torrent.total_pieces
  const rate = (most: number) => Math.round(Math.random() * most)

  let seq = 0
  const send = (batch: Event[]) =>
    emit(
      'events',
      batch.map((event) => ({ seq: seq++, at_ms: Date.now(), ...event })),
    )
  /// the pieces the torrent starts with, told once the page listens
  let known = false
  let joined = torrent.peers.length
  let ticks = 0

  // every poll finds each figure changed, as a live session's are
  setInterval(() => {
    torrent.download_bps = rate(5e6)
    torrent.upload_bps = rate(1e5)
    torrent.downloaded += 125_000
    torrent.uploaded += 2500
    for (const peer of torrent.peers) {
      peer.download_bps = rate(5e6)
      peer.upload_bps = rate(1e5)
      peer.downloaded += 1000
      peer.uploaded += 100
      peer.progress = Math.min(1, peer.progress + 0.0001)
    }
    if (++ticks % 4 !== 0) return

    // each second: a piece arrives, a peer leaves and another joins, and the session says so
    const leaving = Math.floor(Math.random() * torrent.peers.length)
    const addr = `10.9.${(joined >> 8) & 255}.${joined & 255}:${6881 + (joined >> 16)}`
    joined++
    const fresh: Peer = { ...torrent.peers[leaving], addr, progress: Math.random(), downloaded: 0, uploaded: 0 }
    torrent.peers.splice(leaving, 1, fresh)

    if (!calls.some(([command]) => command === 'events_ready')) return
    const info_hash = torrent.info_hash
    const batch: Event[] = []
    if (!known) {
      known = true
      const have = Math.floor(torrent.verified_pieces / 4)
      batch.push({ kind: 'pieces_known', info_hash, bitfield: 'f'.repeat(have) + '0'.repeat(Math.ceil(torrent.total_pieces / 4) - have) })
      // the bitfield is whole nibbles
      torrent.verified_pieces = have * 4
    }
    if (torrent.verified_pieces < torrent.total_pieces) {
      batch.push({ kind: 'piece_verified', info_hash, piece: torrent.verified_pieces, len: pieceLen, peers: [torrent.peers[0].addr] })
      torrent.verified_pieces++
      torrent.left = Math.max(0, torrent.left - pieceLen)
      for (const file of torrent.files) file.have = Math.min(file.size, file.have + pieceLen)
    }
    for (const peer of torrent.peers) {
      batch.push({
        kind: 'peer_sample',
        info_hash,
        addr: peer.addr,
        rx_bps: peer.download_bps,
        downloaded: peer.downloaded,
        uploaded: peer.uploaded,
        outstanding: rate(16),
        choked_us: peer.choked_us,
        choked_them: peer.choked_them,
      })
    }
    batch.push({ kind: 'traffic', info_hash, downloaded: torrent.downloaded, uploaded: torrent.uploaded, wasted: torrent.wasted, peers: torrent.peers.length })
    send(batch)
  }, 250)

  // The peers, scrolled from end to end and back without a pause: every row in the list is
  // the first one drawn at some step, and rows are built and dropped all the while.
  let box: HTMLElement | null = null
  let step = 120
  const scroller = () => {
    const table = document.querySelector('[role="tabpanel"][data-state="active"] table')
    for (let el = table?.parentElement; el; el = el.parentElement) {
      if (el.scrollHeight > el.clientHeight + 50 && getComputedStyle(el).overflowY !== 'visible') return el
    }
    return null
  }
  setInterval(() => {
    if (!box?.isConnected) box = scroller()
    if (!box) return
    const end = box.scrollHeight - box.clientHeight
    if (box.scrollTop >= end - 1) step = -120
    else if (box.scrollTop <= 0) step = 120
    box.scrollTop = Math.max(0, Math.min(end, box.scrollTop + step))
  }, 50)

  let frames = 0
  const frame = () => {
    frames++
    requestAnimationFrame(frame)
  }
  requestAnimationFrame(frame)

  let rows = 0
  new MutationObserver((changes) => {
    for (const change of changes) for (const node of change.addedNodes) if (node instanceof HTMLElement && node.matches('tr[data-key]')) rows++
  }).observe(document, { childList: true, subtree: true })

  setInterval(() => {
    const errors = (state.errors ?? []).slice(0, 5).map((error) => error.slice(0, 500))
    console.log(mark + JSON.stringify({ frames, rows, scrolling: box !== null, errors, unknown: [...new Set(unknown)] }))
  }, beatMs)
}
