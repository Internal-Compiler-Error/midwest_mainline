// The Traces pane's layout: which lane a span goes in, how spans pack into a lane's rows, and
// what colour says about how one ended.
import type { TraceSpan } from './api'
import { field } from './spans.svelte'

interface Lane {
  title: string
  names: string[]
  /** the most rows the lane packs into before spans overlap */
  rows: number
  /** its share of the height */
  weight: number
}

const LANES: Lane[] = [
  { title: 'Metadata', names: ['metadata', 'metadata.peer'], rows: 8, weight: 1.1 },
  { title: 'Trackers', names: ['tracker.announce', 'tracker.scrape'], rows: 6, weight: 1.1 },
  { title: 'DHT', names: ['dht.lookup'], rows: 3, weight: 1.1 },
  { title: 'Web seeds', names: ['webseed'], rows: 8, weight: 1.1 },
  { title: 'Dials', names: ['dial'], rows: 48, weight: 2.4 },
  { title: 'Peers', names: ['peer'], rows: 64, weight: 3.2 },
  { title: 'Pieces', names: ['piece'], rows: 96, weight: 4 },
]

/** Each lane's band on the 0..100 y axis, top to bottom. */
export const BANDS = (() => {
  const total = LANES.reduce((sum, l) => sum + l.weight, 0)
  let y = 0
  return LANES.map((lane) => {
    const height = (lane.weight / total) * 100
    const band = { lane, y0: y, y1: y + height }
    y += height
    return band
  })
})()

const COLOURS = {
  inFlight: '#3b82f6',
  raced: '#8b5cf6',
  verified: '#10b981',
  released: '#f59e0b',
  failed: '#ef4444',
  tcp: '#38bdf8',
  utp: '#c084fc',
  dialling: '#a3a3a3',
  succeeded: '#22c55e',
  dialFailed: '#64748b',
  scraped: '#5eead4',
  scrapeFailed: '#f87171',
  announced: '#14b8a6',
  webseed: '#f59e0b',
  webseedOpen: '#fbbf24',
  metadata: '#6366f1',
  nothing: '#94a3b8',
}

export const LEGEND: [string, string][] = [
  ['in flight', COLOURS.inFlight],
  ['raced', COLOURS.raced],
  ['verified', COLOURS.verified],
  ['released', COLOURS.released],
  ['failed', COLOURS.failed],
  ['tcp', COLOURS.tcp],
  ['utp', COLOURS.utp],
  ['dial failed', COLOURS.dialFailed],
]

/** How a finished piece span ended: its data verified, its claim given up, or anything else. */
export function pieceOutcome(span: TraceSpan): 'verified' | 'released' | 'failed' {
  const outcome = field(span, 'outcome')
  return outcome === 'verified' || outcome === 'released' ? outcome : 'failed'
}

function colour(span: TraceSpan): string {
  const open = span.end_ms === null
  const failed = !!field(span, 'error')
  switch (span.name) {
    case 'piece':
      if (open) return Number(field(span, 'racers') ?? 1) > 1 ? COLOURS.raced : COLOURS.inFlight
      return COLOURS[pieceOutcome(span)]
    case 'peer':
      return field(span, 'transport') === 'utp' ? COLOURS.utp : COLOURS.tcp
    case 'dial':
      if (open) return COLOURS.dialling
      return failed ? COLOURS.dialFailed : COLOURS.succeeded
    case 'tracker.scrape':
      return failed ? COLOURS.scrapeFailed : COLOURS.scraped
    case 'tracker.announce':
      return failed ? COLOURS.failed : COLOURS.announced
    case 'webseed':
      if (open) return COLOURS.webseedOpen
      return failed ? COLOURS.failed : COLOURS.webseed
    case 'dht.lookup':
      return Number(field(span, 'peers') ?? 0) > 0 ? COLOURS.verified : COLOURS.nothing
    case 'metadata':
      return COLOURS.metadata
    case 'metadata.peer':
      return field(span, 'outcome')?.endsWith('bytes') ? COLOURS.succeeded : COLOURS.nothing
    default:
      return COLOURS.nothing
  }
}

export interface Bar {
  /** id, start, end, y, height, opacity: what the chart's `renderItem` reads */
  value: number[]
  itemStyle: { color: string; opacity: number }
  span: TraceSpan
}

const LANE_OF = new Map(LANES.flatMap((lane, i) => lane.names.map((name) => [name, i] as const)))

/** The spans of each lane, in `BANDS` order, sorted by start: the part of the layout that only
 * changes when the spans do, not with every frame. */
export function byLane(spans: TraceSpan[]): TraceSpan[][] {
  const lanes = BANDS.map((): TraceSpan[] => [])
  for (const span of spans) {
    const lane = LANE_OF.get(span.name)
    if (lane !== undefined) lanes[lane].push(span)
  }
  for (const lane of lanes) lane.sort((a, b) => a.start_ms - b.start_ms)
  return lanes
}

/** A binary min-heap of row numbers under `less`. */
class Rows {
  #heap: number[] = []
  #less: (a: number, b: number) => boolean
  constructor(less: (a: number, b: number) => boolean) {
    this.#less = less
  }

  get size(): number {
    return this.#heap.length
  }

  peek(): number {
    return this.#heap[0]
  }

  push(row: number) {
    const heap = this.#heap
    let i = heap.push(row) - 1
    while (i > 0) {
      const parent = (i - 1) >> 1
      if (!this.#less(heap[i], heap[parent])) break
      ;[heap[i], heap[parent]] = [heap[parent], heap[i]]
      i = parent
    }
  }

  pop(): number {
    const heap = this.#heap
    const top = heap[0]
    const last = heap.pop()!
    if (heap.length === 0) return top
    heap[0] = last
    let i = 0
    for (;;) {
      const l = 2 * i + 1
      const r = l + 1
      let min = i
      if (l < heap.length && this.#less(heap[l], heap[min])) min = l
      if (r < heap.length && this.#less(heap[r], heap[min])) min = r
      if (min === i) return top
      ;[heap[i], heap[min]] = [heap[min], heap[i]]
      i = min
    }
  }
}

export interface Placement {
  finished: Bar[]
  open: Bar[]
}

/** Bars for the spans between `from` and `until`, in two lists: the finished ones are final,
 * the open ones grow with every frame (see `frame`). Per lane, spans go first-fit into rows,
 * and when every row is busy into the one that frees soonest (a lane that's always full
 * overlaps rather than growing). A lane uses only as many rows as it needs, so a few spans
 * (one peer in focus, early on) draw thick. An open span keeps its row to the end. */
export function place(lanes: TraceSpan[][], from: number, until: number, pinned: number | null): Placement {
  const finished: Bar[] = []
  const open: Bar[] = []
  BANDS.forEach(({ lane, y0, y1 }, i) => {
    const rowEnds: number[] = []
    // Spans come in order of start, so a row that's free for one stays free for the rest:
    // busy rows wait in order of end until a span starts after it, then move to `free`.
    const free = new Rows((a, b) => a < b)
    const busy = new Rows((a, b) => rowEnds[a] < rowEnds[b] || (rowEnds[a] === rowEnds[b] && a < b))
    const placed: [TraceSpan, number][] = []
    for (const span of lanes[i]) {
      if (span.start_ms > until) break
      if (span.end_ms !== null && span.end_ms < from) continue
      while (busy.size && rowEnds[busy.peek()] <= span.start_ms) free.push(busy.pop())
      const row = free.size ? free.pop() : rowEnds.length < lane.rows ? rowEnds.length : busy.pop()
      rowEnds[row] = span.end_ms ?? Infinity
      busy.push(row)
      placed.push([span, row])
    }
    // at least a few rows' worth of height per row, so one span isn't a slab
    const rowHeight = (y1 - y0) / Math.max(rowEnds.length, Math.min(lane.rows, 4))
    for (const [span, row] of placed) {
      const opacity = span.id === pinned ? 1 : span.end_ms === null ? 0.45 : 0.85
      ;(span.end_ms === null ? open : finished).push({
        value: [span.id, span.start_ms, span.end_ms ?? span.start_ms, y0 + row * rowHeight, rowHeight, opacity],
        itemStyle: { color: colour(span), opacity },
        span,
      })
    }
  })
  return { finished, open }
}

/** The bars to draw at `now`: the finished ones as placed, the open ones up to `now`. */
export function frame({ finished, open }: Placement, now: number): Bar[] {
  return open.length ? finished.concat(open.map((bar) => ({ ...bar, value: bar.value.with(2, now) }))) : finished
}
