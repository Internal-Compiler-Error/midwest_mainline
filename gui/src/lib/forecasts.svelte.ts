// The forecasts of when each download ends, kept as they're made, so that how the forecast
// has gone can be drawn (see Forecast.svelte): wide at first, and closing in on the finish.
// The session says only what it thinks now; what it thought before is remembered here, for
// as long as the window is open and the download runs.
import type { TorrentRow } from './api'

/** One forecast: made `at`, for a finish between `soonest` and `latest` and most likely at
 * `likely`, all in milliseconds since the epoch. `latest` is null where none could be named. */
export interface Forecast {
  at: number
  soonest: number
  likely: number
  latest: number | null
}

/// how far apart the forecasts kept are, which is how often the session has a new one
const STEP = 5000
/// the most kept of one download; past it the older ones are thinned, so a long download's
/// drawing still goes back to its start
const MOST = 240

export class Forecasts {
  #of = new Map<string, Forecast[]>()
  #changed = $state(0)

  /** Takes in what the torrents say now. One that isn't downloading has no forecast to
   * follow, and what was kept of it goes. */
  note(rows: TorrentRow[], now = Date.now()) {
    const running = new Set<string>()
    let changed = false
    for (const t of rows) {
      if (t.kind !== 'downloading' || t.completed) continue
      running.add(t.info_hash)
      // nothing arriving just now: there's no forecast, and the ones before it stand
      if (!t.time_left) continue
      let kept = this.#of.get(t.info_hash)
      if (!kept) this.#of.set(t.info_hash, (kept = []))
      const last = kept[kept.length - 1]
      if (last && now - last.at < STEP) continue
      const { soonest, likely, latest } = t.time_left
      kept.push({ at: now, soonest: now + soonest * 1000, likely: now + likely * 1000, latest: latest === null ? null : now + latest * 1000 })
      if (kept.length > MOST) {
        // every other one of the older half goes
        const half = kept.length >> 1
        this.#of.set(t.info_hash, [...kept.slice(0, half).filter((_, i) => i % 2 === 0), ...kept.slice(half)])
      }
      changed = true
    }
    for (const info_hash of this.#of.keys()) {
      if (!running.has(info_hash)) {
        this.#of.delete(info_hash)
        changed = true
      }
    }
    if (changed) this.#changed += 1
  }

  /** The forecasts made of a download so far, oldest first. */
  of(info_hash: string): Forecast[] {
    void this.#changed
    return [...(this.#of.get(info_hash) ?? [])]
  }
}
