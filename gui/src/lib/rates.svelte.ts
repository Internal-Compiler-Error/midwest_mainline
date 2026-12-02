// The last minute of every rate the page shows, as the polls brought it: a torrent's down
// and up, the session's, a shown torrent's peers'. What a rate's steady figure is an average
// of and its line is drawn from (see `Rate`). Kept here and not by whatever shows it, so
// that the minute is still there when the row is scrolled back to or the torrent shown again.
//
// A minute is kept as its seconds, each the mean of the polls that fell in it: sixty points
// a line however often the page polls, which is as many as a line a few dozen pixels wide
// has any use for.

/** how far back a rate is kept, in seconds */
export const KEPT = 60

export type Series = { seconds: number[]; sums: number[]; polls: number[] }

// eslint-disable-next-line svelte/prefer-svelte-reactivity -- see below: what's drawn reads it through a count of its changes
const all = new Map<string, Series>()

/** Takes in what the rate named `key` is now. */
export function record(key: string, rate: number, now = performance.now()) {
  const second = Math.floor(now / 1000)
  let series = all.get(key)
  if (!series) all.set(key, (series = { seconds: [], sums: [], polls: [] }))
  const last = series.seconds.length - 1
  if (series.seconds[last] === second) {
    series.sums[last] += rate
    series.polls[last]++
    return
  }
  series.seconds.push(second)
  series.sums.push(rate)
  series.polls.push(1)
  while (series.seconds[0] <= second - KEPT) {
    series.seconds.shift()
    series.sums.shift()
    series.polls.shift()
  }
}

export const series = (key: string): Series | undefined => all.get(key)

/** The rate named `key` over its last few seconds, or null if nothing is known of it. */
export function average(key: string, seconds = 3): number | null {
  const kept = all.get(key)
  if (!kept || kept.seconds.length === 0) return null
  const since = kept.seconds[kept.seconds.length - 1] - seconds
  let [sum, polls] = [0, 0]
  for (let i = kept.seconds.length - 1; i >= 0 && kept.seconds[i] > since; i--) {
    sum += kept.sums[i]
    polls += kept.polls[i]
  }
  return sum / polls
}

/** The beat rates are said and their lines drawn on: one for the page, so that they change
 * together, once a second, and not each in its own time. */
export const beat = $state({ count: 0 })

setInterval(() => {
  // a rate nobody has reported for a minute is of something gone: a removed torrent, a peer
  // that left, a torrent whose details were closed
  const stale = Math.floor(performance.now() / 1000) - KEPT
  for (const [key, kept] of all) if (kept.seconds[kept.seconds.length - 1] <= stale) all.delete(key)
  beat.count++
}, 1000)
