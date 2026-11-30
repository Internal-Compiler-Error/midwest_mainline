// How figures read across the UI.

export function fraction(part: number, total: number): number {
  if (total === 0) return 0
  return Math.min(1, Math.max(0, part / total))
}

export const percent = (n: number) => `${Math.round(n)}%`

/** The binary unit `like` reads best in, and the divisor that goes with it. */
function binaryUnit(like: number, units: string[]): [number, string] {
  let scale = 1
  let unit = 0
  while (unit < units.length - 1 && Math.abs(like) >= scale * 1024) {
    scale *= 1024
    unit++
  }
  return [scale, units[unit]]
}

const BYTES = ['B', 'KiB', 'MiB', 'GiB', 'TiB']
const RATES = ['B/s', 'KiB/s', 'MiB/s', 'GiB/s']

export function humanBytes(bytes: number): string {
  const [scale, unit] = binaryUnit(bytes, BYTES)
  return scale === 1 ? `${Math.round(bytes)} B` : `${(bytes / scale).toFixed(1)} ${unit}`
}

/** A transfer rate to about three significant figures, so only digits that mean something move. */
export function rate(bps: number): string {
  const [scale, unit] = binaryUnit(bps, RATES)
  const v = Math.max(bps, 0) / scale
  const digits = scale === 1 || v >= 100 ? 0 : v >= 10 ? 1 : 2
  return `${v.toFixed(digits)} ${unit}`
}

/** A rate for reading and not for watching, in a form that never changes shape, so that one
 * lines up with the next and with itself a second ago: a whole number of up to three
 * digits, one decimal, and a unit from KiB/s up (a rate too slow for that is a fraction of one, and
 * nobody is the poorer for not seeing it in bytes).
 *
 * The unit is the one it was last shown in (`held`, an index to pass back next time) until
 * the rate is clearly out of it, so one that hovers about a boundary isn't in one unit and
 * the other by turns: up a unit at a thousand of this one, which keeps the whole number to
 * three digits, and back down an eighth short of one of that. */
export function steadyRate(bps: number, held: number | null): { whole: string; fraction: string; unit: string; held: number } {
  const rate = Math.max(bps, 0)
  let natural = 1
  while (natural < RATES.length - 1 && rate >= 1024 ** (natural + 1)) natural++
  let unit = held ?? natural
  if (unit < RATES.length - 1 && rate >= 999.95 * 1024 ** unit) unit = Math.max(natural, unit + 1)
  else if (natural < unit && rate < 0.88 * 1024 ** unit) unit = natural
  const [whole, fraction] = (rate / 1024 ** unit).toFixed(1).split('.')
  return { whole, fraction, unit: RATES[unit], held: unit }
}

/** How long something is still to take, said as coarsely as it matters: to the second in
 * the last minute, to the minute within the hour, and so on up. A figure that ticks every
 * second for half an hour draws the eye to itself and tells it nothing. */
export function wait(secs: number): string {
  if (secs <= 0) return 'now'
  if (secs < 60) return `${Math.ceil(secs)} s`
  const minutes = Math.round(secs / 60)
  if (minutes < 60) return `${minutes} min`
  const hours = Math.floor(minutes / 60)
  if (hours < 24) return minutes % 60 ? `${hours} h ${minutes % 60} min` : `${hours} h`
  const days = Math.floor(hours / 24)
  return hours % 24 ? `${days} d ${hours % 24} h` : `${days} d`
}

/** A wait that's known as a range, in the one unit its later end takes: "4 – 9 min", "50 s",
 * "≥ 2 h" when no later end can be named. Two figures at most each end: a range that's wide
 * is not known to the minute, and shouldn't read as if it were. */
export function waitRange(soonest: number, latest: number | null): string {
  const { soonest: from, latest: to, unit } = waitParts(soonest, soonest, latest)
  if (to === null) return `≥ ${from} ${unit}`
  return from === to ? `${to} ${unit}` : `${from} – ${to} ${unit}`
}

/** The figures of a forecast wait, all in the one unit its later end takes, for showing them
 * about a bar with the unit said once. */
export function waitParts(soonest: number, likely: number, latest: number | null): { soonest: string; likely: string; latest: string | null; unit: string } {
  const [scale, unit] = WAITS.find(([scale]) => (latest ?? Math.max(soonest, likely)) >= scale) ?? WAITS[WAITS.length - 1]
  const count = (secs: number) => {
    const v = Math.max(secs, 0) / scale
    return scale === 1 ? String(Math.ceil(v)) : v < 10 ? String(Number(v.toFixed(1))) : String(Math.round(v))
  }
  return { soonest: count(soonest), likely: count(likely), latest: latest === null ? null : count(latest), unit }
}

const WAITS: [number, string][] = [
  [86400, 'd'],
  [3600, 'h'],
  [60, 'min'],
  [1, 's'],
]

/** The day of a unix-seconds instant, here, as it sorts: "2026-11-29"; with `time`, to the
 * minute as well. */
export function dayOf(secs: number, time = false): string {
  const at = new Date(secs * 1000)
  const two = (n: number) => String(n).padStart(2, '0')
  const day = `${at.getFullYear()}-${two(at.getMonth() + 1)}-${two(at.getDate())}`
  return time ? `${day} ${two(at.getHours())}:${two(at.getMinutes())}` : day
}

/** Wall-clock time of a unix-milliseconds instant, 24-hour, optionally to the millisecond. */
export function timeOfDay(ms: number, millis = false): string {
  const time = new Date(ms).toLocaleTimeString(undefined, { hour12: false })
  return millis ? `${time}.${String(Math.floor(ms % 1000)).padStart(3, '0')}` : time
}

/** What showing a torrent's files where they are is called: the Mac has a name for the place. */
export const REVEAL = /Mac/.test(navigator.userAgent) ? 'Show in Finder' : 'Show in folder'
