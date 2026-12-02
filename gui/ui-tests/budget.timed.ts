// What the page may cost with a busy session behind it: many torrents, hundreds of peers on
// the one that's shown, every figure moving at every poll. The limits are loose, to catch a
// change of kind (everything drawn, everything kept) and not a change of degree. Timed, so run
// apart from the other specs and alone (`pnpm test:ui:timed`, see wdio.ui.conf.ts).
import type { TorrentRow } from '../src/lib/api'
import { open, trouble } from './backend'
import { downloading, peer, state, tracker } from './fixtures'

const PEERS = 500
const peers = (id: number, n: number) => Array.from({ length: n }, (_, i) => peer(`10.${id}.${i >> 8}.${i & 255}:6881`))
const TORRENTS = [
  downloading(1, 'busy.iso', { peers: peers(1, PEERS), trackers: Array.from({ length: 12 }, (_, i) => tracker(`udp://t${i}.example.org:1337/announce`)) }),
  downloading(2, 'busy-too.iso', { peers: peers(2, PEERS) }),
  ...Array.from({ length: 60 }, (_, i) => downloading(i + 3, `t${i}.iso`, { peers: peers(i + 3, 50) })),
]

/// Has every rate and total change at every poll, as a live session's do.
const live = () =>
  browser.execute(() => {
    setInterval(() => {
      for (const t of window.__backend.state.torrents as Extract<TorrentRow, { kind: 'downloading' }>[]) {
        t.download_bps = Math.round(Math.random() * 5e6)
        t.upload_bps = Math.round(Math.random() * 1e5)
        t.downloaded += 1000
        t.uploaded += 100
        for (const p of t.peers ?? []) {
          p.download_bps = Math.round(Math.random() * 5e6)
          p.downloaded += 1000
        }
      }
    }, 250)
  })

/// what's alive in the page's heap once everything that can be collected has been, in MB
async function retained(): Promise<number> {
  const chrome = browser as unknown as { sendCommandAndGetResult(method: string, params: object): Promise<{ usedSize: number }> }
  await chrome.sendCommandAndGetResult('HeapProfiler.collectGarbage', {})
  await chrome.sendCommandAndGetResult('HeapProfiler.collectGarbage', {})
  return (await chrome.sendCommandAndGetResult('Runtime.getHeapUsage', {})).usedSize / 1e6
}

describe('a busy session', () => {
  it("doesn't grow the page as the polls go by", async function () {
    this.timeout(120_000)
    await open(state({ torrents: TORRENTS }))
    await live()
    await browser.pause(4000)
    const before = await retained()
    // eighty polls, each a megabyte or so of rows: all of it kept would be far past this
    await browser.pause(20_000)
    const grew = (await retained()) - before
    expect(grew).toBeLessThan(15)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('draws a screenful of it, and shows another torrent without a long pause', async function () {
    this.timeout(120_000)
    await open(state({ torrents: TORRENTS }))
    await live()
    await browser.pause(1500)
    // some 3,700 as it stands, a third of them the rates': a figure that rolls digit by digit
    // and has a line beside it is a dozen elements where a bare number is one
    expect(await browser.execute(() => document.querySelectorAll('*').length)).toBeLessThan(4500)

    const pause = await browser.execute(async () => {
      const long: number[] = []
      new PerformanceObserver((list) => list.getEntries().forEach((entry) => long.push(entry.duration))).observe({ type: 'long-animation-frame' })
      ;(document.querySelector('main table tbody tr:nth-child(2)') as HTMLElement).click()
      await new Promise((done) => setTimeout(done, 1500))
      return { longest: Math.max(0, ...long), heading: document.querySelector('main h2')?.textContent }
    })
    expect(pause.heading).toBe('busy-too.iso')
    // it was a second, and no frame at all would be the aim; a slow machine, though one with
    // nothing else to run, is why this isn't tighter
    expect(pause.longest).toBeLessThan(400)
    // some 3,700 as it stands, a third of them the rates': a figure that rolls digit by digit
    // and has a line beside it is a dozen elements where a bare number is one
    expect(await browser.execute(() => document.querySelectorAll('*').length)).toBeLessThan(4500)
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
