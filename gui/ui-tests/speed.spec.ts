// The speed figure in the details: a rate said steadily, with the minute's line beside it.
import type { TorrentRow } from '../src/lib/api'
import { open } from './backend'
import { downloading, state } from './fixtures'

const MIB = 1024 ** 2
const set = (bps: number) =>
  browser.execute((bps) => {
    ;(window.__backend.state.torrents as Extract<TorrentRow, { kind: 'downloading' }>[])[0].download_bps = bps
  }, bps)
/// the figure as it reads, once no digit is on its way in or out
const said = () =>
  browser.execute(() => {
    const speed = document.querySelector('[data-speed]')!
    return speed.getAnimations({ subtree: true }).length ? null : speed.querySelector('[data-rate]')!.getAttribute('data-rate')
  })
async function says(text: string) {
  let last: string | null = null
  await browser.waitUntil(async () => (last = await said()) === text, { timeout: 8000, timeoutMsg: `the speed never read ${text}` }).catch((e) => {
    throw new Error(`${e.message}; it read ${JSON.stringify(last)}`)
  })
}

describe('the speed in the details', () => {
  it('is said about a decimal point that stays put, and keeps its unit until the rate is clearly out of it', async () => {
    await open(state({ torrents: [downloading(1, 'a.iso', { download_bps: 5.34 * MIB })] }))
    await says('5.3 MiB/s')
    // just under the boundary: still said in MiB/s
    await set(0.9 * MIB)
    await says('0.9 MiB/s')
    await set(0.5 * MIB)
    await says('512.0 KiB/s')
    // and under a thousand of them on the way back up: still in KiB/s
    await set(0.96 * MIB)
    await says('983.0 KiB/s')
    await set(1.1 * MIB)
    await says('1.1 MiB/s')
    await set(3 * MIB)
    await says('3.0 MiB/s')
    // the point is where it was, however many digits come before it
    const point = () => browser.execute(() => document.querySelector('[data-speed] [data-rate] > span:nth-of-type(2)')!.getBoundingClientRect().left)
    const at = await point()
    await set(47 * MIB)
    await says('47.0 MiB/s')
    expect(await point()).toBe(at)
    await set(310 * MIB)
    await says('310.0 MiB/s')
    expect(await point()).toBe(at)
  })

  it('draws the last minute beside it, the newest rate under a dot', async () => {
    await open(state({ torrents: [downloading(1, 'a.iso', { download_bps: 2 * MIB })] }))
    const line = await $('[data-speed] [data-sparkline] polyline')
    await line.waitForExist({ timeout: 5000 })
    await browser.waitUntil(async () => ((await line.getAttribute('points')) ?? '').split(' ').length >= 3, { timeout: 8000 })
    await expect($('[data-speed] [data-sparkline] circle')).toExist()
  })
})
