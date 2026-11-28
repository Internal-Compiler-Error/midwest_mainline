// The peer table: addresses of every shape, and as many rows as a busy swarm has.
import { SIZES, layoutProblems } from '../e2e/app'
import { open, trouble, viewport } from './backend'
import { downloading, peer, state } from './fixtures'

const PANEL = '[role="tabpanel"][data-state="active"]'
/// the address cell of each row: the first of its two monospaced ones (the flags are the other)
const ADDRESSES = `${PANEL} tr td.font-mono:first-child`

describe('the peer table', () => {
  it('lines IPv4 addresses up at the colon and leaves IPv6 ones at the left', async () => {
    const v4 = ['1.2.3.4:6881', '45.89.249.13:24796', '212.102.44.164:60256', '255.255.255.255:65535']
    const v6 = ['[2001:db8::1]:6881', '[2001:db8:85a3:8d3:1319:8a2e:370:7348]:51413']
    await open(state({ torrents: [downloading(1, 'a.iso', { peers: [...v4, ...v6].map((addr) => peer(addr)) })], shown: ['diagnostics'] }))
    await $$(ADDRESSES)[0].waitForDisplayed()

    const cells = await browser.execute((addresses) => {
      return [...document.querySelectorAll(addresses)].map((cell) => {
        const ip = cell.querySelector('span span')
        return {
          text: cell.textContent?.trim() ?? '',
          title: cell.querySelector('span')?.getAttribute('title'),
          // the right edge of the address proper, which is where its colon starts
          colon: ip ? Math.round(ip.getBoundingClientRect().right) : null,
        }
      })
    }, ADDRESSES)

    const aligned = cells.filter((c) => v4.includes(c.text))
    expect(aligned.length).toBe(v4.length)
    expect(aligned.map((c) => c.colon)).toEqual(aligned.map(() => aligned[0].colon))
    // each reads, and copies, as the address it is
    for (const cell of cells) expect(cell.text).toBe(cell.title)
    expect(cells.filter((c) => v6.includes(c.text)).every((c) => c.colon === null)).toBe(true)

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(PANEL)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('holds three hundred peers without anything spilling', async () => {
    const peers = Array.from({ length: 300 }, (_, i) =>
      peer(`${(i * 37) % 256}.${(i * 91) % 256}.${(i * 7) % 256}.${i % 256}:${1024 + i * 211}`, {
        client: i % 9 === 0 ? 'A Client With A Remarkably Long Name And Version 12.34.56 (build 7890)' : 'Transmission 4.0.6',
        download_bps: i * 54_321,
      }),
    )
    await open(state({ torrents: [downloading(1, 'a.iso', { peers })], shown: ['diagnostics'] }))
    await $$(ADDRESSES)[0].waitForDisplayed()
    expect(await $$(ADDRESSES).length).toBe(peers.length)

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(PANEL)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
