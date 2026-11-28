// The peer table: addresses of every shape, and as many rows as a busy swarm has.
import { SIZES, layoutProblems } from '../e2e/app'
import { open, trouble, viewport, type Peer } from './backend'
import { downloading, peer, state } from './fixtures'

const PANEL = '[role="tabpanel"][data-state="active"]'
/// the address cell of each row: the first of its two monospaced ones (the flags are the other)
const ADDRESSES = `${PANEL} tr td.font-mono:first-child`

describe('the peer table', () => {
  it('lines IPv4 addresses up at the colon and leaves IPv6 ones at the left', async () => {
    const v4 = ['1.2.3.4:6881', '45.89.249.13:24796', '212.102.44.164:60256', '255.255.255.255:65535']
    const v6 = ['[2001:db8::1]:6881', '[2001:db8:85a3:8d3:1319:8a2e:370:7348]:51413']
    await open(state({ torrents: [downloading(1, 'a.iso', { peers: [...v4, ...v6].map((addr) => peer(addr)) })] }))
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
    await open(state({ torrents: [downloading(1, 'a.iso', { peers })] }))
    await $$(ADDRESSES)[0].waitForDisplayed()
    expect(await $$(ADDRESSES).length).toBe(peers.length)

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems(PANEL)).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('puts each flag in a place of its own down the table, and says what it means', async () => {
    const peers = [
      peer('1.1.1.1:1001'), // downloading from it, encrypted
      peer('2.2.2.2:2002', { interested_them: false, interested_us: true, choked_them: false, utp: true }), // it from us, encrypted, uTP
      peer('3.3.3.3:3003', { choked_us: true, encrypted: false }), // we would, and it won't let us
    ]
    await open(state({ torrents: [downloading(1, 'a.iso', { peers })] }))
    await $$(ADDRESSES)[0].waitForDisplayed()
    const flags = await browser.execute((panel) => {
      return [...document.querySelectorAll(`${panel} tbody tr`)].map((row) => {
        const cell = row.querySelector('td:last-child > span') as HTMLElement
        return {
          all: cell.title.split('\n'),
          places: [...cell.children].map((place) => [place.textContent, Math.round(place.getBoundingClientRect().left), (place as HTMLElement).title]),
        }
      })
    }, PANEL)
    expect(flags.map((f) => f.places.map(([letter]) => letter).join(','))).toEqual(['D,,E,', ',U,E,T', 'd,,,'])
    // the same flag is at the same place in every row
    for (let place = 0; place < 4; place++) expect(new Set(flags.map((f) => f.places[place][1])).size).toBe(1)
    expect(flags[0].places[0][2]).toBe("D: we're downloading from it")
    expect(flags[2].places[0][2]).toContain("it isn't letting us")
    expect(flags[1].all).toEqual(["U: it's downloading from us", 'E: the connection is encrypted', 'T: connected over uTP rather than TCP'])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('shows the peers a paused torrent had, and only the address of one from an earlier run', async () => {
    const still = { download_bps: 0, upload_bps: 0 }
    const peers = [peer('1.2.3.4:6881', still), peer('5.6.7.8:51413', { ...still, client: '', progress: 0 })]
    await open(state({ torrents: [{ ...downloading(1, 'a.iso', { peers, trackers: [] }), kind: 'paused', reason: 'user' }] }))
    const heading = $('h3*=Peers when paused')
    await heading.waitForDisplayed()
    await expect(heading).toHaveText('Peers when paused 2')
    const rows = await heading
      .$('./ancestor::section')
      .$$('tbody tr')
      .map((row) => row.$$('td').map((cell) => cell.getText()))
    expect(rows[0].slice(0, 3)).toEqual(['1.2.3.4:6881', 'qBittorrent 5.1.2', '42%'])
    expect(rows[1]).toEqual(['5.6.7.8:51413', '', '', '', '', ''])
    // no tabs: a paused torrent announces to nobody
    await expect($('[role="tablist"]')).not.toBeExisting()

    for (const size of SIZES) {
      await viewport(size)
      expect(await layoutProblems('main')).toEqual([])
    }
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })

  it('fades a peer in when it connects, and takes one away without the rest jumping', async () => {
    const first = ['1.1.1.1:1001', '2.2.2.2:2002', '3.3.3.3:3003']
    await open(state({ torrents: [downloading(1, 'a.iso', { peers: first.map((addr) => peer(addr)) })] }))
    await $$(ADDRESSES)[0].waitForDisplayed()
    type Swarm = { state: { torrents: { peers: Peer[] }[] } }
    const shown = () => $$(ADDRESSES).map((cell) => cell.getText())
    /// how solid the row of the peer at `addr` is drawn, null when there's no such row
    const opacity = (addr: string) =>
      browser.execute(
        (cells, addr) => {
          const cell = [...document.querySelectorAll(cells)].find((c) => c.textContent?.trim() === addr)
          return cell ? Number(getComputedStyle(cell.parentElement!).opacity) : null
        },
        ADDRESSES,
        addr,
      )

    // one more connects: its row is there at the next poll, and not yet all the way in
    const newcomer = peer('4.4.4.4:4004')
    await browser.execute((newcomer) => void (window.__backend as unknown as Swarm).state.torrents[0].peers.push(newcomer), newcomer)
    let faintest = 1
    await browser.waitUntil(
      async () => {
        const now = await opacity(newcomer.addr)
        if (now !== null) faintest = Math.min(faintest, now)
        return now === 1
      },
      { interval: 20, timeoutMsg: 'the new peer never finished appearing' },
    )
    expect(faintest).toBeLessThan(1)
    expect(await shown()).toEqual([...first, newcomer.addr])

    // one leaves: its row goes, and the others end up exactly where a table of them belongs
    await browser.execute(() => void (window.__backend as unknown as Swarm).state.torrents[0].peers.shift())
    await browser.waitUntil(async () => (await shown()).length === 3)
    expect(await shown()).toEqual([...first.slice(1), newcomer.addr])
    await browser.waitUntil(() => browser.execute(() => document.getAnimations().every((a) => a.playState !== 'running')))
    expect(await layoutProblems(PANEL)).toEqual([])
    expect(await trouble()).toEqual({ errors: [], unknown: [] })
  })
})
